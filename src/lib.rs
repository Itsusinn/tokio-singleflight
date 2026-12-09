//! Coalesce overlapping calls for the same key.
//!
//! ```
//! use std::sync::Arc;
//! use tokio_singleflight::SingleFlight;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let group = SingleFlight::new();
//! let (started, wait_for_start) = tokio::sync::oneshot::channel();
//! let (release, resume) = tokio::sync::oneshot::channel();
//! let first = group.work("key", || async {
//!     started.send(()).unwrap();
//!     resume.await.unwrap();
//!     42
//! });
//! let second = async {
//!     wait_for_start.await.unwrap();
//!     release.send(()).unwrap();
//!     group.work("key", || async { 99 }).await
//! };
//! let (a, b) = tokio::join!(first, second);
//! assert_eq!(*a, 42);
//! assert!(Arc::ptr_eq(&a, &b));
//! # }
//! ```
#![forbid(unsafe_code)]
use arc_swap::ArcSwap;
use imbl::HashMap;
use std::{
	borrow::Borrow,
	future::Future,
	hash::{BuildHasher, Hash, RandomState},
	sync::{Arc, Weak},
};
use tokio::sync::OnceCell;

type Map<K, V> = HashMap<Arc<K>, Weak<Flight<K, V>>>;
type Shard<K, V> = ArcSwap<Map<K, V>>;
const SHARDS: usize = 32;

/// A group of in-flight computations. Cloning a group shares its registry.
///
/// Registry changes publish an immutable snapshot with a lock-free
/// compare-and-swap. Concurrent writers may retry. Sharing a group across
/// threads requires both the key and the result to be `Send + Sync`.
/// Single-threaded callers can use local types.
pub struct SingleFlight<K, V> {
	active: Arc<ArcSwap<Table<K, V>>>,
}

struct Table<K, V> {
	hash: RandomState,
	shards: [Arc<Shard<K, V>>; SHARDS],
}

impl<K, V> Table<K, V> {
	fn new() -> Self {
		Self {
			hash: RandomState::new(),
			shards: std::array::from_fn(|_| Arc::new(ArcSwap::from_pointee(Map::new()))),
		}
	}
	fn shard(&self, key: &K) -> &Arc<Shard<K, V>>
	where
		K: Hash,
	{
		let index = self.hash.hash_one(key) as usize % SHARDS;
		&self.shards[index]
	}
}

impl<K, V> Default for SingleFlight<K, V> {
	fn default() -> Self {
		Self::new()
	}
}

impl<K, V> Clone for SingleFlight<K, V> {
	fn clone(&self) -> Self {
		Self {
			active: self.active.clone(),
		}
	}
}

impl<K, V> SingleFlight<K, V> {
	/// Creates an empty group.
	pub fn new() -> Self {
		Self {
			active: Arc::new(ArcSwap::from_pointee(Table::new())),
		}
	}

	/// Detaches all registered flights in one operation. Existing callers can
	/// finish or take over their original computation.
	pub fn clear(&self) {
		self.active.store(Arc::new(Table::new()));
	}

	/// Counts registered keys in one pass over the current generation's shards.
	/// Each shard is read once. Concurrent changes across shards can make the
	/// count approximate. With no concurrent changes the count is exact.
	pub fn len(&self) -> usize {
		self.active
			.load()
			.shards
			.iter()
			.map(|shard| shard.load().len())
			.sum()
	}

	/// Checks whether every shard in the current generation is observed empty.
	/// As with [`Self::len`], concurrent changes can affect the observation.
	pub fn is_empty(&self) -> bool {
		self.active
			.load()
			.shards
			.iter()
			.all(|shard| shard.load().is_empty())
	}
}

fn unlink<K: Hash + Eq, V>(s: &Shard<K, V>, key: &K, flight: Option<&Weak<Flight<K, V>>>) -> bool {
	let mut snap = s.load();
	loop {
		let Some(current) = snap.get(key) else {
			return false;
		};
		if flight.is_some_and(|w| !Weak::ptr_eq(w, current)) {
			return false;
		}
		let next = Arc::new(snap.without(key));
		let observed = s.compare_and_swap(&*snap, next);
		if Arc::ptr_eq(&snap, &observed) {
			return true;
		}
		snap = observed;
	}
}

struct Flight<K, V> {
	key: Arc<K>,
	shard: Arc<Shard<K, V>>,
	// Remains comparable with the map entry even after the last strong drop.
	identity: Weak<Self>,
	result: OnceCell<Arc<V>>,
}

// All published strong references pass through a caller guard. into_inner gives
// exactly one concurrent final drop the metadata needed to remove an abandoned flight.
struct Caller<K: Hash + Eq, V> {
	flight: Option<Arc<Flight<K, V>>>,
}

impl<K: Hash + Eq, V> Drop for Caller<K, V> {
	fn drop(&mut self) {
		if let Some(flight) = self.flight.take().and_then(Arc::into_inner)
			&& !flight.result.initialized()
		{
			unlink(&flight.shard, &flight.key, Some(&flight.identity));
		}
	}
}

impl<K: Hash + Eq, V> SingleFlight<K, V> {
	fn try_register(
		&self,
		key: impl Borrow<K> + Into<Arc<K>>,
	) -> Result<Arc<Flight<K, V>>, Arc<K>> {
		let generation = self.active.load();
		let shard = generation.shard(key.borrow());
		let mut snapshot = shard.load();
		// Validate each snapshot before using it. Once we join or publish a flight,
		// forget() may already have observed it, so it must stay in that generation.
		let generation_changed = || !Arc::ptr_eq(&generation, &self.active.load());
		if generation_changed() {
			return Err(key.into());
		}
		if let Some(active) = snapshot.get(key.borrow()).and_then(Weak::upgrade) {
			return Ok(active);
		}
		let key = key.into();
		let flight = Arc::new_cyclic(|identity| Flight {
			key: Arc::clone(&key),
			shard: Arc::clone(shard),
			identity: identity.clone(),
			result: OnceCell::new(),
		});
		loop {
			let next = snapshot.update(Arc::clone(&key), flight.identity.clone());
			let observed = shard.compare_and_swap(&*snapshot, Arc::new(next));
			if Arc::ptr_eq(&snapshot, &observed) {
				return Ok(flight);
			}
			snapshot = observed;
			if generation_changed() {
				return Err(key);
			}
			if let Some(active) = snapshot.get(&key).and_then(Weak::upgrade) {
				return Ok(active);
			}
		}
	}

	fn register(&self, key: K) -> Arc<Flight<K, V>> {
		let mut attempt = self.try_register(key);
		loop {
			match attempt {
				Ok(flight) => return flight,
				Err(key) => attempt = self.try_register(key),
			}
		}
	}

	/// Detaches the current flight for this key and reports whether one existed.
	/// A subsequent call may run concurrently with the detached flight.
	pub fn forget(&self, key: &K) -> bool {
		unlink(self.active.load().shard(key), key, None)
	}

	/// Runs one caller's initializer and shares its output with callers that
	/// joined the same flight. Use `V = Result<T, E>` to share failures as well.
	///
	/// Work runs in the caller that wins initialization and can borrow local
	/// data. After completion, a later call starts fresh. Recursively awaiting
	/// the same key in the same flight deadlocks.
	///
	/// # Cancellation safety
	///
	/// The initializer must tolerate interruption at a pending `.await` and
	/// be safe to retry from the beginning. If the active caller is cancelled
	/// or its initializer unwinds, a remaining waiter can run its own closure
	/// and repeat earlier side effects. Dropping a waiter only withdraws it.
	pub async fn work<F, Fut>(&self, key: K, init: F) -> Arc<V>
	where
		F: FnOnce() -> Fut,
		Fut: Future<Output = V>,
	{
		let mut caller = Caller { flight: None };
		let flight = caller.flight.insert(self.register(key));
		Arc::clone(
			flight
				.result
				.get_or_init(|| async {
					let result = Arc::new(init().await);
					unlink(&flight.shard, &flight.key, Some(&flight.identity));
					result
				})
				.await,
		)
	}
}
