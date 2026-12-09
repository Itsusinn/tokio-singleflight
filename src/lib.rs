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
use std::{
	collections::HashMap,
	future::Future,
	hash::{BuildHasher, Hash, RandomState},
	mem,
	sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
};
use tokio::sync::OnceCell;

type Shard<K, V> = Mutex<HashMap<Arc<K>, Weak<Flight<K, V>>>>;
const SHARDS: usize = 32;

/// A group of in-flight computations. Cloning a group shares its registry.
///
/// A mutex protects each registry shard. Initializers run outside the locks.
/// Key comparisons and hashing may run under a shard lock and must avoid
/// re-entering the same registry.
/// Sharing a group across threads requires both the key and the result to be
/// `Send + Sync`. Single-threaded callers can use local types.
pub struct SingleFlight<K, V> {
	active: Arc<Table<K, V>>,
}

struct Table<K, V> {
	hash: RandomState,
	shards: [Shard<K, V>; SHARDS],
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
	// A key's Hash or Eq implementation may unwind while the map is locked.
	mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<K, V> Table<K, V> {
	fn new() -> Self {
		Self {
			hash: RandomState::new(),
			shards: std::array::from_fn(|_| Mutex::default()),
		}
	}
	fn shard(&self, key: &K) -> &Shard<K, V>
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
			active: Arc::new(Table::new()),
		}
	}

	/// Detaches all registered flights in one operation. Existing callers can
	/// finish or take over their original computation.
	pub fn clear(&self) {
		// Take all locks in index order so the detach is atomic across shards.
		let mut shards = self.active.shards.each_ref().map(lock);
		let detached = shards.each_mut().map(|shard| mem::take(&mut **shard));
		drop(shards);
		drop(detached);
	}

	/// Counts registered keys in one pass over the shards.
	/// Each shard is read once. Concurrent changes across shards can make the
	/// count approximate. With no concurrent changes the count is exact.
	pub fn len(&self) -> usize {
		self.active
			.shards
			.iter()
			.map(|shard| lock(shard).len())
			.sum()
	}

	/// Checks whether every shard is observed empty.
	/// As with [`Self::len`], concurrent changes can affect the observation.
	pub fn is_empty(&self) -> bool {
		self.active
			.shards
			.iter()
			.all(|shard| lock(shard).is_empty())
	}
}

struct Flight<K, V> {
	key: Arc<K>,
	// Remains comparable with the map entry even after the last strong drop.
	identity: Weak<Self>,
	result: OnceCell<Arc<V>>,
}

// All published strong references pass through a caller guard. into_inner gives
// exactly one concurrent final drop the metadata needed to remove an abandoned flight.
struct Caller<'a, K: Hash + Eq, V> {
	group: &'a SingleFlight<K, V>,
	flight: Option<Arc<Flight<K, V>>>,
}

impl<K: Hash + Eq, V> Drop for Caller<'_, K, V> {
	fn drop(&mut self) {
		if let Some(flight) = self.flight.take().and_then(Arc::into_inner)
			&& !flight.result.initialized()
		{
			self.group.unlink(&flight);
		}
	}
}

impl<K: Hash + Eq, V> Caller<'_, K, V> {
	fn register(&mut self, key: K) -> &Flight<K, V> {
		let mut shard = lock(self.group.active.shard(&key));
		if let Some(active) = shard.get(&key).and_then(Weak::upgrade) {
			// Guard the joined flight before the redundant key's destructor runs.
			return self.flight.insert(active);
		}
		let key = Arc::new(key);
		let flight = Arc::new_cyclic(|identity| Flight {
			key: Arc::clone(&key),
			identity: identity.clone(),
			result: OnceCell::new(),
		});
		shard.insert(key, flight.identity.clone());
		self.flight.insert(flight)
	}
}

impl<K: Hash + Eq, V> SingleFlight<K, V> {
	fn unlink(&self, flight: &Flight<K, V>) {
		let mut shard = lock(self.active.shard(&flight.key));
		if shard
			.get(&flight.key)
			.is_some_and(|registered| Weak::ptr_eq(registered, &flight.identity))
		{
			let detached = shard.remove_entry(&flight.key);
			drop(shard);
			drop(detached);
		}
	}

	/// Detaches the current flight for this key and reports whether one existed.
	/// A subsequent call may run concurrently with the detached flight.
	pub fn forget(&self, key: &K) -> bool {
		let detached = lock(self.active.shard(key)).remove_entry(key);
		detached.is_some()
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
		let mut caller = Caller {
			group: self,
			flight: None,
		};
		let flight = caller.register(key);
		Arc::clone(
			flight
				.result
				.get_or_init(|| async {
					let result = Arc::new(init().await);
					self.unlink(flight);
					result
				})
				.await,
		)
	}
}
