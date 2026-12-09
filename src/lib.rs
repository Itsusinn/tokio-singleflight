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
	future::Future,
	hash::{BuildHasher, Hash, RandomState},
	sync::{Arc, Weak},
};
use tokio::sync::OnceCell;

type Cell<V> = OnceCell<Arc<V>>;
type Map<K, V> = HashMap<Arc<K>, Weak<Cell<V>>>;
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
	shards: [Shard<K, V>; SHARDS],
}

impl<K, V> Table<K, V> {
	fn new() -> Self {
		Self {
			hash: RandomState::new(),
			shards: std::array::from_fn(|_| ArcSwap::from_pointee(Map::new())),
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
			active: Arc::new(ArcSwap::from_pointee(Table::new())),
		}
	}

	/// Detaches all registered flights in one operation. Existing callers can
	/// finish or take over their original computation.
	pub fn clear(&self) {
		self.active.store(Arc::new(Table::new()));
	}

	/// Returns the number of keys currently available for callers to join.
	pub fn len(&self) -> usize {
		loop {
			let generation = self.active.load();
			// Verify that all shard snapshots coexisted in this generation.
			let captured = generation.shards.each_ref().map(Shard::load_full);
			if generation
				.shards
				.iter()
				.zip(&captured)
				.all(|(s, old)| Arc::ptr_eq(&s.load(), old))
				&& Arc::ptr_eq(&generation, &self.active.load())
			{
				return captured.iter().map(|s| s.len()).sum();
			}
		}
	}

	/// Returns whether the registry is empty.
	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

fn unlink<K: Hash + Eq, V>(s: &Shard<K, V>, key: &K, flight: Option<&Weak<Cell<V>>>) -> bool {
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

struct Join<'a, K: Hash + Eq, V> {
	// Rust drops the strong reference before Cleanup examines the weak count.
	cell: Arc<Cell<V>>,
	cleanup: Cleanup<'a, K, V>,
}

struct Cleanup<'a, K: Hash + Eq, V> {
	shard: &'a Shard<K, V>,
	key: Arc<K>,
	cell: Weak<Cell<V>>,
	finished: bool,
}

impl<K: Hash + Eq, V> Drop for Cleanup<'_, K, V> {
	fn drop(&mut self) {
		if !self.finished && self.cell.strong_count() == 0 {
			unlink(self.shard, &*self.key, Some(&self.cell));
		}
	}
}

fn existing<K: Hash + Eq, V>(snap: &Map<K, V>, key: &K) -> Option<(Arc<K>, Arc<Cell<V>>)> {
	let (stored, w) = snap.get_key_value(key)?;
	Some((stored.clone(), w.upgrade()?))
}

fn join<K: Hash + Eq, V>(s: &Shard<K, V>, key: K) -> (Arc<K>, Arc<Cell<V>>) {
	let mut snap = s.load();
	if let Some(pair) = existing(&snap, &key) {
		return pair;
	}
	let key = Arc::new(key);
	let cell = Arc::new(OnceCell::new());
	loop {
		let next = snap.update(key.clone(), Arc::downgrade(&cell));
		let observed = s.compare_and_swap(&*snap, Arc::new(next));
		if Arc::ptr_eq(&snap, &observed) {
			return (key, cell);
		}
		snap = observed;
		if let Some(pair) = existing(&snap, &key) {
			return pair;
		}
	}
}

impl<K: Hash + Eq, V> SingleFlight<K, V> {
	/// Detaches the current flight for this key and reports whether one existed.
	/// A subsequent call may run concurrently with the detached flight.
	pub fn forget(&self, key: &K) -> bool {
		unlink(self.active.load().shard(key), key, None)
	}

	/// Runs one caller's initializer and shares its output with callers that
	/// joined the same flight. Use `V = Result<T, E>` to share failures as well.
	///
	/// Work runs in the caller that wins initialization and can borrow local
	/// data. If that caller is cancelled or unwinds, a remaining caller can
	/// run its own initializer. Side effects before cancellation may repeat.
	/// Dropping a follower only withdraws that caller. After completion, a
	/// later call starts fresh. Recursively awaiting the same key in the same
	/// flight deadlocks.
	pub async fn work<F, Fut>(&self, key: K, init: F) -> Arc<V>
	where
		F: FnOnce() -> Fut,
		Fut: Future<Output = V>,
	{
		let generation = self.active.load_full();
		let shard = generation.shard(&key);
		let (key, cell) = join(shard, key);
		let weak = Arc::downgrade(&cell);
		let mut caller = Join {
			cell,
			cleanup: Cleanup {
				shard,
				key,
				cell: weak,
				finished: false,
			},
		};
		let result = caller
			.cell
			.get_or_init(|| async {
				let v = Arc::new(init().await);
				unlink(shard, &*caller.cleanup.key, Some(&caller.cleanup.cell));
				v
			})
			.await
			.clone();
		caller.cleanup.finished = true;
		result
	}
}
