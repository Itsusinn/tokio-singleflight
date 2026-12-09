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

use arc_swap::{ArcSwap, Guard};
use imbl::HashMap;
use std::{future::Future, hash::Hash, sync::Arc};
use tokio::sync::OnceCell;

/// A group of in-flight computations. Cloning a group shares its registry.
///
/// Registry changes publish an immutable snapshot with a lock-free
/// compare-and-swap. Concurrent writers may retry. Sharing a group across
/// threads requires both the key and the result to be `Send + Sync`.
/// Single-threaded callers can use local types.
pub struct SingleFlight<K, V> {
	registry: Arc<ArcSwap<Registry<K, V>>>,
}

type Registry<K, V> = HashMap<Arc<K>, Entry<V>>;

struct Entry<V> {
	cell: Arc<OnceCell<Arc<V>>>,
	callers: usize,
}

impl<V> Clone for Entry<V> {
	fn clone(&self) -> Self {
		Self {
			cell: Arc::clone(&self.cell),
			callers: self.callers,
		}
	}
}

// Each registered future owns a guard, including followers that never run their
// initializer. Dropping the final future also cleans up an unfinished flight.
struct Registration<'a, K: Eq + Hash, V> {
	group: &'a SingleFlight<K, V>,
	key: Arc<K>,
	cell: Arc<OnceCell<Arc<V>>>,
}

impl<K, V> SingleFlight<K, V> {
	/// Creates an empty group.
	pub fn new() -> Self {
		Self {
			registry: Arc::new(ArcSwap::from_pointee(Registry::new())),
		}
	}

	/// Returns the number of keys currently available for callers to join.
	pub fn len(&self) -> usize {
		self.registry.load().len()
	}

	/// Returns whether the registry is empty.
	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	/// Detaches all registered flights in one operation. Existing callers can
	/// finish or take over their original computation.
	pub fn clear(&self) {
		self.registry.store(Arc::new(Registry::new()));
	}
}

impl<K: Eq + Hash, V> SingleFlight<K, V> {
	// The edit can be replayed. Only return the result of the winning snapshot.
	// None means the operation finished by inspecting the snapshot alone.
	fn update<R>(&self, edit: impl Fn(&Registry<K, V>) -> (Option<Registry<K, V>>, R)) -> R {
		let mut current = self.registry.load_full();
		loop {
			let (next, result) = edit(&current);
			let Some(next) = next else { return result };
			let observed = self.registry.compare_and_swap(&current, Arc::new(next));
			if Arc::ptr_eq(&current, &observed) {
				return result;
			}
			current = Guard::into_inner(observed);
		}
	}

	/// Detaches the current flight for this key and reports whether one existed.
	/// A subsequent call may run concurrently with the detached flight.
	pub fn forget(&self, key: &K) -> bool {
		self.update(|current| match current.extract(key) {
			Some((_, next)) => (Some(next), true),
			None => (None, false),
		})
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
		let key = Arc::new(key);
		let cell = self.update(|current| {
			let mut next = current.clone();
			let entry = next.entry(Arc::clone(&key)).or_insert_with(|| Entry {
				cell: Arc::new(OnceCell::new()),
				callers: 0,
			});
			entry.callers += 1;
			let cell = Arc::clone(&entry.cell);
			(Some(next), cell)
		});
		let registration = Registration {
			group: self,
			key,
			cell,
		};
		Arc::clone(
			registration
				.cell
				.get_or_init(|| async { Arc::new(init().await) })
				.await,
		)
	}
}

impl<K: Eq + Hash, V> Drop for Registration<'_, K, V> {
	fn drop(&mut self) {
		self.group.update(|current| {
			let Some(entry) = current.get(&self.key) else {
				return (None, ());
			};
			// Recheck identity on every CAS retry, including after forget or clear.
			if !Arc::ptr_eq(&entry.cell, &self.cell) {
				return (None, ());
			}
			let next = if entry.callers == 1 || self.cell.initialized() {
				current.without(&self.key)
			} else {
				current.update(
					Arc::clone(&self.key),
					Entry {
						cell: Arc::clone(&self.cell),
						callers: entry.callers - 1,
					},
				)
			};
			(Some(next), ())
		});
	}
}

impl<K, V> Clone for SingleFlight<K, V> {
	fn clone(&self) -> Self {
		Self {
			registry: Arc::clone(&self.registry),
		}
	}
}

impl<K, V> Default for SingleFlight<K, V> {
	fn default() -> Self {
		Self::new()
	}
}
