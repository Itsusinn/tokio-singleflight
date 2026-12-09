//! Single-mutex control derived from tokio-singleflight at 54a74f6.
#![forbid(unsafe_code)]
use std::{
	collections::HashMap,
	future::Future,
	hash::Hash,
	mem,
	sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
};
use tokio::sync::OnceCell;

type Registry<K, V> = Mutex<HashMap<Arc<K>, Weak<Flight<K, V>>>>;

pub struct SingleFlight<K, V> {
	active: Arc<Registry<K, V>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
	// A key's Hash or Eq implementation may unwind while the map is locked.
	mutex.lock().unwrap_or_else(PoisonError::into_inner)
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
	pub fn new() -> Self {
		Self {
			active: Arc::new(Mutex::default()),
		}
	}

	pub fn clear(&self) {
		let detached = mem::take(&mut *lock(&self.active));
		drop(detached);
	}

	pub fn len(&self) -> usize {
		lock(&self.active).len()
	}
	pub fn is_empty(&self) -> bool {
		lock(&self.active).is_empty()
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
		let mut shard = lock(&self.group.active);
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
		let mut shard = lock(&self.active);
		if shard
			.get(&flight.key)
			.is_some_and(|registered| Weak::ptr_eq(registered, &flight.identity))
		{
			let detached = shard.remove_entry(&flight.key);
			drop(shard);
			drop(detached);
		}
	}

	pub fn forget(&self, key: &K) -> bool {
		let detached = lock(&self.active).remove_entry(key);
		detached.is_some()
	}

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
