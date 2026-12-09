use std::{
	cell::Cell,
	future::{Future, pending},
	pin::Pin,
	rc::Rc,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
	task::{Context, Poll, Waker},
	time::Duration,
};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_singleflight::SingleFlight;

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
	future.poll(&mut Context::from_waker(Waker::noop()))
}

#[tokio::test]
async fn shares_typed_errors_and_starts_fresh_after_completion() {
	#[derive(Debug, PartialEq)]
	struct Failure(u8);

	let group = SingleFlight::new();
	let (release, resume) = oneshot::channel();
	let mut leader = Box::pin(group.work("dns", || async {
		resume.await.unwrap();
		Err::<(), _>(Failure(1))
	}));
	let mut follower = Box::pin(group.work("dns", || async { panic!("duplicate work") }));
	assert!(poll_once(leader.as_mut()).is_pending());
	assert!(poll_once(follower.as_mut()).is_pending());
	release.send(()).unwrap();
	let first = leader.await;
	assert!(group.is_empty());

	// A follower can consume the old result even after a new call completes.
	assert!(group.work("dns", || async { Ok(()) }).await.is_ok());
	let second = follower.await;
	assert_eq!(*first, Err(Failure(1)));
	assert!(Arc::ptr_eq(&first, &second));
}

#[tokio::test]
async fn cancellation_hands_off_and_dropped_followers_do_not_run() {
	let group = SingleFlight::new();
	let mut first = Box::pin(group.work(1, pending::<usize>));
	let mut withdrawn = Box::pin(group.work(1, || async { panic!("withdrawn") }));
	let mut next = Box::pin(group.work(1, || async { 17 }));
	assert!(poll_once(first.as_mut()).is_pending());
	assert!(poll_once(withdrawn.as_mut()).is_pending());
	assert!(poll_once(next.as_mut()).is_pending());
	drop(withdrawn);
	drop(first);
	assert_eq!(group.len(), 1);
	assert_eq!(*next.await, 17);
	assert!(group.is_empty());
}

#[tokio::test]
async fn a_key_that_is_send_but_not_sync_can_be_used_locally() {
	let key = std::marker::PhantomData::<Cell<()>>;
	let group = SingleFlight::new();
	let result = group.work(key, || async { 42 }).await;
	assert_eq!(*result, 42);
	assert!(group.is_empty());
}

type PauseHook = Cell<Option<Box<dyn FnOnce()>>>;
thread_local! {
	static ON_HASH: PauseHook = const { Cell::new(None) };
	static ON_KEY_COMPARE: PauseHook = const { Cell::new(None) };
	static ON_KEY_DROP: PauseHook = const { Cell::new(None) };
}

#[derive(Eq)]
struct Key;

impl Drop for Key {
	fn drop(&mut self) {
		if let Some(pause) = ON_KEY_DROP.take() {
			pause();
		}
	}
}

impl PartialEq for Key {
	fn eq(&self, _: &Self) -> bool {
		if let Some(pause) = ON_KEY_COMPARE.take() {
			pause();
		}
		true
	}
}

impl std::hash::Hash for Key {
	fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
		if let Some(pause) = ON_HASH.take() {
			pause();
		}
		state.write_u8(0);
	}
}

fn pause_at(
	hook: &'static std::thread::LocalKey<PauseHook>,
	first: impl FnOnce() + Send,
	second: impl FnOnce(),
) {
	use std::{sync::mpsc, thread};

	thread::scope(|scope| {
		let (paused, reached) = mpsc::channel();
		let (resume, resumed) = mpsc::channel();
		let worker = scope.spawn(move || {
			hook.set(Some(Box::new(move || {
				paused.send(()).unwrap();
				resumed.recv_timeout(Duration::from_secs(10)).unwrap();
			})));
			first();
		});
		reached.recv_timeout(Duration::from_secs(10)).unwrap();
		second();
		resume.send(()).unwrap();
		worker.join().unwrap();
	});
}

#[test]
fn detached_cleanup_does_not_rehash_other_keys() {
	#[derive(PartialEq, Eq)]
	struct CollidingKey(u8);
	static OTHER_HASHES: AtomicUsize = AtomicUsize::new(0);
	impl std::hash::Hash for CollidingKey {
		fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
			if self.0 != 0 {
				OTHER_HASHES.fetch_add(1, Ordering::Relaxed);
			}
			state.write_u8(0);
		}
	}

	let group = SingleFlight::new();
	let mut old = Box::pin(group.work(CollidingKey(0), pending::<()>));
	assert!(poll_once(old.as_mut()).is_pending());
	group.clear();
	// Fill the first bucket allocation of the same shard.
	let _active = [1, 2, 3].map(|id| {
		let mut work = Box::pin(group.work(CollidingKey(id), pending::<()>));
		assert!(poll_once(work.as_mut()).is_pending());
		work
	});
	OTHER_HASHES.store(0, Ordering::Relaxed);
	drop(old);
	assert_eq!(OTHER_HASHES.load(Ordering::Relaxed), 0);
	assert_eq!(group.len(), 3);
}

#[test]
fn stalled_cleanup_preserves_a_concurrent_replacement() {
	let group = SingleFlight::new();
	for clear in [false, true] {
		let mut old = Box::pin(group.work(Key, pending::<()>));
		assert!(poll_once(old.as_mut()).is_pending());
		let mut replacement = Box::pin(group.work(Key, pending::<()>));
		pause_at(
			&ON_HASH,
			|| drop(old),
			|| {
				if clear {
					group.clear();
				} else {
					assert!(group.forget(&Key));
				}
				assert!(poll_once(replacement.as_mut()).is_pending());
			},
		);
		let mut follower = Box::pin(group.work(Key, || async { panic!("replacement lost") }));
		assert!(poll_once(follower.as_mut()).is_pending());
		drop(follower);
		assert_eq!(group.len(), 1);
		drop(replacement);
		assert!(group.is_empty());
	}
}

#[test]
fn registration_crossing_clear_joins_the_new_flight() {
	let group = SingleFlight::new();
	let (finish_old, old_result) = oneshot::channel();
	let mut old = Box::pin(group.work(Key, || async { old_result.await.unwrap() }));
	assert!(poll_once(old.as_mut()).is_pending());
	let (finish_new, new_result) = oneshot::channel();
	let mut replacement = Box::pin(group.work(Key, || async { new_result.await.unwrap() }));
	let mut crossing = Box::pin(group.work(Key, || async { panic!("third initializer") }));

	// Pause before shard selection so clear and replacement can finish first.
	pause_at(
		&ON_HASH,
		|| assert!(poll_once(crossing.as_mut()).is_pending()),
		|| {
			group.clear();
			assert!(poll_once(replacement.as_mut()).is_pending());
			finish_old.send(1).unwrap();
			assert_eq!(poll_once(old.as_mut()), Poll::Ready(Arc::new(1)));
		},
	);
	finish_new.send(2).unwrap();
	let Poll::Ready(result) = poll_once(replacement.as_mut()) else {
		panic!("replacement did not complete")
	};
	let Poll::Ready(shared) = poll_once(crossing.as_mut()) else {
		panic!("crossing caller did not complete")
	};
	assert!(Arc::ptr_eq(&result, &shared));
	assert!(group.is_empty());
}

#[test]
fn forget_then_clear_does_not_register_a_joined_caller_again() {
	let group = SingleFlight::new();
	let mut old = Box::pin(group.work(Key, pending::<()>));
	assert!(poll_once(old.as_mut()).is_pending());
	let mut incoming = Box::pin(group.work(Key, pending::<()>));

	// A follower drops its redundant lookup key after acquiring the old flight.
	pause_at(
		&ON_KEY_DROP,
		|| assert!(poll_once(incoming.as_mut()).is_pending()),
		|| {
			drop(old);
			assert!(group.forget(&Key));
			group.clear();
		},
	);
	assert!(!group.forget(&Key), "the detached caller registered again");
	assert!(group.is_empty());
}

#[test]
fn panicking_lookup_key_drop_releases_the_joined_flight() {
	let group = SingleFlight::new();
	let leader_group = group.clone();
	let mut leader = Box::pin(async move { leader_group.work(Key, pending::<()>).await });
	assert!(poll_once(leader.as_mut()).is_pending());

	// The joining caller becomes the last owner while dropping its lookup key.
	ON_KEY_DROP.set(Some(Box::new(move || {
		drop(leader);
		panic!("lookup key drop");
	})));
	let mut follower = Box::pin(group.work(Key, pending::<()>));
	let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
		poll_once(follower.as_mut())
	}));
	assert!(result.is_err());
	drop(follower);
	assert!(group.is_empty());
}

#[test]
fn last_caller_exit_races_with_a_new_registration() {
	for exit_first in [false, true] {
		let group = SingleFlight::new();
		let mut old = Box::pin(group.work(Key, pending::<()>));
		assert!(poll_once(old.as_mut()).is_pending());
		let started = AtomicUsize::new(0);
		let mut incoming = Box::pin(group.work(Key, || {
			started.fetch_add(1, Ordering::Relaxed);
			pending::<()>()
		}));
		let mut register = || assert!(poll_once(incoming.as_mut()).is_pending());
		if exit_first {
			pause_at(&ON_HASH, register, || {
				drop(old);
				assert!(group.is_empty());
			});
		} else {
			register();
			assert_eq!(
				started.load(Ordering::Relaxed),
				0,
				"expected a waiting caller"
			);
			drop(old);
			assert_eq!(group.len(), 1);
		}

		assert!(poll_once(incoming.as_mut()).is_pending());
		assert_eq!(started.load(Ordering::Relaxed), 1);
		assert_eq!(group.len(), 1);
		let mut follower = Box::pin(group.work(Key, || async { panic!("incoming flight lost") }));
		assert!(poll_once(follower.as_mut()).is_pending());
		drop(follower);
		assert_eq!(group.len(), 1);
		drop(incoming);
		assert!(group.is_empty());
	}
}

#[tokio::test]
async fn callers_share_the_replacement_of_an_expired_entry() {
	let group = SingleFlight::new();
	let mut old = Box::pin(group.work(Key, pending::<usize>));
	assert!(poll_once(old.as_mut()).is_pending());
	let mut incoming = Box::pin(group.work(Key, || async { panic!("duplicate initializer") }));
	let (finish, result) = oneshot::channel();
	let mut replacement = Box::pin(group.work(Key, || async { result.await.unwrap() }));

	pause_at(
		&ON_HASH,
		|| drop(old),
		|| {
			// The weak entry is still present while its last caller is dropping.
			assert_eq!(group.len(), 1);
			assert!(poll_once(replacement.as_mut()).is_pending());
			assert!(poll_once(incoming.as_mut()).is_pending());
		},
	);
	finish.send(42).unwrap();
	assert!(Arc::ptr_eq(&replacement.await, &incoming.await));
	assert!(group.is_empty());
}

#[tokio::test]
async fn panicking_key_comparison_leaves_the_flight_available() {
	let group = SingleFlight::new();
	let (finish, result) = oneshot::channel();
	let mut leader = Box::pin(group.work(Key, || async { result.await.unwrap() }));
	assert!(poll_once(leader.as_mut()).is_pending());

	ON_KEY_COMPARE.set(Some(Box::new(|| panic!("key comparison"))));
	assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| group.forget(&Key))).is_err());

	let mut follower = Box::pin(group.work(Key, || async { panic!("lost leader") }));
	assert!(poll_once(follower.as_mut()).is_pending());
	finish.send(42).unwrap();
	assert!(Arc::ptr_eq(&leader.await, &follower.await));
	assert!(group.is_empty());
}

#[tokio::test]
async fn abandoned_unique_keys_are_removed() {
	let group = SingleFlight::new();
	for key in 0..128 {
		let mut a = Box::pin(group.work(key, pending::<()>));
		let mut b = Box::pin(group.work(key, pending::<()>));
		assert!(poll_once(a.as_mut()).is_pending());
		assert!(poll_once(b.as_mut()).is_pending());
		drop(a);
		drop(b);
	}
	assert!(group.is_empty());
}

#[test]
fn size_reads_make_progress_while_keys_turn_over() {
	use std::{
		sync::{Barrier, atomic::AtomicBool, mpsc},
		thread,
	};

	const WRITERS: usize = 4;
	let group = SingleFlight::new();
	let mut anchor = Box::pin(group.work(WRITERS, pending::<()>));
	assert!(poll_once(anchor.as_mut()).is_pending());
	let started = Barrier::new(WRITERS + 1);
	let stop = AtomicBool::new(false);
	thread::scope(|scope| {
		for key in 0..WRITERS {
			let (group, started, stop) = (&group, &started, &stop);
			scope.spawn(move || {
				let register = || {
					let mut work = Box::pin(group.work(key, pending::<()>));
					assert!(poll_once(work.as_mut()).is_pending());
					work
				};
				let first = register();
				started.wait();
				drop(first);
				while !stop.load(Ordering::Relaxed) {
					drop(register());
				}
			});
		}
		started.wait();
		let (done, finished) = mpsc::channel();
		let group = &group;
		scope.spawn(move || {
			for _ in 0..256 {
				assert!((1..=WRITERS + 1).contains(&group.len()));
				assert!(!group.is_empty());
			}
			let _ = done.send(());
		});
		let result = finished.recv_timeout(Duration::from_secs(10));
		stop.store(true, Ordering::Relaxed);
		result.expect("size reads stalled under write traffic");
	});
	assert_eq!(group.len(), 1);
	drop(anchor);
	assert!(group.is_empty());
}

#[test]
fn concurrent_final_drops_release_the_registered_key() {
	let group = SingleFlight::new();
	let key = Arc::new(42);
	let mut leader = Box::pin(group.work(key.clone(), pending::<()>));
	let mut follower = Box::pin(group.work(key.clone(), pending::<()>));
	assert!(poll_once(leader.as_mut()).is_pending());
	assert!(poll_once(follower.as_mut()).is_pending());
	let ready = std::sync::Barrier::new(2);
	std::thread::scope(|scope| {
		scope.spawn(|| {
			ready.wait();
			drop(leader);
		});
		ready.wait();
		drop(follower);
	});
	assert!(group.is_empty());
	assert_eq!(Arc::strong_count(&key), 1);
}

#[tokio::test]
async fn forget_isolates_old_waiters_and_replacements() {
	let group = SingleFlight::new();
	let mut leader = Box::pin(group.work(1, pending::<usize>));
	let mut follower = Box::pin(group.work(1, || async { 10 }));
	assert!(poll_once(leader.as_mut()).is_pending());
	assert!(poll_once(follower.as_mut()).is_pending());
	assert!(group.forget(&1));
	assert!(!group.forget(&1));
	let (release, resume) = oneshot::channel();
	let mut replacement = Box::pin(group.work(1, || async { resume.await.unwrap() }));
	assert!(poll_once(replacement.as_mut()).is_pending());
	drop(leader);
	assert_eq!(*follower.await, 10);
	assert_eq!(group.len(), 1);
	let mut late = Box::pin(group.work(1, || async { panic!("removed replacement") }));
	assert!(poll_once(late.as_mut()).is_pending());
	release.send(20).unwrap();
	assert!(Arc::ptr_eq(&replacement.await, &late.await));
	assert!(group.is_empty());
}

#[tokio::test]
async fn clear_detaches_all_keys_including_borrowed_non_send_work() {
	let local = Rc::new(Cell::new(0));
	let group = SingleFlight::new();
	let (release, resume) = oneshot::channel();
	let mut old = Box::pin(group.work("a", || async {
		resume.await.unwrap();
		local.set(1);
		&local
	}));
	let mut other = Box::pin(group.work("b", pending));
	assert!(poll_once(old.as_mut()).is_pending());
	assert!(poll_once(other.as_mut()).is_pending());
	assert_eq!(group.len(), 2);
	group.clear();
	assert!(group.is_empty());
	let mut new = Box::pin(group.work("a", pending));
	assert!(poll_once(new.as_mut()).is_pending());
	release.send(()).unwrap();
	assert_eq!(old.await.get(), 1);
	drop(other);
	assert_eq!(group.len(), 1);
	drop(new);
	assert!(group.is_empty());
}

#[tokio::test]
async fn a_panicking_initializer_releases_the_key() {
	let group = SingleFlight::new();
	let (started, entered) = oneshot::channel();
	let (release, resume) = oneshot::channel();
	let other = group.clone();
	let task = tokio::spawn(async move {
		other
			.work(0, || async {
				started.send(()).unwrap();
				resume.await.unwrap();
				panic!("initializer panic")
			})
			.await
	});
	entered.await.unwrap();
	let mut follower = Box::pin(group.work(0, || async { 42 }));
	assert!(poll_once(follower.as_mut()).is_pending());
	release.send(()).unwrap();
	assert!(task.await.unwrap_err().is_panic());
	assert_eq!(*follower.await, 42);
	assert!(group.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abort_after_clear_hands_off_only_within_the_old_registry() {
	let group = SingleFlight::new();
	let old_group = group.clone();
	let (started, entered) = oneshot::channel();
	let leader = tokio::spawn(async move {
		old_group
			.work("key", || async {
				started.send(()).unwrap();
				pending::<u32>().await
			})
			.await
	});
	entered.await.unwrap();
	let mut old_follower = Box::pin(group.work("key", || async { 1 }));
	assert!(poll_once(old_follower.as_mut()).is_pending());

	group.clear();
	let (release, resume) = oneshot::channel();
	let mut replacement = Box::pin(group.work("key", || async { resume.await.unwrap() }));
	assert!(poll_once(replacement.as_mut()).is_pending());
	leader.abort();
	assert!(leader.await.unwrap_err().is_cancelled());
	assert_eq!(*old_follower.await, 1);
	assert_eq!(group.len(), 1);

	let mut new_follower = Box::pin(group.work("key", || async { panic!("lost replacement") }));
	assert!(poll_once(new_follower.as_mut()).is_pending());
	release.send(2).unwrap();
	let result = replacement.await;
	assert_eq!(*result, 2);
	assert!(Arc::ptr_eq(&result, &new_follower.await));
	assert!(group.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_callers_run_one_initializer_per_key() {
	tokio::time::timeout(Duration::from_secs(10), async {
		let group = SingleFlight::new();
		let calls = Arc::new(AtomicUsize::new(0));
		let releases = Arc::new([Notify::new(), Notify::new()]);
		let (joined, mut arrivals) = mpsc::unbounded_channel();
		let mut tasks = Vec::new();
		for i in 0..32 {
			let (group, calls, releases, joined) = (
				group.clone(),
				calls.clone(),
				releases.clone(),
				joined.clone(),
			);
			tasks.push(tokio::spawn(async move {
				let key = i % 2;
				let mut work = Box::pin(group.work(key, || async {
					calls.fetch_add(1, Ordering::Relaxed);
					releases[key].notified().await;
					key
				}));
				assert!(poll_once(work.as_mut()).is_pending());
				joined.send(()).unwrap();
				work.await
			}));
		}
		for _ in 0..32 {
			arrivals.recv().await.unwrap();
		}
		assert_eq!(calls.load(Ordering::Relaxed), 2);
		assert_eq!(group.len(), 2);
		for release in releases.iter() {
			release.notify_one();
		}
		for (i, task) in tasks.into_iter().enumerate() {
			assert_eq!(*task.await.unwrap(), i % 2);
		}
		assert_eq!(calls.load(Ordering::Relaxed), 2);
		assert!(group.is_empty());
	})
	.await
	.unwrap();
}
