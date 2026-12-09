use std::{
	alloc::{GlobalAlloc, Layout, System},
	cell::Cell,
	future::{Future, poll_fn},
	hint::black_box,
	sync::atomic::{AtomicUsize, Ordering},
	task::{Context, Poll, Waker},
};
include!(concat!(env!("OUT_DIR"), "/shard_variants.rs"));

struct Counter;
static BYTES: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: Counter = Counter;
// SAFETY: Every operation forwards the original pointer and layout to System.
// Accounting uses atomics and never allocates.
unsafe impl GlobalAlloc for Counter {
	unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
		let ptr = unsafe { System.alloc(layout) };
		if !ptr.is_null() {
			BYTES.fetch_add(layout.size(), Ordering::Relaxed);
		}
		ptr
	}
	unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
		let ptr = unsafe { System.alloc_zeroed(layout) };
		if !ptr.is_null() {
			BYTES.fetch_add(layout.size(), Ordering::Relaxed);
		}
		ptr
	}
	unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
		unsafe {
			System.dealloc(ptr, layout);
		}
		BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
	}
	unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
		let out = unsafe { System.realloc(ptr, layout, size) };
		if !out.is_null() {
			BYTES.fetch_add(size, Ordering::Relaxed);
			BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
		}
		out
	}
}
fn live() -> usize {
	BYTES.load(Ordering::Relaxed)
}

struct Reading {
	handle: usize,
	fresh: usize,
	active: usize,
	drained: usize,
	cleared: usize,
}

macro_rules! probe {
	($function:ident, $group:ty) => {
		fn $function(keys: usize) -> Reading {
			let mut cx = Context::from_waker(Waker::noop());
			let ready = &Cell::new(false);
			let baseline = live();
			let group = <$group>::new();
			let fresh = live() - baseline;
			let handle = std::mem::size_of_val(&group);
			let clone = group.clone();
			black_box(&clone);
			assert_eq!(live() - baseline, fresh);
			drop(clone);
			let mut calls: Vec<_> = (0..keys as u64)
				.map(|key| {
					Box::pin(group.work(key, move || {
						poll_fn(move |_| {
							if ready.get() {
								Poll::Ready(key)
							} else {
								Poll::Pending
							}
						})
					}))
				})
				.collect();
			// Exclude the harness vector and the boxes that hold its futures.
			let before_poll = live();
			for call in &mut calls {
				assert!(call.as_mut().poll(&mut cx).is_pending());
			}
			let active = fresh + (live() - before_poll);
			assert_eq!(group.len(), keys);
			ready.set(true);
			for (key, call) in calls.iter_mut().enumerate() {
				let Poll::Ready(out) = call.as_mut().poll(&mut cx) else {
					panic!("lost result")
				};
				assert_eq!(*out, key as u64);
			}
			drop(calls);
			let drained = live() - baseline;
			assert!(group.is_empty());
			group.clear();
			let cleared = live() - baseline;
			assert_eq!(cleared, fresh);
			drop(group);
			assert_eq!(live(), baseline);
			Reading {
				handle,
				fresh,
				active,
				drained,
				cleared,
			}
		}
	};
}
probe!(direct, tokio_singleflight_unsharded::SingleFlight<u64,u64>);
probe!(one, shards1::SingleFlight<u64,u64>);
probe!(two, shards2::SingleFlight<u64,u64>);
probe!(four, shards4::SingleFlight<u64,u64>);
probe!(eight, shards8::SingleFlight<u64,u64>);
probe!(sixteen, shards16::SingleFlight<u64,u64>);
probe!(thirty_two, tokio_singleflight::SingleFlight<u64,u64>);

type Measure = fn(usize) -> Reading;

fn main() {
	let methods: [(&str, Measure); 7] = [
		("direct", direct),
		("1", one),
		("2", two),
		("4", four),
		("8", eight),
		("16", sixteen),
		("32", thirty_two),
	];
	println!(
		"round,shards,keys,handle_bytes,fresh_heap_bytes,active_heap_bytes,drained_heap_bytes,cleared_heap_bytes"
	);
	for (name, measure) in methods {
		for keys in [0, 1, 8, 32, 128, 768, 1024, 10000] {
			for round in 1..=31 {
				let r = measure(keys);
				println!(
					"{round},{name},{keys},{},{},{},{},{}",
					r.handle, r.fresh, r.active, r.drained, r.cleared
				);
			}
		}
	}
}
