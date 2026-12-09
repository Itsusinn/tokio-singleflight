use std::{
	future::Future,
	io::{self, Write},
	sync::Arc,
	time::{Duration, Instant},
};
use tokio::sync::{Barrier, watch};

const WORKERS: usize = 8;
const CONCURRENCY: [usize; 4] = [1, 8, 32, 128];
const ROUNDS: usize = 6;
const MEASURE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy)]
enum Implementation {
	Unsharded,
	TokioSingleflight,
	SingleflightAsync,
}

impl Implementation {
	fn name(self) -> &'static str {
		match self {
			Self::Unsharded => "one-mutex",
			Self::TokioSingleflight => "32-shards",
			Self::SingleflightAsync => "singleflight-async",
		}
	}
}

enum Group {
	Unsharded(tokio_singleflight_unsharded::SingleFlight<u64, u64>),
	TokioSingleflight(tokio_singleflight::SingleFlight<u64, u64>),
	SingleflightAsync(singleflight_async::SingleFlight<u64, u64>),
}

impl Group {
	async fn work<F: Future<Output = u64>>(&self, key: u64, init: impl FnOnce() -> F) -> u64 {
		match self {
			Self::Unsharded(group) => *group.work(key, init).await,
			Self::TokioSingleflight(group) => *group.work(key, init).await,
			Self::SingleflightAsync(group) => group.work(key, init).await,
		}
	}
}

struct Sample {
	latencies: Vec<u64>,
	executions: u64,
	finished: Instant,
}

async fn measure(
	implementation: Implementation,
	hot: bool,
	concurrency: usize,
	duration: Duration,
) -> (Vec<u64>, u64, Duration) {
	let group = Arc::new(match implementation {
		Implementation::Unsharded => {
			Group::Unsharded(tokio_singleflight_unsharded::SingleFlight::new())
		}
		Implementation::TokioSingleflight => {
			Group::TokioSingleflight(tokio_singleflight::SingleFlight::new())
		}
		Implementation::SingleflightAsync => {
			Group::SingleflightAsync(singleflight_async::SingleFlight::new())
		}
	});
	let ready = Arc::new(Barrier::new(concurrency + 1));
	let (start_tx, start_rx) = watch::channel(None::<Instant>);
	let mut tasks = Vec::with_capacity(concurrency);
	for id in 0..concurrency {
		let (group, ready, mut start_rx) = (group.clone(), ready.clone(), start_rx.clone());
		tasks.push(tokio::spawn(async move {
			let mut latencies = Vec::new();
			let mut executions = 0;
			ready.wait().await;
			start_rx.changed().await.unwrap();
			let deadline = start_rx.borrow().unwrap() + duration;
			let mut key = if hot { 0 } else { id as u64 };
			let mut finished = Instant::now();
			loop {
				let before = Instant::now();
				if before >= deadline {
					break;
				}
				let value = group
					.work(key, || async {
						executions += 1;
						tokio::task::yield_now().await;
						key
					})
					.await;
				finished = Instant::now();
				assert_eq!(value, key);
				latencies.push((finished - before).as_nanos() as u64);
				if !hot {
					key += concurrency as u64;
				}
			}
			Sample {
				latencies,
				executions,
				finished,
			}
		}));
	}
	ready.wait().await;
	let start = Instant::now();
	start_tx.send(Some(start)).unwrap();
	let mut latencies = Vec::new();
	let mut executions = 0;
	let mut end = start;
	for task in tasks {
		let result = task.await.unwrap();
		latencies.extend(result.latencies);
		executions += result.executions;
		end = end.max(result.finished);
	}
	assert!(executions > 0 && executions <= latencies.len() as u64);
	if !hot || concurrency == 1 {
		assert_eq!(executions, latencies.len() as u64);
	}
	(latencies, executions, end - start)
}

fn main() {
	let runtime = tokio::runtime::Builder::new_multi_thread()
		.worker_threads(WORKERS)
		.build()
		.unwrap();
	println!(
		"round,scenario,concurrency,implementation,requests,executions,elapsed_s,requests_per_s,p99_us"
	);
	runtime.block_on(async {
		for round in 0..=ROUNDS {
			// Preheat every configuration, then rotate cases and cover all six implementation orders.
			let duration = if round == 0 {
				Duration::from_millis(350)
			} else {
				MEASURE
			};
			for offset in 0..CONCURRENCY.len() * 2 {
				let case = (offset + round) % (CONCURRENCY.len() * 2);
				let concurrency = CONCURRENCY[case / 2];
				let hot = case.is_multiple_of(2);
				let mut order = [
					Implementation::TokioSingleflight,
					Implementation::Unsharded,
					Implementation::SingleflightAsync,
				];
				let order_id = (round + case) % 6;
				order.rotate_left(order_id % 3);
				if order_id >= 3 {
					order.reverse();
				}
				for implementation in order {
					let (mut samples, executions, elapsed) =
						measure(implementation, hot, concurrency, duration).await;
					if round == 0 {
						continue;
					}
					let requests = samples.len();
					let index = (requests * 99).div_ceil(100) - 1;
					let p99 = *samples.select_nth_unstable(index).1 as f64 / 1_000.0;
					let seconds = elapsed.as_secs_f64();
					let scenario = if hot { "hot" } else { "distinct" };
					println!(
						"{round},{scenario},{concurrency},{},{requests},{executions},{seconds:.9},{:.2},{p99:.3}",
						implementation.name(),
						requests as f64 / seconds
					);
					io::stdout().flush().unwrap();
				}
			}
		}
	});
}
