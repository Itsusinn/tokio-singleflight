# tokio-singleflight

[简体中文](README.zh-CN.md)

Coalesce overlapping asynchronous work by key in Tokio applications. For example, if several requests need the same user profile, one caller fetches it and the others share its result. Clone a `SingleFlight` group to use the same registry across tasks.

## Installation

With Rust 1.88 or later, add these dependencies to your application's `Cargo.toml`. The example uses Tokio's runtime, macros, and channels.

```toml
[dependencies]
tokio-singleflight = "0.2"
tokio = { version = "1.5", features = ["rt", "macros", "sync"] }
```

## Usage

The channel keeps the first lookup in flight until the second caller is ready. Both callers then receive the same allocation.

```rust
use std::sync::Arc;
use tokio::sync::oneshot;
use tokio_singleflight::SingleFlight;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let group = SingleFlight::new();
    let (started, wait_for_start) = oneshot::channel();
    let (release, resume) = oneshot::channel();

    let first = group.work("user:42", || async {
        started.send(()).unwrap();
        resume.await.unwrap();
        "Alice"
    });
    let second = async {
        wait_for_start.await.unwrap();
        release.send(()).unwrap();
        group.work("user:42", || async { "another lookup" }).await
    };

    let (a, b) = tokio::join!(first, second);
    assert_eq!(*a, "Alice");
    assert!(Arc::ptr_eq(&a, &b));
}
```

## Cancellation safety

Write each initializer so it can be interrupted at a pending `.await` and safely retried from the beginning. `SingleFlight::work` runs the initializer in the caller. If that caller is cancelled or the initializer panics and unwinds, a remaining waiter can start its own initializer. Dropping a waiting caller withdraws only that caller. When all callers leave, the registry removes the flight.

For example, a service may accept a write just before the caller times out waiting for the response. A waiter taking over can issue the same write again. If the service supports idempotency keys, generate one per logical write and reuse it in every caller's initializer so the service can deduplicate the attempts.

## Behavior

- **Shared results.** Callers in the same flight receive an `Arc<V>`. Use `Result<T, E>` as the value to share typed errors as well. After the flight completes, a later call for the same key runs fresh.
- **Detaching flights.** `forget(&key)` detaches one flight and reports whether it existed. `clear()` detaches all flights. Existing callers can finish or take over their original flight while new callers start a separate one.
- **Concurrency.** Each registry shard uses a `std::sync::Mutex`. Callers run initializers and await results outside the lock. A key's `Hash` and `Eq` implementations can run under the lock and must avoid calling back into the same group. Sharing a group across threads requires both the key and the result to be `Send + Sync`. Recursively awaiting the same key in the same flight deadlocks.
