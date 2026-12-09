# tokio-singleflight

Coalesce overlapping asynchronous work by key in Tokio applications. For example, if several requests need the same user profile, one caller fetches it and the others share its result. Clone a `SingleFlight` group to use the same registry across tasks.

## Installation

Add the Git dependency to your application's `Cargo.toml`. The example also uses Tokio's runtime, macros, and channels.

```toml
[dependencies]
tokio-singleflight = { git = "https://github.com/Itsusinn/tokio-singleflight" }
tokio = { version = "1", features = ["rt", "macros", "sync"] }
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
    let (release, resume) = oneshot::channel();

    let first = group.work("user:42", || async {
        resume.await.unwrap();
        "Alice"
    });
    let second = async {
        release.send(()).unwrap();
        group.work("user:42", || async { "another lookup" }).await
    };

    let (a, b) = tokio::join!(biased; first, second);
    assert_eq!(*a, "Alice");
    assert!(Arc::ptr_eq(&a, &b));
}
```

## Behavior

- **Shared results.** Callers in the same flight receive an `Arc<V>`. Use `Result<T, E>` as the value to share typed errors as well. After the flight completes, a later call for the same key runs fresh.
- **Cancellation.** Work runs in the caller that starts it. If that caller is cancelled or its initializer unwinds, a waiting caller can take over with its own closure. Side effects performed before cancellation may repeat. When all callers leave, the key is removed.
- **Detaching flights.** `forget(&key)` detaches one flight and reports whether it existed. `clear()` detaches all flights. Existing callers can finish or take over their original flight while new callers start a separate one.
- **Concurrency.** Registry updates are lock-free and may retry under contention. Keys implement `Hash + Eq`. Sharing a group across threads requires both the key and the result to be `Send + Sync`. Recursively awaiting the same key in the same flight deadlocks.
