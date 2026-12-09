# tokio-singleflight

[English](README.md)

在 Tokio 应用中按键合并重叠的异步任务。例如，当多个请求同时查询同一份用户资料时，仅由一个调用方实际获取，其余调用方共享结果。克隆 `SingleFlight` 实例即可在多个任务间共用同一注册表。

## 安装

需要 Rust 1.88 或更高版本。在项目的 `Cargo.toml` 中添加以下依赖。下方示例用到了 Tokio 的运行时、宏和通道特性。

```toml
[dependencies]
tokio-singleflight = "0.1"
tokio = { version = "1.5", features = ["rt", "macros", "sync"] }
```

## 用法

`work` 返回的 future 在首次被轮询时才会注册。如果先创建两个相同键的 future，再依次 `.await`，两次查询会分别执行。下面用 `tokio::join!` 并发轮询两个 future，并用通道让第二个调用在第一次查询完成前加入。最后的 `Arc::ptr_eq` 验证两个调用拿到了同一份结果。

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

## 取消安全

请确保每个初始化闭包都能在任意挂起的 `.await` 处被中断，并可安全地从头重试。`SingleFlight::work` 在调用者的任务中执行初始化闭包。如果该调用者被取消，或闭包因 panic 而展开栈，仍在等待的调用者中可以有一个接管，用自己的闭包从头执行。丢弃一个等待者的 future 只会撤回这一次等待。所有调用者都退出后，注册表会移除对应条目。

例如，服务端可能在调用方等待响应超时前就已接受写入请求，而接管的等待方可能会再次发起相同的写入。如果服务支持幂等键（idempotency key），建议为每次逻辑写入生成一个幂等键，并在所有调用方的初始化闭包中复用它，以便服务端对重试请求去重。

## 行为说明

- **结果共享**　同一批次的调用方都会收到 `Arc<V>`。将结果类型设为 `Result<T, E>` 即可同时共享带类型的错误。当前批次完成后，后续对同一键的调用会重新执行。
- **清理与分离**　`forget(&key)` 会将指定键的在途任务从注册表中分离，并返回该键原先是否存在。`clear()` 会分离所有在途任务。已加入原批次的调用方仍可继续完成或接管原任务，新的调用方则会开启独立的新批次。
- **并发与线程约束**　每个注册表分片由一把 `std::sync::Mutex` 保护。调用方在锁外执行初始化闭包、等待结果。键的 `Hash` 和 `Eq` 实现可能在持锁时执行，应避免在其中再次访问同一个注册表。若要跨线程共享 `SingleFlight` 实例，键和结果类型都必须满足 `Send + Sync`。在同一批次内递归等待同一个键会导致死锁。
