//! Reentrancy rule R10 (`on_async_worker`) and future poll wrapper with debug slow-poll watchdog.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};
#[cfg(debug_assertions)]
use std::time::{Duration, Instant};

thread_local! {
    static ASYNC_WORKER: Cell<bool> = const { Cell::new(false) };
}

/// Whether the current thread is an async worker (scheduler thread or inside an
/// `Exec::async_spawn` / `Exec::block_on_local` poll, ruling R10).
///
/// ```
/// assert!(!ouro_runtime::on_async_worker());
/// ```
#[must_use]
pub fn on_async_worker() -> bool {
    ASYNC_WORKER.get()
}

/// RAII guard that sets the thread-local async-worker flag and restores the previous value on drop.
pub(crate) struct AsyncWorkerGuard {
    prev: bool,
}

impl AsyncWorkerGuard {
    pub(crate) fn enter(value: bool) -> Self {
        let prev = ASYNC_WORKER.get();
        ASYNC_WORKER.set(value);
        Self { prev }
    }
}

impl Drop for AsyncWorkerGuard {
    fn drop(&mut self) {
        ASYNC_WORKER.set(self.prev);
    }
}

/// Future wrapper that enforces R10 (`on_async_worker() == true` during poll)
/// and runs the debug-build slow-poll watchdog (`runtime.slow_poll_warn_ms`).
pub(crate) struct PollGuardFuture<F> {
    name: &'static str,
    inner: Pin<Box<F>>,
}

impl<F: Future> PollGuardFuture<F> {
    pub(crate) fn new(name: &'static str, fut: F) -> Self {
        Self {
            name,
            inner: Box::pin(fut),
        }
    }
}

impl<F: Future> Future for PollGuardFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _guard = AsyncWorkerGuard::enter(true);

        #[cfg(debug_assertions)]
        let start = Instant::now();

        let poll = this.inner.as_mut().poll(cx);

        #[cfg(debug_assertions)]
        {
            let threshold_ms = crate::init::process_state()
                .map_or(5, |s| s.slow_poll_warn_ms.load(Ordering::Relaxed));
            let elapsed = start.elapsed();
            if elapsed > Duration::from_millis(u64::from(threshold_ms)) {
                let elapsed_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
                tracing::warn!(
                    job = this.name,
                    elapsed_us,
                    threshold_ms,
                    "slow future poll"
                );
            }
        }
        #[cfg(not(debug_assertions))]
        let _ = (this.name, Ordering::Relaxed);

        poll
    }
}
