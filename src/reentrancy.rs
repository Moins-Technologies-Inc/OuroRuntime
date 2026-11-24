//! Reentrancy rule R10 (`on_async_worker`, I7), pool-thread tracking (I11), and
//! zero-allocation inline future poll wrapper with debug slow-poll watchdog (D1-F3).

use std::cell::Cell;
use std::future::Future;
#[cfg(debug_assertions)]
use std::sync::atomic::Ordering;
#[cfg(debug_assertions)]
use std::time::{Duration, Instant};

use crate::error::Trace;

thread_local! {
    static ASYNC_WORKER: Cell<bool> = const { Cell::new(false) };
    static ON_POOL_THREAD: Cell<bool> = const { Cell::new(false) };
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

/// Whether the current thread is executing inside an `ouro-runtime` blocking pool job
/// or `Serial` batch handler (used by invariant I11 for truthful shutdown).
pub(crate) fn on_pool_thread() -> bool {
    ON_POOL_THREAD.get()
}

/// Shared R10 guard helper called at the very top of every blocking facade (invariant I7).
///
/// Returns `Some(Trace)` and logs an `ERROR` event with `role`, `location`, `error`, `chain`,
/// and (in dev builds) `trace` when invoked on an async worker thread.
pub(crate) fn reject_if_async_worker(
    role: &'static str,
    loc: &std::panic::Location<'_>,
) -> Option<Trace> {
    if !on_async_worker() {
        return None;
    }
    let trace = Trace::capture();
    let msg = "blocking operation attempted on an async worker thread";
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    tracing::error!(
        role,
        location = %loc,
        error = msg,
        chain = msg,
        trace = %trace,
        "reentrant wait on async worker"
    );
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    tracing::error!(
        role,
        location = %loc,
        error = msg,
        chain = msg,
        "reentrant wait on async worker"
    );
    Some(trace)
}

/// Log a structured `ERROR` when `Runtime::shutdown` is invoked from a blocking pool or
/// `Serial` handler thread (invariant I11).
pub(crate) fn log_pool_thread_shutdown(loc: &std::panic::Location<'_>) {
    let trace = Trace::capture();
    let msg = "shutdown called from an executor pool thread";
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    tracing::error!(
        role = "runtime.shutdown",
        location = %loc,
        error = msg,
        chain = msg,
        trace = %trace,
        "reentrant shutdown on pool thread"
    );
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    {
        let _ = trace;
        tracing::error!(
            role = "runtime.shutdown",
            location = %loc,
            error = msg,
            chain = msg,
            "reentrant shutdown on pool thread"
        );
    }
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

/// RAII guard for blocking pool and `Serial` jobs (invariants I7 and I11):
/// clears `ASYNC_WORKER` to `false` and marks `ON_POOL_THREAD` as `true`, restoring both on drop.
pub(crate) struct PoolThreadGuard {
    prev_async: bool,
    prev_pool: bool,
}

impl PoolThreadGuard {
    pub(crate) fn enter() -> Self {
        let prev_async = ASYNC_WORKER.get();
        let prev_pool = ON_POOL_THREAD.get();
        ASYNC_WORKER.set(false);
        ON_POOL_THREAD.set(true);
        Self {
            prev_async,
            prev_pool,
        }
    }
}

impl Drop for PoolThreadGuard {
    fn drop(&mut self) {
        ASYNC_WORKER.set(self.prev_async);
        ON_POOL_THREAD.set(self.prev_pool);
    }
}

/// Zero-allocation inline future wrapper (D1-F3) enforcing R10 (`on_async_worker() == true`
/// on every poll) and running the debug-build slow-poll watchdog (`runtime.slow_poll_warn_ms`).
pub(crate) async fn run_with_poll_guard<F: Future>(name: &'static str, fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    std::future::poll_fn(|cx| {
        let _guard = AsyncWorkerGuard::enter(true);

        #[cfg(debug_assertions)]
        let start = Instant::now();

        let poll = fut.as_mut().poll(cx);

        #[cfg(debug_assertions)]
        {
            let threshold_ms = crate::init::process_state()
                .map_or(5, |s| s.slow_poll_warn_ms.load(Ordering::Relaxed));
            let elapsed = start.elapsed();
            if elapsed > Duration::from_millis(u64::from(threshold_ms)) {
                let elapsed_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
                tracing::warn!(job = name, elapsed_us, threshold_ms, "slow future poll");
            }
        }
        #[cfg(not(debug_assertions))]
        let _ = name;

        poll
    })
    .await
}
