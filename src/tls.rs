//! Thread-local runtime flags and unwind-safe RAII guards (R10 and E227 shutdown discipline).

use core::cell::Cell;

thread_local! {
    /// R10 async-worker flag: true on `ouro-async` and while polling `async_spawn`/`block_on_local`.
    static ASYNC_WORKER: Cell<bool> = const { Cell::new(false) };
    /// Set to `true` as the first instruction of `Builder::on_thread_start` and never cleared.
    static ON_POOL_THREAD: Cell<bool> = const { Cell::new(false) };
    /// Active `block_on_local` nesting depth on this thread (separate from R10 `ASYNC_WORKER`).
    static BOL_DEPTH: Cell<usize> = const { Cell::new(0) };
    /// Re-entrancy guard for the installed panic hook.
    static IN_PANIC_HOOK: Cell<bool> = const { Cell::new(false) };
    /// Re-entrancy guard for the runtime-thread `Runtime::shutdown` error log (CORE-010:473).
    static IN_SHUTDOWN_LOG: Cell<bool> = const { Cell::new(false) };
}

/// Returns `true` only on an async worker thread or while polling an `Exec`-wrapped future (R10).
#[must_use]
pub fn on_async_worker() -> bool {
    ASYNC_WORKER.with(Cell::get)
}

/// Returns `true` on any runtime thread: `ouro-async`, blocking/CPU pool thread, or active
/// `block_on_local` (including `fut::drop` and wakers via `BOL_DEPTH`).
#[must_use]
pub(crate) fn on_runtime_thread() -> bool {
    on_async_worker() || ON_POOL_THREAD.with(Cell::get) || BOL_DEPTH.with(Cell::get) > 0
}

/// Mark the current thread permanently as a Tokio blocking-pool thread.
/// Called as the very first instruction of `Builder::on_thread_start` before any logging.
pub(crate) fn mark_pool_thread() {
    ON_POOL_THREAD.with(|c| c.set(true));
}

/// RAII guard setting `ASYNC_WORKER = true` and restoring the previous value on drop.
pub(crate) struct AsyncWorkerGuard {
    prev: bool,
}

impl AsyncWorkerGuard {
    pub(crate) fn enter() -> Self {
        let prev = ASYNC_WORKER.with(|c| c.replace(true));
        Self { prev }
    }
}

impl Drop for AsyncWorkerGuard {
    fn drop(&mut self) {
        ASYNC_WORKER.with(|c| c.set(self.prev));
    }
}

/// RAII guard clearing `ASYNC_WORKER = false` for blocking-pool jobs (R10) and restoring on drop.
pub(crate) struct PoolThreadGuard {
    prev: bool,
}

impl PoolThreadGuard {
    pub(crate) fn enter() -> Self {
        let prev = ASYNC_WORKER.with(|c| c.replace(false));
        Self { prev }
    }
}

impl Drop for PoolThreadGuard {
    fn drop(&mut self) {
        ASYNC_WORKER.with(|c| c.set(self.prev));
    }
}

/// Increment `BOL_DEPTH` after `bol_admission` succeeds; decrement on drop.
pub(crate) fn increment_bol_depth() {
    BOL_DEPTH.with(|c| c.set(c.get().saturating_add(1)));
}

pub(crate) fn decrement_bol_depth() {
    BOL_DEPTH.with(|c| c.set(c.get().saturating_sub(1)));
}

/// Re-entrancy guard for the panic hook. Returns `None` if already inside the panic hook.
pub(crate) struct PanicHookGuard;

impl PanicHookGuard {
    pub(crate) fn try_enter() -> Option<Self> {
        IN_PANIC_HOOK.with(|c| if c.replace(true) { None } else { Some(Self) })
    }
}

impl Drop for PanicHookGuard {
    fn drop(&mut self) {
        IN_PANIC_HOOK.with(|c| c.set(false));
    }
}

/// Re-entrancy guard for runtime-thread shutdown error logging (CORE-010:473).
pub(crate) struct ShutdownLogGuard;

impl ShutdownLogGuard {
    pub(crate) fn try_enter() -> Option<Self> {
        IN_SHUTDOWN_LOG.with(|c| if c.replace(true) { None } else { Some(Self) })
    }
}

impl Drop for ShutdownLogGuard {
    fn drop(&mut self) {
        IN_SHUTDOWN_LOG.with(|c| c.set(false));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_log_and_panic_hook_guards_prevent_reentry() {
        let g1 = ShutdownLogGuard::try_enter().expect("first enter");
        assert!(ShutdownLogGuard::try_enter().is_none(), "re-entry blocked");
        drop(g1);
        assert!(
            ShutdownLogGuard::try_enter().is_some(),
            "re-enterable after drop"
        );

        let p1 = PanicHookGuard::try_enter().expect("first panic enter");
        assert!(
            PanicHookGuard::try_enter().is_none(),
            "panic re-entry blocked"
        );
        drop(p1);
        assert!(
            PanicHookGuard::try_enter().is_some(),
            "panic re-enterable after drop"
        );
    }

    #[test]
    fn async_and_pool_guards_restore_previous_state() {
        assert!(!on_async_worker());
        assert!(!on_runtime_thread());
        {
            let _a = AsyncWorkerGuard::enter();
            assert!(on_async_worker());
            assert!(on_runtime_thread());
            {
                let _p = PoolThreadGuard::enter();
                assert!(!on_async_worker());
            }
            assert!(on_async_worker());
        }
        assert!(!on_async_worker());
        assert!(!on_runtime_thread());
    }
}
