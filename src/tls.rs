//! Thread-local runtime flags and unwind-safe RAII guards (R10 and E227 shutdown discipline).

use core::cell::Cell;

/// Maximum inline blocking-task steal nesting depth on a single pool thread.
pub(crate) const MAX_STEAL_DEPTH: usize = 32;

thread_local! {
    /// R10 async-worker flag: true on `ouro-async` and while polling `async_spawn`/`block_on_local`.
    static ASYNC_WORKER: Cell<bool> = const { Cell::new(false) };
    /// Set to `true` as the first instruction of `Builder::on_thread_start` and never cleared.
    static ON_POOL_THREAD: Cell<bool> = const { Cell::new(false) };
    /// Set to `true` on the dedicated `ouro-proc` thread (separate from `ON_POOL_THREAD`).
    #[cfg(target_os = "linux")]
    static ON_PROC_THREAD: Cell<bool> = const { Cell::new(false) };
    /// Active `block_on_local` nesting depth on this thread (separate from R10 `ASYNC_WORKER`).
    static BOL_DEPTH: Cell<usize> = const { Cell::new(0) };
    /// Re-entrancy guard for the installed panic hook.
    static IN_PANIC_HOOK: Cell<bool> = const { Cell::new(false) };
    /// Re-entrancy guard for all internal `ouro-runtime` diagnostic `tracing::*!` emissions.
    static IN_RUNTIME_LOG: Cell<bool> = const { Cell::new(false) };
    /// Current inline blocking-task steal depth on this pool thread.
    static STEAL_DEPTH: Cell<usize> = const { Cell::new(0) };
    /// True while executing an `Exec::cpu` job holding a `cpu_semaphore` permit.
    static IN_CPU_JOB: Cell<bool> = const { Cell::new(false) };
    /// Per-worker once bit for F8/F26 first-park handshake on multi-thread scheduler workers.
    #[cfg(feature = "multicore")]
    static WORKER_PARK_COUNTED: Cell<bool> = const { Cell::new(false) };
}

/// Returns `true` only on an async worker thread or while polling an `Exec`-wrapped future (R10).
///
/// ```
/// assert!(!ouro_runtime::on_async_worker());
/// ```
#[must_use]
pub fn on_async_worker() -> bool {
    ASYNC_WORKER.with(Cell::get)
}

/// Returns `true` if the current thread is a Tokio blocking-pool thread.
#[must_use]
pub(crate) fn on_pool_thread() -> bool {
    ON_POOL_THREAD.with(Cell::get)
}

/// Returns `true` if the current thread is executing an `Exec::cpu` job (holding a CPU permit).
#[must_use]
pub(crate) fn in_cpu_job() -> bool {
    IN_CPU_JOB.with(Cell::get)
}

/// Returns `true` on any runtime thread: `ouro-async`, blocking/CPU pool thread, or active
/// `block_on_local` (including `fut::drop` and wakers via `BOL_DEPTH`).
#[must_use]
pub(crate) fn on_runtime_thread() -> bool {
    #[cfg(target_os = "linux")]
    let on_proc = ON_PROC_THREAD.with(Cell::get);
    #[cfg(not(target_os = "linux"))]
    let on_proc = false;
    on_async_worker() || ON_POOL_THREAD.with(Cell::get) || on_proc || BOL_DEPTH.with(Cell::get) > 0
}

/// Mark the current thread permanently as the dedicated `ouro-proc` thread.
#[cfg(target_os = "linux")]
pub(crate) fn mark_proc_thread() {
    ON_PROC_THREAD.with(|c| c.set(true));
}

/// Mark the current thread permanently as a Tokio blocking-pool thread.
/// Called as the very first instruction of `Builder::on_thread_start` before any logging.
pub(crate) fn mark_pool_thread() {
    ON_POOL_THREAD.with(|c| c.set(true));
}

/// Mark the current thread as a persistent multi-thread async scheduler worker (R10).
#[cfg(feature = "multicore")]
pub(crate) fn mark_async_worker() {
    ASYNC_WORKER.with(|c| c.set(true));
}

/// Return `true` if this worker thread already participated in the F8/F26 first-park handshake.
#[cfg(feature = "multicore")]
#[must_use]
pub(crate) fn worker_park_already_counted() -> bool {
    WORKER_PARK_COUNTED.with(Cell::get)
}

/// Set the per-worker F26 handshake bit; returns `true` only on the first call for this thread.
#[cfg(feature = "multicore")]
#[must_use]
pub(crate) fn mark_worker_park_counted() -> bool {
    WORKER_PARK_COUNTED.with(|c| !c.replace(true))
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

/// RAII guard setting `IN_CPU_JOB = true` while a thread holds a `cpu_semaphore` permit.
pub(crate) struct CpuJobGuard {
    prev: bool,
}

impl CpuJobGuard {
    pub(crate) fn enter() -> Self {
        let prev = IN_CPU_JOB.with(|c| c.replace(true));
        Self { prev }
    }
}

impl Drop for CpuJobGuard {
    fn drop(&mut self) {
        IN_CPU_JOB.with(|c| c.set(self.prev));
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

/// Re-entrancy guard for all internal diagnostic `tracing::*!` emissions in `ouro-runtime`.
/// Prevents unbounded recursion if a custom `tracing_subscriber::Layer::on_event` re-enters
/// runtime APIs on the same thread.
pub(crate) struct RuntimeLogGuard;

impl RuntimeLogGuard {
    pub(crate) fn try_enter() -> Option<Self> {
        IN_RUNTIME_LOG.with(|c| if c.replace(true) { None } else { Some(Self) })
    }
}

impl Drop for RuntimeLogGuard {
    fn drop(&mut self) {
        IN_RUNTIME_LOG.with(|c| c.set(false));
    }
}

/// Returns `true` if this thread is below `MAX_STEAL_DEPTH` and may steal blocking tasks.
#[must_use]
pub(crate) fn can_steal() -> bool {
    STEAL_DEPTH.with(|c| c.get() < MAX_STEAL_DEPTH)
}

/// Bounded depth guard for inline blocking-task stealing on pool threads.
pub(crate) struct StealDepthGuard;

impl StealDepthGuard {
    pub(crate) fn try_enter() -> Option<Self> {
        STEAL_DEPTH.with(|c| {
            let cur = c.get();
            if cur >= MAX_STEAL_DEPTH {
                None
            } else {
                c.set(cur.saturating_add(1));
                Some(Self)
            }
        })
    }
}

impl Drop for StealDepthGuard {
    fn drop(&mut self) {
        STEAL_DEPTH.with(|c| c.set(c.get().saturating_sub(1)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_log_and_panic_hook_guards_prevent_reentry() {
        let g1 = RuntimeLogGuard::try_enter().expect("first enter");
        assert!(RuntimeLogGuard::try_enter().is_none(), "re-entry blocked");
        drop(g1);
        assert!(
            RuntimeLogGuard::try_enter().is_some(),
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
