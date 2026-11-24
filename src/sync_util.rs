//! Shared internal concurrency primitives enforcing invariants I5 (RAII live-task counter),
//! I6 (overflow-safe condvar timeout waits), and I9 (crate-wide leaf-lock discipline).
//!
//! # Crate-Wide Lock Order & Discipline (Invariant I9)
//!
//! Every internal lock in `ouro-runtime` is a **leaf lock**:
//! - **Zero lock nesting:** no internal lock is ever acquired while another internal lock is held.
//! - **Zero foreign code under locks:** while any internal lock is held, the crate never invokes
//!   `tracing::*!`, `log::*!`, user closures or handlers, `Drop` of any user value (`M`, `K`, `V`,
//!   `S`, `R`, handlers, or wakers), panic hooks, `thread::JoinHandle::join`, or any public entry
//!   point (`exec()`, `Runtime::*`, `Serial::*`, `Coalescing::*`).
//! - **Drop-outside-lock by construction:** replacing or clearing collections of user values
//!   always moves them out via `std::mem::take` / `std::mem::replace` / `Option::take`, drops the
//!   `MutexGuard`, and only then drops the extracted values.
//!
//! Complete inventory of internal locks:
//! - `L1` `exec::EXEC_INSTANCE` (`Mutex<ExecSlot>`) — leaf; released before `tracing::*!` and `join()`.
//! - `L2` `exec::ExecInner::threads` (`Mutex<Vec<ThreadInfo>>`) — leaf; clones or clears plain metadata.
//! - `L3` `exec::ExecInner::driver` (`Mutex<Option<DriverHandle>>`) — leaf; `Option::take` only.
//! - `L3b` `exec::ExecInner::driver_exited` (`Mutex<bool>` + `Condvar`) — leaf; waits for `ouro-async` exit.
//! - `L4` `init::ProcessState::budget` (`Mutex<ThreadBudget>`) — leaf; `Copy` struct only.
//! - `L5` `init::Runtime::inner` (`Mutex<RuntimeInner>`) — leaf; released before `reload::Handle` (`L7`), `L4`, and `tracing::*!`.
//! - `L6` `log_setup::TestCaptureLayer::events` (`Mutex<Vec<CapturedEvent>>`) — leaf; plain strings, swapped out on clear.
//! - `L8` `job::JobSlot<R>::result` (`Mutex<Option<Result<R, JobError>>>` + `Condvar`) — leaf; duplicate value dropped after release.
//! - `L9` `serial::SerialInner<M>::queue` (`Mutex<QueueState<M>>`) — leaf; `items` swapped out via `std::mem::take` and dropped after release.
//! - `L10` `serial::SerialInner<M>::runner` (`Mutex<Option<Box<dyn BatchRunner<M>>>>`) — leaf; `take`/`replace` via helpers, dropped after release.
//! - `L11` `queue::Inner<K, V>::state` (`Mutex<QueueState<K, V>>` + `Condvar`) — leaf; replaced/cleared `K`/`V` moved out and dropped after release.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// RAII guard for `Exec`'s `tasks_live` counter (invariant I5).
///
/// Always constructed *before* submitting a future or closure to Tokio and moved into it,
/// so cancellation before first poll, panics, and normal completion decrement exactly once.
pub(crate) struct LiveTaskGuard {
    counter: Arc<AtomicUsize>,
}

impl LiveTaskGuard {
    pub(crate) fn new(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self { counter }
    }
}

impl Drop for LiveTaskGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Result of waiting on a [`Condvar`] with an optional bounded timeout (invariant I6).
pub(crate) enum WaitOutcome<G> {
    /// `is_ready` returned `true`.
    Ready(G),
    /// The finite timeout elapsed before `is_ready` became `true`.
    TimedOut(G),
}

/// Wait on `cv` until `is_ready` returns `true` or `timeout` elapses.
///
/// Uses `Instant::checked_add` so arbitrarily large durations (including `Duration::MAX`)
/// degrade cleanly to an unbounded wait and can never panic on `Instant` overflow (I6).
pub(crate) fn wait_condvar_opt<'a, T>(
    cv: &Condvar,
    mut guard: MutexGuard<'a, T>,
    timeout: Option<Duration>,
    mut is_ready: impl FnMut(&mut T) -> bool,
) -> WaitOutcome<MutexGuard<'a, T>> {
    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
    loop {
        if is_ready(&mut guard) {
            return WaitOutcome::Ready(guard);
        }
        match deadline {
            None => {
                guard = cv.wait(guard).unwrap_or_else(PoisonError::into_inner);
            }
            Some(dl) => {
                let remaining = dl.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return WaitOutcome::TimedOut(guard);
                }
                let (next, res) = cv
                    .wait_timeout(guard, remaining)
                    .unwrap_or_else(PoisonError::into_inner);
                guard = next;
                if is_ready(&mut guard) {
                    return WaitOutcome::Ready(guard);
                }
                if res.timed_out() {
                    return WaitOutcome::TimedOut(guard);
                }
            }
        }
    }
}
