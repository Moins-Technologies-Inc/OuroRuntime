//! Shared internal concurrency primitives enforcing invariants I5 (RAII live-task counter)
//! and I6 (overflow-safe condvar timeout waits).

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
