//! Timers (`Exec::sleep`, `Exec::interval`, `Exec::timer`, `Exec::deadline`; CORE-010 rule I1).
//!
//! All constructors enter the [`Exec`] Tokio handle so they may be called from any thread,
//! including threads outside the executor.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_core::Stream;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, Sleep};

use crate::exec::{Exec, run_with_poll_guard};
use crate::exec_shared::AdmissionPermit;
use crate::tls::RuntimeLogGuard;

/// Periodic tick stream configured with [`MissedTickBehavior::Skip`] (no burst after suspend).
///
/// Created via [`Exec::interval`].
///
/// ```
/// use std::time::Duration;
/// use ouro_runtime::{AppInfo, AppKind, exec, init};
///
/// let rt = init(AppInfo { name: "doc-interval", version: "0.1.0", kind: AppKind::Test }).unwrap();
/// let ex = exec().unwrap();
/// let mut iv = ex.interval(Duration::from_millis(20));
/// ex.run(async move { let _ = iv.tick().await; }, Duration::from_secs(1)).unwrap();
/// let _ = rt.shutdown();
/// ```
pub struct Interval {
    inner: tokio::time::Interval,
}

impl Interval {
    /// Wait until the next tick elapses.
    pub async fn tick(&mut self) -> Instant {
        self.inner.tick().await
    }

    /// Reset the interval to complete one period after now.
    pub fn reset(&mut self) {
        self.inner.reset();
    }
}

impl Stream for Interval {
    type Item = Instant;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.poll_tick(cx).map(Some)
    }
}

/// One-shot scheduled callback handle; dropping cancels the pending callback.
///
/// Created via [`Exec::timer`].
///
/// ```
/// use std::time::Duration;
/// use ouro_runtime::{AppInfo, AppKind, exec, init};
///
/// let rt = init(AppInfo { name: "doc-timer", version: "0.1.0", kind: AppKind::Test }).unwrap();
/// let ex = exec().unwrap();
/// let timer = ex.timer("doc.oneshot", Duration::from_secs(10), || {});
/// drop(timer); // cancelled before firing
/// let _ = rt.shutdown();
/// ```
#[must_use = "dropping a Timer cancels it before it can fire"]
pub struct Timer {
    handle: Option<JoinHandle<()>>,
    fired: Arc<AtomicBool>,
    name: &'static str,
}

impl Timer {
    /// Cancel this timer explicitly so its callback will not run.
    pub fn cancel(mut self) {
        self.cancel_inner();
    }

    fn cancel_inner(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
            if !self.fired.load(Ordering::Acquire)
                && let Some(_log_guard) = RuntimeLogGuard::try_enter()
            {
                tracing::debug!(timer = self.name, "timer cancelled");
            }
        }
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        self.cancel_inner();
    }
}

enum DeadlineState {
    Disarmed,
    Armed(Pin<Box<Sleep>>),
    /// Armed with a duration that overflows `Instant::now() + after`; never fires.
    ArmedNever,
}

/// Re-armable one-shot timer that holds zero timer-wheel entries while disarmed (rule I1).
///
/// Created disarmed via [`Exec::deadline`].
///
/// ```
/// use std::time::Duration;
/// use ouro_runtime::{AppInfo, AppKind, exec, init};
///
/// let rt = init(AppInfo { name: "doc-deadline", version: "0.1.0", kind: AppKind::Test }).unwrap();
/// let ex = exec().unwrap();
/// let mut dl = ex.deadline("doc.idle");
/// assert!(!dl.is_armed());
/// dl.arm(Duration::from_millis(5));
/// assert!(dl.is_armed());
/// ex.run(async move { dl.expired().await; }, Duration::from_secs(1)).unwrap();
/// let _ = rt.shutdown();
/// ```
pub struct Deadline {
    handle: tokio::runtime::Handle,
    name: &'static str,
    state: DeadlineState,
}

impl Deadline {
    /// Arm or re-arm the deadline to expire after `after`, replacing any earlier deadline.
    pub fn arm(&mut self, after: Duration) {
        let _enter = self.handle.enter();
        let after_ms = u64::try_from(after.as_millis()).unwrap_or(u64::MAX);
        match Instant::now().checked_add(after) {
            Some(target) => match &mut self.state {
                DeadlineState::Armed(sleep) => {
                    sleep.as_mut().reset(target);
                }
                DeadlineState::Disarmed | DeadlineState::ArmedNever => {
                    self.state = DeadlineState::Armed(Box::pin(tokio::time::sleep_until(target)));
                }
            },
            None => {
                self.state = DeadlineState::ArmedNever;
            }
        }
        if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
            tracing::debug!(timer = self.name, after_ms, "deadline armed");
        }
    }

    /// Disarm the deadline, dropping the underlying timer entry (zero entries in the wheel).
    pub fn disarm(&mut self) {
        if !matches!(self.state, DeadlineState::Disarmed) {
            self.state = DeadlineState::Disarmed;
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::debug!(timer = self.name, "deadline disarmed");
            }
        }
    }

    /// Returns `true` if the deadline is currently armed.
    #[must_use]
    pub fn is_armed(&self) -> bool {
        !matches!(self.state, DeadlineState::Disarmed)
    }

    /// Await expiration of the deadline; stays pending forever while disarmed.
    ///
    /// Once expired, the deadline transitions back to disarmed so no timer entry remains.
    pub async fn expired(&mut self) {
        core::future::poll_fn(|cx| match &mut self.state {
            DeadlineState::Disarmed | DeadlineState::ArmedNever => Poll::Pending,
            DeadlineState::Armed(sleep) => match sleep.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    self.state = DeadlineState::Disarmed;
                    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                        tracing::debug!(timer = self.name, "deadline fired");
                    }
                    Poll::Ready(())
                }
                Poll::Pending => Poll::Pending,
            },
        })
        .await;
    }
}

impl Exec {
    /// Create a [`Sleep`] future that completes after `d`. Callable from any thread.
    ///
    /// ```
    /// use std::time::Duration;
    /// use ouro_runtime::{AppInfo, AppKind, exec, init};
    ///
    /// let rt = init(AppInfo { name: "doc-sleep", version: "0.1.0", kind: AppKind::Test }).unwrap();
    /// let ex = exec().unwrap();
    /// ex.run(ex.sleep(Duration::from_millis(1)), Duration::from_secs(1)).unwrap();
    /// let _ = rt.shutdown();
    /// ```
    pub fn sleep(&self, d: Duration) -> Sleep {
        let _enter = self.inner.handle.enter();
        tokio::time::sleep(d)
    }

    /// Create an [`Interval`] stream with [`MissedTickBehavior::Skip`]. Callable from any thread.
    ///
    /// A zero `period` is clamped to 1 nanosecond so this method never panics.
    #[must_use]
    pub fn interval(&self, period: Duration) -> Interval {
        let _enter = self.inner.handle.enter();
        let clamped = if period.is_zero() {
            Duration::from_nanos(1)
        } else {
            period
        };
        let mut inner = tokio::time::interval(clamped);
        inner.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Interval { inner }
    }

    /// Schedule a one-shot non-blocking callback `f` on the scheduler after `delay`.
    ///
    /// Dropping the returned [`Timer`] cancels the callback before it runs. Callable from any thread.
    pub fn timer(
        &self,
        name: &'static str,
        delay: Duration,
        f: impl FnOnce() + Send + 'static,
    ) -> Timer {
        let fired = Arc::new(AtomicBool::new(false));
        let Some(permit) = AdmissionPermit::try_acquire(&self.inner.shared) else {
            return Timer {
                handle: None,
                fired,
                name,
            };
        };
        let after_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
            tracing::debug!(timer = name, after_ms, "timer armed");
        }
        let shared = Arc::clone(&self.inner.shared);
        let fired_task = Arc::clone(&fired);
        let handle = self.inner.handle.spawn(async move {
            let _permit = permit;
            if Instant::now().checked_add(delay).is_some() {
                tokio::time::sleep(delay).await;
            } else {
                core::future::pending::<()>().await;
            }
            run_with_poll_guard(name, &shared, true, async move {
                fired_task.store(true, Ordering::Release);
                if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                    tracing::debug!(timer = name, "timer fired");
                }
                f();
            })
            .await;
        });
        Timer {
            handle: Some(handle),
            fired,
            name,
        }
    }

    /// Create a disarmed [`Deadline`] holding zero timer-wheel entries until [`Deadline::arm`].
    ///
    /// Callable from any thread.
    #[must_use]
    pub fn deadline(&self, name: &'static str) -> Deadline {
        Deadline {
            handle: self.inner.handle.clone(),
            name,
            state: DeadlineState::Disarmed,
        }
    }
}
