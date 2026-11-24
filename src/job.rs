//! Unified [`Job`] handle for async tasks and blocking jobs (CORE-010).

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;
use tokio::task::AbortHandle;

use crate::error::Trace;
use crate::errors::JobError;
use crate::init::is_shutting_down;
use crate::reentrancy::reject_if_async_worker;
use crate::sync_util::{LiveTaskGuard, WaitOutcome, wait_condvar_opt};

pub(crate) struct JobSlot<R> {
    result: Mutex<Option<Result<R, JobError>>>,
    condvar: Condvar,
    notify: Arc<Notify>,
}

impl<R> JobSlot<R> {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            result: Mutex::new(None),
            condvar: Condvar::new(),
            notify: Arc::new(Notify::new()),
        })
    }

    pub(crate) fn with_result(value: Result<R, JobError>) -> Arc<Self> {
        Arc::new(Self {
            result: Mutex::new(Some(value)),
            condvar: Condvar::new(),
            notify: Arc::new(Notify::new()),
        })
    }

    fn set_result(&self, value: Result<R, JobError>) {
        // Invariant I9: never drop a user `R` while holding `self.result`.
        let discarded = {
            let mut guard = self
                .result
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.is_none() {
                *guard = Some(value);
                None
            } else {
                Some(value)
            }
        };
        drop(discarded);
        self.condvar.notify_all();
        self.notify.notify_waiters();
    }

    fn try_take(&self) -> Option<Result<R, JobError>> {
        self.result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

/// Unwind-safe completion guard living inside each spawned task or blocking job (I4, I5).
pub(crate) struct JobCompletionGuard<R> {
    slot: Arc<JobSlot<R>>,
    name: &'static str,
    kind: &'static str,
    explicitly_aborted: Arc<AtomicBool>,
    live: Option<LiveTaskGuard>,
    completed: bool,
}

impl<R> JobCompletionGuard<R> {
    pub(crate) fn new(
        slot: Arc<JobSlot<R>>,
        name: &'static str,
        kind: &'static str,
        explicitly_aborted: Arc<AtomicBool>,
        tasks_live: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            slot,
            name,
            kind,
            explicitly_aborted,
            live: Some(LiveTaskGuard::new(tasks_live)),
            completed: false,
        }
    }

    pub(crate) fn complete(mut self, value: R) {
        self.completed = true;
        // D1B-F5: decrement `tasks_live` BEFORE waking `Job::wait()` / `JobFuture` callers.
        drop(self.live.take());
        self.slot.set_result(Ok(value));
    }
}

impl<R> Drop for JobCompletionGuard<R> {
    fn drop(&mut self) {
        if !self.completed {
            let outcome = if std::thread::panicking() {
                tracing::error!(
                    job = self.name,
                    kind = self.kind,
                    reason = "panicked",
                    "task panicked"
                );
                Err(JobError::Panicked {
                    name: self.name,
                    trace: Trace::capture(),
                })
            } else if self.explicitly_aborted.load(Ordering::Acquire) {
                Err(JobError::Cancelled)
            } else if is_shutting_down() {
                Err(JobError::ShuttingDown)
            } else {
                Err(JobError::Cancelled)
            };
            // D1B-F5: decrement `tasks_live` BEFORE waking waiters.
            drop(self.live.take());
            self.slot.set_result(outcome);
        }
    }
}

/// Handle to a task or blocking job scheduled on [`crate::Exec`].
#[must_use = "jobs must be awaited, waited on, or explicitly detached"]
pub struct Job<R> {
    slot: Arc<JobSlot<R>>,
    abort_handle: Option<AbortHandle>,
    explicitly_aborted: Arc<AtomicBool>,
    handle: tokio::runtime::Handle,
    tasks_live: Arc<AtomicUsize>,
}

/// Future returned by `IntoFuture` for [`Job`].
pub struct JobFuture<R> {
    slot: Arc<JobSlot<R>>,
    notified: Option<Pin<Box<OwnedNotified>>>,
}

impl<R> Future for JobFuture<R> {
    type Output = Result<R, JobError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            if let Some(res) = this.slot.try_take() {
                return Poll::Ready(res);
            }
            if this.notified.is_none() {
                let mut n = Box::pin(Arc::clone(&this.slot.notify).notified_owned());
                n.as_mut().enable();
                if let Some(res) = this.slot.try_take() {
                    return Poll::Ready(res);
                }
                this.notified = Some(n);
            }
            if let Some(mut n) = this.notified.take() {
                match n.as_mut().poll(cx) {
                    Poll::Ready(()) => continue,
                    Poll::Pending => {
                        this.notified = Some(n);
                        return Poll::Pending;
                    }
                }
            }
        }
    }
}

impl<R> Job<R> {
    pub(crate) fn new(
        slot: Arc<JobSlot<R>>,
        abort_handle: AbortHandle,
        explicitly_aborted: Arc<AtomicBool>,
        handle: tokio::runtime::Handle,
        tasks_live: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            slot,
            abort_handle: Some(abort_handle),
            explicitly_aborted,
            handle,
            tasks_live,
        }
    }

    pub(crate) fn completed(
        value: Result<R, JobError>,
        handle: tokio::runtime::Handle,
        tasks_live: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            slot: JobSlot::with_result(value),
            abort_handle: None,
            explicitly_aborted: Arc::new(AtomicBool::new(false)),
            handle,
            tasks_live,
        }
    }

    /// Block the calling thread until this job completes.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::Reentrant`] on an async worker thread (ruling R10),
    /// [`JobError::Panicked`] if the job panicked, [`JobError::Cancelled`] if aborted,
    /// or [`JobError::ShuttingDown`] if the runtime is shutting down.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let value = exec.blocking("demo", || 42_u32).wait()?;
    /// assert_eq!(value, 42);
    /// # Ok::<(), ouro_runtime::JobError>(())
    /// ```
    #[track_caller]
    pub fn wait(self) -> Result<R, JobError> {
        if let Some(trace) = reject_if_async_worker("job.wait", std::panic::Location::caller()) {
            return Err(JobError::Reentrant { trace });
        }

        let guard = self
            .slot
            .result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match wait_condvar_opt(&self.slot.condvar, guard, None, |slot| slot.is_some()) {
            WaitOutcome::Ready(mut g) => g.take().unwrap_or(Err(JobError::Cancelled)),
            WaitOutcome::TimedOut(_) => Err(JobError::Timeout),
        }
    }

    /// Block the calling thread until this job completes or `timeout` elapses.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::Reentrant`] on an async worker thread (ruling R10),
    /// [`JobError::Timeout`] if `timeout` elapses first, [`JobError::Panicked`],
    /// [`JobError::Cancelled`], or [`JobError::ShuttingDown`].
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let value = exec.blocking("demo", || 7_u32).wait_timeout(Duration::from_secs(1))?;
    /// assert_eq!(value, 7);
    /// # Ok::<(), ouro_runtime::JobError>(())
    /// ```
    #[track_caller]
    pub fn wait_timeout(self, timeout: Duration) -> Result<R, JobError> {
        if let Some(trace) =
            reject_if_async_worker("job.wait_timeout", std::panic::Location::caller())
        {
            return Err(JobError::Reentrant { trace });
        }

        let guard = self
            .slot
            .result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match wait_condvar_opt(&self.slot.condvar, guard, Some(timeout), |slot| {
            slot.is_some()
        }) {
            WaitOutcome::Ready(mut g) => g.take().unwrap_or(Err(JobError::Cancelled)),
            WaitOutcome::TimedOut(_) => Err(JobError::Timeout),
        }
    }

    /// Request cancellation of this job.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let job = exec.async_spawn("demo", std::future::pending::<()>());
    /// job.abort();
    /// ```
    pub fn abort(&self) {
        self.explicitly_aborted.store(true, Ordering::Release);
        if let Some(abort_handle) = &self.abort_handle {
            abort_handle.abort();
        }
    }
}

impl Job<()> {
    /// Detach a unit job so it continues running without waiting for it.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// exec.async_spawn("bg", async {}).detach();
    /// ```
    pub fn detach(self) {
        drop(self);
    }
}

impl<T: Send + 'static, E: std::error::Error + Send + 'static> Job<Result<T, E>> {
    /// Detach a fallible job, reporting any returned `Err` through [`crate::error::report`].
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// exec.blocking("fallible", || Ok::<(), std::io::Error>(())).detach_report();
    /// ```
    pub fn detach_report(self) {
        let handle = self.handle.clone();
        let live = LiveTaskGuard::new(Arc::clone(&self.tasks_live));
        drop(handle.spawn(async move {
            let _live = live;
            if let Ok(Err(err)) = self.await {
                crate::error::report(&err);
            }
        }));
    }
}

impl<R> IntoFuture for Job<R> {
    type Output = Result<R, JobError>;
    type IntoFuture = JobFuture<R>;

    fn into_future(self) -> Self::IntoFuture {
        JobFuture {
            slot: self.slot,
            notified: None,
        }
    }
}
