//! Unified [`Job`] handle for async tasks and blocking jobs (CORE-010).

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;
use tokio::task::AbortHandle;

use crate::error::Trace;
use crate::errors::JobError;
use crate::reentrancy::on_async_worker;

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

    fn set_result(&self, value: Result<R, JobError>) {
        let mut guard = self
            .result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some(value);
        }
        drop(guard);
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

/// Unwind-safe completion guard living inside each spawned task or blocking job.
pub(crate) struct JobCompletionGuard<R> {
    slot: Arc<JobSlot<R>>,
    name: &'static str,
    kind: &'static str,
    tasks_live: Arc<AtomicUsize>,
    completed: bool,
}

impl<R> JobCompletionGuard<R> {
    pub(crate) fn new(
        slot: Arc<JobSlot<R>>,
        name: &'static str,
        kind: &'static str,
        tasks_live: Arc<AtomicUsize>,
    ) -> Self {
        tasks_live.fetch_add(1, Ordering::AcqRel);
        Self {
            slot,
            name,
            kind,
            tasks_live,
            completed: false,
        }
    }

    pub(crate) fn complete(mut self, value: R) {
        self.completed = true;
        self.slot.set_result(Ok(value));
        self.tasks_live.fetch_sub(1, Ordering::AcqRel);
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
            } else {
                Err(JobError::Cancelled)
            };
            self.slot.set_result(outcome);
            self.tasks_live.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Handle to a task or blocking job scheduled on [`crate::Exec`].
#[must_use = "jobs must be awaited, waited on, or explicitly detached"]
pub struct Job<R> {
    slot: Arc<JobSlot<R>>,
    abort_handle: AbortHandle,
    handle: tokio::runtime::Handle,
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
        handle: tokio::runtime::Handle,
    ) -> Self {
        Self {
            slot,
            abort_handle,
            handle,
        }
    }

    /// Block the calling thread until this job completes.
    ///
    /// Returns [`JobError::Reentrant`] on an async worker thread (ruling R10).
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let value = exec.blocking("demo", || 42_u32).wait()?;
    /// assert_eq!(value, 42);
    /// # Ok::<(), ouro_runtime::JobError>(())
    /// ```
    #[track_caller]
    pub fn wait(self) -> Result<R, JobError> {
        if on_async_worker() {
            let loc = std::panic::Location::caller();
            let trace = Trace::capture();
            tracing::error!(
                role = "job.wait",
                location = %loc,
                "reentrant blocking wait on async worker"
            );
            return Err(JobError::Reentrant { trace });
        }

        let mut guard = self
            .slot
            .result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if let Some(res) = guard.take() {
                return res;
            }
            guard = self
                .slot
                .condvar
                .wait(guard)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Block the calling thread until this job completes or `timeout` elapses.
    ///
    /// Returns [`JobError::Reentrant`] on an async worker thread (ruling R10).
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
        if on_async_worker() {
            let loc = std::panic::Location::caller();
            let trace = Trace::capture();
            tracing::error!(
                role = "job.wait_timeout",
                location = %loc,
                "reentrant blocking wait_timeout on async worker"
            );
            return Err(JobError::Reentrant { trace });
        }

        let deadline = Instant::now() + timeout;
        let mut guard = self
            .slot
            .result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if let Some(res) = guard.take() {
                return res;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(JobError::Timeout);
            }
            let (next_guard, wait_res) = self
                .slot
                .condvar
                .wait_timeout(guard, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = next_guard;
            if let Some(res) = guard.take() {
                return res;
            }
            if wait_res.timed_out() {
                return Err(JobError::Timeout);
            }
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
        self.abort_handle.abort();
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
        drop(handle.spawn(async move {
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
