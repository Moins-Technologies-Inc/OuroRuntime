//! Unified [`Job`] handle for async tasks and blocking jobs (CORE-010).

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::errors::JobError;

/// Handle to a task or blocking job scheduled on [`crate::Exec`].
#[must_use = "jobs must be awaited, waited on, or explicitly detached"]
pub struct Job<R> {
    _marker: std::marker::PhantomData<R>,
}

/// Future returned by `IntoFuture` for [`Job`].
pub struct JobFuture<R> {
    _marker: std::marker::PhantomData<R>,
}

impl<R> Future for JobFuture<R> {
    type Output = Result<R, JobError>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(Err(JobError::Cancelled))
    }
}

impl<R> Job<R> {
    pub(crate) fn stub() -> Self {
        Self {
            _marker: std::marker::PhantomData,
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
    pub fn wait(self) -> Result<R, JobError> {
        // RED stub
        Err(JobError::Cancelled)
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
    pub fn wait_timeout(self, _timeout: Duration) -> Result<R, JobError> {
        // RED stub
        Err(JobError::Timeout)
    }

    /// Request cancellation of this job.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let job = exec.async_spawn("demo", std::future::pending::<()>());
    /// job.abort();
    /// ```
    pub fn abort(&self) {}
}

impl Job<()> {
    /// Detach a unit job so it continues running without waiting for it.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// exec.async_spawn("bg", async {}).detach();
    /// ```
    pub fn detach(self) {}
}

impl<T: Send + 'static, E: std::error::Error + Send + 'static> Job<Result<T, E>> {
    /// Detach a fallible job, reporting any returned `Err` through [`crate::error::report`].
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// exec.blocking("fallible", || Ok::<(), std::io::Error>(())).detach_report();
    /// ```
    pub fn detach_report(self) {}
}

impl<R> IntoFuture for Job<R> {
    type Output = Result<R, JobError>;
    type IntoFuture = JobFuture<R>;

    fn into_future(self) -> Self::IntoFuture {
        JobFuture {
            _marker: std::marker::PhantomData,
        }
    }
}
