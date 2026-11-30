//! Unified [`Job`] handle for async tasks and blocking jobs (Spike 1a-1 zero-timer `Wake`+`park`).

use core::future::{Future, IntoFuture};
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Wake;
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use tokio::task::{JoinError, JoinHandle};

use crate::error::{self, Trace};
use crate::errors::JobError;
use crate::exec_state::{AdmissionPermit, ExecShared};
use crate::tls::on_async_worker;

struct ThreadWaker(Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

pub(crate) enum WaitOutcome<R> {
    Completed(Result<R, JoinError>),
    TimedOut,
}

/// Poll `handle` to completion on the calling thread using local `Wake` + `thread::park`/`park_timeout`.
///
/// Uses zero Tokio timers, so mid-wait `Runtime::shutdown_timeout` and `Duration::MAX`/`Duration::ZERO`
/// never panic (Spike 1a-1).
pub(crate) fn wait_join_handle<R>(
    mut handle: JoinHandle<R>,
    timeout: Option<Duration>,
) -> WaitOutcome<R> {
    let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);

    loop {
        if let Poll::Ready(res) = Pin::new(&mut handle).poll(&mut cx) {
            return WaitOutcome::Completed(res);
        }
        match (timeout, deadline) {
            (Some(d), _) if d.is_zero() => return WaitOutcome::TimedOut,
            (Some(_), Some(dl)) => {
                let now = Instant::now();
                if now >= dl {
                    return WaitOutcome::TimedOut;
                }
                thread::park_timeout(dl.saturating_duration_since(now));
            }
            _ => thread::park(),
        }
    }
}

pub(crate) enum JobInner<R> {
    Handle {
        handle: JoinHandle<R>,
        explicit_abort: Arc<AtomicBool>,
        rt_handle: tokio::runtime::Handle,
        shared: Arc<ExecShared>,
    },
    ShuttingDown,
}

/// Handle to a spawned async task or blocking job.
///
/// Dropping a `Job` detaches the underlying task without cancelling it; use [`Job::abort`] to
/// cancel, [`Job::wait`] / `.await` to collect the output, or [`Job::detach`] /
/// [`Job::detach_report`] to explicitly release the handle.
#[must_use = "jobs must be awaited, waited on, detached, or aborted"]
pub struct Job<R> {
    inner: JobInner<R>,
    name: &'static str,
}

impl<R> Job<R> {
    pub(crate) fn from_handle(
        name: &'static str,
        handle: JoinHandle<R>,
        rt_handle: tokio::runtime::Handle,
        shared: Arc<ExecShared>,
    ) -> Self {
        Self {
            inner: JobInner::Handle {
                handle,
                explicit_abort: Arc::new(AtomicBool::new(false)),
                rt_handle,
                shared,
            },
            name,
        }
    }

    pub(crate) fn shutting_down(name: &'static str) -> Self {
        Self {
            inner: JobInner::ShuttingDown,
            name,
        }
    }

    /// Synchronously wait for the job to finish.
    ///
    /// Returns [`JobError::Reentrant`] if called on an async worker thread (R10).
    pub fn wait(self) -> Result<R, JobError> {
        self.wait_inner(None)
    }

    /// Synchronously wait up to `d` for the job to finish.
    ///
    /// Returns [`JobError::Reentrant`] if called on an async worker thread (R10), checked before
    /// any fast path or shutdown check. `Duration::ZERO` polls once before returning
    /// [`JobError::Timeout`].
    pub fn wait_timeout(self, d: Duration) -> Result<R, JobError> {
        self.wait_inner(Some(d))
    }

    fn wait_inner(self, timeout: Option<Duration>) -> Result<R, JobError> {
        if on_async_worker() {
            let trace = Trace::capture();
            tracing::error!(job = self.name, "reentrant Job::wait on async worker");
            return Err(JobError::Reentrant { trace });
        }
        match self.inner {
            JobInner::ShuttingDown => Err(JobError::ShuttingDown),
            JobInner::Handle {
                handle,
                explicit_abort,
                ..
            } => match wait_join_handle(handle, timeout) {
                WaitOutcome::TimedOut => Err(JobError::Timeout),
                WaitOutcome::Completed(res) => map_join_result(self.name, &explicit_abort, res),
            },
        }
    }

    /// Request cancellation of the job.
    ///
    /// Async tasks cancel at their next `.await`; blocking jobs cancel only if not yet started.
    pub fn abort(&self) {
        if let JobInner::Handle {
            handle,
            explicit_abort,
            ..
        } = &self.inner
        {
            explicit_abort.store(true, Ordering::Release);
            handle.abort();
        }
    }
}

impl Job<()> {
    /// Release the handle without cancelling the background task.
    pub fn detach(self) {
        drop(self);
    }
}

impl<T: Send + 'static, E: std::error::Error + Send + 'static> Job<Result<T, E>> {
    /// Release the handle and report any `Err` via [`crate::error::report`] when the job finishes.
    pub fn detach_report(self) {
        let name = self.name;
        let JobInner::Handle {
            handle,
            rt_handle,
            shared,
            ..
        } = self.inner
        else {
            return;
        };

        let Some(permit) = AdmissionPermit::try_acquire(&shared) else {
            return;
        };

        let _watcher = rt_handle.spawn(async move {
            let _permit = permit;
            match handle.await {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    error::report(&err);
                }
                Err(join_err) if join_err.is_panic() => {
                    tracing::error!(
                        job = name,
                        kind = "async",
                        reason = "panic",
                        "detached job panicked"
                    );
                }
                Err(_) => {}
            }
        });
    }
}

/// Future returned by `IntoFuture` for [`Job`].
pub struct JobFuture<R> {
    inner: JobInner<R>,
    name: &'static str,
}

impl<R> Unpin for JobFuture<R> {}

impl<R> Future for JobFuture<R> {
    type Output = Result<R, JobError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let name = self.name;
        match &mut self.inner {
            JobInner::ShuttingDown => Poll::Ready(Err(JobError::ShuttingDown)),
            JobInner::Handle {
                handle,
                explicit_abort,
                ..
            } => match Pin::new(handle).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(res) => Poll::Ready(map_join_result(name, explicit_abort, res)),
            },
        }
    }
}

impl<R> IntoFuture for Job<R> {
    type Output = Result<R, JobError>;
    type IntoFuture = JobFuture<R>;

    fn into_future(self) -> Self::IntoFuture {
        JobFuture {
            inner: self.inner,
            name: self.name,
        }
    }
}

fn map_join_result<R>(
    name: &'static str,
    explicit_abort: &AtomicBool,
    res: Result<R, JoinError>,
) -> Result<R, JobError> {
    match res {
        Ok(v) => Ok(v),
        Err(err) if err.is_panic() => {
            tracing::error!(job = name, reason = "panic", "job panicked");
            Err(JobError::Panicked {
                name,
                trace: Trace::capture(),
            })
        }
        Err(_) => {
            if explicit_abort.load(Ordering::Acquire) {
                Err(JobError::Cancelled)
            } else {
                Err(JobError::ShuttingDown)
            }
        }
    }
}
