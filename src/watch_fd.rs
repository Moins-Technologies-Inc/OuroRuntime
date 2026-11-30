//! Linux file-descriptor readiness notifications over `tokio::io::unix::AsyncFd` (CORE-010 §1).

use core::future::{Future, poll_fn};
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures_core::Stream;
use tokio::io::unix::AsyncFd;

pub use tokio::io::{Interest, Ready};

use crate::error::Trace;
use crate::errors::RunError;
use crate::exec::Exec;
use crate::exec_shared::ExecShared;
use crate::job::{WaitOutcome, wait_future_with_stealing};
use crate::tls::{RuntimeLogGuard, on_async_worker};

struct FdWatchInner {
    name: &'static str,
    async_fd: AsyncFd<OwnedFd>,
    interest: Interest,
    shared: Arc<ExecShared>,
}

impl Drop for FdWatchInner {
    fn drop(&mut self) {
        self.shared.fd_watches.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Edge-triggered readiness watcher for a non-blocking Linux file descriptor.
///
/// Created via [`Exec::watch_fd`]. Readiness is cleared before it is reported, so consumers
/// must drain to `EAGAIN` (inotify, pipes, sockets) or re-`pread` at offset 0 (sysfs `POLLPRI`).
///
/// ```
/// # #[cfg(target_os = "linux")]
/// # {
/// use std::io::Write;
/// use std::os::fd::OwnedFd;
/// use std::os::unix::net::UnixStream;
/// use std::time::Duration;
/// use ouro_runtime::{AppInfo, AppKind, Interest, exec, init};
///
/// let rt = init(AppInfo { name: "doc-fd", version: "0.1.0", kind: AppKind::Test }).unwrap();
/// let ex = exec().unwrap();
/// let (rx, mut tx) = UnixStream::pair().unwrap();
/// rx.set_nonblocking(true).unwrap();
/// let watch = ex.watch_fd("demo", OwnedFd::from(rx), Interest::READABLE).unwrap();
/// tx.write_all(b"x").unwrap();
/// let ready = ex.run(async move { watch.ready().await }, Duration::from_secs(1)).unwrap().unwrap();
/// assert!(ready.is_readable());
/// let _ = rt.shutdown();
/// # }
/// ```
pub struct FdWatch {
    inner: Arc<FdWatchInner>,
}

impl FdWatch {
    /// Static name assigned when registering this descriptor.
    #[must_use]
    pub fn name(&self) -> &'static str {
        self.inner.name
    }

    /// Borrow the underlying owned file descriptor (for draining reads after readiness).
    #[must_use]
    pub fn get_ref(&self) -> &OwnedFd {
        self.inner.async_fd.get_ref()
    }

    /// Asynchronously wait until the descriptor reports readiness matching its registered [`Interest`].
    ///
    /// Edge-triggered contract: readiness is cleared on the reactor before returning `Ok(Ready)`.
    pub async fn ready(&self) -> Result<Ready, RunError> {
        ready_inner(&self.inner).await
    }

    /// Synchronously block until the descriptor reports readiness.
    ///
    /// Returns [`RunError::Reentrant`] if called on an async worker thread (R10).
    pub fn wait_blocking(&self) -> Result<Ready, RunError> {
        if on_async_worker() {
            let trace = Trace::capture();
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::error!(
                    fd_name = self.inner.name,
                    "reentrant FdWatch::wait_blocking on async worker"
                );
            }
            return Err(RunError::Reentrant { trace });
        }
        let fut = Box::pin(self.ready());
        match wait_future_with_stealing(fut, None, Some(&self.inner.shared)) {
            WaitOutcome::Completed(res) => res,
            WaitOutcome::TimedOut => Err(RunError::Timeout),
        }
    }

    /// Return a `'static + Send` [`Stream`] of readiness events (suitable for iced subscriptions).
    #[must_use]
    pub fn stream(&self) -> FdWatchStream {
        FdWatchStream {
            inner: Arc::clone(&self.inner),
            pending: None,
        }
    }
}

impl AsFd for FdWatch {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.inner.async_fd.get_ref().as_fd()
    }
}

async fn ready_inner(inner: &FdWatchInner) -> Result<Ready, RunError> {
    if inner.shared.admission.is_closed() {
        return Err(RunError::ShuttingDown);
    }
    let mut shutdown_rx = inner.shared.shutdown_tx.subscribe();
    let mut shut_fut = pin!(async move {
        while !*shutdown_rx.borrow() {
            if shutdown_rx.changed().await.is_err() {
                break;
            }
        }
    });
    let mut ready_fut = pin!(inner.async_fd.ready(inner.interest));

    poll_fn(|cx| {
        if shut_fut.as_mut().poll(cx).is_ready() || inner.shared.admission.is_closed() {
            return Poll::Ready(Err(RunError::ShuttingDown));
        }
        match ready_fut.as_mut().poll(cx) {
            Poll::Ready(Ok(mut guard)) => {
                let ready = guard.ready();
                guard.clear_ready();
                Poll::Ready(Ok(ready))
            }
            Poll::Ready(Err(source)) => {
                if inner.shared.admission.is_closed() {
                    Poll::Ready(Err(RunError::ShuttingDown))
                } else {
                    Poll::Ready(Err(RunError::Io {
                        source,
                        trace: Trace::capture(),
                    }))
                }
            }
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

type ReadyBoxFuture = Pin<Box<dyn Future<Output = Result<Ready, RunError>> + Send>>;

/// [`Stream`] of readiness events returned by [`FdWatch::stream`].
pub struct FdWatchStream {
    inner: Arc<FdWatchInner>,
    pending: Option<ReadyBoxFuture>,
}

impl Stream for FdWatchStream {
    type Item = Result<Ready, RunError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        if this.pending.is_none() {
            let inner = Arc::clone(&this.inner);
            this.pending = Some(Box::pin(async move { ready_inner(&inner).await }));
        }
        let Some(fut) = this.pending.as_mut() else {
            return Poll::Pending;
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(item) => {
                this.pending = None;
                Poll::Ready(Some(item))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Exec {
    /// Register a non-blocking Linux file descriptor for edge-triggered readiness notifications.
    ///
    /// Returns [`RunError::Io`] if `fd` is invalid or non-pollable (for example a regular file),
    /// or [`RunError::ShuttingDown`] if runtime shutdown has already begun.
    ///
    /// Callable from any thread (enters the Tokio handle internally).
    pub fn watch_fd(
        &self,
        name: &'static str,
        fd: OwnedFd,
        interest: Interest,
    ) -> Result<FdWatch, RunError> {
        if self.inner.shared.admission.is_closed() {
            return Err(RunError::ShuttingDown);
        }
        let _enter = self.inner.handle.enter();
        #[expect(
            deprecated,
            reason = "tokio 1.54 deprecated AsyncFd::with_interest in favor of unsafe register_with_interest without a safe AsFd constructor; OwnedFd guarantees I/O safety under #![forbid(unsafe_code)]"
        )]
        let async_fd = AsyncFd::with_interest(fd, interest).map_err(|source| {
            if self.inner.shared.admission.is_closed() {
                RunError::ShuttingDown
            } else {
                RunError::Io {
                    source,
                    trace: Trace::capture(),
                }
            }
        })?;
        self.inner.shared.fd_watches.fetch_add(1, Ordering::AcqRel);
        if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
            tracing::debug!(fd_name = name, "fd registered");
        }
        Ok(FdWatch {
            inner: Arc::new(FdWatchInner {
                name,
                async_fd,
                interest,
                shared: Arc::clone(&self.inner.shared),
            }),
        })
    }
}
