//! Channels over `tokio::sync` with R10-checked synchronous `recv_blocking` (CORE-010 §1).
//!
//! Senders never block. [`Receiver::recv_blocking`] and [`OneshotReceiver::recv_blocking`]
//! return `Err(RecvError::Reentrant)` on async workers instead of panicking, and work on
//! blocking-pool, CPU, dedicated, `main`, and [`crate::Exec::enter`] threads.

use core::fmt;
use core::future::{Future, poll_fn};
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::error::Error;

use tokio::sync::{mpsc, oneshot as tokio_oneshot};

use crate::error::Trace;
pub use crate::errors::RecvError;
use crate::exec_state;
use crate::job::{WaitOutcome, wait_future_with_stealing};
use crate::tls::{RuntimeLogGuard, on_async_worker, on_pool_thread};

/// Error returned by [`Sender::try_send`].
#[derive(Debug, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// The bounded channel is at capacity; returns the unsent value.
    Full(T),
    /// The receiver has been dropped; returns the unsent value.
    Closed(T),
}

impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("channel full"),
            Self::Closed(_) => f.write_str("channel closed"),
        }
    }
}

impl<T: fmt::Debug> Error for TrySendError<T> {}

/// Error returned by [`UnboundedSender::send`] when the receiver has been dropped.
#[derive(Debug, PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("channel closed")
    }
}

impl<T: fmt::Debug> Error for SendError<T> {}

/// Error returned by [`Receiver::try_recv`] and [`OneshotReceiver::try_recv`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryRecvError {
    /// No message is currently queued, but at least one sender is still alive.
    Empty,
    /// All senders have been dropped and no messages remain.
    Disconnected,
}

impl fmt::Display for TryRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("channel empty"),
            Self::Disconnected => f.write_str("channel disconnected"),
        }
    }
}

impl Error for TryRecvError {}

/// Sending half of a bounded [`bounded`] channel.
pub struct Sender<T> {
    inner: mpsc::Sender<T>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Sender<T> {
    /// Attempt to send `value` without blocking.
    ///
    /// Returns `Err(TrySendError::Full(value))` when the channel is at capacity, or
    /// `Err(TrySendError::Closed(value))` when the receiver has been dropped.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        self.inner.try_send(value).map_err(|err| match err {
            mpsc::error::TrySendError::Full(v) => TrySendError::Full(v),
            mpsc::error::TrySendError::Closed(v) => TrySendError::Closed(v),
        })
    }

    /// Returns `true` if the receiver has been dropped or closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Current available capacity before [`Self::try_send`] returns `Full`.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    /// Maximum configured capacity of the bounded channel.
    #[must_use]
    pub fn max_capacity(&self) -> usize {
        self.inner.max_capacity()
    }
}

/// Sending half of an [`unbounded`] channel.
pub struct UnboundedSender<T> {
    inner: mpsc::UnboundedSender<T>,
}

impl<T> Clone for UnboundedSender<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> UnboundedSender<T> {
    /// Send `value` without blocking. Fails only if the receiver has been dropped.
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        self.inner.send(value).map_err(|err| SendError(err.0))
    }

    /// Returns `true` if the receiver has been dropped or closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

enum ReceiverInner<T> {
    Bounded(mpsc::Receiver<T>),
    Unbounded(mpsc::UnboundedReceiver<T>),
}

/// Receiving half of a [`bounded`] or [`unbounded`] channel.
pub struct Receiver<T> {
    inner: ReceiverInner<T>,
}

impl<T> Receiver<T> {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        match &mut self.inner {
            ReceiverInner::Bounded(rx) => rx.poll_recv(cx),
            ReceiverInner::Unbounded(rx) => rx.poll_recv(cx),
        }
    }

    /// Asynchronously receive the next message, or `None` once all senders are dropped.
    pub async fn recv(&mut self) -> Option<T> {
        match &mut self.inner {
            ReceiverInner::Bounded(rx) => rx.recv().await,
            ReceiverInner::Unbounded(rx) => rx.recv().await,
        }
    }

    /// Attempt to receive a message immediately without blocking.
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let res = match &mut self.inner {
            ReceiverInner::Bounded(rx) => rx.try_recv(),
            ReceiverInner::Unbounded(rx) => rx.try_recv(),
        };
        res.map_err(|err| match err {
            mpsc::error::TryRecvError::Empty => TryRecvError::Empty,
            mpsc::error::TryRecvError::Disconnected => TryRecvError::Disconnected,
        })
    }

    /// Synchronously block until the next message arrives or all senders are dropped.
    ///
    /// Returns [`RecvError::Reentrant`] if called on an async worker thread (R10).
    pub fn recv_blocking(&mut self) -> Result<Option<T>, RecvError> {
        if on_async_worker() {
            let trace = Trace::capture();
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::error!("reentrant chan::Receiver::recv_blocking on async worker");
            }
            return Err(RecvError::Reentrant { trace });
        }
        let shared = if on_pool_thread() {
            exec_state::active_exec_shared()
        } else {
            None
        };
        match wait_future_with_stealing(poll_fn(|cx| self.poll_recv(cx)), None, shared.as_deref()) {
            WaitOutcome::Completed(opt) => Ok(opt),
            WaitOutcome::TimedOut => Err(RecvError::Timeout),
        }
    }

    /// Close the receiving half so no further messages can be sent.
    pub fn close(&mut self) {
        match &mut self.inner {
            ReceiverInner::Bounded(rx) => rx.close(),
            ReceiverInner::Unbounded(rx) => rx.close(),
        }
    }
}

/// Sending half of a [`oneshot`] channel.
pub struct OneshotSender<T> {
    inner: tokio_oneshot::Sender<T>,
}

impl<T> OneshotSender<T> {
    /// Send the single value without blocking. Returns `Err(value)` if the receiver was dropped.
    pub fn send(self, value: T) -> Result<(), T> {
        self.inner.send(value)
    }

    /// Returns `true` if the receiver has been dropped.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

/// Receiving half of a [`oneshot`] channel.
pub struct OneshotReceiver<T> {
    inner: tokio_oneshot::Receiver<T>,
}

impl<T> OneshotReceiver<T> {
    /// Attempt to receive the oneshot value without blocking.
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        self.inner.try_recv().map_err(|err| match err {
            tokio_oneshot::error::TryRecvError::Empty => TryRecvError::Empty,
            tokio_oneshot::error::TryRecvError::Closed => TryRecvError::Disconnected,
        })
    }

    /// Synchronously block until the value arrives or the sender is dropped.
    ///
    /// Returns [`RecvError::Reentrant`] if called on an async worker thread (R10), or
    /// [`RecvError::Closed`] if the sender dropped without sending.
    pub fn recv_blocking(mut self) -> Result<T, RecvError> {
        if on_async_worker() {
            let trace = Trace::capture();
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::error!("reentrant chan::OneshotReceiver::recv_blocking on async worker");
            }
            return Err(RecvError::Reentrant { trace });
        }
        let shared = if on_pool_thread() {
            exec_state::active_exec_shared()
        } else {
            None
        };
        match wait_future_with_stealing(Pin::new(&mut self.inner), None, shared.as_deref()) {
            WaitOutcome::Completed(Ok(val)) => Ok(val),
            WaitOutcome::Completed(Err(_)) => Err(RecvError::Closed),
            WaitOutcome::TimedOut => Err(RecvError::Timeout),
        }
    }
}

impl<T> Future for OneshotReceiver<T> {
    type Output = Result<T, RecvError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match Pin::new(&mut self.inner).poll(cx) {
            Poll::Ready(Ok(val)) => Poll::Ready(Ok(val)),
            Poll::Ready(Err(_)) => Poll::Ready(Err(RecvError::Closed)),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Create a bounded non-blocking channel with capacity `capacity`.
///
/// ```
/// use core::num::NonZeroUsize;
/// use ouro_runtime::chan::{self, TrySendError};
///
/// let (tx, mut rx) = chan::bounded::<u32>(NonZeroUsize::MIN);
/// assert_eq!(tx.try_send(7), Ok(()));
/// assert_eq!(tx.try_send(8), Err(TrySendError::Full(8)));
/// assert_eq!(rx.recv_blocking().unwrap(), Some(7));
/// ```
#[must_use]
pub fn bounded<T: Send>(capacity: NonZeroUsize) -> (Sender<T>, Receiver<T>) {
    let (tx, rx) = mpsc::channel(capacity.get());
    (
        Sender { inner: tx },
        Receiver {
            inner: ReceiverInner::Bounded(rx),
        },
    )
}

/// Create an unbounded channel whose sender never blocks while the receiver lives.
///
/// ```
/// use ouro_runtime::chan;
///
/// let (tx, mut rx) = chan::unbounded::<u32>();
/// tx.send(42).unwrap();
/// assert_eq!(rx.recv_blocking().unwrap(), Some(42));
/// ```
#[must_use]
pub fn unbounded<T: Send>() -> (UnboundedSender<T>, Receiver<T>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (
        UnboundedSender { inner: tx },
        Receiver {
            inner: ReceiverInner::Unbounded(rx),
        },
    )
}

/// Create a single-use oneshot channel.
///
/// ```
/// use ouro_runtime::chan;
///
/// let (tx, rx) = chan::oneshot::<u32>();
/// tx.send(99).unwrap();
/// assert_eq!(rx.recv_blocking().unwrap(), 99);
/// ```
#[must_use]
pub fn oneshot<T: Send>() -> (OneshotSender<T>, OneshotReceiver<T>) {
    let (tx, rx) = tokio_oneshot::channel();
    (OneshotSender { inner: tx }, OneshotReceiver { inner: rx })
}
