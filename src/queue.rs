//! Keyed latest-value coalescing queue [`Coalescing`] and [`Producer`] (CORE-010, ruling R11).

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures_core::Stream;
use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;

use crate::errors::RecvError;
use crate::reentrancy::reject_if_async_worker;
use crate::sync_util::{WaitOutcome, wait_condvar_opt};

/// Error returned by [`Producer::push`] when the [`Coalescing`] receiver has been dropped.
///
/// ```
/// use ouro_runtime::queue::Gone;
/// let err = Gone(("k", 1_u32));
/// assert_eq!(err.0, ("k", 1));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gone<T>(pub T);

impl<T> fmt::Display for Gone<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("coalescing queue receiver dropped")
    }
}

impl<T: fmt::Debug> std::error::Error for Gone<T> {}

/// Item yielded by a [`Coalescing`] queue.
///
/// ```
/// use ouro_runtime::queue::Item;
/// let item = Item::Value("k", 7_u32);
/// assert_eq!(item, Item::Value("k", 7));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Item<K, V> {
    /// Latest value for `K`, delivered in FIFO key insertion order.
    Value(K, V),
    /// Queue overflowed; `dropped` distinct entries were cleared since the last `Resync`.
    Resync {
        /// Total cleared entries accumulated across one or more overflows.
        dropped: u64,
    },
}

const OVERFLOW_WARN_INTERVAL: Duration = Duration::from_secs(60);

struct QueueState<K, V> {
    order: VecDeque<K>,
    values: HashMap<K, V>,
    dropped: u64,
    producers: usize,
    receiver_alive: bool,
    last_overflow_warn: Option<Instant>,
}

struct Inner<K, V> {
    capacity: NonZeroUsize,
    state: Mutex<QueueState<K, V>>,
    condvar: Condvar,
    notify: Arc<Notify>,
}

impl<K: Eq + Hash + Clone, V> Inner<K, V> {
    fn pop_locked(state: &mut QueueState<K, V>) -> Option<Item<K, V>> {
        if state.dropped > 0 {
            let dropped = std::mem::replace(&mut state.dropped, 0);
            return Some(Item::Resync { dropped });
        }
        while let Some(key) = state.order.pop_front() {
            if let Some(value) = state.values.remove(&key) {
                return Some(Item::Value(key, value));
            }
        }
        None
    }
}

/// Sending half of a [`Coalescing`] queue; `Clone` and never blocks.
pub struct Producer<K: Eq + Hash + Clone, V> {
    inner: Arc<Inner<K, V>>,
}

impl<K: Eq + Hash + Clone, V> Clone for Producer<K, V> {
    fn clone(&self) -> Self {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.producers = state.producers.saturating_add(1);
        drop(state);
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<K: Eq + Hash + Clone, V> Drop for Producer<K, V> {
    fn drop(&mut self) {
        let last_producer = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.producers = state.producers.saturating_sub(1);
            state.producers == 0
        };
        if last_producer {
            self.inner.condvar.notify_all();
            self.inner.notify.notify_waiters();
        }
    }
}

impl<K: Eq + Hash + Clone, V> Producer<K, V> {
    /// Insert or replace `key` with `value` without blocking.
    ///
    /// If `key` is already queued, its value is replaced in place without changing its
    /// FIFO position. If adding a new key would exceed `capacity`, the queue is cleared,
    /// `dropped` accumulates the cleared count, and `(key, value)` is enqueued.
    ///
    /// # Errors
    ///
    /// Returns [`Gone`] carrying `(key, value)` if the [`Coalescing`] receiver has been dropped.
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::{Coalescing, Item};
    /// let (tx, rx) = Coalescing::<&str, u32>::new(NonZeroUsize::new(4).unwrap());
    /// tx.push("k", 1).unwrap();
    /// tx.push("k", 2).unwrap();
    /// assert_eq!(rx.try_recv(), Some(Item::Value("k", 2)));
    /// ```
    pub fn push(&self, key: K, value: V) -> Result<(), Gone<(K, V)>> {
        // Invariant I9 (D1B-F2): collect displaced / overflow-cleared user values and drop
        // strictly *after* releasing `L11` (`self.inner.state`).
        let (warn_dropped, replaced_val, cleared_order, cleared_values) = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.receiver_alive {
                drop(state);
                return Err(Gone((key, value)));
            }

            let mut warn_dropped = None;
            let mut cleared_order = VecDeque::new();
            let mut cleared_values = HashMap::new();
            let replaced_val = if let Some(slot) = state.values.get_mut(&key) {
                Some(std::mem::replace(slot, value))
            } else {
                if state.values.len() >= self.inner.capacity.get() {
                    let cleared = u64::try_from(state.values.len()).unwrap_or(u64::MAX);
                    state.dropped = state.dropped.saturating_add(cleared);
                    cleared_order = std::mem::take(&mut state.order);
                    cleared_values = std::mem::take(&mut state.values);

                    let now = Instant::now();
                    if state
                        .last_overflow_warn
                        .is_none_or(|prev| now.duration_since(prev) >= OVERFLOW_WARN_INTERVAL)
                    {
                        state.last_overflow_warn = Some(now);
                        warn_dropped = Some(state.dropped);
                    }
                }
                state.order.push_back(key.clone());
                state.values.insert(key, value)
            };
            (warn_dropped, replaced_val, cleared_order, cleared_values)
        };

        drop(replaced_val);
        drop(cleared_order);
        drop(cleared_values);

        if let Some(dropped) = warn_dropped {
            tracing::warn!(dropped, "coalescing queue overflow");
        }

        self.inner.condvar.notify_one();
        self.inner.notify.notify_one();
        Ok(())
    }
}

/// Receiving half of a bounded keyed latest-value coalescing queue.
pub struct Coalescing<K: Eq + Hash + Clone, V> {
    inner: Arc<Inner<K, V>>,
}

impl<K: Eq + Hash + Clone, V> Drop for Coalescing<K, V> {
    fn drop(&mut self) {
        // Invariant I9 (D1B-F2): swap queued keys/values out and drop AFTER releasing `L11`.
        let (old_order, old_values) = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.receiver_alive = false;
            (
                std::mem::take(&mut state.order),
                std::mem::take(&mut state.values),
            )
        };
        drop(old_order);
        drop(old_values);
    }
}

struct CoalescingStream<K: Eq + Hash + Clone, V> {
    queue: Coalescing<K, V>,
    notified: Option<Pin<Box<OwnedNotified>>>,
}

impl<K: Eq + Hash + Clone, V> Stream for CoalescingStream<K, V> {
    type Item = Item<K, V>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            {
                let mut state = this
                    .queue
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(item) = Inner::pop_locked(&mut state) {
                    return Poll::Ready(Some(item));
                }
                if state.producers == 0 {
                    return Poll::Ready(None);
                }
            }

            if this.notified.is_none() {
                let mut n = Box::pin(Arc::clone(&this.queue.inner.notify).notified_owned());
                n.as_mut().enable();
                {
                    let mut state = this
                        .queue
                        .inner
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(item) = Inner::pop_locked(&mut state) {
                        return Poll::Ready(Some(item));
                    }
                    if state.producers == 0 {
                        return Poll::Ready(None);
                    }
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

impl<K: Eq + Hash + Clone, V> Coalescing<K, V> {
    /// Create a new bounded coalescing queue with `capacity` distinct keys.
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::Coalescing;
    /// let (_tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(16).unwrap());
    /// assert!(rx.try_recv().is_none());
    /// ```
    #[must_use]
    pub fn new(capacity: NonZeroUsize) -> (Producer<K, V>, Self) {
        let inner = Arc::new(Inner {
            capacity,
            state: Mutex::new(QueueState {
                order: VecDeque::new(),
                values: HashMap::new(),
                dropped: 0,
                producers: 1,
                receiver_alive: true,
                last_overflow_warn: None,
            }),
            condvar: Condvar::new(),
            notify: Arc::new(Notify::new()),
        });
        (
            Producer {
                inner: Arc::clone(&inner),
            },
            Self { inner },
        )
    }

    /// Receive the next item immediately if one is ready.
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::Coalescing;
    /// let (_tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    /// assert!(rx.try_recv().is_none());
    /// ```
    #[must_use]
    pub fn try_recv(&self) -> Option<Item<K, V>> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Inner::pop_locked(&mut state)
    }

    /// Block until an item arrives or every [`Producer`] is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Reentrant`] when called on an async worker (ruling R10),
    /// or [`RecvError::Closed`] when every [`Producer`] has been dropped and the queue is empty.
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::{Coalescing, Item};
    /// let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    /// tx.push(1, 2).unwrap();
    /// assert_eq!(rx.recv().unwrap(), Item::Value(1, 2));
    /// ```
    #[track_caller]
    pub fn recv(&self) -> Result<Item<K, V>, RecvError> {
        if let Some(trace) = reject_if_async_worker("queue.recv", std::panic::Location::caller()) {
            return Err(RecvError::Reentrant { trace });
        }

        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = None;
        match wait_condvar_opt(&self.inner.condvar, state, None, |s| {
            if let Some(item) = Inner::pop_locked(s) {
                out = Some(Ok(item));
                true
            } else if s.producers == 0 {
                out = Some(Err(RecvError::Closed));
                true
            } else {
                false
            }
        }) {
            WaitOutcome::Ready(_) => out.unwrap_or(Err(RecvError::Closed)),
            WaitOutcome::TimedOut(_) => Err(RecvError::Timeout),
        }
    }

    /// Block until an item arrives, `timeout` elapses, or every [`Producer`] is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError::Reentrant`] when called on an async worker (ruling R10),
    /// [`RecvError::Closed`] when all producers are dropped and the queue is empty, or
    /// [`RecvError::Timeout`] when `timeout` elapses first.
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use std::time::Duration;
    /// use ouro_runtime::RecvError;
    /// use ouro_runtime::queue::Coalescing;
    /// let (_tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    /// assert!(matches!(rx.recv_timeout(Duration::from_millis(1)), Err(RecvError::Timeout)));
    /// ```
    #[track_caller]
    pub fn recv_timeout(&self, timeout: Duration) -> Result<Item<K, V>, RecvError> {
        if let Some(trace) =
            reject_if_async_worker("queue.recv_timeout", std::panic::Location::caller())
        {
            return Err(RecvError::Reentrant { trace });
        }

        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = None;
        match wait_condvar_opt(&self.inner.condvar, state, Some(timeout), |s| {
            if let Some(item) = Inner::pop_locked(s) {
                out = Some(Ok(item));
                true
            } else if s.producers == 0 {
                out = Some(Err(RecvError::Closed));
                true
            } else {
                false
            }
        }) {
            WaitOutcome::Ready(_) => out.unwrap_or(Err(RecvError::Closed)),
            WaitOutcome::TimedOut(_) => Err(RecvError::Timeout),
        }
    }

    /// Asynchronously wait for the next item, returning `None` when every [`Producer`]
    /// is dropped and the queue is empty.
    ///
    /// ```
    /// use std::future::Future;
    /// use std::num::NonZeroUsize;
    /// use std::pin::pin;
    /// use std::task::{Context, Poll, Waker};
    /// use ouro_runtime::queue::Coalescing;
    ///
    /// let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    /// drop(tx);
    /// let mut fut = pin!(rx.next());
    /// let mut cx = Context::from_waker(Waker::noop());
    /// assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(None));
    /// ```
    pub async fn next(&self) -> Option<Item<K, V>> {
        loop {
            let mut notified = Box::pin(Arc::clone(&self.inner.notify).notified_owned());
            notified.as_mut().enable();
            {
                let mut state = self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(item) = Inner::pop_locked(&mut state) {
                    return Some(item);
                }
                if state.producers == 0 {
                    return None;
                }
            }
            notified.await;
        }
    }

    /// Convert this receiver into a [`futures_core::Stream`] of [`Item`]s.
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::Coalescing;
    /// let (_tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    /// let _stream = rx.into_stream();
    /// ```
    pub fn into_stream(self) -> impl Stream<Item = Item<K, V>> + Send
    where
        K: Send + 'static,
        V: Send + 'static,
    {
        CoalescingStream {
            queue: self,
            notified: None,
        }
    }
}
