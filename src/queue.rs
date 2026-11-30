//! Keyed latest-value coalescing queue (`queue::Coalescing`, CORE-010 Slice 1b, R11).
//!
//! Works standalone without [`crate::Exec`] and after [`crate::Runtime::shutdown`].
//! Enforces strict lock discipline (`D1B-F2`/`D2B-F1`): zero user `Drop`, `Clone`,
//! waker notification, or logging ever runs while the internal mutex is held.

use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use futures_core::Stream;
use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;

use crate::error::Trace;
use crate::errors::RecvError;
use crate::tls::{RuntimeLogGuard, on_async_worker};

/// Minimum interval between rate-limited coalescing overflow warnings per queue.
const OVERFLOW_WARN_INTERVAL_MS: u64 = 60_000;

/// Error returned by [`Producer::push`] when the [`Coalescing`] receiver has been dropped.
///
/// ```
/// use ouro_runtime::queue::Gone;
///
/// let err = Gone(("k", 1u32));
/// assert_eq!(err.0, ("k", 1));
/// ```
#[derive(Debug, PartialEq, Eq)]
pub struct Gone<T>(pub T);

impl<T> fmt::Display for Gone<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("coalescing queue receiver is gone")
    }
}

impl<T: fmt::Debug> std::error::Error for Gone<T> {}

/// Item yielded by [`Coalescing`].
///
/// ```
/// use ouro_runtime::queue::Item;
///
/// let v: Item<&str, u32> = Item::Value("temp", 42);
/// let r: Item<&str, u32> = Item::Resync { dropped: 3 };
/// assert_ne!(v, r);
/// ```
#[derive(Debug, PartialEq, Eq)]
pub enum Item<K, V> {
    /// Latest value for `K` in FIFO insertion order.
    Value(K, V),
    /// Queue overflowed; `dropped` distinct entries were discarded since the previous `Resync`.
    Resync {
        /// Cumulative number of discarded distinct entries since the last `Resync`.
        dropped: u64,
    },
}

struct MapState<K, V> {
    order: VecDeque<K>,
    map: HashMap<K, V>,
    dropped: u64,
    producers: usize,
    receiver_alive: bool,
}

struct Shared<K, V> {
    capacity: usize,
    state: Mutex<MapState<K, V>>,
    cvar: Condvar,
    notify: Arc<Notify>,
    epoch: Instant,
    last_overflow_warn_ms: AtomicU64,
}

impl<K, V> Shared<K, V> {
    fn warn_overflow_rate_limited(&self, dropped: u64) {
        let now_ms = u64::try_from(self.epoch.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let prev = self.last_overflow_warn_ms.load(Ordering::Relaxed);
        if (prev == 0 || now_ms.saturating_sub(prev) >= OVERFLOW_WARN_INTERVAL_MS)
            && self
                .last_overflow_warn_ms
                .compare_exchange(prev, now_ms, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
        {
            tracing::warn!(queue = "coalescing", dropped, "coalescing overflow");
        }
    }
}

enum PopResult<K, V> {
    Item(Item<K, V>),
    Empty,
    Closed,
}

/// Sending half of a [`Coalescing`] queue.
///
/// Cheaply [`Clone`]able; every clone counts as an active producer. Dropping the last
/// `Producer` wakes any waiting receiver.
///
/// ```
/// use core::num::NonZeroUsize;
/// use ouro_runtime::queue::{Coalescing, Item};
///
/// let (tx, rx) = Coalescing::<&str, u32>::new(NonZeroUsize::MIN);
/// let tx2 = tx.clone();
/// tx.push("k", 1).unwrap();
/// tx2.push("k", 2).unwrap();
/// assert_eq!(rx.try_recv(), Some(Item::Value("k", 2)));
/// ```
pub struct Producer<K: Eq + Hash + Clone, V> {
    shared: Arc<Shared<K, V>>,
}

impl<K: Eq + Hash + Clone, V> Clone for Producer<K, V> {
    fn clone(&self) -> Self {
        {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.producers = state.producers.saturating_add(1);
        }
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<K: Eq + Hash + Clone, V> Drop for Producer<K, V> {
    fn drop(&mut self) {
        let closed = {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.producers = state.producers.saturating_sub(1);
            state.producers == 0
        };
        if closed {
            self.shared.cvar.notify_all();
            self.shared.notify.notify_waiters();
        }
    }
}

impl<K: Eq + Hash + Clone, V> Producer<K, V> {
    /// Push `(key, value)` without blocking.
    ///
    /// - If `key` is already queued, its value is replaced in place (keeping its FIFO position).
    /// - If `key` is new and `capacity` distinct keys are already queued, all queued entries are
    ///   cleared (`dropped += cleared`), this item is enqueued, and the next receive yields
    ///   [`Item::Resync`] before this item.
    /// - Returns `Err(Gone((key, value)))` if the [`Coalescing`] receiver has been dropped.
    pub fn push(&self, key: K, value: V) -> Result<(), Gone<(K, V)>> {
        // Clone key strictly outside the internal mutex (`D1B-F2`/`D2B-F1`).
        let key_copy = key.clone();

        let mut displaced_val: Option<V> = None;
        let mut unused_keys: Option<(K, K)> = None;
        let mut cleared_map: Option<HashMap<K, V>> = None;
        let mut cleared_order: Option<VecDeque<K>> = None;
        let mut overflow_total: Option<u64> = None;
        let mut rejected: Option<(K, V)> = None;

        {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            if !state.receiver_alive {
                rejected = Some((key, value));
            } else if let Some(slot) = state.map.get_mut(&key) {
                displaced_val = Some(core::mem::replace(slot, value));
                unused_keys = Some((key, key_copy));
            } else {
                if state.map.len() >= self.shared.capacity {
                    let cleared = u64::try_from(state.map.len()).unwrap_or(u64::MAX);
                    state.dropped = state.dropped.saturating_add(cleared);
                    cleared_map = Some(core::mem::take(&mut state.map));
                    cleared_order = Some(core::mem::take(&mut state.order));
                    overflow_total = Some(state.dropped);
                }
                state.map.insert(key, value);
                state.order.push_back(key_copy);
            }
        }

        // Drop all displaced/cleared user values strictly outside the mutex.
        drop(displaced_val);
        drop(unused_keys);
        drop(cleared_map);
        drop(cleared_order);

        if let Some(pair) = rejected {
            return Err(Gone(pair));
        }

        if let Some(dropped) = overflow_total {
            self.shared.warn_overflow_rate_limited(dropped);
        }

        self.shared.cvar.notify_one();
        self.shared.notify.notify_waiters();
        Ok(())
    }
}

/// Receiving half of a bounded keyed latest-value coalescing queue (R11).
///
/// Works standalone without [`crate::Exec`] and after [`crate::Runtime::shutdown`].
///
/// ```
/// use core::num::NonZeroUsize;
/// use ouro_runtime::queue::{Coalescing, Item};
///
/// let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(2).unwrap());
/// tx.push(1, 10).unwrap();
/// tx.push(1, 20).unwrap();
/// assert_eq!(rx.try_recv(), Some(Item::Value(1, 20)));
/// ```
pub struct Coalescing<K: Eq + Hash + Clone, V> {
    shared: Arc<Shared<K, V>>,
}

impl<K: Eq + Hash + Clone, V> Drop for Coalescing<K, V> {
    fn drop(&mut self) {
        let (old_map, old_order) = {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.receiver_alive = false;
            (
                core::mem::take(&mut state.map),
                core::mem::take(&mut state.order),
            )
        };
        // Drop queued keys and values strictly outside the mutex.
        drop(old_map);
        drop(old_order);
    }
}

impl<K: Eq + Hash + Clone, V> Coalescing<K, V> {
    /// Create a new bounded coalescing queue with `capacity` distinct keys.
    #[must_use]
    pub fn new(capacity: NonZeroUsize) -> (Producer<K, V>, Self) {
        let shared = Arc::new(Shared {
            capacity: capacity.get(),
            state: Mutex::new(MapState {
                order: VecDeque::new(),
                map: HashMap::new(),
                dropped: 0,
                producers: 1,
                receiver_alive: true,
            }),
            cvar: Condvar::new(),
            notify: Arc::new(Notify::new()),
            epoch: Instant::now(),
            last_overflow_warn_ms: AtomicU64::new(0),
        });
        (
            Producer {
                shared: Arc::clone(&shared),
            },
            Self { shared },
        )
    }

    fn pop_locked(state: &mut MapState<K, V>) -> (PopResult<K, V>, Option<K>) {
        if state.dropped > 0 {
            let dropped = core::mem::replace(&mut state.dropped, 0);
            return (PopResult::Item(Item::Resync { dropped }), None);
        }
        while let Some(key) = state.order.pop_front() {
            if let Some((k, v)) = state.map.remove_entry(&key) {
                return (PopResult::Item(Item::Value(k, v)), Some(key));
            }
            // Orphan key (should not occur); drop outside lock by returning via retry if needed.
            // Since `order` and `map` are maintained in 1-to-1 sync, `remove_entry` always hits.
        }
        if state.producers == 0 {
            (PopResult::Closed, None)
        } else {
            (PopResult::Empty, None)
        }
    }

    fn try_pop(&self) -> PopResult<K, V> {
        let (res, order_key) = {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Self::pop_locked(&mut state)
        };
        drop(order_key);
        res
    }

    /// Receive the next queued item without blocking, or `None` if currently empty.
    #[must_use]
    pub fn try_recv(&self) -> Option<Item<K, V>> {
        match self.try_pop() {
            PopResult::Item(item) => Some(item),
            PopResult::Empty | PopResult::Closed => None,
        }
    }

    /// Block the current thread until an item arrives or all producers are dropped.
    ///
    /// Returns [`RecvError::Reentrant`] if called on an async worker thread (R10), or
    /// [`RecvError::Closed`] once every [`Producer`] is dropped and the queue is empty.
    pub fn recv(&self) -> Result<Item<K, V>, RecvError> {
        if on_async_worker() {
            let trace = Trace::capture();
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::error!("reentrant Coalescing::recv on async worker");
            }
            return Err(RecvError::Reentrant { trace });
        }

        let (result, order_key) = {
            let mut guard = self
                .shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                match Self::pop_locked(&mut guard) {
                    (PopResult::Item(item), key) => break (Ok(item), key),
                    (PopResult::Closed, key) => break (Err(RecvError::Closed), key),
                    (PopResult::Empty, key) => {
                        debug_assert!(key.is_none());
                        guard = self
                            .shared
                            .cvar
                            .wait(guard)
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                    }
                }
            }
        };
        drop(order_key);
        result
    }

    /// Block the current thread up to `d` until an item arrives or all producers are dropped.
    ///
    /// Returns [`RecvError::Reentrant`] on an async worker thread (R10), [`RecvError::Timeout`]
    /// if `d` elapses, or [`RecvError::Closed`] once every [`Producer`] is dropped and the
    /// queue is empty.
    pub fn recv_timeout(&self, d: Duration) -> Result<Item<K, V>, RecvError> {
        if on_async_worker() {
            let trace = Trace::capture();
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::error!("reentrant Coalescing::recv_timeout on async worker");
            }
            return Err(RecvError::Reentrant { trace });
        }

        if d.is_zero() {
            return match self.try_pop() {
                PopResult::Item(item) => Ok(item),
                PopResult::Closed => Err(RecvError::Closed),
                PopResult::Empty => Err(RecvError::Timeout),
            };
        }

        let Some(deadline) = Instant::now().checked_add(d) else {
            return self.recv();
        };

        let (result, order_key) = {
            let mut guard = self
                .shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                match Self::pop_locked(&mut guard) {
                    (PopResult::Item(item), key) => break (Ok(item), key),
                    (PopResult::Closed, key) => break (Err(RecvError::Closed), key),
                    (PopResult::Empty, key) => {
                        debug_assert!(key.is_none());
                        let rem = deadline.saturating_duration_since(Instant::now());
                        if rem.is_zero() {
                            break (Err(RecvError::Timeout), None);
                        }
                        let (next_guard, wait_res) = self
                            .shared
                            .cvar
                            .wait_timeout(guard, rem)
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard = next_guard;
                        if wait_res.timed_out() {
                            match Self::pop_locked(&mut guard) {
                                (PopResult::Item(item), k) => break (Ok(item), k),
                                (PopResult::Closed, k) => break (Err(RecvError::Closed), k),
                                (PopResult::Empty, _) => break (Err(RecvError::Timeout), None),
                            }
                        }
                    }
                }
            }
        };
        drop(order_key);
        result
    }

    /// Asynchronously wait for the next item, returning `None` when every [`Producer`] is
    /// dropped and the queue is empty.
    pub async fn next(&self) -> Option<Item<K, V>> {
        loop {
            // Fast path: return ready items/close without registering a `Notify` waiter.
            match self.try_pop() {
                PopResult::Item(item) => return Some(item),
                PopResult::Closed => return None,
                PopResult::Empty => {}
            }
            let notified = self.shared.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.try_pop() {
                PopResult::Item(item) => return Some(item),
                PopResult::Closed => return None,
                PopResult::Empty => {}
            }
            notified.await;
        }
    }

    /// Convert this receiver into a [`futures_core::Stream`] of [`Item`]s.
    pub fn into_stream(self) -> impl Stream<Item = Item<K, V>> + Send
    where
        K: Send,
        V: Send,
    {
        CoalescingStream {
            queue: self,
            notified: None,
        }
    }
}

struct CoalescingStream<K: Eq + Hash + Clone, V> {
    queue: Coalescing<K, V>,
    notified: Option<Pin<Box<OwnedNotified>>>,
}

impl<K: Eq + Hash + Clone + Send, V: Send> Stream for CoalescingStream<K, V> {
    type Item = Item<K, V>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            // Fast path: check `try_pop()` before allocating/linking `OwnedNotified`.
            if this.notified.is_none() {
                match this.queue.try_pop() {
                    PopResult::Item(item) => return Poll::Ready(Some(item)),
                    PopResult::Closed => return Poll::Ready(None),
                    PopResult::Empty => {
                        let mut fut =
                            Box::pin(Arc::clone(&this.queue.shared.notify).notified_owned());
                        fut.as_mut().enable();
                        this.notified = Some(fut);
                    }
                }
            }

            match this.queue.try_pop() {
                PopResult::Item(item) => {
                    this.notified = None;
                    return Poll::Ready(Some(item));
                }
                PopResult::Closed => {
                    this.notified = None;
                    return Poll::Ready(None);
                }
                PopResult::Empty => {
                    if let Some(fut) = this.notified.as_mut() {
                        match fut.as_mut().poll(cx) {
                            Poll::Pending => return Poll::Pending,
                            Poll::Ready(()) => {
                                this.notified = None;
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gone_display_does_not_leak_payload() {
        let g = Gone("secret-value");
        assert!(!g.to_string().contains("secret-value"));
    }
}
