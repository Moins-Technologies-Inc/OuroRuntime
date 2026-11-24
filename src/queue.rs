//! Keyed latest-value coalescing queue [`Coalescing`] and [`Producer`] (CORE-010, ruling R11).

use std::fmt;
use std::hash::Hash;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;

use crate::errors::RecvError;

/// Error returned by [`Producer::push`] when the [`Coalescing`] receiver has been dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gone<T>(pub T);

impl<T> fmt::Display for Gone<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("coalescing queue receiver dropped")
    }
}

impl<T: fmt::Debug> std::error::Error for Gone<T> {}

/// Item yielded by a [`Coalescing`] queue.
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

/// Sending half of a [`Coalescing`] queue; `Clone` and never blocks.
pub struct Producer<K: Eq + Hash + Clone, V> {
    _marker: PhantomData<(K, V)>,
}

impl<K: Eq + Hash + Clone, V> Clone for Producer<K, V> {
    fn clone(&self) -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<K: Eq + Hash + Clone, V> Drop for Producer<K, V> {
    fn drop(&mut self) {}
}

impl<K: Eq + Hash + Clone, V> Producer<K, V> {
    /// Insert or replace `key` with `value` without blocking.
    ///
    /// If `key` is already queued, its value is replaced in place without changing its
    /// FIFO position. If adding a new key would exceed `capacity`, the queue is cleared,
    /// `dropped` accumulates the cleared count, and `(key, value)` is enqueued.
    ///
    /// ```no_run
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::Coalescing;
    /// let (tx, rx) = Coalescing::<&str, u32>::new(NonZeroUsize::new(4).unwrap());
    /// tx.push("k", 1).unwrap();
    /// let _ = rx.try_recv();
    /// ```
    pub fn push(&self, key: K, value: V) -> Result<(), Gone<(K, V)>> {
        // RED stub
        Err(Gone((key, value)))
    }
}

/// Receiving half of a bounded keyed latest-value coalescing queue.
pub struct Coalescing<K: Eq + Hash + Clone, V> {
    _marker: PhantomData<(K, V)>,
}

impl<K: Eq + Hash + Clone, V> Drop for Coalescing<K, V> {
    fn drop(&mut self) {}
}

struct StubStream<K, V>(PhantomData<(K, V)>);

impl<K, V> Stream for StubStream<K, V> {
    type Item = Item<K, V>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

impl<K: Eq + Hash + Clone, V> Coalescing<K, V> {
    /// Create a new bounded coalescing queue with `capacity` distinct keys.
    ///
    /// ```no_run
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::Coalescing;
    /// let (_tx, _rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(16).unwrap());
    /// ```
    #[must_use]
    pub fn new(_capacity: NonZeroUsize) -> (Producer<K, V>, Self) {
        (
            Producer {
                _marker: PhantomData,
            },
            Self {
                _marker: PhantomData,
            },
        )
    }

    /// Receive the next item immediately if one is ready.
    ///
    /// ```no_run
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::Coalescing;
    /// let (_tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    /// assert!(rx.try_recv().is_none());
    /// ```
    #[must_use]
    pub fn try_recv(&self) -> Option<Item<K, V>> {
        None
    }

    /// Block until an item arrives or every [`Producer`] is dropped.
    ///
    /// Returns [`RecvError::Reentrant`] when called on an async worker (ruling R10).
    ///
    /// ```no_run
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::Coalescing;
    /// let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    /// tx.push(1, 2).unwrap();
    /// let _ = rx.recv();
    /// ```
    pub fn recv(&self) -> Result<Item<K, V>, RecvError> {
        Err(RecvError::Closed)
    }

    /// Block until an item arrives, `timeout` elapses, or every [`Producer`] is dropped.
    ///
    /// Returns [`RecvError::Reentrant`] when called on an async worker (ruling R10).
    ///
    /// ```no_run
    /// use std::num::NonZeroUsize;
    /// use std::time::Duration;
    /// use ouro_runtime::queue::Coalescing;
    /// let (_tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    /// let _ = rx.recv_timeout(Duration::from_millis(1));
    /// ```
    pub fn recv_timeout(&self, _timeout: Duration) -> Result<Item<K, V>, RecvError> {
        Err(RecvError::Timeout)
    }

    /// Asynchronously wait for the next item, returning `None` when every [`Producer`]
    /// is dropped and the queue is empty.
    ///
    /// ```no_run
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::Coalescing;
    /// async fn drain() {
    ///     let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    ///     drop(tx);
    ///     assert!(rx.next().await.is_none());
    /// }
    /// ```
    pub async fn next(&self) -> Option<Item<K, V>> {
        None
    }

    /// Convert this receiver into a [`futures_core::Stream`] of [`Item`]s.
    ///
    /// ```no_run
    /// use std::num::NonZeroUsize;
    /// use ouro_runtime::queue::Coalescing;
    /// let (_tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    /// let _stream = rx.into_stream();
    /// ```
    pub fn into_stream(self) -> impl Stream<Item = Item<K, V>> + Send
    where
        K: Send + Sync + 'static,
        V: Send + 'static,
    {
        StubStream(PhantomData)
    }
}
