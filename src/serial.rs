//! Bounded FIFO [`Serial`] queue with coalesced [`Batch`] delivery and bounded panic restarts (CORE-010, F26).

use std::collections::VecDeque;
use std::fmt;
use std::marker::PhantomData;
use std::num::NonZeroUsize;

/// Error returned by [`Serial::try_send`].
#[derive(Debug, PartialEq, Eq)]
pub enum SendError<M> {
    /// The queue currently holds at least `capacity` waiting messages.
    Full(M),
    /// The queue has stopped permanently (after exhausting `runtime.serial_restarts`).
    Gone(M),
}

impl<M> fmt::Display for SendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("serial queue is full"),
            Self::Gone(_) => f.write_str("serial queue has stopped"),
        }
    }
}

impl<M: fmt::Debug> std::error::Error for SendError<M> {}

/// Messages of one batch lent to the `on_batch` handler of [`Serial`].
///
/// Messages not taken by [`Batch::drain`] stay queued, in order, at the front of
/// the next batch (nothing is dropped; F26).
pub struct Batch<'q, M> {
    items: &'q mut VecDeque<M>,
}

impl<'q, M> Batch<'q, M> {
    #[allow(dead_code)]
    pub(crate) fn new(items: &'q mut VecDeque<M>) -> Self {
        Self { items }
    }

    /// Number of messages currently in this batch.
    ///
    /// ```no_run
    /// # use ouro_runtime::Batch;
    /// # fn inspect(b: &Batch<'_, u32>) {
    /// let _ = b.len();
    /// # }
    /// ```
    #[must_use]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether no messages remain in this batch.
    ///
    /// ```no_run
    /// # use ouro_runtime::Batch;
    /// # fn inspect(b: &Batch<'_, u32>) {
    /// let _ = b.is_empty();
    /// # }
    /// ```
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Drain messages in FIFO send order. Dropping the iterator early leaves
    /// remaining messages queued at the front of the next batch.
    ///
    /// ```no_run
    /// # use ouro_runtime::Batch;
    /// # fn take_one(b: &mut Batch<'_, u32>) -> Option<u32> {
    /// b.drain().next()
    /// # }
    /// ```
    pub fn drain(&mut self) -> impl Iterator<Item = M> + '_ {
        BatchDrain { items: self.items }
    }
}

struct BatchDrain<'a, M> {
    items: &'a mut VecDeque<M>,
}

impl<M> Iterator for BatchDrain<'_, M> {
    type Item = M;

    fn next(&mut self) -> Option<Self::Item> {
        self.items.pop_front()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.items.len();
        (len, Some(len))
    }
}

impl<M> ExactSizeIterator for BatchDrain<'_, M> {}

/// Bounded FIFO serial queue executing one batch at a time on the elastic blocking pool.
pub struct Serial<M> {
    _marker: PhantomData<fn(M)>,
}

impl<M> Drop for Serial<M> {
    fn drop(&mut self) {}
}

impl<M> Clone for Serial<M> {
    fn clone(&self) -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<M: Send + 'static> Serial<M> {
    pub(crate) fn spawn_new<S>(
        _handle: tokio::runtime::Handle,
        _name: &'static str,
        _capacity: NonZeroUsize,
        _state: S,
        _on_batch: impl FnMut(&mut S, &mut Batch<'_, M>) + Send + 'static,
    ) -> Self
    where
        S: Send + 'static,
    {
        // RED stub
        Self {
            _marker: PhantomData,
        }
    }

    /// Enqueue `msg` without blocking.
    ///
    /// Returns [`SendError::Full`] when `capacity` messages are already waiting,
    /// or [`SendError::Gone`] once the queue has stopped.
    ///
    /// ```no_run
    /// # use std::num::NonZeroUsize;
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let serial = exec.serial("demo", NonZeroUsize::new(4).unwrap(), (), |_, batch| {
    ///     for _ in batch.drain() {}
    /// });
    /// serial.try_send(1_u32).unwrap();
    /// ```
    pub fn try_send(&self, msg: M) -> Result<(), SendError<M>> {
        // RED stub
        Err(SendError::Gone(msg))
    }

    /// Number of messages currently waiting in the queue.
    ///
    /// ```no_run
    /// # use std::num::NonZeroUsize;
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let serial = exec.serial("demo", NonZeroUsize::new(4).unwrap(), (), |_, batch| {
    ///     for _ in batch.drain() {}
    /// });
    /// let _ = serial.len();
    /// ```
    #[must_use]
    pub fn len(&self) -> usize {
        0
    }

    /// Whether no messages are currently waiting in the queue.
    ///
    /// ```no_run
    /// # use std::num::NonZeroUsize;
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let serial = exec.serial("demo", NonZeroUsize::new(4).unwrap(), (), |_, batch| {
    ///     for _ in batch.drain() {}
    /// });
    /// assert!(serial.is_empty());
    /// ```
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
