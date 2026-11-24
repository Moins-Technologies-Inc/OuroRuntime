//! Bounded FIFO [`Serial`] queue with coalesced [`Batch`] delivery and bounded panic restarts (CORE-010, F26, I3, I5).

use std::collections::VecDeque;
use std::fmt;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::init::{is_shutting_down, process_state};
use crate::reentrancy::PoolThreadGuard;
use crate::sync_util::LiveTaskGuard;

/// Error returned by [`Serial::try_send`].
///
/// ```
/// use ouro_runtime::SendError;
/// let err = SendError::Full(42_u32);
/// assert_eq!(err, SendError::Full(42));
/// ```
#[derive(Debug, PartialEq, Eq)]
pub enum SendError<M> {
    /// The queue currently holds at least `capacity` waiting messages.
    Full(M),
    /// The queue has stopped permanently (after exhausting `runtime.serial_restarts` or on shutdown).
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
/// the next batch (nothing is dropped; F26, I3).
pub struct Batch<'q, M> {
    items: &'q mut VecDeque<M>,
}

impl<'q, M> Batch<'q, M> {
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

trait BatchRunner<M>: Send {
    fn run(&mut self, batch: &mut Batch<'_, M>);
}

struct ClosureRunner<S, F> {
    state: S,
    on_batch: F,
}

impl<S, M, F> BatchRunner<M> for ClosureRunner<S, F>
where
    S: Send,
    F: FnMut(&mut S, &mut Batch<'_, M>) + Send,
{
    fn run(&mut self, batch: &mut Batch<'_, M>) {
        (self.on_batch)(&mut self.state, batch);
    }
}

struct QueueState<M> {
    items: VecDeque<M>,
    scheduled: bool,
    gone: bool,
    closed: bool,
    restarts_used: u8,
    last_full_warn: Option<Instant>,
}

struct SerialInner<M> {
    name: &'static str,
    capacity: NonZeroUsize,
    handle: tokio::runtime::Handle,
    tasks_live: Arc<AtomicUsize>,
    schedule: fn(Arc<Self>),
    queue: Mutex<QueueState<M>>,
    runner: Mutex<Option<Box<dyn BatchRunner<M>>>>,
}

struct SerialHandle<M> {
    inner: Arc<SerialInner<M>>,
}

/// Shared I9 helper: take and drop the runner strictly *outside* `L10` (`runner` lock).
fn clear_runner<M>(runner_lock: &Mutex<Option<Box<dyn BatchRunner<M>>>>) {
    let dropped = runner_lock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    drop(dropped);
}

/// Shared I9 helper: restore the runner under `L10` and drop any displaced value *outside* `L10`.
fn put_runner<M>(
    runner_lock: &Mutex<Option<Box<dyn BatchRunner<M>>>>,
    runner: Box<dyn BatchRunner<M>>,
) {
    let displaced = runner_lock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .replace(runner);
    drop(displaced);
}

impl<M> Drop for SerialHandle<M> {
    fn drop(&mut self) {
        let should_drop_runner = {
            let mut q = self
                .inner
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            q.closed = true;
            !q.scheduled
        };
        if should_drop_runner {
            clear_runner(&self.inner.runner);
        }
    }
}

/// Bounded FIFO serial queue executing one batch at a time on the elastic blocking pool.
pub struct Serial<M> {
    handle: Arc<SerialHandle<M>>,
}

impl<M> Clone for Serial<M> {
    fn clone(&self) -> Self {
        Self {
            handle: Arc::clone(&self.handle),
        }
    }
}

const FULL_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// Shared I3 helper: restore undrained leftovers to the front of `queue` in exact FIFO order.
fn requeue_leftovers<M>(queue: &mut VecDeque<M>, leftovers: &mut VecDeque<M>) {
    while let Some(item) = leftovers.pop_back() {
        queue.push_front(item);
    }
}

impl<M> Serial<M> {
    /// Number of messages currently waiting in the queue.
    ///
    /// ```no_run
    /// # use std::num::NonZeroUsize;
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let serial: ouro_runtime::Serial<u32> =
    ///     exec.serial("demo", NonZeroUsize::new(4).unwrap(), (), |_, batch| {
    ///         for _ in batch.drain() {}
    ///     });
    /// let _ = serial.len();
    /// ```
    #[must_use]
    pub fn len(&self) -> usize {
        self.handle
            .inner
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .items
            .len()
    }

    /// Whether no messages are currently waiting in the queue.
    ///
    /// ```no_run
    /// # use std::num::NonZeroUsize;
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let serial: ouro_runtime::Serial<u32> =
    ///     exec.serial("demo", NonZeroUsize::new(4).unwrap(), (), |_, batch| {
    ///         for _ in batch.drain() {}
    ///     });
    /// assert!(serial.is_empty());
    /// ```
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<M: Send> Serial<M> {
    /// Enqueue `msg` without blocking.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::Full`] when `capacity` messages are already waiting,
    /// or [`SendError::Gone`] once the queue has stopped or runtime shutdown has begun.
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
        let inner = &self.handle.inner;
        let need_schedule = {
            let mut q = inner
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if q.gone || is_shutting_down() {
                q.gone = true;
                // Invariant I9 (D1B-F2): swap queued user messages out and drop AFTER releasing `L9`.
                let cleared = std::mem::take(&mut q.items);
                drop(q);
                drop(cleared);
                return Err(SendError::Gone(msg));
            }
            if q.items.len() >= inner.capacity.get() {
                let now = Instant::now();
                let warn = q
                    .last_full_warn
                    .is_none_or(|prev| now.duration_since(prev) >= FULL_WARN_INTERVAL);
                if warn {
                    q.last_full_warn = Some(now);
                }
                drop(q);
                if warn {
                    tracing::warn!(
                        queue = inner.name,
                        capacity = inner.capacity.get(),
                        "serial queue full"
                    );
                }
                return Err(SendError::Full(msg));
            }
            q.items.push_back(msg);
            if q.scheduled {
                false
            } else {
                q.scheduled = true;
                true
            }
        };
        if need_schedule {
            (inner.schedule)(Arc::clone(inner));
        }
        Ok(())
    }
}

impl<M: Send + 'static> Serial<M> {
    pub(crate) fn spawn_new<S>(
        handle: tokio::runtime::Handle,
        tasks_live: Arc<AtomicUsize>,
        name: &'static str,
        capacity: NonZeroUsize,
        state: S,
        on_batch: impl FnMut(&mut S, &mut Batch<'_, M>) + Send + 'static,
    ) -> Self
    where
        S: Send + 'static,
    {
        let runner: Box<dyn BatchRunner<M>> = Box::new(ClosureRunner { state, on_batch });
        let inner = Arc::new(SerialInner {
            name,
            capacity,
            handle,
            tasks_live,
            schedule: schedule_batch::<M>,
            queue: Mutex::new(QueueState {
                items: VecDeque::new(),
                scheduled: false,
                gone: false,
                closed: false,
                restarts_used: 0,
                last_full_warn: None,
            }),
            runner: Mutex::new(Some(runner)),
        });
        Self {
            handle: Arc::new(SerialHandle { inner }),
        }
    }
}

fn schedule_batch<M: Send + 'static>(inner: Arc<SerialInner<M>>) {
    let handle = inner.handle.clone();
    // Invariant I5 (B-F4): track every scheduled Serial batch in `tasks_live` before submission.
    let live = LiveTaskGuard::new(Arc::clone(&inner.tasks_live));
    drop(handle.spawn_blocking(move || {
        let _live = live;
        run_serial_loop(inner);
    }));
}

fn run_serial_loop<M: Send + 'static>(inner: Arc<SerialInner<M>>) {
    let _pool_guard = PoolThreadGuard::enter();

    loop {
        let mut batch_items = {
            let mut q = inner
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if q.items.is_empty() {
                q.scheduled = false;
                let drop_runner = q.closed;
                drop(q);
                if drop_runner {
                    clear_runner(&inner.runner);
                }
                return;
            }
            std::mem::take(&mut q.items)
        };

        let Some(mut runner) = inner
            .runner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            inner
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .scheduled = false;
            return;
        };

        let initial_len = batch_items.len();
        let start = Instant::now();
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let mut batch = Batch::new(&mut batch_items);
            runner.run(&mut batch);
        }));

        match outcome {
            Ok(()) => {
                let drained = initial_len.saturating_sub(batch_items.len());
                let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
                tracing::debug!(
                    queue = inner.name,
                    messages = drained,
                    elapsed_us,
                    "serial batch processed"
                );

                put_runner(&inner.runner, runner);

                let (keep_going, drop_runner) = {
                    let mut q = inner
                        .queue
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let new_arrived = !q.items.is_empty();
                    requeue_leftovers(&mut q.items, &mut batch_items);
                    let should_continue = !q.items.is_empty()
                        && (drained > 0 || new_arrived)
                        && !(q.closed && drained == 0);
                    if should_continue {
                        (true, false)
                    } else {
                        q.scheduled = false;
                        (false, q.closed && q.items.is_empty())
                    }
                };

                if drop_runner {
                    clear_runner(&inner.runner);
                }
                if !keep_going {
                    return;
                }
            }
            Err(_) => {
                tracing::error!(
                    job = inner.name,
                    kind = "serial",
                    reason = "batch panicked",
                    "serial batch panicked"
                );
                let max_restarts =
                    process_state().map_or(1, |s| s.serial_restarts.load(Ordering::Relaxed));

                let (can_restart, cleared) = {
                    let mut q = inner
                        .queue
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if q.restarts_used < max_restarts {
                        q.restarts_used = q.restarts_used.saturating_add(1);
                        (true, VecDeque::new())
                    } else {
                        q.gone = true;
                        q.scheduled = false;
                        // Invariant I9 (D1B-F2): swap queued messages out and drop AFTER releasing `L9`.
                        (false, std::mem::take(&mut q.items))
                    }
                };
                drop(cleared);

                if !can_restart {
                    drop(runner);
                    return;
                }

                // Restore runner and undrained leftovers before deciding whether to continue (I3, B-F1).
                put_runner(&inner.runner, runner);

                let (keep_going, drop_runner) = {
                    let mut q = inner
                        .queue
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    requeue_leftovers(&mut q.items, &mut batch_items);
                    if !q.items.is_empty() {
                        (true, false)
                    } else {
                        q.scheduled = false;
                        (false, q.closed)
                    }
                };

                if drop_runner {
                    clear_runner(&inner.runner);
                }
                if !keep_going {
                    return;
                }
            }
        }
    }
}
