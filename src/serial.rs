//! Bounded FIFO serial queue (`Serial<M>`, `Batch<'_, M>`, `SendError<M>`; CORE-010 Slice 1b).
//!
//! Runs one batch at a time on the elastic blocking pool with zero threads at rest.
//! Built on bounded `tokio::sync::mpsc` + runner-local leftover `VecDeque<M>` so no user
//! value (`M`, `S`) is ever dropped under an internal lock (`D1B-F2`) and undrained leftovers
//! remain first in the next batch across both normal completion and panic restarts (`F26`/`B-F1`).

use core::fmt;
use core::num::NonZeroUsize;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

use crate::exec::Exec;
use crate::tls::RuntimeLogGuard;

/// Minimum interval between rate-limited `"serial queue full"` warnings per queue.
const FULL_WARN_INTERVAL_MS: u64 = 60_000;

/// Error returned by [`Serial::try_send`].
///
/// Expected outcomes (not failure errors), so variants carry the unsent message without `Trace`.
///
/// ```
/// use ouro_runtime::SendError;
///
/// let err = SendError::Full(42u32);
/// assert_eq!(err, SendError::Full(42));
/// ```
#[derive(Debug, PartialEq, Eq)]
pub enum SendError<M> {
    /// The queue currently holds at least `capacity` messages.
    Full(M),
    /// The queue stopped (panic restarts exhausted or runtime shutting down).
    Gone(M),
}

impl<M> fmt::Display for SendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("serial queue is full"),
            Self::Gone(_) => f.write_str("serial queue is gone"),
        }
    }
}

impl<M: fmt::Debug> std::error::Error for SendError<M> {}

/// One batch of queued messages lent to a [`Serial`] queue's `on_batch` handler.
///
/// Messages not consumed from [`Batch::drain`] remain in FIFO order at the front of the next
/// batch across both normal return and panicking runs (`F26`/`B-F1`).
///
/// ```
/// use core::num::NonZeroUsize;
/// use ouro_runtime::{AppInfo, AppKind, Batch, exec, init};
///
/// let rt = init(AppInfo { name: "doc-batch", version: "0.1.0", kind: AppKind::Test }).unwrap();
/// let ex = exec().unwrap();
/// let serial = ex.serial("doc", NonZeroUsize::MIN, (), |(), batch: &mut Batch<'_, u32>| {
///     let _ = batch.len();
///     let _ = batch.is_empty();
///     let _sum: u32 = batch.drain().sum();
/// });
/// serial.try_send(1).unwrap();
/// drop(serial);
/// let _ = rt.shutdown();
/// ```
pub struct Batch<'q, M> {
    items: &'q mut VecDeque<M>,
    queued_len: &'q AtomicUsize,
}

impl<M> Batch<'_, M> {
    /// Number of messages currently remaining in this batch.
    #[must_use]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Returns `true` if no messages remain in this batch.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Iterate over the batch in FIFO send order, removing each yielded item.
    ///
    /// Dropping the returned iterator early leaves all unyielded items in place for the
    /// next batch.
    pub fn drain(&mut self) -> impl Iterator<Item = M> + '_ {
        BatchDrain {
            items: self.items,
            queued_len: self.queued_len,
        }
    }
}

struct BatchDrain<'a, M> {
    items: &'a mut VecDeque<M>,
    queued_len: &'a AtomicUsize,
}

impl<M> Iterator for BatchDrain<'_, M> {
    type Item = M;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.items.pop_front()?;
        self.queued_len.fetch_sub(1, Ordering::AcqRel);
        Some(item)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.items.len();
        (len, Some(len))
    }
}

impl<M> ExactSizeIterator for BatchDrain<'_, M> {}

trait ErasedRunner: Send {
    fn run_loop(self: Box<Self>);
}

enum RunnerSlot {
    Idle(Box<dyn ErasedRunner>),
    Running { reschedule: bool },
    Stopped,
}

struct SerialShared<M> {
    name: &'static str,
    capacity: usize,
    tx: mpsc::Sender<M>,
    queued_len: AtomicUsize,
    gone: AtomicBool,
    epoch: Instant,
    last_full_warn_ms: AtomicU64,
    exec: Exec,
    slot: Mutex<RunnerSlot>,
}

impl<M> SerialShared<M> {
    fn warn_full_rate_limited(&self) {
        let now_ms = u64::try_from(self.epoch.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let prev = self.last_full_warn_ms.load(Ordering::Relaxed);
        if (prev == 0 || now_ms.saturating_sub(prev) >= FULL_WARN_INTERVAL_MS)
            && self
                .last_full_warn_ms
                .compare_exchange(prev, now_ms, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
        {
            tracing::warn!(
                queue = self.name,
                capacity = self.capacity,
                "serial queue full"
            );
        }
    }
}

struct SerialRunner<S, M, F> {
    shared: Arc<SerialShared<M>>,
    rx: mpsc::Receiver<M>,
    leftovers: VecDeque<M>,
    state: S,
    on_batch: F,
    restarts_used: u16,
}

impl<S, M, F> ErasedRunner for SerialRunner<S, M, F>
where
    S: Send + 'static,
    M: Send + 'static,
    F: FnMut(&mut S, &mut Batch<'_, M>) + Send + 'static,
{
    fn run_loop(mut self: Box<Self>) {
        // True on entry (woken by a `try_send`) or immediately after a permitted panic restart
        // with remaining leftovers. Normal return clears it so undrained leftovers wait for new
        // arrivals instead of busy-looping.
        let mut should_run = true;
        loop {
            if self.shared.gone.load(Ordering::Acquire) || self.shared.exec.is_shutting_down() {
                self.stop_and_drop();
                return;
            }

            // Drain all currently queued channel messages behind any existing leftovers.
            loop {
                match self.rx.try_recv() {
                    Ok(msg) => {
                        self.leftovers.push_back(msg);
                        should_run = true;
                    }
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        if self.leftovers.is_empty() || !should_run {
                            self.stop_and_drop();
                            return;
                        }
                        break;
                    }
                }
            }

            if self.leftovers.is_empty() || !should_run {
                match self.try_park() {
                    Some(runner) => {
                        self = runner;
                        should_run = false;
                        continue;
                    }
                    None => return,
                }
            }

            let batch_start = Instant::now();
            let before_len = self.leftovers.len();
            let panicked = {
                let mut batch = Batch {
                    items: &mut self.leftovers,
                    queued_len: &self.shared.queued_len,
                };
                let state = &mut self.state;
                let on_batch = &mut self.on_batch;
                catch_unwind(AssertUnwindSafe(|| {
                    on_batch(state, &mut batch);
                }))
                .is_err()
            };
            let consumed = before_len.saturating_sub(self.leftovers.len());
            let elapsed_us = u64::try_from(batch_start.elapsed().as_micros()).unwrap_or(u64::MAX);

            if panicked {
                self.shared
                    .exec
                    .shared()
                    .tasks_panicked
                    .fetch_add(1, Ordering::AcqRel);
                if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                    tracing::error!(
                        job = self.shared.name,
                        kind = "serial",
                        reason = "panic",
                        "job panicked"
                    );
                }

                self.restarts_used = self.restarts_used.saturating_add(1);
                let max_restarts = u16::from(
                    self.shared
                        .exec
                        .shared()
                        .serial_restarts
                        .load(Ordering::Acquire),
                );
                if self.restarts_used > max_restarts {
                    self.shared.gone.store(true, Ordering::Release);
                    self.stop_and_drop();
                    return;
                }

                // Restart permitted: immediately process remaining leftovers (B-F1) if any.
                should_run = !self.leftovers.is_empty();
            } else {
                if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                    tracing::debug!(
                        queue = self.shared.name,
                        messages = consumed,
                        elapsed_us,
                        "serial batch processed"
                    );
                }
                should_run = false;
            }
        }
    }
}

impl<S, M, F> SerialRunner<S, M, F>
where
    S: Send + 'static,
    M: Send + 'static,
    F: FnMut(&mut S, &mut Batch<'_, M>) + Send + 'static,
{
    fn stop_and_drop(self: Box<Self>) {
        self.shared.gone.store(true, Ordering::Release);
        {
            let mut guard = self
                .shared
                .slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Only overwrite Running/Stopped; never drop a Runner under the lock.
            if !matches!(*guard, RunnerSlot::Idle(_)) {
                *guard = RunnerSlot::Stopped;
            }
        }
        // Drop `self` (state `S`, closure `F`, `leftovers`, `rx`) outside every lock.
        drop(self);
    }

    /// Returns `None` if parked (or stopped) and the blocking job should exit,
    /// or `Some(self)` if a concurrent `try_send` requested a reschedule.
    fn try_park(self: Box<Self>) -> Option<Box<Self>> {
        let shared = Arc::clone(&self.shared);
        let mut guard = shared
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *guard {
            RunnerSlot::Running { reschedule } if *reschedule => {
                *reschedule = false;
                drop(guard);
                Some(self)
            }
            RunnerSlot::Running { .. } => {
                // Previous state is `Running` (no user types), so replacing with `Idle(self)`
                // drops zero user values under the lock.
                *guard = RunnerSlot::Idle(self);
                None
            }
            RunnerSlot::Stopped | RunnerSlot::Idle(_) => {
                drop(guard);
                drop(self);
                None
            }
        }
    }
}

/// Bounded FIFO serial queue handle created by [`Exec::serial`].
///
/// Messages are processed one batch at a time on the elastic blocking pool with no thread at rest.
///
/// ```
/// use core::num::NonZeroUsize;
/// use ouro_runtime::{AppInfo, AppKind, exec, init};
///
/// let rt = init(AppInfo { name: "doc-serial", version: "0.1.0", kind: AppKind::Test }).unwrap();
/// let ex = exec().unwrap();
/// let serial = ex.serial("doc-serial", NonZeroUsize::MIN, 0u32, |sum, batch| {
///     for n in batch.drain() {
///         *sum += n;
///     }
/// });
/// serial.try_send(5).unwrap();
/// drop(serial);
/// let _ = rt.shutdown();
/// ```
pub struct Serial<M> {
    shared: Arc<SerialShared<M>>,
}

pub(crate) fn new_serial<S, M, F>(
    exec: Exec,
    name: &'static str,
    capacity: NonZeroUsize,
    state: S,
    on_batch: F,
) -> Serial<M>
where
    S: Send + 'static,
    M: Send + 'static,
    F: FnMut(&mut S, &mut Batch<'_, M>) + Send + 'static,
{
    let cap = capacity.get();
    let (tx, rx) = mpsc::channel(cap);
    let shared = Arc::new(SerialShared {
        name,
        capacity: cap,
        tx,
        queued_len: AtomicUsize::new(0),
        gone: AtomicBool::new(false),
        epoch: Instant::now(),
        last_full_warn_ms: AtomicU64::new(0),
        exec,
        slot: Mutex::new(RunnerSlot::Stopped),
    });

    if shared.exec.is_shutting_down() {
        shared.gone.store(true, Ordering::Release);
    } else {
        let runner: Box<dyn ErasedRunner> = Box::new(SerialRunner {
            shared: Arc::clone(&shared),
            rx,
            leftovers: VecDeque::new(),
            state,
            on_batch,
            restarts_used: 0,
        });
        let mut guard = shared
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = RunnerSlot::Idle(runner);
    }

    Serial { shared }
}

impl<M: Send> Serial<M> {
    /// Attempt to enqueue `msg` without blocking.
    ///
    /// Returns [`SendError::Full`] when the queue currently holds at least `capacity` messages
    /// (including undrained leftovers), or [`SendError::Gone`] once the queue has stopped or
    /// runtime shutdown has begun.
    pub fn try_send(&self, msg: M) -> Result<(), SendError<M>> {
        if self.shared.gone.load(Ordering::Acquire) || self.shared.exec.is_shutting_down() {
            return Err(SendError::Gone(msg));
        }

        // Reserve one slot in `queued_len` (bounds channel entries + leftovers).
        let mut cur = self.shared.queued_len.load(Ordering::Acquire);
        loop {
            if cur >= self.shared.capacity {
                self.shared.warn_full_rate_limited();
                return Err(SendError::Full(msg));
            }
            match self.shared.queued_len.compare_exchange_weak(
                cur,
                cur.saturating_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }

        match self.shared.tx.try_send(msg) {
            Ok(()) => {}
            Err(TrySendError::Full(m)) => {
                self.shared.queued_len.fetch_sub(1, Ordering::AcqRel);
                self.shared.warn_full_rate_limited();
                return Err(SendError::Full(m));
            }
            Err(TrySendError::Closed(m)) => {
                self.shared.queued_len.fetch_sub(1, Ordering::AcqRel);
                self.shared.gone.store(true, Ordering::Release);
                return Err(SendError::Gone(m));
            }
        }

        let runner_to_spawn = {
            let mut guard = self
                .shared
                .slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &mut *guard {
                RunnerSlot::Idle(_) => {
                    let prev =
                        core::mem::replace(&mut *guard, RunnerSlot::Running { reschedule: false });
                    if let RunnerSlot::Idle(runner) = prev {
                        Some(runner)
                    } else {
                        None
                    }
                }
                RunnerSlot::Running { reschedule } => {
                    *reschedule = true;
                    None
                }
                RunnerSlot::Stopped => None,
            }
        };

        if let Some(runner) = runner_to_spawn {
            let spawned = self
                .shared
                .exec
                .spawn_blocking_detached(move || runner.run_loop());
            if !spawned {
                self.shared.gone.store(true, Ordering::Release);
                let mut guard = self
                    .shared
                    .slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if !matches!(*guard, RunnerSlot::Idle(_)) {
                    *guard = RunnerSlot::Stopped;
                }
            }
        }

        Ok(())
    }

    /// Number of messages currently queued (including undrained leftovers).
    #[must_use]
    pub fn len(&self) -> usize {
        self.shared.queued_len.load(Ordering::Acquire)
    }

    /// Returns `true` if no messages are currently queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<M> Drop for Serial<M> {
    fn drop(&mut self) {
        self.shared.gone.store(true, Ordering::Release);
        let idle_runner = {
            let mut guard = self
                .shared
                .slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match core::mem::replace(&mut *guard, RunnerSlot::Stopped) {
                RunnerSlot::Idle(runner) => Some(runner),
                RunnerSlot::Running { .. } | RunnerSlot::Stopped => None,
            }
        };
        // Drop `idle_runner` (state `S`, closure `F`, `leftovers`, `rx`) strictly outside the lock.
        drop(idle_runner);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_early_drop_preserves_remaining_items_and_updates_len() {
        let mut items = VecDeque::from([10u32, 20, 30]);
        let queued = AtomicUsize::new(3);
        let mut batch = Batch {
            items: &mut items,
            queued_len: &queued,
        };
        assert_eq!(batch.len(), 3);
        assert!(!batch.is_empty());

        {
            let mut it = batch.drain();
            assert_eq!(it.size_hint(), (3, Some(3)));
            assert_eq!(it.next(), Some(10));
            assert_eq!(it.size_hint(), (2, Some(2)));
        }

        assert_eq!(batch.len(), 2);
        assert_eq!(queued.load(Ordering::Acquire), 2);
        let rest: Vec<u32> = batch.drain().collect();
        assert_eq!(rest, vec![20, 30]);
        assert!(batch.is_empty());
        assert_eq!(queued.load(Ordering::Acquire), 0);
    }

    #[test]
    fn send_error_display_does_not_leak_payload() {
        let full = SendError::Full("secret-payload");
        let gone = SendError::Gone("secret-payload");
        assert!(!full.to_string().contains("secret-payload"));
        assert!(!gone.to_string().contains("secret-payload"));
    }
}
