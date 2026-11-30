//! Bounded blocking-pool work queue supporting B1 pool-thread stealing and B2 shutdown cancellation.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::Thread;
use std::time::{Duration, Instant};

use crate::tls::RuntimeLogGuard;

/// Minimum interval between blocking-pool saturation warnings (milliseconds; CORE-010 §5/§6).
const SATURATION_WARN_INTERVAL_MS: u64 = 60_000;
/// Minimum head-task queue age before a pool at `pool_threads >= blocking_max` triggers stealing (`R3-B2`).
const POOL_CAP_STEAL_AGE: Duration = Duration::from_millis(1);

/// Outcome signalled over the blocking-job completion channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlockingOutcome {
    /// Closure returned normally and delivered its result to `ReportSlot`.
    Completed,
    /// Closure panicked (already logged and counted inside the blocking wrapper).
    Panicked,
}

type BlockingWork = Box<dyn FnOnce() + Send>;

struct BlockingTask {
    started: AtomicBool,
    enqueued_at: Instant,
    work: Mutex<Option<BlockingWork>>,
}

/// Handle allowing `Job::abort` to cancel a blocking job if it has not yet started, or
/// `Job::wait` on a pool thread to run its own unstarted job inline (`R2-M1`).
pub(crate) struct BlockingCancelHandle {
    task: Arc<BlockingTask>,
    queue: Arc<BlockingQueue>,
}

impl BlockingCancelHandle {
    pub(crate) fn cancel_if_unstarted(&self) {
        if self
            .task
            .started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.queue.blocking_queued.fetch_sub(1, Ordering::SeqCst);
            let work = self
                .task
                .work
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            drop(work);
        }
    }

    /// Attempt to claim and run this specific blocking task inline on the calling thread.
    pub(crate) fn try_run_self(&self) -> bool {
        if self
            .task
            .started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.queue.blocking_queued.fetch_sub(1, Ordering::SeqCst);
            let work = self
                .task
                .work
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(f) = work {
                f();
            }
            true
        } else {
            false
        }
    }
}

struct QueueState {
    closed: bool,
    queue: VecDeque<Arc<BlockingTask>>,
}

/// RAII registration for a pool thread parked in `wait_future_with_stealing` (`R2-B1`, `R3-B1`).
///
/// Call [`PoolWaiterGuard::disarm_after_park`] on the normal wake path so no extra waiter is
/// unparked until the caller actually exits `wait_future_with_stealing` with an unconsumed baton.
/// `Drop` remains as an unwind-safety net if the caller panics while still armed.
pub(crate) struct PoolWaiterGuard<'a> {
    queue: &'a BlockingQueue,
    waiter_id: u64,
    armed: bool,
}

impl PoolWaiterGuard<'_> {
    /// Remove `waiter_id` from `pool_waiters` if still present and mark this guard disarmed
    /// without unparking another waiter. Returns `true` if another thread already popped us.
    pub(crate) fn disarm_after_park(mut self) -> bool {
        self.armed = false;
        let mut waiters = self
            .queue
            .pool_waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pos) = waiters.iter().position(|(id, _)| *id == self.waiter_id) {
            let _removed = waiters.swap_remove(pos);
            false
        } else {
            true
        }
    }
}

impl Drop for PoolWaiterGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let was_popped = {
            let mut waiters = self
                .queue
                .pool_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(pos) = waiters.iter().position(|(id, _)| *id == self.waiter_id) {
                let _removed = waiters.swap_remove(pos);
                false
            } else {
                true
            }
        };
        if was_popped && self.queue.blocking_queued.load(Ordering::SeqCst) > 0 {
            self.queue.wake_one_waiter();
        }
    }
}

struct ActiveWorkerGuard<'a>(&'a BlockingQueue);

impl<'a> ActiveWorkerGuard<'a> {
    fn enter(queue: &'a BlockingQueue) -> Self {
        queue.active_workers.fetch_add(1, Ordering::AcqRel);
        Self(queue)
    }
}

impl Drop for ActiveWorkerGuard<'_> {
    fn drop(&mut self) {
        self.0.active_workers.fetch_sub(1, Ordering::AcqRel);
    }
}

/// RAII worker-slot reservation capping `BlockingQueue` workers at `blocking_max` (`M1`).
pub(crate) struct ReservedWorkerToken {
    queue: Arc<BlockingQueue>,
    armed: bool,
}

impl ReservedWorkerToken {
    /// Run inside a `spawn_blocking` worker: track `active_workers`, drain queued tasks,
    /// and release the reservation with a Dekker re-check against `blocking_queued`.
    pub(crate) fn run_worker_drain(mut self) {
        let _active_guard = ActiveWorkerGuard::enter(&self.queue);
        loop {
            while self.queue.try_run_one() {}
            self.armed = false;
            self.queue.reserved_workers.fetch_sub(1, Ordering::SeqCst);
            if self.queue.blocking_queued.load(Ordering::SeqCst) > 0
                && self.queue.try_reserve_slot()
            {
                self.armed = true;
                continue;
            }
            return;
        }
    }
}

impl Drop for ReservedWorkerToken {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            self.queue.reserved_workers.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Shared FIFO queue of unstarted blocking jobs, paired with parked pool-thread waiters.
pub(crate) struct BlockingQueue {
    queue: Mutex<QueueState>,
    pool_waiters: Mutex<Vec<(u64, Thread)>>,
    next_waiter_id: AtomicU64,
    active_workers: AtomicUsize,
    reserved_workers: AtomicUsize,
    pool_threads: Arc<AtomicUsize>,
    pub(crate) blocking_queued: AtomicUsize,
    blocking_max: usize,
    pool_cap: usize,
    start_instant: Instant,
    last_saturation_warn_ms: AtomicU64,
}

impl BlockingQueue {
    pub(crate) fn new(
        blocking_max: usize,
        pool_cap: usize,
        pool_threads: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            queue: Mutex::new(QueueState {
                closed: false,
                queue: VecDeque::new(),
            }),
            pool_waiters: Mutex::new(Vec::new()),
            next_waiter_id: AtomicU64::new(1),
            active_workers: AtomicUsize::new(0),
            reserved_workers: AtomicUsize::new(0),
            pool_threads,
            blocking_queued: AtomicUsize::new(0),
            blocking_max: blocking_max.max(1),
            pool_cap: pool_cap.max(blocking_max.max(1)),
            start_instant: Instant::now(),
            last_saturation_warn_ms: AtomicU64::new(0),
        }
    }

    /// Returns `true` when live blocking-pool OS threads have reached the Tokio `max_blocking_threads` cap.
    pub(crate) fn pool_at_cap(&self) -> bool {
        self.pool_threads.load(Ordering::SeqCst) >= self.pool_cap
    }

    /// Returns `true` when active blocking-pool workers have reached `blocking_max`, OR when
    /// live pool threads are at `blocking_max` and the head unstarted task has waited >= 1 ms
    /// (`R3-B2`).
    pub(crate) fn is_saturated(&self) -> bool {
        if self.active_workers.load(Ordering::Acquire) >= self.blocking_max {
            return true;
        }
        if !self.pool_at_cap() || self.blocking_queued.load(Ordering::SeqCst) == 0 {
            return false;
        }
        let state = self
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .queue
            .iter()
            .find(|t| !t.started.load(Ordering::Acquire))
            .is_some_and(|t| t.enqueued_at.elapsed() >= POOL_CAP_STEAL_AGE)
    }

    /// Pop and unpark one registered pool waiter, if any.
    pub(crate) fn wake_one_waiter(&self) {
        let waiter = {
            let mut waiters = self
                .pool_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            waiters.pop().map(|(_, t)| t)
        };
        if let Some(t) = waiter {
            t.unpark();
        }
    }

    /// Push a new unstarted blocking job and wake a parked pool-thread waiter if saturated.
    ///
    /// If the queue is already closed by `cancel_unstarted()`, marks the task started, decrements
    /// `blocking_queued`, releases the queue lock, and drops `work` immediately (`R2-B2`).
    pub(crate) fn enqueue(self: &Arc<Self>, work: BlockingWork) -> Arc<BlockingCancelHandle> {
        let task = Arc::new(BlockingTask {
            started: AtomicBool::new(false),
            enqueued_at: Instant::now(),
            work: Mutex::new(Some(work)),
        });

        let queued = self.blocking_queued.fetch_add(1, Ordering::SeqCst) + 1;
        let closed = {
            let mut state = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.closed {
                true
            } else {
                state.queue.push_back(Arc::clone(&task));
                false
            }
        };

        if closed {
            if task
                .started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.blocking_queued.fetch_sub(1, Ordering::SeqCst);
                let dropped_work = task
                    .work
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                drop(dropped_work);
            }
            return Arc::new(BlockingCancelHandle {
                task,
                queue: Arc::clone(self),
            });
        }

        // Wake one parked pool thread when saturated or at pool_threads cap so nested blocking
        // work cannot deadlock (including when an unwrapped `spawn_blocking` occupies a slot).
        if self.is_saturated() || self.pool_at_cap() {
            self.wake_one_waiter();
        }

        if queued >= self.blocking_max {
            self.maybe_warn_saturation(queued);
        }

        Arc::new(BlockingCancelHandle {
            task,
            queue: Arc::clone(self),
        })
    }

    fn try_reserve_slot(&self) -> bool {
        self.reserved_workers
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                (cur < self.blocking_max).then_some(cur + 1)
            })
            .is_ok()
    }

    /// Reserve one of the `blocking_max` `BlockingQueue` worker slots before calling `spawn_blocking`.
    pub(crate) fn try_reserve_worker(self: &Arc<Self>) -> Option<ReservedWorkerToken> {
        if self.try_reserve_slot() {
            Some(ReservedWorkerToken {
                queue: Arc::clone(self),
                armed: true,
            })
        } else {
            None
        }
    }

    /// Pop and execute one unstarted blocking job if available.
    pub(crate) fn try_run_one(&self) -> bool {
        loop {
            let (maybe_task, has_more) = {
                let mut state = self
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let task = state.queue.pop_front();
                let more = !state.queue.is_empty();
                (task, more)
            };
            let Some(task) = maybe_task else {
                return false;
            };
            if task
                .started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.blocking_queued.fetch_sub(1, Ordering::SeqCst);
                // If we are at `blocking_max` and more queued tasks remain, wake one parked
                // pool waiter before running `f()` so nested work cannot stall.
                if has_more && (self.is_saturated() || self.pool_at_cap()) {
                    self.wake_one_waiter();
                }
                let work = task
                    .work
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some(f) = work {
                    f();
                }
                return true;
            }
        }
    }

    /// Register a pool thread about to park in a synchronous wait so new blocking work can wake it.
    pub(crate) fn register_pool_waiter(&self, thread: Thread) -> PoolWaiterGuard<'_> {
        let waiter_id = self.next_waiter_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut waiters = self
                .pool_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            waiters.push((waiter_id, thread));
        }
        PoolWaiterGuard {
            queue: self,
            waiter_id,
            armed: true,
        }
    }

    /// Cancel all still-unstarted blocking jobs on shutdown completion, releasing their permits
    /// and waking any `Job::wait`/`wait_timeout`/`.await` callers with `JobError::ShuttingDown`.
    pub(crate) fn cancel_unstarted(&self) {
        let pending: Vec<Arc<BlockingTask>> = {
            let mut state = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.closed = true;
            state.queue.drain(..).collect()
        };
        for task in pending {
            if task
                .started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.blocking_queued.fetch_sub(1, Ordering::SeqCst);
                let work = task
                    .work
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                drop(work);
            }
        }
        let waiters: Vec<Thread> = {
            let mut w = self
                .pool_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            w.drain(..).map(|(_, t)| t).collect()
        };
        for t in waiters {
            t.unpark();
        }
    }

    #[cfg(test)]
    pub(crate) fn pool_waiters_len(&self) -> usize {
        self.pool_waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    fn maybe_warn_saturation(&self, queued: usize) {
        let now_ms = u64::try_from(self.start_instant.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        let prev = self.last_saturation_warn_ms.load(Ordering::Acquire);
        if (prev == 0 || now_ms.saturating_sub(prev) >= SATURATION_WARN_INTERVAL_MS)
            && self
                .last_saturation_warn_ms
                .compare_exchange(prev, now_ms, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
        {
            tracing::warn!(queued, limit = self.blocking_max, "blocking pool saturated");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enqueue_after_cancel_unstarted_drops_work_immediately() {
        let q = Arc::new(BlockingQueue::new(4, 5, Arc::new(AtomicUsize::new(0))));
        q.cancel_unstarted();

        let dropped = Arc::new(AtomicBool::new(false));
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let flag = DropFlag(Arc::clone(&dropped));
        let _handle = q.enqueue(Box::new(move || {
            let _keep = flag;
        }));

        assert!(
            dropped.load(Ordering::Acquire),
            "work must be dropped immediately when enqueued after cancel_unstarted()"
        );
        assert_eq!(q.blocking_queued.load(Ordering::SeqCst), 0);
        assert!(!q.try_run_one());
    }

    #[test]
    fn pool_waiter_guard_removes_self_on_drop() {
        let q = BlockingQueue::new(4, 5, Arc::new(AtomicUsize::new(0)));
        {
            let _g1 = q.register_pool_waiter(std::thread::current());
            let _g2 = q.register_pool_waiter(std::thread::current());
            assert_eq!(q.pool_waiters.lock().expect("lock").len(), 2);
        }
        assert_eq!(q.pool_waiters.lock().expect("lock").len(), 0);
    }
}
