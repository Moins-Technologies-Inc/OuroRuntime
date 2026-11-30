//! Bounded blocking-pool work queue supporting B1 pool-thread stealing and B2 shutdown cancellation.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::Thread;
use std::time::Instant;

use crate::tls::RuntimeLogGuard;

/// Minimum interval between blocking-pool saturation warnings (milliseconds).
const SATURATION_WARN_INTERVAL_MS: u64 = 1_000;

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
    work: Mutex<Option<BlockingWork>>,
}

/// Handle allowing `Job::abort` to cancel a blocking job if it has not yet started.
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
            self.queue.blocking_queued.fetch_sub(1, Ordering::AcqRel);
            let work = self
                .task
                .work
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            drop(work);
        }
    }
}

/// Shared FIFO queue of unstarted blocking jobs, paired with parked pool-thread waiters.
pub(crate) struct BlockingQueue {
    queue: Mutex<VecDeque<Arc<BlockingTask>>>,
    pool_waiters: Mutex<Vec<Thread>>,
    pub(crate) blocking_queued: AtomicUsize,
    blocking_max: usize,
    start_instant: Instant,
    last_saturation_warn_ms: AtomicU64,
}

impl BlockingQueue {
    pub(crate) fn new(blocking_max: usize) -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            pool_waiters: Mutex::new(Vec::new()),
            blocking_queued: AtomicUsize::new(0),
            blocking_max: blocking_max.max(1),
            start_instant: Instant::now(),
            last_saturation_warn_ms: AtomicU64::new(0),
        }
    }

    /// Push a new unstarted blocking job and wake any parked pool-thread waiters.
    pub(crate) fn enqueue(self: &Arc<Self>, work: BlockingWork) -> Arc<BlockingCancelHandle> {
        let task = Arc::new(BlockingTask {
            started: AtomicBool::new(false),
            work: Mutex::new(Some(work)),
        });

        let queued = self.blocking_queued.fetch_add(1, Ordering::AcqRel) + 1;
        {
            let mut q = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            q.push_back(Arc::clone(&task));
        }

        // Wake one parked pool thread (if any) so nested blocking work cannot deadlock.
        let waiter = {
            let mut waiters = self
                .pool_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            waiters.pop()
        };
        if let Some(t) = waiter {
            t.unpark();
        }

        if queued >= self.blocking_max {
            self.maybe_warn_saturation(queued);
        }

        Arc::new(BlockingCancelHandle {
            task,
            queue: Arc::clone(self),
        })
    }

    /// Pop and execute one unstarted blocking job if available.
    pub(crate) fn try_run_one(&self) -> bool {
        loop {
            let maybe_task = {
                let mut q = self
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                q.pop_front()
            };
            let Some(task) = maybe_task else {
                return false;
            };
            if task
                .started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.blocking_queued.fetch_sub(1, Ordering::AcqRel);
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
    pub(crate) fn register_pool_waiter(&self, thread: Thread) {
        let mut waiters = self
            .pool_waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if waiters.len() < self.blocking_max.saturating_mul(2) {
            waiters.push(thread);
        }
    }

    /// Cancel all still-unstarted blocking jobs on shutdown completion, releasing their permits
    /// and waking any `Job::wait`/`wait_timeout`/`.await` callers with `JobError::ShuttingDown`.
    pub(crate) fn cancel_unstarted(&self) {
        let pending: Vec<Arc<BlockingTask>> = {
            let mut q = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            q.drain(..).collect()
        };
        for task in pending {
            if task
                .started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.blocking_queued.fetch_sub(1, Ordering::AcqRel);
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
            w.drain(..).collect()
        };
        for t in waiters {
            t.unpark();
        }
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
            tracing::warn!(
                blocking_queued = queued,
                blocking_max = self.blocking_max,
                "blocking pool saturated"
            );
        }
    }
}
