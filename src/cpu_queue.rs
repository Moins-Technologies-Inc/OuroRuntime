//! Synchronous FIFO queue for `Exec::cpu` jobs with immediate cancellation and nested stealing.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::Thread;

type CpuWork = Box<dyn FnOnce() + Send>;

struct CpuTask {
    started: AtomicBool,
    work: Mutex<Option<CpuWork>>,
}

/// Immediate cancellation handle returned synchronously by [`CpuQueue::enqueue`].
pub(crate) struct CpuCancelHandle {
    task: Arc<CpuTask>,
    queue: Arc<CpuQueue>,
}

impl CpuCancelHandle {
    /// Cancel this CPU task if it has not started yet, dropping its closure and permits immediately.
    pub(crate) fn cancel_if_unstarted(&self) {
        if self
            .task
            .started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.queue.cpu_queued.fetch_sub(1, Ordering::SeqCst);
            let work = self
                .task
                .work
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            drop(work);
        }
    }

    /// Claim and execute this specific CPU task inline on the calling CPU-worker thread.
    pub(crate) fn try_run_self(&self) -> bool {
        if self
            .task
            .started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.queue.cpu_queued.fetch_sub(1, Ordering::SeqCst);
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

struct CpuQueueState {
    closed: bool,
    queue: VecDeque<Arc<CpuTask>>,
}

/// RAII registration for a CPU-worker thread parked in `wait_future_with_stealing`.
pub(crate) struct CpuWaiterGuard<'a> {
    queue: &'a CpuQueue,
    waiter_id: u64,
    armed: bool,
}

impl CpuWaiterGuard<'_> {
    /// Remove `waiter_id` from `cpu_waiters` if still present and mark this guard disarmed.
    /// Returns `true` if another thread already popped us (baton received).
    pub(crate) fn disarm_after_park(mut self) -> bool {
        self.armed = false;
        let mut waiters = self
            .queue
            .cpu_waiters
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

impl Drop for CpuWaiterGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let was_popped = {
            let mut waiters = self
                .queue
                .cpu_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(pos) = waiters.iter().position(|(id, _)| *id == self.waiter_id) {
                let _removed = waiters.swap_remove(pos);
                false
            } else {
                true
            }
        };
        if was_popped && self.queue.cpu_queued.load(Ordering::SeqCst) > 0 {
            self.queue.wake_one_waiter();
        }
    }
}

/// Shared FIFO queue of unstarted CPU jobs paired with parked `IN_CPU_JOB` waiters.
pub(crate) struct CpuQueue {
    queue: Mutex<CpuQueueState>,
    cpu_waiters: Mutex<Vec<(u64, Thread)>>,
    next_waiter_id: AtomicU64,
    pub(crate) cpu_queued: AtomicUsize,
}

impl CpuQueue {
    pub(crate) fn new() -> Self {
        Self {
            queue: Mutex::new(CpuQueueState {
                closed: false,
                queue: VecDeque::new(),
            }),
            cpu_waiters: Mutex::new(Vec::new()),
            next_waiter_id: AtomicU64::new(1),
            cpu_queued: AtomicUsize::new(0),
        }
    }

    /// Pop and unpark one registered CPU waiter, if any.
    pub(crate) fn wake_one_waiter(&self) {
        let waiter = {
            let mut waiters = self
                .cpu_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            waiters.pop().map(|(_, t)| t)
        };
        if let Some(t) = waiter {
            t.unpark();
        }
    }

    /// Enqueue an unstarted CPU task synchronously and wake a parked CPU waiter if present.
    pub(crate) fn enqueue(self: &Arc<Self>, work: CpuWork) -> Arc<CpuCancelHandle> {
        let task = Arc::new(CpuTask {
            started: AtomicBool::new(false),
            work: Mutex::new(Some(work)),
        });

        self.cpu_queued.fetch_add(1, Ordering::SeqCst);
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
                self.cpu_queued.fetch_sub(1, Ordering::SeqCst);
                let dropped_work = task
                    .work
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                drop(dropped_work);
            }
            return Arc::new(CpuCancelHandle {
                task,
                queue: Arc::clone(self),
            });
        }

        // Wake any parked IN_CPU_JOB thread holding a cpu_semaphore permit so nested Exec::cpu
        // cannot self-deadlock under ceiling = 1.
        self.wake_one_waiter();

        Arc::new(CpuCancelHandle {
            task,
            queue: Arc::clone(self),
        })
    }

    /// Drain queued CPU tasks while holding a `cpu_semaphore` permit.
    pub(crate) fn run_worker_drain(&self) {
        while self.try_run_one() {}
    }

    /// Pop and execute one unstarted CPU task if available.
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
                self.cpu_queued.fetch_sub(1, Ordering::SeqCst);
                if has_more {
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

    /// Register a parked `IN_CPU_JOB` thread so newly enqueued CPU work can unpark it.
    pub(crate) fn register_cpu_waiter(&self, thread: Thread) -> CpuWaiterGuard<'_> {
        let waiter_id = self.next_waiter_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut waiters = self
                .cpu_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            waiters.push((waiter_id, thread));
        }
        CpuWaiterGuard {
            queue: self,
            waiter_id,
            armed: true,
        }
    }

    /// Cancel all still-unstarted CPU jobs on shutdown completion.
    pub(crate) fn cancel_unstarted(&self) {
        let pending: Vec<Arc<CpuTask>> = {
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
                self.cpu_queued.fetch_sub(1, Ordering::SeqCst);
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
                .cpu_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            w.drain(..).map(|(_, t)| t).collect()
        };
        for t in waiters {
            t.unpark();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enqueue_after_cancel_unstarted_drops_work_immediately() {
        let q = Arc::new(CpuQueue::new());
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

        assert!(dropped.load(Ordering::Acquire));
        assert_eq!(q.cpu_queued.load(Ordering::SeqCst), 0);
        assert!(!q.try_run_one());
    }

    #[test]
    fn cancel_handle_cancels_unstarted_task_immediately() {
        let q = Arc::new(CpuQueue::new());
        let ran = Arc::new(AtomicBool::new(false));
        let ran_c = Arc::clone(&ran);
        let handle = q.enqueue(Box::new(move || {
            ran_c.store(true, Ordering::Release);
        }));
        assert_eq!(q.cpu_queued.load(Ordering::SeqCst), 1);
        handle.cancel_if_unstarted();
        assert_eq!(q.cpu_queued.load(Ordering::SeqCst), 0);
        assert!(!q.try_run_one());
        assert!(!ran.load(Ordering::Acquire));
    }
}
