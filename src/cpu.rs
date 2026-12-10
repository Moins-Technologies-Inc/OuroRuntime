//! CPU-bound jobs (`Exec::cpu` and `Exec::cpu_map`; CORE-010 §1 / rule I6).
//!
//! Jobs enqueue synchronously into [`crate::cpu_queue::CpuQueue`] and run on the elastic blocking
//! pool gated by the CPU-ceiling `tokio::sync::Semaphore` (ceiling = 1 when `multicore` is off or
//! `runtime.multicore = false`).

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::oneshot;

use crate::blocking_pool::BlockingOutcome;
use crate::cpu_queue::CpuCancelHandle;
use crate::exec::Exec;
use crate::exec_shared::{AdmissionPermit, ExecShared};
use crate::job::{Job, ReportSlot};
use crate::tls::{CpuJobGuard, PoolThreadGuard, RuntimeLogGuard};

/// Compute the chunk count for `cpu_map` given input length, CPU ceiling, and `parallel_min_items`.
pub(crate) fn compute_chunks(len: usize, ceiling: usize, parallel_min_items: u32) -> usize {
    let ceiling = ceiling.max(1);
    let min_items = usize::try_from(parallel_min_items)
        .unwrap_or(usize::MAX)
        .max(1);
    if ceiling <= 1 || len < min_items.saturating_mul(2) {
        1
    } else {
        ceiling.min(len / min_items).max(1)
    }
}

/// Split `items` into `chunks` roughly equal non-cloned pieces preserving original order.
pub(crate) fn split_chunks<T>(mut items: Vec<T>, chunks: usize) -> Vec<Vec<T>> {
    let chunks = chunks.max(1);
    if chunks == 1 || items.is_empty() {
        return vec![items];
    }
    let len = items.len();
    let chunks = chunks.min(len);
    let base = len / chunks;
    let rem = len % chunks;
    let mut pieces = Vec::with_capacity(chunks);
    for i in (0..chunks).rev() {
        let size = base.saturating_add(usize::from(i < rem));
        let split_at = items.len().saturating_sub(size);
        pieces.push(items.split_off(split_at));
    }
    pieces.reverse();
    pieces
}

struct CpuPermitGuard {
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    shared: Arc<ExecShared>,
}

impl CpuPermitGuard {
    fn new(permit: tokio::sync::OwnedSemaphorePermit, shared: Arc<ExecShared>) -> Self {
        shared.cpu_permits_used.fetch_add(1, Ordering::AcqRel);
        Self {
            permit: Some(permit),
            shared,
        }
    }
}

impl Drop for CpuPermitGuard {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            self.shared.cpu_controller.release_permit(permit);
        }
        self.shared.cpu_permits_used.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Drop guard cancelling any still-unstarted `cpu_map` chunks on abort or early panic exit (`M1`).
struct CancelChunksOnDrop {
    cancels: Vec<Arc<CpuCancelHandle>>,
}

impl Drop for CancelChunksOnDrop {
    fn drop(&mut self) {
        for cancel in &self.cancels {
            cancel.cancel_if_unstarted();
        }
    }
}

impl Exec {
    fn cpu_with_cancel<R: Send + 'static>(
        &self,
        name: &'static str,
        f: impl FnOnce() -> R + Send + 'static,
    ) -> (Job<R>, Option<Arc<CpuCancelHandle>>) {
        let Some(permit) = AdmissionPermit::try_acquire(&self.inner.shared) else {
            return (Job::shutting_down(name), None);
        };
        let shared = Arc::clone(&self.inner.shared);
        let slot = ReportSlot::new();
        let slot_task = Arc::clone(&slot);
        let (tx, rx) = oneshot::channel();
        let shared_work = Arc::clone(&shared);

        // Enqueue synchronously before returning `Job` so `Job::abort()` cancels immediately (`M1`)
        // and nested `Exec::cpu` on `IN_CPU_JOB` threads can steal without self-deadlock (`B2`).
        let cancel = shared.cpu_queue.enqueue(Box::new(move || {
            let _permit = permit;
            let _pool_guard = PoolThreadGuard::enter();
            let _cpu_job_guard = CpuJobGuard::enter();
            let _perf_span = crate::perf_span!("cpu.job", job = name).entered();
            match catch_unwind(AssertUnwindSafe(f)) {
                Ok(val) => {
                    slot_task.deliver(val);
                    if let Err(outcome) = tx.send(BlockingOutcome::Completed)
                        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
                    {
                        tracing::trace!(job = name, ?outcome, "cpu job receiver detached");
                    }
                }
                Err(_) => {
                    shared_work.tasks_panicked.fetch_add(1, Ordering::AcqRel);
                    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                        tracing::error!(job = name, kind = "cpu", reason = "panic", "job panicked");
                    }
                    if let Err(outcome) = tx.send(BlockingOutcome::Panicked)
                        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
                    {
                        tracing::trace!(job = name, ?outcome, "cpu job receiver detached");
                    }
                }
            }
        }));

        let shared_driver = Arc::clone(&shared);
        let handle_driver = self.inner.handle.clone();
        drop(self.inner.handle.spawn(async move {
            if shared_driver.cpu_queue.cpu_queued.load(Ordering::SeqCst) == 0 {
                return;
            }
            let Ok(cpu_permit) = Arc::clone(&shared_driver.cpu_semaphore)
                .acquire_owned()
                .await
            else {
                return;
            };
            if shared_driver.cpu_queue.cpu_queued.load(Ordering::SeqCst) == 0 {
                shared_driver.cpu_controller.release_permit(cpu_permit);
                return;
            }
            let cpu_guard = CpuPermitGuard::new(cpu_permit, Arc::clone(&shared_driver));
            let shared_worker = Arc::clone(&shared_driver);
            drop(handle_driver.spawn_blocking(move || {
                let _cpu_guard = cpu_guard;
                let _ran = shared_worker.cpu_queue.try_run_one();
            }));
        }));

        let cancel_clone = Arc::clone(&cancel);
        (
            Job::from_cpu(name, rx, cancel, slot, shared),
            Some(cancel_clone),
        )
    }

    /// Run a CPU-heavy closure on the elastic blocking pool, gated by the CPU-ceiling semaphore.
    ///
    /// `on_async_worker()` is guaranteed `false` at the start of `f`.
    ///
    /// ```
    /// use ouro_runtime::{AppInfo, AppKind, exec, init};
    ///
    /// let rt = init(AppInfo { name: "doc-cpu", version: "0.1.0", kind: AppKind::Test }).unwrap();
    /// let ex = exec().unwrap();
    /// let sum = ex.cpu("doc.sum", || (1u64..=10).sum::<u64>()).wait().unwrap();
    /// assert_eq!(sum, 55);
    /// let _ = rt.shutdown();
    /// ```
    pub fn cpu<R: Send + 'static>(
        &self,
        name: &'static str,
        f: impl FnOnce() -> R + Send + 'static,
    ) -> Job<R> {
        self.cpu_with_cancel(name, f).0
    }

    /// Order-preserving data-parallel map over `items` gated by the CPU ceiling and
    /// `runtime.parallel_min_items`.
    ///
    /// Runs sequentially when the CPU ceiling is 1 or `items.len() < 2 * parallel_min_items`.
    ///
    /// ```
    /// use ouro_runtime::{AppInfo, AppKind, exec, init};
    ///
    /// let rt = init(AppInfo { name: "doc-cpumap", version: "0.1.0", kind: AppKind::Test }).unwrap();
    /// let ex = exec().unwrap();
    /// let out = ex.cpu_map("doc.double", vec![1, 2, 3], |x| x * 2).wait().unwrap();
    /// assert_eq!(out, vec![2, 4, 6]);
    /// let _ = rt.shutdown();
    /// ```
    pub fn cpu_map<T, R>(
        &self,
        name: &'static str,
        items: Vec<T>,
        f: impl Fn(T) -> R + Send + Sync + 'static,
    ) -> Job<Vec<R>>
    where
        T: Send + 'static,
        R: Send + 'static,
    {
        let len = items.len();
        let ceiling = self.inner.shared.cpu_ceiling.load(Ordering::Acquire).max(1);
        let min_items = self.inner.shared.parallel_min_items.load(Ordering::Acquire);
        let chunks = compute_chunks(len, ceiling, min_items);
        let parallel = chunks > 1;
        let _dispatch_span =
            crate::perf_span!("cpu.map", job = name, items = len, chunks, parallel).entered();

        if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
            tracing::debug!(
                job = name,
                items = len,
                chunks,
                parallel,
                "cpu job dispatched"
            );
        }

        if !parallel {
            return self.cpu(name, move || items.into_iter().map(f).collect());
        }

        let Some(permit) = AdmissionPermit::try_acquire(&self.inner.shared) else {
            return Job::shutting_down(name);
        };
        let pieces = split_chunks(items, chunks);
        let f_arc = Arc::new(f);
        let mut chunk_jobs = Vec::with_capacity(pieces.len());
        let mut chunk_cancels = Vec::with_capacity(pieces.len());
        for piece in pieces {
            let f_clone = Arc::clone(&f_arc);
            let (job, maybe_cancel) = self.cpu_with_cancel(name, move || {
                piece.into_iter().map(|x| f_clone(x)).collect::<Vec<R>>()
            });
            chunk_jobs.push(job);
            if let Some(cancel) = maybe_cancel {
                chunk_cancels.push(cancel);
            }
        }

        let shared = Arc::clone(&self.inner.shared);
        let slot = ReportSlot::new();
        let slot_task = Arc::clone(&slot);
        let (tx, rx) = oneshot::channel();
        let drop_cancels = chunk_cancels.clone();

        let jh = self.inner.handle.spawn(async move {
            let _permit = permit;
            let _cancel_guard = CancelChunksOnDrop {
                cancels: drop_cancels,
            };
            let mut out = Vec::with_capacity(len);
            for job in chunk_jobs {
                match job.await {
                    Ok(mut chunk_out) => out.append(&mut chunk_out),
                    Err(crate::errors::JobError::Panicked { .. }) => {
                        if let Err(outcome) = tx.send(BlockingOutcome::Panicked)
                            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
                        {
                            tracing::trace!(job = name, ?outcome, "cpu_map receiver detached");
                        }
                        return;
                    }
                    Err(_) => {
                        drop(tx);
                        return;
                    }
                }
            }
            slot_task.deliver(out);
            if let Err(outcome) = tx.send(BlockingOutcome::Completed)
                && let Some(_log_guard) = RuntimeLogGuard::try_enter()
            {
                tracing::trace!(job = name, ?outcome, "cpu_map receiver detached");
            }
        });

        Job::from_cpu_map(name, rx, chunk_cancels, jh.abort_handle(), slot, shared)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn split_chunks_preserves_order_and_elements(
            items in proptest::collection::vec(any::<i32>(), 0..500),
            ceiling in 1usize..=16usize,
            min_items in 0u32..=128u32,
        ) {
            let chunks = compute_chunks(items.len(), ceiling, min_items);
            prop_assert!(chunks >= 1);
            prop_assert!(chunks <= ceiling);
            let pieces = split_chunks(items.clone(), chunks);
            let flattened: Vec<i32> = pieces.into_iter().flatten().collect();
            prop_assert_eq!(flattened, items);
        }
    }
}
