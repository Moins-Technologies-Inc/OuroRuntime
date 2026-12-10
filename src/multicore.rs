//! Multicore CPU ceiling controller and optional Tokio `multi_thread` driver
//! (`feature = "multicore"`, CORE-010 §1 / acceptance 9–10).

use core::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::RuntimeConfig;

/// Query `std::thread::available_parallelism`, falling back to `1` on OS error (`A-F4`).
#[must_use]
pub(crate) fn available_parallelism_or_one() -> usize {
    std::thread::available_parallelism()
        .map(NonZeroUsize::get)
        .unwrap_or(1)
        .max(1)
}

/// Resolve the restart-fixed configured CPU ceiling cap (`runtime.threads`).
///
/// `0` selects `min(available_parallelism, 8)` (A12); non-zero values clamp to `1..=avail`.
#[cfg(any(feature = "multicore", test))]
#[must_use]
pub(crate) fn resolve_configured_cpu_ceiling(threads: u16, avail: usize) -> usize {
    let avail = avail.max(1);
    if threads == 0 {
        avail.clamp(1, 8)
    } else {
        usize::from(threads).clamp(1, avail)
    }
}

/// Resolve the effective active CPU ceiling for the current feature set and config.
#[must_use]
pub(crate) fn resolve_effective_cpu_ceiling(cfg: &RuntimeConfig, avail: usize) -> usize {
    #[cfg(feature = "multicore")]
    {
        if *cfg.multicore() {
            resolve_configured_cpu_ceiling(*cfg.threads(), avail)
        } else {
            1
        }
    }
    #[cfg(not(feature = "multicore"))]
    {
        let _ = (cfg, avail);
        1
    }
}

/// Resolve the configured CPU ceiling cap (used for `max_blocking_threads` reservation).
#[must_use]
pub(crate) fn resolve_cpu_ceiling_max(cfg: &RuntimeConfig, avail: usize) -> usize {
    #[cfg(feature = "multicore")]
    {
        resolve_configured_cpu_ceiling(*cfg.threads(), avail)
    }
    #[cfg(not(feature = "multicore"))]
    {
        let _ = (cfg, avail);
        1
    }
}

/// Resolve the effective async scheduler worker count for the current feature set and config.
#[must_use]
pub(crate) fn resolve_async_workers(cfg: &RuntimeConfig) -> usize {
    #[cfg(feature = "multicore")]
    {
        usize::from(*cfg.async_workers()).max(1)
    }
    #[cfg(not(feature = "multicore"))]
    {
        let _ = cfg;
        1
    }
}

struct CpuCeilingState {
    configured_max: usize,
    current_target: usize,
    outstanding_permits: usize,
}

/// Leaf-locked controller that hot-reloads `cpu_semaphore` permits up and down without blocking.
///
/// When reducing the ceiling while permits are leased by in-flight CPU jobs, excess permits are
/// forgotten in [`CpuCeilingController::release_permit`] via `OwnedSemaphorePermit::forget()`.
pub(crate) struct CpuCeilingController {
    semaphore: Arc<Semaphore>,
    state: Mutex<CpuCeilingState>,
}

impl CpuCeilingController {
    pub(crate) fn new(configured_max: usize, initial_target: usize) -> (Self, Arc<Semaphore>) {
        let configured_max = configured_max.max(1);
        let initial_target = initial_target.clamp(1, configured_max);
        let semaphore = Arc::new(Semaphore::new(initial_target));
        let ctrl = Self {
            semaphore: Arc::clone(&semaphore),
            state: Mutex::new(CpuCeilingState {
                configured_max,
                current_target: initial_target,
                outstanding_permits: initial_target,
            }),
        };
        (ctrl, semaphore)
    }

    pub(crate) fn configured_max(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .configured_max
    }

    /// Hot-adjust the CPU ceiling to `desired_target` (clamped to `1..=configured_max`).
    pub(crate) fn apply_target(
        &self,
        desired_target: usize,
        parallel: bool,
        cpu_ceiling_atomic: &AtomicUsize,
        parallel_atomic: &AtomicBool,
    ) {
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let new_target = desired_target.clamp(1, st.configured_max);
        st.current_target = new_target;
        if st.outstanding_permits < new_target {
            let add = new_target.saturating_sub(st.outstanding_permits);
            self.semaphore.add_permits(add);
            st.outstanding_permits = new_target;
        } else if st.outstanding_permits > new_target {
            let excess = st.outstanding_permits.saturating_sub(new_target);
            let forgotten = self.semaphore.forget_permits(excess);
            st.outstanding_permits = st.outstanding_permits.saturating_sub(forgotten);
        }
        cpu_ceiling_atomic.store(new_target, Ordering::Release);
        parallel_atomic.store(parallel, Ordering::Release);
    }

    /// Release a leased CPU permit, forgetting it if the ceiling was reduced while it was held.
    pub(crate) fn release_permit(&self, permit: OwnedSemaphorePermit) {
        let should_forget = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.outstanding_permits > st.current_target {
                st.outstanding_permits = st.outstanding_permits.saturating_sub(1);
                true
            } else {
                false
            }
        };
        if should_forget {
            permit.forget();
        } else {
            drop(permit);
        }
    }
}

#[cfg(feature = "multicore")]
mod mt_driver {
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use tokio::sync::watch;

    use crate::config::RuntimeConfig;
    use crate::error::Trace;
    use crate::errors::ExecError;
    use crate::exec_shared::{ExecInner, ExecShared, SEMAPHORE_CAP};
    use crate::runtime::ShutdownReport;
    use crate::tls::{self, RuntimeLogGuard};

    static WORKER_PARK_DELAY_MS: AtomicU64 = AtomicU64::new(0);

    /// Test-only hook to delay multi-thread worker first-park handshake (F8 timeout test).
    #[doc(hidden)]
    pub fn set_worker_park_delay_ms(ms: u64) {
        WORKER_PARK_DELAY_MS.store(ms, Ordering::SeqCst);
    }

    /// Owned multi-thread Tokio runtime held directly by `ExecInner` (zero extra driver thread,
    /// so total idle threads = `1 main + N workers`; CORE-010 acceptance 6).
    pub(crate) struct MultiThreadDriver {
        rt: tokio::runtime::Runtime,
        bol_drained_rx: watch::Receiver<bool>,
        shared: Arc<ExecShared>,
    }

    pub(crate) fn build_multi_thread_driver(
        cfg: &RuntimeConfig,
        async_workers: usize,
    ) -> Result<Arc<ExecInner>, ExecError> {
        let (shared, _shutdown_rx, bol_drained_rx) = ExecShared::new(cfg, async_workers);
        let shared = Arc::new(shared);

        let blocking_max = usize::from(*cfg.blocking_max());
        let cpu_ceiling_max = shared.cpu_controller.configured_max();
        let tokio_blocking_max = blocking_max.saturating_add(cpu_ceiling_max);
        let keepalive = Duration::from_millis(u64::from(*cfg.keepalive_ms()));
        let worker_ready_timeout = Duration::from_millis(u64::from(*cfg.worker_ready_ms()));

        let thread_counter = Arc::new(AtomicUsize::new(0));
        let init_done = Arc::new(AtomicBool::new(false));
        let handshake = Arc::new((Mutex::new(0usize), Condvar::new()));

        let shared_start = Arc::clone(&shared);
        let shared_stop = Arc::clone(&shared);
        let init_done_start = Arc::clone(&init_done);
        let handshake_park = Arc::clone(&handshake);

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(async_workers)
            .enable_io()
            .enable_time()
            .max_blocking_threads(tokio_blocking_max)
            .thread_keep_alive(keepalive)
            .thread_name_fn(move || {
                let id = thread_counter.fetch_add(1, Ordering::Relaxed);
                format!("ouro-rt-{id}")
            })
            .on_thread_start(move || {
                if init_done_start.load(Ordering::Acquire) {
                    // Blocking-pool thread started after worker handshake completed.
                    tls::mark_pool_thread();
                    let prev = shared_start.pool_threads.fetch_add(1, Ordering::SeqCst);
                    if prev + 1 >= tokio_blocking_max
                        && shared_start
                            .blocking_queue
                            .blocking_queued
                            .load(Ordering::SeqCst)
                            > 0
                    {
                        shared_start.blocking_queue.wake_one_waiter();
                    }
                    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                        tracing::debug!(
                            thread = thread::current().name().unwrap_or("ouro-rt"),
                            "pool thread started"
                        );
                    }
                }
            })
            .on_thread_stop(move || {
                if tls::on_pool_thread() {
                    shared_stop.pool_threads.fetch_sub(1, Ordering::SeqCst);
                    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                        tracing::debug!(
                            thread = thread::current().name().unwrap_or("ouro-rt"),
                            "pool thread stopped"
                        );
                    }
                }
            })
            .on_thread_park(move || {
                // F8/F26: Tokio calls on_thread_park only on scheduler workers (never pool threads).
                let delay = WORKER_PARK_DELAY_MS.load(Ordering::Acquire);
                if delay > 0 && !tls::worker_park_already_counted() {
                    thread::sleep(Duration::from_millis(delay));
                }
                tls::mark_async_worker();
                if tls::mark_worker_park_counted() {
                    let mut count = handshake_park
                        .0
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *count = count.saturating_add(1);
                    if *count >= async_workers {
                        handshake_park.1.notify_all();
                    }
                }
            })
            .on_thread_unpark(|| {
                tls::mark_async_worker();
            })
            .build()
            .map_err(|source| ExecError::Build {
                source,
                trace: Trace::capture(),
            })?;

        // Wait for all `async_workers` scheduler threads to complete their first park (F8/F26),
        // ensuring every worker carries `ASYNC_WORKER = true` before any task can be submitted.
        let deadline = Instant::now().checked_add(worker_ready_timeout);
        let ready = {
            let mut count = handshake
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while *count < async_workers {
                let Some(dl) = deadline else {
                    count = handshake
                        .1
                        .wait(count)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    continue;
                };
                let now = Instant::now();
                if now >= dl {
                    break;
                }
                let (g, _) = handshake
                    .1
                    .wait_timeout(count, dl.saturating_duration_since(now))
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                count = g;
            }
            *count >= async_workers
        };

        if !ready {
            rt.shutdown_timeout(Duration::from_millis(100));
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::error!(
                    async_workers,
                    worker_ready_ms = *cfg.worker_ready_ms(),
                    "multi-thread async worker first-park handshake timed out"
                );
            }
            return Err(ExecError::Build {
                source: std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "multi-thread async workers did not park within runtime.worker_ready_ms",
                ),
                trace: Trace::capture(),
            });
        }

        init_done.store(true, Ordering::Release);
        let handle = rt.handle().clone();
        let driver = MultiThreadDriver {
            rt,
            bol_drained_rx,
            shared: Arc::clone(&shared),
        };
        Ok(Arc::new(ExecInner::new_multi_thread(
            handle, shared, driver,
        )))
    }

    pub(crate) fn shutdown_multi_thread_driver(driver: MultiThreadDriver) -> ShutdownReport {
        let MultiThreadDriver {
            rt,
            mut bol_drained_rx,
            shared,
        } = driver;

        let shut_start = Instant::now();
        let total_budget =
            Duration::from_millis(shared.shutdown_timeout_ms.load(Ordering::Acquire));
        let mut phase1_timed_out = false;

        // Phase 1: block_on_local grace window
        if shared.bol_admission.available_permits() < SEMAPHORE_CAP {
            if total_budget.is_zero() {
                phase1_timed_out = true;
            } else {
                let shared_p1 = Arc::clone(&shared);
                let timed_out = rt.block_on(async move {
                    let wait_fut = async {
                        while shared_p1.bol_admission.available_permits() < SEMAPHORE_CAP {
                            if *bol_drained_rx.borrow() {
                                break;
                            }
                            if bol_drained_rx.changed().await.is_err() {
                                break;
                            }
                        }
                    };
                    tokio::time::timeout(total_budget, wait_fut).await.is_err()
                });
                if timed_out {
                    phase1_timed_out = true;
                }
            }
        }

        // Phase 2: tokio shutdown_timeout with remaining budget
        let rem1 = if phase1_timed_out {
            Duration::ZERO
        } else {
            total_budget.saturating_sub(shut_start.elapsed())
        };
        rt.shutdown_timeout(rem1);

        // Cancel unstarted queued blocking & CPU jobs
        shared.blocking_queue.cancel_unstarted();
        shared.cpu_queue.cancel_unstarted();

        // Phase 3: runtime-free leaf L6 condvar wait if budget remains
        let rem2 = if phase1_timed_out {
            Duration::ZERO
        } else {
            total_budget.saturating_sub(shut_start.elapsed())
        };
        if !rem2.is_zero()
            && shared.bol_admission.available_permits() == SEMAPHORE_CAP
            && shared.admission.available_permits() < SEMAPHORE_CAP
        {
            let dl = Instant::now().checked_add(rem2);
            let mut done = shared
                .drain_done
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while !*done && shared.admission.available_permits() < SEMAPHORE_CAP {
                if let Some(deadline) = dl {
                    let now = Instant::now();
                    if now >= deadline {
                        break;
                    }
                    let (g, _) = shared
                        .drain_done
                        .1
                        .wait_timeout(done, deadline.saturating_duration_since(now))
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    done = g;
                } else {
                    done = shared
                        .drain_done
                        .1
                        .wait(done)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
            }
        }

        let live_jobs = shared.live_count();
        ShutdownReport {
            timed_out: live_jobs > 0,
            live_jobs,
        }
    }
}

#[cfg(feature = "multicore")]
pub use mt_driver::set_worker_park_delay_ms;
#[cfg(feature = "multicore")]
pub(crate) use mt_driver::{
    MultiThreadDriver, build_multi_thread_driver, shutdown_multi_thread_driver,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_cpu_ceiling_clamps_and_defaults() {
        assert_eq!(resolve_configured_cpu_ceiling(0, 32), 8);
        assert_eq!(resolve_configured_cpu_ceiling(0, 4), 4);
        assert_eq!(resolve_configured_cpu_ceiling(0, 0), 1);
        assert_eq!(resolve_configured_cpu_ceiling(4, 32), 4);
        assert_eq!(resolve_configured_cpu_ceiling(64, 16), 16);
        assert_eq!(resolve_configured_cpu_ceiling(1, 32), 1);
    }

    #[test]
    fn cpu_ceiling_controller_reclaims_leased_permits_on_downgrade() {
        let (ctrl, sem) = CpuCeilingController::new(4, 4);
        let ceiling = AtomicUsize::new(4);
        let parallel = AtomicBool::new(true);

        let p1 = Arc::clone(&sem).try_acquire_owned().expect("p1");
        let p2 = Arc::clone(&sem).try_acquire_owned().expect("p2");
        let p3 = Arc::clone(&sem).try_acquire_owned().expect("p3");
        assert_eq!(sem.available_permits(), 1);

        // Downgrade to 1 while 3 permits are leased and 1 is available:
        ctrl.apply_target(1, false, &ceiling, &parallel);
        assert_eq!(ceiling.load(Ordering::Acquire), 1);
        assert!(!parallel.load(Ordering::Acquire));
        assert_eq!(sem.available_permits(), 0);

        // Releasing p1 and p2 must forget them (still 0 available):
        ctrl.release_permit(p1);
        assert_eq!(sem.available_permits(), 0);
        ctrl.release_permit(p2);
        assert_eq!(sem.available_permits(), 0);

        // Releasing p3 returns the single permitted slot:
        ctrl.release_permit(p3);
        assert_eq!(sem.available_permits(), 1);

        // Upgrade back to 4:
        ctrl.apply_target(4, true, &ceiling, &parallel);
        assert_eq!(sem.available_permits(), 4);
    }
}
