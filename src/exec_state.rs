//! Process-global executor lifecycle (`L1` state machine, `L2` driver join, `L6` drain condvar).

use core::panic::Location;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, mpsc};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use crate::config::RuntimeConfig;
use crate::error::Trace;
use crate::errors::ExecError;
use crate::exec_shared::{DriverHandle, ExecInner, ExecShared, SEMAPHORE_CAP};
use crate::multicore::resolve_async_workers;
use crate::runtime::ShutdownReport;
use crate::tls::{self, AsyncWorkerGuard, RuntimeLogGuard};

enum ExecState {
    NotBuilt,
    Building {
        builder_tid: ThreadId,
        cancel_requested: bool,
    },
    Running(Arc<ExecInner>),
    ShuttingDown(Arc<ExecInner>),
    ShutDown(ShutdownReport),
}

struct ExecSlot {
    state: Mutex<ExecState>,
    cv: Condvar,
}

fn slot() -> &'static ExecSlot {
    static SLOT: OnceLock<ExecSlot> = OnceLock::new();
    SLOT.get_or_init(|| ExecSlot {
        state: Mutex::new(ExecState::NotBuilt),
        cv: Condvar::new(),
    })
}

struct BuildGuard {
    committed: bool,
}

impl BuildGuard {
    fn new() -> Self {
        Self { committed: false }
    }

    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for BuildGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let s = slot();
        let mut st = s
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let ExecState::Building {
            cancel_requested, ..
        } = *st
        {
            if cancel_requested {
                *st = ExecState::ShutDown(ShutdownReport {
                    timed_out: false,
                    live_jobs: 0,
                });
            } else {
                *st = ExecState::NotBuilt;
            }
            s.cv.notify_all();
        }
    }
}

/// Ensures `ExecState::ShutDown` is published and waiters notified even if something unwinds
/// after `take_driver()` succeeds (B5).
struct PublishReportGuard {
    published: bool,
    shared: Arc<ExecShared>,
}

impl PublishReportGuard {
    fn new(shared: Arc<ExecShared>) -> Self {
        Self {
            published: false,
            shared,
        }
    }

    fn mark_published(&mut self) {
        self.published = true;
    }
}

impl Drop for PublishReportGuard {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        let s = slot();
        let fallback = ShutdownReport {
            timed_out: true,
            live_jobs: self.shared.live_count().max(1),
        };
        let mut st = s
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *st = ExecState::ShutDown(fallback);
        s.cv.notify_all();
    }
}

/// Return the active `ExecShared` when the process executor is running or shutting down.
pub(crate) fn active_exec_shared() -> Option<Arc<ExecShared>> {
    let s = slot();
    let st = s
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match &*st {
        ExecState::Running(inner) | ExecState::ShuttingDown(inner) => {
            Some(Arc::clone(&inner.shared))
        }
        ExecState::NotBuilt | ExecState::Building { .. } | ExecState::ShutDown(_) => None,
    }
}

/// Update hot runtime config on an already-running executor (if built).
pub(crate) fn update_running_config(cfg: &RuntimeConfig) {
    let s = slot();
    let inner = {
        let st = s
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*st {
            ExecState::Running(inner) | ExecState::ShuttingDown(inner) => Some(Arc::clone(inner)),
            ExecState::NotBuilt | ExecState::Building { .. } | ExecState::ShutDown(_) => None,
        }
    };
    if let Some(inner) = inner {
        inner.shared.apply_hot_config(cfg);
    }
}

/// Get or lazily build the process-global executor.
pub(crate) fn get_or_build_exec(cfg: &RuntimeConfig) -> Result<Arc<ExecInner>, ExecError> {
    let s = slot();
    let me = thread::current().id();

    loop {
        let mut st = s
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*st {
            ExecState::Running(inner) => return Ok(Arc::clone(inner)),
            ExecState::ShuttingDown(_) | ExecState::ShutDown(_) => {
                return Err(ExecError::ShuttingDown);
            }
            ExecState::Building {
                builder_tid,
                cancel_requested,
            } => {
                if *cancel_requested {
                    return Err(ExecError::ShuttingDown);
                }
                if *builder_tid == me || tls::on_runtime_thread() {
                    return Err(ExecError::Build {
                        source: std::io::Error::other(
                            "re-entrant exec() while executor is building",
                        ),
                        trace: Trace::capture(),
                    });
                }
                drop(
                    s.cv.wait(st)
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                );
            }
            ExecState::NotBuilt => {
                *st = ExecState::Building {
                    builder_tid: me,
                    cancel_requested: false,
                };
                drop(st);
                break;
            }
        }
    }

    let mut build_guard = BuildGuard::new();
    let t0 = Instant::now();
    let async_workers = resolve_async_workers(cfg);
    #[cfg(feature = "multicore")]
    let (built, flavor) = if async_workers > 1 {
        (
            crate::multicore::build_multi_thread_driver(cfg, async_workers)?,
            "multi_thread",
        )
    } else {
        (build_driver(cfg)?, "current_thread")
    };
    #[cfg(not(feature = "multicore"))]
    let (built, flavor) = (build_driver(cfg)?, "current_thread");

    let cancelled = {
        let mut st = s
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match *st {
            ExecState::Building {
                cancel_requested: true,
                ..
            } => {
                *st = ExecState::ShuttingDown(Arc::clone(&built));
                s.cv.notify_all();
                true
            }
            ExecState::Building {
                cancel_requested: false,
                ..
            } => {
                *st = ExecState::Running(Arc::clone(&built));
                s.cv.notify_all();
                false
            }
            _ => true,
        }
    };
    build_guard.commit();

    if cancelled {
        built.shared.close_and_signal();
        let _report = finish_external_shutdown(built);
        return Err(ExecError::ShuttingDown);
    }

    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
        tracing::info!(
            flavor,
            async_workers,
            blocking_max = *cfg.blocking_max(),
            keepalive_ms = *cfg.keepalive_ms(),
            elapsed_us = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX),
            "executor started"
        );
    }

    Ok(built)
}

fn build_driver(cfg: &RuntimeConfig) -> Result<Arc<ExecInner>, ExecError> {
    let (shared, shutdown_rx, bol_drained_rx) = ExecShared::new(cfg, 1);
    let shared = Arc::new(shared);
    let shared_for_driver = Arc::clone(&shared);

    // Reserve `cpu_ceiling_max` extra Tokio blocking threads alongside `blocking_max` (`M1`)
    // while `BlockingQueue` caps its own worker concurrency at `blocking_max`.
    let blocking_max = usize::from(*cfg.blocking_max());
    let cpu_ceiling_max = shared.cpu_controller.configured_max();
    let tokio_blocking_max = blocking_max.saturating_add(cpu_ceiling_max);
    let keepalive = Duration::from_millis(u64::from(*cfg.keepalive_ms()));
    let (ready_tx, ready_rx) =
        mpsc::sync_channel::<Result<tokio::runtime::Handle, std::io::Error>>(1);

    let driver_jh = thread::Builder::new()
        .name("ouro-async".to_owned())
        .spawn(move || {
            // Very first instruction: arm AsyncWorkerGuard with zero pre-ready tracing (D2B-F3).
            let _async_guard = AsyncWorkerGuard::enter();

            let pool_counter = Arc::new(AtomicUsize::new(0));
            let shared_start = Arc::clone(&shared_for_driver);
            let shared_stop = Arc::clone(&shared_for_driver);

            let rt_res = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .enable_time()
                .max_blocking_threads(tokio_blocking_max)
                .thread_keep_alive(keepalive)
                .thread_name_fn(move || {
                    let id = pool_counter.fetch_add(1, Ordering::Relaxed);
                    format!("ouro-rt-{id}")
                })
                .on_thread_start(move || {
                    // Very first instruction before any tracing (E227 / CORE-010:62).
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
                })
                .on_thread_stop(move || {
                    shared_stop.pool_threads.fetch_sub(1, Ordering::SeqCst);
                    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                        tracing::debug!(
                            thread = thread::current().name().unwrap_or("ouro-rt"),
                            "pool thread stopped"
                        );
                    }
                })
                .build();

            let rt = match rt_res {
                Ok(rt) => rt,
                Err(err) => {
                    drop(ready_tx.send(Err(err)));
                    return ShutdownReport {
                        timed_out: false,
                        live_jobs: 0,
                    };
                }
            };

            let handle = rt.handle().clone();
            let shared_phase1 = Arc::clone(&shared_for_driver);

            let (phase1_timed_out, shut_start, total_budget) = rt.block_on(async move {
                drop(ready_tx.send(Ok(handle)));
                let mut rx = shutdown_rx;
                while !*rx.borrow() {
                    if rx.changed().await.is_err() {
                        break;
                    }
                }

                let shut_start = Instant::now();
                let total_budget = Duration::from_millis(
                    shared_phase1.shutdown_timeout_ms.load(Ordering::Acquire),
                );
                let mut phase1_timed_out = false;

                // Phase 1: block_on_local grace window
                if shared_phase1.bol_admission.available_permits() < SEMAPHORE_CAP {
                    if total_budget.is_zero() {
                        phase1_timed_out = true;
                    } else {
                        let mut bol_rx = bol_drained_rx;
                        let wait_fut = async {
                            while shared_phase1.bol_admission.available_permits() < SEMAPHORE_CAP {
                                if *bol_rx.borrow() {
                                    break;
                                }
                                if bol_rx.changed().await.is_err() {
                                    break;
                                }
                            }
                        };
                        if tokio::time::timeout(total_budget, wait_fut).await.is_err() {
                            phase1_timed_out = true;
                        }
                    }
                }
                (phase1_timed_out, shut_start, total_budget)
            });

            // Phase 2: tokio shutdown_timeout with remaining budget (0 if Phase 1 timed out)
            let rem1 = if phase1_timed_out {
                Duration::ZERO
            } else {
                total_budget.saturating_sub(shut_start.elapsed())
            };
            rt.shutdown_timeout(rem1);

            // B2: cancel all unstarted queued blocking & CPU jobs so their permits drop and waiters wake.
            shared_for_driver.blocking_queue.cancel_unstarted();
            shared_for_driver.cpu_queue.cancel_unstarted();

            // Phase 3: runtime-free leaf L6 condvar wait if budget remains and no bol_admission live
            let rem2 = if phase1_timed_out {
                Duration::ZERO
            } else {
                total_budget.saturating_sub(shut_start.elapsed())
            };
            if !rem2.is_zero()
                && shared_for_driver.bol_admission.available_permits() == SEMAPHORE_CAP
                && shared_for_driver.admission.available_permits() < SEMAPHORE_CAP
            {
                let dl = Instant::now().checked_add(rem2);
                let mut done = shared_for_driver
                    .drain_done
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                while !*done && shared_for_driver.admission.available_permits() < SEMAPHORE_CAP {
                    if let Some(deadline) = dl {
                        let now = Instant::now();
                        if now >= deadline {
                            break;
                        }
                        let (g, _) = shared_for_driver
                            .drain_done
                            .1
                            .wait_timeout(done, deadline.saturating_duration_since(now))
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        done = g;
                    } else {
                        done = shared_for_driver
                            .drain_done
                            .1
                            .wait(done)
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                    }
                }
            }

            let live_jobs = shared_for_driver.live_count();
            ShutdownReport {
                timed_out: live_jobs > 0,
                live_jobs,
            }
        })
        .map_err(|source| ExecError::Spawn {
            source,
            trace: Trace::capture(),
        })?;

    match ready_rx.recv() {
        Ok(Ok(handle)) => Ok(Arc::new(ExecInner::new(handle, shared, driver_jh))),
        Ok(Err(source)) => {
            drop(driver_jh.join());
            Err(ExecError::Build {
                source,
                trace: Trace::capture(),
            })
        }
        Err(_) => {
            drop(driver_jh.join());
            Err(ExecError::Build {
                source: std::io::Error::other("ouro-async driver exited before ready"),
                trace: Trace::capture(),
            })
        }
    }
}

/// Shut down the process executor according to E227 / CORE-010 rev 6.6 rules.
pub(crate) fn shutdown_process(caller: &'static Location<'static>) -> ShutdownReport {
    let s = slot();

    // Runtime-thread rule (E227 / OQ-5 / CORE-010:473): never join L2 or wait on L1_cv.
    if tls::on_runtime_thread() {
        let maybe_inner = {
            let mut st = s
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &mut *st {
                ExecState::Running(inner) => {
                    let c = Arc::clone(inner);
                    *st = ExecState::ShuttingDown(Arc::clone(&c));
                    s.cv.notify_all();
                    Some(c)
                }
                ExecState::ShuttingDown(inner) => Some(Arc::clone(inner)),
                ExecState::Building {
                    cancel_requested, ..
                } => {
                    *cancel_requested = true;
                    s.cv.notify_all();
                    None
                }
                ExecState::NotBuilt | ExecState::ShutDown(_) => None,
            }
        };

        let live = if let Some(inner) = maybe_inner {
            inner.shared.close_and_signal();
            inner.shared.live_count().max(1)
        } else {
            1
        };

        if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
            tracing::error!(
                role = "runtime_thread",
                location = %caller,
                live_jobs = live,
                "reentrant Runtime::shutdown called from runtime thread"
            );
        }

        return ShutdownReport {
            timed_out: true,
            live_jobs: live,
        };
    }

    let me = thread::current().id();
    let inner = loop {
        let mut st = s
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *st {
            ExecState::NotBuilt => {
                let report = ShutdownReport {
                    timed_out: false,
                    live_jobs: 0,
                };
                *st = ExecState::ShutDown(report);
                s.cv.notify_all();
                return report;
            }
            ExecState::Building {
                builder_tid,
                cancel_requested,
            } => {
                *cancel_requested = true;
                if *builder_tid == me {
                    s.cv.notify_all();
                    return ShutdownReport {
                        timed_out: false,
                        live_jobs: 0,
                    };
                }
                drop(
                    s.cv.wait(st)
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                );
            }
            ExecState::Running(inner) => {
                let c = Arc::clone(inner);
                *st = ExecState::ShuttingDown(Arc::clone(&c));
                s.cv.notify_all();
                drop(st);
                c.shared.close_and_signal();
                break c;
            }
            ExecState::ShuttingDown(inner) => {
                let c = Arc::clone(inner);
                drop(st);
                c.shared.close_and_signal();
                break c;
            }
            ExecState::ShutDown(report) => return *report,
        }
    };

    finish_external_shutdown(inner)
}

fn finish_external_shutdown(inner: Arc<ExecInner>) -> ShutdownReport {
    let s = slot();
    if let Some(driver) = inner.take_driver() {
        let mut publish_guard = PublishReportGuard::new(Arc::clone(&inner.shared));
        let (report, driver_panicked) = match driver {
            DriverHandle::CurrentThread(driver_jh) => match driver_jh.join() {
                Ok(r) => (r, false),
                Err(_) => {
                    let live = inner.shared.live_count().max(1);
                    (
                        ShutdownReport {
                            timed_out: true,
                            live_jobs: live,
                        },
                        true,
                    )
                }
            },
            #[cfg(feature = "multicore")]
            DriverHandle::MultiThread(mt_driver) => (
                crate::multicore::shutdown_multi_thread_driver(mt_driver),
                false,
            ),
        };

        #[cfg(target_os = "linux")]
        inner.shared.proc_worker.join();

        // B5: publish ExecState::ShutDown(report) and wake all waiters BEFORE any tracing logs.
        {
            let mut st = s
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *st = ExecState::ShutDown(report);
            s.cv.notify_all();
        }
        publish_guard.mark_published();

        if driver_panicked && let Some(_log_guard) = RuntimeLogGuard::try_enter() {
            tracing::error!(
                role = "ouro-async",
                "ouro-async driver thread panicked during shutdown"
            );
        }
        if report.timed_out
            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
        {
            tracing::warn!(live_jobs = report.live_jobs, "shutdown timeout");
        }

        report
    } else {
        // Another external thread owns L2 driver join; wait for immutable ShutDown(report).
        let mut st = s
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if let ExecState::ShutDown(report) = *st {
                return report;
            }
            st =
                s.cv.wait(st)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn concurrent_external_shutdown_returns_identical_report() {
        let cfg = RuntimeConfig::default();
        let _inner = get_or_build_exec(&cfg).expect("build exec");
        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                shutdown_process(Location::caller())
            }));
        }
        let reports: Vec<ShutdownReport> = handles
            .into_iter()
            .map(|h| h.join().expect("shutdown thread"))
            .collect();
        for r in &reports[1..] {
            assert_eq!(
                *r, reports[0],
                "all external shutdowns must return identical report"
            );
        }
        assert!(!reports[0].timed_out);
        assert_eq!(reports[0].live_jobs, 0);
    }
}
