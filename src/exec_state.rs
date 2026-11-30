//! Process-global executor lifecycle (`L1` state machine, `L2` driver join, `L6` drain condvar).

use core::num::NonZeroUsize;
use core::panic::Location;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, mpsc};
use std::thread::{self, JoinHandle as StdJoinHandle, ThreadId};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, watch};

use crate::config::RuntimeConfig;
use crate::error::Trace;
use crate::errors::ExecError;
use crate::exec::{ThreadBudget, ThreadInfo};
use crate::runtime::ShutdownReport;
use crate::tls::{self, AsyncWorkerGuard, ShutdownLogGuard};

pub(crate) const SEMAPHORE_CAP: usize = Semaphore::MAX_PERMITS;

pub(crate) struct ExecShared {
    pub(crate) bol_admission: Arc<Semaphore>,
    pub(crate) admission: Arc<Semaphore>,
    pub(crate) drain_done: Arc<(Mutex<bool>, Condvar)>,
    pub(crate) shutdown_tx: watch::Sender<bool>,
    pub(crate) bol_drained_tx: watch::Sender<bool>,
    pub(crate) ouro_async_info: ThreadInfo,
    pub(crate) slow_poll_warn_ms: AtomicU64,
    pub(crate) shutdown_timeout_ms: AtomicU64,
    pub(crate) cpu_ceiling: AtomicUsize,
    pub(crate) parallel: AtomicBool,
    pub(crate) tasks_live: AtomicUsize,
    pub(crate) pool_threads: AtomicUsize,
}

impl ExecShared {
    fn new(cfg: &RuntimeConfig) -> (Self, watch::Receiver<bool>, watch::Receiver<bool>) {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (bol_drained_tx, bol_drained_rx) = watch::channel(false);
        let shared = Self {
            bol_admission: Arc::new(Semaphore::new(SEMAPHORE_CAP)),
            admission: Arc::new(Semaphore::new(SEMAPHORE_CAP)),
            drain_done: Arc::new((Mutex::new(false), Condvar::new())),
            shutdown_tx,
            bol_drained_tx,
            ouro_async_info: ThreadInfo {
                name: "ouro-async".to_owned(),
                role: "async",
            },
            slow_poll_warn_ms: AtomicU64::new(u64::from(*cfg.slow_poll_warn_ms())),
            shutdown_timeout_ms: AtomicU64::new(u64::from(*cfg.shutdown_timeout_ms())),
            cpu_ceiling: AtomicUsize::new(1),
            parallel: AtomicBool::new(false),
            tasks_live: AtomicUsize::new(0),
            pool_threads: AtomicUsize::new(0),
        };
        (shared, shutdown_rx, bol_drained_rx)
    }

    pub(crate) fn close_and_signal(&self) {
        self.bol_admission.close();
        self.admission.close();
        let _prev = self.shutdown_tx.send_replace(true);
        if self.bol_admission.available_permits() == SEMAPHORE_CAP {
            let _prev = self.bol_drained_tx.send_replace(true);
        }
        if self.admission.available_permits() == SEMAPHORE_CAP {
            notify_drain_done(&self.drain_done);
        }
    }

    pub(crate) fn live_count(&self) -> usize {
        let bol_live = SEMAPHORE_CAP.saturating_sub(self.bol_admission.available_permits());
        let adm_live = SEMAPHORE_CAP.saturating_sub(self.admission.available_permits());
        bol_live.saturating_add(adm_live)
    }

    pub(crate) fn apply_hot_config(&self, cfg: &RuntimeConfig) {
        self.slow_poll_warn_ms
            .store(u64::from(*cfg.slow_poll_warn_ms()), Ordering::Release);
        self.shutdown_timeout_ms
            .store(u64::from(*cfg.shutdown_timeout_ms()), Ordering::Release);
    }

    pub(crate) fn budget(&self) -> ThreadBudget {
        let ceiling = self.cpu_ceiling.load(Ordering::Acquire).max(1);
        ThreadBudget {
            parallel: self.parallel.load(Ordering::Acquire),
            cpu_ceiling: NonZeroUsize::new(ceiling).unwrap_or(NonZeroUsize::MIN),
            async_workers: NonZeroUsize::MIN,
        }
    }
}

pub(crate) struct ExecInner {
    pub(crate) handle: tokio::runtime::Handle,
    pub(crate) shared: Arc<ExecShared>,
    driver_join: Mutex<Option<StdJoinHandle<ShutdownReport>>>,
}

impl ExecInner {
    fn take_driver(&self) -> Option<StdJoinHandle<ShutdownReport>> {
        let mut guard = self
            .driver_join
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.take()
    }
}

fn notify_drain_done(pair: &(Mutex<bool>, Condvar)) {
    let mut done = pair
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *done = true;
    pair.1.notify_all();
}

/// Admission permit for `async_spawn`, `blocking`, `run`, and `detach_report`.
pub(crate) struct AdmissionPermit {
    permit: Option<OwnedSemaphorePermit>,
    shared: Arc<ExecShared>,
}

impl AdmissionPermit {
    pub(crate) fn try_acquire(shared: &Arc<ExecShared>) -> Option<Self> {
        match Arc::clone(&shared.admission).try_acquire_owned() {
            Ok(permit) => {
                shared.tasks_live.fetch_add(1, Ordering::AcqRel);
                Some(Self {
                    permit: Some(permit),
                    shared: Arc::clone(shared),
                })
            }
            Err(TryAcquireError::Closed) => None,
            Err(TryAcquireError::NoPermits) => {
                tracing::error!("admission semaphore unexpectedly exhausted; failing closed");
                None
            }
        }
    }
}

impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.shared.tasks_live.fetch_sub(1, Ordering::AcqRel);
        if self.shared.admission.is_closed()
            && self.shared.admission.available_permits() == SEMAPHORE_CAP
        {
            notify_drain_done(&self.shared.drain_done);
        }
    }
}

/// Admission permit for `block_on_local`. Arms `BOL_DEPTH` strictly after admission succeeds
/// and decrements it strictly after releasing the permit and signalling `bol_drained_tx`.
pub(crate) struct BolPermit {
    permit: Option<OwnedSemaphorePermit>,
    shared: Arc<ExecShared>,
}

impl BolPermit {
    pub(crate) fn try_acquire(shared: &Arc<ExecShared>) -> Option<Self> {
        match Arc::clone(&shared.bol_admission).try_acquire_owned() {
            Ok(permit) => {
                tls::increment_bol_depth();
                Some(Self {
                    permit: Some(permit),
                    shared: Arc::clone(shared),
                })
            }
            Err(TryAcquireError::Closed) => None,
            Err(TryAcquireError::NoPermits) => {
                tracing::error!("bol_admission semaphore unexpectedly exhausted; failing closed");
                None
            }
        }
    }
}

impl Drop for BolPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        if self.shared.bol_admission.is_closed()
            && self.shared.bol_admission.available_permits() == SEMAPHORE_CAP
        {
            let _prev = self.shared.bol_drained_tx.send_replace(true);
        }
        tls::decrement_bol_depth();
    }
}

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
    let built = build_driver(cfg)?;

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

    tracing::info!(
        flavor = "current_thread",
        async_workers = 1usize,
        blocking_max = *cfg.blocking_max(),
        keepalive_ms = *cfg.keepalive_ms(),
        elapsed_us = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX),
        "executor started"
    );

    Ok(built)
}

fn build_driver(cfg: &RuntimeConfig) -> Result<Arc<ExecInner>, ExecError> {
    let (shared, shutdown_rx, bol_drained_rx) = ExecShared::new(cfg);
    let shared = Arc::new(shared);
    let shared_for_driver = Arc::clone(&shared);

    let blocking_max = usize::from(*cfg.blocking_max()).saturating_add(1);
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
                .max_blocking_threads(blocking_max)
                .thread_keep_alive(keepalive)
                .thread_name_fn(move || {
                    let id = pool_counter.fetch_add(1, Ordering::Relaxed);
                    format!("ouro-rt-{id}")
                })
                .on_thread_start(move || {
                    // Very first instruction before any tracing (E227 / CORE-010:62).
                    tls::mark_pool_thread();
                    shared_start.pool_threads.fetch_add(1, Ordering::AcqRel);
                    tracing::debug!(
                        thread = thread::current().name().unwrap_or("ouro-rt"),
                        "pool thread started"
                    );
                })
                .on_thread_stop(move || {
                    shared_stop.pool_threads.fetch_sub(1, Ordering::AcqRel);
                    tracing::debug!(
                        thread = thread::current().name().unwrap_or("ouro-rt"),
                        "pool thread stopped"
                    );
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
        Ok(Ok(handle)) => Ok(Arc::new(ExecInner {
            handle,
            shared,
            driver_join: Mutex::new(Some(driver_jh)),
        })),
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

        // Guard error log against re-entry (CORE-010:473).
        if let Some(_guard) = ShutdownLogGuard::try_enter() {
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
    if let Some(driver_jh) = inner.take_driver() {
        let report = match driver_jh.join() {
            Ok(r) => r,
            Err(_) => {
                tracing::error!(
                    role = "ouro-async",
                    "ouro-async driver thread panicked during shutdown"
                );
                let live = inner.shared.live_count().max(1);
                ShutdownReport {
                    timed_out: true,
                    live_jobs: live,
                }
            }
        };

        if report.timed_out {
            tracing::warn!(live_jobs = report.live_jobs, "shutdown timeout");
        }

        let mut st = s
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *st = ExecState::ShutDown(report);
        s.cv.notify_all();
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
