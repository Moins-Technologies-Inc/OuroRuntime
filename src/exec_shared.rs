//! Shared executor state, hot-reload atomics, admission permits, and drain condvar.

use core::num::NonZeroUsize;
use std::sync::atomic::{
    AtomicBool, AtomicU8, AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering,
};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle as StdJoinHandle;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, watch};

use crate::blocking_pool::BlockingQueue;
use crate::config::RuntimeConfig;
use crate::cpu_queue::CpuQueue;
use crate::exec::{ThreadBudget, ThreadInfo};
use crate::multicore::{
    CpuCeilingController, available_parallelism_or_one, resolve_cpu_ceiling_max,
    resolve_effective_cpu_ceiling,
};
use crate::runtime::ShutdownReport;
use crate::tls::{self, RuntimeLogGuard};

pub(crate) const SEMAPHORE_CAP: usize = Semaphore::MAX_PERMITS;

struct DedicatedRegistry {
    closed: bool,
    threads: Vec<(u64, ThreadInfo)>,
}

pub(crate) struct ExecShared {
    pub(crate) bol_admission: Arc<Semaphore>,
    pub(crate) admission: Arc<Semaphore>,
    pub(crate) drain_done: Arc<(Mutex<bool>, Condvar)>,
    pub(crate) shutdown_tx: watch::Sender<bool>,
    pub(crate) bol_drained_tx: watch::Sender<bool>,
    pub(crate) async_thread_infos: Vec<ThreadInfo>,
    pub(crate) async_workers: NonZeroUsize,
    pub(crate) blocking_queue: Arc<BlockingQueue>,
    pub(crate) cpu_queue: Arc<CpuQueue>,
    pub(crate) parallel_min_items: AtomicU32,
    pub(crate) shutdown_timeout_ms: AtomicU64,
    pub(crate) serial_restarts: AtomicU8,
    pub(crate) exit_flush_ms: AtomicU32,
    pub(crate) gpu_fault_limit: AtomicU16,
    pub(crate) gpu_fault_window_s: AtomicU32,
    pub(crate) idle_poll_floor_ms: AtomicU32,
    pub(crate) slow_poll_warn_ms: AtomicU64,
    pub(crate) cpu_ceiling: AtomicUsize,
    pub(crate) parallel: AtomicBool,
    pub(crate) tasks_live: AtomicUsize,
    pub(crate) tasks_panicked: AtomicUsize,
    pub(crate) pool_threads: Arc<AtomicUsize>,
    pub(crate) cpu_controller: CpuCeilingController,
    pub(crate) cpu_semaphore: Arc<Semaphore>,
    pub(crate) cpu_permits_used: AtomicUsize,
    pub(crate) fd_watches: AtomicUsize,
    dedicated_next_id: AtomicU64,
    dedicated_threads: Mutex<DedicatedRegistry>,
    #[cfg(target_os = "linux")]
    pub(crate) proc_worker: crate::process::ProcWorkerSlot,
}

impl ExecShared {
    pub(crate) fn new(
        cfg: &RuntimeConfig,
        async_workers: usize,
    ) -> (Self, watch::Receiver<bool>, watch::Receiver<bool>) {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (bol_drained_tx, bol_drained_rx) = watch::channel(false);
        let pool_threads = Arc::new(AtomicUsize::new(0));
        let avail = available_parallelism_or_one();
        let configured_cpu_max = resolve_cpu_ceiling_max(cfg, avail);
        let initial_cpu_ceiling = resolve_effective_cpu_ceiling(cfg, avail);
        let initial_parallel = cfg!(feature = "multicore") && *cfg.multicore();
        let (cpu_controller, cpu_semaphore) =
            CpuCeilingController::new(configured_cpu_max, initial_cpu_ceiling);
        let async_workers_nz = NonZeroUsize::new(async_workers).unwrap_or(NonZeroUsize::MIN);
        let async_thread_infos = if async_workers > 1 {
            (0..async_workers)
                .map(|i| ThreadInfo {
                    name: format!("ouro-rt-{i}"),
                    role: "async",
                })
                .collect()
        } else {
            vec![ThreadInfo {
                name: "ouro-async".to_owned(),
                role: "async",
            }]
        };
        let shared = Self {
            bol_admission: Arc::new(Semaphore::new(SEMAPHORE_CAP)),
            admission: Arc::new(Semaphore::new(SEMAPHORE_CAP)),
            drain_done: Arc::new((Mutex::new(false), Condvar::new())),
            shutdown_tx,
            bol_drained_tx,
            async_thread_infos,
            async_workers: async_workers_nz,
            blocking_queue: Arc::new(BlockingQueue::new(
                usize::from(*cfg.blocking_max()),
                usize::from(*cfg.blocking_max()).saturating_add(configured_cpu_max),
                Arc::clone(&pool_threads),
            )),
            cpu_queue: Arc::new(CpuQueue::new()),
            parallel_min_items: AtomicU32::new(*cfg.parallel_min_items()),
            shutdown_timeout_ms: AtomicU64::new(u64::from(*cfg.shutdown_timeout_ms())),
            serial_restarts: AtomicU8::new(*cfg.serial_restarts()),
            exit_flush_ms: AtomicU32::new(*cfg.exit_flush_ms()),
            gpu_fault_limit: AtomicU16::new(*cfg.gpu_fault_limit()),
            gpu_fault_window_s: AtomicU32::new(*cfg.gpu_fault_window_s()),
            idle_poll_floor_ms: AtomicU32::new(*cfg.idle_poll_floor_ms()),
            slow_poll_warn_ms: AtomicU64::new(u64::from(*cfg.slow_poll_warn_ms())),
            cpu_ceiling: AtomicUsize::new(initial_cpu_ceiling),
            parallel: AtomicBool::new(initial_parallel),
            tasks_live: AtomicUsize::new(0),
            tasks_panicked: AtomicUsize::new(0),
            pool_threads,
            cpu_controller,
            cpu_semaphore,
            cpu_permits_used: AtomicUsize::new(0),
            fd_watches: AtomicUsize::new(0),
            dedicated_next_id: AtomicU64::new(1),
            dedicated_threads: Mutex::new(DedicatedRegistry {
                closed: false,
                threads: Vec::new(),
            }),
            #[cfg(target_os = "linux")]
            proc_worker: crate::process::ProcWorkerSlot::new(),
        };
        (shared, shutdown_rx, bol_drained_rx)
    }

    pub(crate) fn close_and_signal(&self) {
        self.bol_admission.close();
        self.admission.close();
        self.cpu_semaphore.close();
        #[cfg(target_os = "linux")]
        self.proc_worker.close();
        {
            let mut guard = self
                .dedicated_threads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.closed = true;
        }
        let _prev = self.shutdown_tx.send_replace(true);
        if self.bol_admission.available_permits() == SEMAPHORE_CAP {
            let _prev = self.bol_drained_tx.send_replace(true);
        }
        if self.admission.available_permits() == SEMAPHORE_CAP {
            notify_drain_done(&self.drain_done);
        }
    }

    pub(crate) fn register_dedicated(&self, info: ThreadInfo) -> Option<u64> {
        let mut guard = self
            .dedicated_threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.closed {
            return None;
        }
        let id = self.dedicated_next_id.fetch_add(1, Ordering::Relaxed);
        guard.threads.push((id, info));
        Some(id)
    }

    pub(crate) fn unregister_dedicated(&self, id: u64) {
        let mut guard = self
            .dedicated_threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.threads.retain(|(entry_id, _)| *entry_id != id);
    }

    pub(crate) fn dedicated_snapshot(&self) -> Vec<ThreadInfo> {
        let guard = self
            .dedicated_threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.threads.iter().map(|(_, info)| info.clone()).collect()
    }

    pub(crate) fn live_count(&self) -> usize {
        let bol_live = SEMAPHORE_CAP.saturating_sub(self.bol_admission.available_permits());
        let adm_live = SEMAPHORE_CAP.saturating_sub(self.admission.available_permits());
        bol_live.saturating_add(adm_live)
    }

    pub(crate) fn apply_hot_config(&self, cfg: &RuntimeConfig) {
        self.parallel_min_items
            .store(*cfg.parallel_min_items(), Ordering::Release);
        self.shutdown_timeout_ms
            .store(u64::from(*cfg.shutdown_timeout_ms()), Ordering::Release);
        self.serial_restarts
            .store(*cfg.serial_restarts(), Ordering::Release);
        self.exit_flush_ms
            .store(*cfg.exit_flush_ms(), Ordering::Release);
        self.gpu_fault_limit
            .store(*cfg.gpu_fault_limit(), Ordering::Release);
        self.gpu_fault_window_s
            .store(*cfg.gpu_fault_window_s(), Ordering::Release);
        self.idle_poll_floor_ms
            .store(*cfg.idle_poll_floor_ms(), Ordering::Release);
        self.slow_poll_warn_ms
            .store(u64::from(*cfg.slow_poll_warn_ms()), Ordering::Release);
        let parallel = cfg!(feature = "multicore") && *cfg.multicore();
        let target_ceiling = if parallel {
            self.cpu_controller.configured_max()
        } else {
            1
        };
        self.cpu_controller.apply_target(
            target_ceiling,
            parallel,
            &self.cpu_ceiling,
            &self.parallel,
        );
    }

    pub(crate) fn budget(&self) -> ThreadBudget {
        let ceiling = self.cpu_ceiling.load(Ordering::Acquire).max(1);
        ThreadBudget {
            parallel: self.parallel.load(Ordering::Acquire),
            cpu_ceiling: NonZeroUsize::new(ceiling).unwrap_or(NonZeroUsize::MIN),
            async_workers: self.async_workers,
        }
    }
}

pub(crate) enum DriverHandle {
    CurrentThread(StdJoinHandle<ShutdownReport>),
    #[cfg(feature = "multicore")]
    MultiThread(crate::multicore::MultiThreadDriver),
}

pub(crate) struct ExecInner {
    pub(crate) handle: tokio::runtime::Handle,
    pub(crate) shared: Arc<ExecShared>,
    driver_join: Mutex<Option<DriverHandle>>,
}

impl ExecInner {
    pub(crate) fn new(
        handle: tokio::runtime::Handle,
        shared: Arc<ExecShared>,
        driver_jh: StdJoinHandle<ShutdownReport>,
    ) -> Self {
        Self {
            handle,
            shared,
            driver_join: Mutex::new(Some(DriverHandle::CurrentThread(driver_jh))),
        }
    }

    #[cfg(feature = "multicore")]
    pub(crate) fn new_multi_thread(
        handle: tokio::runtime::Handle,
        shared: Arc<ExecShared>,
        driver: crate::multicore::MultiThreadDriver,
    ) -> Self {
        Self {
            handle,
            shared,
            driver_join: Mutex::new(Some(DriverHandle::MultiThread(driver))),
        }
    }

    pub(crate) fn take_driver(&self) -> Option<DriverHandle> {
        let mut guard = self
            .driver_join
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.take()
    }
}

pub(crate) fn notify_drain_done(pair: &(Mutex<bool>, Condvar)) {
    let mut done = pair
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *done = true;
    pair.1.notify_all();
}

/// Admission permit for `async_spawn`, `blocking`, and `run`.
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
                if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                    tracing::error!("admission semaphore unexpectedly exhausted; failing closed");
                }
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

/// Admission permit for `block_on_local`.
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
                if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                    tracing::error!(
                        "bol_admission semaphore unexpectedly exhausted; failing closed"
                    );
                }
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
