//! Linux child-process spawning via the registered `ouro-proc` thread (CORE-010 R12, E14, S-B1).

mod validate;

use std::io;
use std::process::Child;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;

pub use rustix::process::Signal;
use tokio::sync::oneshot;

use crate::blocking_pool::BlockingOutcome;
use crate::exec::{Exec, ThreadInfo};
use crate::exec_shared::{AdmissionPermit, ExecShared};
use crate::job::{Job, ReportSlot};
use crate::tls::{PoolThreadGuard, RuntimeLogGuard, mark_proc_thread};

use validate::validate_and_build_command;
pub use validate::{FdMap, ProcessSpec};

pub(crate) struct ProcRequest {
    name: &'static str,
    spec: ProcessSpec,
    slot: Arc<ReportSlot<io::Result<Child>>>,
    tx: oneshot::Sender<BlockingOutcome>,
    permit: AdmissionPermit,
    explicit_abort: Arc<AtomicBool>,
}

enum ProcWorkerState {
    Idle,
    Starting { close_requested: bool },
    Running(mpsc::Sender<ProcRequest>),
    Closed,
}

struct ProcWorkerInner {
    state: ProcWorkerState,
    join_handle: Option<thread::JoinHandle<()>>,
}

pub(crate) struct ProcWorkerSlot {
    inner: Mutex<ProcWorkerInner>,
    cv: Condvar,
}

impl ProcWorkerSlot {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(ProcWorkerInner {
                state: ProcWorkerState::Idle,
                join_handle: None,
            }),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn close(&self) {
        let old = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &mut guard.state {
                ProcWorkerState::Idle | ProcWorkerState::Closed => {
                    guard.state = ProcWorkerState::Closed;
                    self.cv.notify_all();
                    None
                }
                ProcWorkerState::Starting { close_requested } => {
                    *close_requested = true;
                    self.cv.notify_all();
                    None
                }
                ProcWorkerState::Running(_) => {
                    let prev = core::mem::replace(&mut guard.state, ProcWorkerState::Closed);
                    self.cv.notify_all();
                    Some(prev)
                }
            }
        };
        drop(old);
    }

    pub(crate) fn join(&self) {
        let jh = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while matches!(guard.state, ProcWorkerState::Starting { .. }) {
                guard = self
                    .cv
                    .wait(guard)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
            guard.join_handle.take()
        };
        if let Some(handle) = jh {
            drop(handle.join());
        }
    }
}

struct ProcExitGuard {
    id: u64,
    shared: Arc<ExecShared>,
}

impl Drop for ProcExitGuard {
    fn drop(&mut self) {
        self.shared.unregister_dedicated(self.id);
        let old = {
            let mut guard = self
                .shared
                .proc_worker
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if matches!(guard.state, ProcWorkerState::Running(_)) {
                let prev = core::mem::replace(&mut guard.state, ProcWorkerState::Idle);
                self.shared.proc_worker.cv.notify_all();
                Some(prev)
            } else {
                None
            }
        };
        drop(old);
    }
}

fn handle_proc_request(req: ProcRequest, shared: &ExecShared) {
    let ProcRequest {
        name,
        spec,
        slot,
        tx,
        permit,
        explicit_abort,
    } = req;
    if explicit_abort.load(Ordering::Acquire) {
        drop(permit);
        drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            move || drop(tx),
        )));
        return;
    }

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let res = validate_and_build_command(spec)
            .and_then(|(mut cmd, stripped)| cmd.spawn().map(|child| (child, stripped)));
        drop(permit);
        match res {
            Ok((child, stripped)) => {
                if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                    tracing::debug!(
                        pid = child.id(),
                        job = name,
                        stripped = ?stripped,
                        "child process spawned"
                    );
                }
                slot.deliver(Ok(child));
            }
            Err(err) => {
                slot.deliver(Err(err));
            }
        }
    }));

    let msg = match outcome {
        Ok(()) => BlockingOutcome::Completed,
        Err(_) => {
            shared.tasks_panicked.fetch_add(1, Ordering::Relaxed);
            BlockingOutcome::Panicked
        }
    };
    drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
        move || {
            if let Err(unreceived) = tx.send(msg)
                && let Some(_log_guard) = RuntimeLogGuard::try_enter()
            {
                tracing::trace!(
                    job = name,
                    outcome = ?unreceived,
                    "spawn_process receiver detached"
                );
            }
        },
    )));
}

fn get_or_start_proc_sender(
    shared: &Arc<ExecShared>,
) -> Result<Option<mpsc::Sender<ProcRequest>>, io::Error> {
    loop {
        let mut guard = shared
            .proc_worker
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &guard.state {
            ProcWorkerState::Running(tx) => return Ok(Some(tx.clone())),
            ProcWorkerState::Closed => return Ok(None),
            ProcWorkerState::Starting { .. } => {
                drop(
                    shared
                        .proc_worker
                        .cv
                        .wait(guard)
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                );
            }
            ProcWorkerState::Idle => {
                guard.state = ProcWorkerState::Starting {
                    close_requested: false,
                };
                break;
            }
        }
    }

    let info = ThreadInfo {
        name: "ouro-proc".to_owned(),
        role: "proc",
    };
    let Some(reg_id) = shared.register_dedicated(info) else {
        let mut guard = shared
            .proc_worker
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.state = ProcWorkerState::Closed;
        shared.proc_worker.cv.notify_all();
        return Ok(None);
    };

    let (tx, rx) = mpsc::channel::<ProcRequest>();
    let shared_for_thread = Arc::clone(shared);
    let spawned = thread::Builder::new()
        .name("ouro-proc".to_owned())
        .spawn(move || {
            mark_proc_thread();
            let _pool_guard = PoolThreadGuard::enter();
            let exit_guard = ProcExitGuard {
                id: reg_id,
                shared: shared_for_thread,
            };
            while let Ok(req) = rx.recv() {
                handle_proc_request(req, &exit_guard.shared);
            }
        });

    match spawned {
        Ok(jh) => {
            let mut guard = shared
                .proc_worker
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let close_requested = matches!(
                guard.state,
                ProcWorkerState::Starting {
                    close_requested: true
                } | ProcWorkerState::Closed
            );
            guard.join_handle = Some(jh);
            if close_requested {
                guard.state = ProcWorkerState::Closed;
                shared.proc_worker.cv.notify_all();
                drop(guard);
                drop(tx);
                Ok(None)
            } else {
                guard.state = ProcWorkerState::Running(tx.clone());
                shared.proc_worker.cv.notify_all();
                Ok(Some(tx))
            }
        }
        Err(err) => {
            shared.unregister_dedicated(reg_id);
            let mut guard = shared
                .proc_worker
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if matches!(
                guard.state,
                ProcWorkerState::Starting {
                    close_requested: true
                } | ProcWorkerState::Closed
            ) {
                guard.state = ProcWorkerState::Closed;
            } else {
                guard.state = ProcWorkerState::Idle;
            }
            shared.proc_worker.cv.notify_all();
            Err(err)
        }
    }
}

impl Exec {
    /// Spawn a child process on the registered dedicated `ouro-proc` thread (R12, E14, S-B1).
    ///
    /// `ouro-proc` is created lazily on the first call, listed in [`Exec::threads`], and lives
    /// until [`crate::Runtime::shutdown`] so Linux `PR_SET_PDEATHSIG` stays valid past blocking
    /// pool keepalive expiry.
    pub fn spawn_process(&self, name: &'static str, spec: ProcessSpec) -> Job<io::Result<Child>> {
        let Some(permit) = AdmissionPermit::try_acquire(&self.inner.shared) else {
            return Job::shutting_down(name);
        };

        let slot = ReportSlot::new();
        let (tx, rx) = oneshot::channel();
        let explicit_abort = Arc::new(AtomicBool::new(false));
        let shared = Arc::clone(&self.inner.shared);

        match get_or_start_proc_sender(&shared) {
            Ok(Some(proc_tx)) => {
                let req = ProcRequest {
                    name,
                    spec,
                    slot: Arc::clone(&slot),
                    tx,
                    permit,
                    explicit_abort: Arc::clone(&explicit_abort),
                };
                if let Err(send_err) = proc_tx.send(req) {
                    drop(send_err);
                    return Job::shutting_down(name);
                }
                Job::from_oneshot(name, rx, slot, explicit_abort, shared)
            }
            Ok(None) => Job::shutting_down(name),
            Err(err) => {
                slot.deliver(Err(err));
                if let Err(outcome) = tx.send(BlockingOutcome::Completed)
                    && let Some(_log_guard) = RuntimeLogGuard::try_enter()
                {
                    tracing::trace!(job = name, ?outcome, "spawn_process receiver detached");
                }
                Job::from_oneshot(name, rx, slot, explicit_abort, shared)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RuntimeConfig;
    use crate::tls::{on_pool_thread, on_runtime_thread};
    use std::sync::atomic::AtomicUsize;
    use tracing_subscriber::layer::SubscriberExt;

    struct ProcTestLayer {
        hits: Arc<AtomicUsize>,
        saw_on_runtime: Arc<AtomicBool>,
        saw_not_on_pool: Arc<AtomicBool>,
        saw_shutdown_timed_out: Arc<AtomicBool>,
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for ProcTestLayer {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if thread::current().name() != Some("ouro-proc")
                || !event.metadata().target().starts_with("ouro_runtime")
            {
                return;
            }
            let n = self.hits.fetch_add(1, Ordering::AcqRel);
            if n == 0 {
                self.saw_on_runtime
                    .store(on_runtime_thread(), Ordering::Release);
                self.saw_not_on_pool
                    .store(!on_pool_thread(), Ordering::Release);
                let report = crate::exec_state::shutdown_process(core::panic::Location::caller());
                self.saw_shutdown_timed_out
                    .store(report.timed_out, Ordering::Release);
            } else if n == 1 {
                panic!("intentional layer panic on ouro-proc");
            }
        }
    }

    #[test]
    fn proc_worker_reentrant_shutdown_and_layer_panic_survival() {
        let hits = Arc::new(AtomicUsize::new(0));
        let saw_on_runtime = Arc::new(AtomicBool::new(false));
        let saw_not_on_pool = Arc::new(AtomicBool::new(false));
        let saw_shutdown_timed_out = Arc::new(AtomicBool::new(false));

        let sub = tracing_subscriber::registry().with(ProcTestLayer {
            hits: Arc::clone(&hits),
            saw_on_runtime: Arc::clone(&saw_on_runtime),
            saw_not_on_pool: Arc::clone(&saw_not_on_pool),
            saw_shutdown_timed_out: Arc::clone(&saw_shutdown_timed_out),
        });
        drop(tracing::subscriber::set_global_default(sub));

        let (shared, _s_rx, _b_rx) = ExecShared::new(&RuntimeConfig::default(), 1);
        let shared = Arc::new(shared);
        let proc_tx = get_or_start_proc_sender(&shared)
            .expect("start proc")
            .expect("sender");

        let send_one = |name: &'static str| {
            let slot = ReportSlot::new();
            let (tx, rx) = oneshot::channel();
            let permit = AdmissionPermit::try_acquire(&shared).expect("permit");
            let abort = Arc::new(AtomicBool::new(false));
            proc_tx
                .send(ProcRequest {
                    name,
                    spec: ProcessSpec::new("/usr/bin/true"),
                    slot: Arc::clone(&slot),
                    tx,
                    permit,
                    explicit_abort: abort,
                })
                .expect("send");
            (rx.blocking_recv().expect("recv"), slot.take_ready())
        };

        let (out1, res1) = send_one("proc-test-1");
        assert_eq!(out1, BlockingOutcome::Completed);
        assert!(
            res1.expect("ready")
                .expect("spawn")
                .wait_with_output()
                .expect("wait")
                .status
                .success()
        );
        assert!(saw_on_runtime.load(Ordering::Acquire));
        assert!(saw_not_on_pool.load(Ordering::Acquire));
        assert!(saw_shutdown_timed_out.load(Ordering::Acquire));

        let (out2, _res2) = send_one("proc-test-2");
        assert_eq!(out2, BlockingOutcome::Panicked);
        assert_eq!(shared.tasks_panicked.load(Ordering::Relaxed), 1);

        let (out3, res3) = send_one("proc-test-3");
        assert_eq!(out3, BlockingOutcome::Completed);
        assert!(
            res3.expect("ready")
                .expect("spawn")
                .wait_with_output()
                .expect("wait")
                .status
                .success()
        );

        shared.proc_worker.close();
        drop(proc_tx);
        shared.proc_worker.join();
        assert!(
            !shared
                .dedicated_snapshot()
                .iter()
                .any(|t| t.name == "ouro-proc")
        );
    }
}
