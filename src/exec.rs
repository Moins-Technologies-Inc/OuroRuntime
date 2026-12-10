//! Process-global shared executor facade (`Exec`, `exec()`, `on_async_worker()`).

use core::future::{Future, poll_fn};
use core::num::NonZeroUsize;
use core::panic::Location;
use core::pin::pin;
use core::task::Poll;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
#[cfg(debug_assertions)]
use std::time::Instant;

use tokio::sync::oneshot;

use crate::blocking_pool::BlockingOutcome;
use crate::error::Trace;
use crate::errors::{ExecError, RunError};
use crate::exec_shared::{AdmissionPermit, BolPermit, ExecInner, ExecShared};
use crate::exec_state;
use crate::job::{ReportSlot, WaitOutcome, wait_future_with_stealing};
use crate::runtime;
use crate::serial::{self, Batch, Serial};
use crate::tls::{AsyncWorkerGuard, PoolThreadGuard, RuntimeLogGuard};

pub use crate::job::{Job, JobFuture};
pub use crate::tls::on_async_worker;

/// Thread budget summary for the process executor.
///
/// ```
/// use core::num::NonZeroUsize;
/// use ouro_runtime::ThreadBudget;
///
/// let budget = ThreadBudget {
///     parallel: false,
///     cpu_ceiling: NonZeroUsize::MIN,
///     async_workers: NonZeroUsize::MIN,
/// };
/// assert!(!budget.parallel);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreadBudget {
    /// Whether parallel CPU execution is active (`multicore` feature + config).
    pub parallel: bool,
    /// Maximum concurrent CPU jobs.
    pub cpu_ceiling: NonZeroUsize,
    /// Number of persistent async scheduler worker threads.
    pub async_workers: NonZeroUsize,
}

/// Registered long-lived thread entry returned by [`Exec::threads`].
///
/// ```
/// use ouro_runtime::ThreadInfo;
///
/// let info = ThreadInfo {
///     name: "ouro-async".to_owned(),
///     role: "async",
/// };
/// assert_eq!(info.role, "async");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadInfo {
    /// Thread name (`ouro-async`, `ouro-proc`, `ouro-<name>`).
    pub name: String,
    /// Static role label (`"async"`, `"proc"`, `"dedicated"`).
    pub role: &'static str,
}

/// Obtain the process-global executor, starting `ouro-async` lazily on the first call.
///
/// Returns [`ExecError::NotInitialised`] before [`crate::init`] and [`ExecError::ShuttingDown`]
/// once [`crate::Runtime::shutdown`] has begun.
///
/// ```
/// use ouro_runtime::{ExecError, exec};
///
/// // Before `init()` has been called in this process:
/// assert!(matches!(exec(), Err(ExecError::NotInitialised { .. })));
/// ```
pub fn exec() -> Result<Exec, ExecError> {
    let cfg = runtime::current_runtime_config().ok_or_else(|| ExecError::NotInitialised {
        trace: Trace::capture(),
    })?;
    let inner = exec_state::get_or_build_exec(&cfg)?;
    Ok(Exec { inner })
}

/// Handle to the single shared OuroCore executor.
#[derive(Clone)]
pub struct Exec {
    pub(crate) inner: Arc<ExecInner>,
}

impl Exec {
    /// Spawn an async task on the scheduler with R10 async-worker tracking and debug slow-poll watchdog.
    pub fn async_spawn<F>(&self, name: &'static str, fut: F) -> Job<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let Some(permit) = AdmissionPermit::try_acquire(&self.inner.shared) else {
            return Job::shutting_down(name);
        };
        let shared = Arc::clone(&self.inner.shared);
        let slot = ReportSlot::new();
        let slot_task = Arc::clone(&slot);
        let jh = self.inner.handle.spawn(async move {
            let _permit = permit;
            let val = run_with_poll_guard(name, &shared, true, fut).await;
            slot_task.deliver(val);
        });
        Job::from_async(name, jh, slot, Arc::clone(&self.inner.shared))
    }

    /// Run a blocking closure on the elastic blocking pool. May block synchronously (R10).
    pub fn blocking<R: Send + 'static>(
        &self,
        name: &'static str,
        f: impl FnOnce() -> R + Send + 'static,
    ) -> Job<R> {
        let Some(permit) = AdmissionPermit::try_acquire(&self.inner.shared) else {
            return Job::shutting_down(name);
        };
        let shared = Arc::clone(&self.inner.shared);
        let slot = ReportSlot::new();
        let slot_task = Arc::clone(&slot);
        let (tx, rx) = oneshot::channel();

        let shared_work = Arc::clone(&shared);
        let cancel = shared.blocking_queue.enqueue(Box::new(move || {
            let _permit = permit;
            let _pool_guard = PoolThreadGuard::enter();
            match catch_unwind(AssertUnwindSafe(f)) {
                Ok(val) => {
                    slot_task.deliver(val);
                    if let Err(outcome) = tx.send(BlockingOutcome::Completed)
                        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
                    {
                        tracing::trace!(job = name, ?outcome, "blocking job receiver detached");
                    }
                }
                Err(_) => {
                    shared_work.tasks_panicked.fetch_add(1, Ordering::AcqRel);
                    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                        tracing::error!(
                            job = name,
                            kind = "blocking",
                            reason = "panic",
                            "job panicked"
                        );
                    }
                    if let Err(outcome) = tx.send(BlockingOutcome::Panicked)
                        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
                    {
                        tracing::trace!(job = name, ?outcome, "blocking job receiver detached");
                    }
                }
            }
        }));

        if let Some(token) = shared.blocking_queue.try_reserve_worker() {
            drop(self.inner.handle.spawn_blocking(move || {
                token.run_worker_drain();
            }));
        }

        Job::from_blocking(name, rx, cancel, slot, shared)
    }

    /// Synchronously run `fut` on the executor up to `deadline`.
    ///
    /// Returns [`RunError::Reentrant`] if called on an async worker thread (R10).
    pub fn run<R: Send + 'static>(
        &self,
        fut: impl Future<Output = R> + Send + 'static,
        deadline: Duration,
    ) -> Result<R, RunError> {
        if on_async_worker() {
            let trace = Trace::capture();
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::error!("reentrant Exec::run on async worker");
            }
            return Err(RunError::Reentrant { trace });
        }
        let Some(permit) = AdmissionPermit::try_acquire(&self.inner.shared) else {
            return Err(RunError::ShuttingDown);
        };

        let shared = Arc::clone(&self.inner.shared);
        let jh = self.inner.handle.spawn(async move {
            let _permit = permit;
            let guarded = run_with_poll_guard("exec.run", &shared, true, fut);
            if tokio::time::Instant::now().checked_add(deadline).is_some() {
                tokio::time::timeout(deadline, guarded).await
            } else {
                Ok(guarded.await)
            }
        });

        match wait_future_with_stealing(jh, None, Some(&self.inner.shared)) {
            WaitOutcome::TimedOut => Err(RunError::Timeout),
            WaitOutcome::Completed(Ok(Ok(val))) => Ok(val),
            WaitOutcome::Completed(Ok(Err(_elapsed))) => Err(RunError::Timeout),
            WaitOutcome::Completed(Err(err)) if err.is_panic() => Err(RunError::Panicked {
                name: "exec.run",
                trace: Trace::capture(),
            }),
            WaitOutcome::Completed(Err(_)) => Err(RunError::ShuttingDown),
        }
    }

    /// Run a (possibly `!Send`) future on the calling thread inside the runtime context.
    ///
    /// Panics with an Ouro diagnostic message and caller location if called on an async worker
    /// thread (R10) or after [`crate::Runtime::shutdown`] has begun.
    #[track_caller]
    pub fn block_on_local<F: Future>(&self, fut: F) -> F::Output {
        let caller = Location::caller();
        if on_async_worker() {
            block_on_local_panic(
                caller,
                "Exec::block_on_local called on an async worker (R10)",
            );
        }
        let Some(bol_permit) = BolPermit::try_acquire(&self.inner.shared) else {
            block_on_local_panic(
                caller,
                "Exec::block_on_local called after Runtime::shutdown began",
            );
        };
        let shared = Arc::clone(&self.inner.shared);
        let out =
            self.inner
                .handle
                .block_on(run_with_poll_guard("block_on_local", &shared, false, fut));
        drop(bol_permit);
        out
    }

    /// Enter the Tokio runtime context on the current thread without marking it as an async worker.
    pub fn enter<R>(&self, f: impl FnOnce() -> R) -> R {
        let _guard = self.inner.handle.enter();
        f()
    }

    /// Registered long-lived runtime threads.
    #[must_use]
    pub fn threads(&self) -> Vec<ThreadInfo> {
        let mut out = self.inner.shared.async_thread_infos.clone();
        out.extend(self.inner.shared.dedicated_snapshot());
        out
    }

    /// Current thread and CPU budget.
    #[must_use]
    pub fn budget(&self) -> ThreadBudget {
        self.inner.shared.budget()
    }

    /// Create a bounded FIFO serial queue processed one batch at a time on the blocking pool.
    ///
    /// No thread exists while the queue is empty. Panicking batches are caught, logged, and
    /// restarted up to `runtime.serial_restarts` times before the queue transitions to `Gone`.
    ///
    /// ```
    /// use core::num::NonZeroUsize;
    /// use ouro_runtime::{AppInfo, AppKind, exec, init};
    ///
    /// let rt = init(AppInfo { name: "doc-exec-serial", version: "0.1.0", kind: AppKind::Test }).unwrap();
    /// let ex = exec().unwrap();
    /// let serial = ex.serial("doc", NonZeroUsize::MIN, (), |(), batch| {
    ///     let _ = batch.drain().count();
    /// });
    /// serial.try_send(1u32).unwrap();
    /// drop(serial);
    /// let _ = rt.shutdown();
    /// ```
    #[must_use]
    pub fn serial<S, M>(
        &self,
        name: &'static str,
        capacity: NonZeroUsize,
        state: S,
        on_batch: impl FnMut(&mut S, &mut Batch<'_, M>) + Send + 'static,
    ) -> Serial<M>
    where
        S: Send + 'static,
        M: Send + 'static,
    {
        serial::new_serial(self.clone(), name, capacity, state, on_batch)
    }

    pub(crate) fn shared(&self) -> &Arc<ExecShared> {
        &self.inner.shared
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        self.inner.shared.admission.is_closed()
    }

    pub(crate) fn spawn_blocking_with_permit(
        &self,
        permit: AdmissionPermit,
        f: impl FnOnce() + Send + 'static,
    ) {
        let shared = Arc::clone(&self.inner.shared);
        let _cancel = shared.blocking_queue.enqueue(Box::new(move || {
            let _permit = permit;
            let _pool_guard = PoolThreadGuard::enter();
            f();
        }));
        if let Some(token) = shared.blocking_queue.try_reserve_worker() {
            drop(self.inner.handle.spawn_blocking(move || {
                token.run_worker_drain();
            }));
        }
    }

    /// Access the underlying Tokio runtime handle (for zbus/Iroh integration).
    #[must_use]
    pub fn tokio(&self) -> &tokio::runtime::Handle {
        &self.inner.handle
    }

    #[cfg(test)]
    pub(crate) fn new_isolated_for_test() -> (Self, tokio::runtime::Runtime) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("isolated test tokio runtime");
        let (shared, _s_rx, _b_rx) = ExecShared::new(&crate::config::RuntimeConfig::default(), 1);
        let handle = rt.handle().clone();
        let jh = std::thread::spawn(|| crate::runtime::ShutdownReport {
            timed_out: false,
            live_jobs: 0,
        });
        let inner = Arc::new(ExecInner::new(handle, Arc::new(shared), jh));
        (Self { inner }, rt)
    }
}

/// Single planned non-test panic site in `ouro-runtime` (CORE-010 §1 Lock and re-entry discipline #4).
#[expect(
    clippy::panic,
    reason = "invariant: iced Executor::block_on cannot return Result; called only outside async workers while runtime is live"
)]
fn block_on_local_panic(caller: &'static Location<'static>, msg: &'static str) -> ! {
    panic!("ouro-runtime: {msg} at {caller}");
}

/// Zero-Box poll wrapper using `std::pin::pin!` + `poll_fn` (`D1-F3`).
pub(crate) async fn run_with_poll_guard<F: Future>(
    name: &'static str,
    shared: &ExecShared,
    log_panic: bool,
    fut: F,
) -> F::Output {
    let mut fut = pin!(fut);
    poll_fn(|cx| {
        let _guard = AsyncWorkerGuard::enter();
        #[cfg(debug_assertions)]
        let start = Instant::now();
        let res = if log_panic {
            match catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(cx))) {
                Ok(poll) => poll,
                Err(payload) => {
                    shared.tasks_panicked.fetch_add(1, Ordering::AcqRel);
                    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                        tracing::error!(
                            job = name,
                            kind = "async",
                            reason = "panic",
                            "job panicked"
                        );
                    }
                    resume_unwind(payload);
                }
            }
        } else {
            fut.as_mut().poll(cx)
        };
        #[cfg(debug_assertions)]
        {
            let warn_ms = shared.slow_poll_warn_ms.load(Ordering::Relaxed);
            let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
            if elapsed_us >= warn_ms.saturating_mul(1_000)
                && let Some(_log_guard) = RuntimeLogGuard::try_enter()
            {
                tracing::warn!(job = name, elapsed_us, "slow future poll");
            }
        }
        match res {
            Poll::Ready(v) => Poll::Ready(v),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}
