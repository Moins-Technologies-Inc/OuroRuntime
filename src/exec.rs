//! The single shared process executor [`Exec`] (CORE-010, D5; invariants I4, I5, I7, I9–I11).

use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{JoinHandle, ThreadId};
use std::time::{Duration, Instant};

use crate::config::ThreadBudget;
use crate::error::Trace;
use crate::errors::{ExecError, JobError, RunError};
use crate::init::{ShutdownReport, is_shutting_down, process_state};
use crate::job::{Job, JobCompletionGuard, JobSlot};
use crate::reentrancy::{
    AsyncWorkerGuard, PoolThreadGuard, log_pool_thread_shutdown, on_async_worker, on_pool_thread,
    reject_if_async_worker, run_with_poll_guard,
};
use crate::serial::{Batch, Serial};
use crate::sync_util::LiveTaskGuard;

/// Metadata about a registered long-lived runtime thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadInfo {
    /// OS thread name (`ouro-async`, etc.).
    pub name: String,
    /// Static role identifier.
    pub role: &'static str,
    /// Rust [`ThreadId`] of the thread.
    pub thread_id: ThreadId,
}

struct DriverHandle {
    shutdown_tx: tokio::sync::oneshot::Sender<Duration>,
    join: JoinHandle<bool>,
}

struct ExecInner {
    handle: tokio::runtime::Handle,
    tasks_live: Arc<AtomicUsize>,
    threads: Arc<Mutex<Vec<ThreadInfo>>>,
    driver: Mutex<Option<DriverHandle>>,
    driver_exited: Arc<(Mutex<bool>, Condvar)>,
}

enum ExecSlot {
    Uninit,
    Running(Arc<ExecInner>),
    ShuttingDown(Option<Arc<ExecInner>>),
}

static EXEC_INSTANCE: Mutex<ExecSlot> = Mutex::new(ExecSlot::Uninit);
static POOL_THREAD_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Handle to the single shared process executor.
#[derive(Clone)]
pub struct Exec {
    inner: Arc<ExecInner>,
}

/// Obtain the process-wide [`Exec`], lazily constructing the tokio runtime
/// and `ouro-async` driver thread on first call.
///
/// # Errors
///
/// Returns [`ExecError::NotInitialised`] before [`crate::init`],
/// [`ExecError::ShuttingDown`] once [`crate::Runtime::shutdown`] begins, or
/// [`ExecError::Build`] / [`ExecError::Spawn`] if runtime construction fails.
///
/// ```no_run
/// let _exec = ouro_runtime::exec()?;
/// # Ok::<(), ouro_runtime::ExecError>(())
/// ```
pub fn exec() -> Result<Exec, ExecError> {
    let state = process_state().ok_or_else(|| ExecError::NotInitialised {
        trace: Trace::capture(),
    })?;

    // Invariants I4 & I9: `EXEC_INSTANCE` (`L1`) serializes first lazy `exec()` against
    // `shutdown_executor` and is ALWAYS released before any `tracing::*!` call (D1B-F1).
    let mut slot = EXEC_INSTANCE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if state.shutting_down.load(Ordering::Acquire) {
        return Err(ExecError::ShuttingDown);
    }
    match &*slot {
        ExecSlot::Running(existing) => {
            return Ok(Exec {
                inner: Arc::clone(existing),
            });
        }
        ExecSlot::ShuttingDown(_) => {
            return Err(ExecError::ShuttingDown);
        }
        ExecSlot::Uninit => {}
    }

    let start = Instant::now();
    let blocking_max = usize::try_from(state.blocking_max.load(Ordering::Relaxed)).unwrap_or(64);
    let keepalive_ms = u64::from(state.keepalive_ms.load(Ordering::Relaxed));

    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .max_blocking_threads(blocking_max.saturating_add(1))
        .thread_keep_alive(Duration::from_millis(keepalive_ms))
        .thread_name_fn(|| {
            let n = POOL_THREAD_COUNTER.fetch_add(1, Ordering::Relaxed);
            format!("ouro-rt-{n}")
        })
        .on_thread_start(|| {
            let current = std::thread::current();
            let name = current.name().unwrap_or("<unnamed>");
            tracing::debug!(thread = %name, "pool thread started");
        })
        .on_thread_stop(|| {
            let current = std::thread::current();
            let name = current.name().unwrap_or("<unnamed>");
            tracing::debug!(thread = %name, "pool thread stopped");
        })
        .build()
    {
        Ok(rt) => rt,
        Err(source) => {
            drop(slot);
            let trace = Trace::capture();
            log_exec_error("exec.build", &source, &trace, "executor build failed");
            return Err(ExecError::Build { source, trace });
        }
    };

    let handle = rt.handle().clone();
    let tasks_live = Arc::new(AtomicUsize::new(0));
    let tasks_live_driver = Arc::clone(&tasks_live);
    let threads = Arc::new(Mutex::new(Vec::with_capacity(1)));
    let threads_driver = Arc::clone(&threads);
    let driver_exited = Arc::new((Mutex::new(false), Condvar::new()));
    let driver_exited_c = Arc::clone(&driver_exited);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<ThreadId>(1);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<Duration>();

    let driver_join = match std::thread::Builder::new()
        .name("ouro-async".to_owned())
        .spawn(move || {
            let _worker_guard = AsyncWorkerGuard::enter(true);
            let shutdown_timeout = rt.block_on(async move {
                if ready_tx.send(std::thread::current().id()).is_err() {
                    return Duration::ZERO;
                }
                match shutdown_rx.await {
                    Ok(d) => d,
                    Err(_) => {
                        tracing::debug!(
                            "shutdown channel dropped before signal; shutting down immediately"
                        );
                        Duration::ZERO
                    }
                }
            });
            rt.shutdown_timeout(shutdown_timeout);
            // D1B-F5 / I11: clear registered thread list and notify waiters as driver exits.
            threads_driver
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            let timed_out = tasks_live_driver.load(Ordering::Acquire) > 0;
            {
                let mut done = driver_exited_c
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *done = true;
            }
            driver_exited_c.1.notify_all();
            timed_out
        }) {
        Ok(join) => join,
        Err(source) => {
            drop(slot);
            let trace = Trace::capture();
            log_exec_error(
                "ouro-async",
                &source,
                &trace,
                "executor thread spawn failed",
            );
            return Err(ExecError::Spawn {
                role: "ouro-async",
                source,
                trace,
            });
        }
    };

    let driver_tid = match ready_rx.recv() {
        Ok(tid) => tid,
        Err(err) => {
            drop(slot);
            let trace = Trace::capture();
            log_exec_error("ouro-async", &err, &trace, "ouro-async exited before ready");
            return Err(ExecError::Build {
                source: io::Error::other(err),
                trace,
            });
        }
    };

    // Populate `threads` (`L2`) before publishing `ExecInner` (not yet reachable by any other thread).
    threads
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(ThreadInfo {
            name: "ouro-async".to_owned(),
            role: "async_driver",
            thread_id: driver_tid,
        });

    let inner = Arc::new(ExecInner {
        handle,
        tasks_live,
        threads,
        driver: Mutex::new(Some(DriverHandle {
            shutdown_tx,
            join: driver_join,
        })),
        driver_exited,
    });

    *slot = ExecSlot::Running(Arc::clone(&inner));
    // Invariant I9 (D1B-F1): release `EXEC_INSTANCE` (`L1`) BEFORE emitting any tracing event.
    drop(slot);

    let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
    tracing::info!(
        flavor = "current_thread",
        async_workers = 1_usize,
        blocking_max,
        keepalive_ms,
        elapsed_us,
        "executor started"
    );

    Ok(Exec { inner })
}

fn log_exec_error(
    role: &'static str,
    err: &dyn std::error::Error,
    trace: &Trace,
    msg: &'static str,
) {
    let chain = err.to_string();
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    tracing::error!(role, error = %err, chain = %chain, trace = %trace, "{msg}");
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    {
        let _ = trace;
        tracing::error!(role, error = %err, chain = %chain, "{msg}");
    }
}

fn join_driver(join: JoinHandle<bool>, driver_exited: &(Mutex<bool>, Condvar)) -> bool {
    match join.join() {
        Ok(driver_timed_out) => driver_timed_out,
        Err(_) => {
            tracing::error!(
                thread = "ouro-async",
                "async driver thread panicked during shutdown"
            );
            // Ensure any concurrent internal waiters unblock even if `ouro-async` panicked.
            {
                let mut done = driver_exited
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *done = true;
            }
            driver_exited.1.notify_all();
            true
        }
    }
}

/// Atomically transition the process into shutdown and stop `ouro-async` (invariants I4, I9, I11).
///
/// Serialized with [`exec()`] under `EXEC_INSTANCE` (`L1`) so a racing lazy `exec()` can never
/// leak an `ouro-async` thread. When called from any runtime thread (async worker, active
/// `block_on_local`, blocking pool job, or `Serial` handler), signals `ouro-async` without
/// self-joining or self-waiting for `timeout`, counts the caller as live, and returns
/// `ShutdownReport { timed_out: true, live_jobs }` while teardown completes once the caller exits.
pub(crate) fn shutdown_executor(
    timeout: Duration,
    caller_loc: &std::panic::Location<'_>,
) -> ShutdownReport {
    let exec_opt = {
        let mut slot = EXEC_INSTANCE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(state) = process_state() {
            state.shutting_down.store(true, Ordering::SeqCst);
        }
        match std::mem::replace(&mut *slot, ExecSlot::ShuttingDown(None)) {
            ExecSlot::Uninit => None,
            ExecSlot::Running(inner) => {
                *slot = ExecSlot::ShuttingDown(Some(Arc::clone(&inner)));
                Some(inner)
            }
            ExecSlot::ShuttingDown(existing) => {
                *slot = ExecSlot::ShuttingDown(existing.clone());
                existing
            }
        }
    };

    let Some(inner) = exec_opt else {
        return ShutdownReport {
            timed_out: false,
            live_jobs: 0,
        };
    };

    let driver_opt = inner
        .driver
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();

    // Invariant I11 (D1B-F4, D1B-F6, D1-F1): called from ANY runtime thread (async worker,
    // `block_on_local`, blocking pool job, or `Serial` handler) — never self-join and never
    // self-wait for `timeout`; signal driver and report truthful `timed_out: true, live_jobs >= 1`.
    let from_async = reject_if_async_worker("runtime.shutdown", caller_loc).is_some();
    let from_pool = !from_async && on_pool_thread();
    if from_pool {
        log_pool_thread_shutdown(caller_loc);
    }
    if from_async || from_pool {
        // Snapshot live count before signalling `ouro-async` so the report truthfully reflects
        // every live task (including in-flight async tasks such as `detach_report`) at call time.
        let live_jobs = inner.tasks_live.load(Ordering::Acquire).max(1);
        if let Some(driver) = driver_opt
            && driver.shutdown_tx.send(timeout).is_err()
        {
            tracing::debug!("ouro-async already stopped before reentrant shutdown signal");
        }
        return ShutdownReport {
            timed_out: true,
            live_jobs,
        };
    }

    let mut timed_out = false;
    if let Some(driver) = driver_opt {
        if driver.shutdown_tx.send(timeout).is_err() {
            tracing::debug!("ouro-async already stopped before shutdown signal");
        }
        timed_out = join_driver(driver.join, &inner.driver_exited);
    } else {
        // D1B-F5: another internal caller already took `driver`; wait until `ouro-async` exits.
        let mut done = inner
            .driver_exited
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !*done {
            done = inner
                .driver_exited
                .1
                .wait(done)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    inner
        .threads
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();

    let live_jobs = inner.tasks_live.load(Ordering::Acquire);
    timed_out = timed_out || live_jobs > 0;
    if timed_out {
        tracing::warn!(live_jobs, "shutdown timeout");
    }

    ShutdownReport {
        timed_out,
        live_jobs,
    }
}

impl Exec {
    /// Spawn an async task on the shared scheduler.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let job = exec.async_spawn("demo", async { 42_u32 });
    /// assert_eq!(job.wait().unwrap(), 42);
    /// ```
    pub fn async_spawn<F>(&self, name: &'static str, fut: F) -> Job<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        if is_shutting_down() {
            return Job::completed(
                Err(JobError::ShuttingDown),
                self.inner.handle.clone(),
                Arc::clone(&self.inner.tasks_live),
            );
        }
        let slot = JobSlot::new();
        let aborted = Arc::new(AtomicBool::new(false));
        let guard = JobCompletionGuard::new(
            Arc::clone(&slot),
            name,
            "async",
            Arc::clone(&aborted),
            Arc::clone(&self.inner.tasks_live),
        );
        let join = self.inner.handle.spawn(async move {
            let output = run_with_poll_guard(name, fut).await;
            guard.complete(output);
        });
        Job::new(
            slot,
            join.abort_handle(),
            aborted,
            self.inner.handle.clone(),
            Arc::clone(&self.inner.tasks_live),
        )
    }

    /// Run a blocking closure on the elastic blocking pool (may block, R10).
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let job = exec.blocking("io", || 123_u32);
    /// assert_eq!(job.wait().unwrap(), 123);
    /// ```
    pub fn blocking<R: Send + 'static>(
        &self,
        name: &'static str,
        f: impl FnOnce() -> R + Send + 'static,
    ) -> Job<R> {
        if is_shutting_down() {
            return Job::completed(
                Err(JobError::ShuttingDown),
                self.inner.handle.clone(),
                Arc::clone(&self.inner.tasks_live),
            );
        }
        let slot = JobSlot::new();
        let aborted = Arc::new(AtomicBool::new(false));
        let guard = JobCompletionGuard::new(
            Arc::clone(&slot),
            name,
            "blocking",
            Arc::clone(&aborted),
            Arc::clone(&self.inner.tasks_live),
        );
        let join = self.inner.handle.spawn_blocking(move || {
            let _pool_guard = PoolThreadGuard::enter();
            let output = f();
            guard.complete(output);
        });
        Job::new(
            slot,
            join.abort_handle(),
            aborted,
            self.inner.handle.clone(),
            Arc::clone(&self.inner.tasks_live),
        )
    }

    /// Bounded FIFO serial queue: one batch at a time on the elastic blocking pool.
    ///
    /// At most `capacity` messages wait; undrained leftovers remain at the front of the
    /// next batch (F26). A panicking batch is logged and the queue restarts up to
    /// `runtime.serial_restarts` times before returning [`crate::SendError::Gone`].
    ///
    /// ```no_run
    /// # use std::num::NonZeroUsize;
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let serial = exec.serial("demo", NonZeroUsize::new(8).unwrap(), 0_u64, |sum, batch| {
    ///     for n in batch.drain() {
    ///         *sum += n;
    ///     }
    /// });
    /// serial.try_send(10).unwrap();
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
        Serial::spawn_new(
            self.inner.handle.clone(),
            Arc::clone(&self.inner.tasks_live),
            name,
            capacity,
            state,
            on_batch,
        )
    }

    /// Synchronous bridge: run `fut` on the runtime bounded by `deadline`.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::Reentrant`] on an async worker (ruling R10),
    /// [`RunError::Timeout`] if `deadline` elapses, [`RunError::Panicked`] if the future
    /// panics, or [`RunError::ShuttingDown`] if the runtime is shutting down.
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let out = exec.run(async { 9_u32 }, Duration::from_secs(1))?;
    /// assert_eq!(out, 9);
    /// # Ok::<(), ouro_runtime::RunError>(())
    /// ```
    #[track_caller]
    pub fn run<R: Send + 'static>(
        &self,
        fut: impl Future<Output = R> + Send + 'static,
        deadline: Duration,
    ) -> Result<R, RunError> {
        if let Some(trace) = reject_if_async_worker("exec.run", std::panic::Location::caller()) {
            return Err(RunError::Reentrant { trace });
        }
        if is_shutting_down() {
            return Err(RunError::ShuttingDown);
        }

        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<R, RunError>>(1);
        // Invariant I5 (B-F3): construct `LiveTaskGuard` BEFORE spawning and move it into the future.
        let live = LiveTaskGuard::new(Arc::clone(&self.inner.tasks_live));

        let wrapped = run_with_poll_guard("exec.run", async move {
            let outcome = match tokio::time::timeout(deadline, fut).await {
                Ok(val) => Ok(val),
                Err(_) => Err(RunError::Timeout),
            };
            // D1B-F5: decrement `tasks_live` BEFORE waking `rx.recv()`.
            drop(live);
            if tx.send(outcome).is_err() {
                tracing::trace!("exec.run caller dropped before reply");
            }
        });

        drop(self.inner.handle.spawn(wrapped));

        match rx.recv() {
            Ok(res) => res,
            Err(_) => {
                if is_shutting_down() {
                    Err(RunError::ShuttingDown)
                } else {
                    Err(RunError::Panicked {
                        trace: Trace::capture(),
                    })
                }
            }
        }
    }

    /// Drive a (possibly `!Send`) future to completion on the calling thread
    /// inside the runtime context (`OuroExecutor::block_on` handle API).
    ///
    /// Active calls are counted as live work by [`crate::Runtime::shutdown`] (invariant I11).
    ///
    /// # Panics
    ///
    /// Panics with a documented Ouro message if called from an async worker thread (ruling R10)
    /// or after [`crate::Runtime::shutdown`] has begun. Calling [`crate::Runtime::shutdown`]
    /// concurrently from another thread while `fut` awaits Tokio timer or I/O drivers may
    /// cause Tokio to panic because the runtime driver is tearing down.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let local = std::rc::Rc::new(5_u32);
    /// let out = exec.block_on_local(async move { *local });
    /// assert_eq!(out, 5);
    /// ```
    #[track_caller]
    pub fn block_on_local<F: Future>(&self, fut: F) -> F::Output {
        if on_async_worker() {
            panic_block_on_local(
                "called from an async worker",
                std::panic::Location::caller(),
            );
        }
        if is_shutting_down() {
            panic_block_on_local("called after shutdown", std::panic::Location::caller());
        }
        // Invariant I11 (D1B-F4): count active `block_on_local` as live work during shutdown.
        let _live = LiveTaskGuard::new(Arc::clone(&self.inner.tasks_live));
        self.inner
            .handle
            .block_on(run_with_poll_guard("block_on_local", fut))
    }

    /// Enter the runtime context on the calling thread without setting the async-worker flag.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let ok = exec.enter(|| !ouro_runtime::on_async_worker());
    /// assert!(ok);
    /// ```
    pub fn enter<R>(&self, f: impl FnOnce() -> R) -> R {
        let _guard = self.inner.handle.enter();
        f()
    }

    /// Registered long-lived runtime threads.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// assert!(exec.threads().iter().any(|t| t.name == "ouro-async"));
    /// ```
    #[must_use]
    pub fn threads(&self) -> Vec<ThreadInfo> {
        self.inner
            .threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Current thread budget derived from `RuntimeConfig`.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// assert_eq!(exec.budget().async_workers.get(), 1);
    /// ```
    #[must_use]
    pub fn budget(&self) -> ThreadBudget {
        process_state().map_or(
            ThreadBudget {
                parallel: false,
                cpu_ceiling: NonZeroUsize::MIN,
                async_workers: NonZeroUsize::MIN,
            },
            |s| {
                *s.budget
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            },
        )
    }

    /// Borrow the underlying tokio runtime handle (for libraries such as Iroh or zbus).
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let _handle: &tokio::runtime::Handle = exec.tokio();
    /// ```
    #[must_use]
    pub fn tokio(&self) -> &tokio::runtime::Handle {
        &self.inner.handle
    }
}

#[expect(
    clippy::panic,
    reason = "invariant: iced Executor::block_on cannot return Result; called only outside async workers while runtime is live"
)]
fn panic_block_on_local(reason: &'static str, loc: &std::panic::Location<'_>) -> ! {
    let trace = Trace::capture();
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    tracing::error!(
        role = "exec.block_on_local",
        location = %loc,
        error = reason,
        chain = reason,
        trace = %trace,
        "invalid block_on_local call"
    );
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    {
        let _ = trace;
        tracing::error!(
            role = "exec.block_on_local",
            location = %loc,
            error = reason,
            chain = reason,
            "invalid block_on_local call"
        );
    }
    panic!("ouro_runtime::Exec::block_on_local {reason} at {loc}");
}

#[cfg(test)]
#[path = "exec_tests.rs"]
mod tests;
