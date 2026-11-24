//! The single shared process executor [`Exec`] (CORE-010, D5; invariants I4, I5, I7).

use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{JoinHandle, ThreadId};
use std::time::{Duration, Instant};

use crate::config::ThreadBudget;
use crate::error::Trace;
use crate::errors::{ExecError, JobError, RunError};
use crate::init::{ShutdownReport, is_shutting_down, process_state};
use crate::job::{Job, JobCompletionGuard, JobSlot};
use crate::reentrancy::{
    AsyncWorkerGuard, PollGuardFuture, on_async_worker, reject_if_async_worker,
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
    threads: Mutex<Vec<ThreadInfo>>,
    driver: Mutex<Option<DriverHandle>>,
}

static EXEC_INSTANCE: Mutex<Option<Arc<ExecInner>>> = Mutex::new(None);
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
    if state.shutting_down.load(Ordering::Acquire) {
        return Err(ExecError::ShuttingDown);
    }

    // Invariant I4: `EXEC_INSTANCE` serializes first lazy `exec()` against `shutdown_executor`.
    let mut slot = EXEC_INSTANCE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if state.shutting_down.load(Ordering::Acquire) {
        return Err(ExecError::ShuttingDown);
    }
    if let Some(existing) = slot.as_ref() {
        return Ok(Exec {
            inner: Arc::clone(existing),
        });
    }

    let start = Instant::now();
    let blocking_max = usize::try_from(state.blocking_max.load(Ordering::Relaxed)).unwrap_or(64);
    let keepalive_ms = u64::from(state.keepalive_ms.load(Ordering::Relaxed));

    let rt = tokio::runtime::Builder::new_current_thread()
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
        .map_err(|source| {
            let trace = Trace::capture();
            tracing::error!(role = "exec.build", error = %source, "executor build failed");
            ExecError::Build { source, trace }
        })?;

    let handle = rt.handle().clone();
    let tasks_live = Arc::new(AtomicUsize::new(0));
    let tasks_live_driver = Arc::clone(&tasks_live);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<ThreadId>(1);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<Duration>();

    let driver_join = std::thread::Builder::new()
        .name("ouro-async".to_owned())
        .spawn(move || {
            let _worker_guard = AsyncWorkerGuard::enter(true);
            let shutdown_timeout = rt.block_on(async move {
                if ready_tx.send(std::thread::current().id()).is_err() {
                    return Duration::ZERO;
                }
                shutdown_rx.await.unwrap_or(Duration::ZERO)
            });
            rt.shutdown_timeout(shutdown_timeout);
            // Invariant I4 (B-F6): any job still live after `shutdown_timeout` returned
            // means shutdown timed out, including when `shutdown_timeout == Duration::ZERO`.
            tasks_live_driver.load(Ordering::Acquire) > 0
        })
        .map_err(|source| {
            let trace = Trace::capture();
            tracing::error!(role = "ouro-async", error = %source, "executor thread spawn failed");
            ExecError::Spawn {
                role: "ouro-async",
                source,
                trace,
            }
        })?;

    let driver_tid = ready_rx.recv().map_err(|err| {
        let trace = Trace::capture();
        tracing::error!(role = "ouro-async", error = %err, "ouro-async exited before ready");
        ExecError::Build {
            source: io::Error::other(err),
            trace,
        }
    })?;

    let inner = Arc::new(ExecInner {
        handle,
        tasks_live,
        threads: Mutex::new(vec![ThreadInfo {
            name: "ouro-async".to_owned(),
            role: "async_driver",
            thread_id: driver_tid,
        }]),
        driver: Mutex::new(Some(DriverHandle {
            shutdown_tx,
            join: driver_join,
        })),
    });

    let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
    tracing::info!(
        flavor = "current_thread",
        async_workers = 1_usize,
        blocking_max,
        keepalive_ms,
        elapsed_us,
        "executor started"
    );

    *slot = Some(Arc::clone(&inner));
    Ok(Exec { inner })
}

/// Atomically transition the process into shutdown and stop `ouro-async` (invariant I4).
///
/// Serialized with [`exec()`] under `EXEC_INSTANCE` so a racing lazy `exec()` can never
/// leak an `ouro-async` thread. When called from an async worker, signals `ouro-async`
/// without self-joining (`EDEADLK`) and returns `RunError::Reentrant` in `ShutdownReport.error`.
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
        slot.take()
    };

    let Some(inner) = exec_opt else {
        return ShutdownReport {
            timed_out: false,
            live_jobs: 0,
            error: None,
        };
    };

    let driver_opt = inner
        .driver
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();

    if let Some(trace) = reject_if_async_worker("runtime.shutdown", caller_loc) {
        if let Some(driver) = driver_opt
            && driver.shutdown_tx.send(timeout).is_err()
        {
            tracing::debug!("ouro-async already stopped before reentrant shutdown signal");
        }
        return ShutdownReport {
            timed_out: false,
            live_jobs: inner.tasks_live.load(Ordering::Acquire),
            error: Some(RunError::Reentrant { trace }),
        };
    }

    let mut timed_out = false;
    if let Some(driver) = driver_opt {
        if driver.shutdown_tx.send(timeout).is_err() {
            tracing::debug!("ouro-async already stopped before shutdown signal");
        }
        timed_out = match driver.join.join() {
            Ok(driver_timed_out) => driver_timed_out,
            Err(_) => {
                tracing::error!(
                    thread = "ouro-async",
                    "async driver thread panicked during shutdown"
                );
                true
            }
        };
    }

    let live_jobs = inner.tasks_live.load(Ordering::Acquire);
    timed_out = timed_out || live_jobs > 0;
    if timed_out {
        tracing::warn!(live_jobs, "shutdown timeout");
    }

    ShutdownReport {
        timed_out,
        live_jobs,
        error: None,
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
            let output = PollGuardFuture::new(name, fut).await;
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
            let _worker_clear = AsyncWorkerGuard::enter(false);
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

        let wrapped = PollGuardFuture::new("exec.run", async move {
            let _live = live;
            let outcome = match tokio::time::timeout(deadline, fut).await {
                Ok(val) => Ok(val),
                Err(_) => Err(RunError::Timeout),
            };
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
    /// # Panics
    ///
    /// Panics if called from an async worker thread (ruling R10) or after
    /// [`crate::Runtime::shutdown`] has begun.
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
        self.inner
            .handle
            .block_on(PollGuardFuture::new("block_on_local", fut))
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
    tracing::error!(
        role = "exec.block_on_local",
        location = %loc,
        error = reason,
        chain = reason,
        "invalid block_on_local call"
    );
    panic!("ouro_runtime::Exec::block_on_local {reason} at {loc}");
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::Duration;

    use super::{Exec, ExecInner};
    use crate::reentrancy::{AsyncWorkerGuard, on_async_worker};

    /// White-box test killing reviewer mutants R04 and R15 (I7):
    /// poison the single blocking pool thread's TLS flag to `true`, then prove both
    /// `Exec::blocking` and `Exec::serial` explicitly clear `on_async_worker()` to `false`.
    #[test]
    fn blocking_and_serial_clear_dirty_r10_flag_on_reused_pool_thread() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .thread_keep_alive(Duration::from_secs(30))
            .build()
            .expect("build isolated test runtime");

        let ex = Exec {
            inner: Arc::new(ExecInner {
                handle: rt.handle().clone(),
                tasks_live: Arc::new(AtomicUsize::new(0)),
                threads: Mutex::new(Vec::new()),
                driver: Mutex::new(None),
            }),
        };

        // Poison the single pool thread's R10 TLS flag directly on the tokio blocking pool
        // (bypassing `Exec::blocking`'s own guard) and leak the guard.
        let tid1 = rt
            .block_on(rt.handle().spawn_blocking(|| {
                std::mem::forget(AsyncWorkerGuard::enter(true));
                assert!(on_async_worker());
                std::thread::current().id()
            }))
            .expect("poison blocking pool thread");

        // Subsequent Exec::blocking on the same reused pool thread must clear the flag (R04).
        let (tid2, flag_in_blocking) = ex
            .blocking("check_blocking_clear", || {
                (std::thread::current().id(), on_async_worker())
            })
            .wait()
            .expect("check blocking job");
        assert_eq!(tid1, tid2, "1-thread blocking pool must reuse the thread");
        assert!(
            !flag_in_blocking,
            "Exec::blocking must clear dirty R10 flag on reused pool thread"
        );

        // Poison again directly on the tokio blocking pool, then verify Exec::serial clears it (R15).
        let tid3 = rt
            .block_on(rt.handle().spawn_blocking(|| {
                std::mem::forget(AsyncWorkerGuard::enter(true));
                assert!(on_async_worker());
                std::thread::current().id()
            }))
            .expect("poison pool thread for serial");
        assert_eq!(tid1, tid3);

        let done = Arc::new((
            Mutex::new(None::<(std::thread::ThreadId, bool)>),
            Condvar::new(),
        ));
        let done_c = Arc::clone(&done);
        let serial = ex.serial(
            "check_serial_clear",
            NonZeroUsize::new(2).unwrap(),
            (),
            move |_, batch| {
                for _ in batch.drain() {
                    let mut g = done_c.0.lock().unwrap();
                    *g = Some((std::thread::current().id(), on_async_worker()));
                    done_c.1.notify_all();
                }
            },
        );
        serial.try_send(()).expect("send to serial");

        let mut g = done.0.lock().unwrap();
        while g.is_none() {
            let (next, res) = done.1.wait_timeout(g, Duration::from_secs(2)).unwrap();
            g = next;
            assert!(!res.timed_out(), "serial batch did not run");
        }
        let (tid4, flag_in_serial) = g.unwrap();
        assert_eq!(
            tid1, tid4,
            "serial must reuse the same 1-thread pool thread"
        );
        assert!(
            !flag_in_serial,
            "Exec::serial must clear dirty R10 flag on reused pool thread"
        );

        // Ensure blocking pool thread's flag is clean before shutting down the local runtime.
        let clean = Arc::new(AtomicBool::new(false));
        let clean_c = Arc::clone(&clean);
        ex.blocking("restore_clean", move || {
            let _ = AsyncWorkerGuard::enter(false);
            clean_c.store(!on_async_worker(), Ordering::SeqCst);
        })
        .wait()
        .expect("restore");
        assert!(clean.load(Ordering::SeqCst));
        rt.shutdown_timeout(Duration::from_secs(1));
    }
}
