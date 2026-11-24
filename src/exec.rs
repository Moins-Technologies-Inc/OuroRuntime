//! The single shared process executor [`Exec`] (CORE-010, D5).

use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use crate::config::ThreadBudget;
use crate::error::Trace;
use crate::errors::{ExecError, RunError};
use crate::init::{ShutdownReport, process_state};
use crate::job::{Job, JobCompletionGuard, JobSlot};
use crate::reentrancy::{AsyncWorkerGuard, PollGuardFuture, on_async_worker};
use crate::serial::{Batch, Serial};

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

struct ExecInner {
    handle: tokio::runtime::Handle,
    tasks_live: Arc<AtomicUsize>,
    threads: Mutex<Vec<ThreadInfo>>,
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
/// Returns [`ExecError::NotInitialised`] before [`crate::init`] and
/// [`ExecError::ShuttingDown`] after [`crate::Runtime::shutdown`] begins.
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
        .map_err(|source| ExecError::Build {
            source,
            trace: Trace::capture(),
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
            let sd_start = Instant::now();
            rt.shutdown_timeout(shutdown_timeout);
            let live = tasks_live_driver.load(Ordering::Acquire);
            live > 0 && !shutdown_timeout.is_zero() && sd_start.elapsed() >= shutdown_timeout
        })
        .map_err(|source| ExecError::Spawn {
            role: "ouro-async",
            source,
            trace: Trace::capture(),
        })?;

    let driver_tid = ready_rx.recv().map_err(|err| ExecError::Build {
        source: io::Error::other(format!("ouro-async driver exited before ready: {err}")),
        trace: Trace::capture(),
    })?;

    let inner = Arc::new(ExecInner {
        handle,
        tasks_live: Arc::clone(&tasks_live),
        threads: Mutex::new(vec![ThreadInfo {
            name: "ouro-async".to_owned(),
            role: "async_driver",
            thread_id: driver_tid,
        }]),
    });

    let tasks_live_shutdown = Arc::clone(&tasks_live);
    let shutdown_hook = Box::new(move |timeout: Duration| -> ShutdownReport {
        if shutdown_tx.send(timeout).is_err() {
            tracing::debug!("ouro-async already stopped before shutdown signal");
        }
        let timed_out = driver_join.join().unwrap_or(false);
        let live_jobs = tasks_live_shutdown.load(Ordering::Acquire);
        if timed_out {
            tracing::warn!(live_jobs, "shutdown timeout");
        }
        *EXEC_INSTANCE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        ShutdownReport {
            timed_out,
            live_jobs,
        }
    });

    *state
        .shutdown_hook
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(shutdown_hook);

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
        let slot = JobSlot::new();
        let guard = JobCompletionGuard::new(
            Arc::clone(&slot),
            name,
            "async",
            Arc::clone(&self.inner.tasks_live),
        );
        let join = self.inner.handle.spawn(async move {
            let output = PollGuardFuture::new(name, fut).await;
            guard.complete(output);
        });
        Job::new(slot, join.abort_handle(), self.inner.handle.clone())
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
        let slot = JobSlot::new();
        let guard = JobCompletionGuard::new(
            Arc::clone(&slot),
            name,
            "blocking",
            Arc::clone(&self.inner.tasks_live),
        );
        let join = self.inner.handle.spawn_blocking(move || {
            let _worker_clear = AsyncWorkerGuard::enter(false);
            let output = f();
            guard.complete(output);
        });
        Job::new(slot, join.abort_handle(), self.inner.handle.clone())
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
        Serial::spawn_new(self.inner.handle.clone(), name, capacity, state, on_batch)
    }

    /// Synchronous bridge: run `fut` on the runtime bounded by `deadline`.
    ///
    /// Returns [`RunError::Reentrant`] when called on an async worker (ruling R10).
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
        if on_async_worker() {
            let loc = std::panic::Location::caller();
            let trace = Trace::capture();
            tracing::error!(
                role = "exec.run",
                location = %loc,
                "reentrant blocking run on async worker"
            );
            return Err(RunError::Reentrant { trace });
        }
        if process_state().is_some_and(|s| s.shutting_down.load(Ordering::Acquire)) {
            return Err(RunError::ShuttingDown);
        }

        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<R, RunError>>(1);
        let tasks_live = Arc::clone(&self.inner.tasks_live);
        tasks_live.fetch_add(1, Ordering::AcqRel);

        let wrapped = PollGuardFuture::new("exec.run", async move {
            struct LiveCounter(Arc<AtomicUsize>);
            impl Drop for LiveCounter {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
            let _counter = LiveCounter(tasks_live);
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
                if process_state().is_some_and(|s| s.shutting_down.load(Ordering::Acquire)) {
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
    /// Panics if called from an async worker thread (ruling R10).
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
            panic_reentrant_block_on_local(std::panic::Location::caller());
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
    reason = "invariant: iced Executor::block_on cannot return Result; called only outside async workers"
)]
fn panic_reentrant_block_on_local(loc: &std::panic::Location<'_>) -> ! {
    tracing::error!(
        role = "exec.block_on_local",
        location = %loc,
        "reentrant block_on_local on async worker"
    );
    panic!("ouro_runtime::Exec::block_on_local called from an async worker at {loc}");
}
