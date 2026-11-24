//! The single shared process executor [`Exec`] (CORE-010, D5).

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread::ThreadId;
use std::time::Duration;

use crate::config::ThreadBudget;
use crate::error::Trace;
use crate::errors::{ExecError, RunError};
use crate::job::Job;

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
}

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
    // RED stub
    Err(ExecError::NotInitialised {
        trace: Trace::capture(),
    })
}

impl Exec {
    /// Spawn an async task on the shared scheduler.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// let job = exec.async_spawn("demo", async { 42_u32 });
    /// assert_eq!(job.wait().unwrap(), 42);
    /// ```
    pub fn async_spawn<F>(&self, _name: &'static str, _fut: F) -> Job<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        Job::stub()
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
        _name: &'static str,
        _f: impl FnOnce() -> R + Send + 'static,
    ) -> Job<R> {
        Job::stub()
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
    pub fn run<R: Send + 'static>(
        &self,
        _fut: impl Future<Output = R> + Send + 'static,
        _deadline: Duration,
    ) -> Result<R, RunError> {
        Err(RunError::Timeout)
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
        self.inner.handle.block_on(fut)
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
        Vec::new()
    }

    /// Current thread budget derived from `RuntimeConfig`.
    ///
    /// ```no_run
    /// # let exec = ouro_runtime::exec().unwrap();
    /// assert_eq!(exec.budget().async_workers.get(), 1);
    /// ```
    #[must_use]
    pub fn budget(&self) -> ThreadBudget {
        ThreadBudget {
            parallel: false,
            cpu_ceiling: NonZeroUsize::MIN,
            async_workers: NonZeroUsize::MIN,
        }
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
