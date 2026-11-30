//! Sanctioned long-lived dedicated threads (`Exec::dedicated`, CORE-010 §1 / rule I5).

use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use crate::error::Trace;
use crate::errors::{ExecError, JobError};
use crate::exec::{Exec, ThreadInfo};
use crate::exec_shared::ExecShared;
use crate::job::{WaitOutcome, wait_future_with_stealing};
use crate::tls::{PoolThreadGuard, RuntimeLogGuard, on_async_worker};

/// Maximum Linux thread `comm` length (`TASK_COMM_LEN - 1`).
const MAX_COMM_BYTES: usize = 15;

/// Format `ouro-<name>` truncated cleanly on a UTF-8 boundary to at most 15 bytes.
pub(crate) fn format_comm(name: &str) -> String {
    let mut out = String::with_capacity(MAX_COMM_BYTES);
    out.push_str("ouro-");
    for ch in name.chars() {
        if out.len().saturating_add(ch.len_utf8()) > MAX_COMM_BYTES {
            break;
        }
        out.push(ch);
    }
    out
}

/// Context passed into an [`Exec::dedicated`] thread closure.
pub struct DedicatedCtx {
    name: String,
    shutdown_rx: watch::Receiver<bool>,
}

impl DedicatedCtx {
    /// Registered thread name (`ouro-<name>`, truncated to 15 bytes).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns `true` once [`crate::Runtime::shutdown`] has begun.
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        *self.shutdown_rx.borrow()
    }

    /// Block the dedicated thread until [`crate::Runtime::shutdown`] begins (event-driven, zero polling).
    pub fn wait_shutdown(&mut self) {
        if *self.shutdown_rx.borrow() {
            return;
        }
        let rx = &mut self.shutdown_rx;
        let fut = Box::pin(async move {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        });
        let _ = wait_future_with_stealing(fut, None, None);
    }

    /// Block until [`crate::Runtime::shutdown`] begins or `timeout` elapses.
    ///
    /// Returns `true` if shutdown began, or `false` if `timeout` elapsed first.
    #[must_use]
    pub fn wait_shutdown_timeout(&mut self, timeout: Duration) -> bool {
        if *self.shutdown_rx.borrow() {
            return true;
        }
        let rx = &mut self.shutdown_rx;
        let fut = Box::pin(async move {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        });
        matches!(
            wait_future_with_stealing(fut, Some(timeout), None),
            WaitOutcome::Completed(())
        )
    }
}

/// Handle to a registered long-lived dedicated thread created via [`Exec::dedicated`].
///
/// Dropping a `Dedicated` handle detaches the thread; it remains listed in [`Exec::threads`]
/// until the thread exits.
///
/// ```
/// use ouro_runtime::{AppInfo, AppKind, exec, init};
///
/// let rt = init(AppInfo { name: "doc-ded", version: "0.1.0", kind: AppKind::Test }).unwrap();
/// let ex = exec().unwrap();
/// let handle = ex.dedicated("worker", |ctx| {
///     assert_eq!(ctx.name(), "ouro-worker");
///     assert!(!ouro_runtime::on_async_worker());
/// }).unwrap();
/// handle.join().unwrap();
/// let _ = rt.shutdown();
/// ```
pub struct Dedicated {
    name: String,
    static_name: &'static str,
    join_handle: Option<JoinHandle<()>>,
}

impl Dedicated {
    /// Registered thread name (`ouro-<name>`, truncated to 15 bytes).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Wait for the dedicated thread to exit.
    ///
    /// Returns [`JobError::Reentrant`] if called on an async worker thread (R10), or
    /// [`JobError::Panicked`] if the dedicated thread panicked.
    pub fn join(mut self) -> Result<(), JobError> {
        if on_async_worker() {
            let trace = Trace::capture();
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::error!(
                    thread = %self.name,
                    "reentrant Dedicated::join on async worker"
                );
            }
            return Err(JobError::Reentrant { trace });
        }
        if let Some(jh) = self.join_handle.take()
            && jh.join().is_err()
        {
            return Err(JobError::Panicked {
                name: self.static_name,
                trace: Trace::capture(),
            });
        }
        Ok(())
    }
}

struct DedicatedExitGuard {
    id: u64,
    comm: String,
    started_at: Instant,
    shared: Arc<ExecShared>,
}

impl Drop for DedicatedExitGuard {
    fn drop(&mut self) {
        self.shared.unregister_dedicated(self.id);
        let elapsed_ms = u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
            tracing::info!(
                thread = %self.comm,
                elapsed_ms,
                "dedicated thread stopped"
            );
        }
    }
}

impl Exec {
    /// Spawn a sanctioned long-lived dedicated thread named `ouro-<name>` (15-byte comm limit).
    ///
    /// The thread is registered in [`Exec::threads`] for the process thread census, clears the
    /// R10 async-worker flag, and may perform blocking operations.
    pub fn dedicated(
        &self,
        name: &'static str,
        f: impl FnOnce(DedicatedCtx) + Send + 'static,
    ) -> Result<Dedicated, ExecError> {
        if self.inner.shared.admission.is_closed() {
            return Err(ExecError::ShuttingDown);
        }

        let comm = format_comm(name);
        let info = ThreadInfo {
            name: comm.clone(),
            role: "dedicated",
        };
        let Some(id) = self.inner.shared.register_dedicated(info) else {
            return Err(ExecError::ShuttingDown);
        };
        let shutdown_rx = self.inner.shared.shutdown_tx.subscribe();
        let shared = Arc::clone(&self.inner.shared);
        let comm_for_thread = comm.clone();

        let spawned = thread::Builder::new().name(comm.clone()).spawn(move || {
            // Explicitly ensure R10 async-worker flag is false (not a blocking-pool thread).
            let _pool_guard = PoolThreadGuard::enter();
            let started_at = Instant::now();
            let _exit_guard = DedicatedExitGuard {
                id,
                comm: comm_for_thread.clone(),
                started_at,
                shared,
            };
            if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                tracing::info!(thread = %comm_for_thread, "dedicated thread started");
            }
            let ctx = DedicatedCtx {
                name: comm_for_thread,
                shutdown_rx,
            };
            f(ctx);
        });

        match spawned {
            Ok(jh) => Ok(Dedicated {
                name: comm,
                static_name: name,
                join_handle: Some(jh),
            }),
            Err(source) => {
                self.inner.shared.unregister_dedicated(id);
                Err(ExecError::Spawn {
                    source,
                    trace: Trace::capture(),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_comm_respects_15_byte_utf8_boundary() {
        assert_eq!(format_comm("capture"), "ouro-capture");
        let truncated = format_comm("very-long-dedicated-name");
        assert_eq!(truncated, "ouro-very-long-");
        assert!(truncated.len() <= 15);
        // Multi-byte UTF-8: 'é' is 2 bytes; must never split a codepoint.
        let utf8 = format_comm("éééééééé");
        assert!(utf8.len() <= 15);
        assert!(utf8.starts_with("ouro-"));
    }
}
