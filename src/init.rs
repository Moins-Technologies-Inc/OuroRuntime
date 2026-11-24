//! Process bootstrap (`init`), hot config application (`Runtime::apply`),
//! debug log filter override, panic hook, and orderly shutdown (CORE-010).

use std::num::NonZeroUsize;

use crate::config::{LogConfig, RuntimeConfig, ThreadBudget};
use crate::error::Trace;
use crate::errors::{ApplyError, InitError};
use crate::log_setup::CapturedEvent;

/// Static identity of the running Ouro application.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppInfo {
    /// Short application identifier.
    pub name: &'static str,
    /// SemVer version string.
    pub version: &'static str,
    /// Runtime category governing sink and environment policy.
    pub kind: AppKind,
}

/// Application category governing automatic log sinks and environment rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppKind {
    /// Graphical desktop application.
    Gui,
    /// Terminal user interface (never writes logs to stderr).
    Tui,
    /// Command-line utility.
    Cli,
    /// User-session daemon.
    UserDaemon,
    /// System/privileged daemon (ignores `OURO_*` env vars, no `Debug1`).
    SystemDaemon,
    /// Test harness binary (in-memory event capture sink).
    Test,
}

impl AppKind {
    /// Lowercase label for structured logs and errors.
    ///
    /// ```
    /// assert_eq!(ouro_runtime::AppKind::SystemDaemon.as_str(), "system_daemon");
    /// ```
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gui => "gui",
            Self::Tui => "tui",
            Self::Cli => "cli",
            Self::UserDaemon => "user_daemon",
            Self::SystemDaemon => "system_daemon",
            Self::Test => "test",
        }
    }
}

/// Outcome of [`Runtime::apply`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Applied {
    /// Configuration keys whose effective value changed.
    pub changed: Vec<&'static str>,
    /// Changed keys that require a process restart to take full effect.
    pub restart_required: Vec<&'static str>,
    /// Active thread budget after applying the configuration.
    pub budget: ThreadBudget,
}

/// Outcome of [`Runtime::shutdown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShutdownReport {
    /// Whether runtime shutdown reached `runtime.shutdown_timeout_ms`.
    pub timed_out: bool,
    /// Approximate number of jobs still live when shutdown completed.
    pub live_jobs: usize,
}

/// Live runtime handle returned by [`init`].
pub struct Runtime {
    _private: (),
}

/// Initialise the process-wide tracing subscriber, `log` bridge, panic hook,
/// and runtime configuration slot. Starts no threads.
///
/// ```no_run
/// let app = ouro_runtime::AppInfo {
///     name: "demo",
///     version: "0.1.0",
///     kind: ouro_runtime::AppKind::Cli,
/// };
/// let rt = ouro_runtime::init(app)?;
/// let _report = rt.shutdown();
/// # Ok::<(), ouro_runtime::InitError>(())
/// ```
pub fn init(app: AppInfo) -> Result<Runtime, InitError> {
    // RED stub
    let _ = app;
    Err(InitError::Subscriber {
        detail: "unimplemented".to_owned(),
        trace: Trace::capture(),
    })
}

impl Runtime {
    /// Apply updated logging and runtime configuration (idempotent).
    ///
    /// ```no_run
    /// # let app = ouro_runtime::AppInfo { name: "demo", version: "0.1.0", kind: ouro_runtime::AppKind::Test };
    /// # let rt = ouro_runtime::init(app).unwrap();
    /// let applied = rt.apply(&ouro_runtime::LogConfig::default(), &ouro_runtime::RuntimeConfig::default())?;
    /// assert!(!applied.budget.parallel);
    /// # Ok::<(), ouro_runtime::ApplyError>(())
    /// ```
    pub fn apply(&self, log: &LogConfig, rt: &RuntimeConfig) -> Result<Applied, ApplyError> {
        // RED stub
        let _ = (log, rt);
        Ok(Applied {
            changed: Vec::new(),
            restart_required: Vec::new(),
            budget: ThreadBudget {
                parallel: false,
                cpu_ceiling: NonZeroUsize::MIN,
                async_workers: NonZeroUsize::MIN,
            },
        })
    }

    /// Set or clear the in-memory `Debug1` log filter override.
    ///
    /// ```no_run
    /// # let app = ouro_runtime::AppInfo { name: "demo", version: "0.1.0", kind: ouro_runtime::AppKind::Test };
    /// # let rt = ouro_runtime::init(app).unwrap();
    /// rt.set_debug_filter(Some("debug"))?;
    /// rt.set_debug_filter(None)?;
    /// # Ok::<(), ouro_runtime::ApplyError>(())
    /// ```
    pub fn set_debug_filter(&self, filter: Option<&str>) -> Result<(), ApplyError> {
        // RED stub
        let _ = filter;
        Err(ApplyError::Reload {
            detail: "unimplemented".to_owned(),
            trace: Trace::capture(),
        })
    }

    /// Snapshot of events captured by the `AppKind::Test` in-memory sink.
    ///
    /// ```no_run
    /// # let app = ouro_runtime::AppInfo { name: "demo", version: "0.1.0", kind: ouro_runtime::AppKind::Test };
    /// # let rt = ouro_runtime::init(app).unwrap();
    /// let _events = rt.captured_events();
    /// ```
    #[must_use]
    pub fn captured_events(&self) -> Vec<CapturedEvent> {
        Vec::new()
    }

    /// Clear events captured by the `AppKind::Test` in-memory sink.
    ///
    /// ```no_run
    /// # let app = ouro_runtime::AppInfo { name: "demo", version: "0.1.0", kind: ouro_runtime::AppKind::Test };
    /// # let rt = ouro_runtime::init(app).unwrap();
    /// rt.clear_captured_events();
    /// ```
    pub fn clear_captured_events(&self) {}

    /// Shut down the runtime and any started executor within `runtime.shutdown_timeout_ms`.
    ///
    /// ```no_run
    /// # let app = ouro_runtime::AppInfo { name: "demo", version: "0.1.0", kind: ouro_runtime::AppKind::Test };
    /// # let rt = ouro_runtime::init(app).unwrap();
    /// let report = rt.shutdown();
    /// assert!(!report.timed_out);
    /// ```
    #[must_use]
    pub fn shutdown(self) -> ShutdownReport {
        ShutdownReport {
            timed_out: false,
            live_jobs: 0,
        }
    }
}
