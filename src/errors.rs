//! Typed public error enums and opaque cause payloads (E227 / CORE-010 rev 6.6).

use core::fmt;
use std::error::Error;

use thiserror::Error;

use crate::error::Trace;
use crate::runtime::AppKind;

#[derive(Debug)]
enum SubscriberCause {
    TryInit(tracing_subscriber::util::TryInitError),
}

/// Opaque error payload for subscriber initialisation failures (`InitError::Subscriber`).
#[derive(Debug)]
pub struct SubscriberError {
    cause: SubscriberCause,
}

impl SubscriberError {
    pub(crate) fn try_init(err: tracing_subscriber::util::TryInitError) -> Self {
        Self {
            cause: SubscriberCause::TryInit(err),
        }
    }
}

impl fmt::Display for SubscriberError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.cause {
            SubscriberCause::TryInit(e) => write!(f, "failed to install tracing subscriber: {e}"),
        }
    }
}

impl Error for SubscriberError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match &self.cause {
            SubscriberCause::TryInit(e) => Some(e),
        }
    }
}

/// Opaque error payload for invalid log filter directives (`ApplyError::InvalidFilter`).
#[derive(Debug)]
pub struct InvalidFilterError {
    text: String,
    inner: Option<tracing_subscriber::filter::ParseError>,
}

impl InvalidFilterError {
    pub(crate) fn parse(
        text: impl Into<String>,
        err: tracing_subscriber::filter::ParseError,
    ) -> Self {
        Self {
            text: text.into(),
            inner: Some(err),
        }
    }

    pub(crate) fn invalid(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            inner: None,
        }
    }

    /// The malformed filter text that failed parsing or validation.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }
}

impl fmt::Display for InvalidFilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.inner {
            Some(e) => write!(f, "invalid log filter {:?}: {e}", self.text),
            None => write!(f, "invalid log filter {:?}", self.text),
        }
    }
}

impl Error for InvalidFilterError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.inner.as_ref().map(|e| e as &(dyn Error + 'static))
    }
}

/// Opaque error payload for tracing layer reload failures (`ApplyError::Reload`).
#[derive(Debug)]
pub struct ReloadError {
    inner: tracing_subscriber::reload::Error,
}

impl ReloadError {
    pub(crate) fn new(inner: tracing_subscriber::reload::Error) -> Self {
        Self { inner }
    }
}

impl fmt::Display for ReloadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "failed to reload tracing layer: {}", self.inner)
    }
}

impl Error for ReloadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.inner)
    }
}

/// Errors returned by a pre-thread hook passed to [`crate::main_init!`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum HookError {
    /// Hook failed with a diagnostic message.
    #[error("pre-thread hook {hook:?} failed: {message}")]
    Failed {
        /// Static hook identifier.
        hook: &'static str,
        /// Diagnostic message.
        message: String,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Hook encountered an underlying I/O error.
    #[error("pre-thread hook {hook:?} I/O error")]
    Io {
        /// Static hook identifier.
        hook: &'static str,
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
        /// Creation-site trace.
        trace: Trace,
    },
}

impl HookError {
    /// Construct a [`HookError::Failed`] with a captured dev trace.
    #[must_use]
    pub fn failed(hook: &'static str, message: impl Into<String>) -> Self {
        Self::Failed {
            hook,
            message: message.into(),
            trace: Trace::capture(),
        }
    }

    /// Construct a [`HookError::Io`] with a captured dev trace.
    #[must_use]
    pub fn io(hook: &'static str, source: std::io::Error) -> Self {
        Self::Io {
            hook,
            source,
            trace: Trace::capture(),
        }
    }

    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Failed { trace, .. } | Self::Io { trace, .. } => Some(trace),
        }
    }
}

/// Errors returned by [`crate::init`] and [`crate::main_init!`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum InitError {
    /// `init` was called more than once in the same process.
    #[error("ouro-runtime is already initialised")]
    AlreadyInitialised {
        /// Creation-site trace.
        trace: Trace,
    },
    /// Installing the tracing subscriber or log bridge failed.
    #[error("subscriber initialisation failed")]
    Subscriber {
        /// Opaque subscriber error payload.
        #[source]
        source: SubscriberError,
        /// Creation-site trace.
        trace: Trace,
    },
    /// `main_init!` was called with more than one thread active, or a hook spawned a thread.
    #[error("process is not single-threaded ({threads} threads active)")]
    NotSingleThreaded {
        /// Observed thread count from `/proc/self/stat`.
        threads: usize,
        /// Creation-site trace.
        trace: Trace,
    },
    /// A pre-thread hook still requested environment changes after self re-exec.
    #[error("pre-thread self re-exec loop detected")]
    ReexecLoop {
        /// Creation-site trace.
        trace: Trace,
    },
    /// Self re-exec via `/proc/self/exe` failed.
    #[error("pre-thread self re-exec failed")]
    ReexecFailed {
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
        /// Creation-site trace.
        trace: Trace,
    },
    /// A pre-thread hook returned an error.
    #[error("pre-thread hook failed")]
    Hook {
        /// Hook error payload.
        #[source]
        source: HookError,
        /// Creation-site trace.
        trace: Trace,
    },
}

impl InitError {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::AlreadyInitialised { trace }
            | Self::Subscriber { trace, .. }
            | Self::NotSingleThreaded { trace, .. }
            | Self::ReexecLoop { trace }
            | Self::ReexecFailed { trace, .. }
            | Self::Hook { trace, .. } => Some(trace),
        }
    }
}

/// Errors returned by [`crate::Runtime::apply`] and [`crate::Runtime::set_debug_filter`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ApplyError {
    /// A filter directive or target map entry was malformed.
    #[error("invalid log filter")]
    InvalidFilter {
        /// Opaque filter error payload.
        #[source]
        source: InvalidFilterError,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Reloading a live tracing layer failed.
    #[error("layer reload failed")]
    Reload {
        /// Opaque reload error payload.
        #[source]
        source: ReloadError,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Operation is forbidden for this [`AppKind`] (for example `SystemDaemon` debug filters).
    #[error("operation unsupported for app kind {kind:?}")]
    UnsupportedForKind {
        /// The active application kind.
        kind: AppKind,
        /// Creation-site trace.
        trace: Trace,
    },
}

impl ApplyError {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::InvalidFilter { trace, .. }
            | Self::Reload { trace, .. }
            | Self::UnsupportedForKind { trace, .. } => Some(trace),
        }
    }
}

/// Errors returned by [`crate::exec`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ExecError {
    /// `exec()` was called before [`crate::init`].
    #[error("ouro-runtime not initialised")]
    NotInitialised {
        /// Creation-site trace.
        trace: Trace,
    },
    /// Runtime shutdown has already begun or completed.
    #[error("ouro-runtime is shutting down")]
    ShuttingDown,
    /// Building the underlying Tokio runtime failed.
    #[error("failed to build executor runtime")]
    Build {
        /// Underlying OS/runtime I/O error.
        #[source]
        source: std::io::Error,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Spawning the `ouro-async` driver thread failed.
    #[error("failed to spawn executor thread")]
    Spawn {
        /// Underlying OS spawn error.
        #[source]
        source: std::io::Error,
        /// Creation-site trace.
        trace: Trace,
    },
}

impl ExecError {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::NotInitialised { trace }
            | Self::Build { trace, .. }
            | Self::Spawn { trace, .. } => Some(trace),
            Self::ShuttingDown => None,
        }
    }
}

impl From<ExecError> for std::io::Error {
    fn from(err: ExecError) -> Self {
        match err {
            ExecError::Build { source, .. } | ExecError::Spawn { source, .. } => source,
            other => std::io::Error::other(other),
        }
    }
}

/// Errors returned when awaiting or waiting on a [`crate::Job`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum JobError {
    /// The task or blocking job panicked.
    #[error("job {name:?} panicked")]
    Panicked {
        /// Static job name.
        name: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// The job was explicitly cancelled via [`crate::Job::abort`].
    #[error("job cancelled")]
    Cancelled,
    /// A synchronous wait was attempted on an async worker thread (R10).
    #[error("synchronous wait refused on an async worker thread (R10)")]
    Reentrant {
        /// Creation-site trace.
        trace: Trace,
    },
    /// `wait_timeout` elapsed before the job finished.
    #[error("job wait timed out")]
    Timeout,
    /// The runtime is shutting down and cancelled or refused the job.
    #[error("runtime shutting down")]
    ShuttingDown,
}

impl JobError {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Panicked { trace, .. } | Self::Reentrant { trace } => Some(trace),
            Self::Cancelled | Self::Timeout | Self::ShuttingDown => None,
        }
    }
}

/// Errors returned by [`crate::Exec::run`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RunError {
    /// The deadline elapsed before the future completed.
    #[error("run timed out")]
    Timeout,
    /// `Exec::run` was called on an async worker thread (R10).
    #[error("Exec::run refused on an async worker thread (R10)")]
    Reentrant {
        /// Creation-site trace.
        trace: Trace,
    },
    /// The spawned future panicked.
    #[error("run task {name:?} panicked")]
    Panicked {
        /// Static task name.
        name: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// The runtime is shutting down.
    #[error("runtime shutting down")]
    ShuttingDown,
    /// An I/O failure occurred.
    #[error("runtime I/O error")]
    Io {
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
        /// Creation-site trace.
        trace: Trace,
    },
}

impl RunError {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Reentrant { trace } | Self::Panicked { trace, .. } | Self::Io { trace, .. } => {
                Some(trace)
            }
            Self::Timeout | Self::ShuttingDown => None,
        }
    }
}

/// Errors returned by synchronous channel and queue receives ([`crate::chan`] and
/// [`crate::queue::Coalescing`]).
///
/// ```
/// use ouro_runtime::RecvError;
///
/// let err = RecvError::Closed;
/// assert_eq!(err.to_string(), "channel or queue closed");
/// ```
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RecvError {
    /// All senders or producers were dropped and no items remain.
    #[error("channel or queue closed")]
    Closed,
    /// The receive deadline elapsed before an item arrived.
    #[error("receive timed out")]
    Timeout,
    /// A synchronous receive was attempted on an async worker thread (R10).
    #[error("synchronous receive refused on an async worker thread (R10)")]
    Reentrant {
        /// Creation-site trace.
        trace: Trace,
    },
}

impl RecvError {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Reentrant { trace } => Some(trace),
            Self::Closed | Self::Timeout => None,
        }
    }
}

/// Errors returned by [`crate::relaunch`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RelaunchError {
    /// Re-executing `/proc/self/exe` failed.
    #[error("relaunch exec failed")]
    Exec {
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
        /// Creation-site trace.
        trace: Trace,
    },
}

impl RelaunchError {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Exec { trace, .. } => Some(trace),
        }
    }
}

/// Errors returned by [`crate::gpu_faults::record`] and [`crate::gpu_faults::status`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum FaultError {
    /// The user runtime directory environment variable is unset or empty.
    #[error("user runtime directory is not set")]
    MissingRuntimeDir {
        /// Creation-site trace.
        trace: Trace,
    },
    /// Application name cannot be used as a fault counter filename.
    #[error("invalid application name {name:?} for GPU-fault counter")]
    InvalidAppName {
        /// Invalid application name.
        name: String,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Fault counter path has unsafe permissions.
    #[error("GPU-fault counter path {} has unsafe mode {mode:#o}", path.display())]
    Permission {
        /// Path to the offending file or directory.
        path: std::path::PathBuf,
        /// Observed permission bits.
        mode: u32,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Fault counter file or directory is owned by another user.
    #[error("GPU-fault counter path {} owned by uid {owner_uid} (expected {expected_uid})", path.display())]
    Ownership {
        /// Path to the offending file or directory.
        path: std::path::PathBuf,
        /// Observed owner uid.
        owner_uid: u32,
        /// Expected effective uid.
        expected_uid: u32,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Fault counter file is corrupt or not a regular file.
    #[error("GPU-fault counter file {} is corrupt: {reason}", path.display())]
    Corrupt {
        /// Path to the offending file.
        path: std::path::PathBuf,
        /// Short corruption reason.
        reason: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Underlying filesystem I/O error.
    #[error("GPU-fault counter I/O error on {}", path.display())]
    Io {
        /// Path involved in the I/O operation.
        path: std::path::PathBuf,
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
        /// Creation-site trace.
        trace: Trace,
    },
}

impl FaultError {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::MissingRuntimeDir { trace }
            | Self::InvalidAppName { trace, .. }
            | Self::Permission { trace, .. }
            | Self::Ownership { trace, .. }
            | Self::Corrupt { trace, .. }
            | Self::Io { trace, .. } => Some(trace),
        }
    }
}
