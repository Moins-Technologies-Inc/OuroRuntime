//! Typed error enums for `ouro-runtime` (CORE-010 error discipline).

use std::io;

use thiserror::Error;

use crate::error::Trace;

/// Errors returned by [`crate::init`] (and process bootstrap).
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum InitError {
    /// `init` was called more than once in the same process.
    #[error("ouro-runtime already initialised")]
    AlreadyInitialised {
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// Installing the global tracing subscriber failed.
    #[error("failed to install tracing subscriber: {detail}")]
    Subscriber {
        /// Diagnostic detail.
        detail: String,
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// Installing the `log` compatibility bridge failed.
    #[error("failed to install log bridge: {detail}")]
    LogBridge {
        /// Diagnostic detail.
        detail: String,
        /// Dev-build capture trace.
        trace: Trace,
    },
}

impl InitError {
    /// Return the captured trace when this variant carries one.
    ///
    /// ```
    /// let err = ouro_runtime::InitError::AlreadyInitialised {
    ///     trace: ouro_runtime::error::Trace::capture(),
    /// };
    /// assert!(err.trace().is_some());
    /// ```
    #[must_use]
    pub fn trace(&self) -> Option<&Trace> {
        match self {
            Self::AlreadyInitialised { trace }
            | Self::Subscriber { trace, .. }
            | Self::LogBridge { trace, .. } => Some(trace),
        }
    }
}

/// Errors returned by `exec()`.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ExecError {
    /// `exec()` was called before `init()`.
    #[error("ouro-runtime not initialised")]
    NotInitialised {
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// `Runtime::shutdown` has already started.
    #[error("ouro-runtime is shutting down")]
    ShuttingDown,
    /// Building the tokio runtime failed.
    #[error("failed to build tokio runtime: {source}")]
    Build {
        /// Underlying I/O error.
        #[source]
        source: io::Error,
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// Spawning a runtime thread failed.
    #[error("failed to spawn {role} thread: {source}")]
    Spawn {
        /// Role of the thread that failed to start.
        role: &'static str,
        /// Underlying I/O error.
        #[source]
        source: io::Error,
        /// Dev-build capture trace.
        trace: Trace,
    },
}

impl ExecError {
    /// Return the captured trace when this variant is a failure.
    ///
    /// ```
    /// assert!(ouro_runtime::ExecError::ShuttingDown.trace().is_none());
    /// ```
    #[must_use]
    pub fn trace(&self) -> Option<&Trace> {
        match self {
            Self::NotInitialised { trace }
            | Self::Build { trace, .. }
            | Self::Spawn { trace, .. } => Some(trace),
            Self::ShuttingDown => None,
        }
    }
}

impl From<ExecError> for io::Error {
    fn from(err: ExecError) -> Self {
        let kind = match &err {
            ExecError::NotInitialised { .. } => io::ErrorKind::NotConnected,
            ExecError::ShuttingDown => io::ErrorKind::BrokenPipe,
            ExecError::Build { source, .. } | ExecError::Spawn { source, .. } => source.kind(),
        };
        io::Error::new(kind, err)
    }
}

/// Errors returned by `Job::wait`, `Job::wait_timeout`, or awaiting a `Job`.
#[derive(Debug, Error)]
pub enum JobError {
    /// The task or blocking job panicked.
    #[error("job `{name}` panicked")]
    Panicked {
        /// Static name of the job.
        name: &'static str,
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// The job was cancelled via `Job::abort`.
    #[error("job cancelled")]
    Cancelled,
    /// Synchronous wait attempted on an async worker thread (ruling R10).
    #[error("blocking wait attempted on an async worker thread")]
    Reentrant {
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// `Job::wait_timeout` elapsed before the job finished.
    #[error("job timed out")]
    Timeout,
    /// The runtime is shutting down.
    #[error("ouro-runtime is shutting down")]
    ShuttingDown,
}

impl JobError {
    /// Return the captured trace when this variant is a failure.
    ///
    /// ```
    /// assert!(ouro_runtime::JobError::Timeout.trace().is_none());
    /// ```
    #[must_use]
    pub fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Panicked { trace, .. } | Self::Reentrant { trace } => Some(trace),
            Self::Cancelled | Self::Timeout | Self::ShuttingDown => None,
        }
    }
}

/// Errors returned by `Exec::run` and `FdWatch`.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RunError {
    /// Synchronous bridge attempted on an async worker thread (ruling R10).
    #[error("blocking run attempted on an async worker thread")]
    Reentrant {
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// The future did not finish before the deadline.
    #[error("operation timed out")]
    Timeout,
    /// The spawned future panicked.
    #[error("operation panicked")]
    Panicked {
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// The spawned future was cancelled.
    #[error("operation cancelled")]
    Cancelled,
    /// The runtime is shutting down.
    #[error("ouro-runtime is shutting down")]
    ShuttingDown,
    /// Underlying I/O error.
    #[error("I/O error: {source}")]
    Io {
        /// Underlying I/O error.
        #[source]
        source: io::Error,
        /// Dev-build capture trace.
        trace: Trace,
    },
}

impl RunError {
    /// Return the captured trace when this variant is a failure.
    ///
    /// ```
    /// assert!(ouro_runtime::RunError::Timeout.trace().is_none());
    /// ```
    #[must_use]
    pub fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Reentrant { trace } | Self::Panicked { trace } | Self::Io { trace, .. } => {
                Some(trace)
            }
            Self::Timeout | Self::Cancelled | Self::ShuttingDown => None,
        }
    }
}

/// Errors returned by `Runtime::apply` and `Runtime::set_debug_filter`.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ApplyError {
    /// A filter directive string could not be parsed.
    #[error("invalid log filter `{text}`: {detail}")]
    InvalidFilter {
        /// The rejected filter text.
        text: String,
        /// Parser error detail.
        detail: String,
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// Reloading the subscriber filter handle failed.
    #[error("failed to reload log filter: {detail}")]
    Reload {
        /// Reload handle error detail.
        detail: String,
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// Operation is forbidden for this `AppKind` (for example `Debug1` on `SystemDaemon`).
    #[error("operation unsupported for application kind `{kind}`")]
    UnsupportedForKind {
        /// Application kind label.
        kind: &'static str,
        /// Dev-build capture trace.
        trace: Trace,
    },
}

impl ApplyError {
    /// Return the captured trace when this variant is a failure.
    ///
    /// ```
    /// let err = ouro_runtime::ApplyError::Reload {
    ///     detail: "gone".to_owned(),
    ///     trace: ouro_runtime::error::Trace::capture(),
    /// };
    /// assert!(err.trace().is_some());
    /// ```
    #[must_use]
    pub fn trace(&self) -> Option<&Trace> {
        match self {
            Self::InvalidFilter { trace, .. }
            | Self::Reload { trace, .. }
            | Self::UnsupportedForKind { trace, .. } => Some(trace),
        }
    }
}

/// Errors returned by blocking receive operations (`queue::Coalescing::recv`, `recv_timeout`).
#[derive(Debug, Error)]
pub enum RecvError {
    /// Blocking receive attempted on an async worker thread (ruling R10).
    #[error("blocking receive attempted on an async worker thread")]
    Reentrant {
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// Every producer has been dropped and no items remain.
    #[error("all producers dropped")]
    Closed,
    /// `recv_timeout` elapsed before an item arrived.
    #[error("receive timed out")]
    Timeout,
}

impl RecvError {
    /// Return the captured trace when this variant is a failure.
    ///
    /// ```
    /// assert!(ouro_runtime::RecvError::Closed.trace().is_none());
    /// ```
    #[must_use]
    pub fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Reentrant { trace } => Some(trace),
            Self::Closed | Self::Timeout => None,
        }
    }
}
