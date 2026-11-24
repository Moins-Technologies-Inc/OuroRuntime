//! Typed error enums for `ouro-runtime` (CORE-010 error discipline; invariant I2).

use std::fmt;
use std::io;

use thiserror::Error;

use crate::error::Trace;

/// Errors returned by `init` (and process bootstrap).
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum InitError {
    /// `init` was called more than once in the same process.
    #[error("ouro-runtime already initialised")]
    AlreadyInitialised {
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// Installing the global tracing subscriber (and `log` compatibility bridge) failed.
    #[error("failed to install tracing subscriber: {source}")]
    Subscriber {
        /// Underlying subscriber initialisation error.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
        /// Dev-build capture trace.
        trace: Trace,
    },
}

impl InitError {
    #[must_use]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::AlreadyInitialised { trace } | Self::Subscriber { trace, .. } => Some(trace),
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
    #[must_use]
    pub(crate) fn trace(&self) -> Option<&Trace> {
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
    #[must_use]
    pub(crate) fn trace(&self) -> Option<&Trace> {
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
    #[must_use]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Reentrant { trace } | Self::Panicked { trace } | Self::Io { trace, .. } => {
                Some(trace)
            }
            Self::Timeout | Self::Cancelled | Self::ShuttingDown => None,
        }
    }
}

/// Errors returned by `Runtime::apply` and `Runtime::set_debug_filter`.
#[derive(Debug)]
#[non_exhaustive]
pub enum ApplyError {
    /// A filter directive string could not be parsed (empty or syntax error).
    InvalidFilter {
        /// The rejected filter text.
        text: String,
        /// Underlying parser error (`None` when the filter string was empty).
        source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// Reloading the subscriber layer handle failed.
    Reload {
        /// Underlying reload handle error.
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
        /// Dev-build capture trace.
        trace: Trace,
    },
    /// Operation is forbidden for this `AppKind` (for example `Debug1` on `SystemDaemon`).
    UnsupportedForKind {
        /// Application kind label.
        kind: &'static str,
        /// Dev-build capture trace.
        trace: Trace,
    },
}

impl fmt::Display for ApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFilter {
                text,
                source: Some(source),
                ..
            } => write!(f, "invalid log filter `{text}`: {source}"),
            Self::InvalidFilter {
                text, source: None, ..
            } => write!(
                f,
                "invalid log filter `{text}`: filter string must not be empty"
            ),
            Self::Reload { source, .. } => write!(f, "failed to reload log subscriber: {source}"),
            Self::UnsupportedForKind { kind, .. } => {
                write!(f, "operation unsupported for application kind `{kind}`")
            }
        }
    }
}

impl std::error::Error for ApplyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidFilter { source, .. } => source
                .as_deref()
                .map(|e| e as &(dyn std::error::Error + 'static)),
            Self::Reload { source, .. } => Some(&**source),
            Self::UnsupportedForKind { .. } => None,
        }
    }
}

impl ApplyError {
    #[must_use]
    pub(crate) fn trace(&self) -> Option<&Trace> {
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
    #[must_use]
    pub(crate) fn trace(&self) -> Option<&Trace> {
        match self {
            Self::Reentrant { trace } => Some(trace),
            Self::Closed | Self::Timeout => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::ExecError;
    use crate::error::Trace;

    #[test]
    fn exec_error_into_io_error_preserves_kinds_for_all_variants() {
        let e1: io::Error = ExecError::NotInitialised {
            trace: Trace::capture(),
        }
        .into();
        assert_eq!(e1.kind(), io::ErrorKind::NotConnected);

        let e2: io::Error = ExecError::ShuttingDown.into();
        assert_eq!(e2.kind(), io::ErrorKind::BrokenPipe);

        let e3: io::Error = ExecError::Build {
            source: io::Error::new(io::ErrorKind::PermissionDenied, "denied"),
            trace: Trace::capture(),
        }
        .into();
        assert_eq!(e3.kind(), io::ErrorKind::PermissionDenied);

        let e4: io::Error = ExecError::Spawn {
            role: "ouro-async",
            source: io::Error::new(io::ErrorKind::OutOfMemory, "oom"),
            trace: Trace::capture(),
        }
        .into();
        assert_eq!(e4.kind(), io::ErrorKind::OutOfMemory);
    }
}
