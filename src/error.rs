//! Shared error discipline: dev-build [`Trace`] capture and structured [`report`]/[`report_warn`].

use core::fmt;
use std::error::Error;

#[cfg(any(debug_assertions, feature = "error-trace"))]
use crate::errors::{
    ApplyError, ExecError, FaultError, HookError, InitError, JobError, RecvError, RelaunchError,
    RunError,
};
use crate::tls::RuntimeLogGuard;
#[cfg(not(any(debug_assertions, feature = "error-trace")))]
use tracing_error as _;

#[cfg(any(debug_assertions, feature = "error-trace"))]
struct TraceInner {
    backtrace: std::backtrace::Backtrace,
    span_trace: tracing_error::SpanTrace,
}

/// Creation-site call stack and span trace captured in debug builds (or with `feature = "error-trace"`).
///
/// In release builds without `error-trace`, `Trace` is a zero-sized type and [`Trace::capture`]
/// is a no-op.
///
/// ```
/// use ouro_runtime::error::Trace;
///
/// let _trace = Trace::capture();
/// ```
pub struct Trace {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    inner: Box<TraceInner>,
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    _priv: (),
}

impl Trace {
    /// Capture the current backtrace and tracing span trace (no-op in release builds).
    #[must_use]
    pub fn capture() -> Self {
        #[cfg(any(debug_assertions, feature = "error-trace"))]
        {
            Self {
                inner: Box::new(TraceInner {
                    backtrace: std::backtrace::Backtrace::force_capture(),
                    span_trace: tracing_error::SpanTrace::capture(),
                }),
            }
        }
        #[cfg(not(any(debug_assertions, feature = "error-trace")))]
        {
            Self { _priv: () }
        }
    }

    #[cfg(any(debug_assertions, feature = "error-trace"))]
    pub(crate) fn format_details(&self) -> String {
        format!(
            "span trace:\n{}\nbacktrace:\n{}",
            self.inner.span_trace, self.inner.backtrace
        )
    }
}

impl fmt::Debug for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(any(debug_assertions, feature = "error-trace"))]
        {
            f.debug_struct("Trace")
                .field("span_trace", &self.inner.span_trace)
                .field("backtrace", &self.inner.backtrace)
                .finish()
        }
        #[cfg(not(any(debug_assertions, feature = "error-trace")))]
        {
            f.write_str("Trace(<omitted>)")
        }
    }
}

fn format_chain(err: &(dyn Error + 'static)) -> String {
    let mut chain = err.to_string();
    let mut cur = err.source();
    while let Some(src) = cur {
        chain.push_str(": ");
        chain.push_str(&src.to_string());
        cur = src.source();
    }
    chain
}

#[cfg(any(debug_assertions, feature = "error-trace"))]
fn extract_trace<'a>(err: &'a (dyn Error + 'static)) -> Option<&'a Trace> {
    let mut cur: Option<&(dyn Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if let Some(v) = e.downcast_ref::<InitError>()
            && let Some(t) = v.trace()
        {
            return Some(t);
        }
        if let Some(v) = e.downcast_ref::<ApplyError>()
            && let Some(t) = v.trace()
        {
            return Some(t);
        }
        if let Some(v) = e.downcast_ref::<ExecError>()
            && let Some(t) = v.trace()
        {
            return Some(t);
        }
        if let Some(v) = e.downcast_ref::<JobError>()
            && let Some(t) = v.trace()
        {
            return Some(t);
        }
        if let Some(v) = e.downcast_ref::<RunError>()
            && let Some(t) = v.trace()
        {
            return Some(t);
        }
        if let Some(v) = e.downcast_ref::<RecvError>()
            && let Some(t) = v.trace()
        {
            return Some(t);
        }
        if let Some(v) = e.downcast_ref::<HookError>()
            && let Some(t) = v.trace()
        {
            return Some(t);
        }
        if let Some(v) = e.downcast_ref::<RelaunchError>()
            && let Some(t) = v.trace()
        {
            return Some(t);
        }
        if let Some(v) = e.downcast_ref::<FaultError>()
            && let Some(t) = v.trace()
        {
            return Some(t);
        }
        cur = e.source();
    }
    None
}

/// Emit one structured `error` event with the full `source()` chain and (in dev builds) the trace.
///
/// ```
/// use ouro_runtime::error;
///
/// let err = std::io::Error::other("example failure");
/// error::report(&err);
/// ```
pub fn report(err: &(dyn Error + 'static)) {
    let Some(_log_guard) = RuntimeLogGuard::try_enter() else {
        return;
    };
    let chain = format_chain(err);
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    {
        if let Some(trace) = extract_trace(err) {
            let details = trace.format_details();
            tracing::error!(error = %err, chain = %chain, trace = %details, "error reported");
            return;
        }
    }
    tracing::error!(error = %err, chain = %chain, "error reported");
}

/// Emit one structured `warn` event with the full `source()` chain and (in dev builds) the trace.
///
/// ```
/// use ouro_runtime::error;
///
/// let err = std::io::Error::other("example warning");
/// error::report_warn(&err);
/// ```
pub fn report_warn(err: &(dyn Error + 'static)) {
    let Some(_log_guard) = RuntimeLogGuard::try_enter() else {
        return;
    };
    let chain = format_chain(err);
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    {
        if let Some(trace) = extract_trace(err) {
            let details = trace.format_details();
            tracing::warn!(error = %err, chain = %chain, trace = %details, "warning reported");
            return;
        }
    }
    tracing::warn!(error = %err, chain = %chain, "warning reported");
}
