//! Error discipline (CORE-010): dev-build [`Trace`] capture and structured [`report`] helpers.

use std::fmt;

use crate::{ApplyError, ExecError, InitError, JobError, RecvError, RunError};

/// Dev-build error trace carrying a captured backtrace and tracing span trace.
///
/// In release builds without the `error-trace` feature, `Trace` is zero-sized and
/// [`Trace::capture`] is a no-op.
///
/// ```
/// let trace = ouro_runtime::error::Trace::capture();
/// let _ = format!("{trace}");
/// ```
pub struct Trace {
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    inner: Box<TraceInner>,
}

#[cfg(any(debug_assertions, feature = "error-trace"))]
struct TraceInner {
    backtrace: std::backtrace::Backtrace,
    span_trace: tracing_error::SpanTrace,
}

impl Trace {
    /// Capture the current backtrace and tracing span trace in dev builds
    /// (or when the `error-trace` feature is enabled).
    ///
    /// ```
    /// let trace = ouro_runtime::error::Trace::capture();
    /// let _ = trace.is_captured();
    /// ```
    #[must_use]
    #[inline(always)]
    pub fn capture() -> Self {
        Self {
            #[cfg(any(debug_assertions, feature = "error-trace"))]
            inner: Box::new(TraceInner {
                backtrace: std::backtrace::Backtrace::force_capture(),
                span_trace: tracing_error::SpanTrace::capture(),
            }),
        }
    }

    /// Whether this trace holds a captured backtrace and span trace.
    ///
    /// ```
    /// let trace = ouro_runtime::error::Trace::capture();
    /// let _ = trace.is_captured();
    /// ```
    #[must_use]
    pub fn is_captured(&self) -> bool {
        cfg!(any(debug_assertions, feature = "error-trace"))
    }

    /// The captured tracing span trace, when present.
    ///
    /// ```
    /// let trace = ouro_runtime::error::Trace::capture();
    /// let _ = trace.span_trace();
    /// ```
    #[must_use]
    pub fn span_trace(&self) -> Option<&tracing_error::SpanTrace> {
        #[cfg(any(debug_assertions, feature = "error-trace"))]
        {
            Some(&self.inner.span_trace)
        }
        #[cfg(not(any(debug_assertions, feature = "error-trace")))]
        {
            None
        }
    }

    /// The captured backtrace, when present.
    ///
    /// ```
    /// let trace = ouro_runtime::error::Trace::capture();
    /// let _ = trace.backtrace();
    /// ```
    #[must_use]
    pub fn backtrace(&self) -> Option<&std::backtrace::Backtrace> {
        #[cfg(any(debug_assertions, feature = "error-trace"))]
        {
            Some(&self.inner.backtrace)
        }
        #[cfg(not(any(debug_assertions, feature = "error-trace")))]
        {
            None
        }
    }

    #[cfg(any(debug_assertions, feature = "error-trace"))]
    fn fmt_captured(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.inner.span_trace.status() == tracing_error::SpanTraceStatus::CAPTURED {
            writeln!(f, "span trace:\n{}", self.inner.span_trace)?;
        }
        write!(f, "backtrace:\n{}", self.inner.backtrace)
    }
}

impl fmt::Debug for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(any(debug_assertions, feature = "error-trace"))]
        {
            self.fmt_captured(f)
        }
        #[cfg(not(any(debug_assertions, feature = "error-trace")))]
        {
            f.write_str("<disabled>")
        }
    }
}

impl fmt::Display for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(any(debug_assertions, feature = "error-trace"))]
        {
            self.fmt_captured(f)
        }
        #[cfg(not(any(debug_assertions, feature = "error-trace")))]
        {
            let _ = f;
            Ok(())
        }
    }
}

impl std::error::Error for Trace {}

/// Collect the human-readable `source()` chain and locate the first embedded [`Trace`].
fn inspect_chain<'a>(err: &'a (dyn std::error::Error + 'static)) -> (String, Option<&'a Trace>) {
    let mut chain = String::new();
    let mut trace = None;
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);

    while let Some(node) = current {
        if let Some(direct_trace) = node.downcast_ref::<Trace>() {
            if trace.is_none() {
                trace = Some(direct_trace);
            }
            current = node.source();
            continue;
        }
        if trace.is_none() {
            trace = extract_known_trace(node);
        }
        if !chain.is_empty() {
            chain.push_str(": ");
        }
        chain.push_str(&node.to_string());
        current = node.source();
    }

    (chain, trace)
}

fn extract_known_trace<'a>(node: &'a (dyn std::error::Error + 'static)) -> Option<&'a Trace> {
    if let Some(e) = node.downcast_ref::<InitError>() {
        return e.trace();
    }
    if let Some(e) = node.downcast_ref::<ExecError>() {
        return e.trace();
    }
    if let Some(e) = node.downcast_ref::<JobError>() {
        return e.trace();
    }
    if let Some(e) = node.downcast_ref::<RunError>() {
        return e.trace();
    }
    if let Some(e) = node.downcast_ref::<ApplyError>() {
        return e.trace();
    }
    if let Some(e) = node.downcast_ref::<RecvError>() {
        return e.trace();
    }
    None
}

/// Emit one `ERROR` tracing event with `error`, the full `source()` `chain`, and (in dev builds)
/// the captured `trace`.
///
/// ```
/// let err = std::io::Error::other("example");
/// ouro_runtime::error::report(&err);
/// ```
pub fn report(err: &(dyn std::error::Error + 'static)) {
    let (chain, trace) = inspect_chain(err);
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    if let Some(trace) = trace {
        tracing::error!(error = %err, chain = %chain, trace = %trace, "error reported");
        return;
    }
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    let _ = trace;
    tracing::error!(error = %err, chain = %chain, "error reported");
}

/// Emit one `WARN` tracing event with `error`, the full `source()` `chain`, and (in dev builds)
/// the captured `trace`.
///
/// ```
/// let err = std::io::Error::other("example");
/// ouro_runtime::error::report_warn(&err);
/// ```
pub fn report_warn(err: &(dyn std::error::Error + 'static)) {
    let (chain, trace) = inspect_chain(err);
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    if let Some(trace) = trace {
        tracing::warn!(error = %err, chain = %chain, trace = %trace, "error reported");
        return;
    }
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    let _ = trace;
    tracing::warn!(error = %err, chain = %chain, "error reported");
}
