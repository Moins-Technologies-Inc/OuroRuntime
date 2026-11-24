//! Error discipline (CORE-010): dev-build [`Trace`] capture and structured [`report`] helpers.

use std::fmt;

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
    inner: Option<Box<TraceInner>>,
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
        // RED stub: intentionally does not capture yet.
        Self {
            #[cfg(any(debug_assertions, feature = "error-trace"))]
            inner: None,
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
        #[cfg(any(debug_assertions, feature = "error-trace"))]
        {
            self.inner.is_some()
        }
        #[cfg(not(any(debug_assertions, feature = "error-trace")))]
        {
            false
        }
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
            self.inner.as_deref().map(|i| &i.span_trace)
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
            self.inner.as_deref().map(|i| &i.backtrace)
        }
        #[cfg(not(any(debug_assertions, feature = "error-trace")))]
        {
            None
        }
    }
}

impl fmt::Debug for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(any(debug_assertions, feature = "error-trace"))]
        if let Some(inner) = self.inner.as_deref() {
            let _ = (&inner.span_trace, &inner.backtrace);
        }
        f.write_str("<unimplemented>")
    }
}

impl fmt::Display for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<unimplemented>")
    }
}

impl std::error::Error for Trace {}

/// Emit one `ERROR` tracing event with `error`, the full `source()` `chain`, and (in dev builds)
/// the captured `trace`.
///
/// ```
/// let err = std::io::Error::other("example");
/// ouro_runtime::error::report(&err);
/// ```
pub fn report(err: &(dyn std::error::Error + 'static)) {
    let _ = err;
}

/// Emit one `WARN` tracing event with `error`, the full `source()` `chain`, and (in dev builds)
/// the captured `trace`.
///
/// ```
/// let err = std::io::Error::other("example");
/// ouro_runtime::error::report_warn(&err);
/// ```
pub fn report_warn(err: &(dyn std::error::Error + 'static)) {
    let _ = err;
}
