//! Process runtime (`ouro-runtime`, CORE-010): error discipline, tracing setup,
//! shared executor, bounded serial queues, and keyed coalescing queues.

#![forbid(unsafe_code)]
#![doc(test(attr(forbid(unsafe_code))))]

pub mod error;
mod errors;
mod redact;

pub use errors::{ApplyError, ExecError, InitError, JobError, RecvError, RunError};
pub use redact::Redacted;

/// Record a performance span under target `"ouro_perf"` at `DEBUG` level.
///
/// ```
/// let _span = ouro_runtime::perf_span!("demo.op", count = 1_u32);
/// ```
#[macro_export]
macro_rules! perf_span {
    ($($arg:tt)+) => {
        $crate::__private::tracing::debug_span!(target: "ouro_perf", $($arg)+)
    };
}

/// Re-exports for macro expansions. Not part of the public semver contract.
#[doc(hidden)]
pub mod __private {
    pub use tracing;
}
