//! Process runtime (`ouro-runtime`, CORE-010): error discipline, tracing setup,
//! shared executor, bounded serial queues, and keyed coalescing queues.

#![forbid(unsafe_code)]
#![doc(test(attr(forbid(unsafe_code))))]

pub mod config;
pub mod error;
mod errors;
mod exec;
mod init;
mod job;
pub mod log_setup;
pub mod queue;
mod redact;
mod reentrancy;
mod serial;
mod sync_util;

pub use config::{
    AnsiMode, BudgetWarning, FileSink, Format, Level, LogConfig, Rotation, RuntimeConfig, Sink,
    Sinks, SpanEvents, TargetMap, ThreadBudget, derive_thread_budget,
};
pub use errors::{ApplyError, ExecError, InitError, JobError, RecvError, RunError};
pub use exec::{Exec, ThreadInfo, exec};
pub use init::{AppInfo, AppKind, Applied, Runtime, ShutdownReport, init};
pub use job::{Job, JobFuture};
pub use log_setup::CapturedEvent;
pub use redact::Redacted;
pub use reentrancy::on_async_worker;
pub use serial::{Batch, SendError, Serial};

/// Tokio time primitives for code already executing inside `Exec` context (ruling R13).
pub mod time {
    pub use tokio::time::error::Elapsed;
    pub use tokio::time::{Instant, MissedTickBehavior, Sleep, Timeout, timeout};
}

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
