//! Process runtime for OuroCore (`ouro-runtime`, CORE-010 rev 6.6 Slices 1a & 1b).
//!
//! Owns the single shared executor ([`Exec`]), tracing initialisation ([`init`], [`Runtime`]),
//! R10 reentrancy detection ([`on_async_worker`]), and shared error discipline ([`error`]).

#![forbid(unsafe_code)]
#![doc(test(attr(forbid(unsafe_code))))]

mod blocking_pool;
mod config;
pub mod error;
mod errors;
mod exec;
mod exec_shared;
mod exec_state;
mod job;
mod logging;
pub mod queue;
mod redacted;
mod runtime;
mod serial;
mod tls;

/// Tokio time types re-exported for code already inside [`Exec`] context (R13).
pub mod time {
    pub use tokio::time::error::Elapsed;
    pub use tokio::time::{Instant, MissedTickBehavior, Sleep, Timeout, timeout};
}

pub use config::{
    AnsiMode, FileSink, Format, Level, LogConfig, Rotation, RuntimeConfig, SinkKind, Sinks,
    SpanEvents, TargetMap,
};
pub use errors::{
    ApplyError, ExecError, InitError, InvalidFilterError, JobError, RecvError, ReloadError,
    RunError, SubscriberError,
};
#[doc(hidden)]
pub use exec::JobFuture;
pub use exec::{Exec, Job, ThreadBudget, ThreadInfo, exec, on_async_worker};
pub use redacted::Redacted;
pub use runtime::{AppInfo, AppKind, Applied, Runtime, ShutdownReport, init};
pub use serial::{Batch, SendError, Serial};

/// Create a `debug`-level tracing span on target `"ouro_perf"`.
///
/// ```
/// let span = ouro_runtime::perf_span!("ipc.call", dest = "demo");
/// let _enter = span.enter();
/// ```
#[macro_export]
macro_rules! perf_span {
    ($name:expr $(, $($fields:tt)*)?) => {
        ::tracing::debug_span!(target: "ouro_perf", $name $(, $($fields)*)?)
    };
}
