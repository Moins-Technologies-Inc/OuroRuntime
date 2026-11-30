//! Process runtime for OuroCore (`ouro-runtime`, CORE-010 rev 6.6).
//!
//! Owns the single shared executor ([`Exec`]), tracing initialisation ([`init`], [`Runtime`]),
//! R10 reentrancy detection ([`on_async_worker`]), bounded [`Serial`] and [`queue::Coalescing`],
//! timers, channels, Linux fd readiness, dedicated threads, CPU jobs, and shared error discipline
//! ([`error`]).

#![forbid(unsafe_code)]
#![doc(test(attr(forbid(unsafe_code))))]

mod blocking_pool;
pub mod chan;
mod config;
mod cpu;
mod cpu_queue;
mod dedicated;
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
mod timers;
mod tls;
#[cfg(target_os = "linux")]
mod watch_fd;

/// Tokio time types re-exported for code already inside [`Exec`] context (R13).
pub mod time {
    pub use tokio::time::error::Elapsed;
    pub use tokio::time::{Instant, MissedTickBehavior, Sleep, Timeout, timeout};
}

pub use config::{
    AnsiMode, FileSink, Format, Level, LogConfig, Rotation, RuntimeConfig, SinkKind, Sinks,
    SpanEvents, TargetMap,
};
pub use dedicated::{Dedicated, DedicatedCtx};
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
pub use timers::{Deadline, Interval, Timer};
#[cfg(target_os = "linux")]
pub use watch_fd::{FdWatch, FdWatchStream, Interest, Ready};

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
