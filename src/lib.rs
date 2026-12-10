//! Process runtime for OuroCore (`ouro-runtime`, CORE-010 rev 6.6).
//!
//! Owns the single shared executor ([`Exec`]), tracing initialisation ([`init`], [`Runtime`]),
//! R10 reentrancy detection ([`on_async_worker`]), bounded [`Serial`] and [`queue::Coalescing`],
//! timers, channels, Linux fd readiness, dedicated threads, CPU jobs, pre-thread hooks
//! ([`main_init!`]), child process spawning ([`Exec::spawn_process`]), restart/relaunch helpers,
//! GPU-fault tracking ([`gpu_faults`]), and shared error discipline ([`error`]).

#![forbid(unsafe_code)]
#![doc(test(attr(forbid(unsafe_code))))]

mod blocking_pool;
pub mod chan;
pub mod child_env;
mod config;
mod cpu;
mod cpu_queue;
mod dedicated;
pub mod error;
mod errors;
mod exec;
mod exec_shared;
mod exec_state;
#[cfg(feature = "file-sink")]
mod file_sink;
#[cfg(target_os = "linux")]
pub mod gpu_faults;
mod init_env;
mod job;
#[cfg(target_os = "linux")]
mod log_linux;
mod logging;
mod multicore;
#[cfg(target_os = "linux")]
mod pre_thread;
#[cfg(target_os = "linux")]
mod process;
pub mod queue;
mod redacted;
#[cfg(target_os = "linux")]
mod relaunch;
mod restart;
mod runtime;
mod serial;
mod timers;
#[cfg(feature = "timing")]
mod timing;
mod tls;
#[cfg(target_os = "linux")]
mod watch_fd;

/// Tokio time types re-exported for code already inside [`Exec`] context (R13).
pub mod time {
    pub use tokio::time::error::Elapsed;
    pub use tokio::time::{Instant, MissedTickBehavior, Sleep, Timeout, timeout};
}

/// Internal runtime helpers used by macro expansions; not part of the semver contract.
#[doc(hidden)]
pub mod __private {
    #[cfg(feature = "file-sink")]
    pub use crate::file_sink::{
        FileFlushHandle, build_file_sink_layer, register_process_file_flush,
    };
    #[cfg(target_os = "linux")]
    pub use crate::log_linux::{JournaldSocketLayer, journald_layer_for_socket};
    #[cfg(feature = "multicore")]
    pub use crate::multicore::set_worker_park_delay_ms;
    #[cfg(target_os = "linux")]
    pub use crate::pre_thread::run_pre_thread_hooks;
}

pub use config::{
    AnsiMode, FileSink, Format, Level, LogConfig, Rotation, RuntimeConfig, SinkKind, Sinks,
    SpanEvents, TargetMap,
};
pub use dedicated::{Dedicated, DedicatedCtx};
pub use errors::{
    ApplyError, ExecError, FaultError, HookError, InitError, InvalidFilterError, JobError,
    RecvError, RelaunchError, ReloadError, RunError, SubscriberError,
};
#[doc(hidden)]
pub use exec::JobFuture;
pub use exec::{Exec, Job, ThreadBudget, ThreadInfo, exec, on_async_worker};
#[cfg(target_os = "linux")]
pub use pre_thread::{HookNote, HookOutput, PreThreadCtx, PreThreadHook};
#[cfg(target_os = "linux")]
pub use process::{FdMap, ProcessSpec, Signal};
pub use redacted::Redacted;
#[cfg(target_os = "linux")]
pub use relaunch::relaunch;
pub use restart::{exit_config_error, exit_for_restart};
pub use runtime::{AppInfo, AppKind, Applied, Runtime, ShutdownReport, init};
pub use serial::{Batch, SendError, Serial};
pub use timers::{Deadline, Interval, Timer};
#[cfg(feature = "timing")]
pub use timing::{SpanTiming, TimingLayer};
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

/// First statement of every Ouro binary `main`: runs pre-thread hooks before any thread exists,
/// performs at most one PID-scoped safe self re-exec if desired environment variables differ, and
/// calls [`init`].
///
/// ```no_run
/// # #[cfg(target_os = "linux")]
/// # {
/// use ouro_runtime::{AppKind, main_init};
///
/// let rt = main_init!(AppKind::Cli).expect("init");
/// let _ = rt.shutdown();
/// # }
/// ```
#[cfg(target_os = "linux")]
#[macro_export]
macro_rules! main_init {
    ($kind:expr $(,)?) => {
        $crate::__private::run_pre_thread_hooks(
            $crate::AppInfo {
                name: ::core::env!("CARGO_PKG_NAME"),
                version: ::core::env!("CARGO_PKG_VERSION"),
                kind: $kind,
            },
            &[],
        )
    };
    ($kind:expr, pre_thread = [$($hook:path),* $(,)?] $(,)?) => {
        $crate::__private::run_pre_thread_hooks(
            $crate::AppInfo {
                name: ::core::env!("CARGO_PKG_NAME"),
                version: ::core::env!("CARGO_PKG_VERSION"),
                kind: $kind,
            },
            &[$($hook),*],
        )
    };
}
