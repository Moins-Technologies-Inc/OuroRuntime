//! Typed `[log]` and `[runtime]` configuration sections declared via `ouro_config::section!`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Verbosity level for `[log]` configuration.
///
/// ```
/// use ouro_runtime::Level;
///
/// let lvl = Level::default_for_build();
/// assert!(matches!(lvl, Level::Debug | Level::Info));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    /// Error events only.
    Error,
    /// Warnings and errors.
    Warn,
    /// Informational events and above.
    Info,
    /// Debug events and above.
    Debug,
    /// All events including trace.
    Trace,
}

impl Level {
    /// Default verbosity: `Debug` in debug builds, `Info` in release builds (A12).
    #[must_use]
    pub const fn default_for_build() -> Self {
        #[cfg(debug_assertions)]
        {
            Self::Debug
        }
        #[cfg(not(debug_assertions))]
        {
            Self::Info
        }
    }

    pub(crate) const fn as_tracing(self) -> tracing::level_filters::LevelFilter {
        match self {
            Self::Error => tracing::level_filters::LevelFilter::ERROR,
            Self::Warn => tracing::level_filters::LevelFilter::WARN,
            Self::Info => tracing::level_filters::LevelFilter::INFO,
            Self::Debug => tracing::level_filters::LevelFilter::DEBUG,
            Self::Trace => tracing::level_filters::LevelFilter::TRACE,
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
            Self::Trace => "trace",
        }
    }
}

/// Per-target verbosity overrides (`target -> Level`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TargetMap(pub BTreeMap<String, Level>);

impl TargetMap {
    /// Empty target map.
    #[must_use]
    pub const fn empty() -> Self {
        Self(BTreeMap::new())
    }
}

/// Individual log sink selector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkKind {
    /// Select sinks automatically based on [`crate::AppKind`].
    Auto,
    /// Write formatted events to stderr.
    Stderr,
    /// Write events to systemd-journald (Slice 4).
    Journald,
    /// Write events to a rotating log file (Slice 4).
    File,
}

/// List of configured log sinks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Sinks(pub Vec<SinkKind>);

impl Sinks {
    /// Default `["auto"]` sink list.
    #[must_use]
    pub fn auto() -> Self {
        Self(vec![SinkKind::Auto])
    }
}

impl Default for Sinks {
    fn default() -> Self {
        Self::auto()
    }
}

/// Event formatting style for the stderr/file formatter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    /// Single-line compact format.
    #[default]
    Compact,
    /// Full structured format.
    Full,
    /// Multi-line pretty format.
    Pretty,
}

/// ANSI colour mode for stderr formatting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnsiMode {
    /// Enable ANSI when stderr is a terminal.
    #[default]
    Auto,
    /// Always emit ANSI escape codes.
    Always,
    /// Never emit ANSI escape codes.
    Never,
}

/// Span lifecycle events included in formatted logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpanEvents {
    /// Do not emit span lifecycle events.
    #[default]
    None,
    /// Emit span creation events.
    New,
    /// Emit span close events.
    Close,
    /// Emit span enter/exit events.
    Active,
    /// Emit all span lifecycle events.
    Full,
}

/// File rotation cadence for `[log.file]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rotation {
    /// Rotate daily.
    #[default]
    Daily,
    /// Rotate hourly.
    Hourly,
    /// Never rotate.
    Never,
}

/// Rotating file sink settings (`[log.file]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSink {
    /// Override directory; `None` uses the default state/log directory.
    pub dir: Option<PathBuf>,
    /// Rotation interval.
    pub rotation: Rotation,
    /// Number of rotated log files to keep.
    pub keep: u16,
    /// Use a non-blocking writer thread when true.
    pub non_blocking: bool,
}

impl FileSink {
    /// Default file sink configuration (`daily`, keep `7`, synchronous).
    #[must_use]
    pub const fn default_config() -> Self {
        Self {
            dir: None,
            rotation: Rotation::Daily,
            keep: 7,
            non_blocking: false,
        }
    }
}

impl Default for FileSink {
    fn default() -> Self {
        Self::default_config()
    }
}

ouro_config::section! {
    /// Logging configuration section (`[log]`).
    ///
    /// ```
    /// use ouro_runtime::{Level, LogConfig};
    ///
    /// let mut cfg = LogConfig::default();
    /// cfg.set_level(Level::Warn);
    /// assert_eq!(*cfg.level(), Level::Warn);
    /// ```
    pub struct LogConfig in "log" (version = 1) {
        /// Base verbosity level.
        level: Level = Level::default_for_build(), reload = hot, ui = choice;
        /// Per-target verbosity overrides.
        filters: TargetMap = TargetMap::empty(), reload = hot;
        /// Active log sinks.
        sinks: Sinks = Sinks::auto(), reload = restart;
        /// Formatted output layout.
        format: Format = Format::Compact, reload = hot;
        /// ANSI colour setting.
        ansi: AnsiMode = AnsiMode::Auto, reload = hot;
        /// Span lifecycle events in formatted output.
        span_events: SpanEvents = SpanEvents::None, reload = hot;
        /// File sink settings.
        file: FileSink = FileSink::default_config(), reload = restart;
        /// Enable TimingLayer for `ouro_perf` spans.
        timing: bool = false, reload = hot;
    }
}

impl LogConfig {
    /// Set the base verbosity level.
    pub fn set_level(&mut self, level: Level) {
        self.level = level;
    }

    /// Set the per-target verbosity map.
    pub fn set_filters(&mut self, filters: TargetMap) {
        self.filters = filters;
    }

    /// Set the configured log sinks (restart-only).
    pub fn set_sinks(&mut self, sinks: Sinks) {
        self.sinks = sinks;
    }

    /// Set the output format.
    pub fn set_format(&mut self, format: Format) {
        self.format = format;
    }

    /// Set the ANSI colour mode.
    pub fn set_ansi(&mut self, ansi: AnsiMode) {
        self.ansi = ansi;
    }

    /// Set the span lifecycle event mode.
    pub fn set_span_events(&mut self, span_events: SpanEvents) {
        self.span_events = span_events;
    }

    /// Set the rotating file sink settings (restart-only).
    pub fn set_file(&mut self, file: FileSink) {
        self.file = file;
    }

    /// Set whether timing capture is enabled.
    pub fn set_timing(&mut self, timing: bool) {
        self.timing = timing;
    }
}

ouro_config::section! {
    /// Executor and multicore configuration section (`[runtime]`).
    ///
    /// ```
    /// use ouro_runtime::RuntimeConfig;
    ///
    /// let mut cfg = RuntimeConfig::default();
    /// cfg.set_shutdown_timeout_ms(250);
    /// assert_eq!(*cfg.shutdown_timeout_ms(), 250);
    /// ```
    pub struct RuntimeConfig in "runtime" (version = 1) {
        /// Enable parallel CPU execution when compiled with `multicore`.
        multicore: bool = false, reload = hot;
        /// CPU ceiling; `0` selects `min(available_parallelism, 8)`.
        threads: u16 = 0, range = 0..=256, reload = restart;
        /// Number of async worker threads (`> 1` requires feature `multicore`).
        async_workers: u16 = 1, range = 1..=64, reload = restart;
        /// Maximum concurrent blocking-pool threads.
        blocking_max: u16 = 64, range = 4..=512, reload = restart;
        /// Idle blocking-pool thread keepalive in milliseconds.
        keepalive_ms: u32 = 10_000, range = 100..=600_000, reload = restart;
        /// Minimum item count per `cpu_map` chunk.
        parallel_min_items: u32 = 64, reload = hot;
        /// Maximum time in milliseconds `Runtime::shutdown` waits for live work.
        shutdown_timeout_ms: u32 = 1_000, reload = hot;
        /// Maximum restarts of a panicking `Serial` queue before returning `Gone`.
        serial_restarts: u8 = 1, range = 0..=10, reload = hot;
        /// Maximum milliseconds `exec()` waits for multi-thread worker first-park handshake.
        worker_ready_ms: u32 = 1_000, range = 10..=10_000, reload = restart;
        /// Bounded sink flush timeout in milliseconds for `exit_for_restart`.
        exit_flush_ms: u32 = 500, range = 0..=5_000, reload = hot;
        /// GPU fault count threshold for safe mode.
        gpu_fault_limit: u16 = 3, range = 1..=100, reload = hot;
        /// GPU fault sliding window in seconds.
        gpu_fault_window_s: u32 = 600, range = 10..=86_400, reload = hot;
        /// Minimum interval in milliseconds for fallback pollers (rule I4).
        idle_poll_floor_ms: u32 = 5_000, range = 1_000..=600_000, reload = hot;
        /// Debug slow-poll warning threshold in milliseconds (rule I7).
        slow_poll_warn_ms: u32 = 5, range = 1..=1_000, reload = hot;
    }
}

impl RuntimeConfig {
    /// Set the `multicore` flag.
    pub fn set_multicore(&mut self, multicore: bool) {
        self.multicore = multicore;
    }

    /// Set the `threads` ceiling (restart-only).
    pub fn set_threads(&mut self, threads: u16) {
        self.threads = threads;
    }

    /// Set the `async_workers` count (restart-only).
    pub fn set_async_workers(&mut self, async_workers: u16) {
        self.async_workers = async_workers;
    }

    /// Set the `blocking_max` pool thread limit (restart-only).
    pub fn set_blocking_max(&mut self, blocking_max: u16) {
        self.blocking_max = blocking_max;
    }

    /// Set the `keepalive_ms` value (restart-only).
    pub fn set_keepalive_ms(&mut self, ms: u32) {
        self.keepalive_ms = ms;
    }

    /// Set the `parallel_min_items` threshold.
    pub fn set_parallel_min_items(&mut self, items: u32) {
        self.parallel_min_items = items;
    }

    /// Set the `shutdown_timeout_ms` value.
    pub fn set_shutdown_timeout_ms(&mut self, ms: u32) {
        self.shutdown_timeout_ms = ms;
    }

    /// Set the `serial_restarts` limit.
    pub fn set_serial_restarts(&mut self, restarts: u8) {
        self.serial_restarts = restarts;
    }

    /// Set the `worker_ready_ms` handshake bound (restart-only).
    pub fn set_worker_ready_ms(&mut self, ms: u32) {
        self.worker_ready_ms = ms;
    }

    /// Set the `exit_flush_ms` sink flush timeout.
    pub fn set_exit_flush_ms(&mut self, ms: u32) {
        self.exit_flush_ms = ms;
    }

    /// Set the `gpu_fault_limit` threshold.
    pub fn set_gpu_fault_limit(&mut self, limit: u16) {
        self.gpu_fault_limit = limit;
    }

    /// Set the `gpu_fault_window_s` sliding window in seconds.
    pub fn set_gpu_fault_window_s(&mut self, secs: u32) {
        self.gpu_fault_window_s = secs;
    }

    /// Set the `idle_poll_floor_ms` fallback poller floor.
    pub fn set_idle_poll_floor_ms(&mut self, ms: u32) {
        self.idle_poll_floor_ms = ms;
    }

    /// Set the `slow_poll_warn_ms` threshold.
    pub fn set_slow_poll_warn_ms(&mut self, ms: u32) {
        self.slow_poll_warn_ms = ms;
    }
}
