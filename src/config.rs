//! Configuration sections (`log` and `runtime`) and [`ThreadBudget`] derivation (CORE-010).

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Configured log verbosity level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    /// Only error events.
    Error,
    /// Warnings and errors.
    Warn,
    /// Informational events and above.
    Info,
    /// Debug diagnostics and above.
    Debug,
    /// Full trace verbosity.
    Trace,
}

impl Level {
    /// Compiled default level (`Debug` in debug builds, `Info` in release builds).
    ///
    /// ```
    /// let _ = ouro_runtime::Level::default_for_build();
    /// ```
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

    /// Convert to a `tracing_subscriber::filter::LevelFilter`.
    ///
    /// ```
    /// assert_eq!(
    ///     ouro_runtime::Level::Warn.to_tracing_filter(),
    ///     tracing_subscriber::filter::LevelFilter::WARN,
    /// );
    /// ```
    #[must_use]
    pub const fn to_tracing_filter(self) -> tracing_subscriber::filter::LevelFilter {
        match self {
            Self::Error => tracing_subscriber::filter::LevelFilter::ERROR,
            Self::Warn => tracing_subscriber::filter::LevelFilter::WARN,
            Self::Info => tracing_subscriber::filter::LevelFilter::INFO,
            Self::Debug => tracing_subscriber::filter::LevelFilter::DEBUG,
            Self::Trace => tracing_subscriber::filter::LevelFilter::TRACE,
        }
    }

    /// Convert to a `log::LevelFilter`.
    ///
    /// ```
    /// assert_eq!(ouro_runtime::Level::Info.to_log_filter(), log::LevelFilter::Info);
    /// ```
    #[must_use]
    pub const fn to_log_filter(self) -> log::LevelFilter {
        match self {
            Self::Error => log::LevelFilter::Error,
            Self::Warn => log::LevelFilter::Warn,
            Self::Info => log::LevelFilter::Info,
            Self::Debug => log::LevelFilter::Debug,
            Self::Trace => log::LevelFilter::Trace,
        }
    }

    /// Lowercase string name of this level.
    ///
    /// ```
    /// assert_eq!(ouro_runtime::Level::Debug.as_str(), "debug");
    /// ```
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
            Self::Trace => "trace",
        }
    }
}

/// Per-target log level overrides (`target -> Level`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TargetMap(BTreeMap<String, Level>);

impl TargetMap {
    /// Empty target map.
    pub const EMPTY: Self = Self(BTreeMap::new());

    /// Insert or replace a per-target override.
    ///
    /// ```
    /// let mut map = ouro_runtime::TargetMap::EMPTY;
    /// map.insert("ouro_ipc", ouro_runtime::Level::Trace);
    /// assert_eq!(map.len(), 1);
    /// ```
    pub fn insert(&mut self, target: impl Into<String>, level: Level) {
        self.0.insert(target.into(), level);
    }

    /// Iterate over `(target, level)` entries in sorted target order.
    ///
    /// ```
    /// let map = ouro_runtime::TargetMap::EMPTY;
    /// assert_eq!(map.iter().count(), 0);
    /// ```
    pub fn iter(&self) -> impl Iterator<Item = (&str, Level)> + '_ {
        self.0.iter().map(|(k, v)| (k.as_str(), *v))
    }

    /// Number of target overrides.
    ///
    /// ```
    /// assert_eq!(ouro_runtime::TargetMap::EMPTY.len(), 0);
    /// ```
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no target overrides are configured.
    ///
    /// ```
    /// assert!(ouro_runtime::TargetMap::EMPTY.is_empty());
    /// ```
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Individual log sink kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Sink {
    /// Select sinks automatically from `AppKind`.
    Auto,
    /// Write formatted events to standard error.
    Stderr,
    /// Write events to systemd-journald (enabled in a later slice).
    Journald,
    /// Write events to a rotating log file (enabled in a later slice).
    File,
}

/// Configured list of log sinks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Sinks(Cow<'static, [Sink]>);

impl Sinks {
    /// Default automatic sink selection (`["auto"]`).
    pub const AUTO: Self = Self(Cow::Borrowed(&[Sink::Auto]));

    /// Construct from an owned list of sinks.
    ///
    /// ```
    /// let sinks = ouro_runtime::Sinks::from_vec(vec![ouro_runtime::Sink::Stderr]);
    /// assert_eq!(sinks.as_slice(), &[ouro_runtime::Sink::Stderr]);
    /// ```
    #[must_use]
    pub fn from_vec(sinks: Vec<Sink>) -> Self {
        Self(Cow::Owned(sinks))
    }

    /// Borrow the configured sink slice.
    ///
    /// ```
    /// assert_eq!(ouro_runtime::Sinks::AUTO.as_slice(), &[ouro_runtime::Sink::Auto]);
    /// ```
    #[must_use]
    pub fn as_slice(&self) -> &[Sink] {
        &self.0
    }
}

impl Default for Sinks {
    fn default() -> Self {
        Self::AUTO
    }
}

/// Log line format for text sinks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    /// Single-line compact output.
    Compact,
    /// Multi-line pretty output.
    Pretty,
    /// Full verbose output.
    Full,
}

/// ANSI colour policy for text sinks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AnsiMode {
    /// Enable ANSI codes only when the output is a terminal.
    Auto,
    /// Always emit ANSI codes.
    Always,
    /// Never emit ANSI codes.
    Never,
}

/// Span lifecycle event formatting policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SpanEvents {
    /// Emit no span lifecycle events.
    None,
    /// Emit span creation events.
    New,
    /// Emit span close events.
    Close,
    /// Emit enter and exit events.
    Active,
    /// Emit all span lifecycle events.
    Full,
}

/// Log file rotation schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Rotation {
    /// Rotate once per day.
    Daily,
    /// Rotate once per hour.
    Hourly,
    /// Do not rotate automatically.
    Never,
}

/// File sink configuration (`[log.file]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FileSink {
    /// Override log directory (`None` uses the platform default).
    pub dir: Option<PathBuf>,
    /// File rotation cadence.
    pub rotation: Rotation,
    /// Number of rotated log files to retain.
    pub keep: u16,
    /// Use a dedicated background writer thread.
    pub non_blocking: bool,
}

impl FileSink {
    /// Default file sink configuration (`daily`, keep 7, synchronous).
    pub const DEFAULT: Self = Self {
        dir: None,
        rotation: Rotation::Daily,
        keep: 7,
        non_blocking: false,
    };
}

impl Default for FileSink {
    fn default() -> Self {
        Self::DEFAULT
    }
}

ouro_config::section! {
    /// Logging configuration (`[log]` section, CORE-010).
    pub struct LogConfig in "log" (version = 1) {
        /// Base verbosity level (`debug` in debug builds, `info` in release builds).
        level: Level = Level::default_for_build(), reload = hot, ui = choice;
        /// Per-target verbosity overrides (`target = "level"`).
        filters: TargetMap = TargetMap::EMPTY, reload = hot;
        /// Enabled log sinks (`["auto"]` by default).
        sinks: Sinks = Sinks::AUTO, reload = restart;
        /// Text output format for stderr and file sinks.
        format: Format = Format::Compact, reload = hot;
        /// ANSI colour escape mode.
        ansi: AnsiMode = AnsiMode::Auto, reload = hot;
        /// Span lifecycle events included in formatted logs.
        span_events: SpanEvents = SpanEvents::None, reload = hot;
        /// Rotating file sink settings.
        file: FileSink = FileSink::DEFAULT, reload = restart;
        /// Enable `ouro_perf` timing aggregation (implemented in a later slice).
        timing: bool = false, reload = hot;
    }
}

impl LogConfig {
    /// Return a copy with `level` updated.
    ///
    /// ```
    /// let cfg = ouro_runtime::LogConfig::default().with_level(ouro_runtime::Level::Warn);
    /// assert_eq!(*cfg.level(), ouro_runtime::Level::Warn);
    /// ```
    #[must_use]
    pub fn with_level(mut self, level: Level) -> Self {
        self.level = level;
        self
    }

    /// Return a copy with `filters` updated.
    ///
    /// ```
    /// let mut map = ouro_runtime::TargetMap::EMPTY;
    /// map.insert("ouro_ipc", ouro_runtime::Level::Trace);
    /// let cfg = ouro_runtime::LogConfig::default().with_filters(map);
    /// assert_eq!(cfg.filters().len(), 1);
    /// ```
    #[must_use]
    pub fn with_filters(mut self, filters: TargetMap) -> Self {
        self.filters = filters;
        self
    }
}

ouro_config::section! {
    /// Executor and multicore configuration (`[runtime]` section, CORE-010).
    pub struct RuntimeConfig in "runtime" (version = 1) {
        /// Enable parallel CPU job ceiling when compiled with feature `multicore`.
        multicore: bool = false, reload = hot;
        /// CPU job ceiling when multicore is active (`0` = `min(available_parallelism, 8)`).
        threads: u16 = 0, range = 0..=256, reload = restart;
        /// Async scheduler worker count (`> 1` requires feature `multicore`).
        async_workers: u16 = 1, range = 1..=64, reload = restart;
        /// Maximum elastic blocking-pool threads.
        blocking_max: u16 = 64, range = 4..=512, reload = restart;
        /// Idle blocking-pool thread keepalive in milliseconds.
        keepalive_ms: u32 = 10_000, range = 100..=600_000, reload = restart;
        /// Minimum item count before `cpu_map` splits work across workers.
        parallel_min_items: u32 = 64, reload = hot;
        /// Maximum time waited during `Runtime::shutdown` in milliseconds.
        shutdown_timeout_ms: u32 = 1_000, reload = hot;
        /// Number of restarts allowed for a panicking `Serial` queue before `Gone`.
        serial_restarts: u8 = 1, range = 0..=10, reload = hot;
        /// Bound on the multi-thread worker first-park handshake in milliseconds.
        worker_ready_ms: u32 = 1_000, range = 10..=10_000, reload = restart;
        /// Bounded sink flush wait in `exit_for_restart` in milliseconds.
        exit_flush_ms: u32 = 500, range = 0..=5_000, reload = hot;
        /// GPU fault count within `gpu_fault_window_s` that triggers safe mode.
        gpu_fault_limit: u16 = 3, range = 1..=100, reload = hot;
        /// Rolling window for GPU fault safe-mode counting in seconds.
        gpu_fault_window_s: u32 = 600, range = 10..=86_400, reload = hot;
        /// Minimum interval for fallback pollers under idle rule I4 in milliseconds.
        idle_poll_floor_ms: u32 = 5_000, range = 1_000..=600_000, reload = hot;
        /// Threshold for debug slow-poll warnings in milliseconds.
        slow_poll_warn_ms: u32 = 5, range = 1..=1_000, reload = hot;
    }
}

impl RuntimeConfig {
    /// Return a copy with `multicore` updated.
    ///
    /// ```
    /// let cfg = ouro_runtime::RuntimeConfig::default().with_multicore(true);
    /// assert!(*cfg.multicore());
    /// ```
    #[must_use]
    pub fn with_multicore(mut self, multicore: bool) -> Self {
        self.multicore = multicore;
        self
    }

    /// Return a copy with `threads` updated.
    ///
    /// ```
    /// let cfg = ouro_runtime::RuntimeConfig::default().with_threads(4);
    /// assert_eq!(*cfg.threads(), 4);
    /// ```
    #[must_use]
    pub fn with_threads(mut self, threads: u16) -> Self {
        self.threads = threads;
        self
    }

    /// Return a copy with `async_workers` updated.
    ///
    /// ```
    /// let cfg = ouro_runtime::RuntimeConfig::default().with_async_workers(2);
    /// assert_eq!(*cfg.async_workers(), 2);
    /// ```
    #[must_use]
    pub fn with_async_workers(mut self, async_workers: u16) -> Self {
        self.async_workers = async_workers;
        self
    }

    /// Return a copy with `serial_restarts` updated.
    ///
    /// ```
    /// let cfg = ouro_runtime::RuntimeConfig::default().with_serial_restarts(3);
    /// assert_eq!(*cfg.serial_restarts(), 3);
    /// ```
    #[must_use]
    pub fn with_serial_restarts(mut self, serial_restarts: u8) -> Self {
        self.serial_restarts = serial_restarts;
        self
    }

    /// Return a copy with `slow_poll_warn_ms` updated.
    ///
    /// ```
    /// let cfg = ouro_runtime::RuntimeConfig::default().with_slow_poll_warn_ms(20);
    /// assert_eq!(*cfg.slow_poll_warn_ms(), 20);
    /// ```
    #[must_use]
    pub fn with_slow_poll_warn_ms(mut self, slow_poll_warn_ms: u32) -> Self {
        self.slow_poll_warn_ms = slow_poll_warn_ms;
        self
    }

    /// Return a copy with `shutdown_timeout_ms` updated.
    ///
    /// ```
    /// let cfg = ouro_runtime::RuntimeConfig::default().with_shutdown_timeout_ms(250);
    /// assert_eq!(*cfg.shutdown_timeout_ms(), 250);
    /// ```
    #[must_use]
    pub fn with_shutdown_timeout_ms(mut self, shutdown_timeout_ms: u32) -> Self {
        self.shutdown_timeout_ms = shutdown_timeout_ms;
        self
    }
}

/// Effective executor concurrency limits derived from [`RuntimeConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreadBudget {
    /// Whether parallel CPU execution (`cpu_ceiling > 1`) is active.
    pub parallel: bool,
    /// Maximum concurrent CPU jobs.
    pub cpu_ceiling: NonZeroUsize,
    /// Number of async scheduler worker threads.
    pub async_workers: NonZeroUsize,
}

/// Warnings produced when deriving a [`ThreadBudget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetWarning {
    /// `runtime.multicore` was requested without the `multicore` Cargo feature.
    MulticoreFeatureOff,
    /// `runtime.async_workers > 1` was requested without the `multicore` Cargo feature.
    AsyncWorkersFeatureOff,
}

/// Derive a [`ThreadBudget`] from configuration, compile-time feature state,
/// environment override, and host parallelism probe.
///
/// ```
/// use std::num::NonZeroUsize;
/// let rt = ouro_runtime::RuntimeConfig::default();
/// let (budget, warnings) = ouro_runtime::derive_thread_budget(
///     &rt,
///     false,
///     None,
///     Ok(NonZeroUsize::MIN),
/// );
/// assert!(!budget.parallel);
/// assert_eq!(budget.cpu_ceiling.get(), 1);
/// assert!(warnings.is_empty());
/// ```
#[must_use]
pub fn derive_thread_budget(
    rt: &RuntimeConfig,
    multicore_compiled: bool,
    env_multicore: Option<bool>,
    available_parallelism: Result<NonZeroUsize, io::Error>,
) -> (ThreadBudget, Vec<BudgetWarning>) {
    let mut warnings = Vec::new();
    let multicore_requested = env_multicore.unwrap_or(*rt.multicore());

    if !multicore_compiled {
        if multicore_requested {
            warnings.push(BudgetWarning::MulticoreFeatureOff);
        }
        if *rt.async_workers() > 1 {
            warnings.push(BudgetWarning::AsyncWorkersFeatureOff);
        }
        return (
            ThreadBudget {
                parallel: false,
                cpu_ceiling: NonZeroUsize::MIN,
                async_workers: NonZeroUsize::MIN,
            },
            warnings,
        );
    }

    let async_workers =
        NonZeroUsize::new(usize::from(*rt.async_workers())).unwrap_or(NonZeroUsize::MIN);

    let cpu_ceiling = if multicore_requested {
        if *rt.threads() == 0 {
            available_parallelism
                .ok()
                .and_then(|n| NonZeroUsize::new(n.get().min(8)))
                .unwrap_or(NonZeroUsize::MIN)
        } else {
            NonZeroUsize::new(usize::from(*rt.threads())).unwrap_or(NonZeroUsize::MIN)
        }
    } else {
        NonZeroUsize::MIN
    };

    (
        ThreadBudget {
            parallel: cpu_ceiling.get() > 1,
            cpu_ceiling,
            async_workers,
        },
        warnings,
    )
}
