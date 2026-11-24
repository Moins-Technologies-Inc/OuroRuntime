//! Configuration sections (`log` and `runtime`) and [`ThreadBudget`] derivation (CORE-010).

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Configured log verbosity level.
///
/// ```
/// use ouro_runtime::Level;
/// assert!(Level::Error < Level::Debug);
/// ```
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
    #[must_use]
    pub(crate) const fn default_for_build() -> Self {
        #[cfg(debug_assertions)]
        {
            Self::Debug
        }
        #[cfg(not(debug_assertions))]
        {
            Self::Info
        }
    }

    #[must_use]
    pub(crate) const fn to_tracing_filter(self) -> tracing_subscriber::filter::LevelFilter {
        match self {
            Self::Error => tracing_subscriber::filter::LevelFilter::ERROR,
            Self::Warn => tracing_subscriber::filter::LevelFilter::WARN,
            Self::Info => tracing_subscriber::filter::LevelFilter::INFO,
            Self::Debug => tracing_subscriber::filter::LevelFilter::DEBUG,
            Self::Trace => tracing_subscriber::filter::LevelFilter::TRACE,
        }
    }

    #[must_use]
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
///
/// ```
/// use ouro_runtime::Sink;
/// assert_ne!(Sink::Auto, Sink::Stderr);
/// ```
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
///
/// ```
/// use ouro_runtime::Format;
/// assert_ne!(Format::Compact, Format::Pretty);
/// ```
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
///
/// ```
/// use ouro_runtime::AnsiMode;
/// assert_ne!(AnsiMode::Always, AnsiMode::Never);
/// ```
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
///
/// ```
/// use ouro_runtime::SpanEvents;
/// assert_ne!(SpanEvents::None, SpanEvents::Full);
/// ```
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
///
/// ```
/// use ouro_runtime::Rotation;
/// assert_ne!(Rotation::Daily, Rotation::Never);
/// ```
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
///
/// ```
/// use ouro_runtime::{FileSink, Rotation};
/// assert_eq!(FileSink::DEFAULT.rotation, Rotation::Daily);
/// assert_eq!(FileSink::DEFAULT.keep, 7);
/// ```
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

#[cfg(test)]
impl LogConfig {
    #[must_use]
    pub(crate) fn with_level(mut self, level: Level) -> Self {
        self.level = level;
        self
    }

    #[must_use]
    pub(crate) fn with_filters(mut self, filters: TargetMap) -> Self {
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

#[cfg(test)]
impl RuntimeConfig {
    #[must_use]
    pub(crate) fn with_multicore(mut self, multicore: bool) -> Self {
        self.multicore = multicore;
        self
    }

    #[must_use]
    pub(crate) fn with_threads(mut self, threads: u16) -> Self {
        self.threads = threads;
        self
    }

    #[must_use]
    pub(crate) fn with_async_workers(mut self, async_workers: u16) -> Self {
        self.async_workers = async_workers;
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

/// Internal warnings produced when deriving a [`ThreadBudget`].
#[derive(Debug)]
pub(crate) enum BudgetWarning {
    MulticoreFeatureOff,
    AsyncWorkersFeatureOff,
    ParallelismProbeFailed(io::Error),
}

/// Derive a [`ThreadBudget`] from configuration, compile-time feature state,
/// environment override, and host parallelism probe.
#[must_use]
pub(crate) fn derive_thread_budget(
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
            match available_parallelism {
                Ok(n) => NonZeroUsize::new(n.get().min(8)).unwrap_or(NonZeroUsize::MIN),
                Err(source) => {
                    warnings.push(BudgetWarning::ParallelismProbeFailed(source));
                    NonZeroUsize::MIN
                }
            }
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

/// Compare previous and incoming `LogConfig` / `RuntimeConfig` values and report
/// `(changed_keys, restart_required_keys)`.
pub(crate) fn diff_configs(
    old_log: &LogConfig,
    new_log: &LogConfig,
    old_rt: &RuntimeConfig,
    new_rt: &RuntimeConfig,
) -> (Vec<&'static str>, Vec<&'static str>) {
    let mut changed = Vec::new();
    let mut restart = Vec::new();

    if old_log.level() != new_log.level() {
        changed.push("log.level");
    }
    if old_log.filters() != new_log.filters() {
        changed.push("log.filters");
    }
    if old_log.sinks() != new_log.sinks() {
        changed.push("log.sinks");
        restart.push("log.sinks");
    }
    if old_log.format() != new_log.format() {
        changed.push("log.format");
    }
    if old_log.ansi() != new_log.ansi() {
        changed.push("log.ansi");
    }
    if old_log.span_events() != new_log.span_events() {
        changed.push("log.span_events");
    }
    if old_log.file() != new_log.file() {
        changed.push("log.file");
        restart.push("log.file");
    }
    if old_log.timing() != new_log.timing() {
        changed.push("log.timing");
    }

    if old_rt.multicore() != new_rt.multicore() {
        changed.push("runtime.multicore");
    }
    if old_rt.threads() != new_rt.threads() {
        changed.push("runtime.threads");
        restart.push("runtime.threads");
    }
    if old_rt.async_workers() != new_rt.async_workers() {
        changed.push("runtime.async_workers");
        restart.push("runtime.async_workers");
    }
    if old_rt.blocking_max() != new_rt.blocking_max() {
        changed.push("runtime.blocking_max");
        restart.push("runtime.blocking_max");
    }
    if old_rt.keepalive_ms() != new_rt.keepalive_ms() {
        changed.push("runtime.keepalive_ms");
        restart.push("runtime.keepalive_ms");
    }
    if old_rt.parallel_min_items() != new_rt.parallel_min_items() {
        changed.push("runtime.parallel_min_items");
    }
    if old_rt.shutdown_timeout_ms() != new_rt.shutdown_timeout_ms() {
        changed.push("runtime.shutdown_timeout_ms");
    }
    if old_rt.serial_restarts() != new_rt.serial_restarts() {
        changed.push("runtime.serial_restarts");
    }
    if old_rt.worker_ready_ms() != new_rt.worker_ready_ms() {
        changed.push("runtime.worker_ready_ms");
        restart.push("runtime.worker_ready_ms");
    }
    if old_rt.exit_flush_ms() != new_rt.exit_flush_ms() {
        changed.push("runtime.exit_flush_ms");
    }
    if old_rt.gpu_fault_limit() != new_rt.gpu_fault_limit() {
        changed.push("runtime.gpu_fault_limit");
    }
    if old_rt.gpu_fault_window_s() != new_rt.gpu_fault_window_s() {
        changed.push("runtime.gpu_fault_window_s");
    }
    if old_rt.idle_poll_floor_ms() != new_rt.idle_poll_floor_ms() {
        changed.push("runtime.idle_poll_floor_ms");
    }
    if old_rt.slow_poll_warn_ms() != new_rt.slow_poll_warn_ms() {
        changed.push("runtime.slow_poll_warn_ms");
    }

    (changed, restart)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::num::NonZeroUsize;

    use super::{BudgetWarning, RuntimeConfig, derive_thread_budget};

    #[test]
    fn thread_budget_derivation_handles_feature_off_cap_and_probe_failure() {
        let rt = RuntimeConfig::default()
            .with_multicore(true)
            .with_async_workers(4);

        let (budget_off, warnings_off) =
            derive_thread_budget(&rt, false, None, Ok(NonZeroUsize::new(32).unwrap()));
        assert!(!budget_off.parallel);
        assert_eq!(budget_off.cpu_ceiling.get(), 1);
        assert_eq!(budget_off.async_workers.get(), 1);
        assert_eq!(warnings_off.len(), 2);
        assert!(matches!(
            warnings_off[0],
            BudgetWarning::MulticoreFeatureOff
        ));
        assert!(matches!(
            warnings_off[1],
            BudgetWarning::AsyncWorkersFeatureOff
        ));

        let (budget_capped, warnings_on) =
            derive_thread_budget(&rt, true, None, Ok(NonZeroUsize::new(32).unwrap()));
        assert!(budget_capped.parallel);
        assert_eq!(budget_capped.cpu_ceiling.get(), 8);
        assert_eq!(budget_capped.async_workers.get(), 4);
        assert!(warnings_on.is_empty());

        let (budget_err, warnings_err) =
            derive_thread_budget(&rt, true, None, Err(io::Error::other("probe failed")));
        assert!(!budget_err.parallel);
        assert_eq!(budget_err.cpu_ceiling.get(), 1);
        assert!(
            warnings_err
                .iter()
                .any(|w| matches!(w, BudgetWarning::ParallelismProbeFailed(_))),
            "parallelism probe failure must produce a warning, got {warnings_err:?}"
        );

        let rt_explicit = RuntimeConfig::default()
            .with_multicore(true)
            .with_threads(6);
        let (budget_env_off, _) = derive_thread_budget(
            &rt_explicit,
            true,
            Some(false),
            Ok(NonZeroUsize::new(16).unwrap()),
        );
        assert!(!budget_env_off.parallel);
        assert_eq!(budget_env_off.cpu_ceiling.get(), 1);

        let (budget_explicit, _) =
            derive_thread_budget(&rt_explicit, true, None, Ok(NonZeroUsize::new(16).unwrap()));
        assert!(budget_explicit.parallel);
        assert_eq!(budget_explicit.cpu_ceiling.get(), 6);
    }
}
