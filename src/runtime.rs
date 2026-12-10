//! Process initialisation (`init`), hot reload (`Runtime::apply`/`set_debug_filter`), and shutdown.

use core::panic::Location;
#[cfg(not(feature = "multicore"))]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock};

use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::reload;
use tracing_subscriber::util::SubscriberInitExt;

use crate::config::{LogConfig, RuntimeConfig};
use crate::error::Trace;
use crate::errors::{ApplyError, InitError, ReloadError, SubscriberError};
use crate::exec_state;
use crate::init_env::{install_panic_hook, read_init_env};
use crate::logging::{
    SinkProbe, TestCaptureLayer, build_fmt_layer, build_targets, max_log_level, parse_filter_str,
    resolve_sinks, validate_log_filters, wants_journald_probe,
};
use crate::multicore::{available_parallelism_or_one, resolve_effective_cpu_ceiling};
use crate::tls::RuntimeLogGuard;

/// Kind of Ouro application, determining default sinks and env/debug-filter rules.
///
/// ```
/// use ouro_runtime::AppKind;
///
/// assert_ne!(AppKind::Cli, AppKind::Tui);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppKind {
    /// Desktop GUI application.
    Gui,
    /// Terminal UI application (never logs to stderr).
    Tui,
    /// Command-line interface tool.
    Cli,
    /// User-session daemon.
    UserDaemon,
    /// Privileged/system daemon (ignores `OURO_*` env vars, refuses `set_debug_filter`).
    SystemDaemon,
    /// Automated test binary (in-memory capture layer).
    Test,
}

/// Static metadata passed to [`init`].
///
/// ```
/// use ouro_runtime::{AppInfo, AppKind};
///
/// let info = AppInfo {
///     name: "demo",
///     version: "0.1.0",
///     kind: AppKind::Cli,
/// };
/// assert_eq!(info.name, "demo");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppInfo {
    /// Short application identifier.
    pub name: &'static str,
    /// Application version string.
    pub version: &'static str,
    /// Application kind.
    pub kind: AppKind,
}

/// Summary of keys changed by [`Runtime::apply`].
///
/// ```
/// use ouro_runtime::Applied;
///
/// let applied = Applied::default();
/// assert!(applied.changed.is_empty());
/// assert!(applied.restart_required.is_empty());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Applied {
    /// Hot-reloaded keys that took effect immediately.
    pub changed: Vec<&'static str>,
    /// Restart-only keys whose values differed from the active runtime.
    pub restart_required: Vec<&'static str>,
}

/// Report returned by [`Runtime::shutdown`].
///
/// ```
/// use ouro_runtime::ShutdownReport;
///
/// let report = ShutdownReport {
///     timed_out: false,
///     live_jobs: 0,
/// };
/// assert!(!report.timed_out);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShutdownReport {
    /// `true` if live jobs remained when the shutdown budget expired (or on runtime-thread shutdown).
    pub timed_out: bool,
    /// Number of live jobs remaining after shutdown finished.
    pub live_jobs: usize,
}

struct ProcessState {
    app_name: &'static str,
    app_kind: AppKind,
    runtime_cfg: Mutex<RuntimeConfig>,
}

static INIT_STATE: AtomicU8 = AtomicU8::new(0);
static PROCESS_STATE: OnceLock<ProcessState> = OnceLock::new();

/// Unwind-safe guard for `INIT_STATE` transition `0 -> 1 -> 2` (m1).
struct InitGuard {
    committed: bool,
}

impl InitGuard {
    fn new() -> Self {
        Self { committed: false }
    }

    fn commit(&mut self) {
        INIT_STATE.store(2, Ordering::Release);
        self.committed = true;
    }
}

impl Drop for InitGuard {
    fn drop(&mut self) {
        if !self.committed {
            INIT_STATE.store(0, Ordering::Release);
        }
    }
}

pub(crate) fn current_runtime_config() -> Option<RuntimeConfig> {
    PROCESS_STATE.get().map(|ps| {
        ps.runtime_cfg
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    })
}

#[cfg(target_os = "linux")]
pub(crate) fn current_app_name() -> &'static str {
    PROCESS_STATE.get().map_or("ouro", |ps| ps.app_name)
}

pub(crate) fn current_app_kind() -> Option<AppKind> {
    PROCESS_STATE.get().map(|ps| ps.app_kind)
}

fn update_process_runtime_config(cfg: &RuntimeConfig) {
    if let Some(ps) = PROCESS_STATE.get() {
        let mut guard = ps
            .runtime_cfg
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = cfg.clone();
    }
    exec_state::update_running_config(cfg);
}

struct RuntimeInner {
    log_cfg: LogConfig,
    rt_cfg: RuntimeConfig,
    env_filter: Option<Targets>,
    env_multicore: Option<bool>,
    debug_filter: Option<Targets>,
    filter_epoch: u64,
    applied_filter_epoch: u64,
    fmt_epoch: u64,
    applied_fmt_epoch: u64,
}

type FilterReloadFn = Box<dyn Fn(Targets) -> Result<(), reload::Error> + Send + Sync>;
type FmtReloadFn = Box<dyn Fn(&LogConfig, bool) -> Result<(), reload::Error> + Send + Sync>;

/// Handle returned by [`init`] controlling hot config reload and orderly shutdown.
pub struct Runtime {
    app: AppInfo,
    stderr_enabled: bool,
    #[cfg(not(feature = "multicore"))]
    multicore_warned: AtomicBool,
    inner: Mutex<RuntimeInner>,
    filter_reload: FilterReloadFn,
    fmt_reload: FmtReloadFn,
    #[cfg(feature = "timing")]
    timing_layer: crate::timing::TimingLayer,
    _test_capture: Option<TestCaptureLayer>,
}

/// Initialise the process-wide tracing subscriber, `log` bridge, panic hook, and runtime config.
///
/// Must be called at most once per process; starts no threads.
///
/// ```
/// use ouro_runtime::{AppInfo, AppKind, init};
///
/// let rt = init(AppInfo {
///     name: "doctest-init",
///     version: "0.1.0",
///     kind: AppKind::Test,
/// })
/// .expect("init");
/// let report = rt.shutdown();
/// assert!(!report.timed_out);
/// assert_eq!(report.live_jobs, 0);
/// ```
pub fn init(app: AppInfo) -> Result<Runtime, InitError> {
    if INIT_STATE
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return Err(InitError::AlreadyInitialised {
            trace: Trace::capture(),
        });
    }
    let mut init_guard = InitGuard::new();

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();
    let crate::init_env::InitEnv {
        env_overrides,
        env_filter,
        env_multicore,
        env_sinks,
        test_log_env,
        bad_ouro_log,
        bad_ouro_log_sinks,
        bad_ouro_multicore,
        ignored_sys_daemon_env,
    } = read_init_env(app.kind, &mut rt_cfg);

    #[cfg(target_os = "linux")]
    let stderr_probe = crate::log_linux::probe_stderr_and_journal_stream();
    #[cfg(not(target_os = "linux"))]
    let stderr_probe = (std::io::IsTerminal::is_terminal(&std::io::stderr()), false);
    #[cfg(target_os = "linux")]
    let (stderr_is_tty_or_pipe, journal_stream_matches_stderr) = (
        stderr_probe.stderr_is_tty_or_pipe,
        stderr_probe.journal_stream_matches_stderr,
    );
    #[cfg(not(target_os = "linux"))]
    let (stderr_is_tty_or_pipe, journal_stream_matches_stderr) = stderr_probe;

    let probe_journald = wants_journald_probe(
        app.kind,
        &log_cfg,
        env_sinks.as_deref(),
        journal_stream_matches_stderr,
    );

    let initial_targets = build_targets(&log_cfg, env_filter.as_ref(), None);
    let initial_max = max_log_level(&initial_targets);
    let (filter_layer, filter_handle) = reload::Layer::new(initial_targets);

    let mut journald_probe_error: Option<String> = None;
    #[cfg(feature = "file-sink")]
    let mut file_flush_handle: Option<crate::file_sink::FileFlushHandle> = None;

    #[cfg(any(debug_assertions, feature = "error-trace"))]
    let base = tracing_subscriber::registry()
        .with(filter_layer)
        .with(tracing_error::ErrorLayer::default());
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    let base = tracing_subscriber::registry().with(filter_layer);

    #[cfg(target_os = "linux")]
    let journald_layer = if probe_journald {
        match crate::log_linux::build_production_journald_layer(app.name) {
            Ok(layer) => Some(layer),
            Err(err) => {
                journald_probe_error = Some(err.to_string());
                None
            }
        }
    } else {
        None
    };
    #[cfg(not(target_os = "linux"))]
    let journald_layer: Option<tracing_subscriber::layer::Identity> = {
        if probe_journald {
            journald_probe_error = Some("journald is only supported on Linux".to_owned());
        }
        None
    };

    #[cfg(feature = "file-sink")]
    let mut sinks = resolve_sinks(
        app.kind,
        &log_cfg,
        env_sinks.as_deref(),
        test_log_env,
        SinkProbe {
            stderr_is_tty_or_pipe,
            journal_stream_matches_stderr,
            journald_available: journald_layer.is_some(),
            file_sink_compiled: true,
        },
    );
    #[cfg(not(feature = "file-sink"))]
    let sinks = resolve_sinks(
        app.kind,
        &log_cfg,
        env_sinks.as_deref(),
        test_log_env,
        SinkProbe {
            stderr_is_tty_or_pipe,
            journal_stream_matches_stderr,
            journald_available: journald_layer.is_some(),
            file_sink_compiled: false,
        },
    );

    #[cfg(feature = "file-sink")]
    let (file_layer, file_sink_error, file_sink_non_blocking) = if sinks.file {
        match crate::file_sink::build_file_sink(app.name, app.kind, &log_cfg) {
            Ok(built) => {
                file_flush_handle = Some(built.flush);
                (Some(built.layer), None, built.non_blocking)
            }
            Err(err) => {
                sinks.file = false;
                sinks.active_names.retain(|&n| n != "file");
                (None, Some(err.to_string()), false)
            }
        }
    } else {
        (None, None, false)
    };
    #[cfg(not(feature = "file-sink"))]
    let (file_layer, file_sink_error, file_sink_non_blocking): (
        Option<tracing_subscriber::layer::Identity>,
        Option<String>,
        bool,
    ) = (None, None, false);

    let test_capture = if sinks.test_capture {
        Some(TestCaptureLayer::default())
    } else {
        None
    };
    #[cfg(feature = "timing")]
    let timing_layer = crate::timing::TimingLayer::new(*log_cfg.timing());
    #[cfg(not(feature = "timing"))]
    let timing_layer = tracing_subscriber::layer::Identity::new();
    let (fmt_layer, fmt_handle) = reload::Layer::new(build_fmt_layer(&log_cfg, sinks.stderr));
    let subscriber = base
        .with(fmt_layer)
        .with(journald_layer)
        .with(file_layer)
        .with(timing_layer.clone())
        .with(test_capture.clone());

    if let Err(err) = subscriber.try_init() {
        return Err(InitError::Subscriber {
            source: SubscriberError::try_init(err),
            trace: Trace::capture(),
        });
    }

    log::set_max_level(initial_max);

    let filter_reload: FilterReloadFn = Box::new(move |targets| filter_handle.reload(targets));
    let fmt_reload: FmtReloadFn =
        Box::new(move |cfg, enabled| fmt_handle.reload(build_fmt_layer(cfg, enabled)));

    install_panic_hook();

    drop(PROCESS_STATE.set(ProcessState {
        app_name: app.name,
        app_kind: app.kind,
        runtime_cfg: Mutex::new(rt_cfg.clone()),
    }));
    init_guard.commit();

    // Emit recorded init diagnostics right after try_init() (M1), guarded against re-entry (B3).
    if let Some((val, err_msg)) = bad_ouro_log {
        if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
            tracing::warn!(
                source = "env",
                text = %val,
                error = %err_msg,
                "malformed OURO_LOG ignored"
            );
        }
        if app.kind == AppKind::Cli {
            eprintln!("ouro-runtime: ignoring malformed OURO_LOG={val:?}: {err_msg}");
        }
    }
    if let Some(val) = bad_ouro_log_sinks
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
    {
        tracing::warn!(
            source = "env",
            env = "OURO_LOG_SINKS",
            text = %val,
            "malformed or empty OURO_LOG_SINKS ignored; falling back to configured sinks"
        );
    }
    if let Some(val) = bad_ouro_multicore
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
    {
        tracing::warn!(
            env = "OURO_MULTICORE",
            value = %val,
            "invalid OURO_MULTICORE ignored (expected 0 or 1)"
        );
    }
    #[cfg(feature = "file-sink")]
    if let Some(flush) = file_flush_handle {
        crate::file_sink::register_process_file_flush(flush);
    }
    if let Some(reason) = sinks.journald_fallback_reason
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
    {
        tracing::warn!(
            reason,
            error = ?journald_probe_error,
            active_sinks = ?sinks.active_names,
            "journald socket unavailable; fell back to alternate sink"
        );
    }
    if sinks.file_sink_feature_missing
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
    {
        tracing::warn!(
            feature = "file-sink",
            "file log sink requested but binary was built without feature `file-sink`"
        );
    }
    if let Some(err_msg) = file_sink_error
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
    {
        tracing::warn!(
            error = %err_msg,
            active_sinks = ?sinks.active_names,
            "file log sink unavailable; dropped file sink and kept remaining sinks"
        );
    }
    if file_sink_non_blocking && let Some(_log_guard) = RuntimeLogGuard::try_enter() {
        tracing::info!(
            thread = "tracing-appender",
            "non-blocking file sink writer thread enabled"
        );
    }
    if !ignored_sys_daemon_env.is_empty()
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
    {
        tracing::debug!(
            ignored_env = ?ignored_sys_daemon_env,
            "ignored OURO_* environment variables for SystemDaemon"
        );
    }

    let initial_ceiling = resolve_effective_cpu_ceiling(&rt_cfg, available_parallelism_or_one());
    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
        tracing::info!(
            app = app.name,
            version = app.version,
            kind = ?app.kind,
            sinks = ?sinks.active_names,
            level = log_cfg.level().as_str(),
            multicore = *rt_cfg.multicore(),
            cpu_ceiling = initial_ceiling,
            env_overrides = ?env_overrides,
            "runtime initialised"
        );
    }

    Ok(Runtime {
        app,
        stderr_enabled: sinks.stderr,
        #[cfg(not(feature = "multicore"))]
        multicore_warned: AtomicBool::new(false),
        inner: Mutex::new(RuntimeInner {
            log_cfg,
            rt_cfg,
            env_filter,
            env_multicore,
            debug_filter: None,
            filter_epoch: 0,
            applied_filter_epoch: 0,
            fmt_epoch: 0,
            applied_fmt_epoch: 0,
        }),
        filter_reload,
        fmt_reload,
        #[cfg(feature = "timing")]
        timing_layer,
        _test_capture: test_capture,
    })
}

impl Runtime {
    /// Apply updated `[log]` and `[runtime]` configuration sections.
    ///
    /// Hot keys take effect immediately via monotonic-epoch reload loops outside internal locks.
    /// Restart-only keys are reported in [`Applied::restart_required`].
    pub fn apply(&self, log: &LogConfig, rt: &RuntimeConfig) -> Result<Applied, ApplyError> {
        validate_log_filters(log)?;

        let mut changed = Vec::new();
        let mut restart_required = Vec::new();
        let effective_rt: RuntimeConfig;

        {
            let mut st = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            if st.log_cfg.level() != log.level() {
                changed.push("log.level");
                st.filter_epoch = st.filter_epoch.saturating_add(1);
            }
            if st.log_cfg.filters() != log.filters() {
                changed.push("log.filters");
                st.filter_epoch = st.filter_epoch.saturating_add(1);
            }
            if st.log_cfg.format() != log.format() {
                changed.push("log.format");
                st.fmt_epoch = st.fmt_epoch.saturating_add(1);
            }
            if st.log_cfg.ansi() != log.ansi() {
                changed.push("log.ansi");
                st.fmt_epoch = st.fmt_epoch.saturating_add(1);
            }
            if st.log_cfg.span_events() != log.span_events() {
                changed.push("log.span_events");
                st.fmt_epoch = st.fmt_epoch.saturating_add(1);
            }
            if st.log_cfg.timing() != log.timing() {
                changed.push("log.timing");
                #[cfg(feature = "timing")]
                {
                    st.filter_epoch = st.filter_epoch.saturating_add(1);
                }
            }
            if st.log_cfg.sinks() != log.sinks() {
                restart_required.push("log.sinks");
            }
            if st.log_cfg.file() != log.file() {
                restart_required.push("log.file");
            }

            // Respect OURO_MULTICORE env precedence if set at init.
            let mut eff = rt.clone();
            if let Some(mc) = st.env_multicore {
                eff.set_multicore(mc);
            }

            // All 9 hot runtime keys (M2):
            if st.rt_cfg.multicore() != eff.multicore() {
                changed.push("runtime.multicore");
            }
            if st.rt_cfg.parallel_min_items() != eff.parallel_min_items() {
                changed.push("runtime.parallel_min_items");
            }
            if st.rt_cfg.shutdown_timeout_ms() != eff.shutdown_timeout_ms() {
                changed.push("runtime.shutdown_timeout_ms");
            }
            if st.rt_cfg.serial_restarts() != eff.serial_restarts() {
                changed.push("runtime.serial_restarts");
            }
            if st.rt_cfg.exit_flush_ms() != eff.exit_flush_ms() {
                changed.push("runtime.exit_flush_ms");
            }
            if st.rt_cfg.gpu_fault_limit() != eff.gpu_fault_limit() {
                changed.push("runtime.gpu_fault_limit");
            }
            if st.rt_cfg.gpu_fault_window_s() != eff.gpu_fault_window_s() {
                changed.push("runtime.gpu_fault_window_s");
            }
            if st.rt_cfg.idle_poll_floor_ms() != eff.idle_poll_floor_ms() {
                changed.push("runtime.idle_poll_floor_ms");
            }
            if st.rt_cfg.slow_poll_warn_ms() != eff.slow_poll_warn_ms() {
                changed.push("runtime.slow_poll_warn_ms");
            }

            // All 5 restart runtime keys (M2):
            if st.rt_cfg.threads() != eff.threads() {
                restart_required.push("runtime.threads");
            }
            if st.rt_cfg.async_workers() != eff.async_workers() {
                restart_required.push("runtime.async_workers");
            }
            if st.rt_cfg.blocking_max() != eff.blocking_max() {
                restart_required.push("runtime.blocking_max");
            }
            if st.rt_cfg.keepalive_ms() != eff.keepalive_ms() {
                restart_required.push("runtime.keepalive_ms");
            }
            if st.rt_cfg.worker_ready_ms() != eff.worker_ready_ms() {
                restart_required.push("runtime.worker_ready_ms");
            }

            st.log_cfg = log.clone();
            st.rt_cfg = eff.clone();
            effective_rt = eff;
        }

        // Converge outside Runtime::inner lock (D2B-F4).
        self.converge_filters()?;
        self.converge_fmt()?;
        #[cfg(feature = "timing")]
        self.timing_layer.set_enabled(*log.timing());
        update_process_runtime_config(&effective_rt);

        #[cfg(not(feature = "multicore"))]
        if (*effective_rt.multicore() || *effective_rt.async_workers() > 1)
            && self
                .multicore_warned
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
        {
            tracing::warn!(
                reason = "feature_off",
                "multicore requested but unavailable"
            );
        }

        let eff_ceiling =
            resolve_effective_cpu_ceiling(&effective_rt, available_parallelism_or_one());
        if !changed.is_empty()
            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
        {
            tracing::info!(
                changed = ?changed,
                log_max_level = %log::max_level(),
                cpu_ceiling = eff_ceiling,
                "config applied with changes"
            );
        }

        Ok(Applied {
            changed,
            restart_required,
        })
    }

    /// Override the active log filter in memory (highest precedence), or clear it with `None`.
    ///
    /// Returns [`ApplyError::UnsupportedForKind`] for [`AppKind::SystemDaemon`].
    pub fn set_debug_filter(&self, filter: Option<&str>) -> Result<(), ApplyError> {
        if self.app.kind == AppKind::SystemDaemon {
            return Err(ApplyError::UnsupportedForKind {
                kind: AppKind::SystemDaemon,
                trace: Trace::capture(),
            });
        }

        let parsed = match filter {
            Some(text) => Some(parse_filter_str(text)?),
            None => None,
        };

        {
            let mut st = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st.debug_filter = parsed;
            st.filter_epoch = st.filter_epoch.saturating_add(1);
        }

        self.converge_filters()
    }

    fn converge_filters(&self) -> Result<(), ApplyError> {
        loop {
            let (epoch, targets) = {
                let st = self
                    .inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if st.applied_filter_epoch == st.filter_epoch {
                    return Ok(());
                }
                (
                    st.filter_epoch,
                    build_targets(
                        &st.log_cfg,
                        st.env_filter.as_ref(),
                        st.debug_filter.as_ref(),
                    ),
                )
            };

            let max = max_log_level(&targets);
            (self.filter_reload)(targets).map_err(|err| ApplyError::Reload {
                source: ReloadError::new(err),
                trace: Trace::capture(),
            })?;
            log::set_max_level(max);

            let mut st = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if epoch > st.applied_filter_epoch {
                st.applied_filter_epoch = epoch;
            }
            if st.applied_filter_epoch == st.filter_epoch {
                return Ok(());
            }
        }
    }

    fn converge_fmt(&self) -> Result<(), ApplyError> {
        loop {
            let (epoch, cfg_snapshot) = {
                let st = self
                    .inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if st.applied_fmt_epoch == st.fmt_epoch {
                    return Ok(());
                }
                (st.fmt_epoch, st.log_cfg.clone())
            };

            (self.fmt_reload)(&cfg_snapshot, self.stderr_enabled).map_err(|err| {
                ApplyError::Reload {
                    source: ReloadError::new(err),
                    trace: Trace::capture(),
                }
            })?;

            let mut st = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if epoch > st.applied_fmt_epoch {
                st.applied_fmt_epoch = epoch;
            }
            if st.applied_fmt_epoch == st.fmt_epoch {
                return Ok(());
            }
        }
    }

    /// Snapshot recorded `ouro_perf` span timings (for `ouro debug timing`).
    #[cfg(feature = "timing")]
    #[must_use]
    pub fn timing_snapshot(&self) -> Vec<crate::timing::SpanTiming> {
        self.timing_layer.snapshot()
    }

    /// Clear accumulated `ouro_perf` span timing counters.
    #[cfg(feature = "timing")]
    pub fn reset_timing(&self) {
        self.timing_layer.reset();
    }

    /// Shut down the process executor cleanly within `runtime.shutdown_timeout_ms`.
    ///
    /// If called from a runtime thread (`ouro-async`, active `block_on_local`, or blocking pool),
    /// closes admission, logs an error with the caller location, signals `ouro-async` without
    /// joining, and returns `ShutdownReport { timed_out: true, live_jobs >= 1 }`.
    #[track_caller]
    pub fn shutdown(self) -> ShutdownReport {
        let report = exec_state::shutdown_process(Location::caller());
        #[cfg(feature = "timing")]
        self.timing_layer.emit_summary();
        #[cfg(feature = "file-sink")]
        crate::file_sink::flush_process_file_sink();
        report
    }
}
