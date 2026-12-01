//! Process initialisation (`init`), hot reload (`Runtime::apply`/`set_debug_filter`), and shutdown.

use core::panic::Location;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock};

use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::reload;
use tracing_subscriber::util::SubscriberInitExt;

use crate::config::{LogConfig, RuntimeConfig};
use crate::error::Trace;
use crate::errors::{ApplyError, InitError, ReloadError, SubscriberError};
use crate::exec_state;
use crate::logging::{
    TestCaptureLayer, build_fmt_layer, build_targets, max_log_level, parse_filter_str,
    resolve_sinks, validate_log_filters,
};
use crate::tls::{PanicHookGuard, RuntimeLogGuard};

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
    multicore_warned: AtomicBool,
    inner: Mutex<RuntimeInner>,
    filter_reload: FilterReloadFn,
    fmt_reload: FmtReloadFn,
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
    let mut env_overrides: Vec<&'static str> = Vec::new();
    let mut env_filter: Option<Targets> = None;
    let mut env_multicore: Option<bool> = None;
    let mut env_sinks: Option<String> = None;
    let mut test_log_env = false;
    let mut bad_ouro_log: Option<(String, String)> = None;
    let mut bad_ouro_multicore: Option<String> = None;
    let mut ignored_sys_daemon_env: Vec<String> = Vec::new();

    if app.kind == AppKind::SystemDaemon {
        for (k, _) in std::env::vars_os() {
            if let Some(name) = k.to_str()
                && name.starts_with("OURO_")
            {
                ignored_sys_daemon_env.push(name.to_owned());
            }
        }
        ignored_sys_daemon_env.sort();
    } else {
        if let Ok(val) = std::env::var("OURO_LOG") {
            match parse_filter_str(&val) {
                Ok(parsed) => {
                    env_filter = Some(parsed);
                    env_overrides.push("OURO_LOG");
                }
                Err(err) => {
                    bad_ouro_log = Some((val, err.to_string()));
                }
            }
        }
        if let Ok(val) = std::env::var("OURO_LOG_SINKS") {
            env_sinks = Some(val);
            env_overrides.push("OURO_LOG_SINKS");
        }
        if let Ok(val) = std::env::var("OURO_MULTICORE") {
            if val == "1" {
                rt_cfg.set_multicore(true);
                env_multicore = Some(true);
                env_overrides.push("OURO_MULTICORE");
            } else if val == "0" {
                rt_cfg.set_multicore(false);
                env_multicore = Some(false);
                env_overrides.push("OURO_MULTICORE");
            } else {
                bad_ouro_multicore = Some(val);
            }
        }
        if std::env::var("OURO_TEST_LOG").is_ok_and(|v| v == "1") {
            test_log_env = true;
        }
    }

    let sinks = resolve_sinks(app.kind, &log_cfg, env_sinks.as_deref(), test_log_env);
    let initial_targets = build_targets(&log_cfg, env_filter.as_ref(), None);
    let initial_max = max_log_level(&initial_targets);

    let (filter_layer, filter_handle) = reload::Layer::new(initial_targets);
    let test_capture = if sinks.test_capture {
        Some(TestCaptureLayer::default())
    } else {
        None
    };

    #[cfg(any(debug_assertions, feature = "error-trace"))]
    let (subscriber, fmt_handle) = {
        let base = tracing_subscriber::registry()
            .with(filter_layer)
            .with(tracing_error::ErrorLayer::default());
        let (fmt_layer, fmt_handle) = reload::Layer::new(build_fmt_layer(&log_cfg, sinks.stderr));
        (base.with(fmt_layer).with(test_capture.clone()), fmt_handle)
    };

    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    let (subscriber, fmt_handle) = {
        let base = tracing_subscriber::registry().with(filter_layer);
        let (fmt_layer, fmt_handle) = reload::Layer::new(build_fmt_layer(&log_cfg, sinks.stderr));
        (base.with(fmt_layer).with(test_capture.clone()), fmt_handle)
    };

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
    if let Some(val) = bad_ouro_multicore
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
    {
        tracing::warn!(
            env = "OURO_MULTICORE",
            value = %val,
            "invalid OURO_MULTICORE ignored (expected 0 or 1)"
        );
    }
    if !sinks.unimplemented.is_empty()
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
    {
        tracing::warn!(
            unimplemented_sinks = ?sinks.unimplemented,
            fell_back_to_stderr = sinks.fell_back_to_stderr,
            "requested log sink(s) not implemented in Slice 1a"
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

    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
        tracing::info!(
            app = app.name,
            version = app.version,
            kind = ?app.kind,
            sinks = ?sinks.active_names,
            level = log_cfg.level().as_str(),
            multicore = *rt_cfg.multicore(),
            cpu_ceiling = 1usize,
            env_overrides = ?env_overrides,
            "runtime initialised"
        );
    }

    Ok(Runtime {
        app,
        stderr_enabled: sinks.stderr,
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
        _test_capture: test_capture,
    })
}

fn install_panic_hook() {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if let Some(_guard) = PanicHookGuard::try_enter()
            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
        {
            let thread = std::thread::current();
            let thread_name = thread.name().unwrap_or("<unnamed>");
            let location = info
                .location()
                .map_or_else(|| "<unknown>".to_owned(), ToString::to_string);
            let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
                (*s).to_owned()
            } else if let Some(s) = info.payload().downcast_ref::<String>() {
                s.clone()
            } else {
                "<non-string panic payload>".to_owned()
            };
            drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || {
                    tracing::error!(
                        target: "panic",
                        thread = thread_name,
                        location = %location,
                        payload = %payload,
                        "panic captured"
                    );
                },
            )));
        }
        prev(info);
    }));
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
        update_process_runtime_config(&effective_rt);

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

        if !changed.is_empty()
            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
        {
            tracing::info!(
                changed = ?changed,
                log_max_level = %log::max_level(),
                cpu_ceiling = 1usize,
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

    /// Shut down the process executor cleanly within `runtime.shutdown_timeout_ms`.
    ///
    /// If called from a runtime thread (`ouro-async`, active `block_on_local`, or blocking pool),
    /// closes admission, logs an error with the caller location, signals `ouro-async` without
    /// joining, and returns `ShutdownReport { timed_out: true, live_jobs >= 1 }`.
    #[track_caller]
    pub fn shutdown(self) -> ShutdownReport {
        exec_state::shutdown_process(Location::caller())
    }
}
