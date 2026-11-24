//! Process bootstrap (`init`), hot config application (`Runtime::apply`),
//! debug log filter override, panic hook, and orderly shutdown (CORE-010).

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::reload;
use tracing_subscriber::util::SubscriberInitExt;

use crate::config::{BudgetWarning, LogConfig, RuntimeConfig, ThreadBudget, derive_thread_budget};
use crate::error::Trace;
use crate::errors::{ApplyError, InitError, RunError};
#[cfg(test)]
use crate::log_setup::CapturedEvent;
use crate::log_setup::{
    TestCaptureLayer, effective_targets, max_log_level, parse_env_overrides, parse_targets,
};

/// Static identity of the running Ouro application.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppInfo {
    /// Short application identifier.
    pub name: &'static str,
    /// SemVer version string.
    pub version: &'static str,
    /// Runtime category governing sink and environment policy.
    pub kind: AppKind,
}

/// Application category governing automatic log sinks and environment rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppKind {
    /// Graphical desktop application.
    Gui,
    /// Terminal user interface (never writes logs to stderr).
    Tui,
    /// Command-line utility.
    Cli,
    /// User-session daemon.
    UserDaemon,
    /// System/privileged daemon (ignores `OURO_*` env vars, no `Debug1`).
    SystemDaemon,
    /// Test harness binary (in-memory event capture sink).
    Test,
}

impl AppKind {
    #[must_use]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Gui => "gui",
            Self::Tui => "tui",
            Self::Cli => "cli",
            Self::UserDaemon => "user_daemon",
            Self::SystemDaemon => "system_daemon",
            Self::Test => "test",
        }
    }
}

/// Outcome of [`Runtime::apply`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Applied {
    /// Configuration keys whose effective value changed.
    pub changed: Vec<&'static str>,
    /// Changed keys that require a process restart to take full effect.
    pub restart_required: Vec<&'static str>,
    /// Active thread budget after applying the configuration.
    pub budget: ThreadBudget,
}

/// Outcome of [`Runtime::shutdown`].
#[derive(Debug)]
pub struct ShutdownReport {
    /// Whether runtime shutdown reached `runtime.shutdown_timeout_ms` with live work remaining.
    pub timed_out: bool,
    /// Number of jobs still live when shutdown completed.
    pub live_jobs: usize,
    /// Typed error when `shutdown` was called improperly (for example on an async worker, R10).
    pub error: Option<RunError>,
}

type ReloadFn = Box<dyn Fn(Targets) -> Result<(), reload::Error> + Send + Sync>;

pub(crate) struct ProcessState {
    #[expect(dead_code, reason = "read by slice 3 relaunch and gpu_faults")]
    pub(crate) app: AppInfo,
    pub(crate) shutting_down: AtomicBool,
    pub(crate) blocking_max: AtomicU32,
    pub(crate) keepalive_ms: AtomicU32,
    pub(crate) shutdown_timeout_ms: AtomicU32,
    pub(crate) serial_restarts: AtomicU8,
    pub(crate) slow_poll_warn_ms: AtomicU32,
    pub(crate) budget: Mutex<ThreadBudget>,
}

static PROCESS_STATE: OnceLock<ProcessState> = OnceLock::new();
static INITIALISED: AtomicBool = AtomicBool::new(false);

pub(crate) fn process_state() -> Option<&'static ProcessState> {
    PROCESS_STATE.get()
}

pub(crate) fn is_shutting_down() -> bool {
    PROCESS_STATE
        .get()
        .is_some_and(|s| s.shutting_down.load(Ordering::Acquire))
}

struct RuntimeInner {
    app: AppInfo,
    env_filter: Option<Targets>,
    env_multicore: Option<bool>,
    debug_filter: Option<Targets>,
    log_cfg: LogConfig,
    rt_cfg: RuntimeConfig,
    reload: ReloadFn,
}

/// Live runtime handle returned by [`init`].
pub struct Runtime {
    inner: Mutex<RuntimeInner>,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "internal AppKind::Test capture layer; OQ-3 pending for ouro-test"
        )
    )]
    test_capture: Option<TestCaptureLayer>,
}

thread_local! {
    static IN_PANIC_HOOK: Cell<bool> = const { Cell::new(false) };
}

struct PanicHookGuard;

impl Drop for PanicHookGuard {
    fn drop(&mut self) {
        IN_PANIC_HOOK.set(false);
    }
}

fn install_panic_hook() {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if IN_PANIC_HOOK.get() {
            prev(info);
            return;
        }
        IN_PANIC_HOOK.set(true);
        let _guard = PanicHookGuard;

        let current = std::thread::current();
        let thread = current.name().unwrap_or("<unnamed>");
        let location = info.location().map_or_else(
            || "<unknown>".to_owned(),
            |loc| format!("{}:{}:{}", loc.file(), loc.line(), loc.column()),
        );
        let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
            *s
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.as_str()
        } else {
            "<non-string panic payload>"
        };
        tracing::error!(
            target: "panic",
            thread = %thread,
            location = %location,
            payload = %payload,
            "panic captured"
        );
        prev(info);
    }));
}

fn install_subscriber(
    kind: AppKind,
    initial_targets: Targets,
    test_log_stderr: bool,
) -> Result<(ReloadFn, Option<TestCaptureLayer>), InitError> {
    let (filter_layer, handle) = reload::Layer::new(initial_targets);

    match kind {
        AppKind::Test => {
            let capture = TestCaptureLayer::default();
            let capture_clone = capture.clone();
            let registry = tracing_subscriber::registry();

            #[cfg(any(debug_assertions, feature = "error-trace"))]
            let registry = registry.with(tracing_error::ErrorLayer::default());

            if test_log_stderr {
                let fmt_layer = tracing_subscriber::fmt::layer()
                    .compact()
                    .with_writer(std::io::stderr);
                registry
                    .with(filter_layer)
                    .with(capture_clone)
                    .with(fmt_layer)
                    .try_init()
                    .map_err(|source| InitError::Subscriber {
                        source,
                        trace: Trace::capture(),
                    })?;
            } else {
                registry
                    .with(filter_layer)
                    .with(capture_clone)
                    .try_init()
                    .map_err(|source| InitError::Subscriber {
                        source,
                        trace: Trace::capture(),
                    })?;
            }

            let reload_fn: ReloadFn = Box::new(move |targets| handle.reload(targets));
            Ok((reload_fn, Some(capture)))
        }
        AppKind::Tui => {
            // TUI never writes logs to stderr (CORE-010 acceptance 3; journald/file in slice 3).
            let registry = tracing_subscriber::registry();

            #[cfg(any(debug_assertions, feature = "error-trace"))]
            let registry = registry.with(tracing_error::ErrorLayer::default());

            registry
                .with(filter_layer)
                .try_init()
                .map_err(|source| InitError::Subscriber {
                    source,
                    trace: Trace::capture(),
                })?;

            let reload_fn: ReloadFn = Box::new(move |targets| handle.reload(targets));
            Ok((reload_fn, None))
        }
        AppKind::Gui | AppKind::Cli | AppKind::UserDaemon | AppKind::SystemDaemon => {
            let registry = tracing_subscriber::registry();

            #[cfg(any(debug_assertions, feature = "error-trace"))]
            let registry = registry.with(tracing_error::ErrorLayer::default());

            let fmt_layer = tracing_subscriber::fmt::layer()
                .compact()
                .with_writer(std::io::stderr);
            registry
                .with(filter_layer)
                .with(fmt_layer)
                .try_init()
                .map_err(|source| InitError::Subscriber {
                    source,
                    trace: Trace::capture(),
                })?;

            let reload_fn: ReloadFn = Box::new(move |targets| handle.reload(targets));
            Ok((reload_fn, None))
        }
    }
}

/// Initialise the process-wide tracing subscriber, `log` bridge, panic hook,
/// and runtime configuration slot. Starts no threads.
///
/// ```no_run
/// let app = ouro_runtime::AppInfo {
///     name: "demo",
///     version: "0.1.0",
///     kind: ouro_runtime::AppKind::Cli,
/// };
/// let rt = ouro_runtime::init(app)?;
/// let _report = rt.shutdown();
/// # Ok::<(), ouro_runtime::InitError>(())
/// ```
pub fn init(app: AppInfo) -> Result<Runtime, InitError> {
    if INITIALISED
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return Err(InitError::AlreadyInitialised {
            trace: Trace::capture(),
        });
    }

    let env = parse_env_overrides(app.kind, |k| std::env::var_os(k));
    let mut non_unicode_test_log = false;
    let test_log_stderr = if app.kind == AppKind::Test {
        match std::env::var_os("OURO_TEST_LOG") {
            Some(raw) => match raw.into_string() {
                Ok(val) => val == "1",
                Err(_) => {
                    non_unicode_test_log = true;
                    false
                }
            },
            None => false,
        }
    } else {
        false
    };

    let log_cfg = LogConfig::default();
    let rt_cfg = RuntimeConfig::default();
    let targets = effective_targets(None, env.log_filter.as_ref(), &log_cfg);
    let max_level = max_log_level(&targets);

    let (reload, test_capture) = match install_subscriber(app.kind, targets, test_log_stderr) {
        Ok(res) => res,
        Err(err) => {
            INITIALISED.store(false, Ordering::Release);
            return Err(err);
        }
    };

    // `SubscriberInitExt::try_init` installs the `tracing-log` bridge automatically
    // when the `tracing-log` feature of `tracing-subscriber` is enabled.
    log::set_max_level(max_level);

    install_panic_hook();

    let (budget, budget_warnings) = derive_thread_budget(
        &rt_cfg,
        false,
        env.multicore,
        std::thread::available_parallelism(),
    );

    let state = ProcessState {
        app,
        shutting_down: AtomicBool::new(false),
        blocking_max: AtomicU32::new(u32::from(*rt_cfg.blocking_max())),
        keepalive_ms: AtomicU32::new(*rt_cfg.keepalive_ms()),
        shutdown_timeout_ms: AtomicU32::new(*rt_cfg.shutdown_timeout_ms()),
        serial_restarts: AtomicU8::new(*rt_cfg.serial_restarts()),
        slow_poll_warn_ms: AtomicU32::new(*rt_cfg.slow_poll_warn_ms()),
        budget: Mutex::new(budget),
    };
    if PROCESS_STATE.set(state).is_err() {
        tracing::debug!("process state already populated");
    }

    if let Some((bad, err)) = &env.log_filter_invalid {
        tracing::warn!(source = "env", text = %bad, error = %err, "malformed filter string");
    }
    for name in &env.non_unicode_names {
        tracing::warn!(var = name, "ignoring non-UTF-8 OURO_* environment variable");
    }
    if non_unicode_test_log {
        tracing::warn!(
            var = "OURO_TEST_LOG",
            "ignoring non-UTF-8 OURO_* environment variable"
        );
    }
    if !env.ignored_for_system.is_empty() {
        tracing::debug!(
            ignored = ?env.ignored_for_system,
            "ignoring OURO_* environment variables for system daemon"
        );
    }
    for warn in budget_warnings {
        emit_budget_warning(warn);
    }

    tracing::info!(
        app = app.name,
        version = app.version,
        kind = app.kind.as_str(),
        level = log_cfg.level().as_str(),
        multicore = budget.parallel,
        cpu_ceiling = budget.cpu_ceiling.get(),
        env_overrides = ?env.applied_names,
        "runtime initialised"
    );

    Ok(Runtime {
        inner: Mutex::new(RuntimeInner {
            app,
            env_filter: env.log_filter,
            env_multicore: env.multicore,
            debug_filter: None,
            log_cfg,
            rt_cfg,
            reload,
        }),
        test_capture,
    })
}

fn emit_budget_warning(warning: BudgetWarning) {
    match warning {
        BudgetWarning::MulticoreFeatureOff => {
            tracing::warn!(
                reason = "feature_off",
                setting = "runtime.multicore",
                "multicore requested without multicore feature"
            );
        }
        BudgetWarning::AsyncWorkersFeatureOff => {
            tracing::warn!(
                reason = "feature_off",
                setting = "runtime.async_workers",
                "async_workers > 1 requested without multicore feature"
            );
        }
        BudgetWarning::ParallelismProbeFailed(source) => {
            tracing::warn!(
                error = %source,
                setting = "runtime.threads",
                "available_parallelism probe failed; defaulting cpu_ceiling to 1"
            );
        }
    }
}

fn diff_configs(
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

impl Runtime {
    /// Apply updated logging and runtime configuration (idempotent).
    ///
    /// ```no_run
    /// # let app = ouro_runtime::AppInfo { name: "demo", version: "0.1.0", kind: ouro_runtime::AppKind::Test };
    /// # let rt = ouro_runtime::init(app).unwrap();
    /// let applied = rt.apply(&ouro_runtime::LogConfig::default(), &ouro_runtime::RuntimeConfig::default())?;
    /// assert!(!applied.budget.parallel);
    /// # Ok::<(), ouro_runtime::ApplyError>(())
    /// ```
    pub fn apply(&self, log: &LogConfig, rt: &RuntimeConfig) -> Result<Applied, ApplyError> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let (changed, restart_required) = diff_configs(&guard.log_cfg, log, &guard.rt_cfg, rt);
        let targets =
            effective_targets(guard.debug_filter.as_ref(), guard.env_filter.as_ref(), log);
        let max_level = max_log_level(&targets);

        (guard.reload)(targets).map_err(|source| ApplyError::Reload {
            source,
            trace: Trace::capture(),
        })?;
        log::set_max_level(max_level);

        let (budget, warnings) = derive_thread_budget(
            rt,
            false,
            guard.env_multicore,
            std::thread::available_parallelism(),
        );

        if let Some(state) = PROCESS_STATE.get() {
            state
                .shutdown_timeout_ms
                .store(*rt.shutdown_timeout_ms(), Ordering::Relaxed);
            state
                .serial_restarts
                .store(*rt.serial_restarts(), Ordering::Relaxed);
            state
                .slow_poll_warn_ms
                .store(*rt.slow_poll_warn_ms(), Ordering::Relaxed);
            state
                .blocking_max
                .store(u32::from(*rt.blocking_max()), Ordering::Relaxed);
            state
                .keepalive_ms
                .store(*rt.keepalive_ms(), Ordering::Relaxed);
            *state
                .budget
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = budget;
        }

        guard.log_cfg = log.clone();
        guard.rt_cfg = rt.clone();
        drop(guard);

        for warn in warnings {
            emit_budget_warning(warn);
        }

        if !changed.is_empty() {
            tracing::info!(
                changed = ?changed,
                log_max_level = %max_level,
                cpu_ceiling = budget.cpu_ceiling.get(),
                "config applied with changes"
            );
        }

        Ok(Applied {
            changed,
            restart_required,
            budget,
        })
    }

    /// Set or clear the in-memory `Debug1` log filter override.
    ///
    /// Refused for [`AppKind::SystemDaemon`] (ruling R9). A malformed filter string
    /// keeps the previous filter active, logs a warning, and returns [`ApplyError::InvalidFilter`].
    ///
    /// ```no_run
    /// # let app = ouro_runtime::AppInfo { name: "demo", version: "0.1.0", kind: ouro_runtime::AppKind::Test };
    /// # let rt = ouro_runtime::init(app).unwrap();
    /// rt.set_debug_filter(Some("debug"))?;
    /// rt.set_debug_filter(None)?;
    /// # Ok::<(), ouro_runtime::ApplyError>(())
    /// ```
    pub fn set_debug_filter(&self, filter: Option<&str>) -> Result<(), ApplyError> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        if guard.app.kind == AppKind::SystemDaemon {
            return Err(ApplyError::UnsupportedForKind {
                kind: guard.app.kind.as_str(),
                trace: Trace::capture(),
            });
        }

        let parsed = match filter {
            Some(text) => match parse_targets(text) {
                Ok(t) => Some(t),
                Err(err) => {
                    drop(guard);
                    tracing::warn!(source = "debug", text = %text, error = %err, "malformed filter string");
                    return Err(ApplyError::InvalidFilter {
                        text: text.to_owned(),
                        source: err.into_source(),
                        trace: Trace::capture(),
                    });
                }
            },
            None => None,
        };

        let targets = effective_targets(parsed.as_ref(), guard.env_filter.as_ref(), &guard.log_cfg);
        let max_level = max_log_level(&targets);

        (guard.reload)(targets).map_err(|source| ApplyError::Reload {
            source,
            trace: Trace::capture(),
        })?;
        log::set_max_level(max_level);
        guard.debug_filter = parsed;
        Ok(())
    }

    #[cfg(test)]
    #[must_use]
    #[expect(dead_code, reason = "internal test hook; OQ-3 pending for ouro-test")]
    pub(crate) fn captured_events(&self) -> Vec<CapturedEvent> {
        self.test_capture
            .as_ref()
            .map_or_else(Vec::new, TestCaptureLayer::snapshot)
    }

    #[cfg(test)]
    #[expect(dead_code, reason = "internal test hook; OQ-3 pending for ouro-test")]
    pub(crate) fn clear_captured_events(&self) {
        if let Some(capture) = &self.test_capture {
            capture.clear();
        }
    }

    /// Shut down the runtime and any started executor within `runtime.shutdown_timeout_ms`.
    ///
    /// ```no_run
    /// # let app = ouro_runtime::AppInfo { name: "demo", version: "0.1.0", kind: ouro_runtime::AppKind::Test };
    /// # let rt = ouro_runtime::init(app).unwrap();
    /// let report = rt.shutdown();
    /// assert!(!report.timed_out);
    /// ```
    #[must_use]
    #[track_caller]
    pub fn shutdown(self) -> ShutdownReport {
        let timeout = PROCESS_STATE.get().map_or(Duration::from_secs(1), |state| {
            Duration::from_millis(u64::from(state.shutdown_timeout_ms.load(Ordering::Relaxed)))
        });
        crate::exec::shutdown_executor(timeout, std::panic::Location::caller())
    }
}
