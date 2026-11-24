//! Tracing filter parsing, precedence resolution, `log` max-level calculation, and test capture.

use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing_subscriber::Layer;
use tracing_subscriber::filter::{LevelFilter, Targets};

use crate::AppKind;
use crate::config::LogConfig;

/// One tracing event captured by the in-memory `AppKind::Test` sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedEvent {
    /// Event severity (`"ERROR"`, `"WARN"`, `"INFO"`, `"DEBUG"`, `"TRACE"`).
    pub level: String,
    /// Event target path.
    pub target: String,
    /// Recorded structured fields `(name, formatted_value)`.
    pub fields: Vec<(String, String)>,
}

impl CapturedEvent {
    /// Look up the first recorded value of field `name`.
    ///
    /// ```
    /// let ev = ouro_runtime::CapturedEvent {
    ///     level: "INFO".to_owned(),
    ///     target: "demo".to_owned(),
    ///     fields: vec![("message".to_owned(), "hello".to_owned())],
    /// };
    /// assert_eq!(ev.field("message"), Some("hello"));
    /// ```
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

/// Environment overrides parsed once at `init`.
#[derive(Debug, Default)]
pub struct EnvOverrides {
    /// Parsed `OURO_LOG` targets filter, when valid and allowed for the app kind.
    pub log_filter: Option<Targets>,
    /// Raw malformed `OURO_LOG` string, when rejected.
    pub log_filter_invalid: Option<String>,
    /// Raw `OURO_LOG_SINKS` string, when present and allowed.
    pub log_sinks: Option<String>,
    /// Parsed `OURO_MULTICORE` boolean (`0`/`1`/`true`/`false`), when valid and allowed.
    pub multicore: Option<bool>,
    /// `OURO_*` variable names present in the environment but ignored for `SystemDaemon`.
    pub ignored_for_system: Vec<&'static str>,
    /// `OURO_*` variable names actually read and applied.
    pub applied_names: Vec<&'static str>,
}

/// Parse a `Targets` directive string (for `OURO_LOG` or `set_debug_filter`).
///
/// ```
/// let parsed = ouro_runtime::log_setup::parse_targets("info,ouro_ipc=trace")?;
/// assert_eq!(
///     ouro_runtime::log_setup::max_log_level(&parsed),
///     log::LevelFilter::Trace,
/// );
/// # Ok::<(), String>(())
/// ```
pub fn parse_targets(text: &str) -> Result<Targets, String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err("filter string must not be empty".to_owned());
    }
    Targets::from_str(trimmed).map_err(|err| err.to_string())
}

/// Build `Targets` from a [`LogConfig`].
///
/// ```
/// let cfg = ouro_runtime::LogConfig::default().with_level(ouro_runtime::Level::Warn);
/// let targets = ouro_runtime::log_setup::build_targets(&cfg);
/// assert_eq!(
///     ouro_runtime::log_setup::max_log_level(&targets),
///     log::LevelFilter::Warn,
/// );
/// ```
#[must_use]
pub fn build_targets(config: &LogConfig) -> Targets {
    let mut targets = Targets::new().with_default(config.level().to_tracing_filter());
    for (target, level) in config.filters().iter() {
        targets = targets.with_target(target, level.to_tracing_filter());
    }
    targets
}

/// Resolve the effective `Targets` following precedence:
/// `Debug1` > `OURO_LOG` > `LogConfig` (which carries config files > compiled defaults).
///
/// ```
/// let cfg = ouro_runtime::LogConfig::default().with_level(ouro_runtime::Level::Error);
/// let targets = ouro_runtime::log_setup::effective_targets(None, None, &cfg);
/// assert_eq!(
///     ouro_runtime::log_setup::max_log_level(&targets),
///     log::LevelFilter::Error,
/// );
/// ```
#[must_use]
pub fn effective_targets(
    debug_override: Option<&Targets>,
    env_override: Option<&Targets>,
    config: &LogConfig,
) -> Targets {
    if let Some(debug) = debug_override {
        return debug.clone();
    }
    if let Some(env) = env_override {
        return env.clone();
    }
    build_targets(config)
}

const fn tracing_to_log_level(level: LevelFilter) -> log::LevelFilter {
    match level {
        LevelFilter::OFF => log::LevelFilter::Off,
        LevelFilter::ERROR => log::LevelFilter::Error,
        LevelFilter::WARN => log::LevelFilter::Warn,
        LevelFilter::INFO => log::LevelFilter::Info,
        LevelFilter::DEBUG => log::LevelFilter::Debug,
        LevelFilter::TRACE => log::LevelFilter::Trace,
    }
}

/// Compute the most verbose `log::LevelFilter` enabled by `targets`.
///
/// ```
/// use tracing_subscriber::filter::{LevelFilter, Targets};
/// let targets = Targets::new()
///     .with_default(LevelFilter::WARN)
///     .with_target("ouro_ipc", LevelFilter::TRACE);
/// assert_eq!(ouro_runtime::log_setup::max_log_level(&targets), log::LevelFilter::Trace);
/// ```
#[must_use]
pub fn max_log_level(targets: &Targets) -> log::LevelFilter {
    let mut max = targets
        .default_level()
        .map_or(log::LevelFilter::Off, tracing_to_log_level);
    for (_, level) in targets.iter() {
        let mapped = tracing_to_log_level(level);
        if mapped > max {
            max = mapped;
        }
    }
    max
}

fn parse_bool_env(raw: &str) -> Option<bool> {
    match raw.trim() {
        "1" | "true" | "TRUE" | "yes" => Some(true),
        "0" | "false" | "FALSE" | "no" => Some(false),
        _ => None,
    }
}

/// Parse `OURO_LOG`, `OURO_LOG_SINKS`, and `OURO_MULTICORE` using `env_lookup`.
///
/// `AppKind::SystemDaemon` ignores all `OURO_*` environment variables (ruling R9).
///
/// ```
/// let overrides = ouro_runtime::log_setup::parse_env_overrides(
///     ouro_runtime::AppKind::Cli,
///     |_| None,
/// );
/// assert!(overrides.applied_names.is_empty());
/// ```
#[must_use]
pub fn parse_env_overrides(
    kind: AppKind,
    env_lookup: impl Fn(&str) -> Option<String>,
) -> EnvOverrides {
    const NAMES: [&str; 3] = ["OURO_LOG", "OURO_LOG_SINKS", "OURO_MULTICORE"];

    let mut out = EnvOverrides::default();
    if kind == AppKind::SystemDaemon {
        for name in NAMES {
            if env_lookup(name).is_some() {
                out.ignored_for_system.push(name);
            }
        }
        return out;
    }

    if let Some(raw_log) = env_lookup("OURO_LOG") {
        match parse_targets(&raw_log) {
            Ok(targets) => {
                out.log_filter = Some(targets);
                out.applied_names.push("OURO_LOG");
            }
            Err(_) => {
                out.log_filter_invalid = Some(raw_log);
            }
        }
    }

    if let Some(raw_sinks) = env_lookup("OURO_LOG_SINKS")
        && !raw_sinks.trim().is_empty()
    {
        out.log_sinks = Some(raw_sinks);
        out.applied_names.push("OURO_LOG_SINKS");
    }

    if let Some(raw_mc) = env_lookup("OURO_MULTICORE")
        && let Some(val) = parse_bool_env(&raw_mc)
    {
        out.multicore = Some(val);
        out.applied_names.push("OURO_MULTICORE");
    }

    out
}

/// In-memory capture layer used by `AppKind::Test`.
#[derive(Clone, Default)]
pub(crate) struct TestCaptureLayer {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

impl TestCaptureLayer {
    pub(crate) fn snapshot(&self) -> Vec<CapturedEvent> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn clear(&self) {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }
}

struct FieldVisitor(Vec<(String, String)>);

impl Visit for FieldVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.push((field.name().to_owned(), format!("{value:?}")));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push((field.name().to_owned(), value.to_owned()));
    }
}

impl<S: tracing::Subscriber> Layer<S> for TestCaptureLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = FieldVisitor(Vec::new());
        event.record(&mut visitor);
        let captured = CapturedEvent {
            level: event.metadata().level().to_string(),
            target: event.metadata().target().to_owned(),
            fields: visitor.0,
        };
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(captured);
    }
}
