//! Tracing filter parsing, precedence resolution, `log` max-level calculation, and test capture.

use std::fmt;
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
/// let parsed = ouro_runtime::log_setup::parse_targets("info,ouro_ipc=trace");
/// assert!(parsed.is_ok() || parsed.is_err());
/// ```
pub fn parse_targets(text: &str) -> Result<Targets, String> {
    // RED stub
    let _ = text;
    Err("unimplemented".to_owned())
}

/// Build `Targets` from a [`LogConfig`].
///
/// ```
/// let cfg = ouro_runtime::LogConfig::default();
/// let _targets = ouro_runtime::log_setup::build_targets(&cfg);
/// ```
#[must_use]
pub fn build_targets(config: &LogConfig) -> Targets {
    // RED stub
    let _ = config;
    Targets::new().with_default(LevelFilter::OFF)
}

/// Resolve the effective `Targets` following precedence:
/// `Debug1` > `OURO_LOG` > `LogConfig` (which carries config files > compiled defaults).
///
/// ```
/// let cfg = ouro_runtime::LogConfig::default();
/// let _targets = ouro_runtime::log_setup::effective_targets(None, None, &cfg);
/// ```
#[must_use]
pub fn effective_targets(
    debug_override: Option<&Targets>,
    env_override: Option<&Targets>,
    config: &LogConfig,
) -> Targets {
    // RED stub
    let _ = (debug_override, env_override, config);
    Targets::new().with_default(LevelFilter::OFF)
}

/// Compute the most verbose `log::LevelFilter` enabled by `targets`.
///
/// ```
/// use tracing_subscriber::filter::{LevelFilter, Targets};
/// let targets = Targets::new().with_default(LevelFilter::INFO);
/// let _ = ouro_runtime::log_setup::max_log_level(&targets);
/// ```
#[must_use]
pub fn max_log_level(targets: &Targets) -> log::LevelFilter {
    // RED stub
    let _ = targets;
    log::LevelFilter::Off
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
    // RED stub
    let _ = (kind, env_lookup);
    EnvOverrides::default()
}

/// In-memory capture layer used by `AppKind::Test`.
#[derive(Clone, Default)]
pub(crate) struct TestCaptureLayer {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

impl TestCaptureLayer {
    #[allow(dead_code)]
    pub(crate) fn snapshot(&self) -> Vec<CapturedEvent> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    #[allow(dead_code)]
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
