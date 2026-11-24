//! Tracing filter parsing, sink resolution, reloadable formatting layers,
//! precedence resolution, `log` max-level calculation, and test capture.

use std::ffi::OsString;
use std::fmt;
use std::io::IsTerminal;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use thiserror::Error;
use tracing::field::{Field, Visit};
use tracing_subscriber::Layer;
use tracing_subscriber::filter::{LevelFilter, ParseError, Targets};
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::registry::LookupSpan;

use crate::AppKind;
use crate::config::{AnsiMode, Format, LogConfig, Sink, SpanEvents};

/// Typed error returned by [`parse_targets`] (invariant I2).
#[derive(Debug, Error)]
pub(crate) enum FilterParseError {
    #[error("filter string must not be empty")]
    Empty,
    #[error(transparent)]
    Syntax(#[from] ParseError),
}

impl FilterParseError {
    pub(crate) fn into_source(self) -> Option<ParseError> {
        match self {
            Self::Empty => None,
            Self::Syntax(err) => Some(err),
        }
    }
}

/// One tracing event captured by the internal `AppKind::Test` in-memory sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CapturedEvent {
    pub(crate) level: String,
    pub(crate) target: String,
    pub(crate) fields: Vec<(String, String)>,
}

#[cfg(test)]
impl CapturedEvent {
    #[must_use]
    pub(crate) fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

/// Environment overrides parsed once at `init`.
#[derive(Debug, Default)]
pub(crate) struct EnvOverrides {
    pub(crate) log_filter: Option<Targets>,
    pub(crate) log_filter_invalid: Option<(String, FilterParseError)>,
    pub(crate) log_sinks: Option<Vec<Sink>>,
    pub(crate) log_sinks_unimplemented: Vec<String>,
    pub(crate) log_sinks_invalid: Vec<String>,
    pub(crate) tui_stderr_refused: bool,
    pub(crate) multicore: Option<bool>,
    pub(crate) multicore_invalid: Option<String>,
    pub(crate) ignored_for_system: Vec<&'static str>,
    pub(crate) non_unicode_names: Vec<&'static str>,
    pub(crate) applied_names: Vec<&'static str>,
}

pub(crate) fn parse_targets(text: &str) -> Result<Targets, FilterParseError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(FilterParseError::Empty);
    }
    Targets::from_str(trimmed).map_err(FilterParseError::Syntax)
}

#[must_use]
pub(crate) fn build_targets(config: &LogConfig) -> Targets {
    let mut targets = Targets::new().with_default(config.level().to_tracing_filter());
    for (target, level) in config.filters().iter() {
        targets = targets.with_target(target, level.to_tracing_filter());
    }
    targets
}

#[must_use]
pub(crate) fn effective_targets(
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

#[must_use]
pub(crate) fn max_log_level(targets: &Targets) -> log::LevelFilter {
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

fn parse_multicore_env(raw: &str) -> Option<bool> {
    match raw.trim() {
        "1" => Some(true),
        "0" => Some(false),
        _ => None,
    }
}

fn read_utf8_env(
    name: &'static str,
    env_lookup: &impl Fn(&str) -> Option<OsString>,
    non_unicode: &mut Vec<&'static str>,
) -> Option<String> {
    let raw = env_lookup(name)?;
    match raw.into_string() {
        Ok(text) => Some(text),
        Err(_) => {
            non_unicode.push(name);
            None
        }
    }
}

#[must_use]
pub(crate) fn parse_env_overrides(
    kind: AppKind,
    env_lookup: impl Fn(&str) -> Option<OsString>,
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

    if let Some(raw_log) = read_utf8_env("OURO_LOG", &env_lookup, &mut out.non_unicode_names) {
        match parse_targets(&raw_log) {
            Ok(targets) => {
                out.log_filter = Some(targets);
                out.applied_names.push("OURO_LOG");
            }
            Err(err) => {
                out.log_filter_invalid = Some((raw_log, err));
            }
        }
    }

    if let Some(raw_sinks) =
        read_utf8_env("OURO_LOG_SINKS", &env_lookup, &mut out.non_unicode_names)
        && !raw_sinks.trim().is_empty()
    {
        let mut parsed = Vec::new();
        for token in raw_sinks
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            match token.to_ascii_lowercase().as_str() {
                "auto" => parsed.push(Sink::Auto),
                "stderr" => {
                    if kind == AppKind::Tui {
                        out.tui_stderr_refused = true;
                    } else {
                        parsed.push(Sink::Stderr);
                    }
                }
                "journald" | "file" => {
                    out.log_sinks_unimplemented.push(token.to_owned());
                }
                _ => {
                    out.log_sinks_invalid.push(token.to_owned());
                }
            }
        }
        if !parsed.is_empty() {
            out.log_sinks = Some(parsed);
            out.applied_names.push("OURO_LOG_SINKS");
        }
    }

    if let Some(raw_mc) = read_utf8_env("OURO_MULTICORE", &env_lookup, &mut out.non_unicode_names) {
        match parse_multicore_env(&raw_mc) {
            Some(val) => {
                out.multicore = Some(val);
                out.applied_names.push("OURO_MULTICORE");
            }
            None => {
                out.multicore_invalid = Some(raw_mc);
            }
        }
    }

    out
}

/// Resolve whether stderr output is active and return the truthful active sink labels (I8).
#[must_use]
pub(crate) fn resolve_active_sinks(
    kind: AppKind,
    env_sinks: Option<&[Sink]>,
    test_log_stderr: bool,
) -> (bool, Vec<&'static str>) {
    match kind {
        AppKind::Tui => (false, Vec::new()),
        AppKind::Test => {
            let env_wants_stderr = env_sinks.is_some_and(|sinks| sinks.contains(&Sink::Stderr));
            let stderr_on = test_log_stderr || env_wants_stderr;
            let mut names = vec!["test_capture"];
            if stderr_on {
                names.push("stderr");
            }
            (stderr_on, names)
        }
        AppKind::Gui | AppKind::Cli | AppKind::UserDaemon | AppKind::SystemDaemon => {
            let stderr_on = env_sinks
                .is_none_or(|sinks| sinks.contains(&Sink::Auto) || sinks.contains(&Sink::Stderr));
            let names = if stderr_on {
                vec!["stderr"]
            } else {
                Vec::new()
            };
            (stderr_on, names)
        }
    }
}

/// Build a boxed stderr formatting layer honouring `format`, `ansi`, and `span_events` (I8).
pub(crate) fn build_stderr_fmt_layer<S>(
    format: Format,
    ansi: AnsiMode,
    span_events: SpanEvents,
) -> Box<dyn Layer<S> + Send + Sync>
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
{
    let use_ansi = match ansi {
        AnsiMode::Always => true,
        AnsiMode::Never => false,
        AnsiMode::Auto => std::io::stderr().is_terminal(),
    };
    let fmt_span = match span_events {
        SpanEvents::None => FmtSpan::NONE,
        SpanEvents::New => FmtSpan::NEW,
        SpanEvents::Close => FmtSpan::CLOSE,
        SpanEvents::Active => FmtSpan::ACTIVE,
        SpanEvents::Full => FmtSpan::FULL,
    };
    match format {
        Format::Compact => tracing_subscriber::fmt::layer()
            .compact()
            .with_ansi(use_ansi)
            .with_span_events(fmt_span)
            .with_writer(std::io::stderr)
            .boxed(),
        Format::Pretty => tracing_subscriber::fmt::layer()
            .pretty()
            .with_ansi(use_ansi)
            .with_span_events(fmt_span)
            .with_writer(std::io::stderr)
            .boxed(),
        Format::Full => tracing_subscriber::fmt::layer()
            .with_ansi(use_ansi)
            .with_span_events(fmt_span)
            .with_writer(std::io::stderr)
            .boxed(),
    }
}

/// In-memory capture layer used by `AppKind::Test`.
#[derive(Clone, Default)]
pub(crate) struct TestCaptureLayer {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

#[cfg(test)]
impl TestCaptureLayer {
    pub(crate) fn snapshot(&self) -> Vec<CapturedEvent> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn clear(&self) {
        let old = std::mem::take(
            &mut *self
                .events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        drop(old);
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

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    #[cfg(unix)]
    use std::os::unix::ffi::OsStringExt;

    use tracing_subscriber::filter::LevelFilter;
    use tracing_subscriber::layer::SubscriberExt;

    use super::{
        FilterParseError, TestCaptureLayer, build_targets, effective_targets, max_log_level,
        parse_env_overrides, parse_targets, resolve_active_sinks,
    };
    use crate::{AppKind, Level, LogConfig, Sink, TargetMap};

    #[test]
    fn targets_parsing_accepts_valid_and_rejects_malformed() {
        let parsed = parse_targets("warn,ouro_ipc=trace,wgpu_core=error").expect("valid directive");
        assert_eq!(parsed.default_level(), Some(LevelFilter::WARN));
        assert_eq!(max_log_level(&parsed), log::LevelFilter::Trace);

        assert!(matches!(parse_targets(""), Err(FilterParseError::Empty)));
        assert!(matches!(parse_targets("   "), Err(FilterParseError::Empty)));
        for bad in ["ouro_ipc=notalevel", "===bad==="] {
            assert!(
                matches!(parse_targets(bad), Err(FilterParseError::Syntax(_))),
                "must reject {bad:?} with Syntax"
            );
        }
    }

    #[test]
    fn precedence_table_debug_gt_env_gt_config_gt_defaults() {
        let mut filters = TargetMap::EMPTY;
        filters.insert("ouro_ipc", Level::Debug);
        let cfg = LogConfig::default()
            .with_level(Level::Warn)
            .with_filters(filters);

        let from_cfg = effective_targets(None, None, &cfg);
        assert_eq!(from_cfg.default_level(), Some(LevelFilter::WARN));
        assert_eq!(max_log_level(&from_cfg), log::LevelFilter::Debug);

        let env_t = parse_targets("error,ouro_gpu=trace").expect("env");
        let from_env = effective_targets(None, Some(&env_t), &cfg);
        assert_eq!(from_env.default_level(), Some(LevelFilter::ERROR));
        assert_eq!(max_log_level(&from_env), log::LevelFilter::Trace);

        let dbg_t = parse_targets("info").expect("debug");
        let from_dbg = effective_targets(Some(&dbg_t), Some(&env_t), &cfg);
        assert_eq!(from_dbg.default_level(), Some(LevelFilter::INFO));
        assert_eq!(max_log_level(&from_dbg), log::LevelFilter::Info);

        let default_targets = build_targets(&LogConfig::default());
        assert_eq!(
            default_targets.default_level(),
            Some(Level::default_for_build().to_tracing_filter())
        );
    }

    #[test]
    fn system_daemon_ignores_all_ouro_env_vars_and_flags_unimplemented_or_invalid() {
        let lookup = |k: &str| match k {
            "OURO_LOG" => Some(OsString::from("trace")),
            "OURO_LOG_SINKS" => Some(OsString::from("stderr")),
            "OURO_MULTICORE" => Some(OsString::from("1")),
            _ => None,
        };

        let sys = parse_env_overrides(AppKind::SystemDaemon, lookup);
        assert!(sys.log_filter.is_none());
        assert!(sys.log_sinks.is_none());
        assert!(sys.multicore.is_none());
        assert!(sys.applied_names.is_empty());
        assert_eq!(
            sys.ignored_for_system,
            vec!["OURO_LOG", "OURO_LOG_SINKS", "OURO_MULTICORE"]
        );

        let gui = parse_env_overrides(AppKind::Gui, lookup);
        assert!(gui.log_filter.is_some());
        assert_eq!(gui.log_sinks.as_deref(), Some(&[Sink::Stderr][..]));
        assert_eq!(gui.multicore, Some(true));
        assert!(gui.ignored_for_system.is_empty());
        assert_eq!(gui.applied_names.len(), 3);

        // Unimplemented sinks (journald/file) and malformed OURO_MULTICORE are never claimed applied (I8).
        let unimpl = parse_env_overrides(AppKind::Cli, |k| match k {
            "OURO_LOG_SINKS" => Some(OsString::from("journald,file,bogus")),
            "OURO_MULTICORE" => Some(OsString::from("yes")),
            _ => None,
        });
        assert!(unimpl.log_sinks.is_none());
        assert!(unimpl.applied_names.is_empty());
        assert_eq!(unimpl.log_sinks_unimplemented, vec!["journald", "file"]);
        assert_eq!(unimpl.log_sinks_invalid, vec!["bogus"]);
        assert_eq!(unimpl.multicore, None);
        assert_eq!(unimpl.multicore_invalid.as_deref(), Some("yes"));

        // TUI refuses OURO_LOG_SINKS=stderr.
        let tui = parse_env_overrides(AppKind::Tui, |k| {
            (k == "OURO_LOG_SINKS").then(|| OsString::from("stderr"))
        });
        assert!(tui.tui_stderr_refused);
        assert!(tui.applied_names.is_empty());
        let (tui_stderr, tui_names) =
            resolve_active_sinks(AppKind::Tui, tui.log_sinks.as_deref(), false);
        assert!(!tui_stderr);
        assert!(tui_names.is_empty());

        #[cfg(unix)]
        {
            let bad_utf8 = parse_env_overrides(AppKind::Cli, |k| {
                if k == "OURO_LOG" {
                    Some(OsString::from_vec(vec![0xFF, 0xFE]))
                } else {
                    None
                }
            });
            assert_eq!(bad_utf8.non_unicode_names, vec!["OURO_LOG"]);
            assert!(bad_utf8.log_filter.is_none());
        }
    }

    #[test]
    fn test_capture_layer_records_and_clears_events() {
        let layer = TestCaptureLayer::default();
        let sub = tracing_subscriber::registry().with(layer.clone());
        tracing::subscriber::with_default(sub, || {
            tracing::info!(answer = 42_u32, "hello capture");
        });
        let events = layer.snapshot();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].level, "INFO");
        assert_eq!(events[0].field("message"), Some("hello capture"));
        layer.clear();
        assert!(layer.snapshot().is_empty());
    }
}
