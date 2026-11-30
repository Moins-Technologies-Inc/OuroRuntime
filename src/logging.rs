//! Tracing subscriber construction, `Targets` filtering, hot format reload, and `TestCaptureLayer`.

use std::io::IsTerminal;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use tracing::level_filters::LevelFilter;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::fmt;
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::LookupSpan;

use crate::config::{AnsiMode, Format, LogConfig, SinkKind, SpanEvents};
use crate::error::Trace;
use crate::errors::{ApplyError, InvalidFilterError};
use crate::runtime::AppKind;

pub(crate) type BoxedFmtLayer<S> = Box<dyn Layer<S> + Send + Sync>;

/// Resolved sink selection for Slice 1a (stderr + test-capture; journald/file land in Slice 4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedSinks {
    pub(crate) stderr: bool,
    pub(crate) test_capture: bool,
    pub(crate) active_names: Vec<&'static str>,
    pub(crate) unimplemented: Vec<&'static str>,
    pub(crate) fell_back_to_stderr: bool,
}

fn push_unique(vec: &mut Vec<&'static str>, item: &'static str) {
    if !vec.contains(&item) {
        vec.push(item);
    }
}

pub(crate) fn resolve_sinks(
    kind: AppKind,
    cfg: &LogConfig,
    env_sinks: Option<&str>,
    test_log_env: bool,
) -> ResolvedSinks {
    if kind == AppKind::Test {
        let mut active_names = vec!["test_capture"];
        if test_log_env {
            active_names.push("stderr");
        }
        return ResolvedSinks {
            stderr: test_log_env,
            test_capture: true,
            active_names,
            unimplemented: Vec::new(),
            fell_back_to_stderr: false,
        };
    }
    if kind == AppKind::Tui {
        return ResolvedSinks {
            stderr: false,
            test_capture: false,
            active_names: Vec::new(),
            unimplemented: Vec::new(),
            fell_back_to_stderr: false,
        };
    }

    let mut stderr = false;
    let mut unimplemented = Vec::new();

    if let Some(raw) = env_sinks {
        for part in raw.split(',') {
            let token = part.trim();
            if token.eq_ignore_ascii_case("stderr") {
                stderr = true;
            } else if token.eq_ignore_ascii_case("auto") {
                if matches!(kind, AppKind::Gui | AppKind::Cli) {
                    stderr = true;
                } else {
                    push_unique(&mut unimplemented, "journald");
                }
            } else if token.eq_ignore_ascii_case("journald") {
                push_unique(&mut unimplemented, "journald");
            } else if token.eq_ignore_ascii_case("file") {
                push_unique(&mut unimplemented, "file");
            }
        }
    } else {
        for sink in &cfg.sinks().0 {
            match sink {
                SinkKind::Auto => {
                    if matches!(kind, AppKind::Gui | AppKind::Cli) {
                        stderr = true;
                    } else {
                        push_unique(&mut unimplemented, "journald");
                    }
                }
                SinkKind::Stderr => {
                    stderr = true;
                }
                SinkKind::Journald => {
                    push_unique(&mut unimplemented, "journald");
                }
                SinkKind::File => {
                    push_unique(&mut unimplemented, "file");
                }
            }
        }
    }

    let mut fell_back_to_stderr = false;
    if !stderr && !unimplemented.is_empty() {
        stderr = true;
        fell_back_to_stderr = true;
    }

    let mut active_names = Vec::new();
    if stderr {
        active_names.push("stderr");
    }

    ResolvedSinks {
        stderr,
        test_capture: false,
        active_names,
        unimplemented,
        fell_back_to_stderr,
    }
}

pub(crate) fn parse_filter_str(text: &str) -> Result<Targets, ApplyError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(ApplyError::InvalidFilter {
            source: InvalidFilterError::invalid(text),
            trace: Trace::capture(),
        });
    }
    Targets::from_str(trimmed).map_err(|err| ApplyError::InvalidFilter {
        source: InvalidFilterError::parse(text, err),
        trace: Trace::capture(),
    })
}

pub(crate) fn build_targets(
    log_cfg: &LogConfig,
    env_filter: Option<&Targets>,
    debug_filter: Option<&Targets>,
) -> Targets {
    if let Some(dbg) = debug_filter {
        return dbg.clone();
    }
    if let Some(env_t) = env_filter {
        return env_t.clone();
    }
    let mut targets = Targets::new().with_default(log_cfg.level().as_tracing());
    for (target, level) in &log_cfg.filters().0 {
        targets = targets.with_target(target.clone(), level.as_tracing());
    }
    targets
}

pub(crate) fn validate_log_filters(log_cfg: &LogConfig) -> Result<(), ApplyError> {
    for target in log_cfg.filters().0.keys() {
        if target.trim().is_empty() || target.contains(['=', ',', '[', ']']) {
            return Err(ApplyError::InvalidFilter {
                source: InvalidFilterError::invalid(target),
                trace: Trace::capture(),
            });
        }
    }
    Ok(())
}

pub(crate) fn max_log_level(targets: &Targets) -> log::LevelFilter {
    let mut max = targets.default_level().unwrap_or(LevelFilter::OFF);
    for (_, lvl) in targets.iter() {
        if lvl > max {
            max = lvl;
        }
    }
    match max {
        LevelFilter::OFF => log::LevelFilter::Off,
        LevelFilter::ERROR => log::LevelFilter::Error,
        LevelFilter::WARN => log::LevelFilter::Warn,
        LevelFilter::INFO => log::LevelFilter::Info,
        LevelFilter::DEBUG => log::LevelFilter::Debug,
        LevelFilter::TRACE => log::LevelFilter::Trace,
    }
}

fn map_span_events(ev: SpanEvents) -> FmtSpan {
    match ev {
        SpanEvents::None => FmtSpan::NONE,
        SpanEvents::New => FmtSpan::NEW,
        SpanEvents::Close => FmtSpan::CLOSE,
        SpanEvents::Active => FmtSpan::ACTIVE,
        SpanEvents::Full => FmtSpan::FULL,
    }
}

fn resolve_ansi(mode: AnsiMode) -> bool {
    match mode {
        AnsiMode::Auto => std::io::stderr().is_terminal(),
        AnsiMode::Always => true,
        AnsiMode::Never => false,
    }
}

pub(crate) fn build_fmt_layer<S>(cfg: &LogConfig, enabled: bool) -> BoxedFmtLayer<S>
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
{
    if !enabled {
        return tracing_subscriber::layer::Identity::new().boxed();
    }
    let ansi = resolve_ansi(*cfg.ansi());
    let span_events = map_span_events(*cfg.span_events());
    match *cfg.format() {
        Format::Compact => fmt::layer()
            .with_writer(std::io::stderr)
            .with_ansi(ansi)
            .with_span_events(span_events)
            .compact()
            .boxed(),
        Format::Full => fmt::layer()
            .with_writer(std::io::stderr)
            .with_ansi(ansi)
            .with_span_events(span_events)
            .boxed(),
        Format::Pretty => fmt::layer()
            .with_writer(std::io::stderr)
            .with_ansi(ansi)
            .with_span_events(span_events)
            .pretty()
            .boxed(),
    }
}

/// Leaf-locked (`L5`) in-memory capture layer for `AppKind::Test`.
/// Never runs foreign code or logging under the mutex.
#[derive(Clone, Default)]
pub(crate) struct TestCaptureLayer {
    events: Arc<Mutex<Vec<String>>>,
}

impl TestCaptureLayer {
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl<S: tracing::Subscriber> Layer<S> for TestCaptureLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        struct Visitor(String);
        impl tracing::field::Visit for Visitor {
            fn record_debug(
                &mut self,
                field: &tracing::field::Field,
                value: &dyn core::fmt::Debug,
            ) {
                self.0.push_str(&format!("{}={value:?} ", field.name()));
            }
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.push_str(field.name());
                self.0.push('=');
                self.0.push_str(value);
                self.0.push(' ');
            }
        }
        let mut visitor = Visitor(format!(
            "target={} level={} ",
            event.metadata().target(),
            event.metadata().level()
        ));
        event.record(&mut visitor);

        // Leaf lock L5: only push the formatted String, drop immediately.
        let mut guard = self
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.push(visitor.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Level, Sinks, TargetMap};
    use std::collections::BTreeMap;

    #[test]
    fn auto_sink_matrix_matches_app_kind() {
        let cfg = LogConfig::default();
        let gui = resolve_sinks(AppKind::Gui, &cfg, None, false);
        assert!(gui.stderr && !gui.test_capture && !gui.fell_back_to_stderr);
        let cli = resolve_sinks(AppKind::Cli, &cfg, None, false);
        assert!(cli.stderr && !cli.test_capture && !cli.fell_back_to_stderr);
        let tui = resolve_sinks(AppKind::Tui, &cfg, None, false);
        assert!(!tui.stderr && !tui.test_capture && tui.active_names.is_empty());
        let test_quiet = resolve_sinks(AppKind::Test, &cfg, None, false);
        assert!(!test_quiet.stderr && test_quiet.test_capture);
        let test_loud = resolve_sinks(AppKind::Test, &cfg, None, true);
        assert!(test_loud.stderr && test_loud.test_capture);
        let daemon = resolve_sinks(AppKind::UserDaemon, &cfg, None, false);
        assert!(daemon.stderr && daemon.fell_back_to_stderr);
        assert_eq!(daemon.unimplemented, vec!["journald"]);
    }

    #[test]
    fn env_sinks_override_works() {
        let cfg = LogConfig::default();
        let res = resolve_sinks(AppKind::UserDaemon, &cfg, Some("stderr"), false);
        assert!(res.stderr && !res.test_capture && !res.fell_back_to_stderr);

        let fallback = resolve_sinks(AppKind::Cli, &cfg, Some("journald,file"), false);
        assert!(fallback.stderr && fallback.fell_back_to_stderr);
        assert_eq!(fallback.unimplemented, vec!["journald", "file"]);

        let mut cfg2 = LogConfig::default();
        let _ = Sinks(vec![SinkKind::Stderr]);
        cfg2.set_level(Level::Warn);
        assert_eq!(
            max_log_level(&build_targets(&cfg2, None, None)),
            log::LevelFilter::Warn
        );
    }

    #[test]
    fn targets_precedence_and_malformed_input() {
        let mut map = BTreeMap::new();
        map.insert("ouro_ipc".to_owned(), Level::Trace);
        let mut cfg = LogConfig::default();
        cfg.set_level(Level::Info);
        cfg.set_filters(TargetMap(map));

        let t_cfg = build_targets(&cfg, None, None);
        assert_eq!(max_log_level(&t_cfg), log::LevelFilter::Trace);

        let env_t = parse_filter_str("warn").unwrap();
        let t_env = build_targets(&cfg, Some(&env_t), None);
        assert_eq!(max_log_level(&t_env), log::LevelFilter::Warn);

        let dbg_t = parse_filter_str("error").unwrap();
        let t_dbg = build_targets(&cfg, Some(&env_t), Some(&dbg_t));
        assert_eq!(max_log_level(&t_dbg), log::LevelFilter::Error);

        assert!(parse_filter_str("").is_err());
        assert!(parse_filter_str("bad=filter[").is_err());
    }

    #[test]
    fn test_capture_layer_records_events() {
        use tracing_subscriber::layer::SubscriberExt;
        let layer = TestCaptureLayer::default();
        let subscriber = tracing_subscriber::registry().with(layer.clone());
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(key = "val", "captured event");
        });
        let snap = layer.snapshot();
        assert_eq!(snap.len(), 1);
        assert!(snap[0].contains("key=val"));
    }
}
