//! Tracing subscriber construction, `Targets` filtering, hot format reload, `auto` sink
//! selection matrix (CORE-010 Slice 4), and `TestCaptureLayer`.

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

/// Probed environment facts fed into [`resolve_sinks`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SinkProbe {
    /// Whether stderr is a TTY, pipe, or regular file (not a journald socket / `/dev/null`).
    pub(crate) stderr_is_tty_or_pipe: bool,
    /// Whether `JOURNAL_STREAM` matches stderr's `(dev, ino)`.
    pub(crate) journal_stream_matches_stderr: bool,
    /// Whether the journald socket probe succeeded.
    pub(crate) journald_available: bool,
    /// Whether the crate was compiled with `feature = "file-sink"`.
    pub(crate) file_sink_compiled: bool,
}

/// Resolved sink selection across all 6 [`AppKind`] variants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedSinks {
    pub(crate) stderr: bool,
    pub(crate) journald: bool,
    pub(crate) file: bool,
    pub(crate) test_capture: bool,
    pub(crate) active_names: Vec<&'static str>,
    pub(crate) journald_fallback_reason: Option<&'static str>,
    pub(crate) file_sink_feature_missing: bool,
}

/// Parse a comma-separated `OURO_LOG_SINKS` value into valid [`SinkKind`] tokens.
///
/// Returns `None` when empty or when no valid sink tokens are present.
pub(crate) fn parse_env_sinks(raw: &str) -> Option<Vec<SinkKind>> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let token = part.trim();
        if token.eq_ignore_ascii_case("auto") {
            out.push(SinkKind::Auto);
        } else if token.eq_ignore_ascii_case("stderr") {
            out.push(SinkKind::Stderr);
        } else if token.eq_ignore_ascii_case("journald") {
            out.push(SinkKind::Journald);
        } else if token.eq_ignore_ascii_case("file") {
            out.push(SinkKind::File);
        }
    }
    if out.is_empty() { None } else { Some(out) }
}

fn parse_requested_sinks(cfg: &LogConfig, env_sinks: Option<&str>) -> Vec<SinkKind> {
    env_sinks
        .and_then(parse_env_sinks)
        .unwrap_or_else(|| cfg.sinks().0.clone())
}

/// Return `true` if `init` needs to probe the journald socket for this configuration.
pub(crate) fn wants_journald_probe(
    kind: AppKind,
    cfg: &LogConfig,
    env_sinks: Option<&str>,
    journal_stream_matches_stderr: bool,
) -> bool {
    if kind == AppKind::Test {
        return false;
    }
    for sink in parse_requested_sinks(cfg, env_sinks) {
        match sink {
            SinkKind::Journald => return true,
            SinkKind::Auto => match kind {
                AppKind::Tui | AppKind::UserDaemon | AppKind::SystemDaemon => return true,
                AppKind::Gui | AppKind::Cli if journal_stream_matches_stderr => return true,
                AppKind::Gui | AppKind::Cli | AppKind::Test => {}
            },
            SinkKind::Stderr | SinkKind::File => {}
        }
    }
    false
}

/// Resolve the active sink set for all 6 [`AppKind`] variants and fallback paths.
pub(crate) fn resolve_sinks(
    kind: AppKind,
    cfg: &LogConfig,
    env_sinks: Option<&str>,
    test_log_env: bool,
    probe: SinkProbe,
) -> ResolvedSinks {
    if kind == AppKind::Test {
        let mut active_names = vec!["test_capture"];
        if test_log_env {
            active_names.push("stderr");
        }
        return ResolvedSinks {
            stderr: test_log_env,
            journald: false,
            file: false,
            test_capture: true,
            active_names,
            journald_fallback_reason: None,
            file_sink_feature_missing: false,
        };
    }

    let requested = parse_requested_sinks(cfg, env_sinks);
    let mut stderr = false;
    let mut journald = false;
    let mut file = false;
    let mut journald_fallback_reason: Option<&'static str> = None;
    let mut file_sink_feature_missing = false;

    for sink in requested {
        match sink {
            SinkKind::Auto => match kind {
                AppKind::Gui | AppKind::Cli => {
                    if probe.stderr_is_tty_or_pipe {
                        stderr = true;
                    }
                    if probe.journal_stream_matches_stderr {
                        if probe.journald_available {
                            journald = true;
                        } else {
                            stderr = true;
                            journald_fallback_reason = Some("socket_unavailable");
                        }
                    }
                }
                AppKind::Tui | AppKind::UserDaemon | AppKind::SystemDaemon => {
                    if probe.journald_available {
                        journald = true;
                    } else {
                        journald_fallback_reason = Some("socket_unavailable");
                        if probe.file_sink_compiled {
                            file = true;
                        } else {
                            file_sink_feature_missing = true;
                        }
                    }
                }
                AppKind::Test => {}
            },
            SinkKind::Stderr => {
                // TUI must never write to stderr, even if explicitly configured.
                if kind != AppKind::Tui {
                    stderr = true;
                }
            }
            SinkKind::Journald => {
                if probe.journald_available {
                    journald = true;
                } else {
                    journald_fallback_reason = Some("socket_unavailable");
                    match kind {
                        AppKind::Gui | AppKind::Cli => {
                            stderr = true;
                        }
                        AppKind::Tui | AppKind::UserDaemon | AppKind::SystemDaemon => {
                            if probe.file_sink_compiled {
                                file = true;
                            } else {
                                file_sink_feature_missing = true;
                            }
                        }
                        AppKind::Test => {}
                    }
                }
            }
            SinkKind::File => {
                if probe.file_sink_compiled {
                    file = true;
                } else {
                    file_sink_feature_missing = true;
                }
            }
        }
    }

    if kind == AppKind::Tui {
        stderr = false;
    }

    let mut active_names = Vec::new();
    if stderr {
        active_names.push("stderr");
    }
    if journald {
        active_names.push("journald");
    }
    if file {
        active_names.push("file");
    }

    ResolvedSinks {
        stderr,
        journald,
        file,
        test_capture: false,
        active_names,
        journald_fallback_reason,
        file_sink_feature_missing,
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
    #[cfg(feature = "timing")]
    if *log_cfg.timing()
        && !log_cfg.filters().0.contains_key(crate::timing::PERF_TARGET)
        && log_cfg.level().as_tracing() < LevelFilter::DEBUG
    {
        targets = targets.with_target(crate::timing::PERF_TARGET, LevelFilter::DEBUG);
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

pub(crate) fn map_span_events(ev: SpanEvents) -> FmtSpan {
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

    const PROBE_STDERR_AND_JOURNAL: SinkProbe = SinkProbe {
        stderr_is_tty_or_pipe: true,
        journal_stream_matches_stderr: false,
        journald_available: true,
        file_sink_compiled: true,
    };

    const PROBE_STREAM_MATCH: SinkProbe = SinkProbe {
        stderr_is_tty_or_pipe: true,
        journal_stream_matches_stderr: true,
        journald_available: true,
        file_sink_compiled: true,
    };

    const PROBE_NO_JOURNALD: SinkProbe = SinkProbe {
        stderr_is_tty_or_pipe: true,
        journal_stream_matches_stderr: false,
        journald_available: false,
        file_sink_compiled: true,
    };

    const PROBE_NO_JOURNALD_NO_FILE: SinkProbe = SinkProbe {
        stderr_is_tty_or_pipe: true,
        journal_stream_matches_stderr: false,
        journald_available: false,
        file_sink_compiled: false,
    };

    #[test]
    fn auto_sink_matrix_all_six_app_kinds() {
        let cfg = LogConfig::default();

        for kind in [AppKind::Gui, AppKind::Cli] {
            let tty_only = resolve_sinks(kind, &cfg, None, false, PROBE_STDERR_AND_JOURNAL);
            assert!(tty_only.stderr && !tty_only.journald && !tty_only.file);
            assert_eq!(tty_only.active_names, vec!["stderr"]);

            let with_js = resolve_sinks(kind, &cfg, None, false, PROBE_STREAM_MATCH);
            assert!(with_js.stderr && with_js.journald && !with_js.file);
            assert_eq!(with_js.active_names, vec!["stderr", "journald"]);

            let js_only_probe = SinkProbe {
                stderr_is_tty_or_pipe: false,
                journal_stream_matches_stderr: true,
                journald_available: true,
                file_sink_compiled: true,
            };
            let js_only = resolve_sinks(kind, &cfg, None, false, js_only_probe);
            assert!(!js_only.stderr && js_only.journald && !js_only.file);

            let js_fallback_probe = SinkProbe {
                stderr_is_tty_or_pipe: false,
                journal_stream_matches_stderr: true,
                journald_available: false,
                file_sink_compiled: true,
            };
            let js_fb = resolve_sinks(kind, &cfg, None, false, js_fallback_probe);
            assert!(js_fb.stderr && !js_fb.journald);
            assert_eq!(js_fb.journald_fallback_reason, Some("socket_unavailable"));
        }

        let tui_j = resolve_sinks(AppKind::Tui, &cfg, None, false, PROBE_STDERR_AND_JOURNAL);
        assert!(!tui_j.stderr && tui_j.journald && !tui_j.file);
        assert_eq!(tui_j.active_names, vec!["journald"]);

        let tui_f = resolve_sinks(AppKind::Tui, &cfg, None, false, PROBE_NO_JOURNALD);
        assert!(!tui_f.stderr && !tui_f.journald && tui_f.file);
        assert_eq!(tui_f.journald_fallback_reason, Some("socket_unavailable"));

        let tui_forced_stderr =
            resolve_sinks(AppKind::Tui, &cfg, Some("stderr"), false, PROBE_NO_JOURNALD);
        assert!(!tui_forced_stderr.stderr, "Tui must never enable stderr");

        for kind in [AppKind::UserDaemon, AppKind::SystemDaemon] {
            let d_j = resolve_sinks(kind, &cfg, None, false, PROBE_STDERR_AND_JOURNAL);
            assert!(!d_j.stderr && d_j.journald && !d_j.file);

            let d_f = resolve_sinks(kind, &cfg, None, false, PROBE_NO_JOURNALD);
            assert!(!d_f.stderr && !d_f.journald && d_f.file);
            assert_eq!(d_f.journald_fallback_reason, Some("socket_unavailable"));

            let d_nofeat = resolve_sinks(kind, &cfg, None, false, PROBE_NO_JOURNALD_NO_FILE);
            assert!(!d_nofeat.stderr && !d_nofeat.journald && !d_nofeat.file);
            assert!(d_nofeat.file_sink_feature_missing);
        }

        let test_quiet = resolve_sinks(AppKind::Test, &cfg, None, false, PROBE_STDERR_AND_JOURNAL);
        assert!(!test_quiet.stderr && test_quiet.test_capture && !test_quiet.journald);
        let test_loud = resolve_sinks(AppKind::Test, &cfg, None, true, PROBE_STDERR_AND_JOURNAL);
        assert!(test_loud.stderr && test_loud.test_capture && !test_loud.journald);
    }

    #[test]
    fn env_sinks_override_and_fallbacks_work() {
        let cfg = LogConfig::default();
        let res = resolve_sinks(
            AppKind::UserDaemon,
            &cfg,
            Some("stderr"),
            false,
            PROBE_STDERR_AND_JOURNAL,
        );
        assert!(res.stderr && !res.journald && !res.file);

        let cli_fb = resolve_sinks(
            AppKind::Cli,
            &cfg,
            Some("journald"),
            false,
            PROBE_NO_JOURNALD,
        );
        assert!(cli_fb.stderr && !cli_fb.journald);
        assert_eq!(cli_fb.journald_fallback_reason, Some("socket_unavailable"));

        let both = resolve_sinks(
            AppKind::Cli,
            &cfg,
            Some("stderr,file"),
            false,
            PROBE_STDERR_AND_JOURNAL,
        );
        assert!(both.stderr && both.file && !both.journald);

        assert!(parse_env_sinks("").is_none());
        assert!(parse_env_sinks(" , bogus , nope ").is_none());
        let empty_fb = resolve_sinks(
            AppKind::Cli,
            &cfg,
            Some(""),
            false,
            PROBE_STDERR_AND_JOURNAL,
        );
        assert!(empty_fb.stderr && !empty_fb.journald && !empty_fb.file);
        let bogus_fb = resolve_sinks(
            AppKind::Cli,
            &cfg,
            Some("bogus"),
            false,
            PROBE_STDERR_AND_JOURNAL,
        );
        assert!(bogus_fb.stderr && !bogus_fb.journald && !bogus_fb.file);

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
