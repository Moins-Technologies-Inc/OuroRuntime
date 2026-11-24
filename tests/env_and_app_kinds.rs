//! Process-level integration tests for real environment variables (`OURO_LOG`,
//! `OURO_LOG_SINKS`, `OURO_MULTICORE`, `OURO_TEST_LOG=1`), `AppKind` variants
//! (`Gui`, `Cli`, `Tui`, `UserDaemon`, `SystemDaemon`), and I8 config truthfulness
//! (hot reload of `log.format`/`log.ansi`/`log.span_events`, warn-once on unimplemented settings).

use std::process::Command;

use ouro_config::__private::toml_edit;
use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, init};

fn run_child(case: &str, envs: &[(&str, &str)]) -> std::process::Output {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = Command::new(exe);
    cmd.arg("--exact")
        .arg("env_and_app_kinds_matrix")
        .arg("--nocapture")
        .env("OURO_ENV_CASE", case)
        .env_remove("OURO_LOG")
        .env_remove("OURO_LOG_SINKS")
        .env_remove("OURO_MULTICORE")
        .env_remove("OURO_TEST_LOG");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.output().expect("spawn child")
}

#[test]
fn env_and_app_kinds_matrix() {
    if let Ok(case) = std::env::var("OURO_ENV_CASE") {
        match case.as_str() {
            "cli_env_valid" => {
                let rt = init(AppInfo {
                    name: "env_cli",
                    version: "0.1.0",
                    kind: AppKind::Cli,
                })
                .expect("init cli");
                assert_eq!(log::max_level(), log::LevelFilter::Trace);
                tracing::info!("cli_env_valid_marker");
                assert!(!rt.shutdown().timed_out);
            }
            "cli_env_malformed" => {
                let rt = init(AppInfo {
                    name: "env_bad",
                    version: "0.1.0",
                    kind: AppKind::Cli,
                })
                .expect("init bad env");
                assert!(!rt.shutdown().timed_out);
            }
            "tui_no_stderr" => {
                let rt = init(AppInfo {
                    name: "env_tui",
                    version: "0.1.0",
                    kind: AppKind::Tui,
                })
                .expect("init tui");
                tracing::error!("tui_must_never_write_stderr");
                log::error!("tui_log_must_never_write_stderr");
                assert!(!rt.shutdown().timed_out);
            }
            "gui_and_hot_reload_fmt" => {
                let rt = init(AppInfo {
                    name: "env_gui",
                    version: "0.1.0",
                    kind: AppKind::Gui,
                })
                .expect("init gui");
                let log_cfg: LogConfig = toml_edit::de::from_str(
                    "format = \"pretty\"\nansi = \"never\"\nspan_events = \"full\"\ntiming = true\nsinks = [\"file\"]\n",
                )
                .expect("parse log cfg");
                let rt_cfg: RuntimeConfig =
                    toml_edit::de::from_str("multicore = true\nasync_workers = 4\n")
                        .expect("parse rt cfg");
                let first = rt.apply(&log_cfg, &rt_cfg).expect("apply 1");
                assert!(first.changed.contains(&"log.format"));
                assert!(first.changed.contains(&"log.ansi"));
                assert!(first.changed.contains(&"log.span_events"));
                assert!(first.restart_required.contains(&"log.sinks"));
                assert!(first.restart_required.contains(&"runtime.async_workers"));

                // Second identical apply must be idempotent (empty changed) and warn-once.
                let second = rt.apply(&log_cfg, &rt_cfg).expect("apply 2");
                assert!(
                    second.changed.is_empty(),
                    "idempotent apply must have no changes"
                );

                {
                    let sp = tracing::info_span!("hot_fmt_span");
                    let _enter = sp.enter();
                    tracing::info!("after_hot_fmt_reload");
                }
                assert!(!rt.shutdown().timed_out);
            }
            "user_daemon" => {
                let rt = init(AppInfo {
                    name: "env_ud",
                    version: "0.1.0",
                    kind: AppKind::UserDaemon,
                })
                .expect("init user daemon");
                assert!(!rt.shutdown().timed_out);
            }
            "system_daemon_ignores_env" => {
                let rt = init(AppInfo {
                    name: "env_sd",
                    version: "0.1.0",
                    kind: AppKind::SystemDaemon,
                })
                .expect("init system daemon");
                assert_ne!(
                    log::max_level(),
                    log::LevelFilter::Trace,
                    "SystemDaemon must ignore OURO_LOG=trace"
                );
                assert!(!rt.shutdown().timed_out);
            }
            other => panic!("unknown case {other}"),
        }
        return;
    }

    // 1. Valid OURO_LOG + OURO_LOG_SINKS=stderr + OURO_MULTICORE=1 on Cli.
    let out1 = run_child(
        "cli_env_valid",
        &[
            ("OURO_LOG", "info,ouro_ipc=trace"),
            ("OURO_LOG_SINKS", "stderr"),
            ("OURO_MULTICORE", "1"),
        ],
    );
    let err1 = String::from_utf8_lossy(&out1.stderr);
    assert!(out1.status.success(), "cli_env_valid failed:\n{err1}");
    assert!(err1.contains("cli_env_valid_marker"), "{err1}");
    assert!(err1.contains("sinks=[\"stderr\"]"), "{err1}");
    assert!(err1.contains("OURO_LOG_SINKS"), "{err1}");
    assert!(
        err1.contains("multicore requested without multicore feature"),
        "{err1}"
    );

    // 2. Malformed OURO_LOG + unimplemented OURO_LOG_SINKS=journald + invalid OURO_MULTICORE=yes.
    let out2 = run_child(
        "cli_env_malformed",
        &[
            ("OURO_LOG", "ouro_ipc=notalevel"),
            ("OURO_LOG_SINKS", "journald"),
            ("OURO_MULTICORE", "yes"),
        ],
    );
    let err2 = String::from_utf8_lossy(&out2.stderr);
    assert!(out2.status.success(), "cli_env_malformed failed:\n{err2}");
    assert!(err2.contains("malformed filter string"), "{err2}");
    assert!(
        err2.contains("log sink not implemented in slice 1"),
        "{err2}"
    );
    assert!(err2.contains("invalid OURO_MULTICORE value"), "{err2}");
    assert!(
        err2.contains("env_overrides=[]"),
        "unimplemented/malformed env vars must not be logged as applied:\n{err2}"
    );

    // 3. TUI writes zero bytes to stderr even with OURO_LOG_SINKS=stderr (acceptance 3).
    let out3 = run_child("tui_no_stderr", &[("OURO_LOG_SINKS", "stderr")]);
    assert!(out3.status.success());
    assert!(
        out3.stderr.is_empty(),
        "TUI must write zero bytes to stderr, got:\n{}",
        String::from_utf8_lossy(&out3.stderr)
    );

    // 4. Gui + hot reload of log.format/log.ansi/log.span_events + warn-once on budget/timing/sinks.
    let out4 = run_child("gui_and_hot_reload_fmt", &[]);
    let err4 = String::from_utf8_lossy(&out4.stderr);
    assert!(
        out4.status.success(),
        "gui_and_hot_reload_fmt failed:\n{err4}"
    );
    assert!(err4.contains("after_hot_fmt_reload"), "{err4}");
    assert!(
        err4.contains("hot_fmt_span") && err4.contains("new") && err4.contains("close"),
        "hot-reloaded span_events=full must emit span lifecycle events:\n{err4}"
    );
    // D1-F5: verify `format = "pretty"` (indented multi-line event with `in ` span context)
    // and `ansi = "never"` (zero ANSI escape codes after hot fmt reload).
    let after_reload = err4
        .split("config applied with changes")
        .nth(1)
        .unwrap_or(&err4);
    assert!(
        after_reload.contains("\n    in "),
        "hot-reloaded format=pretty must emit multi-line indented span context:\n{after_reload}"
    );
    assert!(
        !after_reload.contains('\u{1b}'),
        "hot-reloaded ansi=never must emit zero ANSI escape sequences:\n{after_reload}"
    );
    assert_eq!(
        err4.matches("multicore requested without multicore feature")
            .count(),
        1,
        "multicore warning must be warn-once:\n{err4}"
    );
    assert_eq!(
        err4.matches("async_workers > 1 requested without multicore feature")
            .count(),
        1,
        "async_workers warning must be warn-once:\n{err4}"
    );
    assert_eq!(
        err4.matches("log.timing is not implemented in slice 1")
            .count(),
        1,
        "log.timing warning must be warn-once:\n{err4}"
    );
    assert_eq!(
        err4.matches("journald and file log sinks are not implemented in slice 1")
            .count(),
        1,
        "unimplemented sinks warning must be warn-once:\n{err4}"
    );

    // 5. UserDaemon initializes cleanly.
    let out5 = run_child("user_daemon", &[]);
    let err5 = String::from_utf8_lossy(&out5.stderr);
    assert!(out5.status.success(), "user_daemon failed:\n{err5}");
    assert!(err5.contains("kind=\"user_daemon\""), "{err5}");

    // 6. SystemDaemon ignores real OURO_* env vars.
    let out6 = run_child(
        "system_daemon_ignores_env",
        &[
            ("OURO_LOG", "trace"),
            ("OURO_LOG_SINKS", "stderr"),
            ("OURO_MULTICORE", "1"),
        ],
    );
    let err6 = String::from_utf8_lossy(&out6.stderr);
    assert!(
        out6.status.success(),
        "system_daemon_ignores_env failed:\n{err6}"
    );
    assert!(err6.contains("env_overrides=[]"), "{err6}");
}
