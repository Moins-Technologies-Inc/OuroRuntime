//! Process-level tests for `exit_for_restart`, `exit_config_error`, and `relaunch` (CORE-010 acceptance 16).

use std::fs;
use std::process::Command;
use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
use ouro_runtime::relaunch;
use ouro_runtime::{
    AppInfo, AppKind, LogConfig, RuntimeConfig, child_env, exec, exit_config_error,
    exit_for_restart, init,
};

struct HangingLayer;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for HangingLayer {
    fn on_event(
        &self,
        _event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        std::thread::sleep(Duration::from_secs(60));
    }
}

fn run_mode(mode: &str, extra_env: &[(&str, &str)]) -> std::process::Output {
    let exe = std::env::current_exe().expect("exe");
    let mut cmd = Command::new(exe);
    cmd.arg("--exact")
        .arg("restart_child_entry")
        .arg("--nocapture")
        .env("OURO_RESTART_TEST_MODE", mode);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.output().expect("run restart_child_entry")
}

#[test]
fn restart_child_entry() {
    let Ok(mode) = std::env::var("OURO_RESTART_TEST_MODE") else {
        return;
    };
    match mode.as_str() {
        "exit_main" => {
            let _rt = init(AppInfo {
                name: "restart-main",
                version: "0.1.0",
                kind: AppKind::Cli,
            })
            .expect("init");
            exit_for_restart("gpu device lost");
        }
        "exit_pool" => {
            let _rt = init(AppInfo {
                name: "restart-pool",
                version: "0.1.0",
                kind: AppKind::Cli,
            })
            .expect("init");
            let ex = exec().expect("exec");
            drop(
                ex.blocking("pool-exit", || {
                    exit_for_restart("pool gpu lost");
                })
                .wait(),
            );
        }
        "exit_non_exec_thread" => {
            let _rt = init(AppInfo {
                name: "restart-thread",
                version: "0.1.0",
                kind: AppKind::Cli,
            })
            .expect("init");
            let jh = std::thread::spawn(|| {
                exit_for_restart("wgpu callback lost");
            });
            drop(jh.join());
        }
        "exit_stuck_sink" => {
            use tracing_subscriber::layer::SubscriberExt;
            use tracing_subscriber::util::SubscriberInitExt;
            drop(tracing_subscriber::registry().with(HangingLayer).try_init());
            // Even without init() (or with hanging global subscriber), exit_for_restart
            // must respect exit_flush_ms (500ms default) + 50ms.
            exit_for_restart("stuck sink test");
        }
        "exit_stuck_sink_short_cfg" => {
            // Initialize runtime with 100ms exit_flush_ms, then hang inside a custom subscriber?
            // Note: init() already sets the global subscriber; test with 500ms default in exit_stuck_sink
            // and test custom config flush timing here.
            let rt = init(AppInfo {
                name: "restart-short",
                version: "0.1.0",
                kind: AppKind::Cli,
            })
            .expect("init");
            let mut rt_cfg = RuntimeConfig::default();
            rt_cfg.set_exit_flush_ms(100);
            let _ = rt.apply(&LogConfig::default(), &rt_cfg).expect("apply");
            exit_for_restart("short flush");
        }
        "exit_config" => {
            let _rt = init(AppInfo {
                name: "config-err",
                version: "0.1.0",
                kind: AppKind::Cli,
            })
            .expect("init");
            exit_config_error("no Vulkan adapter");
        }
        #[cfg(target_os = "linux")]
        "relaunch_strips_markers" => {
            if std::env::var("OURO_RELAUNCH_DONE").is_err() {
                let Err(err) = relaunch(&[("OURO_RELAUNCH_DONE", "yes"), ("DRI_PRIME", "1")]);
                panic!("relaunch failed: {err}");
            }
            for var in child_env::GPU_ENV_VARS {
                if *var == "DRI_PRIME" {
                    assert_eq!(std::env::var(var).as_deref(), Ok("1"));
                } else {
                    assert!(
                        std::env::var(var).is_err(),
                        "expected {var} stripped on relaunch"
                    );
                }
            }
            assert!(std::env::var(child_env::LAUNCH_MARKER).is_err());
            assert!(std::env::var(child_env::REEXEC_MARKER).is_err());
            println!("RELAUNCH_OK");
        }
        #[cfg(target_os = "linux")]
        "relaunch_deleted_exe" => {
            let _rt = init(AppInfo {
                name: "relaunch-del",
                version: "0.1.0",
                kind: AppKind::Cli,
            })
            .expect("init");
            let copy_path = std::env::var("OURO_SELF_COPY").expect("copy path");
            fs::remove_file(&copy_path).expect("unlink copy");
            drop(relaunch(&[]));
            panic!("relaunch on deleted exe should have exited 75");
        }
        "pre_init_restart" => {
            exit_for_restart("pre-init gpu lost");
        }
        "pre_init_config" => {
            exit_config_error("pre-init bad config");
        }
        "exit_flush_zero" => {
            let rt = init(AppInfo {
                name: "restart-zero",
                version: "0.1.0",
                kind: AppKind::Cli,
            })
            .expect("init");
            let mut rt_cfg = RuntimeConfig::default();
            rt_cfg.set_exit_flush_ms(0);
            let _ = rt.apply(&LogConfig::default(), &rt_cfg).expect("apply");
            exit_for_restart("zero flush reason");
        }
        #[cfg(target_os = "linux")]
        "relaunch_named_deleted" => {
            if std::env::var("OURO_RELAUNCH_DONE").is_err() {
                let Err(err) = relaunch(&[("OURO_RELAUNCH_DONE", "yes")]);
                panic!("relaunch failed: {err}");
            }
            println!("NAMED_DELETED_RELAUNCH_OK");
        }
        other => panic!("unknown mode: {other}"),
    }
}

#[test]
fn exit_for_restart_exits_75_from_main_pool_and_non_exec_thread() {
    for (mode, reason) in [
        ("exit_main", "gpu device lost"),
        ("exit_pool", "pool gpu lost"),
        ("exit_non_exec_thread", "wgpu callback lost"),
        ("exit_stuck_sink_short_cfg", "short flush"),
    ] {
        let out = run_mode(mode, &[]);
        assert_eq!(
            out.status.code(),
            Some(75),
            "{mode} expected exit 75, got {:?}, stderr:\n{}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(reason),
            "{mode} stderr missing reason {reason:?}:\n{stderr}"
        );
    }
}

#[test]
fn exit_for_restart_with_stuck_sink_exits_within_bound() {
    let t0 = Instant::now();
    let out = run_mode("exit_stuck_sink", &[]);
    let elapsed = t0.elapsed();
    assert_eq!(out.status.code(), Some(75));
    // Default exit_flush_ms = 500ms; must exit well before the 60s hang (bounded ~550ms + process overhead).
    assert!(
        elapsed < Duration::from_millis(1200),
        "stuck sink exit took too long: {elapsed:?}"
    );
}

#[test]
fn exit_config_error_exits_78() {
    let out = run_mode("exit_config", &[]);
    assert_eq!(out.status.code(), Some(78));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("no Vulkan adapter"),
        "stderr missing reason:\n{stderr}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn relaunch_strips_gpu_and_reexec_markers() {
    let mut env_pairs: Vec<(&str, &str)> = child_env::GPU_ENV_VARS
        .iter()
        .map(|&v| (v, "stale"))
        .collect();
    env_pairs.push((child_env::LAUNCH_MARKER, "1:AMD"));
    env_pairs.push((child_env::REEXEC_MARKER, "12345"));

    let out = run_mode("relaunch_strips_markers", &env_pairs);
    assert!(
        out.status.success(),
        "relaunch_strips_markers failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("RELAUNCH_OK"));
}

#[cfg(target_os = "linux")]
fn output_retrying_etxtbsy(cmd: &mut Command) -> std::process::Output {
    for _ in 0..20 {
        match cmd.output() {
            Ok(out) => return out,
            Err(err) if err.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(err) => panic!("run copied exe: {err}"),
        }
    }
    cmd.output().expect("run copied exe after ETXTBSY retries")
}

#[cfg(target_os = "linux")]
#[test]
fn relaunch_on_deleted_binary_exits_75() {
    let exe = std::env::current_exe().expect("exe");
    let copy = std::env::temp_dir().join(format!("ouro-relaunch-del-{}", std::process::id()));
    drop(fs::remove_file(&copy));
    fs::copy(&exe, &copy).expect("copy");

    let mut cmd = Command::new(&copy);
    cmd.arg("--exact")
        .arg("restart_child_entry")
        .arg("--nocapture")
        .env("OURO_RESTART_TEST_MODE", "relaunch_deleted_exe")
        .env("OURO_SELF_COPY", &copy);
    let out = output_retrying_etxtbsy(&mut cmd);
    drop(fs::remove_file(&copy));

    assert_eq!(
        out.status.code(),
        Some(75),
        "expected exit 75 for deleted binary, got {:?}, stderr:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("binary replaced"));
}

#[test]
fn pre_init_exit_for_restart_and_config_error_write_stderr() {
    let out_restart = run_mode("pre_init_restart", &[]);
    assert_eq!(out_restart.status.code(), Some(75));
    let stderr_r = String::from_utf8_lossy(&out_restart.stderr);
    assert!(
        stderr_r.contains("pre-init gpu lost") && stderr_r.contains("code=75"),
        "pre-init exit_for_restart missing stderr diagnostic:\n{stderr_r}"
    );

    let out_cfg = run_mode("pre_init_config", &[]);
    assert_eq!(out_cfg.status.code(), Some(78));
    let stderr_c = String::from_utf8_lossy(&out_cfg.stderr);
    assert!(
        stderr_c.contains("pre-init bad config") && stderr_c.contains("code=78"),
        "pre-init exit_config_error missing stderr diagnostic:\n{stderr_c}"
    );
}

#[test]
fn exit_flush_ms_zero_still_emits_stderr_diagnostic() {
    let out = run_mode("exit_flush_zero", &[]);
    assert_eq!(out.status.code(), Some(75));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("zero flush reason"),
        "exit_flush_ms=0 missing stderr diagnostic:\n{stderr}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn relaunch_live_binary_ending_in_deleted_suffix_still_relaunches() {
    let exe = std::env::current_exe().expect("exe");
    let copy = std::env::temp_dir().join(format!(
        "ouro-relaunch-live-{} (deleted)",
        std::process::id()
    ));
    drop(fs::remove_file(&copy));
    fs::copy(&exe, &copy).expect("copy");

    let mut cmd = Command::new(&copy);
    cmd.arg("--exact")
        .arg("restart_child_entry")
        .arg("--nocapture")
        .env("OURO_RESTART_TEST_MODE", "relaunch_named_deleted");
    let out = output_retrying_etxtbsy(&mut cmd);
    drop(fs::remove_file(&copy));

    assert!(
        out.status.success(),
        "live binary ending with ' (deleted)' should relaunch, got {:?}\nstdout: {}\nstderr: {}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("NAMED_DELETED_RELAUNCH_OK"));
}
