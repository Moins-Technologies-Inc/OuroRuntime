//! Process-level tests for `gpu_faults` counter (CORE-010 acceptance 22).

#![cfg(target_os = "linux")]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;

use ouro_runtime::{AppInfo, AppKind, FaultError, gpu_faults, init};

fn run_gpu_faults_child(mode: &str, xdg_dir: &std::path::Path) -> std::process::Output {
    let exe = std::env::current_exe().expect("exe");
    Command::new(exe)
        .arg("--exact")
        .arg("gpu_faults_child")
        .arg("--nocapture")
        .env("OURO_GPU_FAULTS_MODE", mode)
        .env("XDG_RUNTIME_DIR", xdg_dir)
        .output()
        .expect("run gpu_faults_child")
}

#[test]
fn gpu_faults_child() {
    let Ok(mode) = std::env::var("OURO_GPU_FAULTS_MODE") else {
        return;
    };
    let rt = init(AppInfo {
        name: "gpu-fault-app",
        version: "0.1.0",
        kind: AppKind::Cli,
    })
    .expect("init");
    let xdg = std::path::PathBuf::from(std::env::var("XDG_RUNTIME_DIR").expect("xdg"));
    let fault_file = xdg.join("ouro/gpu-fault-app.gpu-faults");

    match mode.as_str() {
        "three_faults_and_mode" => {
            let s0 = gpu_faults::status().expect("status 0");
            assert_eq!(s0.recent, 0);
            assert!(!s0.safe_mode);

            let s1 = gpu_faults::record("gpu device lost").expect("record 1");
            assert_eq!(s1.recent, 1);
            assert!(!s1.safe_mode);

            let meta = fs::metadata(&fault_file).expect("stat fault file");
            assert_eq!(meta.permissions().mode() & 0o7777, 0o600);

            let s2 = gpu_faults::record("gpu device lost").expect("record 2");
            assert_eq!(s2.recent, 2);
            assert!(!s2.safe_mode);

            let s3 = gpu_faults::record("gpu device lost").expect("record 3");
            assert_eq!(s3.recent, 3);
            assert!(s3.safe_mode);

            let s_check = gpu_faults::status().expect("status 3");
            assert_eq!(s_check.recent, 3);
            assert!(s_check.safe_mode);
        }
        "aged_out_ignored" => {
            fs::create_dir_all(xdg.join("ouro")).expect("mkdir");
            fs::set_permissions(xdg.join("ouro"), fs::Permissions::from_mode(0o700))
                .expect("chmod");
            fs::write(&fault_file, "1000\n2000\n").expect("write old");
            fs::set_permissions(&fault_file, fs::Permissions::from_mode(0o600)).expect("chmod");

            let st = gpu_faults::status().expect("status");
            assert_eq!(st.recent, 0);
            assert!(!st.safe_mode);

            let st2 = gpu_faults::record("fresh fault").expect("record");
            assert_eq!(st2.recent, 1);
            assert!(!st2.safe_mode);
        }
        "corrupt_and_bad_mode" => {
            fs::create_dir_all(xdg.join("ouro")).expect("mkdir");
            fs::set_permissions(xdg.join("ouro"), fs::Permissions::from_mode(0o700))
                .expect("chmod");
            fs::write(&fault_file, "not-a-timestamp\n").expect("write corrupt");
            fs::set_permissions(&fault_file, fs::Permissions::from_mode(0o600)).expect("chmod");

            let err = gpu_faults::status().expect_err("corrupt must error");
            assert!(matches!(err, FaultError::Corrupt { .. }), "got {err:?}");
            let err2 = gpu_faults::record("lost").expect_err("corrupt record must error");
            assert!(matches!(err2, FaultError::Corrupt { .. }));

            fs::write(&fault_file, "12345\n").expect("write valid");
            fs::set_permissions(&fault_file, fs::Permissions::from_mode(0o644)).expect("chmod");
            let perm_err = gpu_faults::status().expect_err("0644 must error");
            assert!(
                matches!(perm_err, FaultError::Permission { .. }),
                "got {perm_err:?}"
            );
        }
        "symlink_ouro_dir" => {
            let target = xdg.join("real_ouro");
            fs::create_dir_all(&target).expect("mkdir target");
            fs::set_permissions(&target, fs::Permissions::from_mode(0o700)).expect("chmod");
            std::os::unix::fs::symlink(&target, xdg.join("ouro")).expect("symlink");

            let err = gpu_faults::status().expect_err("symlinked ouro/ status must fail");
            assert!(
                matches!(err, FaultError::Corrupt { .. }),
                "expected Corrupt for symlinked ouro/ status, got {err:?}"
            );
            let err2 = gpu_faults::record("lost").expect_err("symlinked ouro/ record must fail");
            assert!(
                matches!(err2, FaultError::Corrupt { .. }),
                "expected Corrupt for symlinked ouro/ record, got {err2:?}"
            );
        }
        "world_writable_ouro_dir" => {
            fs::create_dir_all(xdg.join("ouro")).expect("mkdir");
            fs::set_permissions(xdg.join("ouro"), fs::Permissions::from_mode(0o777))
                .expect("chmod 0777");

            let err = gpu_faults::status().expect_err("0777 ouro/ status must fail");
            assert!(
                matches!(err, FaultError::Permission { mode, .. } if (mode & 0o022) != 0),
                "expected Permission for 0777 ouro/ status, got {err:?}"
            );
            let msg = err.to_string();
            assert!(
                msg.contains("GPU-fault counter path ") && msg.contains(" has unsafe mode "),
                "unexpected FaultError::Permission display: {msg}"
            );
            let err2 = gpu_faults::record("lost").expect_err("0777 ouro/ record must fail");
            assert!(
                matches!(err2, FaultError::Permission { mode, .. } if (mode & 0o022) != 0),
                "expected Permission for 0777 ouro/ record, got {err2:?}"
            );
        }
        "world_writable_xdg_dir" => {
            fs::set_permissions(&xdg, fs::Permissions::from_mode(0o777)).expect("chmod 0777");

            let err = gpu_faults::status().expect_err("0777 XDG_RUNTIME_DIR status must fail");
            assert!(
                matches!(err, FaultError::Permission { mode, .. } if (mode & 0o077) != 0),
                "expected Permission for 0777 XDG_RUNTIME_DIR status, got {err:?}"
            );
            let err2 =
                gpu_faults::record("lost").expect_err("0777 XDG_RUNTIME_DIR record must fail");
            assert!(
                matches!(err2, FaultError::Permission { mode, .. } if (mode & 0o077) != 0),
                "expected Permission for 0777 XDG_RUNTIME_DIR record, got {err2:?}"
            );
        }
        "fifo_fault_file" => {
            fs::create_dir_all(xdg.join("ouro")).expect("mkdir");
            fs::set_permissions(xdg.join("ouro"), fs::Permissions::from_mode(0o700))
                .expect("chmod");
            let mkfifo = Command::new("/usr/bin/mkfifo")
                .arg("-m")
                .arg("0600")
                .arg(&fault_file)
                .status()
                .expect("mkfifo");
            assert!(mkfifo.success(), "mkfifo failed");

            let err = gpu_faults::status().expect_err("FIFO fault file must fail without blocking");
            assert!(
                matches!(err, FaultError::Corrupt { .. }),
                "expected Corrupt for FIFO fault file, got {err:?}"
            );
            let err2 = gpu_faults::record("lost")
                .expect_err("FIFO fault file record must fail without blocking");
            assert!(
                matches!(err2, FaultError::Corrupt { .. }),
                "expected Corrupt for FIFO fault file record, got {err2:?}"
            );
        }
        "oversize_fault_file" => {
            fs::create_dir_all(xdg.join("ouro")).expect("mkdir");
            fs::set_permissions(xdg.join("ouro"), fs::Permissions::from_mode(0o700))
                .expect("chmod");
            let mut big = String::new();
            while big.len() <= 66 * 1024 {
                big.push_str("1700000000\n");
            }
            fs::write(&fault_file, big).expect("write big");
            fs::set_permissions(&fault_file, fs::Permissions::from_mode(0o600)).expect("chmod");

            let err = gpu_faults::status().expect_err(">64KiB fault file must fail");
            assert!(
                matches!(err, FaultError::Corrupt { .. }),
                "expected Corrupt for >64KiB fault file, got {err:?}"
            );
            let err2 = gpu_faults::record("lost").expect_err(">64KiB record must fail");
            assert!(
                matches!(err2, FaultError::Corrupt { .. }),
                "expected Corrupt for >64KiB record, got {err2:?}"
            );
        }
        "relative_xdg_dir" => {
            let err = gpu_faults::status().expect_err("relative XDG_RUNTIME_DIR must fail");
            assert!(
                matches!(err, FaultError::MissingRuntimeDir { .. }),
                "expected MissingRuntimeDir for relative XDG_RUNTIME_DIR, got {err:?}"
            );
        }
        "concurrent_records" => {
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
            let mut handles = Vec::new();
            for _ in 0..8 {
                let b = std::sync::Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || {
                    b.wait();
                    gpu_faults::record("concurrent fault").expect("record");
                }));
            }
            for h in handles {
                h.join().expect("join");
            }
            let st = gpu_faults::status().expect("status");
            assert_eq!(st.recent, 8, "concurrent records must not lose updates");
        }
        other => panic!("unknown mode: {other}"),
    }
    let _ = rt.shutdown();
}

#[test]
fn gpu_faults_three_within_window_triggers_safe_mode() {
    let dir = std::env::temp_dir().join(format!("ouro-gpuf-1-{}", std::process::id()));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("mkdir");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod");

    let out = run_gpu_faults_child("three_faults_and_mode", &dir);
    drop(fs::remove_dir_all(&dir));
    assert!(
        out.status.success(),
        "failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn gpu_faults_ignores_aged_out_entries() {
    let dir = std::env::temp_dir().join(format!("ouro-gpuf-2-{}", std::process::id()));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("mkdir");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod");

    let out = run_gpu_faults_child("aged_out_ignored", &dir);
    drop(fs::remove_dir_all(&dir));
    assert!(
        out.status.success(),
        "failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn gpu_faults_reports_corrupt_and_bad_permissions_without_safe_mode() {
    let dir = std::env::temp_dir().join(format!("ouro-gpuf-3-{}", std::process::id()));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("mkdir");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod");

    let out = run_gpu_faults_child("corrupt_and_bad_mode", &dir);
    drop(fs::remove_dir_all(&dir));
    assert!(
        out.status.success(),
        "failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn run_hardening_mode(tag: &str, mode: &str) {
    let dir = std::env::temp_dir().join(format!("ouro-gpuf-{tag}-{}", std::process::id()));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("mkdir");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod");

    let out = run_gpu_faults_child(mode, &dir);
    drop(fs::remove_dir_all(&dir));
    assert!(
        out.status.success(),
        "{mode} failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn gpu_faults_rejects_symlinked_ouro_dir() {
    run_hardening_mode("sym", "symlink_ouro_dir");
}

#[test]
fn gpu_faults_rejects_world_writable_ouro_dir() {
    run_hardening_mode("0777-ouro", "world_writable_ouro_dir");
}

#[test]
fn gpu_faults_rejects_world_writable_xdg_dir() {
    run_hardening_mode("0777-xdg", "world_writable_xdg_dir");
}

#[test]
fn gpu_faults_rejects_fifo_without_blocking() {
    run_hardening_mode("fifo", "fifo_fault_file");
}

#[test]
fn gpu_faults_rejects_oversize_file_as_corrupt() {
    run_hardening_mode("oversize", "oversize_fault_file");
}

#[test]
fn gpu_faults_rejects_relative_xdg_runtime_dir() {
    let out = run_gpu_faults_child("relative_xdg_dir", std::path::Path::new("relative/xdg/dir"));
    assert!(
        out.status.success(),
        "relative_xdg_dir failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn gpu_faults_concurrent_records_do_not_lose_updates() {
    run_hardening_mode("conc", "concurrent_records");
}
