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
