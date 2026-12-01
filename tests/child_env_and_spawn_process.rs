//! Integration tests for `child_env::sanitize` and `Exec::spawn_process` (CORE-010 acceptance 15).

#![cfg(target_os = "linux")]

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use ouro_runtime::{
    AppInfo, AppKind, FdMap, LogConfig, ProcessSpec, RuntimeConfig, Signal, child_env, exec, init,
};
use rustix::pipe::{PipeFlags, pipe, pipe_with};

fn run_subprocess_mode(mode: &str) -> std::process::Output {
    let exe = std::env::current_exe().expect("current_exe");
    Command::new(exe)
        .arg("--exact")
        .arg("subprocess_dispatch")
        .arg("--nocapture")
        .env("OURO_SPAWN_TEST_MODE", mode)
        .output()
        .expect("spawn test subprocess")
}

#[test]
fn subprocess_dispatch() {
    let Ok(mode) = std::env::var("OURO_SPAWN_TEST_MODE") else {
        return;
    };
    match mode.as_str() {
        "env_stripping" => {
            let rt = init(AppInfo {
                name: "spawn-env-test",
                version: "0.1.0",
                kind: AppKind::Test,
            })
            .expect("init");
            let ex = exec().expect("exec");

            // Spawn child without overrides: all GPU_ENV_VARS + LAUNCH_MARKER + REEXEC_MARKER stripped.
            let spec = ProcessSpec::new("/usr/bin/env").stdout(Stdio::piped());
            let child = ex
                .spawn_process("env-strip", spec)
                .wait()
                .expect("job")
                .expect("spawn");
            let out = child.wait_with_output().expect("wait");
            assert!(out.status.success());
            let env_text = String::from_utf8_lossy(&out.stdout);
            for var in child_env::GPU_ENV_VARS {
                assert!(
                    !env_text.lines().any(|l| l.starts_with(&format!("{var}="))),
                    "expected {var} to be stripped, got:\n{env_text}"
                );
            }
            assert!(
                !env_text
                    .lines()
                    .any(|l| l.starts_with(&format!("{}=", child_env::LAUNCH_MARKER))),
                "expected LAUNCH_MARKER to be stripped"
            );
            assert!(
                !env_text
                    .lines()
                    .any(|l| l.starts_with(&format!("{}=", child_env::REEXEC_MARKER))),
                "expected REEXEC_MARKER to be stripped"
            );

            // Spawn child with explicit override: DRI_PRIME=1 must be kept, others stripped.
            let spec2 = ProcessSpec::new("/usr/bin/env")
                .env("DRI_PRIME", "1")
                .stdout(Stdio::piped());
            let child2 = ex
                .spawn_process("env-override", spec2)
                .wait()
                .expect("job")
                .expect("spawn");
            let out2 = child2.wait_with_output().expect("wait");
            assert!(out2.status.success());
            let env_text2 = String::from_utf8_lossy(&out2.stdout);
            assert!(
                env_text2.lines().any(|l| l == "DRI_PRIME=1"),
                "expected explicit DRI_PRIME=1 to be kept"
            );
            assert!(
                !env_text2
                    .lines()
                    .any(|l| l.starts_with("VK_LOADER_DRIVERS_SELECT=")),
                "expected non-overridden GPU var to be stripped"
            );

            // Also verify child_env::sanitize on std::process::Command directly.
            let mut cmd = Command::new("/usr/bin/env");
            cmd.env("DRI_PRIME", "2").stdout(Stdio::piped());
            child_env::sanitize(&mut cmd);
            let out3 = cmd.output().expect("sanitize cmd");
            let env_text3 = String::from_utf8_lossy(&out3.stdout);
            assert!(env_text3.lines().any(|l| l == "DRI_PRIME=2"));
            assert!(
                !env_text3
                    .lines()
                    .any(|l| l.starts_with("VK_LOADER_DRIVERS_SELECT="))
            );
            assert!(
                !env_text3
                    .lines()
                    .any(|l| l.starts_with(&format!("{}=", child_env::LAUNCH_MARKER)))
            );
            assert!(
                !env_text3
                    .lines()
                    .any(|l| l.starts_with(&format!("{}=", child_env::REEXEC_MARKER)))
            );

            let _ = rt.shutdown();
        }
        "pdeathsig_parent" => {
            let rt = init(AppInfo {
                name: "pdeathsig-parent",
                version: "0.1.0",
                kind: AppKind::Test,
            })
            .expect("init");
            let mut rt_cfg = RuntimeConfig::default();
            rt_cfg.set_keepalive_ms(200);
            let _ = rt.apply(&LogConfig::default(), &rt_cfg).expect("apply");
            let ex = exec().expect("exec");

            let spec = ProcessSpec::new("/usr/bin/sleep")
                .arg("60")
                .parent_death_signal(Signal::KILL);
            let child = ex
                .spawn_process("sleep-child", spec)
                .wait()
                .expect("job")
                .expect("spawn");
            let child_pid = child.id();
            println!("CHILD_PID={child_pid}");
            std::io::stdout().flush().expect("flush");
            // Keep parent alive briefly then exit without killing child; PDEATHSIG must kill it.
            std::thread::sleep(Duration::from_millis(150));
            std::process::exit(0);
        }
        "fd_swap_and_same_fd" => {
            let rt = init(AppInfo {
                name: "fd-swap-test",
                version: "0.1.0",
                kind: AppKind::Test,
            })
            .expect("init");
            let ex = exec().expect("exec");

            let (r1, w1) = pipe_with(PipeFlags::CLOEXEC).expect("pipe 1");
            let (r2, w2) = pipe_with(PipeFlags::CLOEXEC).expect("pipe 2");
            let mut f1 = std::fs::File::from(w1);
            let mut f2 = std::fs::File::from(w2);
            f1.write_all(b"FROM_PIPE_A").expect("w1");
            f2.write_all(b"FROM_PIPE_B").expect("w2");
            drop(f1);
            drop(f2);

            let raw1 = r1.as_raw_fd();
            let raw2 = r2.as_raw_fd();
            // Swap their numbers if possible (or map raw1 -> raw2 and raw2 -> raw1, both >= 3).
            let target_a = raw2.max(3);
            let target_b = if raw1 >= 3 && raw1 != target_a {
                raw1
            } else {
                target_a + 1
            };

            let script = format!(
                "a=$(cat <&{target_a}); b=$(cat <&{target_b}); printf '%s|%s' \"$a\" \"$b\""
            );
            let spec = ProcessSpec::new("/bin/sh")
                .arg("-c")
                .arg(script)
                .parent_death_signal(Signal::KILL)
                .stdout(Stdio::piped())
                .fd(FdMap {
                    fd: r1,
                    target: target_a,
                })
                .fd(FdMap {
                    fd: r2,
                    target: target_b,
                });
            let child = ex
                .spawn_process("fd-swap", spec)
                .wait()
                .expect("job")
                .expect("spawn");
            let out = child.wait_with_output().expect("wait");
            assert!(
                out.status.success(),
                "stderr: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                String::from_utf8_lossy(&out.stdout),
                "FROM_PIPE_A|FROM_PIPE_B"
            );

            // Also test source == target (same fd number, FD_CLOEXEC cleared).
            let (r3, w3) = pipe_with(PipeFlags::CLOEXEC).expect("pipe 3");
            let mut f3 = std::fs::File::from(w3);
            f3.write_all(b"SAME_FD_OK").expect("w3");
            drop(f3);
            let same_fd = r3.as_raw_fd();
            assert!(same_fd >= 3);
            let spec_same = ProcessSpec::new("/bin/sh")
                .arg("-c")
                .arg(format!("cat <&{same_fd}"))
                .parent_death_signal(Signal::KILL)
                .stdout(Stdio::piped())
                .fd(FdMap {
                    fd: r3,
                    target: same_fd,
                });
            let child_same = ex
                .spawn_process("fd-same", spec_same)
                .wait()
                .expect("job")
                .expect("spawn");
            let out_same = child_same.wait_with_output().expect("wait");
            assert!(out_same.status.success());
            assert_eq!(String::from_utf8_lossy(&out_same.stdout), "SAME_FD_OK");

            let _ = rt.shutdown();
        }
        "full_spec_and_validation" => {
            let rt = init(AppInfo {
                name: "spawn-full-test",
                version: "0.1.0",
                kind: AppKind::Test,
            })
            .expect("init");
            let mut rt_cfg = RuntimeConfig::default();
            rt_cfg.set_keepalive_ms(150);
            let _ = rt.apply(&LogConfig::default(), &rt_cfg).expect("apply");
            let ex = exec().expect("exec");

            // 1. Full happy path: pdeathsig(KILL) + piped stdout/stderr + process_group(0) + FdMap target 3.
            let (pr, pw) = pipe_with(PipeFlags::CLOEXEC).expect("pipe");
            let mut fw = std::fs::File::from(pw);
            fw.write_all(b"FD3_PAYLOAD").expect("write fd3");
            drop(fw);

            let spec = ProcessSpec::new("/bin/sh")
                .arg("-c")
                .arg("d=$(cat <&3); printf 'OUT:%s:%s' \"$$\" \"$d\"; printf 'ERR_OK' >&2")
                .parent_death_signal(Signal::KILL)
                .process_group(0)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .fd(FdMap { fd: pr, target: 3 });

            let mut child = ex
                .spawn_process("full-happy", spec)
                .wait()
                .expect("job")
                .expect("spawn");
            let child_pid = child.id();

            // Check pgid == child_pid (or read output + verify).
            let mut out_s = String::new();
            let mut err_s = String::new();
            child
                .stdout
                .take()
                .expect("stdout")
                .read_to_string(&mut out_s)
                .expect("read stdout");
            child
                .stderr
                .take()
                .expect("stderr")
                .read_to_string(&mut err_s)
                .expect("read stderr");
            let status = child.wait().expect("wait");
            assert!(status.success());
            assert_eq!(out_s, format!("OUT:{child_pid}:FD3_PAYLOAD"));
            assert_eq!(err_s, "ERR_OK");

            // Verify ouro-proc is registered in Exec::threads().
            let threads = ex.threads();
            assert!(
                threads
                    .iter()
                    .any(|t| t.name == "ouro-proc" && t.role == "proc"),
                "expected ouro-proc in Exec::threads(), got {threads:?}"
            );

            // Verify child survives keepalive_ms + 1s of pool idling (forked from ouro-proc, not pool).
            let long_spec = ProcessSpec::new("/usr/bin/sleep")
                .arg("5")
                .parent_death_signal(Signal::KILL)
                .process_group(0);
            let mut long_child = ex
                .spawn_process("survive-keepalive", long_spec)
                .wait()
                .expect("job")
                .expect("spawn");
            let pgid_stat = fs::read_to_string(format!("/proc/{}/stat", long_child.id()))
                .expect("read child stat");
            let after_comm = pgid_stat.rsplit_once(')').expect("comm").1;
            let pgrp: u32 = after_comm
                .split_whitespace()
                .nth(2)
                .expect("pgrp field")
                .parse()
                .expect("parse pgrp");
            assert_eq!(pgrp, long_child.id(), "expected pgid == child_pid");

            std::thread::sleep(Duration::from_millis(1250));
            assert!(
                long_child.try_wait().expect("try_wait").is_none(),
                "child must still be alive past keepalive_ms + 1s"
            );
            drop(long_child.kill());
            drop(long_child.wait());

            // 2. Validation rejections (no process spawned):
            // target < 3
            for bad_target in [0, 1, 2] {
                let (r, _w) = pipe_with(PipeFlags::CLOEXEC).expect("pipe");
                let err = ex
                    .spawn_process(
                        "bad-fd",
                        ProcessSpec::new("/usr/bin/true").fd(FdMap {
                            fd: r,
                            target: bad_target,
                        }),
                    )
                    .wait()
                    .expect("job")
                    .expect_err("target < 3 must fail");
                assert_eq!(err.kind(), ErrorKind::InvalidInput);
            }

            // Duplicate targets
            let (r1, _w1) = pipe_with(PipeFlags::CLOEXEC).expect("pipe");
            let (r2, _w2) = pipe_with(PipeFlags::CLOEXEC).expect("pipe");
            let dup_err = ex
                .spawn_process(
                    "dup-fd",
                    ProcessSpec::new("/usr/bin/true")
                        .fd(FdMap { fd: r1, target: 3 })
                        .fd(FdMap { fd: r2, target: 3 }),
                )
                .wait()
                .expect("job")
                .expect_err("duplicate target must fail");
            assert_eq!(dup_err.kind(), ErrorKind::InvalidInput);

            // Unmapped signal
            let unmapped_err = ex
                .spawn_process(
                    "unmapped-sig",
                    ProcessSpec::new("/usr/bin/true").parent_death_signal(Signal::PIPE),
                )
                .wait()
                .expect("job")
                .expect_err("unmapped signal must fail");
            assert_eq!(unmapped_err.kind(), ErrorKind::InvalidInput);

            // arg0 + parent_death_signal
            let arg0_err = ex
                .spawn_process(
                    "arg0-pdeathsig",
                    ProcessSpec::new("/usr/bin/true")
                        .arg0("custom")
                        .parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("arg0 + pdeathsig must fail");
            assert_eq!(arg0_err.kind(), ErrorKind::InvalidInput);

            // relative program + parent_death_signal
            let rel_err = ex
                .spawn_process(
                    "rel-pdeathsig",
                    ProcessSpec::new("true").parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("relative program + pdeathsig must fail");
            assert_eq!(rel_err.kind(), ErrorKind::InvalidInput);

            // Pre-spawn checks with parent_death_signal:
            let tmp = std::env::temp_dir().join(format!("ouro-spawn-check-{}", std::process::id()));
            drop(fs::remove_dir_all(&tmp));
            fs::create_dir_all(&tmp).expect("mkdir");

            // Missing program -> NotFound
            let missing_err = ex
                .spawn_process(
                    "missing",
                    ProcessSpec::new(tmp.join("does-not-exist")).parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("missing program must fail");
            assert_eq!(missing_err.kind(), ErrorKind::NotFound);

            // Non-executable file -> PermissionDenied
            let non_exec = tmp.join("non_exec");
            fs::write(&non_exec, "#!/bin/sh\n").expect("write");
            fs::set_permissions(&non_exec, fs::Permissions::from_mode(0o644)).expect("chmod");
            let non_exec_err = ex
                .spawn_process(
                    "non-exec",
                    ProcessSpec::new(&non_exec).parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("non-exec must fail");
            assert_eq!(non_exec_err.kind(), ErrorKind::PermissionDenied);

            // Directory with execute bit -> PermissionDenied
            let exec_dir = tmp.join("exec_dir");
            fs::create_dir_all(&exec_dir).expect("mkdir");
            fs::set_permissions(&exec_dir, fs::Permissions::from_mode(0o755)).expect("chmod");
            let dir_err = ex
                .spawn_process(
                    "exec-dir",
                    ProcessSpec::new(&exec_dir).parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("dir must fail");
            assert_eq!(dir_err.kind(), ErrorKind::PermissionDenied);

            // Shebang with missing interpreter -> NotFound
            let bad_interp = tmp.join("bad_interp.sh");
            fs::write(&bad_interp, "#!/no/such/interpreter/xyz\n").expect("write");
            fs::set_permissions(&bad_interp, fs::Permissions::from_mode(0o755)).expect("chmod");
            let bad_interp_err = ex
                .spawn_process(
                    "bad-interp",
                    ProcessSpec::new(&bad_interp).parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("missing shebang interpreter must fail");
            assert_eq!(bad_interp_err.kind(), ErrorKind::NotFound);

            // Shebang with directory interpreter -> PermissionDenied
            let dir_interp = tmp.join("dir_interp.sh");
            fs::write(&dir_interp, format!("#!{}\n", exec_dir.display())).expect("write");
            fs::set_permissions(&dir_interp, fs::Permissions::from_mode(0o755)).expect("chmod");
            let dir_interp_err = ex
                .spawn_process(
                    "dir-interp",
                    ProcessSpec::new(&dir_interp).parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("directory shebang interpreter must fail");
            assert_eq!(dir_interp_err.kind(), ErrorKind::PermissionDenied);

            drop(fs::remove_dir_all(&tmp));
            let _ = rt.shutdown();
        }
        "f2_hardening" => {
            let rt = init(AppInfo {
                name: "spawn-f2-test",
                version: "0.1.0",
                kind: AppKind::Test,
            })
            .expect("init");
            let ex = exec().expect("exec");

            let tmp = std::env::temp_dir().join(format!("ouro-spawn-f2-{}", std::process::id()));
            drop(fs::remove_dir_all(&tmp));
            fs::create_dir_all(&tmp).expect("mkdir");

            // 1. CRLF shebang: #!/bin/sh\r\n must NOT strip \r -> NotFound.
            let crlf_script = tmp.join("crlf.sh");
            fs::write(&crlf_script, b"#!/bin/sh\r\necho hi\r\n").expect("write crlf");
            fs::set_permissions(&crlf_script, fs::Permissions::from_mode(0o755)).expect("chmod");
            let crlf_err = ex
                .spawn_process(
                    "crlf-shebang",
                    ProcessSpec::new(&crlf_script).parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("CRLF shebang must fail");
            assert_eq!(crlf_err.kind(), ErrorKind::NotFound, "got {crlf_err:?}");

            // 2. Empty shebang: #!\n must fail with ENOEXEC before spawning setpriv (no /bin/sh).
            let empty_sb = tmp.join("empty_sb.sh");
            let marker = tmp.join("should_not_exist");
            fs::write(&empty_sb, format!("#!\ntouch {}\n", marker.display()))
                .expect("write empty_sb");
            fs::set_permissions(&empty_sb, fs::Permissions::from_mode(0o755)).expect("chmod");
            let empty_err = ex
                .spawn_process(
                    "empty-shebang",
                    ProcessSpec::new(&empty_sb).parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("empty shebang must fail");
            assert_eq!(
                empty_err.raw_os_error(),
                Some(rustix::io::Errno::NOEXEC.raw_os_error()),
                "expected ENOEXEC, got {empty_err:?}"
            );
            assert!(!marker.exists(), "empty shebang must not execute script");

            // 3. Relative shebang #!./interp resolved against spec.current_dir.
            let rel_interp = tmp.join("interp");
            fs::write(&rel_interp, "#!/bin/sh\nprintf REL_OK\n").expect("write interp");
            fs::set_permissions(&rel_interp, fs::Permissions::from_mode(0o755)).expect("chmod");
            let rel_script = tmp.join("use_rel.sh");
            fs::write(&rel_script, "#!./interp\n").expect("write use_rel");
            fs::set_permissions(&rel_script, fs::Permissions::from_mode(0o755)).expect("chmod");
            let rel_child = ex
                .spawn_process(
                    "rel-shebang",
                    ProcessSpec::new(&rel_script)
                        .current_dir(&tmp)
                        .parent_death_signal(Signal::KILL)
                        .stdout(Stdio::piped()),
                )
                .wait()
                .expect("job")
                .expect("relative shebang with current_dir must succeed");
            let rel_out = rel_child.wait_with_output().expect("wait");
            assert!(rel_out.status.success());
            assert_eq!(String::from_utf8_lossy(&rel_out.stdout), "REL_OK");

            // 4. FdMap target == i32::MAX must fail with InvalidInput.
            let (rmax, _wmax) = pipe_with(PipeFlags::CLOEXEC).expect("pipe");
            let max_err = ex
                .spawn_process(
                    "fd-max",
                    ProcessSpec::new("/usr/bin/true").fd(FdMap {
                        fd: rmax,
                        target: i32::MAX,
                    }),
                )
                .wait()
                .expect("job")
                .expect_err("target == i32::MAX must fail");
            assert_eq!(max_err.kind(), ErrorKind::InvalidInput);

            // 5. Non-CLOEXEC FdMap.fd (rustix::pipe::pipe()): parent fd gets FD_CLOEXEC set so
            // child only sees target fd (3), not the original non-CLOEXEC raw fd.
            let (r_noclx, w_noclx) = pipe().expect("non-cloexec pipe");
            let orig_raw = r_noclx.as_raw_fd();
            assert!(orig_raw >= 3);
            let mut fw = std::fs::File::from(w_noclx);
            fw.write_all(b"NOCLX_OK").expect("write");
            drop(fw);
            let target_fd = if orig_raw == 3 { 4 } else { 3 };
            let check_script = format!(
                "val=$(cat <&{target_fd}); if [ -e /proc/$$/fd/{orig_raw} ]; then echo LEAKED; else printf %s \"$val\"; fi"
            );
            let noclx_child = ex
                .spawn_process(
                    "fd-non-cloexec",
                    ProcessSpec::new("/bin/sh")
                        .arg("-c")
                        .arg(check_script)
                        .stdout(Stdio::piped())
                        .fd(FdMap {
                            fd: r_noclx,
                            target: target_fd,
                        }),
                )
                .wait()
                .expect("job")
                .expect("spawn non-cloexec fd");
            let noclx_out = noclx_child.wait_with_output().expect("wait");
            assert!(noclx_out.status.success());
            assert_eq!(
                String::from_utf8_lossy(&noclx_out.stdout),
                "NOCLX_OK",
                "non-CLOEXEC parent fd leaked into child"
            );

            // 6. FIFO as executable with parent_death_signal must fail non-blocking with PermissionDenied.
            let fifo = tmp.join("exec_fifo");
            let mkfifo = Command::new("/usr/bin/mkfifo")
                .arg("-m")
                .arg("0755")
                .arg(&fifo)
                .status()
                .expect("mkfifo");
            assert!(mkfifo.success());
            let fifo_err = ex
                .spawn_process(
                    "fifo-exec",
                    ProcessSpec::new(&fifo).parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("job")
                .expect_err("FIFO executable must fail");
            assert_eq!(fifo_err.kind(), ErrorKind::PermissionDenied);

            drop(fs::remove_dir_all(&tmp));
            let _ = rt.shutdown();
        }
        other => panic!("unknown mode: {other}"),
    }
}

#[test]
fn spawn_process_strips_gpu_and_marker_env_vars_unless_overridden() {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = Command::new(exe);
    cmd.arg("--exact")
        .arg("subprocess_dispatch")
        .arg("--nocapture")
        .env("OURO_SPAWN_TEST_MODE", "env_stripping");
    for var in child_env::GPU_ENV_VARS {
        cmd.env(var, "contaminated");
    }
    cmd.env(child_env::LAUNCH_MARKER, "1:NVIDIA");
    cmd.env(child_env::REEXEC_MARKER, "99999");

    let out = cmd.output().expect("run env_stripping subprocess");
    assert!(
        out.status.success(),
        "env_stripping failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn spawn_process_full_spec_and_validation() {
    let out = run_subprocess_mode("full_spec_and_validation");
    assert!(
        out.status.success(),
        "full_spec_and_validation failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn spawn_process_fd_swap_and_same_fd() {
    let out = run_subprocess_mode("fd_swap_and_same_fd");
    assert!(
        out.status.success(),
        "fd_swap_and_same_fd failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn spawn_process_pdeathsig_kills_child_when_parent_exits() {
    let out = run_subprocess_mode("pdeathsig_parent");
    assert!(
        out.status.success(),
        "pdeathsig_parent failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let child_pid: u32 = stdout
        .lines()
        .find_map(|l| l.strip_prefix("CHILD_PID="))
        .expect("CHILD_PID line")
        .trim()
        .parse()
        .expect("parse child_pid");

    // Wait up to 2s for child_pid to vanish from /proc.
    let start = Instant::now();
    let proc_dir = format!("/proc/{child_pid}");
    while start.elapsed() < Duration::from_secs(2) {
        if !std::path::Path::new(&proc_dir).exists() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("child pid {child_pid} still alive after parent exited (PDEATHSIG failed)");
}

#[test]
fn spawn_process_f2_shebang_fd_and_fifo_hardening() {
    let out = run_subprocess_mode("f2_hardening");
    assert!(
        out.status.success(),
        "f2_hardening failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
