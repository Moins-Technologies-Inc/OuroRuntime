//! Process-level integration tests for `main_init!` pre-thread hooks (CORE-010 acceptance 20).
//!
//! Uses `harness = false` so child invocations start genuinely single-threaded (1 OS thread),
//! matching real Ouro binaries.

#[cfg(target_os = "linux")]
mod linux_tests {
    use std::ffi::OsString;
    use std::fs;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use ouro_runtime::{
        AppKind, HookError, HookNote, HookOutput, InitError, PreThreadCtx, ProcessSpec, child_env,
        exec, main_init, relaunch,
    };

    fn hook_set_a(_ctx: &PreThreadCtx) -> Result<HookOutput, HookError> {
        Ok(HookOutput {
            set_env: vec![(OsString::from("OURO_HOOK_A"), OsString::from("alpha"))],
            notes: vec![HookNote::info("hook_a", "hook_a_ready")],
        })
    }

    fn hook_read_a_set_b(ctx: &PreThreadCtx) -> Result<HookOutput, HookError> {
        let seen = ctx
            .env("OURO_HOOK_A")
            .unwrap_or_else(|| OsString::from("missing"));
        let mut val = OsString::from("saw_");
        val.push(seen);
        Ok(HookOutput {
            set_env: vec![(OsString::from("OURO_HOOK_B"), val)],
            notes: vec![HookNote::info("hook_b", "hook_b_ready")],
        })
    }

    fn hook_non_idempotent(_ctx: &PreThreadCtx) -> Result<HookOutput, HookError> {
        let next = match std::env::var("OURO_FLIP").as_deref() {
            Ok("1") => "2",
            _ => "1",
        };
        Ok(HookOutput {
            set_env: vec![(OsString::from("OURO_FLIP"), OsString::from(next))],
            notes: Vec::new(),
        })
    }

    fn hook_spawns_thread(_ctx: &PreThreadCtx) -> Result<HookOutput, HookError> {
        let b = Arc::new(Barrier::new(2));
        let b2 = Arc::clone(&b);
        let _jh = thread::spawn(move || {
            b2.wait();
            thread::sleep(std::time::Duration::from_secs(5));
        });
        b.wait();
        Ok(HookOutput {
            set_env: vec![(OsString::from("OURO_SHOULD_NOT_SET"), OsString::from("1"))],
            notes: Vec::new(),
        })
    }

    fn hook_returns_err(_ctx: &PreThreadCtx) -> Result<HookOutput, HookError> {
        Err(HookError::failed("failing_hook", "environment unusable"))
    }

    fn hook_e2big(_ctx: &PreThreadCtx) -> Result<HookOutput, HookError> {
        // Exceeds Linux MAX_ARG_STRLEN (128 KiB per env string) -> execve returns E2BIG.
        Ok(HookOutput {
            set_env: vec![(
                OsString::from("OURO_E2BIG"),
                OsString::from("x".repeat(200_000)),
            )],
            notes: Vec::new(),
        })
    }

    fn run_child(
        mode: &str,
        extra_args: &[&str],
        extra_env: &[(&str, &str)],
    ) -> std::process::Output {
        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = Command::new(exe);
        cmd.args(extra_args)
            .env("OURO_MAIN_INIT_MODE", mode)
            .env_remove("OURO_HOOK_A")
            .env_remove("OURO_HOOK_B")
            .env_remove(child_env::REEXEC_MARKER);
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        cmd.output().expect("run child mode")
    }

    fn dispatch_child(mode: &str) {
        match mode {
            "ordered_hooks_and_args" => {
                if let Ok(counter_path) = std::env::var("OURO_EXEC_COUNTER") {
                    let mut f = fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(counter_path)
                        .expect("open counter");
                    use std::io::Write;
                    writeln!(f, "pass").expect("write pass");
                }
                let rt = main_init!(AppKind::Cli, pre_thread = [hook_set_a, hook_read_a_set_b])
                    .expect("main_init");
                assert_eq!(std::env::var("OURO_HOOK_A").as_deref(), Ok("alpha"));
                assert_eq!(std::env::var("OURO_HOOK_B").as_deref(), Ok("saw_alpha"));
                let args: Vec<String> = std::env::args().collect();
                println!("ARGV0={}", args.first().cloned().unwrap_or_default());
                println!("ARGS={}", args.join("|"));
                println!(
                    "REEXEC_MARKER={}",
                    std::env::var(child_env::REEXEC_MARKER).unwrap_or_default()
                );
                println!("PID={}", std::process::id());
                let _ = rt.shutdown();
            }
            "parent_spawns_child_and_intermediary" => {
                let rt = main_init!(AppKind::Test, pre_thread = [hook_set_a]).expect("parent init");
                assert_eq!(
                    std::env::var(child_env::REEXEC_MARKER).as_deref(),
                    Ok(std::process::id().to_string().as_str())
                );
                let ex = exec().expect("exec");
                let exe = std::env::current_exe().expect("exe");

                // 1. Direct child via spawn_process: OURO_INIT_REEXEC stripped, child re-execs cleanly.
                let spec = ProcessSpec::new(exe.clone())
                    .env("OURO_MAIN_INIT_MODE", "ordered_hooks_and_args")
                    .env_remove("OURO_HOOK_A")
                    .env_remove("OURO_HOOK_B")
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped());
                let out = ex
                    .spawn_process("ouro-child", spec)
                    .wait()
                    .expect("job")
                    .expect("spawn")
                    .wait_with_output()
                    .expect("wait");
                assert!(
                    out.status.success(),
                    "direct child failed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );

                // 2. Non-Ouro intermediary (/bin/sh) keeping OURO_INIT_REEXEC=<parent_pid> intact.
                let mut sh = Command::new("/bin/sh");
                sh.arg("-c")
                    .arg("unset OURO_HOOK_A OURO_HOOK_B; exec \"$1\"")
                    .arg("sh")
                    .arg(&exe)
                    .env("OURO_MAIN_INIT_MODE", "ordered_hooks_and_args");
                let sh_out = sh.output().expect("intermediary");
                assert!(
                    sh_out.status.success(),
                    "intermediary child failed: {}",
                    String::from_utf8_lossy(&sh_out.stderr)
                );

                let _ = rt.shutdown();
            }
            "relaunch_after_reexec" => {
                let rt = main_init!(AppKind::Test, pre_thread = [hook_set_a]).expect("init");
                if std::env::var("OURO_AFTER_RELAUNCH").is_err() {
                    let Err(err) = relaunch(&[("OURO_AFTER_RELAUNCH", "1")]);
                    panic!("relaunch failed: {err}");
                }
                assert_eq!(std::env::var("OURO_AFTER_RELAUNCH").as_deref(), Ok("1"));
                assert_eq!(std::env::var("OURO_HOOK_A").as_deref(), Ok("alpha"));
                let _ = rt.shutdown();
            }
            "pre_existing_thread" => {
                let b = Arc::new(Barrier::new(2));
                let b2 = Arc::clone(&b);
                let _jh = thread::spawn(move || {
                    b2.wait();
                    thread::sleep(std::time::Duration::from_secs(5));
                });
                b.wait();
                let err = main_init!(AppKind::Test, pre_thread = [hook_set_a])
                    .err()
                    .expect("must fail NotSingleThreaded");
                assert!(
                    matches!(err, InitError::NotSingleThreaded { threads, .. } if threads >= 2),
                    "unexpected error: {err:?}"
                );
                assert!(std::env::var("OURO_HOOK_A").is_err());
            }
            "hook_spawns_thread" => {
                let err = main_init!(AppKind::Test, pre_thread = [hook_spawns_thread])
                    .err()
                    .expect("must fail NotSingleThreaded");
                assert!(
                    matches!(err, InitError::NotSingleThreaded { threads, .. } if threads >= 2),
                    "unexpected error: {err:?}"
                );
                assert!(std::env::var("OURO_SHOULD_NOT_SET").is_err());
            }
            "reexec_loop" => {
                let err = main_init!(AppKind::Test, pre_thread = [hook_non_idempotent])
                    .err()
                    .expect("must fail ReexecLoop");
                assert!(
                    matches!(err, InitError::ReexecLoop { .. }),
                    "unexpected error: {err:?}"
                );
            }
            "hook_error" => {
                let err = main_init!(AppKind::Test, pre_thread = [hook_returns_err])
                    .err()
                    .expect("must fail Hook");
                assert!(
                    matches!(err, InitError::Hook { .. }),
                    "unexpected error: {err:?}"
                );
            }
            "reexec_failed_e2big" => {
                let err = main_init!(AppKind::Test, pre_thread = [hook_e2big])
                    .err()
                    .expect("must fail ReexecFailed");
                assert!(
                    matches!(err, InitError::ReexecFailed { .. }),
                    "unexpected error: {err:?}"
                );
            }
            other => panic!("unknown mode: {other}"),
        }
    }

    pub fn run_all() {
        if let Ok(mode) = std::env::var("OURO_MAIN_INIT_MODE") {
            dispatch_child(&mode);
            return;
        }

        // 1. Ordered hooks, single re-exec, custom argv[0] + CLI args, steady-state notes, and 0-reexec pass.
        let counter = std::env::temp_dir().join(format!("ouro-reexec-cnt-{}", std::process::id()));
        drop(fs::remove_file(&counter));

        let exe = std::env::current_exe().expect("exe");
        let mut cmd = Command::new(&exe);
        cmd.arg0("custom-ouro-argv0")
            .arg("--flag")
            .arg("val123")
            .env("OURO_MAIN_INIT_MODE", "ordered_hooks_and_args")
            .env("OURO_EXEC_COUNTER", &counter)
            .env_remove("OURO_HOOK_A")
            .env_remove("OURO_HOOK_B")
            .env_remove(child_env::REEXEC_MARKER);
        let out = cmd.output().expect("run");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "ordered_hooks failed:\n{stdout}\n{stderr}"
        );
        let passes = fs::read_to_string(&counter).expect("read counter");
        assert_eq!(passes.lines().count(), 2, "expected 1 re-exec (2 passes)");
        assert!(
            stdout.contains("ARGV0=custom-ouro-argv0"),
            "stdout: {stdout}"
        );
        assert!(
            stdout.contains("ARGS=custom-ouro-argv0|--flag|val123"),
            "stdout: {stdout}"
        );
        assert!(stderr.contains("hook_a_ready"), "stderr: {stderr}");
        assert!(stderr.contains("hook_b_ready"), "stderr: {stderr}");

        // 0 re-execs when environment already matches.
        drop(fs::remove_file(&counter));
        let out2 = run_child(
            "ordered_hooks_and_args",
            &["--flag", "val123"],
            &[
                ("OURO_EXEC_COUNTER", counter.to_str().expect("str")),
                ("OURO_HOOK_A", "alpha"),
                ("OURO_HOOK_B", "saw_alpha"),
            ],
        );
        assert!(out2.status.success());
        let passes2 = fs::read_to_string(&counter).expect("read counter 2");
        assert_eq!(passes2.lines().count(), 1, "expected 0 re-execs (1 pass)");
        drop(fs::remove_file(&counter));

        // 2. Parent self-reexec spawns child via spawn_process + non-Ouro intermediary.
        let out_parent = run_child("parent_spawns_child_and_intermediary", &[], &[]);
        assert!(
            out_parent.status.success(),
            "parent_spawns_child failed:\n{}\n{}",
            String::from_utf8_lossy(&out_parent.stdout),
            String::from_utf8_lossy(&out_parent.stderr)
        );

        // 3. relaunch after self re-exec does not hit ReexecLoop.
        let out_relaunch = run_child("relaunch_after_reexec", &[], &[]);
        assert!(
            out_relaunch.status.success(),
            "relaunch_after_reexec failed:\n{}\n{}",
            String::from_utf8_lossy(&out_relaunch.stdout),
            String::from_utf8_lossy(&out_relaunch.stderr)
        );

        // 4. NotSingleThreaded before and after hook.
        for mode in ["pre_existing_thread", "hook_spawns_thread"] {
            let out_nst = run_child(mode, &[], &[]);
            assert!(
                out_nst.status.success(),
                "{mode} failed:\n{}\n{}",
                String::from_utf8_lossy(&out_nst.stdout),
                String::from_utf8_lossy(&out_nst.stderr)
            );
        }

        // 5. ReexecLoop on non-idempotent hook.
        let out_loop = run_child("reexec_loop", &[], &[]);
        assert!(
            out_loop.status.success(),
            "reexec_loop failed:\n{}\n{}",
            String::from_utf8_lossy(&out_loop.stdout),
            String::from_utf8_lossy(&out_loop.stderr)
        );

        // 6. Hook error aborts with InitError::Hook.
        let out_herr = run_child("hook_error", &[], &[]);
        assert!(
            out_herr.status.success(),
            "hook_error failed:\n{}\n{}",
            String::from_utf8_lossy(&out_herr.stdout),
            String::from_utf8_lossy(&out_herr.stderr)
        );

        // 7. ReexecFailed on E2BIG.
        let out_e2big = run_child("reexec_failed_e2big", &[], &[]);
        assert!(
            out_e2big.status.success(),
            "reexec_failed_e2big failed:\n{}\n{}",
            String::from_utf8_lossy(&out_e2big.stdout),
            String::from_utf8_lossy(&out_e2big.stderr)
        );
    }
}

fn main() {
    #[cfg(target_os = "linux")]
    linux_tests::run_all();
}
