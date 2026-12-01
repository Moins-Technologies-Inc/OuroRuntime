//! Process-level test for `main_init!` with empty argv (D1-N6, CORE-010 acceptance 20).

#[cfg(target_os = "linux")]
fn main() {
    use ouro_runtime::{AppKind, HookError, HookOutput, PreThreadCtx, child_env, main_init};
    use std::ffi::OsString;
    use std::process::Command;

    fn hook_set_var(_ctx: &PreThreadCtx) -> Result<HookOutput, HookError> {
        Ok(HookOutput {
            set_env: vec![(OsString::from("OURO_EMPTY_ARGV_VAR"), OsString::from("ok"))],
            notes: Vec::new(),
        })
    }

    if std::env::var("OURO_EMPTY_ARGV_CHILD").is_ok() {
        let rt = main_init!(AppKind::Test, pre_thread = [hook_set_var]).expect("main_init");
        assert_eq!(std::env::var("OURO_EMPTY_ARGV_VAR").as_deref(), Ok("ok"));
        let args: Vec<OsString> = std::env::args_os().collect();
        // Linux >= 5.18 synthesizes argv[0] = "" on empty-argv execve; older kernels pass empty argv so re-exec uses "/proc/self/exe".
        assert_eq!(
            args.len(),
            1,
            "expected 1 arg after empty-argv re-exec, got {args:?}"
        );
        assert!(
            args[0].is_empty() || args[0] == "/proc/self/exe",
            "unexpected argv[0]: {:?}",
            args[0]
        );
        let _ = rt.shutdown();
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    let out = Command::new("/usr/bin/python3")
        .arg("-c")
        .arg("import ctypes, os, sys; libc = ctypes.CDLL(None); exe = os.fsencode(sys.argv[1]); argv = (ctypes.c_char_p * 1)(None); env = [os.fsencode(f'{k}={v}') for k, v in os.environ.items()]; envp = (ctypes.c_char_p * (len(env) + 1))(*env, None); libc.execve(exe, argv, envp); sys.exit(127)")
        .arg(&exe)
        .env("OURO_EMPTY_ARGV_CHILD", "1")
        .env_remove("OURO_EMPTY_ARGV_VAR")
        .env_remove(child_env::REEXEC_MARKER)
        .output()
        .expect("execve empty argv via python3");
    assert!(
        out.status.success(),
        "empty argv child failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[cfg(not(target_os = "linux"))]
fn main() {}
