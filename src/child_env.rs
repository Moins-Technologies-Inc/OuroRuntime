//! Child process environment sanitisation (CORE-010 R12, S-B2).
//!
//! Variables that a launcher or [`crate::main_init!`] may have set for this process must never
//! leak into spawned children unless the caller explicitly sets them on the child command.

use std::collections::HashSet;
use std::ffi::OsStr;
use std::process::Command;

/// GPU loader and PRIME environment variables stripped from child processes by default.
pub const GPU_ENV_VARS: &[&str] = &[
    "VK_LOADER_DRIVERS_SELECT",
    "VK_LOADER_DRIVERS_DISABLE",
    "__EGL_VENDOR_LIBRARY_FILENAMES",
    "__GLX_VENDOR_LIBRARY_NAME",
    "DRI_PRIME",
    "__NV_PRIME_RENDER_OFFLOAD",
];

/// Launch marker owned by CORE-002 (`<generation>:<NAME>[,<NAME>...]`), stripped from children.
pub const LAUNCH_MARKER: &str = "OURO_GPU_LAUNCH";

/// PID-scoped `<pid>` loop guard set by [`crate::main_init!`] self re-exec, stripped from children.
pub const REEXEC_MARKER: &str = "OURO_INIT_REEXEC";

/// Remove [`GPU_ENV_VARS`], [`LAUNCH_MARKER`], and [`REEXEC_MARKER`] from `cmd` unless the
/// caller explicitly set a value for that variable via `Command::env` / `Command::envs`.
///
/// ```
/// use std::process::Command;
/// use ouro_runtime::child_env;
///
/// let mut cmd = Command::new("/usr/bin/env");
/// cmd.env("DRI_PRIME", "1");
/// child_env::sanitize(&mut cmd);
/// ```
pub fn sanitize(cmd: &mut Command) {
    let _ = sanitize_and_list(cmd);
}

#[cfg(target_os = "linux")]
pub(crate) fn sanitize_and_list(cmd: &mut Command) -> Vec<&'static str> {
    sanitize_inner(cmd)
}

#[cfg(not(target_os = "linux"))]
fn sanitize_and_list(cmd: &mut Command) -> Vec<&'static str> {
    sanitize_inner(cmd)
}

fn sanitize_inner(cmd: &mut Command) -> Vec<&'static str> {
    let explicit: HashSet<&OsStr> = cmd.get_envs().filter_map(|(k, v)| v.map(|_| k)).collect();

    let to_remove: Vec<&'static str> = GPU_ENV_VARS
        .iter()
        .copied()
        .chain([LAUNCH_MARKER, REEXEC_MARKER])
        .filter(|name| !explicit.contains(OsStr::new(name)))
        .collect();

    let mut stripped = Vec::new();
    for &name in &to_remove {
        cmd.env_remove(name);
        if std::env::var_os(name).is_some() {
            stripped.push(name);
        }
    }
    stripped
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_removes_markers_and_keeps_explicit_overrides() {
        let mut cmd = Command::new("/usr/bin/true");
        cmd.env("DRI_PRIME", "1");
        sanitize(&mut cmd);

        let envs: Vec<(&OsStr, Option<&OsStr>)> = cmd.get_envs().collect();
        assert!(envs.contains(&(OsStr::new("DRI_PRIME"), Some(OsStr::new("1")))));
        assert!(envs.contains(&(OsStr::new("VK_LOADER_DRIVERS_SELECT"), None)));
        assert!(envs.contains(&(OsStr::new(LAUNCH_MARKER), None)));
        assert!(envs.contains(&(OsStr::new(REEXEC_MARKER), None)));
    }

    #[test]
    fn sanitize_and_list_reports_only_vars_present_in_parent_env() {
        let mut cmd = Command::new("/usr/bin/true");
        let reported = sanitize_and_list(&mut cmd);

        for &name in GPU_ENV_VARS.iter().chain(&[LAUNCH_MARKER, REEXEC_MARKER]) {
            let in_parent = std::env::var_os(name).is_some();
            assert_eq!(
                reported.contains(&name),
                in_parent,
                "sanitize_and_list mismatch for {name}: in_parent={in_parent}, reported={reported:?}"
            );
            assert!(
                cmd.get_envs()
                    .any(|(k, v)| k == OsStr::new(name) && v.is_none()),
                "cmd.env_remove must still be called for {name}"
            );
        }
    }
}
