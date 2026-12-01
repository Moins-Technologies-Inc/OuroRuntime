//! Linux `main_init!` pre-thread hooks, `/proc/self/stat` single-thread check, and safe self re-exec.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::Write;
use std::os::unix::process::CommandExt;
use std::process::Command;

use crate::child_env;
use crate::config::Level;
use crate::error::Trace;
use crate::errors::{HookError, InitError};
use crate::runtime::{AppInfo, AppKind, Runtime, init};
use crate::tls::RuntimeLogGuard;

/// Function signature for a pre-thread hook passed to [`crate::main_init!`].
///
/// Hooks run before any thread exists and never mutate the process environment directly (E14).
/// Desired external-loader variables are returned in [`HookOutput::set_env`]; hooks must be
/// idempotent across the single safe self re-exec.
pub type PreThreadHook = fn(&PreThreadCtx) -> Result<HookOutput, HookError>;

/// Diagnostic note returned by a [`PreThreadHook`] and logged once [`init`] installs the subscriber.
///
/// ```
/// # #[cfg(target_os = "linux")]
/// # {
/// use ouro_runtime::HookNote;
///
/// let note = HookNote::info("gpu", "selected primary adapter");
/// assert_eq!(note.hook, "gpu");
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookNote {
    /// Static hook identifier.
    pub hook: &'static str,
    /// Severity level for the logged event.
    pub level: Level,
    /// Human-readable diagnostic note.
    pub message: String,
}

impl HookNote {
    /// Construct an `info`-level pre-thread hook note.
    #[must_use]
    pub fn info(hook: &'static str, message: impl Into<String>) -> Self {
        Self {
            hook,
            level: Level::Info,
            message: message.into(),
        }
    }

    /// Construct a `warn`-level pre-thread hook note.
    #[must_use]
    pub fn warn(hook: &'static str, message: impl Into<String>) -> Self {
        Self {
            hook,
            level: Level::Warn,
            message: message.into(),
        }
    }

    /// Construct a `debug`-level pre-thread hook note.
    #[must_use]
    pub fn debug(hook: &'static str, message: impl Into<String>) -> Self {
        Self {
            hook,
            level: Level::Debug,
            message: message.into(),
        }
    }
}

/// Output produced by a [`PreThreadHook`].
///
/// ```
/// # #[cfg(target_os = "linux")]
/// # {
/// use ouro_runtime::HookOutput;
///
/// let out = HookOutput::default();
/// assert!(out.set_env.is_empty());
/// # }
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HookOutput {
    /// Environment variables to apply via safe self re-exec if they differ from the current env.
    pub set_env: Vec<(OsString, OsString)>,
    /// Diagnostic notes logged after [`init`] completes on the steady-state pass.
    pub notes: Vec<HookNote>,
}

/// Read-only context passed to each [`PreThreadHook`].
pub struct PreThreadCtx {
    /// Application name from `CARGO_PKG_NAME`.
    pub app: &'static str,
    /// Application kind passed to [`crate::main_init!`].
    pub kind: AppKind,
    env_overlay: BTreeMap<OsString, OsString>,
}

impl PreThreadCtx {
    /// Read `name` from earlier hooks' `set_env` overlay first, falling back to `std::env::var_os`.
    #[must_use]
    pub fn env(&self, name: &str) -> Option<OsString> {
        if let Some(val) = self.env_overlay.get(std::ffi::OsStr::new(name)) {
            return Some(val.clone());
        }
        std::env::var_os(name)
    }
}

/// Parse field 20 (`num_threads`) from a `/proc/self/stat` line.
///
/// Handles arbitrary spaces and parentheses inside `(comm)` by splitting after the last `')'`.
fn parse_proc_stat_num_threads(stat: &str) -> Option<usize> {
    let (_, after_comm) = stat.rsplit_once(')')?;
    // Field 3 (`state`) is index 0 after `')'`, so field 20 (`num_threads`) is index 17.
    after_comm.split_whitespace().nth(17)?.parse::<usize>().ok()
}

fn check_single_threaded() -> Result<(), InitError> {
    let stat = std::fs::read_to_string("/proc/self/stat").map_err(|source| {
        drop(writeln!(
            std::io::stderr(),
            "ouro-runtime: internal error: failed to read /proc/self/stat: {source}"
        ));
        InitError::ReexecFailed {
            source,
            trace: Trace::capture(),
        }
    })?;
    let threads = parse_proc_stat_num_threads(&stat).unwrap_or(0);
    if threads != 1 {
        drop(writeln!(
            std::io::stderr(),
            "ouro-runtime: internal error: started too late ({threads} threads active)"
        ));
        return Err(InitError::NotSingleThreaded {
            threads,
            trace: Trace::capture(),
        });
    }
    Ok(())
}

/// Safe runtime entry point invoked by [`crate::main_init!`].
#[doc(hidden)]
pub fn run_pre_thread_hooks(app: AppInfo, hooks: &[PreThreadHook]) -> Result<Runtime, InitError> {
    check_single_threaded()?;

    let mut ctx = PreThreadCtx {
        app: app.name,
        kind: app.kind,
        env_overlay: BTreeMap::new(),
    };
    let mut desired_env: BTreeMap<OsString, OsString> = BTreeMap::new();
    let mut notes: Vec<HookNote> = Vec::new();

    for hook in hooks {
        let out = hook(&ctx).map_err(|source| {
            drop(writeln!(
                std::io::stderr(),
                "ouro-runtime: pre-thread hook failed: {source}"
            ));
            InitError::Hook {
                source,
                trace: Trace::capture(),
            }
        })?;
        check_single_threaded()?;

        for (k, v) in out.set_env {
            ctx.env_overlay.insert(k.clone(), v.clone());
            desired_env.insert(k, v);
        }
        notes.extend(out.notes);
    }

    let needs_reexec = desired_env
        .iter()
        .any(|(k, v)| std::env::var_os(k).as_ref() != Some(v));

    if needs_reexec {
        let pid_marker = OsString::from(std::process::id().to_string());
        if std::env::var_os(child_env::REEXEC_MARKER).as_ref() == Some(&pid_marker) {
            drop(writeln!(
                std::io::stderr(),
                "ouro-runtime: internal error: startup loop ({}={})",
                child_env::REEXEC_MARKER,
                std::process::id()
            ));
            return Err(InitError::ReexecLoop {
                trace: Trace::capture(),
            });
        }

        let mut cmd = Command::new("/proc/self/exe");
        let mut args = std::env::args_os();
        if let Some(argv0) = args.next() {
            cmd.arg0(argv0);
            cmd.args(args);
        }
        for (k, v) in &desired_env {
            cmd.env(k, v);
        }
        cmd.env(child_env::REEXEC_MARKER, pid_marker);

        let source = cmd.exec();
        drop(writeln!(
            std::io::stderr(),
            "ouro-runtime: internal error: could not restart with environment: {source}"
        ));
        return Err(InitError::ReexecFailed {
            source,
            trace: Trace::capture(),
        });
    }

    let rt = init(app)?;
    if !notes.is_empty()
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
    {
        for note in &notes {
            match note.level {
                Level::Error => {
                    tracing::error!(hook = note.hook, note = %note.message, "pre-thread hook note");
                }
                Level::Warn => {
                    tracing::warn!(hook = note.hook, note = %note.message, "pre-thread hook note");
                }
                Level::Info => {
                    tracing::info!(hook = note.hook, note = %note.message, "pre-thread hook note");
                }
                Level::Debug => {
                    tracing::debug!(hook = note.hook, note = %note.message, "pre-thread hook note");
                }
                Level::Trace => {
                    tracing::trace!(hook = note.hook, note = %note.message, "pre-thread hook note");
                }
            }
        }
    }
    Ok(rt)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_proc_stat_handles_spaces_and_parentheses_in_comm() {
        let synthetic = "12345 (my (weird) app name) S 1 12345 12345 0 -1 4194304 10 0 0 0 0 0 0 0 20 0 4 0 100";
        assert_eq!(parse_proc_stat_num_threads(synthetic), Some(4));

        let single = "99 (a)) R 1 2 3 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 50";
        assert_eq!(parse_proc_stat_num_threads(single), Some(1));

        let live = std::fs::read_to_string("/proc/self/stat").expect("read /proc/self/stat");
        assert!(parse_proc_stat_num_threads(&live).is_some_and(|n| n >= 1));
    }
}
