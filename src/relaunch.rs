//! Linux self-relaunch via `/proc/self/exe` (CORE-010 §1, acceptance 16).

use std::convert::Infallible;
use std::os::unix::process::CommandExt;
use std::process::Command;

use crate::child_env;
use crate::error::{self, Trace};
use crate::errors::RelaunchError;
use crate::restart::exit_for_restart;

/// Re-execute the current binary via `/proc/self/exe`, preserving `argv[0]` and arguments,
/// stripping [`child_env::GPU_ENV_VARS`], [`child_env::LAUNCH_MARKER`], and
/// [`child_env::REEXEC_MARKER`], and applying `set`.
///
/// If `/proc/self/exe` points at a deleted inode (for example after a package upgrade), calls
/// [`exit_for_restart`] with `"binary replaced"` (exit 75) instead of executing the old inode.
///
/// ```no_run
/// # #[cfg(target_os = "linux")]
/// # {
/// let _ = ouro_runtime::relaunch(&[("OURO_GPU_LAUNCH", "1:NVIDIA")]);
/// # }
/// ```
pub fn relaunch(set: &[(&str, &str)]) -> Result<Infallible, RelaunchError> {
    if let Ok(target) = std::fs::read_link("/proc/self/exe")
        && target
            .as_os_str()
            .as_encoded_bytes()
            .ends_with(b" (deleted)")
        && rustix::fs::stat("/proc/self/exe").map_or(true, |st| st.st_nlink == 0)
    {
        exit_for_restart("binary replaced");
    }

    let mut cmd = Command::new("/proc/self/exe");
    let mut args = std::env::args_os();
    if let Some(argv0) = args.next() {
        cmd.arg0(argv0);
        cmd.args(args);
    }

    child_env::sanitize(&mut cmd);
    for (k, v) in set {
        cmd.env(k, v);
    }

    let source = cmd.exec();
    let err = RelaunchError::Exec {
        source,
        trace: Trace::capture(),
    };
    error::report(&err);
    Err(err)
}
