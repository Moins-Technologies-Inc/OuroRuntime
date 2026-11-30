//! Linux child-process spawning via the registered `ouro-proc` thread (CORE-010 R12, E14, S-B1).

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read};
use std::os::fd::{OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

use command_fds::{CommandFdExt, FdMapping};
use rustix::fs::{Access, FileType};
pub use rustix::process::Signal;
use tokio::sync::oneshot;

use crate::blocking_pool::BlockingOutcome;
use crate::child_env;
use crate::exec::{Exec, ThreadInfo};
use crate::exec_shared::{AdmissionPermit, ExecShared};
use crate::job::{Job, ReportSlot};
use crate::tls::{PoolThreadGuard, RuntimeLogGuard};

/// Kernel `BINPRM_BUF_SIZE` limit inspected for `#!` shebang lines.
const BINPRM_BUF_SIZE: usize = 256;

/// Inherited file-descriptor mapping for [`ProcessSpec::fd`].
///
/// `target` must be `>= 3`; standard descriptors `0..=2` are configured via
/// [`ProcessSpec::stdin`], [`ProcessSpec::stdout`], and [`ProcessSpec::stderr`].
///
/// ```
/// # #[cfg(target_os = "linux")]
/// # {
/// use std::os::fd::OwnedFd;
/// use std::os::unix::net::UnixStream;
/// use ouro_runtime::FdMap;
///
/// let (a, _b) = UnixStream::pair().unwrap();
/// let map = FdMap { fd: OwnedFd::from(a), target: 3 };
/// assert_eq!(map.target, 3);
/// # }
/// ```
#[derive(Debug)]
pub struct FdMap {
    /// Owned file descriptor in the parent process.
    pub fd: OwnedFd,
    /// Target file descriptor number in the child process (`>= 3`).
    pub target: RawFd,
}

/// Owned child-process specification for [`Exec::spawn_process`].
///
/// Built with fluent methods so `ouro-runtime` constructs the final `std::process::Command`
/// directly (preserving stdio pipes, `process_group`, `current_dir`, and env even when wrapping
/// `/usr/bin/setpriv --pdeathsig <SIG_NAME> --`).
///
/// ```
/// # #[cfg(target_os = "linux")]
/// # {
/// use ouro_runtime::{ProcessSpec, Signal};
///
/// let spec = ProcessSpec::new("/usr/bin/true")
///     .arg("--help")
///     .parent_death_signal(Signal::KILL);
/// let _ = spec;
/// # }
/// ```
#[derive(Debug)]
pub struct ProcessSpec {
    program: OsString,
    arg0: Option<OsString>,
    args: Vec<OsString>,
    envs: Vec<(OsString, Option<OsString>)>,
    env_clear: bool,
    current_dir: Option<PathBuf>,
    stdin: Option<Stdio>,
    stdout: Option<Stdio>,
    stderr: Option<Stdio>,
    process_group: Option<i32>,
    parent_death_signal: Option<Signal>,
    fds: Vec<FdMap>,
}

impl ProcessSpec {
    /// Create a new process specification for `program`.
    #[must_use]
    pub fn new(program: impl Into<OsString>) -> Self {
        Self {
            program: program.into(),
            arg0: None,
            args: Vec::new(),
            envs: Vec::new(),
            env_clear: false,
            current_dir: None,
            stdin: None,
            stdout: None,
            stderr: None,
            process_group: None,
            parent_death_signal: None,
            fds: Vec::new(),
        }
    }

    /// Override `argv[0]`. Cannot be combined with [`Self::parent_death_signal`].
    #[must_use]
    pub fn arg0(mut self, arg0: impl Into<OsString>) -> Self {
        self.arg0 = Some(arg0.into());
        self
    }

    /// Append a single command-line argument.
    #[must_use]
    pub fn arg(mut self, arg: impl Into<OsString>) -> Self {
        self.args.push(arg.into());
        self
    }

    /// Append multiple command-line arguments.
    #[must_use]
    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<OsString>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    /// Explicitly set an environment variable on the child process.
    #[must_use]
    pub fn env(mut self, key: impl Into<OsString>, val: impl Into<OsString>) -> Self {
        self.envs.push((key.into(), Some(val.into())));
        self
    }

    /// Explicitly remove an environment variable from the child process.
    #[must_use]
    pub fn env_remove(mut self, key: impl Into<OsString>) -> Self {
        self.envs.push((key.into(), None));
        self
    }

    /// Clear the inherited environment before applying [`Self::env`] entries.
    #[must_use]
    pub fn env_clear(mut self) -> Self {
        self.env_clear = true;
        self
    }

    /// Set the working directory for the child process.
    #[must_use]
    pub fn current_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.current_dir = Some(dir.into());
        self
    }

    /// Configure child standard input.
    #[must_use]
    pub fn stdin(mut self, cfg: Stdio) -> Self {
        self.stdin = Some(cfg);
        self
    }

    /// Configure child standard output.
    #[must_use]
    pub fn stdout(mut self, cfg: Stdio) -> Self {
        self.stdout = Some(cfg);
        self
    }

    /// Configure child standard error.
    #[must_use]
    pub fn stderr(mut self, cfg: Stdio) -> Self {
        self.stderr = Some(cfg);
        self
    }

    /// Set the child process group (`0` places the child in its own process group).
    #[must_use]
    pub fn process_group(mut self, pgid: i32) -> Self {
        self.process_group = Some(pgid);
        self
    }

    /// Request a Linux parent-death signal via `/usr/bin/setpriv --pdeathsig <SIG_NAME> --`.
    ///
    /// Supported signals: `KILL`, `TERM`, `INT`, `HUP`, `QUIT`, `USR1`, `USR2`.
    #[must_use]
    pub fn parent_death_signal(mut self, sig: Signal) -> Self {
        self.parent_death_signal = Some(sig);
        self
    }

    /// Map an inherited file descriptor to a fixed child descriptor number (`>= 3`).
    #[must_use]
    pub fn fd(mut self, map: FdMap) -> Self {
        self.fds.push(map);
        self
    }
}

fn pdeathsig_name(sig: Signal) -> Option<&'static str> {
    match sig {
        Signal::KILL => Some("KILL"),
        Signal::TERM => Some("TERM"),
        Signal::INT => Some("INT"),
        Signal::HUP => Some("HUP"),
        Signal::QUIT => Some("QUIT"),
        Signal::USR1 => Some("USR1"),
        Signal::USR2 => Some("USR2"),
        _ => None,
    }
}

fn check_executable_file(path: &Path) -> io::Result<()> {
    rustix::fs::access(path, Access::EXEC_OK).map_err(io::Error::from)?;
    let st = rustix::fs::stat(path).map_err(io::Error::from)?;
    if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "program is not a regular file",
        ));
    }
    Ok(())
}

fn parse_shebang_interpreter(buf: &[u8]) -> Option<PathBuf> {
    if !buf.starts_with(b"#!") {
        return None;
    }
    let after_hashbang = buf.get(2..)?;
    let line_end = after_hashbang
        .iter()
        .position(|&b| b == b'\n' || b == b'\r' || b == 0)
        .unwrap_or(after_hashbang.len());
    let line = after_hashbang.get(..line_end)?;
    let start = line.iter().position(|&b| b != b' ' && b != b'\t')?;
    let trimmed = line.get(start..)?;
    let end = trimmed
        .iter()
        .position(|&b| b == b' ' || b == b'\t')
        .unwrap_or(trimmed.len());
    let interp = trimmed.get(..end)?;
    if interp.is_empty() {
        return None;
    }
    Some(PathBuf::from(std::ffi::OsStr::from_bytes(interp)))
}

fn check_executable_and_shebang(path: &Path) -> io::Result<()> {
    check_executable_file(path)?;
    // Execute-only unreadable binaries skip the shebang check (CORE-010 §1).
    if let Ok(mut file) = File::open(path) {
        let mut buf = [0_u8; BINPRM_BUF_SIZE];
        if let Ok(n) = file.read(&mut buf)
            && let Some(interp) = parse_shebang_interpreter(buf.get(..n).unwrap_or_default())
        {
            check_executable_file(&interp)?;
        }
    }
    Ok(())
}

fn validate_and_build_command(spec: ProcessSpec) -> io::Result<Command> {
    let mut seen_targets = HashSet::with_capacity(spec.fds.len());
    for map in &spec.fds {
        if map.target < 3 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "FdMap target must be >= 3",
            ));
        }
        if !seen_targets.insert(map.target) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "duplicate FdMap target",
            ));
        }
    }

    let mut cmd = if let Some(sig) = spec.parent_death_signal {
        let Some(sig_name) = pdeathsig_name(sig) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unsupported parent_death_signal",
            ));
        };
        if spec.arg0.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "arg0 cannot be combined with parent_death_signal",
            ));
        }
        let prog_path = Path::new(&spec.program);
        if !prog_path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "program must be an absolute path when parent_death_signal is set",
            ));
        }
        check_executable_and_shebang(prog_path)?;

        let mut c = Command::new("/usr/bin/setpriv");
        c.arg("--pdeathsig")
            .arg(sig_name)
            .arg("--")
            .arg(&spec.program)
            .args(&spec.args);
        c
    } else {
        let mut c = Command::new(&spec.program);
        if let Some(arg0) = spec.arg0 {
            c.arg0(arg0);
        }
        c.args(&spec.args);
        c
    };

    if let Some(dir) = spec.current_dir {
        cmd.current_dir(dir);
    }
    if let Some(stdin) = spec.stdin {
        cmd.stdin(stdin);
    }
    if let Some(stdout) = spec.stdout {
        cmd.stdout(stdout);
    }
    if let Some(stderr) = spec.stderr {
        cmd.stderr(stderr);
    }
    if let Some(pgid) = spec.process_group {
        cmd.process_group(pgid);
    }

    if spec.env_clear {
        cmd.env_clear();
    }
    for (k, v) in spec.envs {
        match v {
            Some(val) => {
                cmd.env(k, val);
            }
            None => {
                cmd.env_remove(k);
            }
        }
    }
    if !spec.env_clear {
        child_env::sanitize(&mut cmd);
    }

    if !spec.fds.is_empty() {
        let mappings: Vec<FdMapping> = spec
            .fds
            .into_iter()
            .map(|m| FdMapping {
                parent_fd: m.fd,
                child_fd: m.target,
            })
            .collect();
        cmd.fd_mappings(mappings)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    }

    Ok(cmd)
}

pub(crate) struct ProcRequest {
    name: &'static str,
    spec: ProcessSpec,
    slot: Arc<ReportSlot<io::Result<Child>>>,
    tx: oneshot::Sender<BlockingOutcome>,
    _permit: AdmissionPermit,
}

enum ProcWorkerState {
    Idle,
    Running(mpsc::Sender<ProcRequest>),
    Closed,
}

pub(crate) struct ProcWorkerSlot {
    state: Mutex<ProcWorkerState>,
}

impl ProcWorkerSlot {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(ProcWorkerState::Idle),
        }
    }

    pub(crate) fn close(&self) {
        let old = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            core::mem::replace(&mut *guard, ProcWorkerState::Closed)
        };
        drop(old);
    }
}

struct ProcExitGuard {
    id: u64,
    shared: Arc<ExecShared>,
}

impl Drop for ProcExitGuard {
    fn drop(&mut self) {
        self.shared.unregister_dedicated(self.id);
    }
}

fn get_or_start_proc_sender(
    shared: &Arc<ExecShared>,
) -> Result<Option<mpsc::Sender<ProcRequest>>, io::Error> {
    let maybe_rx = {
        let mut guard = shared
            .proc_worker
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*guard {
            ProcWorkerState::Running(tx) => return Ok(Some(tx.clone())),
            ProcWorkerState::Closed => return Ok(None),
            ProcWorkerState::Idle => {
                let (tx, rx) = mpsc::channel::<ProcRequest>();
                *guard = ProcWorkerState::Running(tx.clone());
                (tx, rx)
            }
        }
    };

    let (tx, rx) = maybe_rx;
    let info = ThreadInfo {
        name: "ouro-proc".to_owned(),
        role: "proc",
    };
    let Some(reg_id) = shared.register_dedicated(info) else {
        shared.proc_worker.close();
        return Ok(None);
    };

    let shared_for_thread = Arc::clone(shared);
    let spawned = thread::Builder::new()
        .name("ouro-proc".to_owned())
        .spawn(move || {
            let _pool_guard = PoolThreadGuard::enter();
            let _exit_guard = ProcExitGuard {
                id: reg_id,
                shared: shared_for_thread,
            };
            while let Ok(req) = rx.recv() {
                let res = validate_and_build_command(req.spec).and_then(|mut cmd| cmd.spawn());
                if let Ok(ref child) = res
                    && let Some(_log_guard) = RuntimeLogGuard::try_enter()
                {
                    tracing::debug!(pid = child.id(), job = req.name, "child process spawned");
                }
                req.slot.deliver(res);
                if let Err(outcome) = req.tx.send(BlockingOutcome::Completed)
                    && let Some(_log_guard) = RuntimeLogGuard::try_enter()
                {
                    tracing::trace!(job = req.name, ?outcome, "spawn_process receiver detached");
                }
            }
        });

    match spawned {
        Ok(_jh) => Ok(Some(tx)),
        Err(err) => {
            shared.unregister_dedicated(reg_id);
            let old = {
                let mut guard = shared
                    .proc_worker
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if matches!(*guard, ProcWorkerState::Running(_)) {
                    core::mem::replace(&mut *guard, ProcWorkerState::Idle)
                } else {
                    ProcWorkerState::Idle
                }
            };
            drop(old);
            Err(err)
        }
    }
}

impl Exec {
    /// Spawn a child process on the registered dedicated `ouro-proc` thread (R12, E14, S-B1).
    ///
    /// `ouro-proc` is created lazily on the first call, listed in [`Exec::threads`], and lives
    /// until [`crate::Runtime::shutdown`] so Linux `PR_SET_PDEATHSIG` stays valid past blocking
    /// pool keepalive expiry.
    pub fn spawn_process(&self, name: &'static str, spec: ProcessSpec) -> Job<io::Result<Child>> {
        let Some(permit) = AdmissionPermit::try_acquire(&self.inner.shared) else {
            return Job::shutting_down(name);
        };

        let slot = ReportSlot::new();
        let (tx, rx) = oneshot::channel();
        let shared = Arc::clone(&self.inner.shared);

        match get_or_start_proc_sender(&shared) {
            Ok(Some(proc_tx)) => {
                let req = ProcRequest {
                    name,
                    spec,
                    slot: Arc::clone(&slot),
                    tx,
                    _permit: permit,
                };
                if let Err(send_err) = proc_tx.send(req) {
                    drop(send_err);
                    return Job::shutting_down(name);
                }
                Job::from_oneshot(name, rx, slot, shared)
            }
            Ok(None) => Job::shutting_down(name),
            Err(err) => {
                slot.deliver(Err(err));
                if let Err(outcome) = tx.send(BlockingOutcome::Completed)
                    && let Some(_log_guard) = RuntimeLogGuard::try_enter()
                {
                    tracing::trace!(job = name, ?outcome, "spawn_process receiver detached");
                }
                Job::from_oneshot(name, rx, slot, shared)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_shebang_extracts_interpreter() {
        assert_eq!(
            parse_shebang_interpreter(b"#!/bin/sh -e\necho hi\n"),
            Some(PathBuf::from("/bin/sh"))
        );
        assert_eq!(
            parse_shebang_interpreter(b"#!  /usr/bin/env python3\n"),
            Some(PathBuf::from("/usr/bin/env"))
        );
        assert_eq!(parse_shebang_interpreter(b"\x7fELF"), None);
    }
}
