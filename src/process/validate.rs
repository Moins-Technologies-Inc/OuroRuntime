//! Process specification and pre-spawn executable / shebang / fd validation (CORE-010 R12, E14).

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read};
use std::os::fd::{OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use command_fds::{CommandFdExt, FdMapping};
use rustix::fs::{Access, FileType, Mode, OFlags};
use rustix::io::{Errno, FdFlags};
use rustix::process::Signal;

use crate::child_env;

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

/// Owned child-process specification for [`crate::Exec::spawn_process`].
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

fn parse_shebang_interpreter(buf: &[u8]) -> io::Result<Option<PathBuf>> {
    if !buf.starts_with(b"#!") {
        return Ok(None);
    }
    let after_hashbang = buf.get(2..).unwrap_or_default();
    let line_end = after_hashbang
        .iter()
        .position(|&b| b == b'\n' || b == 0)
        .unwrap_or(after_hashbang.len());
    let line = after_hashbang.get(..line_end).unwrap_or_default();
    let Some(start) = line.iter().position(|&b| b != b' ' && b != b'\t') else {
        return Err(io::Error::from_raw_os_error(Errno::NOEXEC.raw_os_error()));
    };
    let trimmed = line.get(start..).unwrap_or_default();
    let end = trimmed
        .iter()
        .position(|&b| b == b' ' || b == b'\t')
        .unwrap_or(trimmed.len());
    let interp = trimmed.get(..end).unwrap_or_default();
    if interp.is_empty() {
        return Err(io::Error::from_raw_os_error(Errno::NOEXEC.raw_os_error()));
    }
    Ok(Some(PathBuf::from(std::ffi::OsStr::from_bytes(interp))))
}

fn check_executable_and_shebang(path: &Path, current_dir: Option<&Path>) -> io::Result<()> {
    rustix::fs::access(path, Access::EXEC_OK).map_err(io::Error::from)?;
    match rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOCTTY | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => {
            let st = rustix::fs::fstat(&fd).map_err(io::Error::from)?;
            if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "program is not a regular file",
                ));
            }
            let mut file = File::from(fd);
            let mut buf = [0_u8; BINPRM_BUF_SIZE];
            let n = file.read(&mut buf)?;
            if let Some(interp) = parse_shebang_interpreter(buf.get(..n).unwrap_or_default())? {
                let resolved = if interp.is_relative() {
                    match current_dir {
                        Some(dir) => dir.join(&interp),
                        None => interp,
                    }
                } else {
                    interp
                };
                check_executable_file(&resolved)?;
            }
            Ok(())
        }
        Err(Errno::ACCESS) => {
            // Execute-only unreadable binaries skip the shebang check (CORE-010 §1).
            let st = rustix::fs::stat(path).map_err(io::Error::from)?;
            if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "program is not a regular file",
                ));
            }
            Ok(())
        }
        Err(err) => Err(io::Error::from(err)),
    }
}

pub(super) fn validate_and_build_command(
    spec: ProcessSpec,
) -> io::Result<(Command, Vec<&'static str>)> {
    let mut seen_targets = HashSet::with_capacity(spec.fds.len());
    for map in &spec.fds {
        if map.target < 3 || map.target == i32::MAX {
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
        check_executable_and_shebang(prog_path, spec.current_dir.as_deref())?;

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
    let stripped = if spec.env_clear {
        Vec::new()
    } else {
        child_env::sanitize_and_list(&mut cmd)
    };

    if !spec.fds.is_empty() {
        let mut mappings = Vec::with_capacity(spec.fds.len());
        for m in spec.fds {
            rustix::io::fcntl_setfd(&m.fd, FdFlags::CLOEXEC).map_err(io::Error::from)?;
            mappings.push(FdMapping {
                parent_fd: m.fd,
                child_fd: m.target,
            });
        }
        cmd.fd_mappings(mappings)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    }

    Ok((cmd, stripped))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_shebang_extracts_interpreter() {
        assert_eq!(
            parse_shebang_interpreter(b"#!/bin/sh -e\necho hi\n").expect("parse"),
            Some(PathBuf::from("/bin/sh"))
        );
        assert_eq!(
            parse_shebang_interpreter(b"#!  /usr/bin/env python3\n").expect("parse"),
            Some(PathBuf::from("/usr/bin/env"))
        );
        assert_eq!(
            parse_shebang_interpreter(b"#!/bin/sh\r\n").expect("parse"),
            Some(PathBuf::from("/bin/sh\r"))
        );
        assert_eq!(parse_shebang_interpreter(b"\x7fELF").expect("parse"), None);
        let err = parse_shebang_interpreter(b"#!\n").expect_err("empty shebang must fail");
        assert_eq!(err.raw_os_error(), Some(Errno::NOEXEC.raw_os_error()));
        let err_ws = parse_shebang_interpreter(b"#!   \t\n").expect_err("ws shebang must fail");
        assert_eq!(err_ws.raw_os_error(), Some(Errno::NOEXEC.raw_os_error()));
    }
}
