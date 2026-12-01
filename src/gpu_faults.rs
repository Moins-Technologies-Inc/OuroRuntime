//! Linux GPU-fault sliding-window counter (`$XDG_RUNTIME_DIR/ouro/<app>.gpu-faults`, CORE-010 acceptance 22).

use std::ffi::CString;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ouro_config::fs::{
    Dir, Durability, Expect, FlockOperation, FsError, FsOps, FsUnsafeRule, Mode, ModeSpec, OFlags,
    OwnerSpec, RealFs, ResolveFlags, Stat, WriteOpts, atomic_replace,
};
use rustix::fs::FileType;
use rustix::io::Errno;

use crate::error::Trace;
use crate::errors::FaultError;
use crate::runtime;
use crate::tls::RuntimeLogGuard;

/// Maximum fault counter file size read into memory (64 KiB).
const MAX_FAULT_FILE_BYTES: u64 = 64 * 1024;

/// Required file mode for the fault counter file.
const REQUIRED_FILE_MODE: u32 = 0o600;

/// Warn-once guard for corrupt, foreign-owned, or bad-mode fault files.
static WARNED_INVALID: AtomicBool = AtomicBool::new(false);

/// Current GPU-fault counter snapshot returned by [`record`] and [`status`].
///
/// ```
/// # #[cfg(target_os = "linux")]
/// # {
/// use ouro_runtime::gpu_faults::FaultStatus;
///
/// let st = FaultStatus { recent: 0, safe_mode: false };
/// assert!(!st.safe_mode);
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FaultStatus {
    /// Number of recorded GPU faults within the configured sliding window.
    pub recent: u32,
    /// `true` when `recent >= runtime.gpu_fault_limit`.
    pub safe_mode: bool,
}

fn warn_invalid_once(path: &Path, reason: &'static str) {
    if !tracing::dispatcher::has_been_set() {
        return;
    }
    let Some(_log_guard) = RuntimeLogGuard::try_enter() else {
        return;
    };
    if WARNED_INVALID
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
    {
        tracing::warn!(
            path = %path.display(),
            reason,
            "ignoring invalid GPU-fault counter file (treating as 0 faults)"
        );
    }
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn fault_limits() -> (u16, u32) {
    let cfg = runtime::current_runtime_config().unwrap_or_default();
    (*cfg.gpu_fault_limit(), *cfg.gpu_fault_window_s())
}

fn validate_app_filename(app: &str) -> Result<CString, FaultError> {
    if app.is_empty() || app == "." || app == ".." || app.contains('/') || app.contains('\0') {
        return Err(FaultError::InvalidAppName {
            name: app.to_owned(),
            trace: Trace::capture(),
        });
    }
    let filename = format!("{app}.gpu-faults");
    match CString::new(filename) {
        Ok(cstr) => Ok(cstr),
        Err(_nul) => Err(FaultError::InvalidAppName {
            name: app.to_owned(),
            trace: Trace::capture(),
        }),
    }
}

fn map_fs_error(path: PathBuf, err: FsError, expected_uid: u32) -> FaultError {
    match err {
        FsError::Unsafe { rule, .. } => match rule {
            FsUnsafeRule::UntrustedOwner { uid } => {
                warn_invalid_once(&path, "foreign owner");
                FaultError::Ownership {
                    path,
                    owner_uid: uid,
                    expected_uid,
                    trace: Trace::capture(),
                }
            }
            FsUnsafeRule::OwnerMismatch => {
                warn_invalid_once(&path, "owner mismatch");
                FaultError::Ownership {
                    path,
                    owner_uid: u32::MAX,
                    expected_uid,
                    trace: Trace::capture(),
                }
            }
            FsUnsafeRule::OpenToOthers { mode } => {
                warn_invalid_once(&path, "unexpected permissions");
                FaultError::Permission {
                    path,
                    mode,
                    trace: Trace::capture(),
                }
            }
            FsUnsafeRule::SymlinkOrMagicLink => {
                warn_invalid_once(&path, "symlink or magic link");
                FaultError::Corrupt {
                    path,
                    reason: "symlink or magic link",
                    trace: Trace::capture(),
                }
            }
            FsUnsafeRule::NotRegularFile => {
                warn_invalid_once(&path, "not a regular file");
                FaultError::Corrupt {
                    path,
                    reason: "not a regular file",
                    trace: Trace::capture(),
                }
            }
            FsUnsafeRule::NotDirectory => {
                warn_invalid_once(&path, "not a directory");
                FaultError::Corrupt {
                    path,
                    reason: "not a directory",
                    trace: Trace::capture(),
                }
            }
            FsUnsafeRule::HardLinked => {
                warn_invalid_once(&path, "hard-linked file");
                FaultError::Corrupt {
                    path,
                    reason: "hard-linked file",
                    trace: Trace::capture(),
                }
            }
            FsUnsafeRule::TempReplaced => {
                warn_invalid_once(&path, "staged temp replaced");
                FaultError::Corrupt {
                    path,
                    reason: "staged temp replaced",
                    trace: Trace::capture(),
                }
            }
            FsUnsafeRule::EscapedRoot => {
                warn_invalid_once(&path, "path escaped root");
                FaultError::Corrupt {
                    path,
                    reason: "path escaped root",
                    trace: Trace::capture(),
                }
            }
            FsUnsafeRule::AbsolutePath
            | FsUnsafeRule::ParentTraversal
            | FsUnsafeRule::NulByte
            | FsUnsafeRule::InvalidName
            | FsUnsafeRule::ExpectedAbsolutePath
            | FsUnsafeRule::UncheckedDir
            | FsUnsafeRule::RootUserDir => FaultError::Io {
                path,
                source: io::Error::new(io::ErrorKind::InvalidInput, rule.to_string()),
                trace: Trace::capture(),
            },
        },
        FsError::Io { source, .. }
        | FsError::Permission { source, .. }
        | FsError::Lock { source, .. } => FaultError::Io {
            path,
            source,
            trace: Trace::capture(),
        },
        FsError::ModeMismatch { actual, .. } => {
            warn_invalid_once(&path, "unexpected permissions");
            FaultError::Permission {
                path,
                mode: actual,
                trace: Trace::capture(),
            }
        }
        FsError::CommittedUnverified { source, .. } => map_fs_error(path, *source, expected_uid),
        other => FaultError::Io {
            path,
            source: io::Error::other(other.to_string()),
            trace: Trace::capture(),
        },
    }
}

fn is_symlink_or_notdir(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(code)
            if code == Errno::LOOP.raw_os_error() || code == Errno::NOTDIR.raw_os_error()
    )
}

fn open_validated_runtime_dir<F: FsOps>(fs: &F, runtime_dir: &Path) -> Result<OwnedFd, FaultError> {
    if !runtime_dir.is_absolute() {
        return Err(FaultError::MissingRuntimeDir {
            trace: Trace::capture(),
        });
    }
    let c_dir =
        CString::new(runtime_dir.as_os_str().as_bytes()).map_err(|_nul| FaultError::Io {
            path: runtime_dir.to_path_buf(),
            source: io::Error::new(io::ErrorKind::InvalidInput, "NUL byte in XDG_RUNTIME_DIR"),
            trace: Trace::capture(),
        })?;
    let fd = fs
        .openat2(
            rustix::fs::CWD,
            c_dir.as_c_str(),
            OFlags::DIRECTORY | OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
            ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_MAGICLINKS,
        )
        .map_err(|source| {
            if is_symlink_or_notdir(&source) {
                warn_invalid_once(runtime_dir, "unsafe runtime directory");
                FaultError::Corrupt {
                    path: runtime_dir.to_path_buf(),
                    reason: "unsafe runtime directory",
                    trace: Trace::capture(),
                }
            } else {
                FaultError::Io {
                    path: runtime_dir.to_path_buf(),
                    source,
                    trace: Trace::capture(),
                }
            }
        })?;
    let st = fs.fstat(fd.as_fd()).map_err(|source| FaultError::Io {
        path: runtime_dir.to_path_buf(),
        source,
        trace: Trace::capture(),
    })?;
    if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
        warn_invalid_once(runtime_dir, "runtime dir is not a directory");
        return Err(FaultError::Corrupt {
            path: runtime_dir.to_path_buf(),
            reason: "runtime dir is not a directory",
            trace: Trace::capture(),
        });
    }
    let expected_uid = fs.geteuid();
    if st.st_uid != expected_uid {
        warn_invalid_once(runtime_dir, "foreign runtime directory owner");
        return Err(FaultError::Ownership {
            path: runtime_dir.to_path_buf(),
            owner_uid: st.st_uid,
            expected_uid,
            trace: Trace::capture(),
        });
    }
    let mode = st.st_mode & 0o7777;
    if (mode & 0o077) != 0 {
        warn_invalid_once(runtime_dir, "runtime directory open to others");
        return Err(FaultError::Permission {
            path: runtime_dir.to_path_buf(),
            mode,
            trace: Trace::capture(),
        });
    }
    Ok(fd)
}

fn validate_ouro_dir_fd<F: FsOps>(
    fs: &F,
    fd: BorrowedFd<'_>,
    ouro_dir: &Path,
) -> Result<Stat, FaultError> {
    let st = fs.fstat(fd).map_err(|source| FaultError::Io {
        path: ouro_dir.to_path_buf(),
        source,
        trace: Trace::capture(),
    })?;
    if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
        warn_invalid_once(ouro_dir, "ouro path is not a directory");
        return Err(FaultError::Corrupt {
            path: ouro_dir.to_path_buf(),
            reason: "ouro path is not a directory",
            trace: Trace::capture(),
        });
    }
    let expected_uid = fs.geteuid();
    if st.st_uid != expected_uid {
        warn_invalid_once(ouro_dir, "foreign ouro directory owner");
        return Err(FaultError::Ownership {
            path: ouro_dir.to_path_buf(),
            owner_uid: st.st_uid,
            expected_uid,
            trace: Trace::capture(),
        });
    }
    let mode = st.st_mode & 0o7777;
    if (mode & 0o022) != 0 {
        warn_invalid_once(ouro_dir, "ouro directory writable by others");
        return Err(FaultError::Permission {
            path: ouro_dir.to_path_buf(),
            mode,
            trace: Trace::capture(),
        });
    }
    Ok(st)
}

fn open_ouro_beneath<F: FsOps>(
    fs: &F,
    rt_fd: BorrowedFd<'_>,
    ouro_dir: &Path,
) -> Result<Option<(OwnedFd, Stat)>, FaultError> {
    let fd = match fs.openat2(
        rt_fd,
        c"ouro",
        OFlags::DIRECTORY | OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_MAGICLINKS,
    ) {
        Ok(fd) => fd,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) if is_symlink_or_notdir(&source) => {
            warn_invalid_once(ouro_dir, "unsafe ouro directory");
            return Err(FaultError::Corrupt {
                path: ouro_dir.to_path_buf(),
                reason: "unsafe ouro directory",
                trace: Trace::capture(),
            });
        }
        Err(source) => {
            return Err(FaultError::Io {
                path: ouro_dir.to_path_buf(),
                source,
                trace: Trace::capture(),
            });
        }
    };
    let st = validate_ouro_dir_fd(fs, fd.as_fd(), ouro_dir)?;
    Ok(Some((fd, st)))
}

fn read_validated_timestamps<F: FsOps>(
    fs: &F,
    dir_fd: BorrowedFd<'_>,
    file_name: &CString,
    full_path: &Path,
) -> Result<Vec<u64>, FaultError> {
    let expected_uid = fs.geteuid();
    let fd = match fs.openat2(
        dir_fd,
        file_name.as_c_str(),
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_MAGICLINKS,
    ) {
        Ok(fd) => fd,
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source)
            if matches!(
                source.raw_os_error(),
                Some(code)
                    if code == Errno::LOOP.raw_os_error()
                        || code == Errno::ISDIR.raw_os_error()
                        || code == Errno::NXIO.raw_os_error()
            ) =>
        {
            warn_invalid_once(full_path, "not a regular file");
            return Err(FaultError::Corrupt {
                path: full_path.to_path_buf(),
                reason: "not a regular file",
                trace: Trace::capture(),
            });
        }
        Err(source) => {
            return Err(FaultError::Io {
                path: full_path.to_path_buf(),
                source,
                trace: Trace::capture(),
            });
        }
    };

    let fd_stat = fs.fstat(fd.as_fd()).map_err(|source| FaultError::Io {
        path: full_path.to_path_buf(),
        source,
        trace: Trace::capture(),
    })?;
    if FileType::from_raw_mode(fd_stat.st_mode) != FileType::RegularFile {
        warn_invalid_once(full_path, "not a regular file");
        return Err(FaultError::Corrupt {
            path: full_path.to_path_buf(),
            reason: "not a regular file",
            trace: Trace::capture(),
        });
    }
    if fd_stat.st_uid != expected_uid {
        warn_invalid_once(full_path, "foreign owner");
        return Err(FaultError::Ownership {
            path: full_path.to_path_buf(),
            owner_uid: fd_stat.st_uid,
            expected_uid,
            trace: Trace::capture(),
        });
    }
    let fd_mode = fd_stat.st_mode & 0o7777;
    if fd_mode != REQUIRED_FILE_MODE {
        warn_invalid_once(full_path, "unexpected permissions");
        return Err(FaultError::Permission {
            path: full_path.to_path_buf(),
            mode: fd_mode,
            trace: Trace::capture(),
        });
    }
    if u64::try_from(fd_stat.st_size).unwrap_or(u64::MAX) > MAX_FAULT_FILE_BYTES {
        warn_invalid_once(full_path, "file too large");
        return Err(FaultError::Corrupt {
            path: full_path.to_path_buf(),
            reason: "file too large",
            trace: Trace::capture(),
        });
    }

    let mut bytes = Vec::new();
    if let Err(source) = fs.read_to_end(fd.as_fd(), &mut bytes, MAX_FAULT_FILE_BYTES) {
        if source.kind() == io::ErrorKind::FileTooLarge
            || source.raw_os_error() == Some(Errno::FBIG.raw_os_error())
        {
            warn_invalid_once(full_path, "file too large");
            return Err(FaultError::Corrupt {
                path: full_path.to_path_buf(),
                reason: "file too large",
                trace: Trace::capture(),
            });
        }
        return Err(FaultError::Io {
            path: full_path.to_path_buf(),
            source,
            trace: Trace::capture(),
        });
    }

    let Ok(text) = std::str::from_utf8(&bytes) else {
        warn_invalid_once(full_path, "invalid utf-8");
        return Err(FaultError::Corrupt {
            path: full_path.to_path_buf(),
            reason: "invalid utf-8",
            trace: Trace::capture(),
        });
    };

    let mut out = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(ts) = trimmed.parse::<u64>() else {
            warn_invalid_once(full_path, "unparseable timestamp");
            return Err(FaultError::Corrupt {
                path: full_path.to_path_buf(),
                reason: "unparseable timestamp",
                trace: Trace::capture(),
            });
        };
        out.push(ts);
    }
    Ok(out)
}

fn filter_window(timestamps: Vec<u64>, now: u64, window_s: u32) -> Vec<u64> {
    let cutoff = now.saturating_sub(u64::from(window_s));
    timestamps.into_iter().filter(|&ts| ts >= cutoff).collect()
}

struct DirFlockGuard<'a, F: FsOps> {
    fs: &'a F,
    fd: BorrowedFd<'a>,
}

impl<'a, F: FsOps> DirFlockGuard<'a, F> {
    fn lock(fs: &'a F, fd: BorrowedFd<'a>, path: &Path) -> Result<Self, FaultError> {
        fs.flock(fd, FlockOperation::LockExclusive)
            .map_err(|source| FaultError::Io {
                path: path.to_path_buf(),
                source,
                trace: Trace::capture(),
            })?;
        Ok(Self { fs, fd })
    }
}

impl<F: FsOps> Drop for DirFlockGuard<'_, F> {
    fn drop(&mut self) {
        drop(self.fs.flock(self.fd, FlockOperation::Unlock));
    }
}

fn status_with_fs<F: FsOps>(
    fs: &F,
    runtime_dir: &Path,
    app_name: &str,
    now: u64,
    limit: u16,
    window_s: u32,
) -> Result<FaultStatus, FaultError> {
    let file_name = validate_app_filename(app_name)?;
    let ouro_dir = runtime_dir.join("ouro");
    let full_path = ouro_dir.join(format!("{app_name}.gpu-faults"));

    let rt_fd = open_validated_runtime_dir(fs, runtime_dir)?;
    let Some((ouro_fd, _ouro_st)) = open_ouro_beneath(fs, rt_fd.as_fd(), &ouro_dir)? else {
        return Ok(FaultStatus {
            recent: 0,
            safe_mode: false,
        });
    };

    let timestamps = read_validated_timestamps(fs, ouro_fd.as_fd(), &file_name, &full_path)?;
    let kept = filter_window(timestamps, now, window_s);
    let recent = u32::try_from(kept.len()).unwrap_or(u32::MAX);
    Ok(FaultStatus {
        recent,
        safe_mode: recent >= u32::from(limit),
    })
}

fn record_with_fs<F: FsOps>(
    fs: &F,
    runtime_dir: &Path,
    app_name: &str,
    now: u64,
    limit: u16,
    window_s: u32,
    reason: &'static str,
) -> Result<FaultStatus, FaultError> {
    let file_name = validate_app_filename(app_name)?;
    let ouro_dir = runtime_dir.join("ouro");
    let full_path = ouro_dir.join(format!("{app_name}.gpu-faults"));

    let rt_fd = open_validated_runtime_dir(fs, runtime_dir)?;
    let dir = match Dir::create_user(fs, &ouro_dir, ModeSpec::Exact(0o700)) {
        Ok(d) => d,
        Err(FsError::Exists { .. }) => Dir::open_user(fs, &ouro_dir)
            .map_err(|err| map_fs_error(ouro_dir.clone(), err, fs.geteuid()))?,
        Err(err) => return Err(map_fs_error(ouro_dir.clone(), err, fs.geteuid())),
    };

    let dir_st = validate_ouro_dir_fd(fs, dir.as_fd(), &ouro_dir)?;
    let Some((_ouro_fd, ouro_st)) = open_ouro_beneath(fs, rt_fd.as_fd(), &ouro_dir)? else {
        warn_invalid_once(&ouro_dir, "ouro directory vanished");
        return Err(FaultError::Corrupt {
            path: ouro_dir,
            reason: "ouro directory vanished",
            trace: Trace::capture(),
        });
    };
    if (dir_st.st_dev, dir_st.st_ino) != (ouro_st.st_dev, ouro_st.st_ino) {
        warn_invalid_once(&ouro_dir, "ouro directory replaced");
        return Err(FaultError::Corrupt {
            path: ouro_dir,
            reason: "ouro directory replaced",
            trace: Trace::capture(),
        });
    }

    let _rmw_lock = DirFlockGuard::lock(fs, dir.as_fd(), &ouro_dir)?;

    let existing = read_validated_timestamps(fs, dir.as_fd(), &file_name, &full_path)?;
    let mut kept = filter_window(existing, now, window_s);
    kept.push(now);

    let mut payload = String::new();
    for ts in &kept {
        payload.push_str(&ts.to_string());
        payload.push('\n');
    }

    let opts = WriteOpts {
        mode: ModeSpec::Exact(REQUIRED_FILE_MODE),
        owner: OwnerSpec::Preserve,
        durability: Durability::FileAndDir,
        read_back: true,
    };
    atomic_replace(
        fs,
        &dir,
        file_name.as_c_str(),
        payload.as_bytes(),
        &opts,
        &Expect::Any,
    )
    .map_err(|err| map_fs_error(full_path, err, fs.geteuid()))?;

    let recent = u32::try_from(kept.len()).unwrap_or(u32::MAX);
    let safe_mode = recent >= u32::from(limit);
    if safe_mode && let Some(_log_guard) = RuntimeLogGuard::try_enter() {
        tracing::warn!(recent, window_s, reason, "GPU-fault safe mode entered");
    }
    Ok(FaultStatus { recent, safe_mode })
}

fn runtime_dir_from_env() -> Result<PathBuf, FaultError> {
    let Some(raw) = std::env::var_os("XDG_RUNTIME_DIR") else {
        return Err(FaultError::MissingRuntimeDir {
            trace: Trace::capture(),
        });
    };
    if raw.is_empty() || !Path::new(&raw).is_absolute() {
        return Err(FaultError::MissingRuntimeDir {
            trace: Trace::capture(),
        });
    }
    Ok(PathBuf::from(raw))
}

/// Record a GPU fault timestamp atomically in `$XDG_RUNTIME_DIR/ouro/<app>.gpu-faults` (mode `0600`)
/// and return the updated [`FaultStatus`].
///
/// ```no_run
/// # #[cfg(target_os = "linux")]
/// # {
/// let status = ouro_runtime::gpu_faults::record("gpu device lost").unwrap();
/// let _ = status.safe_mode;
/// # }
/// ```
pub fn record(reason: &'static str) -> Result<FaultStatus, FaultError> {
    let dir = runtime_dir_from_env()?;
    let app = runtime::current_app_name();
    let (limit, window_s) = fault_limits();
    record_with_fs(&RealFs, &dir, app, now_unix_secs(), limit, window_s, reason)
}

/// Read the current GPU-fault status from `$XDG_RUNTIME_DIR/ouro/<app>.gpu-faults`.
///
/// ```no_run
/// # #[cfg(target_os = "linux")]
/// # {
/// let status = ouro_runtime::gpu_faults::status().unwrap();
/// let _ = status.recent;
/// # }
/// ```
pub fn status() -> Result<FaultStatus, FaultError> {
    let dir = runtime_dir_from_env()?;
    let app = runtime::current_app_name();
    let (limit, window_s) = fault_limits();
    status_with_fs(&RealFs, &dir, app, now_unix_secs(), limit, window_s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CStr;
    use std::os::unix::fs::PermissionsExt;

    use ouro_config::fs::{Gid, RenameFlags, Uid};

    /// Test double wrapping `RealFs` that reports a foreign uid on regular files' `fstat`.
    struct ForeignFileUidFs {
        foreign_uid: u32,
    }

    impl FsOps for ForeignFileUidFs {
        fn openat2(
            &self,
            dir: BorrowedFd<'_>,
            path: &CStr,
            flags: OFlags,
            mode: Mode,
            resolve: ResolveFlags,
        ) -> io::Result<OwnedFd> {
            RealFs.openat2(dir, path, flags, mode, resolve)
        }

        fn write_all(&self, fd: BorrowedFd<'_>, buf: &[u8]) -> io::Result<()> {
            RealFs.write_all(fd, buf)
        }

        fn fsync(&self, fd: BorrowedFd<'_>) -> io::Result<()> {
            RealFs.fsync(fd)
        }

        fn fchmod(&self, fd: BorrowedFd<'_>, mode: Mode) -> io::Result<()> {
            RealFs.fchmod(fd, mode)
        }

        fn fchown(&self, fd: BorrowedFd<'_>, uid: Option<Uid>, gid: Option<Gid>) -> io::Result<()> {
            RealFs.fchown(fd, uid, gid)
        }

        fn fstatat_nofollow(&self, dir: BorrowedFd<'_>, name: &CStr) -> io::Result<Option<Stat>> {
            RealFs.fstatat_nofollow(dir, name)
        }

        fn fstat(&self, fd: BorrowedFd<'_>) -> io::Result<Stat> {
            let mut st = RealFs.fstat(fd)?;
            if FileType::from_raw_mode(st.st_mode) == FileType::RegularFile {
                st.st_uid = self.foreign_uid;
            }
            Ok(st)
        }

        fn renameat(
            &self,
            dir: BorrowedFd<'_>,
            from: &CStr,
            to: &CStr,
            flags: RenameFlags,
        ) -> io::Result<()> {
            RealFs.renameat(dir, from, to, flags)
        }

        fn unlinkat(&self, dir: BorrowedFd<'_>, name: &CStr) -> io::Result<()> {
            RealFs.unlinkat(dir, name)
        }

        fn read_to_end(&self, fd: BorrowedFd<'_>, buf: &mut Vec<u8>, cap: u64) -> io::Result<()> {
            RealFs.read_to_end(fd, buf, cap)
        }

        fn flock(&self, fd: BorrowedFd<'_>, op: FlockOperation) -> io::Result<()> {
            RealFs.flock(fd, op)
        }

        fn mkdirat(&self, dir: BorrowedFd<'_>, name: &CStr, mode: Mode) -> io::Result<()> {
            RealFs.mkdirat(dir, name, mode)
        }

        fn read_dir_names(&self, dir: BorrowedFd<'_>, out: &mut Vec<CString>) -> io::Result<()> {
            RealFs.read_dir_names(dir, out)
        }
    }

    #[test]
    fn foreign_owned_file_returns_ownership_error_via_fs_ops_seam() {
        let base = std::env::temp_dir().join(format!("ouro-gpu-foreign-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&base));
        std::fs::create_dir_all(base.join("ouro")).expect("mkdir");
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).expect("chmod");
        std::fs::set_permissions(base.join("ouro"), std::fs::Permissions::from_mode(0o700))
            .expect("chmod");
        let file = base.join("ouro/demo.gpu-faults");
        std::fs::write(&file, "1000\n").expect("write");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).expect("chmod");

        let foreign_uid = RealFs.geteuid().wrapping_add(1);
        let fs = ForeignFileUidFs { foreign_uid };
        let err =
            status_with_fs(&fs, &base, "demo", 1010, 3, 600).expect_err("foreign owner must fail");
        assert!(
            matches!(
                err,
                FaultError::Ownership {
                    owner_uid,
                    expected_uid,
                    ..
                } if owner_uid == foreign_uid && expected_uid == RealFs.geteuid()
            ),
            "unexpected error: {err:?}"
        );

        drop(std::fs::remove_dir_all(&base));
    }
}
