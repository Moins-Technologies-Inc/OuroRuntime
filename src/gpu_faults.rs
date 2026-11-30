//! Linux GPU-fault sliding-window counter (`$XDG_RUNTIME_DIR/ouro/<app>.gpu-faults`, CORE-010 acceptance 22).

use std::ffi::CString;
use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ouro_config::fs::{
    Dir, Durability, Expect, FsError, FsOps, Mode, ModeSpec, OFlags, OwnerSpec, RealFs,
    ResolveFlags, WriteOpts, atomic_replace,
};
use rustix::fs::FileType;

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
    if WARNED_INVALID
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
        && let Some(_log_guard) = RuntimeLogGuard::try_enter()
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
        FsError::Unsafe { .. } => {
            warn_invalid_once(&path, "unsafe path or foreign owner");
            FaultError::Ownership {
                path,
                owner_uid: u32::MAX,
                expected_uid,
                trace: Trace::capture(),
            }
        }
        other => FaultError::Io {
            path,
            source: std::io::Error::other(other.to_string()),
            trace: Trace::capture(),
        },
    }
}

fn read_validated_timestamps<F: FsOps>(
    fs: &F,
    dir: &Dir,
    file_name: &CString,
    full_path: &Path,
) -> Result<Vec<u64>, FaultError> {
    let expected_uid = fs.geteuid();
    let Some(stat) = fs
        .fstatat_nofollow(dir.as_fd(), file_name.as_c_str())
        .map_err(|source| FaultError::Io {
            path: full_path.to_path_buf(),
            source,
            trace: Trace::capture(),
        })?
    else {
        return Ok(Vec::new());
    };

    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        warn_invalid_once(full_path, "not a regular file");
        return Err(FaultError::Corrupt {
            path: full_path.to_path_buf(),
            reason: "not a regular file",
            trace: Trace::capture(),
        });
    }
    if stat.st_uid != expected_uid {
        warn_invalid_once(full_path, "foreign owner");
        return Err(FaultError::Ownership {
            path: full_path.to_path_buf(),
            owner_uid: stat.st_uid,
            expected_uid,
            trace: Trace::capture(),
        });
    }
    let mode = stat.st_mode & 0o7777;
    if mode != REQUIRED_FILE_MODE {
        warn_invalid_once(full_path, "unexpected permissions");
        return Err(FaultError::Permission {
            path: full_path.to_path_buf(),
            mode,
            trace: Trace::capture(),
        });
    }

    let fd = fs
        .openat2(
            dir.as_fd(),
            file_name.as_c_str(),
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        )
        .map_err(|source| FaultError::Io {
            path: full_path.to_path_buf(),
            source,
            trace: Trace::capture(),
        })?;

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

    let mut bytes = Vec::new();
    fs.read_to_end(fd.as_fd(), &mut bytes, MAX_FAULT_FILE_BYTES)
        .map_err(|source| FaultError::Io {
            path: full_path.to_path_buf(),
            source,
            trace: Trace::capture(),
        })?;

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

    let dir = match Dir::open_user(fs, &ouro_dir) {
        Ok(d) => d,
        Err(FsError::NotFound { .. }) => {
            return Ok(FaultStatus {
                recent: 0,
                safe_mode: false,
            });
        }
        Err(err) => return Err(map_fs_error(ouro_dir, err, fs.geteuid())),
    };

    let timestamps = read_validated_timestamps(fs, &dir, &file_name, &full_path)?;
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

    let dir = Dir::create_user(fs, &ouro_dir, ModeSpec::Exact(0o700))
        .map_err(|err| map_fs_error(ouro_dir.clone(), err, fs.geteuid()))?;

    let existing = read_validated_timestamps(fs, &dir, &file_name, &full_path)?;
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
    if raw.is_empty() {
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
    use std::io;
    use std::os::fd::{BorrowedFd, OwnedFd};
    use std::os::unix::fs::PermissionsExt;

    use ouro_config::fs::{FlockOperation, Gid, RenameFlags, Stat, Uid};

    /// Test double wrapping `RealFs` that reports a foreign uid on the fault file's stat.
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
            let mut st = RealFs.fstatat_nofollow(dir, name)?;
            if let Some(ref mut s) = st {
                s.st_uid = self.foreign_uid;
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
