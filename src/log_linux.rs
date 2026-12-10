//! Linux-only logging platform helpers: journald sink, `JOURNAL_STREAM` detection,
//! default state log directory resolution, log-directory ownership verification, and
//! safe Unix-datagram + `memfd` journald socket layer for hermetic testing.

use std::ffi::OsStr;
use std::io::{self, IoSlice, IsTerminal, Write};
use std::os::fd::AsFd;
#[cfg(any(feature = "file-sink", test))]
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixDatagram;
use std::path::{Path, PathBuf};

use rustix::fs::{FileType, MemfdFlags, SealFlags, fcntl_add_seals, fstat, memfd_create};
use rustix::net::{
    SendAncillaryBuffer, SendAncillaryMessage, SendFlags, SocketAddrUnix, sendmsg_addr,
};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

#[cfg(feature = "file-sink")]
use crate::runtime::AppKind;

/// Boxed type-erased tracing layer.
pub(crate) type BoxedLinuxLayer<S> = Box<dyn Layer<S> + Send + Sync>;

/// Result of probing stderr and `JOURNAL_STREAM` on Linux.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LinuxStderrProbe {
    pub(crate) stderr_is_tty_or_pipe: bool,
    pub(crate) journal_stream_matches_stderr: bool,
}

/// Probe whether stderr is a TTY/pipe/regular file and whether `JOURNAL_STREAM` matches stderr.
pub(crate) fn probe_stderr_and_journal_stream() -> LinuxStderrProbe {
    let is_tty = std::io::stderr().is_terminal();
    let stat = fstat(rustix::stdio::stderr()).ok();
    let is_pipe_or_reg = stat.as_ref().is_some_and(|st| {
        let ft = FileType::from_raw_mode(st.st_mode);
        matches!(ft, FileType::Fifo | FileType::RegularFile)
    });
    let stderr_is_tty_or_pipe = is_tty || is_pipe_or_reg;

    let journal_stream_matches_stderr = stat.as_ref().is_some_and(|st| {
        std::env::var("JOURNAL_STREAM")
            .ok()
            .is_some_and(|val| parse_journal_stream(&val) == Some((st.st_dev, st.st_ino)))
    });

    LinuxStderrProbe {
        stderr_is_tty_or_pipe,
        journal_stream_matches_stderr,
    }
}

/// Parse `JOURNAL_STREAM` value (`<dev>:<ino>`).
pub(crate) fn parse_journal_stream(val: &str) -> Option<(u64, u64)> {
    let (dev_s, ino_s) = val.trim().split_once(':')?;
    let dev = dev_s.parse::<u64>().ok()?;
    let ino = ino_s.parse::<u64>().ok()?;
    Some((dev, ino))
}

/// Probe and construct the production `tracing-journald` layer connected to `/run/systemd/journal/socket`.
pub(crate) fn build_production_journald_layer<S>(app_name: &str) -> io::Result<BoxedLinuxLayer<S>>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let layer = tracing_journald::Layer::new()?.with_syslog_identifier(app_name.to_owned());
    Ok(layer.boxed())
}

/// Directory security rejection reasons for the rotating file sink.
#[cfg(any(feature = "file-sink", test))]
#[derive(Debug)]
pub(crate) enum DirSecurityError {
    /// Target path is a symbolic link.
    Symlink,
    /// Target path exists and is not a directory.
    NotDirectory,
    /// Directory is owned by another user.
    ForeignOwner {
        /// Owner UID on disk.
        owner_uid: u32,
        /// Current effective UID.
        current_uid: u32,
    },
    /// Underlying filesystem error.
    Io(io::Error),
}

#[cfg(any(feature = "file-sink", test))]
impl std::fmt::Display for DirSecurityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Symlink => write!(f, "log directory is a symbolic link"),
            Self::NotDirectory => write!(f, "log directory path is not a directory"),
            Self::ForeignOwner {
                owner_uid,
                current_uid,
            } => write!(
                f,
                "log directory owned by uid {owner_uid}, expected {current_uid}"
            ),
            Self::Io(err) => write!(f, "log directory metadata error: {err}"),
        }
    }
}

/// Verify that `owner_uid` matches `current_uid`.
#[cfg(any(feature = "file-sink", test))]
pub(crate) const fn verify_owner_uid(
    owner_uid: u32,
    current_uid: u32,
) -> Result<(), DirSecurityError> {
    if owner_uid != current_uid {
        return Err(DirSecurityError::ForeignOwner {
            owner_uid,
            current_uid,
        });
    }
    Ok(())
}

/// Normalize a directory path by stripping trailing slashes and redundant `.` components so
/// `symlink_metadata` (`lstat`) never resolves a trailing-slash symlink.
#[cfg(any(feature = "file-sink", test))]
fn normalize_dir_path(dir: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for comp in dir.components() {
        if !matches!(comp, std::path::Component::CurDir) || normalized.as_os_str().is_empty() {
            normalized.push(comp.as_os_str());
        }
    }
    normalized
}

/// Refuse symlinked paths (including trailing-slash symlinks and symlinked ancestors),
/// non-directories, or foreign-owned log directories using `symlink_metadata` and effective UID.
#[cfg(any(feature = "file-sink", test))]
pub(crate) fn check_log_dir_security(dir: &Path, must_exist: bool) -> Result<(), DirSecurityError> {
    let normalized = normalize_dir_path(dir);
    let mut prefixes: Vec<&Path> = normalized
        .ancestors()
        .filter(|p| !p.as_os_str().is_empty())
        .collect();
    prefixes.reverse();

    let current_uid = rustix::process::geteuid().as_raw();
    for prefix in prefixes {
        match std::fs::symlink_metadata(prefix) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(DirSecurityError::Symlink);
                }
                if !meta.is_dir() {
                    return Err(DirSecurityError::NotDirectory);
                }
                if prefix == normalized {
                    verify_owner_uid(meta.uid(), current_uid)?;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if must_exist {
                    return Err(DirSecurityError::Io(err));
                }
                return Ok(());
            }
            Err(err) => return Err(DirSecurityError::Io(err)),
        }
    }
    Ok(())
}

/// Verify existing ancestors are non-symlink directories, create missing components step-by-step
/// without traversing symlinks, and verify ownership on newly created components and target.
#[cfg(any(feature = "file-sink", test))]
pub(crate) fn create_secure_log_dir(dir: &Path) -> Result<PathBuf, DirSecurityError> {
    let normalized = normalize_dir_path(dir);
    if normalized.as_os_str().is_empty() {
        return Err(DirSecurityError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty log directory path",
        )));
    }
    check_log_dir_security(&normalized, false)?;
    let mut prefixes: Vec<&Path> = normalized
        .ancestors()
        .filter(|p| !p.as_os_str().is_empty())
        .collect();
    prefixes.reverse();

    let current_uid = rustix::process::geteuid().as_raw();
    for prefix in prefixes {
        match std::fs::symlink_metadata(prefix) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(DirSecurityError::Symlink);
                }
                if !meta.is_dir() {
                    return Err(DirSecurityError::NotDirectory);
                }
                if prefix == normalized {
                    verify_owner_uid(meta.uid(), current_uid)?;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                match std::fs::create_dir(prefix) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(e) => return Err(DirSecurityError::Io(e)),
                }
                let meta = std::fs::symlink_metadata(prefix).map_err(DirSecurityError::Io)?;
                if meta.file_type().is_symlink() {
                    return Err(DirSecurityError::Symlink);
                }
                if !meta.is_dir() {
                    return Err(DirSecurityError::NotDirectory);
                }
                verify_owner_uid(meta.uid(), current_uid)?;
            }
            Err(err) => return Err(DirSecurityError::Io(err)),
        }
    }
    Ok(normalized)
}

/// Resolve the default log directory on Linux (`$XDG_STATE_HOME/ouro/<app>` or `/var/log/ouro/<app>`).
#[cfg(feature = "file-sink")]
pub(crate) fn default_state_log_dir(app_name: &str, kind: AppKind) -> Option<PathBuf> {
    if kind == AppKind::SystemDaemon {
        return Some(PathBuf::from("/var/log/ouro").join(app_name));
    }
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME")
        && !xdg.is_empty()
    {
        return Some(PathBuf::from(xdg).join("ouro").join(app_name));
    }
    let home = std::env::var_os("HOME")?;
    if home.is_empty() {
        return None;
    }
    Some(
        PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("ouro")
            .join(app_name),
    )
}

/// Safe Linux journald native-protocol layer targeting an explicit Unix datagram socket path.
///
/// Used by hermetic integration tests with a local Unix datagram socket test double to verify
/// `PRIORITY`, `SYSLOG_IDENTIFIER`, and > 200 KiB `memfd` + `SCM_RIGHTS` delivery without
/// touching `/run/systemd/journal/socket`.
#[doc(hidden)]
pub struct JournaldSocketLayer {
    socket: UnixDatagram,
    socket_path: PathBuf,
    syslog_identifier: String,
}

impl JournaldSocketLayer {
    /// Connect to a local Unix datagram socket speaking the systemd journal native protocol.
    pub fn connect(socket_path: &Path, syslog_identifier: &str) -> io::Result<Self> {
        let socket = UnixDatagram::unbound()?;
        let layer = Self {
            socket,
            socket_path: socket_path.to_path_buf(),
            syslog_identifier: syslog_identifier.to_owned(),
        };
        // Probe socket reachability with an empty datagram (same check as tracing-journald).
        let _ = layer.socket.send_to(&[], &layer.socket_path)?;
        Ok(layer)
    }

    fn send_payload(&self, payload: &[u8]) -> io::Result<()> {
        match self.socket.send_to(payload, &self.socket_path) {
            Ok(_) => Ok(()),
            Err(err) if err.raw_os_error() == Some(rustix::io::Errno::MSGSIZE.raw_os_error()) => {
                self.send_large_payload(payload)
            }
            Err(err) => Err(err),
        }
    }

    fn send_large_payload(&self, payload: &[u8]) -> io::Result<()> {
        let memfd = memfd_create(
            c"ouro-journald",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .map_err(io::Error::from)?;
        let mut file = std::fs::File::from(memfd);
        file.write_all(payload)?;
        fcntl_add_seals(
            file.as_fd(),
            SealFlags::WRITE | SealFlags::SHRINK | SealFlags::GROW | SealFlags::SEAL,
        )
        .map_err(io::Error::from)?;

        let addr = SocketAddrUnix::new(self.socket_path.as_os_str()).map_err(io::Error::from)?;
        let mut cmsg_space = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut cmsg_buf = SendAncillaryBuffer::new(&mut cmsg_space);
        let fds = [file.as_fd()];
        let pushed = cmsg_buf.push(SendAncillaryMessage::ScmRights(&fds));
        if !pushed {
            return Err(io::Error::other("cmsg buffer full"));
        }
        let iov: [IoSlice<'_>; 0] = [];
        let _ = sendmsg_addr(
            &self.socket,
            &addr,
            &iov,
            &mut cmsg_buf,
            SendFlags::NOSIGNAL,
        )
        .map_err(io::Error::from)?;
        Ok(())
    }
}

fn push_journal_field(buf: &mut Vec<u8>, key: &str, value: &[u8]) {
    if value.contains(&b'\n') {
        buf.extend_from_slice(key.as_bytes());
        buf.push(b'\n');
        buf.extend_from_slice(&(value.len() as u64).to_le_bytes());
        buf.extend_from_slice(value);
        buf.push(b'\n');
    } else {
        buf.extend_from_slice(key.as_bytes());
        buf.push(b'=');
        buf.extend_from_slice(value);
        buf.push(b'\n');
    }
}

fn sanitize_field_name(name: &str) -> String {
    let mut out = String::from("F_");
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_uppercase());
        } else if ch == '.' || ch == '_' || ch == '-' {
            out.push('_');
        }
    }
    out
}

struct JournalVisitor<'a> {
    buf: &'a mut Vec<u8>,
}

impl Visit for JournalVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let rendered = format!("{value:?}");
        if field.name() == "message" {
            push_journal_field(self.buf, "MESSAGE", rendered.as_bytes());
        } else {
            let key = sanitize_field_name(field.name());
            push_journal_field(self.buf, &key, rendered.as_bytes());
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            push_journal_field(self.buf, "MESSAGE", value.as_bytes());
        } else {
            let key = sanitize_field_name(field.name());
            push_journal_field(self.buf, &key, value.as_bytes());
        }
    }
}

impl<S: Subscriber> Layer<S> for JournaldSocketLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let meta = event.metadata();
        let priority = match *meta.level() {
            Level::ERROR => b"3",
            Level::WARN => b"4",
            Level::INFO => b"5",
            Level::DEBUG => b"6",
            Level::TRACE => b"7",
        };
        let mut buf = Vec::with_capacity(256);
        push_journal_field(&mut buf, "PRIORITY", priority);
        push_journal_field(
            &mut buf,
            "SYSLOG_IDENTIFIER",
            self.syslog_identifier.as_bytes(),
        );
        push_journal_field(&mut buf, "TARGET", meta.target().as_bytes());
        if let Some(file) = meta.file() {
            push_journal_field(&mut buf, "CODE_FILE", file.as_bytes());
        }
        if let Some(line) = meta.line() {
            push_journal_field(&mut buf, "CODE_LINE", line.to_string().as_bytes());
        }
        let mut visitor = JournalVisitor { buf: &mut buf };
        event.record(&mut visitor);

        // Journald send errors are silently dropped per CORE-010 §5.
        drop(self.send_payload(&buf));
    }
}

/// Construct a [`JournaldSocketLayer`] bound to `socket_path` for hermetic tests.
#[doc(hidden)]
pub fn journald_layer_for_socket(
    socket_path: &Path,
    syslog_identifier: &str,
) -> io::Result<JournaldSocketLayer> {
    JournaldSocketLayer::connect(socket_path, syslog_identifier)
}

/// Keep `OsStr` import cleanly used across feature gates.
const _: fn(&OsStr) -> &OsStr = |s| s;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_journal_stream_valid_and_invalid() {
        assert_eq!(parse_journal_stream("8:12345"), Some((8, 12345)));
        assert_eq!(parse_journal_stream(" 10:20 \n"), Some((10, 20)));
        assert_eq!(parse_journal_stream("invalid"), None);
        assert_eq!(parse_journal_stream("10:abc"), None);
        assert_eq!(parse_journal_stream(""), None);
    }

    #[test]
    fn foreign_owner_uid_is_rejected() {
        assert!(verify_owner_uid(1000, 1000).is_ok());
        let err = verify_owner_uid(0, 1000).expect_err("foreign owner must be rejected");
        assert!(matches!(
            err,
            DirSecurityError::ForeignOwner {
                owner_uid: 0,
                current_uid: 1000
            }
        ));
    }

    #[test]
    fn check_log_dir_security_rejects_symlink_file_and_missing() {
        let base =
            std::env::temp_dir().join(format!("ouro-rt-log-linux-sec-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&base));
        let real = base.join("real");
        std::fs::create_dir_all(&real).expect("mkdir");
        assert!(check_log_dir_security(&real, true).is_ok());

        let missing = base.join("missing");
        assert!(check_log_dir_security(&missing, false).is_ok());
        assert!(matches!(
            check_log_dir_security(&missing, true),
            Err(DirSecurityError::Io(_))
        ));

        let sym = base.join("sym");
        std::os::unix::fs::symlink(&real, &sym).expect("symlink");
        assert!(matches!(
            check_log_dir_security(&sym, false),
            Err(DirSecurityError::Symlink)
        ));

        let sym_slash = PathBuf::from(format!("{}/", sym.display()));
        assert!(matches!(
            check_log_dir_security(&sym_slash, false),
            Err(DirSecurityError::Symlink)
        ));
        let sym_dot = sym.join(".");
        assert!(matches!(
            check_log_dir_security(&sym_dot, false),
            Err(DirSecurityError::Symlink)
        ));
        let sym_child = sym.join("ouro").join("app");
        assert!(matches!(
            check_log_dir_security(&sym_child, false),
            Err(DirSecurityError::Symlink)
        ));
        assert!(matches!(
            create_secure_log_dir(&sym_child),
            Err(DirSecurityError::Symlink)
        ));
        assert!(
            !real.join("ouro").exists(),
            "must not create directories through symlinked ancestor"
        );

        let file = base.join("regular");
        std::fs::write(&file, "x").expect("write");
        assert!(matches!(
            check_log_dir_security(&file, false),
            Err(DirSecurityError::NotDirectory)
        ));

        drop(std::fs::remove_dir_all(&base));
    }
}
