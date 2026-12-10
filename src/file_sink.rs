//! Optional rotating file log sink (`feature = "file-sink"`, CORE-010 Slice 4).

use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tracing::Subscriber;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_appender::rolling::{RollingFileAppender, Rotation as AppenderRotation};
use tracing_subscriber::fmt;
use tracing_subscriber::fmt::writer::MakeWriter;
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::LookupSpan;

use crate::config::{Format, LogConfig, Rotation};
use crate::logging::map_span_events;
use crate::runtime::AppKind;
use crate::tls::RuntimeLogGuard;

/// Boxed file sink layer.
pub(crate) type BoxedFileLayer<S> = Box<dyn Layer<S> + Send + Sync>;

/// Failure building the rotating file sink.
#[derive(Debug)]
pub(crate) enum FileSinkError {
    /// Directory security check failed (symlink, non-directory, or foreign owner).
    Security(String),
    /// Could not determine default log directory.
    NoDefaultDir,
    /// Could not create log directory.
    CreateDir(io::Error),
    /// Could not initialise rolling file appender.
    InitAppender(String),
}

impl std::fmt::Display for FileSinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Security(msg) => write!(f, "file sink directory rejected: {msg}"),
            Self::NoDefaultDir => write!(f, "could not resolve default log directory"),
            Self::CreateDir(err) => write!(f, "could not create log directory: {err}"),
            Self::InitAppender(msg) => write!(f, "could not open rotating log file: {msg}"),
        }
    }
}

/// Shared synchronous writer that disables itself and warns once on write errors (full disk / EACCES).
#[derive(Clone)]
struct GuardedFileWriter {
    inner: Arc<Mutex<RollingFileAppender>>,
    disabled: Arc<AtomicBool>,
}

impl GuardedFileWriter {
    fn new(appender: RollingFileAppender) -> Self {
        Self {
            inner: Arc::new(Mutex::new(appender)),
            disabled: Arc::new(AtomicBool::new(false)),
        }
    }

    fn disable_and_warn_once(&self, err: &io::Error) {
        if !self.disabled.swap(true, Ordering::AcqRel)
            && let Some(_guard) = RuntimeLogGuard::try_enter()
        {
            tracing::warn!(
                error = %err,
                "file log sink write failed; dropping file sink and keeping remaining sinks"
            );
        }
    }

    fn flush_inner(&self) {
        if self.disabled.load(Ordering::Acquire) {
            return;
        }
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(guard.flush());
    }
}

impl Write for GuardedFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.disabled.load(Ordering::Acquire) {
            return Ok(buf.len());
        }
        let res = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.write(buf)
        };
        match res {
            Ok(n) => Ok(n),
            Err(err) => {
                self.disable_and_warn_once(&err);
                Ok(buf.len())
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.disabled.load(Ordering::Acquire) {
            return Ok(());
        }
        let res = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.flush()
        };
        if let Err(err) = res {
            self.disable_and_warn_once(&err);
        }
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for GuardedFileWriter {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

enum FlushInner {
    Sync(GuardedFileWriter),
    NonBlocking(Option<WorkerGuard>),
}

/// Handle capable of flushing the active rotating file sink (sync or non-blocking).
#[derive(Clone)]
#[doc(hidden)]
pub struct FileFlushHandle {
    inner: Arc<Mutex<FlushInner>>,
}

impl FileFlushHandle {
    /// Flush buffered log events to disk.
    ///
    /// For non-blocking writers, drops the `WorkerGuard` so the background writer drains and
    /// flushes before process exit.
    pub fn flush(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *guard {
            FlushInner::Sync(writer) => writer.flush_inner(),
            FlushInner::NonBlocking(worker_guard) => {
                drop(worker_guard.take());
            }
        }
    }
}

static PROCESS_FILE_FLUSH: Mutex<Option<FileFlushHandle>> = Mutex::new(None);

/// Register the process-wide file sink flush handle for `exit_for_restart` / `exit_config_error`.
#[doc(hidden)]
pub fn register_process_file_flush(handle: FileFlushHandle) {
    let mut slot = PROCESS_FILE_FLUSH
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *slot = Some(handle);
}

/// Flush the process-wide file sink if one is registered.
pub(crate) fn flush_process_file_sink() {
    let handle = PROCESS_FILE_FLUSH
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    if let Some(h) = handle {
        h.flush();
    }
}

fn map_rotation(rot: Rotation) -> AppenderRotation {
    match rot {
        Rotation::Daily => AppenderRotation::DAILY,
        Rotation::Hourly => AppenderRotation::HOURLY,
        Rotation::Never => AppenderRotation::NEVER,
    }
}

fn resolve_log_dir(app_name: &str, kind: AppKind, cfg: &LogConfig) -> Option<PathBuf> {
    if let Some(dir) = &cfg.file().dir {
        return Some(dir.clone());
    }
    #[cfg(target_os = "linux")]
    {
        crate::log_linux::default_state_log_dir(app_name, kind)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (app_name, kind);
        None
    }
}

fn prepare_log_dir(dir: &std::path::Path) -> Result<PathBuf, FileSinkError> {
    #[cfg(target_os = "linux")]
    {
        crate::log_linux::create_secure_log_dir(dir).map_err(|err| match err {
            crate::log_linux::DirSecurityError::Io(io_err) => FileSinkError::CreateDir(io_err),
            other => FileSinkError::Security(other.to_string()),
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let mut normalized = PathBuf::new();
        for comp in dir.components() {
            if !matches!(comp, std::path::Component::CurDir) || normalized.as_os_str().is_empty() {
                normalized.push(comp.as_os_str());
            }
        }
        let mut prefixes: Vec<&std::path::Path> = normalized
            .ancestors()
            .filter(|p| !p.as_os_str().is_empty())
            .collect();
        prefixes.reverse();
        for prefix in prefixes {
            match std::fs::symlink_metadata(prefix) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err(FileSinkError::Security(
                            "log directory is a symbolic link".to_owned(),
                        ));
                    }
                    if !meta.is_dir() {
                        return Err(FileSinkError::Security(
                            "log directory path is not a directory".to_owned(),
                        ));
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    match std::fs::create_dir(prefix) {
                        Ok(()) => {}
                        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                        Err(e) => return Err(FileSinkError::CreateDir(e)),
                    }
                    let meta =
                        std::fs::symlink_metadata(prefix).map_err(FileSinkError::CreateDir)?;
                    if meta.file_type().is_symlink() {
                        return Err(FileSinkError::Security(
                            "log directory is a symbolic link".to_owned(),
                        ));
                    }
                    if !meta.is_dir() {
                        return Err(FileSinkError::Security(
                            "log directory path is not a directory".to_owned(),
                        ));
                    }
                }
                Err(err) => return Err(FileSinkError::Security(err.to_string())),
            }
        }
        Ok(normalized)
    }
}

/// Outcome of building the rotating file sink layer.
pub(crate) struct BuiltFileSink<S> {
    pub(crate) layer: BoxedFileLayer<S>,
    pub(crate) flush: FileFlushHandle,
    pub(crate) non_blocking: bool,
}

/// Build the rotating file sink layer with directory security checks and optional non-blocking writer.
pub(crate) fn build_file_sink<S>(
    app_name: &str,
    kind: AppKind,
    cfg: &LogConfig,
) -> Result<BuiltFileSink<S>, FileSinkError>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let raw_dir = resolve_log_dir(app_name, kind, cfg).ok_or(FileSinkError::NoDefaultDir)?;
    let dir = prepare_log_dir(&raw_dir)?;

    let file_cfg = cfg.file();
    let appender = RollingFileAppender::builder()
        .rotation(map_rotation(file_cfg.rotation))
        .filename_prefix(format!("{app_name}.log"))
        .max_log_files(usize::from(file_cfg.keep))
        .build(&dir)
        .map_err(|err| FileSinkError::InitAppender(err.to_string()))?;

    let guarded = GuardedFileWriter::new(appender);
    let span_events = map_span_events(*cfg.span_events());

    if file_cfg.non_blocking {
        let (nb_writer, worker_guard) = tracing_appender::non_blocking(guarded);
        let layer: BoxedFileLayer<S> = match *cfg.format() {
            Format::Compact => fmt::layer()
                .with_writer(nb_writer)
                .with_ansi(false)
                .with_span_events(span_events)
                .compact()
                .boxed(),
            Format::Full => fmt::layer()
                .with_writer(nb_writer)
                .with_ansi(false)
                .with_span_events(span_events)
                .boxed(),
            Format::Pretty => fmt::layer()
                .with_writer(nb_writer)
                .with_ansi(false)
                .with_span_events(span_events)
                .pretty()
                .boxed(),
        };
        let flush = FileFlushHandle {
            inner: Arc::new(Mutex::new(FlushInner::NonBlocking(Some(worker_guard)))),
        };
        Ok(BuiltFileSink {
            layer,
            flush,
            non_blocking: true,
        })
    } else {
        let flush = FileFlushHandle {
            inner: Arc::new(Mutex::new(FlushInner::Sync(guarded.clone()))),
        };
        let layer: BoxedFileLayer<S> = match *cfg.format() {
            Format::Compact => fmt::layer()
                .with_writer(guarded)
                .with_ansi(false)
                .with_span_events(span_events)
                .compact()
                .boxed(),
            Format::Full => fmt::layer()
                .with_writer(guarded)
                .with_ansi(false)
                .with_span_events(span_events)
                .boxed(),
            Format::Pretty => fmt::layer()
                .with_writer(guarded)
                .with_ansi(false)
                .with_span_events(span_events)
                .pretty()
                .boxed(),
        };
        Ok(BuiltFileSink {
            layer,
            flush,
            non_blocking: false,
        })
    }
}

/// Hermetic helper for integration tests to construct a file sink layer directly.
#[doc(hidden)]
pub fn build_file_sink_layer<S>(
    app_name: &str,
    kind: AppKind,
    cfg: &LogConfig,
) -> Result<(BoxedFileLayer<S>, FileFlushHandle), String>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let built = build_file_sink(app_name, kind, cfg).map_err(|err| err.to_string())?;
    Ok((built.layer, built.flush))
}
