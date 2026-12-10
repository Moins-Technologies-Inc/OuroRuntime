//! Slice 4 integration tests: journald local Unix datagram socket double (PRIORITY,
//! SYSLOG_IDENTIFIER, >200 KiB memfd), file sink rotation + keep retention, symlink/unwritable
//! dir handling, concurrent level reload across 4 threads, and exit_for_restart file flush.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, Level, LogConfig, RuntimeConfig, init};

#[cfg(target_os = "linux")]
mod journald_double {
    use std::collections::BTreeMap;
    use std::fs;
    use std::io::{IoSliceMut, Read, Seek, SeekFrom};
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixDatagram;
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, recvmsg};
    use tracing_subscriber::layer::SubscriberExt;

    fn unique_temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
            % 1_000_000_000;
        let base = if std::env::temp_dir().as_os_str().len() > 48 {
            PathBuf::from("/tmp")
        } else {
            std::env::temp_dir()
        };
        let dir = base.join(format!("o4-{tag}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn parse_journal_payload(bytes: &[u8]) -> BTreeMap<String, Vec<u8>> {
        let mut fields = BTreeMap::new();
        let mut i = 0usize;
        while i < bytes.len() {
            if bytes[i] == b'\n' {
                i += 1;
                continue;
            }
            let start = i;
            while i < bytes.len() && bytes[i] != b'=' && bytes[i] != b'\n' {
                i += 1;
            }
            if i >= bytes.len() {
                break;
            }
            let key = String::from_utf8_lossy(&bytes[start..i]).into_owned();
            if bytes[i] == b'=' {
                i += 1;
                let vstart = i;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                fields.insert(key, bytes[vstart..i].to_vec());
                if i < bytes.len() && bytes[i] == b'\n' {
                    i += 1;
                }
            } else {
                // Binary length-encoded: KEY\n<u64 le len><data>\n
                i += 1;
                if i + 8 > bytes.len() {
                    break;
                }
                let len_bytes: [u8; 8] = bytes[i..i + 8].try_into().expect("8 bytes");
                let len = usize::try_from(u64::from_le_bytes(len_bytes)).expect("len");
                i += 8;
                if i + len > bytes.len() {
                    break;
                }
                fields.insert(key, bytes[i..i + len].to_vec());
                i += len;
                if i < bytes.len() && bytes[i] == b'\n' {
                    i += 1;
                }
            }
        }
        fields
    }

    fn recv_journal_packet(sock: &UnixDatagram) -> BTreeMap<String, Vec<u8>> {
        loop {
            let mut buf = vec![0u8; 65_536];
            let mut iov = [IoSliceMut::new(&mut buf)];
            let mut cmsg_space =
                [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(4))];
            let mut cmsg_buf = RecvAncillaryBuffer::new(&mut cmsg_space);
            let msg = recvmsg(sock, &mut iov, &mut cmsg_buf, RecvFlags::empty()).expect("recvmsg");
            let mut received_fd: Option<OwnedFd> = None;
            for cmsg in cmsg_buf.drain() {
                if let RecvAncillaryMessage::ScmRights(fds) = cmsg {
                    for fd in fds {
                        if received_fd.is_none() {
                            received_fd = Some(fd);
                        }
                    }
                }
            }
            if let Some(fd) = received_fd {
                let mut file = fs::File::from(fd);
                file.seek(SeekFrom::Start(0)).expect("seek memfd");
                let mut data = Vec::new();
                file.read_to_end(&mut data).expect("read memfd");
                return parse_journal_payload(&data);
            }
            if msg.bytes == 0 {
                // Skip empty socket-probe datagram (matches systemd-journald behaviour).
                continue;
            }
            return parse_journal_payload(&buf[..msg.bytes]);
        }
    }

    #[test]
    fn journald_double_verifies_priority_syslog_identifier_and_large_memfd_payload() {
        let dir = unique_temp_dir("journald");
        let sock_path = dir.join("journal.sock");
        let server = UnixDatagram::bind(&sock_path).expect("bind journald double");
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .expect("set timeout");

        let layer =
            ouro_runtime::__private::journald_layer_for_socket(&sock_path, "ouro-journal-test")
                .expect("connect to journald double");

        let subscriber = tracing_subscriber::registry().with(layer);
        let large_msg = "X".repeat(256 * 1024);

        tracing::subscriber::with_default(subscriber, || {
            tracing::error!("err-msg");
            tracing::warn!("warn-msg");
            tracing::info!("info-msg");
            tracing::debug!("debug-msg");
            tracing::trace!("trace-msg");
            tracing::info!(payload = %large_msg, "large-event");
        });

        let expected = [
            ("3", "err-msg"),
            ("4", "warn-msg"),
            ("5", "info-msg"),
            ("6", "debug-msg"),
            ("7", "trace-msg"),
        ];
        for (prio, msg) in expected {
            let fields = recv_journal_packet(&server);
            assert_eq!(
                fields
                    .get("PRIORITY")
                    .map(|v| String::from_utf8_lossy(v).into_owned()),
                Some(prio.to_owned()),
                "wrong PRIORITY for {msg}: {fields:?}"
            );
            assert_eq!(
                fields
                    .get("SYSLOG_IDENTIFIER")
                    .map(|v| String::from_utf8_lossy(v).into_owned()),
                Some("ouro-journal-test".to_owned()),
                "wrong SYSLOG_IDENTIFIER for {msg}"
            );
            assert_eq!(
                fields
                    .get("MESSAGE")
                    .map(|v| String::from_utf8_lossy(v).into_owned()),
                Some(msg.to_owned()),
                "wrong MESSAGE"
            );
        }

        // Large payload (> 200 KiB) delivered via sealed memfd + SCM_RIGHTS
        let large_fields = recv_journal_packet(&server);
        assert_eq!(
            large_fields
                .get("SYSLOG_IDENTIFIER")
                .map(|v| String::from_utf8_lossy(v).into_owned()),
            Some("ouro-journal-test".to_owned())
        );
        assert_eq!(
            large_fields
                .get("PRIORITY")
                .map(|v| String::from_utf8_lossy(v).into_owned()),
            Some("5".to_owned())
        );
        let payload_bytes = large_fields
            .get("F_PAYLOAD")
            .or_else(|| large_fields.get("PAYLOAD"))
            .expect("large payload field present");
        assert!(
            payload_bytes.len() >= 256 * 1024,
            "expected > 200 KiB payload, got {} bytes",
            payload_bytes.len()
        );

        drop(fs::remove_dir_all(&dir));
    }
}

#[cfg(feature = "file-sink")]
mod file_sink_tests {
    use std::fs;
    use std::path::PathBuf;
    use std::process::Command;
    use std::time::{SystemTime, UNIX_EPOCH};

    use ouro_runtime::{AppKind, FileSink, LogConfig, Rotation};
    use tracing_subscriber::layer::SubscriberExt;

    fn unique_temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "ouro-rt-s4-file-{tag}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn file_sink_writes_and_prunes_keep_retention_with_fixed_clock() {
        let dir = unique_temp_dir("keep");
        let mut cfg = LogConfig::default();
        cfg.set_file(FileSink {
            dir: Some(dir.clone()),
            rotation: Rotation::Daily,
            keep: 3,
            non_blocking: false,
        });

        // Pre-populate 5 rotated log files with fixed daily timestamps to test keep=3 retention
        for day in [
            "2026-12-01",
            "2026-12-02",
            "2026-12-03",
            "2026-12-04",
            "2026-12-05",
        ] {
            let p = dir.join(format!("ouro-rot.log.{day}"));
            fs::write(&p, format!("old log {day}\n")).expect("seed old log");
        }

        let (layer, flush_handle) =
            ouro_runtime::__private::build_file_sink_layer("ouro-rot", AppKind::UserDaemon, &cfg)
                .expect("build file sink");
        let subscriber = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!("rotated-event-marker");
        });
        flush_handle.flush();

        let entries: Vec<String> = fs::read_dir(&dir)
            .expect("read dir")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("ouro-rot.log"))
            .collect();
        assert!(
            entries.len() <= 3,
            "expected at most keep=3 log files after rotation pruning, got {}: {:?}",
            entries.len(),
            entries
        );
        let combined: String = entries
            .iter()
            .map(|n| fs::read_to_string(dir.join(n)).unwrap_or_default())
            .collect();
        assert!(
            combined.contains("rotated-event-marker"),
            "active log file missing event marker: {combined}"
        );

        drop(fs::remove_dir_all(&dir));
    }

    #[test]
    fn file_sink_non_blocking_flushes_on_handle() {
        let dir = unique_temp_dir("nb");
        let mut cfg = LogConfig::default();
        cfg.set_file(FileSink {
            dir: Some(dir.clone()),
            rotation: Rotation::Never,
            keep: 2,
            non_blocking: true,
        });

        let (layer, flush_handle) =
            ouro_runtime::__private::build_file_sink_layer("ouro-nb", AppKind::Cli, &cfg)
                .expect("build non-blocking file sink");
        let subscriber = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!("non-blocking-flush-marker");
        });
        flush_handle.flush();

        let content = fs::read_to_string(dir.join("ouro-nb.log")).expect("read nb log");
        assert!(
            content.contains("non-blocking-flush-marker"),
            "non-blocking log missing marker after flush: {content}"
        );

        drop(fs::remove_dir_all(&dir));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn file_sink_refuses_symlink_and_unwritable_dir() {
        let base = unique_temp_dir("sec");
        let real_target = base.join("real");
        fs::create_dir_all(&real_target).expect("mkdir real");
        let sym_dir = base.join("sym-log");
        std::os::unix::fs::symlink(&real_target, &sym_dir).expect("symlink");

        for candidate in [
            sym_dir.clone(),
            PathBuf::from(format!("{}/", sym_dir.display())),
            sym_dir.join("."),
            sym_dir.join("ouro").join("ouro-sec"),
        ] {
            let mut cfg_sym = LogConfig::default();
            cfg_sym.set_file(FileSink {
                dir: Some(candidate.clone()),
                rotation: Rotation::Never,
                keep: 2,
                non_blocking: false,
            });
            assert!(
                ouro_runtime::__private::build_file_sink_layer::<tracing_subscriber::Registry>(
                    "ouro-sec",
                    AppKind::Cli,
                    &cfg_sym
                )
                .is_err(),
                "symlink log dir or symlinked ancestor must be refused: {}",
                candidate.display()
            );
        }
        assert!(
            !real_target.join("ouro").exists(),
            "must not create subdirectories through a symlinked ancestor"
        );

        // Symlinked intermediate `ouro` parent dir when leaf `<app>` does not exist yet
        let parent_base = base.join("state-home");
        fs::create_dir_all(&parent_base).expect("mkdir state-home");
        let sym_ouro = parent_base.join("ouro");
        std::os::unix::fs::symlink(&real_target, &sym_ouro).expect("symlink ouro");
        let mut cfg_parent_sym = LogConfig::default();
        cfg_parent_sym.set_file(FileSink {
            dir: Some(sym_ouro.join("ouro-sec")),
            rotation: Rotation::Never,
            keep: 2,
            non_blocking: false,
        });
        assert!(
            ouro_runtime::__private::build_file_sink_layer::<tracing_subscriber::Registry>(
                "ouro-sec",
                AppKind::Cli,
                &cfg_parent_sym
            )
            .is_err(),
            "symlinked parent component must be refused before creating leaf dir"
        );
        assert!(
            !real_target.join("ouro-sec").exists(),
            "must not create leaf dir through symlinked parent component"
        );

        // Unwritable directory (file occupying directory path)
        let file_as_dir = base.join("not-a-dir");
        fs::write(&file_as_dir, "blocking file").expect("write file");
        let mut cfg_bad = LogConfig::default();
        cfg_bad.set_file(FileSink {
            dir: Some(file_as_dir),
            rotation: Rotation::Never,
            keep: 2,
            non_blocking: false,
        });
        assert!(
            ouro_runtime::__private::build_file_sink_layer::<tracing_subscriber::Registry>(
                "ouro-sec",
                AppKind::Cli,
                &cfg_bad
            )
            .is_err(),
            "non-directory/unwritable log path must be refused"
        );

        drop(fs::remove_dir_all(&base));
    }

    #[test]
    fn exit_for_restart_flushes_file_sink_before_exit_75() {
        if std::env::var("OURO_S4_FILE_EXIT_CHILD").is_ok() {
            let _rt = ouro_runtime::init(ouro_runtime::AppInfo {
                name: "s4-exit-file",
                version: "0.1.0",
                kind: AppKind::Cli,
            })
            .expect("init");
            tracing::info!("pre-restart-file-marker");
            ouro_runtime::exit_for_restart("s4-file-flush-reason");
        }

        let state_dir = unique_temp_dir("exit75");
        let exe = std::env::current_exe().expect("exe");
        let out = Command::new(exe)
            .arg("--exact")
            .arg("file_sink_tests::exit_for_restart_flushes_file_sink_before_exit_75")
            .arg("--nocapture")
            .env("OURO_S4_FILE_EXIT_CHILD", "1")
            .env("XDG_STATE_HOME", &state_dir)
            .env("OURO_LOG_SINKS", "file")
            .output()
            .expect("spawn child");

        assert_eq!(
            out.status.code(),
            Some(75),
            "expected exit 75, got {:?}, stderr: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        );

        let log_dir = state_dir.join("ouro").join("s4-exit-file");
        let mut combined = String::new();
        for entry in fs::read_dir(&log_dir).expect("read log dir") {
            let p = entry.expect("entry").path();
            if p.is_file() {
                combined.push_str(&fs::read_to_string(&p).unwrap_or_default());
            }
        }
        assert!(
            combined.contains("pre-restart-file-marker")
                && combined.contains("s4-file-flush-reason"),
            "file sink missing flushed restart event:\n{combined}"
        );

        drop(fs::remove_dir_all(&state_dir));
    }

    #[test]
    fn exit_for_restart_flushes_non_blocking_file_sink_before_exit_75() {
        if let Ok(dir_str) = std::env::var("OURO_S4_NB_FILE_EXIT_DIR") {
            let mut cfg = LogConfig::default();
            cfg.set_file(FileSink {
                dir: Some(PathBuf::from(dir_str)),
                rotation: Rotation::Never,
                keep: 2,
                non_blocking: true,
            });
            let (layer, flush_handle) =
                ouro_runtime::__private::build_file_sink_layer("s4-exit-nb", AppKind::Cli, &cfg)
                    .expect("build non-blocking file sink");
            ouro_runtime::__private::register_process_file_flush(flush_handle);
            let subscriber = tracing_subscriber::registry().with(layer);
            tracing_subscriber::util::SubscriberInitExt::try_init(subscriber)
                .expect("init nb subscriber");
            let pad = "P".repeat(256 * 1024);
            for i in 0..24u32 {
                tracing::info!(seq = i, pad = %pad, "nb-burst");
            }
            tracing::info!("pre-restart-nb-file-marker");
            ouro_runtime::exit_for_restart("s4-nb-file-flush-reason");
        }

        let log_dir = unique_temp_dir("exit75-nb");
        let exe = std::env::current_exe().expect("exe");
        let out = Command::new(exe)
            .arg("--exact")
            .arg("file_sink_tests::exit_for_restart_flushes_non_blocking_file_sink_before_exit_75")
            .arg("--nocapture")
            .env("OURO_S4_NB_FILE_EXIT_DIR", &log_dir)
            .output()
            .expect("spawn nb child");

        assert_eq!(
            out.status.code(),
            Some(75),
            "expected exit 75, got {:?}, stderr: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        );

        let content = fs::read_to_string(log_dir.join("s4-exit-nb.log")).unwrap_or_default();
        assert!(
            content.contains("pre-restart-nb-file-marker")
                && content.contains("s4-nb-file-flush-reason"),
            "non-blocking file sink missing flushed restart event (len={}):\n{:?}",
            content.len(),
            content.lines().rev().take(5).collect::<Vec<_>>()
        );

        drop(fs::remove_dir_all(&log_dir));
    }
}

#[test]
fn concurrent_level_reload_across_four_logging_threads() {
    let rt = init(AppInfo {
        name: "s4-concurrent-reload",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for tid in 0..4usize {
        let stop_flag = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            let mut seq = 0u64;
            while !stop_flag.load(Ordering::Relaxed) {
                tracing::error!(tid, seq, "err");
                tracing::warn!(tid, seq, "warn");
                tracing::info!(tid, seq, "info");
                tracing::debug!(tid, seq, "debug");
                tracing::trace!(tid, seq, "trace");
                seq = seq.wrapping_add(1);
                if seq.is_multiple_of(64) {
                    thread::yield_now();
                }
            }
        }));
    }

    let rt_cfg = RuntimeConfig::default();
    let levels = [
        Level::Error,
        Level::Trace,
        Level::Warn,
        Level::Debug,
        Level::Info,
    ];
    for round in 0..25usize {
        let mut log_cfg = LogConfig::default();
        log_cfg.set_level(levels[round % levels.len()]);
        rt.apply(&log_cfg, &rt_cfg).expect("apply level");
        if round % 5 == 0 {
            rt.set_debug_filter(Some("trace"))
                .expect("set debug filter");
            rt.set_debug_filter(None).expect("clear debug filter");
        }
    }

    let mut final_cfg = LogConfig::default();
    final_cfg.set_level(Level::Warn);
    rt.apply(&final_cfg, &rt_cfg).expect("apply final warn");

    stop.store(true, Ordering::Release);
    for h in handles {
        h.join().expect("logger thread panicked");
    }
    assert_eq!(log::max_level(), log::LevelFilter::Warn);
    thread::sleep(Duration::from_millis(1));

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
