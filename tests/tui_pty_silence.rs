//! PTY TUI silence test (CORE-010 acceptance 3):
//! AppKind::Tui attached to a real Linux PTY with forced error! logs emits 0 bytes to the PTY.

#[cfg(target_os = "linux")]
#[test]
fn tui_on_pty_emits_zero_bytes_on_forced_error_log() {
    use std::fs::OpenOptions;
    use std::io::Read;
    use std::os::fd::AsFd;
    use std::process::{Command, Stdio};

    if std::env::var("OURO_TUI_PTY_CHILD").is_ok() {
        let rt = ouro_runtime::init(ouro_runtime::AppInfo {
            name: "tui-pty-child",
            version: "0.1.0",
            kind: ouro_runtime::AppKind::Tui,
        })
        .expect("init tui");
        tracing::error!("forced tui error must never reach PTY");
        tracing::warn!("forced tui warn must never reach PTY");
        tracing::info!("forced tui info must never reach PTY");
        let _report = rt.shutdown();
        return;
    }

    let master =
        rustix::pty::openpt(rustix::pty::OpenptFlags::RDWR | rustix::pty::OpenptFlags::NOCTTY)
            .expect("openpt");
    rustix::pty::grantpt(master.as_fd()).expect("grantpt");
    rustix::pty::unlockpt(master.as_fd()).expect("unlockpt");
    let slave_name = rustix::pty::ptsname(master.as_fd(), Vec::new()).expect("ptsname");
    let slave_path = std::ffi::OsStr::from_bytes(slave_name.as_bytes());

    use std::os::unix::ffi::OsStrExt;
    let slave_in = OpenOptions::new()
        .read(true)
        .write(true)
        .open(slave_path)
        .expect("open slave in");
    let slave_err = slave_in.try_clone().expect("clone slave err");

    let exe = std::env::current_exe().expect("exe");
    let mut child = Command::new(exe)
        .arg("--exact")
        .arg("tui_on_pty_emits_zero_bytes_on_forced_error_log")
        .arg("--quiet")
        .env("OURO_TUI_PTY_CHILD", "1")
        .env("OURO_LOG", "trace")
        .env("OURO_LOG_SINKS", "stderr")
        .stdin(Stdio::from(slave_in))
        .stdout(Stdio::null())
        .stderr(Stdio::from(slave_err))
        .spawn()
        .expect("spawn tui child on pty");

    let status = child.wait().expect("wait tui child");
    assert!(status.success(), "tui child failed: {status:?}");

    // Set master non-blocking and drain any bytes written to the PTY.
    let flags = rustix::fs::fcntl_getfl(master.as_fd()).expect("getfl");
    rustix::fs::fcntl_setfl(master.as_fd(), flags | rustix::fs::OFlags::NONBLOCK)
        .expect("set nonblock");
    let mut master_file = std::fs::File::from(master);
    let mut captured = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        match master_file.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => captured.extend_from_slice(&tmp[..n]),
            Err(err)
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.raw_os_error() == Some(5) /* EIO when slave closed */ =>
            {
                break;
            }
            Err(err) => panic!("unexpected PTY master read error: {err}"),
        }
    }

    // Filter out libtest quiet output? Wait: with --quiet and 1 test, libtest writes to stdout!
    // To isolate stderr/logging bytes, we check only stderr? No, slave_out was also PTY!
    // Wait: redirect child stdout to Stdio::null() so libtest harness stdout does not pollute PTY,
    // while stdin+stderr are attached to the PTY!
    assert!(
        captured.is_empty(),
        "AppKind::Tui emitted {} bytes to PTY:\n{}",
        captured.len(),
        String::from_utf8_lossy(&captured)
    );
}
