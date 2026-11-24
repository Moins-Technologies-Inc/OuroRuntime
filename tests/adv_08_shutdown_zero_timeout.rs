//! Regression reproducer for B-F6 (I4): `Runtime::shutdown` with `shutdown_timeout_ms = 0`
//! and a live job must report `timed_out: true`, `live_jobs == 1`, and emit `"shutdown timeout"` WARN.

use std::process::Command;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use ouro_config::__private::toml_edit;
use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

struct Gate {
    open: Mutex<bool>,
    cv: Condvar,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            open: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.cv.notify_all();
    }

    fn wait(&self, timeout: Duration) -> bool {
        let mut g = self.open.lock().unwrap();
        let deadline = Instant::now() + timeout;
        while !*g {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (next, res) = self.cv.wait_timeout(g, rem).unwrap();
            g = next;
            if res.timed_out() {
                return *g;
            }
        }
        true
    }
}

#[test]
fn adv_08_zero_shutdown_timeout_with_live_job_reports_timed_out() {
    if std::env::var_os("OURO_ADV08_CHILD").is_none() {
        let exe = std::env::current_exe().expect("current_exe");
        let output = Command::new(exe)
            .arg("--exact")
            .arg("adv_08_zero_shutdown_timeout_with_live_job_reports_timed_out")
            .arg("--nocapture")
            .env("OURO_ADV08_CHILD", "1")
            .env("OURO_TEST_LOG", "1")
            .output()
            .expect("spawn adv_08 child");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "adv_08 child failed:\n{stderr}");
        assert!(
            stderr.contains("WARN") && stderr.contains("shutdown timeout"),
            "expected shutdown timeout WARN event on stderr:\n{stderr}"
        );
        return;
    }

    let rt = init(AppInfo {
        name: "adv_08",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let cfg: RuntimeConfig =
        toml_edit::de::from_str("shutdown_timeout_ms = 0\n").expect("parse config");
    rt.apply(&LogConfig::default(), &cfg).expect("apply");
    let ex = exec().expect("exec");

    let started = Gate::new();
    let release = Gate::new();
    let s = Arc::clone(&started);
    let r = Arc::clone(&release);
    let job = ex.blocking("adv08_live", move || {
        s.open();
        let _ = r.wait(Duration::from_secs(5));
    });
    assert!(started.wait(Duration::from_secs(2)));

    let report = rt.shutdown();
    release.open();
    drop(job.wait());

    assert!(
        report.timed_out,
        "shutdown_timeout_ms=0 with live job must report timed_out=true, got {report:?}"
    );
    assert_eq!(report.live_jobs, 1, "expected live_jobs=1, got {report:?}");
}
