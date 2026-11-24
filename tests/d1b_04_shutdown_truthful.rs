//! RED reproducers for D1B-F4 and D1B-F6 (I11):
//! - `Runtime::shutdown` called from `async_spawn`, `block_on_local`, `Exec::blocking`,
//!   or `Exec::serial` must not self-wait for `shutdown_timeout_ms`, must report
//!   `timed_out == true` and `live_jobs >= 1`, and must finish tearing down `ouro-async`
//!   once the caller returns.
//! - An active `Exec::block_on_local` on another thread must be counted as live work by
//!   `Runtime::shutdown`.

use std::num::NonZeroUsize;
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

#[cfg(target_os = "linux")]
fn async_thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .filter_map(|e| e.ok())
        .filter_map(|e| std::fs::read_to_string(e.path().join("comm")).ok())
        .filter(|c| c.trim() == "ouro-async")
        .count()
}

fn wait_for_zero_async_threads(timeout: Duration) {
    #[cfg(target_os = "linux")]
    {
        let deadline = Instant::now() + timeout;
        while async_thread_count() > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            async_thread_count(),
            0,
            "ouro-async must finish exiting after runtime caller returns"
        );
    }
}

fn run_with_hard_deadline(case: &str, timeout: Duration) {
    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(exe)
        .arg("--exact")
        .arg("d1b_04_shutdown_is_truthful_from_every_caller")
        .arg("--nocapture")
        .env("OURO_D1B04_CASE", case)
        .spawn()
        .expect("spawn child");

    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            assert!(
                status.success(),
                "case `{case}` failed with status {status:?}"
            );
            return;
        }
        if Instant::now() >= deadline {
            drop(child.kill());
            drop(child.wait());
            panic!("DEADLOCK: case `{case}` exceeded hard deadline {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn d1b_04_shutdown_is_truthful_from_every_caller() {
    if let Ok(case) = std::env::var("OURO_D1B04_CASE") {
        match case.as_str() {
            "from_async_spawn" => {
                let rt = init(AppInfo {
                    name: "d1b04_async",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let cfg: RuntimeConfig =
                    toml_edit::de::from_str("shutdown_timeout_ms = 500\n").expect("cfg");
                rt.apply(&LogConfig::default(), &cfg).expect("apply");
                let ex = exec().expect("exec");

                let t0 = Instant::now();
                let report = ex
                    .async_spawn("sd_async", async move { rt.shutdown() })
                    .wait()
                    .expect("wait");
                let elapsed = t0.elapsed();
                assert!(
                    elapsed < Duration::from_millis(250),
                    "shutdown from async_spawn must not self-wait 500ms: {elapsed:?}"
                );
                assert!(
                    report.timed_out && report.live_jobs >= 1,
                    "shutdown from async_spawn must report timed_out=true and live_jobs>=1, got {report:?}"
                );
                wait_for_zero_async_threads(Duration::from_secs(2));
            }
            "from_block_on_local" => {
                let rt = init(AppInfo {
                    name: "d1b04_bol_reent",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let cfg: RuntimeConfig =
                    toml_edit::de::from_str("shutdown_timeout_ms = 500\n").expect("cfg");
                rt.apply(&LogConfig::default(), &cfg).expect("apply");
                let ex = exec().expect("exec");

                let t0 = Instant::now();
                let report = ex.block_on_local(async move { rt.shutdown() });
                let elapsed = t0.elapsed();
                assert!(
                    elapsed < Duration::from_millis(250),
                    "shutdown from block_on_local must not self-wait 500ms: {elapsed:?}"
                );
                assert!(
                    report.timed_out && report.live_jobs >= 1,
                    "shutdown from block_on_local must report timed_out=true and live_jobs>=1, got {report:?}"
                );
                wait_for_zero_async_threads(Duration::from_secs(2));
            }
            "from_blocking_job" => {
                let rt = init(AppInfo {
                    name: "d1b04_blk",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let cfg: RuntimeConfig =
                    toml_edit::de::from_str("shutdown_timeout_ms = 500\n").expect("cfg");
                rt.apply(&LogConfig::default(), &cfg).expect("apply");
                let ex = exec().expect("exec");

                let t0 = Instant::now();
                let report = ex
                    .blocking("sd_blk", move || rt.shutdown())
                    .wait()
                    .expect("wait");
                let elapsed = t0.elapsed();
                assert!(
                    elapsed < Duration::from_millis(250),
                    "shutdown from Exec::blocking must not self-wait 500ms: {elapsed:?}"
                );
                assert!(
                    report.timed_out && report.live_jobs >= 1,
                    "shutdown from Exec::blocking must report timed_out=true and live_jobs>=1, got {report:?}"
                );
                wait_for_zero_async_threads(Duration::from_secs(2));
            }
            "from_serial_handler" => {
                let rt = init(AppInfo {
                    name: "d1b04_serial",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let cfg: RuntimeConfig =
                    toml_edit::de::from_str("shutdown_timeout_ms = 500\n").expect("cfg");
                rt.apply(&LogConfig::default(), &cfg).expect("apply");
                let ex = exec().expect("exec");

                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let serial = ex.serial(
                    "sd_serial",
                    NonZeroUsize::new(2).unwrap(),
                    Some(rt),
                    move |rt_slot, batch| {
                        for _ in batch.drain() {
                            if let Some(rt) = rt_slot.take() {
                                let t0 = Instant::now();
                                let rep = rt.shutdown();
                                let _sent = tx.send((rep, t0.elapsed()));
                            }
                        }
                    },
                );
                serial.try_send(()).expect("send");
                let (report, elapsed) = rx.recv_timeout(Duration::from_secs(2)).expect("recv");
                assert!(
                    elapsed < Duration::from_millis(250),
                    "shutdown from Serial handler must not self-wait 500ms: {elapsed:?}"
                );
                assert!(
                    report.timed_out && report.live_jobs >= 1,
                    "shutdown from Serial handler must report timed_out=true and live_jobs>=1, got {report:?}"
                );
                wait_for_zero_async_threads(Duration::from_secs(2));
            }
            "active_block_on_local_counted" => {
                let rt = init(AppInfo {
                    name: "d1b04_active_bol",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let cfg: RuntimeConfig =
                    toml_edit::de::from_str("shutdown_timeout_ms = 50\n").expect("cfg");
                rt.apply(&LogConfig::default(), &cfg).expect("apply");
                let ex = exec().expect("exec");

                let entered = Gate::new();
                let (wake_tx, wake_rx) = tokio::sync::oneshot::channel::<()>();
                let e = Arc::clone(&entered);
                let ex_bol = ex.clone();
                let bol_thread = std::thread::spawn(move || {
                    ex_bol.block_on_local(async move {
                        e.open();
                        drop(wake_rx.await);
                    });
                });

                assert!(entered.wait(Duration::from_secs(2)));
                let report = rt.shutdown();
                let _woke = wake_tx.send(());
                bol_thread.join().expect("bol thread join");

                assert!(
                    report.timed_out && report.live_jobs >= 1,
                    "active block_on_local must be counted as live work during shutdown, got {report:?}"
                );
            }
            other => panic!("unknown case {other}"),
        }
        return;
    }

    for case in [
        "from_async_spawn",
        "from_block_on_local",
        "from_blocking_job",
        "from_serial_handler",
        "active_block_on_local_counted",
    ] {
        run_with_hard_deadline(case, Duration::from_secs(4));
    }
}
