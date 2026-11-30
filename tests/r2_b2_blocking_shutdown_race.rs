//! R2-B2 regression test: 16 threads looping `ex.blocking(..).wait()` against `rt.shutdown()`
//! across multiple iterations under a < 5s watchdog, asserting 0 hangs.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, JobError, LogConfig, RuntimeConfig, exec, init};

fn run_single_iteration() {
    let rt = init(AppInfo {
        name: "r2-b2-race",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_shutdown_timeout_ms(10);
    rt.apply(&log_cfg, &rt_cfg).expect("apply");

    let ex = exec().expect("exec");
    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::with_capacity(16);

    for tid in 0..16usize {
        let ex_c = ex.clone();
        let stop_c = Arc::clone(&stop);
        workers.push(thread::spawn(move || {
            let mut n = 0usize;
            while !stop_c.load(Ordering::Acquire) {
                match ex_c
                    .blocking("r2_b2_worker", move || tid.wrapping_add(n))
                    .wait()
                {
                    Ok(_) => n += 1,
                    Err(JobError::ShuttingDown) => break,
                    Err(other) => panic!("unexpected JobError: {other:?}"),
                }
            }
        }));
    }

    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(5));
        let _report = rt.shutdown();
        stop.store(true, Ordering::Release);
        for w in workers {
            w.join().expect("worker joined");
        }
        done_tx.send(()).expect("send done");
    });

    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("16-thread blocking vs shutdown race hung (> 5s)");
}

#[test]
fn sixteen_threads_blocking_wait_vs_shutdown_zero_hangs() {
    if std::env::var("OURO_R2_B2_CHILD").is_ok() {
        run_single_iteration();
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    for iter in 0..12usize {
        let t0 = Instant::now();
        let mut child = std::process::Command::new(&exe)
            .env("OURO_R2_B2_CHILD", "1")
            .arg("--exact")
            .arg("sixteen_threads_blocking_wait_vs_shutdown_zero_hangs")
            .spawn()
            .expect("spawn child");

        let deadline = Instant::now() + Duration::from_secs(5);
        let status = loop {
            if let Some(st) = child.try_wait().expect("try_wait") {
                break st;
            }
            if Instant::now() >= deadline {
                drop(child.kill());
                drop(child.wait());
                panic!("iteration {iter} hung past 5s watchdog");
            }
            thread::sleep(Duration::from_millis(10));
        };
        assert!(
            status.success(),
            "iteration {iter} failed with status {status:?} in {:?}",
            t0.elapsed()
        );
    }
}
