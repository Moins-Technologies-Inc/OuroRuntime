//! Regression reproducer for B-F2 / A-F7 (I4): racing the first lazy `exec()` against
//! `Runtime::shutdown()` must never leak an `ouro-async` driver thread.

use std::process::Command;
use std::sync::{Arc, Barrier};

use ouro_runtime::{AppInfo, AppKind, ExecError, exec, init};

const SPIN_ENV: &str = "OURO_ADV10_SPIN";

#[cfg(target_os = "linux")]
fn count_ouro_async_threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| std::fs::read_to_string(entry.path().join("comm")).ok())
        .filter(|comm| comm.trim() == "ouro-async")
        .count()
}

#[test]
fn adv_10_first_exec_racing_shutdown_never_leaks_ouro_async() {
    if let Ok(raw) = std::env::var(SPIN_ENV) {
        let spins: usize = raw.parse().expect("parse spin count");
        run_once(spins);
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    for spins in [0_usize, 10, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000] {
        let output = Command::new(&exe)
            .args([
                "--exact",
                "adv_10_first_exec_racing_shutdown_never_leaks_ouro_async",
                "--nocapture",
            ])
            .env(SPIN_ENV, spins.to_string())
            .output()
            .expect("spawn adv_10 child");
        assert!(
            output.status.success(),
            "adv_10 spin={spins} failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

fn run_once(spins: usize) {
    let rt = init(AppInfo {
        name: "adv_10",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let barrier = Arc::new(Barrier::new(2));
    let b = Arc::clone(&barrier);
    let racer = std::thread::spawn(move || {
        b.wait();
        exec()
    });

    barrier.wait();
    for _ in 0..spins {
        std::hint::spin_loop();
    }
    let report = rt.shutdown();
    let exec_res = racer.join().expect("racer join");

    assert!(
        matches!(exec_res, Ok(_) | Err(ExecError::ShuttingDown)),
        "unexpected exec() result: {:?}",
        exec_res.err()
    );
    assert!(
        matches!(exec().err(), Some(ExecError::ShuttingDown)),
        "exec() after shutdown must return ShuttingDown"
    );
    assert!(!report.timed_out);

    #[cfg(target_os = "linux")]
    {
        // Linux `pthread_join` can wake via `CLONE_CHILD_CLEARTID` microseconds before
        // `exit_notify()` removes `/proc/self/task/<tid>`; allow a brief 50ms reap window
        // while still failing deterministically if `ouro-async` leaked.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(50);
        while count_ouro_async_threads() > 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(
            count_ouro_async_threads(),
            0,
            "ouro-async thread leaked after shutdown (spins={spins}, exec_ok={})",
            exec_res.is_ok()
        );
    }
}
