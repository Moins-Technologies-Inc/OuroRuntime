//! Regression reproducer for B-F3 (I5): `Exec::run` racing `Runtime::shutdown` must never
//! leak `tasks_live` when spawned tasks are cancelled before first poll.

use std::process::Command;
use std::sync::{Arc, Barrier};
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, RunError, exec, init};

const WORKER_ENV: &str = "OURO_ADV09_WORKER";

#[test]
fn adv_09_exec_run_shutdown_race_never_leaks_tasks_live() {
    if std::env::var_os(WORKER_ENV).is_some() {
        run_once();
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    for round in 0..10_u32 {
        let output = Command::new(&exe)
            .args([
                "--exact",
                "adv_09_exec_run_shutdown_race_never_leaks_tasks_live",
                "--nocapture",
            ])
            .env(WORKER_ENV, "1")
            .output()
            .expect("spawn adv_09 child");
        assert!(
            output.status.success(),
            "adv_09 round {round} failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

fn run_once() {
    let rt = init(AppInfo {
        name: "adv_09",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let workers = 24_usize;
    let barrier = Arc::new(Barrier::new(workers + 1));
    let mut handles = Vec::with_capacity(workers);

    for _ in 0..workers {
        let b = Arc::clone(&barrier);
        let ex_c = ex.clone();
        handles.push(std::thread::spawn(move || {
            b.wait();
            ex_c.run(std::future::pending::<()>(), Duration::from_secs(5))
        }));
    }

    barrier.wait();
    let report = rt.shutdown();

    for h in handles {
        let res = h.join().expect("worker join");
        assert!(
            matches!(res, Err(RunError::ShuttingDown | RunError::Cancelled)),
            "expected ShuttingDown or Cancelled during shutdown race, got {res:?}"
        );
    }

    assert_eq!(
        report.live_jobs, 0,
        "tasks_live leaked across Exec::run vs shutdown race: {report:?}"
    );
}
