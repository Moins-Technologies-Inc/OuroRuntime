//! Round 1 m3 watchdog test: Runtime::shutdown() called inside Serial::on_batch
//! must complete within <= 5 s without deadlocking.

use core::num::NonZeroUsize;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, exec, init};

#[test]
fn m3_runtime_shutdown_inside_serial_on_batch_does_not_deadlock() {
    let rt = init(AppInfo {
        name: "r1-m3-shut-serial",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let (tx, rx) = mpsc::channel();
    let serial = ex.serial(
        "shut-in-batch",
        NonZeroUsize::MIN,
        Some(rt),
        move |rt_opt, batch: &mut ouro_runtime::Batch<'_, ()>| {
            let _ = batch.drain().count();
            if let Some(rt) = rt_opt.take() {
                let report = rt.shutdown();
                tx.send(report).expect("send report");
            }
        },
    );

    let t0 = Instant::now();
    serial.try_send(()).expect("send trigger");
    let report = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("Runtime::shutdown inside Serial::on_batch must not deadlock (<= 5s)");
    assert!(t0.elapsed() <= Duration::from_secs(5));
    assert!(report.timed_out);
    assert!(report.live_jobs >= 1);
    drop(serial);
}
