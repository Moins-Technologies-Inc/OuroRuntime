//! Regression reproducer for B-F5 (I6): `Job::wait_timeout(Duration::MAX)` and
//! `Coalescing::recv_timeout(Duration::MAX)` must never panic on `Instant` overflow.

use std::num::NonZeroUsize;
use std::time::Duration;

use ouro_runtime::queue::{Coalescing, Item};
use ouro_runtime::{AppInfo, AppKind, exec, init};

#[test]
fn adv_02_duration_max_does_not_overflow_instant() {
    let rt = init(AppInfo {
        name: "adv_02",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let job_out = ex
        .blocking("dur_max_job", || 55_u32)
        .wait_timeout(Duration::MAX)
        .expect("Job::wait_timeout(Duration::MAX) must succeed without panic");
    assert_eq!(job_out, 55);

    let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    let sender = std::thread::spawn(move || {
        tx.push(7, 77).expect("push");
    });
    let item = rx
        .recv_timeout(Duration::MAX)
        .expect("Coalescing::recv_timeout(Duration::MAX) must succeed without panic");
    sender.join().expect("sender join");
    assert_eq!(item, Item::Value(7, 77));

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
