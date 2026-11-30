//! Integration tests for Slice 2 timers (`sleep`, `interval`, `timer`, `deadline`).

use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures_core::Stream;
use ouro_runtime::{AppInfo, AppKind, exec, init};

async fn next_tick(interval: &mut ouro_runtime::Interval) -> ouro_runtime::time::Instant {
    core::future::poll_fn(|cx: &mut Context<'_>| Pin::new(&mut *interval).poll_next(cx))
        .await
        .expect("interval stream is infinite")
}

#[test]
fn timers_from_non_exec_thread_drop_cancel_rearm_and_skip() {
    let rt = init(AppInfo {
        name: "timers-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1. sleep, interval, timer, deadline all work when constructed on a non-Exec thread.
    let ex_bg = ex.clone();
    let (sleep_fut, mut interval, mut deadline) = std::thread::spawn(move || {
        let s = ex_bg.sleep(Duration::from_millis(15));
        let iv = ex_bg.interval(Duration::from_millis(25));
        let dl = ex_bg.deadline("bg-deadline");
        assert!(!dl.is_armed(), "deadline must start disarmed");
        (s, iv, dl)
    })
    .join()
    .expect("non-exec thread");

    let t0 = Instant::now();
    ex.run(sleep_fut, Duration::from_secs(2))
        .expect("sleep completes");
    assert!(
        t0.elapsed() >= Duration::from_millis(10),
        "sleep returned too early"
    );

    // 2. Dropped Timer never fires; live Timer fires once.
    let dropped_fired = Arc::new(AtomicBool::new(false));
    let dropped_flag = Arc::clone(&dropped_fired);
    let cancelled_timer = {
        let ex_t = ex.clone();
        std::thread::spawn(move || {
            ex_t.timer("cancel-me", Duration::from_millis(20), move || {
                dropped_flag.store(true, Ordering::Release);
            })
        })
        .join()
        .expect("timer thread")
    };
    drop(cancelled_timer);

    let live_count = Arc::new(AtomicUsize::new(0));
    let live_flag = Arc::clone(&live_count);
    let _live_timer = ex.timer("fire-me", Duration::from_millis(25), move || {
        live_flag.fetch_add(1, Ordering::AcqRel);
    });

    ex.run(ex.sleep(Duration::from_millis(80)), Duration::from_secs(2))
        .expect("wait for timers");
    assert!(
        !dropped_fired.load(Ordering::Acquire),
        "dropped Timer must never fire"
    );
    assert_eq!(
        live_count.load(Ordering::Acquire),
        1,
        "live Timer must fire exactly once"
    );

    // 3. Deadline: disarmed stays pending; arm/disarm; 1,000 re-arms keep 1 timer.
    assert!(!deadline.is_armed());
    deadline.arm(Duration::from_millis(20));
    assert!(deadline.is_armed());
    deadline.disarm();
    assert!(!deadline.is_armed());

    // Disarmed deadline stays pending until timeout.
    let ex_d = ex.clone();
    let res = ex.run(
        async move {
            let mut dl = ex_d.deadline("disarmed-check");
            dl.expired().await;
        },
        Duration::from_millis(30),
    );
    assert!(
        matches!(res, Err(ouro_runtime::RunError::Timeout)),
        "disarmed deadline must remain pending"
    );

    // Re-arming 1,000 times from a non-Exec thread keeps one timer and fires once at the final delay.
    let mut deadline = std::thread::spawn(move || {
        for _ in 0..999 {
            deadline.arm(Duration::from_secs(60));
        }
        deadline.arm(Duration::from_millis(25));
        assert!(deadline.is_armed());
        deadline
    })
    .join()
    .expect("rearm thread");

    let t_dl = Instant::now();
    let deadline = ex
        .run(
            async move {
                deadline.expired().await;
                deadline
            },
            Duration::from_secs(2),
        )
        .expect("re-armed deadline expires");
    assert!(
        t_dl.elapsed() >= Duration::from_millis(15),
        "re-armed deadline expired prematurely"
    );
    assert!(
        !deadline.is_armed(),
        "deadline must be disarmed after expiring"
    );

    // 4. Interval implements Stream and skips missed ticks (MissedTickBehavior::Skip).
    ex.run(
        async move {
            // Consume initial immediate tick.
            let _ = next_tick(&mut interval).await;
            // Simulate a stall spanning ~4 periods (110ms for 25ms period).
            tokio::time::sleep(Duration::from_millis(110)).await;
            // One tick is ready immediately after the stall...
            let _ = next_tick(&mut interval).await;
            // ...but missed ticks were skipped, so polling again right away must be Pending
            // (not a burst of 3+ catch-up ticks).
            let immediate_burst = core::future::poll_fn(|cx| {
                Poll::Ready(Pin::new(&mut interval).poll_next(cx).is_ready())
            })
            .await;
            assert!(
                !immediate_burst,
                "Interval with MissedTickBehavior::Skip must not burst missed ticks"
            );
        },
        Duration::from_secs(2),
    )
    .expect("interval skip check");

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
