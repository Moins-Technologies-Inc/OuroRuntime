//! Opt-in `#[ignore]` probes for acceptance 6 (64 blocking jobs scale-to-zero) and
//! acceptance 8 (30 s zero-wakeup idle probe <= 1 voluntary context switch/s).

#[cfg(target_os = "linux")]
mod probes {
    use std::fs;
    use std::num::NonZeroUsize;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::{Duration, Instant};

    use ouro_runtime::{AppInfo, AppKind, Batch, Interest, LogConfig, RuntimeConfig, exec, init};

    fn thread_count() -> usize {
        fs::read_dir("/proc/self/task")
            .expect("read /proc/self/task")
            .count()
    }

    fn total_voluntary_ctxt_switches() -> u64 {
        let mut total = 0u64;
        for entry in fs::read_dir("/proc/self/task").expect("read /proc/self/task") {
            let tid_path = entry.expect("tid entry").path().join("status");
            if let Ok(status) = fs::read_to_string(&tid_path) {
                for line in status.lines() {
                    if let Some(rest) = line.strip_prefix("voluntary_ctxt_switches:")
                        && let Ok(val) = rest.trim().parse::<u64>()
                    {
                        total = total.saturating_add(val);
                    }
                }
            }
        }
        total
    }

    #[test]
    #[ignore = "acceptance 6 scale-to-zero probe (run on quiet host)"]
    fn scale_to_zero_64_blocking_jobs() {
        let rt = init(AppInfo {
            name: "s4-scale-64",
            version: "0.1.0",
            kind: AppKind::Test,
        })
        .expect("init");

        let log_cfg = LogConfig::default();
        let mut rt_cfg = RuntimeConfig::default();
        rt_cfg.set_blocking_max(64);
        rt_cfg.set_keepalive_ms(200);
        rt.apply(&log_cfg, &rt_cfg).expect("apply");

        let ex = exec().expect("exec");
        let idle_threads = thread_count();
        assert!(
            idle_threads <= 3,
            "expected main + ouro-async (+ optional libtest harness thread) at idle, got {idle_threads}"
        );

        let n = 64usize;
        let barrier = Arc::new(Barrier::new(n + 1));
        let mut jobs = Vec::with_capacity(n);
        for _ in 0..n {
            let b = Arc::clone(&barrier);
            jobs.push(ex.blocking("scale64", move || {
                b.wait();
            }));
        }
        barrier.wait();
        for j in jobs {
            j.wait().expect("job wait");
        }

        // Wait keepalive_ms + 500 ms per acceptance 6.
        let deadline = Instant::now() + Duration::from_millis(200 + 500);
        while thread_count() > idle_threads && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(25));
        }
        assert_eq!(
            thread_count(),
            idle_threads,
            "thread count did not return to idle ({idle_threads}) after keepalive_ms + 500ms"
        );

        let report = rt.shutdown();
        assert!(!report.timed_out);
        assert_eq!(report.live_jobs, 0);
    }

    #[test]
    #[ignore = "acceptance 8 30s zero-wakeup idle probe (run on quiet host)"]
    fn zero_wakeup_idle_30s_probe() {
        let rt = init(AppInfo {
            name: "s4-idle-30s",
            version: "0.1.0",
            kind: AppKind::Test,
        })
        .expect("init");

        let log_cfg = LogConfig::default();
        let mut rt_cfg = RuntimeConfig::default();
        rt_cfg.set_keepalive_ms(100);
        rt.apply(&log_cfg, &rt_cfg).expect("apply");

        let ex = exec().expect("exec");

        // Keep an idle FdWatch on a pipe
        let (read_fd, _write_fd) = rustix::pipe::pipe().expect("pipe");
        let flags = rustix::fs::fcntl_getfl(&read_fd).expect("getfl");
        rustix::fs::fcntl_setfl(&read_fd, flags | rustix::fs::OFlags::NONBLOCK).expect("nonblock");
        let _watch = ex
            .watch_fd("idle-pipe", read_fd, Interest::READABLE)
            .expect("watch_fd");

        // Keep an idle Serial queue
        let _serial = ex.serial(
            "idle-serial",
            NonZeroUsize::new(8).expect("nonzero"),
            (),
            |_state, _batch: &mut Batch<'_, u32>| {},
        );

        // Create 100 disarmed Deadlines (acceptance 18)
        let mut deadlines = Vec::with_capacity(100);
        for _ in 0..100 {
            let mut d = ex.deadline("idle-dl");
            d.arm(Duration::from_secs(60));
            d.disarm();
            deadlines.push(d);
        }

        // Wait past keepalive_ms so any transient pool thread exits
        thread::sleep(Duration::from_millis(350));

        let before = total_voluntary_ctxt_switches();
        let start = Instant::now();
        thread::sleep(Duration::from_secs(30));
        let elapsed_s = start.elapsed().as_secs_f64();
        let after = total_voluntary_ctxt_switches();
        let delta = after.saturating_sub(before);
        let rate = (delta as f64) / elapsed_s;

        assert!(
            rate <= 1.0,
            "idle voluntary context switches/s = {rate:.3} (delta={delta} over {elapsed_s:.2}s, limit <= 1.0/s)"
        );

        drop(deadlines);
        let report = rt.shutdown();
        assert!(!report.timed_out);
        assert_eq!(report.live_jobs, 0);
    }
}
