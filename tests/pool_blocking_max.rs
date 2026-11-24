//! Integration test for `runtime.blocking_max` pool cap (kills R02; CORE-010 acc. 6).

use std::sync::atomic::{AtomicUsize, Ordering};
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
fn pool_thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .filter_map(|e| e.ok())
        .filter_map(|e| std::fs::read_to_string(e.path().join("comm")).ok())
        .filter(|c| c.trim().starts_with("ouro-rt-"))
        .count()
}

#[test]
fn blocking_pool_respects_configured_blocking_max() {
    let rt = init(AppInfo {
        name: "bmax_test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let cfg: RuntimeConfig = toml_edit::de::from_str("blocking_max = 4\n").expect("parse cfg");
    rt.apply(&LogConfig::default(), &cfg).expect("apply");

    let ex = exec().expect("exec");
    let gate = Gate::new();
    let entered = Arc::new(AtomicUsize::new(0));
    let cap_reached = Gate::new();

    let jobs: Vec<_> = (0..16)
        .map(|_| {
            let g = Arc::clone(&gate);
            let e = Arc::clone(&entered);
            let cr = Arc::clone(&cap_reached);
            ex.blocking("sat", move || {
                if e.fetch_add(1, Ordering::SeqCst) + 1 >= 5 {
                    cr.open();
                }
                let _ = g.wait(Duration::from_secs(5));
            })
        })
        .collect();

    // Wait until all 5 slots (blocking_max=4 + 1 cpu ceiling) are saturated.
    assert!(cap_reached.wait(Duration::from_secs(2)));
    // Give any misconfigured unbounded pool a brief window to overshoot.
    std::thread::sleep(Duration::from_millis(30));

    let concurrent = entered.load(Ordering::SeqCst);
    assert!(
        concurrent <= 5,
        "blocking_max=4 (+1 cpu) must cap concurrent blocking jobs at 5, observed {concurrent}"
    );
    #[cfg(target_os = "linux")]
    {
        let threads = pool_thread_count();
        assert!(
            threads <= 5,
            "blocking_max=4 (+1 cpu) must cap ouro-rt-* pool threads at 5, observed {threads}"
        );
    }

    gate.open();
    for job in jobs {
        job.wait().expect("blocking job wait");
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
