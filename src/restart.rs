//! Process restart exit codes and bounded sink flushing (CORE-010 §1, acceptance 16).

use std::io::Write;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::config::RuntimeConfig;
use crate::runtime::{self, AppKind};
use crate::tls::RuntimeLogGuard;

/// Default `exit_flush_ms` when called before [`crate::init`].
const DEFAULT_EXIT_FLUSH_MS: u32 = 500;

/// Bounded wait when `runtime.exit_flush_ms == 0`.
const ZERO_FLUSH_WAIT: Duration = Duration::from_millis(10);

/// Exit code for recoverable restartable failures (`EX_TEMPFAIL`, `sysexits.h`).
const EXIT_CODE_RESTART: i32 = 75;

/// Exit code for unrecoverable configuration / hardware errors (`EX_CONFIG`, `sysexits.h`).
const EXIT_CODE_CONFIG: i32 = 78;

fn bounded_log_and_flush(reason: &'static str, code: i32, msg: &'static str) -> ! {
    let flush_ms =
        runtime::current_runtime_config().map_or(DEFAULT_EXIT_FLUSH_MS, |cfg| *cfg.exit_flush_ms());
    // Ensure we have a sane default even if RuntimeConfig defaults ever change.
    let _ = RuntimeConfig::default;

    let wait_budget = if flush_ms == 0 {
        ZERO_FLUSH_WAIT
    } else {
        Duration::from_millis(u64::from(flush_ms))
    };

    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let has_subscriber =
        tracing::dispatcher::has_been_set() || !dispatch.is::<tracing::subscriber::NoSubscriber>();

    let pair = Arc::new((Mutex::new(false), Condvar::new()));
    let pair_worker = Arc::clone(&pair);

    let spawned = thread::Builder::new()
        .name("ouro-exit-flush".to_owned())
        .spawn(move || {
            if has_subscriber {
                tracing::dispatcher::with_default(&dispatch, || {
                    if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
                        tracing::error!(reason, code, flush_ms, "{msg}");
                    }
                });
            } else {
                drop(writeln!(
                    std::io::stderr(),
                    "ouro-runtime: {msg}: reason={reason} code={code}"
                ));
            }
            drop(std::io::stderr().flush());
            #[cfg(feature = "file-sink")]
            crate::file_sink::flush_process_file_sink();
            let (lock, cv) = &*pair_worker;
            let mut done = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *done = true;
            cv.notify_all();
        });

    if spawned.is_ok() {
        let deadline = Instant::now().checked_add(wait_budget);
        let (lock, cv) = &*pair;
        let mut done = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !*done {
            let Some(dl) = deadline else {
                break;
            };
            let now = Instant::now();
            if now >= dl {
                break;
            }
            let (guard, wait_res) = cv
                .wait_timeout(done, dl.saturating_duration_since(now))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            done = guard;
            if wait_res.timed_out() {
                break;
            }
        }
    } else if runtime::current_app_kind() != Some(AppKind::Tui) {
        // Thread spawn failed under extreme OS pressure: fall back to direct stderr line unless TUI.
        drop(writeln!(
            std::io::stderr(),
            "ouro-runtime: {msg}: reason={reason} code={code}"
        ));
        drop(std::io::stderr().flush());
    }

    std::process::exit(code);
}

/// Log an error event with `reason`, flush active sinks within `runtime.exit_flush_ms`, and exit
/// with code `75` (`EX_TEMPFAIL`) so systemd restarts the unit.
///
/// Callable from any thread (including wgpu device-lost callbacks), before or after
/// [`crate::init`]. `reason` is a static category (for example `"gpu device lost"`).
///
/// ```no_run
/// ouro_runtime::exit_for_restart("gpu device lost");
/// ```
pub fn exit_for_restart(reason: &'static str) -> ! {
    bounded_log_and_flush(reason, EXIT_CODE_RESTART, "exit for restart")
}

/// Log an error event with `reason`, flush active sinks within `runtime.exit_flush_ms`, and exit
/// with code `78` (`EX_CONFIG`) to prevent a systemd restart loop.
///
/// Callable from any thread, before or after [`crate::init`].
///
/// ```no_run
/// ouro_runtime::exit_config_error("no Vulkan adapter");
/// ```
pub fn exit_config_error(reason: &'static str) -> ! {
    bounded_log_and_flush(reason, EXIT_CODE_CONFIG, "exit config error")
}
