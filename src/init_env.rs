//! Environment variable parsing and panic-hook installation for [`crate::init`].

use tracing_subscriber::filter::Targets;

use crate::config::RuntimeConfig;
use crate::logging::parse_filter_str;
use crate::runtime::AppKind;
use crate::tls::{PanicHookGuard, RuntimeLogGuard};

/// Environment overrides and deferred diagnostics captured once during [`crate::init`].
pub(crate) struct InitEnv {
    pub(crate) env_overrides: Vec<&'static str>,
    pub(crate) env_filter: Option<Targets>,
    pub(crate) env_multicore: Option<bool>,
    pub(crate) env_sinks: Option<String>,
    pub(crate) test_log_env: bool,
    pub(crate) bad_ouro_log: Option<(String, String)>,
    pub(crate) bad_ouro_log_sinks: Option<String>,
    pub(crate) bad_ouro_multicore: Option<String>,
    pub(crate) ignored_sys_daemon_env: Vec<String>,
}

/// Read `OURO_*` environment variables once at `init` (ignored for `SystemDaemon`).
pub(crate) fn read_init_env(kind: AppKind, rt_cfg: &mut RuntimeConfig) -> InitEnv {
    let mut env_overrides: Vec<&'static str> = Vec::new();
    let mut env_filter: Option<Targets> = None;
    let mut env_multicore: Option<bool> = None;
    let mut env_sinks: Option<String> = None;
    let mut test_log_env = false;
    let mut bad_ouro_log: Option<(String, String)> = None;
    let mut bad_ouro_log_sinks: Option<String> = None;
    let mut bad_ouro_multicore: Option<String> = None;
    let mut ignored_sys_daemon_env: Vec<String> = Vec::new();

    if kind == AppKind::SystemDaemon {
        for (k, _) in std::env::vars_os() {
            if let Some(name) = k.to_str()
                && name.starts_with("OURO_")
            {
                ignored_sys_daemon_env.push(name.to_owned());
            }
        }
        ignored_sys_daemon_env.sort();
    } else {
        if let Ok(val) = std::env::var("OURO_LOG") {
            match parse_filter_str(&val) {
                Ok(parsed) => {
                    env_filter = Some(parsed);
                    env_overrides.push("OURO_LOG");
                }
                Err(err) => {
                    bad_ouro_log = Some((val, err.to_string()));
                }
            }
        }
        if let Ok(val) = std::env::var("OURO_LOG_SINKS") {
            if crate::logging::parse_env_sinks(&val).is_some() {
                env_sinks = Some(val);
                env_overrides.push("OURO_LOG_SINKS");
            } else {
                bad_ouro_log_sinks = Some(val);
            }
        }
        if let Ok(val) = std::env::var("OURO_MULTICORE") {
            if val == "1" {
                rt_cfg.set_multicore(true);
                env_multicore = Some(true);
                env_overrides.push("OURO_MULTICORE");
            } else if val == "0" {
                rt_cfg.set_multicore(false);
                env_multicore = Some(false);
                env_overrides.push("OURO_MULTICORE");
            } else {
                bad_ouro_multicore = Some(val);
            }
        }
        if std::env::var("OURO_TEST_LOG").is_ok_and(|v| v == "1") {
            test_log_env = true;
        }
    }

    InitEnv {
        env_overrides,
        env_filter,
        env_multicore,
        env_sinks,
        test_log_env,
        bad_ouro_log,
        bad_ouro_log_sinks,
        bad_ouro_multicore,
        ignored_sys_daemon_env,
    }
}

/// Install the process-wide panic hook that logs one `error` event (target `"panic"`) per panic.
pub(crate) fn install_panic_hook() {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if let Some(_guard) = PanicHookGuard::try_enter()
            && let Some(_log_guard) = RuntimeLogGuard::try_enter()
        {
            let thread = std::thread::current();
            let thread_name = thread.name().unwrap_or("<unnamed>");
            let location = info
                .location()
                .map_or_else(|| "<unknown>".to_owned(), ToString::to_string);
            let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
                (*s).to_owned()
            } else if let Some(s) = info.payload().downcast_ref::<String>() {
                s.clone()
            } else {
                "<non-string panic payload>".to_owned()
            };
            drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || {
                    tracing::error!(
                        target: "panic",
                        thread = thread_name,
                        location = %location,
                        payload = %payload,
                        "panic captured"
                    );
                },
            )));
        }
        prev(info);
    }));
}
