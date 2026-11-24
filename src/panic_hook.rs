//! Process panic hook with 3-state reentrancy guard (CORE-010 acceptance 4; B-F11).

use std::cell::Cell;

thread_local! {
    // 3-state reentrancy guard (B-F11): 0 = normal, 1 = inside tracing emit, >= 2 = inside prev hook.
    static PANIC_HOOK_DEPTH: Cell<u8> = const { Cell::new(0) };
}

struct PanicHookDepthGuard(u8);

impl Drop for PanicHookDepthGuard {
    fn drop(&mut self) {
        PANIC_HOOK_DEPTH.set(self.0);
    }
}

fn run_panic_hook_guarded(emit_tracing: impl FnOnce(), call_prev: impl FnOnce()) {
    let depth = PANIC_HOOK_DEPTH.get();
    if depth >= 2 {
        return;
    }
    let _guard = PanicHookDepthGuard(depth);
    if depth == 1 {
        PANIC_HOOK_DEPTH.set(2);
        call_prev();
        return;
    }
    PANIC_HOOK_DEPTH.set(1);
    emit_tracing();
    PANIC_HOOK_DEPTH.set(2);
    call_prev();
}

pub(crate) fn install_panic_hook() {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        run_panic_hook_guarded(
            || {
                let current = std::thread::current();
                let thread = current.name().unwrap_or("<unnamed>");
                let location = info.location().map_or_else(
                    || "<unknown>".to_owned(),
                    |loc| format!("{}:{}:{}", loc.file(), loc.line(), loc.column()),
                );
                let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
                    *s
                } else if let Some(s) = info.payload().downcast_ref::<String>() {
                    s.as_str()
                } else {
                    "<non-string panic payload>"
                };
                tracing::error!(
                    target: "panic",
                    thread = %thread,
                    location = %location,
                    payload = %payload,
                    "panic captured"
                );
            },
            || prev(info),
        );
    }));
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::{PANIC_HOOK_DEPTH, run_panic_hook_guarded};

    /// Kills R22 and verifies the 3-state B-F11 guard: re-entering from `emit_tracing`
    /// skips tracing and calls `prev`, and re-entering from `prev` terminates immediately.
    #[test]
    fn panic_hook_depth_guard_stops_tracing_and_prev_recursion() {
        let emit_calls = Cell::new(0_u32);
        let prev_calls = Cell::new(0_u32);

        run_panic_hook_guarded(
            || {
                let n = emit_calls.get() + 1;
                emit_calls.set(n);
                if n < 4 {
                    // Simulate re-entry while inside tracing emission (depth == 1).
                    run_panic_hook_guarded(
                        || {
                            emit_calls.set(emit_calls.get() + 1);
                        },
                        || {
                            prev_calls.set(prev_calls.get() + 1);
                            // Simulate re-entry while inside prev hook (depth == 2).
                            run_panic_hook_guarded(
                                || {
                                    emit_calls.set(emit_calls.get() + 1);
                                },
                                || {
                                    prev_calls.set(prev_calls.get() + 1);
                                },
                            );
                        },
                    );
                }
            },
            || {
                prev_calls.set(prev_calls.get() + 1);
            },
        );

        assert_eq!(emit_calls.get(), 1, "tracing emit must not recurse");
        assert_eq!(
            prev_calls.get(),
            2,
            "prev must run once on depth=1 re-entry and once on outer exit, never recursing at depth>=2"
        );
        assert_eq!(PANIC_HOOK_DEPTH.get(), 0, "depth must restore to 0");
    }
}
