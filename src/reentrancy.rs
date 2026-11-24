//! Reentrancy rule R10 (`on_async_worker`) and future poll wrapper with debug slow-poll watchdog.

/// Whether the current thread is an async worker (scheduler thread or inside an
/// `Exec::async_spawn` / `Exec::block_on_local` poll, ruling R10).
///
/// ```
/// assert!(!ouro_runtime::on_async_worker());
/// ```
#[must_use]
pub fn on_async_worker() -> bool {
    // RED stub
    false
}
