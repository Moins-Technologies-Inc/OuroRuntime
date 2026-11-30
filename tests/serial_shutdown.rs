//! Verify `Serial::try_send` returns `SendError::Gone` after `Runtime::shutdown`.

use core::num::NonZeroUsize;

use ouro_runtime::{AppInfo, AppKind, SendError, exec, init};

#[test]
fn serial_try_send_returns_gone_after_shutdown() {
    let rt = init(AppInfo {
        name: "serial-shutdown-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let serial = ex.serial(
        "post-shutdown",
        NonZeroUsize::new(4).unwrap(),
        (),
        |(), batch: &mut ouro_runtime::Batch<'_, u32>| {
            let _ = batch.drain().count();
        },
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);

    assert_eq!(serial.try_send(7), Err(SendError::Gone(7)));
}
