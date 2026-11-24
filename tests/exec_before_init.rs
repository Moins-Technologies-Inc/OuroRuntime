//! Verify `exec()` before `init()` fails with `ExecError::NotInitialised`
//! and converts into `std::io::Error` (CORE-010 section 1 & 5).

use std::io;

use ouro_runtime::{ExecError, exec};

#[test]
fn exec_before_init_returns_not_initialised_and_converts_to_io_error() {
    let err = exec().err().expect("exec() before init() must fail");
    assert!(
        matches!(err, ExecError::NotInitialised { .. }),
        "expected NotInitialised, got {err:?}"
    );
    let io_err: io::Error = err.into();
    assert_eq!(io_err.kind(), io::ErrorKind::NotConnected);
}
