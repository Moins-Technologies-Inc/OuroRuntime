//! Type-level redaction wrapper (CORE-010 section 6).

use std::fmt;

/// Wrapper whose [`fmt::Debug`] and [`fmt::Display`] always print `"<redacted>"`.
///
/// Implements no other traits so sensitive values cannot accidentally leak into
/// logs or formatted errors.
///
/// ```
/// let secret = ouro_runtime::Redacted("top-secret");
/// assert_eq!(format!("{secret}"), "<redacted>");
/// assert_eq!(format!("{secret:?}"), "<redacted>");
/// ```
pub struct Redacted<T>(pub T);

impl<T> fmt::Debug for Redacted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // RED stub: intentionally does not redact yet.
        let _ = &self.0;
        f.write_str("<unimplemented>")
    }
}

impl<T> fmt::Display for Redacted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // RED stub: intentionally does not redact yet.
        let _ = &self.0;
        f.write_str("<unimplemented>")
    }
}
