//! Type-level redaction for sensitive values.

use core::fmt;

/// Wrapper whose [`fmt::Debug`] and [`fmt::Display`] implementations always print `"<redacted>"`.
///
/// ```
/// use ouro_runtime::Redacted;
///
/// let token = Redacted("secret-value");
/// assert_eq!(format!("{token}"), "<redacted>");
/// assert_eq!(format!("{token:?}"), "<redacted>");
/// ```
pub struct Redacted<T>(pub T);

impl<T> fmt::Debug for Redacted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

impl<T> fmt::Display for Redacted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}
