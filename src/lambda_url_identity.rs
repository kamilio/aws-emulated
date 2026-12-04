//! Signature verification for Lambda Function URLs.
#[cfg(any(feature = "lambda", feature = "discovery"))]
pub(crate) mod signature;

#[cfg(any(feature = "lambda", feature = "discovery"))]
pub(crate) fn denied() -> crate::Error {
    let mut error = crate::Error::new("AccessDeniedException", "Forbidden");
    error.status = axum::http::StatusCode::FORBIDDEN;
    error
}
