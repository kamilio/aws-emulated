//! Signature verification and current policy inputs for Lambda Function URLs.
#[cfg(any(feature = "lambda", feature = "iam"))]
mod policies;
#[cfg(any(feature = "lambda", feature = "discovery"))]
pub(crate) mod signature;
#[cfg(all(feature = "lambda", feature = "discovery"))]
pub(crate) use policies::policies_discovered;
#[cfg(any(feature = "lambda", feature = "iam"))]
pub(crate) use policies::snapshot;

#[cfg(any(feature = "lambda", feature = "discovery"))]
pub(crate) fn denied() -> crate::Error {
    let mut error = crate::Error::new("AccessDeniedException", "Forbidden");
    error.status = axum::http::StatusCode::FORBIDDEN;
    error
}
