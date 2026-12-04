//! Smithy RPC v2 transport used by current AWS SDK clients.
pub use crate::rpc_cbor::{decode, respond};
use axum::http::Uri;

pub fn action(uri: &Uri) -> Option<&str> {
    uri.path()
        .strip_prefix("/service/ResourceGroupsTaggingAPI_20170126/operation/")
}
