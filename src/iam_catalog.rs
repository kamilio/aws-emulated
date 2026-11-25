use serde_json::Value;
use std::{collections::BTreeMap, sync::OnceLock};

pub(crate) fn catalog() -> &'static BTreeMap<String, Value> {
    static CATALOG: OnceLock<BTreeMap<String, Value>> = OnceLock::new();
    CATALOG.get_or_init(|| {
        serde_json::from_str(include_str!("iam/managed-policies.json"))
            .expect("bundled policy catalog")
    })
}
