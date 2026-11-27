//! Local AMI identifiers for documented, read-only public parameter names.
//! These are stable local aliases, not a mirror of AWS's changing AMI catalog.
use crate::Context;
use serde_json::{Value, json};

const PREFIX: &str = "/aws/service/ami-amazon-linux-latest/";
const IMAGES: &[(&str, &str)] = &[
    ("al2023-ami-kernel-default-x86_64", "ami-0a202300000000001"),
    ("al2023-ami-kernel-6.1-x86_64", "ami-0a202300000000001"),
    (
        "al2023-ami-minimal-kernel-default-x86_64",
        "ami-0a202300000000002",
    ),
    (
        "al2023-ami-minimal-kernel-6.1-x86_64",
        "ami-0a202300000000002",
    ),
    ("amzn2-ami-hvm-x86_64-gp2", "ami-0a200000000000001"),
    (
        "amzn2-ami-kernel-5.10-hvm-x86_64-gp2",
        "ami-0a200000000000002",
    ),
];

fn parameter(ctx: &Context, name: &str, image: &str) -> Value {
    json!({"Name":name,"Value":image,"Type":"String","Version":1,
        "LastModifiedDate":1795737600.0,"DataType":"text",
        "ARN":format!("arn:{}:ssm:{}::parameter{}",ctx.partition(),ctx.region,name)})
}

pub(super) fn get(ctx: &Context, name: &str) -> Option<Value> {
    let suffix = name.strip_prefix(PREFIX)?;
    IMAGES
        .iter()
        .find(|(name, _)| *name == suffix)
        .map(|(_, image)| parameter(ctx, name, image))
}

pub(super) fn list(ctx: &Context) -> Vec<Value> {
    IMAGES
        .iter()
        .map(|(name, image)| parameter(ctx, &format!("{PREFIX}{name}"), image))
        .collect()
}
