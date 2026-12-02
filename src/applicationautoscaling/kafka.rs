use super::*;

pub(super) const DIMENSION: &str = "kafka:broker-storage:VolumeSize";
pub(super) const PRINCIPAL: &str = "kafka.application-autoscaling.amazonaws.com";
pub(super) const ROLE: &str = "AWSServiceRoleForApplicationAutoScaling_KafkaCluster";

pub(super) fn name(resource: &str) -> Result<&str, Error> {
    let invalid = || invalid("ResourceId must be an MSK cluster ARN");
    let fields: Vec<_> = resource.splitn(6, ':').collect();
    if fields.len() != 6
        || fields[0] != "arn"
        || !["aws", "aws-cn", "aws-us-gov"].contains(&fields[1])
        || fields[2] != "kafka"
        || fields[3].is_empty()
        || fields[4].len() != 12
        || !fields[4].bytes().all(|c| c.is_ascii_digit())
    {
        return Err(invalid());
    }
    let parts: Vec<_> = fields[5].split('/').collect();
    if parts.len() != 3
        || parts[0] != "cluster"
        || parts[1].is_empty()
        || parts[1].len() > 64
        || !parts[1]
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
        || parts[2].is_empty()
        || !parts[2]
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-')
    {
        return Err(invalid());
    }
    Ok(parts[1])
}

pub(super) fn capacity(db: &Connection, ctx: &Context, resource: &str) -> Result<u64, Error> {
    if let Some(view) = super::capacity::observation(db, ctx, resource)? {
        return view["VolumeSize"]
            .as_u64()
            .ok_or_else(|| Error::internal("Invalid MSK capacity"));
    }
    local_capacity(db, ctx, resource)
}

pub(super) fn last_expansion(
    db: &Connection,
    ctx: &Context,
    resource: &str,
) -> Result<Option<f64>, Error> {
    if let Some(view) = super::capacity::observation(db, ctx, resource)? {
        return Ok(view["LastExpansion"].as_f64());
    }
    #[cfg(feature = "msk")]
    {
        crate::msk_storage::last_expansion(db, ctx, resource)
    }
    #[cfg(not(feature = "msk"))]
    {
        Err(Error::unsupported("Kafka scaling requires an MSK endpoint"))
    }
}

pub(super) fn resize(
    db: &Connection,
    ctx: &Context,
    resource: &str,
    size: u64,
    cause: &str,
    cooldown: f64,
) -> Result<(), Error> {
    if super::capacity::scale(db, ctx, resource, size, cause, cooldown)? {
        return Ok(());
    }
    local_resize(db, ctx, resource, size, cause)
}

#[cfg(feature = "msk")]
fn local_capacity(db: &Connection, ctx: &Context, resource: &str) -> Result<u64, Error> {
    let cluster = crate::msk_storage::cluster(db, ctx, resource).map_err(|error| {
        if error.status.is_server_error() {
            error
        } else {
            invalid("MSK cluster does not exist in this account and region")
        }
    })?;
    if cluster["clusterType"] == "SERVERLESS" || cluster["state"] != "ACTIVE" {
        return Err(invalid(
            "MSK scaling requires an active provisioned cluster",
        ));
    }
    crate::msk_storage::volume(&cluster)
}
#[cfg(not(feature = "msk"))]
fn local_capacity(_db: &Connection, _ctx: &Context, _resource: &str) -> Result<u64, Error> {
    Err(Error::unsupported("Kafka scaling requires the MSK module"))
}

#[cfg(feature = "msk")]
fn local_resize(
    db: &Connection,
    ctx: &Context,
    resource: &str,
    size: u64,
    cause: &str,
) -> Result<(), Error> {
    let cluster = crate::msk_storage::cluster(db, ctx, resource)?;
    crate::msk_storage::update(
        db,
        ctx,
        "UpdateBrokerStorage",
        &json!({"clusterArn":resource,"currentVersion":cluster["currentVersion"],
        "targetBrokerEBSVolumeInfo":[{"kafkaBrokerNodeId":"All","volumeSizeGB":size}]}),
    )?;
    activity(
        db,
        ctx,
        resource,
        json!({"Description":format!("Setting broker storage to {size} GiB."),"Cause":cause,"StatusCode":"Successful","StatusMessage":"MSK broker storage updated"}),
    ).map(|_| ())
}
#[cfg(not(feature = "msk"))]
fn local_resize(
    _db: &Connection,
    _ctx: &Context,
    _resource: &str,
    _size: u64,
    _cause: &str,
) -> Result<(), Error> {
    Err(Error::unsupported("Kafka scaling requires the MSK module"))
}
