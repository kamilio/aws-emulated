//! S3 Inventory manifest JSON references headerless, compressed CSV parts.
use super::*;

pub(super) fn read(
    db: &Connection,
    ctx: &Context,
    bucket: &str,
    bytes: &[u8],
    limit: usize,
) -> Result<(Value, Value), Error> {
    let decoded = compression::decode(bytes)?;
    let manifest: Value = serde_json::from_slice(decoded.as_ref())
        .map_err(|error| failed(format!("Invalid S3 Inventory manifest: {error}")))?;
    if manifest["fileFormat"] != "CSV" {
        return Err(failed(
            "S3 Inventory ItemReader requires CSV inventory files",
        ));
    }
    if let Some(destination) = manifest.get("destinationBucket") {
        let expected = format!("arn:{}:s3:::{bucket}", ctx.partition());
        if destination.as_str() != Some(&expected) {
            return Err(failed(
                "Inventory destinationBucket does not match the manifest bucket",
            ));
        }
    }
    let schema = manifest["fileSchema"]
        .as_str()
        .ok_or_else(|| failed("S3 Inventory manifest requires fileSchema"))?;
    let names = headers(&json!(schema.split(',').map(str::trim).collect::<Vec<_>>()))?;
    let files = manifest["files"]
        .as_array()
        .ok_or_else(|| failed("S3 Inventory manifest requires a files array"))?;
    if files.len() > MAX_LOCAL_ITEMS {
        return Err(failed(
            "Local S3 Inventory manifest is limited to 100000 files",
        ));
    }
    let config = json!({"InputType":"CSV", "CSVHeaderLocation":"GIVEN", "CSVHeaders":names});
    read_files(
        db,
        ctx,
        files.iter().map(|file| {
            file["key"]
                .as_str()
                .filter(|key| !key.is_empty())
                .map(|key| (bucket, key))
                .ok_or_else(|| failed("S3 Inventory file requires a key"))
        }),
        &config,
        limit,
        decoded.len(),
    )
}
