use super::*;
use std::io::{Cursor, Write};

pub(super) fn generate(
    store: &Store,
    ctx: &Context,
    uri: &Uri,
    aid: &str,
    stage: &str,
    kind: &str,
) -> Result<Response, Error> {
    let stage = decode(stage)?;
    let snapshot: Value = {
        let db = store.lock()?;
        api(&db, ctx, aid)?;
        let stage = resource(&db, aid, "stages", &stage)?;
        let raw: String = db.query_row(
            "SELECT snapshot FROM rest_gateway_resources WHERE api=?1 AND kind='deployments' AND id=?2",
            params![aid,required(&stage,"deploymentId")?],|r|r.get(0)
        ).optional()?.ok_or_else(missing)?;
        serde_json::from_str(&raw)?
    };
    let kind = decode(kind)?;
    let info = sdk_types::get(&kind)?;
    if kind != "javascript" {
        let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .collect::<std::collections::BTreeMap<_, _>>();
        for field in info["configurationProperties"]
            .as_array()
            .expect("properties")
        {
            let name = required(field, "name")?;
            if field["required"] == true && query.get(name).is_none_or(|v| v.is_empty()) {
                return Err(invalid(format!("Missing SDK parameter {name}")));
            }
        }
        return Err(Error::unsupported(&format!("{kind} SDK generation")));
    }

    // Only public method parameters belong in the client, never the integration configuration.
    let mut methods = Vec::new();
    for node in snapshot["resources"].as_array().into_iter().flatten() {
        for (verb, method) in node["resourceMethods"].as_object().into_iter().flatten() {
            if verb != "ANY" {
                methods.push(json!([node["path"], verb, method["requestParameters"]]));
            }
        }
    }
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    if !methods.is_empty() {
        zip.start_file(
            "apiGateway-js-sdk/package.json",
            zip::write::SimpleFileOptions::default(),
        )
        .map_err(|e| Error::internal(e.to_string()))?;
        zip.write_all(br#"{"type":"commonjs"}"#)
            .map_err(|e| Error::internal(e.to_string()))?;
        zip.start_file(
            "apiGateway-js-sdk/apigClient.js",
            zip::write::SimpleFileOptions::default(),
        )
        .map_err(|e| Error::internal(e.to_string()))?;
        let endpoint = format!("{}/_aws/apigateway-rest/{aid}/{stage}", ctx.endpoint);
        write!(
            zip,
            "var apigClientFactory = ({})({}, {});\n",
            include_str!("sdk.js"),
            json!(endpoint),
            json!(methods)
        )
        .map_err(|e| Error::internal(e.to_string()))?;
        zip.write_all(
            b"if (typeof module !== 'undefined') module.exports = { apigClientFactory };\n",
        )
        .map_err(|e| Error::internal(e.to_string()))?;
    } else {
        zip.add_directory(
            "apiGateway-js-sdk/",
            zip::write::SimpleFileOptions::default(),
        )
        .map_err(|e| Error::internal(e.to_string()))?;
    }
    let data = zip
        .finish()
        .map_err(|e| Error::internal(e.to_string()))?
        .into_inner();
    Ok((
        [
            ("content-type", "application/zip"),
            (
                "content-disposition",
                "attachment; filename=\"apiGateway-js-sdk.zip\"",
            ),
        ],
        data,
    )
        .into_response())
}
