//! Persistent bucket and object ACL configuration; general S3 authorization is separate.
use super::*;

const GROUP: &str = "http://acs.amazonaws.com/groups/";
const XSI: &str = "http://www.w3.org/2001/XMLSchema-instance";
const HEADERS: [(&str, &str); 5] = [
    ("x-amz-grant-read", "READ"),
    ("x-amz-grant-write", "WRITE"),
    ("x-amz-grant-read-acp", "READ_ACP"),
    ("x-amz-grant-write-acp", "WRITE_ACP"),
    ("x-amz-grant-full-control", "FULL_CONTROL"),
];

struct Grant {
    kind: &'static str,
    value: String,
    permission: String,
}
fn grant(kind: &str, value: &str, permission: &str) -> Result<Grant, Error> {
    if !matches!(
        permission,
        "READ" | "WRITE" | "READ_ACP" | "WRITE_ACP" | "FULL_CONTROL"
    ) {
        return Err(invalid("Invalid ACL permission"));
    }
    let kind = match kind {
        "CanonicalUser" | "id" => "CanonicalUser",
        "Group" | "uri" => "Group",
        "AmazonCustomerByEmail" | "emailAddress" => {
            return Err(Error::unsupported("ACL email grantees"));
        }
        _ => return Err(invalid("Invalid ACL grantee type")),
    };
    if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
        return Err(invalid("Invalid ACL grantee"));
    }
    if kind == "Group"
        && !matches!(
            value.strip_prefix(GROUP),
            Some("global/AllUsers" | "global/AuthenticatedUsers" | "s3/LogDelivery")
        )
    {
        return Err(invalid("Invalid ACL group URI"));
    }
    Ok(Grant {
        kind,
        value: value.into(),
        permission: permission.into(),
    })
}
fn owner_grant(owner: &str) -> Grant {
    Grant {
        kind: "CanonicalUser",
        value: owner.into(),
        permission: "FULL_CONTROL".into(),
    }
}
fn render(owner: &str, grants: &[Grant]) -> String {
    let mut body = format!(
        "<AccessControlPolicy xmlns=\"{NS}\"><Owner>{}</Owner><AccessControlList>",
        field("ID", owner)
    );
    for grant in grants {
        body.push_str(&format!(
            "<Grant><Grantee xmlns:xsi=\"{XSI}\" xsi:type=\"{}\">{}</Grantee>{}</Grant>",
            grant.kind,
            field(
                if grant.kind == "Group" { "URI" } else { "ID" },
                &grant.value
            ),
            field("Permission", &grant.permission)
        ));
    }
    body.push_str("</AccessControlList></AccessControlPolicy>");
    body
}
fn malformed() -> Error {
    s3_error(
        StatusCode::BAD_REQUEST,
        "MalformedXML",
        "Invalid access control or ownership XML",
    )
}
fn child<'a, 'input>(
    node: roxmltree::Node<'a, 'input>,
    name: &str,
) -> Result<roxmltree::Node<'a, 'input>, Error> {
    let mut found = node.children().filter(|n| n.has_tag_name(name));
    let first = found.next().ok_or_else(malformed)?;
    if found.next().is_some() {
        return Err(malformed());
    }
    Ok(first)
}
fn parse(owner: &str, body: &[u8]) -> Result<Vec<Grant>, Error> {
    let doc = xml(body)?;
    let root = doc.root_element();
    if !root.has_tag_name("AccessControlPolicy") {
        return Err(malformed());
    }
    let saved_owner = child(child(root, "Owner")?, "ID")?;
    if saved_owner.text() != Some(owner) {
        return Err(invalid("ACL owner must match the resource owner"));
    }
    let list = child(root, "AccessControlList")?;
    let mut grants = Vec::new();
    for node in list.children().filter(|n| n.is_element()) {
        if !node.has_tag_name("Grant") {
            return Err(malformed());
        }
        let grantee = child(node, "Grantee")?;
        let kind = grantee.attribute((XSI, "type")).ok_or_else(malformed)?;
        let name = match kind {
            "Group" => "URI",
            "AmazonCustomerByEmail" => "EmailAddress",
            _ => "ID",
        };
        let value = child(grantee, name)?.text().ok_or_else(malformed)?;
        let permission = child(node, "Permission")?.text().ok_or_else(malformed)?;
        grants.push(grant(kind, value, permission)?);
    }
    if grants.len() > 100 {
        return Err(invalid("ACLs allow at most 100 grants"));
    }
    Ok(grants)
}
fn resolve(owner: &str, headers: &HeaderMap, body: &[u8]) -> Result<Vec<Grant>, Error> {
    let canned = header(headers, "x-amz-acl").trim();
    let explicit = HEADERS.iter().any(|(name, _)| {
        headers
            .get_all(*name)
            .iter()
            .any(|value| !value.to_str().is_ok_and(|v| v.trim().is_empty()))
    });
    if !canned.is_empty() && explicit {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Specifying both Canned ACLs and Header Grants is not allowed",
        ));
    }
    if !body.is_empty() && (!canned.is_empty() || explicit) {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Use only one ACL representation",
        ));
    }
    if !body.is_empty() {
        return parse(owner, body);
    }
    let mut grants = vec![owner_grant(owner)];
    if !canned.is_empty() {
        let permissions: &[(&str, &str)] = match canned {
            "private" | "bucket-owner-read" | "bucket-owner-full-control" | "aws-exec-read" => &[],
            "public-read" => &[("global/AllUsers", "READ")],
            "public-read-write" => &[("global/AllUsers", "READ"), ("global/AllUsers", "WRITE")],
            "authenticated-read" => &[("global/AuthenticatedUsers", "READ")],
            "log-delivery-write" => &[("s3/LogDelivery", "WRITE"), ("s3/LogDelivery", "READ_ACP")],
            _ => return Err(invalid("Invalid canned ACL")),
        };
        for (group, permission) in permissions {
            grants.push(grant("Group", &format!("{GROUP}{group}"), permission)?);
        }
    } else {
        for (name, permission) in HEADERS {
            for value in headers.get_all(name) {
                let raw = value
                    .to_str()
                    .map_err(|_| invalid("Invalid ACL grant header"))?;
                if raw.trim().is_empty() {
                    continue;
                }
                for entry in raw.split(',') {
                    let (kind, value) = entry
                        .trim()
                        .split_once('=')
                        .ok_or_else(|| invalid("Invalid ACL grant header"))?;
                    let value = value
                        .trim()
                        .strip_prefix('"')
                        .and_then(|s| s.strip_suffix('"'))
                        .filter(|s| !s.contains('"'))
                        .ok_or_else(|| invalid("ACL grant values must be quoted"))?;
                    grants.push(grant(kind.trim(), value, permission)?);
                }
            }
        }
    }
    if grants.len() > 100 {
        return Err(invalid("ACLs allow at most 100 grants"));
    }
    Ok(grants)
}
pub(super) fn enforced(config: &Value) -> bool {
    config["ownershipControls"]
        .as_str()
        .and_then(|raw| xml(raw.as_bytes()).ok())
        .is_some_and(|doc| text(&doc, "ObjectOwnership") == Some("BucketOwnerEnforced"))
}
fn non_owner(owner: &str, grants: &[Grant]) -> bool {
    grants
        .iter()
        .any(|grant| grant.kind != "CanonicalUser" || grant.value != owner)
}
fn ownership_error() -> Error {
    s3_error(
        StatusCode::BAD_REQUEST,
        "InvalidBucketAclWithObjectOwnership",
        "BucketOwnerEnforced requires an owner-only bucket ACL",
    )
}
pub(super) fn create(owner: &str, headers: &HeaderMap, config: &mut Value) -> Result<(), Error> {
    let ownership = match header(headers, "x-amz-object-ownership") {
        "" => "BucketOwnerEnforced",
        value @ ("BucketOwnerEnforced" | "BucketOwnerPreferred" | "ObjectWriter") => value,
        _ => return Err(invalid("Invalid object ownership")),
    };
    let grants = resolve(owner, headers, &[])?;
    if ownership == "BucketOwnerEnforced"
        && (non_owner(owner, &grants) || grants.iter().any(|g| g.permission != "FULL_CONTROL"))
    {
        return Err(ownership_error());
    }
    if grants.iter().any(|g| {
        g.kind == "Group"
            && matches!(
                g.value.strip_prefix(GROUP),
                Some("global/AllUsers" | "global/AuthenticatedUsers")
            )
    }) {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "InvalidBucketAclWithBlockPublicAccessError",
            "New buckets cannot be created with public ACLs",
        ));
    }
    config["ownershipControls"] = json!(format!(
        "<OwnershipControls xmlns=\"{NS}\"><Rule>{}</Rule></OwnershipControls>",
        field("ObjectOwnership", ownership)
    ));
    config["acl"] = json!(render(owner, &grants));
    Ok(())
}
pub(super) fn get(owner: &str, config: &Value) -> Result<Response, Error> {
    let body = if enforced(config) {
        render(owner, &[owner_grant(owner)])
    } else {
        config["acl"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| render(owner, &[owner_grant(owner)]))
    };
    response(
        StatusCode::OK,
        &[("content-type", "application/xml".into())],
        body.into_bytes(),
    )
}
pub(super) fn put(
    owner: &str,
    config: &Value,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<String, Error> {
    if enforced(config) {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "AccessControlListNotSupported",
            "The bucket does not allow ACLs",
        ));
    }
    let grants = resolve(owner, headers, body)?;
    check_public(config, &grants)?;
    Ok(render(owner, &grants))
}
fn check_public(config: &Value, grants: &[Grant]) -> Result<(), Error> {
    let blocked = config["publicAccessBlock"]
        .as_str()
        .and_then(|raw| xml(raw.as_bytes()).ok())
        .is_some_and(|doc| text(&doc, "BlockPublicAcls") == Some("true"));
    if blocked
        && grants
            .iter()
            .any(|g| g.kind == "Group" && g.value != format!("{GROUP}s3/LogDelivery"))
    {
        return Err(s3_error(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "Public ACLs are blocked",
        ));
    }
    Ok(())
}

pub(super) fn ownership(owner: &str, config: &Value, body: &[u8]) -> Result<(), Error> {
    let doc = xml(body)?;
    let root = doc.root_element();
    if !root.has_tag_name("OwnershipControls") {
        return Err(malformed());
    }
    let rule = child(root, "Rule")?;
    let value = child(rule, "ObjectOwnership")?
        .text()
        .ok_or_else(malformed)?;
    if !matches!(
        value,
        "BucketOwnerEnforced" | "BucketOwnerPreferred" | "ObjectWriter"
    ) {
        return Err(malformed());
    }
    if value == "BucketOwnerEnforced"
        && let Some(raw) = config["acl"].as_str()
        && non_owner(owner, &parse(owner, raw.as_bytes())?)
    {
        return Err(ownership_error());
    }
    Ok(())
}

fn stored(owner: &str, config: &Value) -> Result<Vec<Grant>, Error> {
    config["acl"]
        .as_str()
        .map(|raw| parse(owner, raw.as_bytes()))
        .unwrap_or_else(|| Ok(vec![owner_grant(owner)]))
}
pub(super) fn has_full_control(owner: &str, config: &Value, id: &str) -> Result<bool, Error> {
    Ok(stored(owner, config)?
        .iter()
        .any(|g| g.kind == "CanonicalUser" && g.value == id && g.permission == "FULL_CONTROL"))
}
pub(super) fn can_grant(owner: &str, config: &Value, id: &str) -> Result<(), Error> {
    let grants = stored(owner, config)?;
    if grants.len() >= 100
        && !grants
            .iter()
            .any(|g| g.kind == "CanonicalUser" && g.value == id && g.permission == "FULL_CONTROL")
    {
        return Err(invalid("ACLs allow at most 100 grants"));
    }
    Ok(())
}
pub(super) fn add_full_control(owner: &str, config: &Value, id: &str) -> Result<String, Error> {
    can_grant(owner, config, id)?;
    let mut grants = stored(owner, config)?;
    if !grants
        .iter()
        .any(|g| g.kind == "CanonicalUser" && g.value == id && g.permission == "FULL_CONTROL")
    {
        grants.push(grant("CanonicalUser", id, "FULL_CONTROL")?);
    }
    Ok(render(owner, &grants))
}

pub(super) fn is_header(name: &str) -> bool {
    name == "x-amz-acl" || HEADERS.iter().any(|(key, _)| name == *key)
}

pub(super) fn upload(
    db: &Connection,
    bucket: &str,
    config: &Value,
    headers: &HeaderMap,
) -> Result<String, Error> {
    let owner: String = db.query_row(
        "SELECT account FROM s3_buckets WHERE name=?1",
        [bucket],
        |r| r.get(0),
    )?;
    let grants = resolve(&owner, headers, &[])?;
    if enforced(config)
        && (!matches!(
            header(headers, "x-amz-acl").trim(),
            "" | "private" | "bucket-owner-full-control"
        ) || non_owner(&owner, &grants)
            || grants.iter().any(|g| g.permission != "FULL_CONTROL"))
    {
        return Err(s3_error(
            StatusCode::BAD_REQUEST,
            "AccessControlListNotSupported",
            "The bucket does not allow ACLs",
        ));
    }
    check_public(config, &grants)?;
    Ok(render(&owner, &grants))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn object(
    db: &Connection,
    method: &Method,
    bucket: &str,
    key: &str,
    query: &BTreeMap<String, String>,
    headers: &HeaderMap,
    config: &Value,
    body: &[u8],
) -> Result<Response, Error> {
    if !matches!(*method, Method::GET | Method::PUT) {
        return Err(Error::unsupported("S3 object ACL method"));
    }
    if [
        "tagging",
        "restore",
        "attributes",
        "retention",
        "legal-hold",
        "uploadId",
        "uploads",
        "partNumber",
    ]
    .iter()
    .any(|name| query.contains_key(*name))
    {
        return Err(invalid(
            "Object ACL cannot be combined with another subresource",
        ));
    }
    let version = query.get("versionId").map(String::as_str);
    let object = load_object(db, bucket, key, version, false, None)?.ok_or_else(|| {
        s3_error(
            StatusCode::NOT_FOUND,
            if version.is_some() {
                "NoSuchVersion"
            } else {
                "NoSuchKey"
            },
            "The specified object does not exist",
        )
    })?;
    if object.deleted {
        let mut result = xml_response(
            if version.is_some() {
                StatusCode::METHOD_NOT_ALLOWED
            } else {
                StatusCode::NOT_FOUND
            },
            "Error",
            &field(
                "Code",
                if version.is_some() {
                    "MethodNotAllowed"
                } else {
                    "NoSuchKey"
                },
            ),
        );
        result
            .headers_mut()
            .insert("x-amz-delete-marker", "true".parse().expect("header"));
        if version.is_some() {
            result.headers_mut().insert(
                "last-modified",
                http_date(object.modified)
                    .parse()
                    .map_err(|_| invalid("Invalid modification date"))?,
            );
        }
        result.headers_mut().insert(
            "x-amz-version-id",
            object
                .version
                .parse()
                .map_err(|_| invalid("Invalid version"))?,
        );
        return Ok(result);
    }
    let owner: String = db.query_row(
        "SELECT account FROM s3_buckets WHERE name=?1",
        [bucket],
        |r| r.get(0),
    )?;
    let mut result = if method == Method::GET {
        let saved: Option<String> = db.query_row(
            "SELECT acl FROM s3_objects WHERE bucket=?1 AND key=?2 AND version=?3",
            params![bucket, key, object.version],
            |r| r.get(0),
        )?;
        let acl = if enforced(config) { None } else { saved };
        response(
            StatusCode::OK,
            &[("content-type", "application/xml".into())],
            acl.unwrap_or_else(|| render(&owner, &[owner_grant(&owner)]))
                .into_bytes(),
        )?
    } else {
        let acl = put(&owner, config, headers, body)?;
        db.execute(
            "UPDATE s3_objects SET acl=?4 WHERE bucket=?1 AND key=?2 AND version=?3",
            params![bucket, key, object.version, acl],
        )?;
        response(StatusCode::OK, &[], Vec::new())?
    };
    if config.get("versioning").is_some() || version.is_some() {
        result.headers_mut().insert(
            "x-amz-version-id",
            object
                .version
                .parse()
                .map_err(|_| invalid("Invalid version"))?,
        );
    }
    Ok(result)
}
