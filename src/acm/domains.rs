use super::*;

pub(super) fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let bad = || Error::new("InvalidArgsException", "Invalid domain validation pagination");
    let arn = required(input, "CertificateArn")?;
    let max = input
        .get("MaxItems")
        .map(|value| value.as_u64().filter(|n| (1..=1000).contains(n)).ok_or_else(bad))
        .transpose()?
        .unwrap_or(1000) as usize;
    let scope = json!([ctx.account, ctx.region, "ListCertificateDomainValidations", arn]);
    let after = input.get("NextToken").map(|value| {
        let bytes = URL_SAFE_NO_PAD.decode(value.as_str().ok_or_else(bad)?).map_err(|_| bad())?;
        let token: Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
        if token["scope"] != scope {
            return Err(bad());
        }
        token["after"].as_str().map(str::to_owned).ok_or_else(bad)
    }).transpose()?;
    let (doc, _, _) = load(db, ctx, arn)?;
    let rows = doc["DomainValidationOptions"].as_array().into_iter().flatten().map(|domain| {
        let mut configuration = json!({
            "ValidationMethod": domain["ValidationMethod"],
            "ValidationStatus": domain["ValidationStatus"]
        });
        match domain["ValidationMethod"].as_str() {
            Some("DNS") => configuration["ValidationChallenge"] = json!({
                "DnsValidationChallenge": {"ResourceRecord": domain["ResourceRecord"]}
            }),
            Some("EMAIL") => configuration["ValidationChallenge"] = json!({
                "EmailValidationChallenge": {
                    "ValidationEmails": domain["ValidationEmails"],
                    "ValidationDomain": domain["ValidationDomain"]
                }
            }),
            _ => {}
        }
        json!({"DomainName": domain["DomainName"], "ActiveValidationConfiguration": configuration})
    }).collect::<Vec<_>>();
    let start = match after {
        Some(after) => rows.iter().position(|row| row["DomainName"] == after).ok_or_else(bad)? + 1,
        None => 0,
    };
    let end = (start + max).min(rows.len());
    let mut result = json!({"DomainValidationSummaryList": rows[start..end]});
    if end < rows.len() {
        result["NextToken"] = json!(URL_SAFE_NO_PAD.encode(
            json!({"scope": scope, "after": rows[end - 1]["DomainName"]}).to_string()
        ));
    }
    Ok(result)
}
