use super::*;

pub(super) fn arn(ctx: &Context, url: &str) -> Result<String, Error> {
    let bad = || invalid("QueueUrl must identify a queue in this account and region");
    let parsed = url::Url::parse(url).map_err(|_| bad())?;
    let suffix = if ctx.partition() == "aws-cn" {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    let aws_host = format!("sqs.{}.{suffix}", ctx.region);
    let local = parsed.host_str() == Some("localhost")
        || matches!(parsed.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
        || matches!(parsed.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback());
    if !matches!(parsed.scheme(), "http" | "https")
        || (!local && (parsed.host_str() != Some(aws_host.as_str()) || parsed.port().is_some()))
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(bad());
    }
    let (_, authority_path) = url.split_once("://").ok_or_else(bad)?;
    let (_, path) = authority_path.split_once('/').ok_or_else(bad)?;
    if parsed.path().strip_prefix('/') != Some(path) {
        return Err(bad());
    }
    let (account, name) = path.split_once('/').ok_or_else(bad)?;
    let stem = name.strip_suffix(".fifo").unwrap_or(name);
    if account != ctx.account
        || account.len() != 12
        || !account.bytes().all(|byte| byte.is_ascii_digit())
        || stem.is_empty()
        || name.len() > 80
        || !stem
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(bad());
    }
    Ok(format!(
        "arn:{}:sqs:{}:{account}:{name}",
        ctx.partition(),
        ctx.region
    ))
}
