//! Managed default-bus rules owned by independent EventBridge V2 sources.
use super::*;

pub(super) fn protected(rule: &Value, force: bool) -> Result<(), Error> {
    if rule["ManagedBy"].is_string() && !force {
        return Err(Error::new(
            "ManagedRuleException",
            "This rule is managed by an AWS service and cannot be modified.",
        ));
    }
    Ok(())
}
// A queued snapshot must not authorize a rule that was deleted or replaced.
pub(super) fn accepts_delivery(
    db: &Connection,
    ctx: &Context,
    target: &Value,
) -> Result<bool, Error> {
    let binding = &target["_V2"];
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM eventbridge_v2_rules b JOIN eventbridge_rules r
         ON r.account=b.account AND r.region=b.region AND r.bus='default' AND r.name=b.name
         WHERE b.account=?1 AND b.region=?2 AND b.source=?3 AND b.owner=?4
         AND json_extract(r.document,'$.Arn')=?5 AND json_extract(r.document,'$.ManagedBy')=?6
         AND json_extract(b.receipt,'$.EventBusArn')=?7 AND json_extract(b.receipt,'$.Deleted')=0)",
        params![
            ctx.account,
            ctx.region,
            required(binding, "SourceArn")?,
            required(binding, "Owner")?,
            required(binding, "RuleArn")?,
            format!(
                "events.{}",
                if ctx.partition() == "aws-cn" {
                    "amazonaws.com.cn"
                } else {
                    "amazonaws.com"
                }
            ),
            required(target, "Arn")?
        ],
        |r| r.get(0),
    )?)
}
/// Private service coordination: revisions and deletion receipts prevent stale
/// provisioning requests from recreating a source's released forwarding rule.
#[doc(hidden)]
pub fn put_v2_rule(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let mut db = store.lock()?;
    let tx = db.transaction()?;
    let output = put(&tx, ctx, input)?;
    tx.commit()?;
    Ok(output)
}
pub(crate) fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let source = required(input, "SourceArn")?;
    let prefix = arn(ctx, "event-sourcev2/aws.service/");
    let resource = source
        .strip_prefix(&prefix)
        .ok_or_else(|| invalid("Invalid managed source scope"))?;
    let (source_name, id) = resource
        .split_once('/')
        .ok_or_else(|| invalid("Invalid managed source ARN"))?;
    name(source_name, 256)?;
    if id.len() != 25
        || !id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    {
        return Err(invalid("Invalid managed source id"));
    }
    let revision = input["Revision"]
        .as_i64()
        .filter(|v| *v > 0)
        .ok_or_else(|| invalid("Invalid source revision"))?;
    let deleted = input["Deleted"] == true;
    let owner = required(input, "Owner")?;
    if !matches!(owner, "local" | "remote") {
        return Err(invalid("Invalid V2 target owner"));
    }
    let receipt = input.to_string();
    let previous:Option<(i64,String)>=db.query_row("SELECT revision,receipt FROM eventbridge_v2_rules WHERE account=?1 AND region=?2 AND source=?3",params![ctx.account,ctx.region,source],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((old, saved)) = previous {
        if revision < old || (revision == old && saved == receipt) {
            return Ok(json!({}));
        }
        if revision == old {
            return Err(invalid("Source revision has different contents"));
        }
    }
    let existing = match rule(db, ctx, "default", id) {
        Ok(v) => Some(v),
        Err(e) if e.code == "ResourceNotFoundException" => None,
        Err(e) => return Err(e),
    };
    if let Some(existing) = existing {
        if existing["ManagedBy"]
            != format!(
                "events.{}",
                if ctx.partition() == "aws-cn" {
                    "amazonaws.com.cn"
                } else {
                    "amazonaws.com"
                }
            )
        {
            return Err(Error::new(
                "ResourceAlreadyExistsException",
                "Forwarding rule name is already in use",
            ));
        }
    }
    if deleted {
        db.execute("DELETE FROM eventbridge_rules WHERE account=?1 AND region=?2 AND bus='default' AND name=?3",params![ctx.account,ctx.region,id])?;
    } else {
        let bus = required(input, "EventBusArn")?;
        if targets::service(ctx, bus)? != "eventsv2" {
            return Err(invalid("Expected a V2 event bus"));
        }
        let event_pattern = required(input, "Pattern")?;
        pattern::parse(event_pattern)?;
        default_bus(db, ctx)?;
        let document = json!({"Name":id,"Arn":arn(ctx,&format!("rule/{id}")),"EventBusName":"default","State":"ENABLED","ManagedBy":format!("events.{}",if ctx.partition()=="aws-cn" {"amazonaws.com.cn"} else {"amazonaws.com"}),"EventPattern":event_pattern});
        let mut target = json!({"Id":id,"Arn":bus});
        if let Some(dlq) = input.get("DeadLetterConfig") {
            target["DeadLetterConfig"] = dlq.clone();
        }
        db.execute("INSERT INTO eventbridge_rules(account,region,bus,name,document,tags) VALUES(?1,?2,'default',?3,?4,'{}') ON CONFLICT(account,region,bus,name) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,id,document.to_string()])?;
        db.execute("DELETE FROM eventbridge_targets WHERE account=?1 AND region=?2 AND bus='default' AND rule=?3",params![ctx.account,ctx.region,id])?;
        db.execute("INSERT INTO eventbridge_targets(account,region,bus,rule,id,document) VALUES(?1,?2,'default',?3,?3,?4)",params![ctx.account,ctx.region,id,target.to_string()])?;
    }
    db.execute("INSERT INTO eventbridge_v2_rules(account,region,source,name,revision,receipt,owner) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(account,region,source) DO UPDATE SET revision=excluded.revision,receipt=excluded.receipt,owner=excluded.owner",params![ctx.account,ctx.region,source,id,revision,receipt,owner])?;
    Ok(json!({}))
}
