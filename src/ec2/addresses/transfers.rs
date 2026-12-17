use super::*;

const KIND: &str = "elastic-ip-transfer";

fn active(transfer: &Value) -> bool {
    transfer["addressTransferStatus"] == "pending"
        && transfer["transferOfferExpirationTimestamp"]
            .as_str()
            .is_some_and(|time| {
                chrono::DateTime::parse_from_rfc3339(time)
                    .is_ok_and(|time| time > chrono::Utc::now())
            })
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "EnableAddressTransfer" => {
            let identifier = required(input, "AllocationId")?;
            let target = required(input, "TransferAccountId")?;
            if target.len() != 12
                || !target.bytes().all(|b| b.is_ascii_digit())
                || target == ctx.account
            {
                return Err(invalid(
                    "TransferAccountId must identify a different 12-digit account",
                ));
            }
            let address = load(db, ctx, "elastic-ip", identifier)?;
            if address["publicIpv4Pool"] != "amazon" || address.get("customerOwnedIp").is_some() {
                return Err(Error::unsupported(
                    "Transfer of addresses from custom IPv4 pools",
                ));
            }
            if list(db, ctx, KIND)?
                .iter()
                .any(|t| t["allocationId"] == identifier && active(t))
            {
                return Err(invalid(
                    "An active transfer offer already exists for this address",
                ));
            }
            let transfer = json!({"publicIp":address["publicIp"],"allocationId":identifier,"transferAccountId":target,"transferOfferExpirationTimestamp":(chrono::Utc::now()+chrono::Duration::days(7)).to_rfc3339(),"addressTransferStatus":"pending"});
            save(db, ctx, KIND, identifier, &transfer)?;
            Ok(json!({"addressTransfer":transfer}))
        }
        "DisableAddressTransfer" => {
            let identifier = required(input, "AllocationId")?;
            load(db, ctx, "elastic-ip", identifier)?;
            let mut transfer = list(db, ctx, KIND)?
                .into_iter()
                .find(|t| t["allocationId"] == identifier && active(t))
                .ok_or_else(|| invalid("No active transfer offer exists for this address"))?;
            transfer["addressTransferStatus"] = json!("disabled");
            save(db, ctx, KIND, identifier, &transfer)?;
            Ok(json!({"addressTransfer":transfer}))
        }
        "DescribeAddressTransfers" => {
            let ids = values(input, "AllocationId");
            let mut rows = list(db, ctx, KIND)?;
            let now = chrono::Utc::now();
            rows.retain(|t| {
                (ids.is_empty() || ids.iter().any(|id| t["allocationId"] == *id))
                    && if t["addressTransferStatus"] == "accepted" {
                        t["transferOfferAcceptedTimestamp"]
                            .as_str()
                            .is_some_and(|time| {
                                chrono::DateTime::parse_from_rfc3339(time)
                                    .is_ok_and(|time| time + chrono::Duration::days(14) > now)
                            })
                    } else {
                        t["transferOfferExpirationTimestamp"]
                            .as_str()
                            .is_some_and(|time| {
                                chrono::DateTime::parse_from_rfc3339(time)
                                    .is_ok_and(|time| time > now)
                            })
                    }
            });
            let offset = input["NextToken"]
                .as_str()
                .unwrap_or("0")
                .parse::<usize>()
                .map_err(|_| invalid("Invalid NextToken"))?;
            let max = input["MaxResults"]
                .as_str()
                .unwrap_or("1000")
                .parse::<usize>()
                .map_err(|_| invalid("Invalid MaxResults"))?;
            if !(5..=1000).contains(&max) || offset > rows.len() {
                return Err(invalid("Invalid pagination"));
            }
            let end = offset.saturating_add(max).min(rows.len());
            let mut out = json!({"addressTransferSet":rows[offset..end]});
            if end < rows.len() {
                out["nextToken"] = json!(end.to_string());
            }
            Ok(out)
        }
        "AcceptAddressTransfer" => {
            let ip = required(input, "Address")?;
            ip.parse::<std::net::Ipv4Addr>()
                .map_err(|_| invalid("Invalid IPv4 address"))?;
            let row: Option<(String,String,String)> = db.query_row("SELECT account,id,document FROM ec2_resources WHERE region=?1 AND kind=?2 AND json_extract(document,'$.publicIp')=?3 AND json_extract(document,'$.transferAccountId')=?4 AND json_extract(document,'$.addressTransferStatus')='pending' AND julianday(json_extract(document,'$.transferOfferExpirationTimestamp'))>julianday(?5)",params![ctx.region,KIND,ip,ctx.account,chrono::Utc::now().to_rfc3339()], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let (account, old_id, raw) = row.ok_or_else(|| {
                invalid("No active transfer offer exists for this address and account")
            })?;
            let mut transfer: Value = serde_json::from_str(&raw)?;
            if !active(&transfer) {
                return Err(invalid("The address transfer offer has expired"));
            }
            let mut source = ctx.clone();
            source.account = account;
            let mut address = load(db, &source, "elastic-ip", &old_id)?;
            if address.get("associationId").is_some() || address.get("networkInterfaceId").is_some()
            {
                return Err(Error::new(
                    "InvalidTransfer.AddressAssociated",
                    "Disassociate the address before accepting its transfer",
                ));
            }
            let duplicate: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE kind='elastic-ip' AND json_extract(document,'$.publicIp')=?1 AND NOT(account=?2 AND region=?3 AND id=?4))", params![ip,source.account,source.region,old_id], |r|r.get(0))?;
            if duplicate {
                return Err(invalid(
                    "The public IP address is already allocated elsewhere",
                ));
            }
            let identifier = new_id("eipalloc");
            address["allocationId"] = json!(identifier);
            address["tagSet"] = tags(input, "elastic-ip")?;
            remove(db, &source, "elastic-ip", &old_id)?;
            save(db, ctx, "elastic-ip", &identifier, &address)?;
            transfer["addressTransferStatus"] = json!("accepted");
            transfer["transferOfferAcceptedTimestamp"] = json!(chrono::Utc::now().to_rfc3339());
            save(db, &source, KIND, &old_id, &transfer)?;
            transfer["allocationId"] = json!(identifier);
            Ok(json!({"addressTransfer":transfer}))
        }
        _ => Err(Error::unsupported(action)),
    }
}
