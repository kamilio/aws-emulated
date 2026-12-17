use super::*;

pub(super) struct Consumer {
    pub arn: String,
    pub stream: Stream,
    pub doc: Value,
    tags: Map<String, Value>,
}

pub(super) fn load_consumer(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Consumer, Error> {
    let arn = input
        .get("ConsumerARN")
        .or_else(|| input.get("ResourceARN"));
    let stream_input = if let Some(arn) = arn {
        let arn = arn.as_str().ok_or_else(|| invalid("Invalid ConsumerARN"))?;
        let (stream, _) = arn
            .split_once("/consumer/")
            .ok_or_else(|| invalid("Invalid ConsumerARN"))?;
        if input.get("StreamARN").is_some_and(|v| v != stream) {
            return Err(invalid("StreamARN and ConsumerARN disagree"));
        }
        json!({"StreamARN":stream})
    } else {
        required(input, "ConsumerName")?;
        json!({"StreamARN":required(input,"StreamARN")?})
    };
    let stream = load(db, ctx, &stream_input)?;
    let row: Option<(String, String, String)> = if let Some(arn) = arn {
        db.query_row(
            "SELECT arn,document,tags FROM kinesis_consumers WHERE stream=?1 AND arn=?2",
            params![stream.id, arn.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
    } else {
        db.query_row(
            "SELECT arn,document,tags FROM kinesis_consumers WHERE stream=?1 AND name=?2",
            params![stream.id, required(input, "ConsumerName")?],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
    };
    let (arn, doc, tags) =
        row.ok_or_else(|| Error::new("ResourceNotFoundException", "Consumer not found"))?;
    let doc: Value = serde_json::from_str(&doc)?;
    if input
        .get("ConsumerName")
        .is_some_and(|v| v != &doc["ConsumerName"])
    {
        return Err(invalid("ConsumerName and ConsumerARN disagree"));
    }
    Ok(Consumer {
        arn,
        stream,
        doc,
        tags: serde_json::from_str(&tags)?,
    })
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "RegisterStreamConsumer" => {
            required(input, "StreamARN")?;
            let stream = load(db, ctx, input)?;
            let name = required(input, "ConsumerName")?;
            if !valid_name(name) {
                return Err(invalid("Invalid ConsumerName"));
            }
            if db.query_row(
                "SELECT EXISTS(SELECT 1 FROM kinesis_consumers WHERE stream=?1 AND name=?2)",
                params![stream.id, name],
                |r| r.get::<_, bool>(0),
            )? {
                return Err(Error::new(
                    "ResourceInUseException",
                    "Consumer is already registered",
                ));
            }
            let limit = if capacity::account(db, ctx)?["Status"] == "DISABLED" { 20 } else { 50 };
            if stream.doc["ConsumerCount"].as_u64().unwrap_or(0) >= limit {
                return Err(Error::new(
                    "LimitExceededException",
                    "Stream registered-consumer limit reached",
                ));
            }
            let tags = match input.get("Tags") {
                Some(value) => value
                    .as_object()
                    .ok_or_else(|| invalid("Tags must be a map"))?
                    .clone(),
                None => Map::new(),
            };
            validate_tags(&tags)?;
            let created = now();
            // Microsecond precision distinguishes deletion/re-registration within one second.
            let arn = format!(
                "{}/consumer/{name}:{}",
                required(&stream.doc, "StreamARN")?,
                (created * 1_000_000.0) as u64
            );
            let doc = json!({"ConsumerName":name,"ConsumerARN":arn,"ConsumerStatus":"ACTIVE","ConsumerCreationTimestamp":created});
            db.execute("INSERT INTO kinesis_consumers(stream,name,arn,document,tags) VALUES(?1,?2,?3,?4,?5)",params![stream.id,name,arn,doc.to_string(),serde_json::to_string(&tags)?])?;
            Ok(json!({"Consumer":doc}))
        }
        "ListStreamConsumers" => {
            let limit = number(input, "MaxResults", 100, 1, 100)? as usize;
            let stream = load(db, ctx, input)?;
            if let Some(timestamp) = input.get("StreamCreationTimestamp") {
                let timestamp = timestamp
                    .as_f64()
                    .ok_or_else(|| invalid("Invalid StreamCreationTimestamp"))?;
                if (timestamp
                    - stream.doc["StreamCreationTimestamp"]
                        .as_f64()
                        .unwrap_or(0.0))
                .abs()
                    > 0.000_001
                {
                    return Err(Error::new(
                        "ResourceNotFoundException",
                        "Stream creation timestamp does not match",
                    ));
                }
            }
            let start = if input.get("NextToken").is_some() {
                let saved = untoken(db, ctx, "consumers", required(input, "NextToken")?)?;
                if saved["id"] != stream.id
                    || saved["timestamp"]
                        != input
                            .get("StreamCreationTimestamp")
                            .cloned()
                            .unwrap_or(Value::Null)
                {
                    return Err(invalid("Token does not match stream or creation timestamp"));
                }
                saved["after"]
                    .as_i64()
                    .ok_or_else(|| invalid("Invalid consumer token"))?
            } else {
                0
            };
            let mut stmt=db.prepare("SELECT id,document FROM kinesis_consumers WHERE stream=?1 AND id>?2 ORDER BY id LIMIT ?3")?;
            let rows = stmt
                .query_map(params![stream.id, start, (limit + 1) as i64], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let docs = rows
                .iter()
                .take(limit)
                .map(|(_, s)| serde_json::from_str::<Value>(s))
                .collect::<Result<Vec<_>, _>>()?;
            let mut result = json!({"Consumers":docs});
            if rows.len() > limit {
                result["NextToken"] = json!(token(
                    db,
                    ctx,
                    "consumers",
                    json!({"id":stream.id,"after":rows[limit-1].0,"timestamp":input.get("StreamCreationTimestamp")})
                )?);
            }
            Ok(result)
        }
        _ => {
            let mut consumer = load_consumer(db, ctx, input)?;
            match action {
                "DescribeStreamConsumer" => {
                    consumer.doc["StreamARN"] = consumer.stream.doc["StreamARN"].clone();
                    Ok(json!({"ConsumerDescription":consumer.doc}))
                }
                "DeregisterStreamConsumer" => {
                    db.execute("DELETE FROM kinesis_consumers WHERE arn=?1", [consumer.arn])?;
                    Ok(json!({}))
                }
                "TagResource" | "UntagResource" => {
                    if action == "TagResource" {
                        consumer.tags.extend(
                            input["Tags"]
                                .as_object()
                                .ok_or_else(|| invalid("Tags must be a map"))?
                                .clone(),
                        );
                        validate_tags(&consumer.tags)?;
                    } else {
                        for key in input["TagKeys"]
                            .as_array()
                            .ok_or_else(|| invalid("TagKeys must be an array"))?
                        {
                            consumer
                                .tags
                                .remove(key.as_str().ok_or_else(|| invalid("Invalid tag key"))?);
                        }
                    }
                    db.execute(
                        "UPDATE kinesis_consumers SET tags=?1 WHERE arn=?2",
                        params![serde_json::to_string(&consumer.tags)?, consumer.arn],
                    )?;
                    Ok(json!({}))
                }
                "ListTagsForResource" => Ok(
                    json!({"Tags":consumer.tags.iter().map(|(k,v)|json!({"Key":k,"Value":v})).collect::<Vec<_>>()}),
                ),
                _ => Err(Error::unsupported(action)),
            }
        }
    }
}
