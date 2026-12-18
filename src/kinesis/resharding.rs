use super::*;

fn bound(shard: &Value, field: &str) -> Result<u128, Error> {
    required(&shard["HashKeyRange"], field)?
        .parse()
        .map_err(|_| Error::internal("Invalid stored hash range"))
}
fn replace(
    db: &Connection,
    stream: i64,
    active: &mut Vec<Value>,
    range: std::ops::Range<usize>,
    ranges: &[(u128, u128)],
    time: f64,
    next: &mut u64,
) -> Result<(), Error> {
    let parents: Vec<_> = active.drain(range.clone()).collect();
    for parent in &parents {
        let mut parent = parent.clone();
        let name = required(&parent, "ShardId")?.to_owned();
        let ending: Option<i64> = db.query_row(
            "SELECT max(seq) FROM kinesis_records WHERE stream=?1 AND shard=?2",
            params![stream, name],
            |r| r.get(0),
        )?;
        parent["SequenceNumberRange"]["EndingSequenceNumber"] = ending
            .map(|n| json!(records::sequence(n)))
            .unwrap_or_else(|| parent["SequenceNumberRange"]["StartingSequenceNumber"].clone());
        db.execute(
            "UPDATE kinesis_shards SET document=?1,closed=?2 WHERE stream=?3 AND shard=?4",
            params![parent.to_string(), time, stream, name],
        )?;
    }
    let starting: i64 = db.query_row(
        "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='kinesis_records'),0)+1",
        [],
        |r| r.get(0),
    )?;
    for (index, (start, end)) in ranges.iter().enumerate() {
        let name = format!("shardId-{:012}", *next);
        *next += 1;
        let mut doc = json!({"ShardId":name,"HashKeyRange":{"StartingHashKey":start.to_string(),"EndingHashKey":end.to_string()},"SequenceNumberRange":{"StartingSequenceNumber":records::sequence(starting)},"ParentShardId":parents[0]["ShardId"]});
        if parents.len() == 2 {
            doc["AdjacentParentShardId"] = parents[1]["ShardId"].clone();
        }
        db.execute(
            "INSERT INTO kinesis_shards(stream,shard,document,created) VALUES(?1,?2,?3,?4)",
            params![stream, name, doc.to_string(), time],
        )?;
        active.insert(range.start + index, doc);
    }
    Ok(())
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    stream: &mut Stream,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if stream.doc["StreamModeDetails"]["StreamMode"] != "PROVISIONED" {
        return Err(Error::new(
            "ValidationException",
            "Resharding requires provisioned mode",
        ));
    }
    let all = shards(db, stream.id)?;
    let mut next = all
        .iter()
        .filter_map(|s| {
            s["ShardId"]
                .as_str()?
                .strip_prefix("shardId-")?
                .parse::<u64>()
                .ok()
        })
        .max()
        .unwrap_or(0)
        + 1;
    let mut active: Vec<_> = all
        .into_iter()
        .filter(|s| {
            s["SequenceNumberRange"]
                .get("EndingSequenceNumber")
                .is_none()
        })
        .collect();
    let mut keyed = active
        .into_iter()
        .map(|s| Ok((bound(&s, "StartingHashKey")?, s)))
        .collect::<Result<Vec<_>, Error>>()?;
    keyed.sort_by_key(|(key, _)| *key);
    active = keyed.into_iter().map(|(_, s)| s).collect();
    let current = active.len();
    let time = (now() * 1000.0).floor() / 1000.0;
    match action {
        "SplitShard" => {
            let name = required(input, "ShardToSplit")?;
            let index = active
                .iter()
                .position(|s| s["ShardId"] == name)
                .ok_or_else(|| invalid("ShardToSplit must be open"))?;
            let raw = required(input, "NewStartingHashKey")?;
            if !raw.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("Invalid NewStartingHashKey"));
            }
            let key = raw
                .parse::<u128>()
                .map_err(|_| invalid("Invalid NewStartingHashKey"))?;
            let start = bound(&active[index], "StartingHashKey")?;
            let end = bound(&active[index], "EndingHashKey")?;
            if key <= start || key > end {
                return Err(invalid(
                    "NewStartingHashKey must lie inside the shard's range",
                ));
            }
            replace(
                db,
                stream.id,
                &mut active,
                index..index + 1,
                &[(start, key - 1), (key, end)],
                time,
                &mut next,
            )?;
        }
        "MergeShards" => {
            let name = required(input, "ShardToMerge")?;
            let other = required(input, "AdjacentShardToMerge")?;
            let left = active
                .iter()
                .position(|s| s["ShardId"] == name)
                .ok_or_else(|| invalid("ShardToMerge must be open"))?;
            let right = active
                .iter()
                .position(|s| s["ShardId"] == other)
                .ok_or_else(|| invalid("AdjacentShardToMerge must be open"))?;
            let (left, right) = (left.min(right), left.max(right));
            if right != left + 1
                || bound(&active[left], "EndingHashKey")?.checked_add(1)
                    != Some(bound(&active[right], "StartingHashKey")?)
            {
                return Err(invalid("Shards must be adjacent"));
            }
            let start = bound(&active[left], "StartingHashKey")?;
            let end = bound(&active[right], "EndingHashKey")?;
            replace(
                db,
                stream.id,
                &mut active,
                left..right + 1,
                &[(start, end)],
                time,
                &mut next,
            )?;
        }
        "UpdateShardCount" => {
            if required(input, "ScalingType")? != "UNIFORM_SCALING" {
                return Err(invalid("Only UNIFORM_SCALING is supported"));
            }
            let target = number(input, "TargetShardCount", 0, 1, 10000)?;
            if target > current as u64 * 2 || target * 2 < current as u64 {
                return Err(invalid(
                    "Target shard count must be between half and twice the current count",
                ));
            }
            let boundary = |i: u64| {
                u128::MAX / u128::from(target) * u128::from(i)
                    + (u128::MAX % u128::from(target) + 1) * u128::from(i) / u128::from(target)
            };
            // First split at every target boundary, then merge within each target range.
            for i in 1..target {
                let key = boundary(i);
                let mut selected = None;
                for (index, shard) in active.iter().enumerate() {
                    if bound(shard, "StartingHashKey")? < key
                        && bound(shard, "EndingHashKey")? >= key
                    {
                        selected = Some(index);
                        break;
                    }
                }
                if let Some(index) = selected {
                    let start = bound(&active[index], "StartingHashKey")?;
                    let end = bound(&active[index], "EndingHashKey")?;
                    replace(
                        db,
                        stream.id,
                        &mut active,
                        index..index + 1,
                        &[(start, key - 1), (key, end)],
                        time,
                        &mut next,
                    )?;
                }
            }
            for i in 0..target {
                let start = boundary(i);
                let end = if i + 1 == target {
                    u128::MAX
                } else {
                    boundary(i + 1) - 1
                };
                let index = active
                    .iter()
                    .position(|s| bound(s, "StartingHashKey").ok() == Some(start))
                    .ok_or_else(|| Error::internal("Missing target shard range"))?;
                while bound(&active[index], "EndingHashKey")? < end {
                    let ending = bound(&active[index + 1], "EndingHashKey")?;
                    replace(
                        db,
                        stream.id,
                        &mut active,
                        index..index + 2,
                        &[(start, ending)],
                        time,
                        &mut next,
                    )?;
                }
            }
        }
        _ => unreachable!(),
    }
    if active.len() > current {
        capacity::admit(db, ctx, "PROVISIONED", (active.len() - current) as u64)?;
    }
    stream.doc["OpenShardCount"] = json!(active.len());
    save(db, stream)?;
    Ok(if action == "UpdateShardCount" {
        json!({"StreamName":stream.doc["StreamName"],"StreamARN":stream.doc["StreamARN"],"CurrentShardCount":current,"TargetShardCount":active.len()})
    } else {
        json!({})
    })
}
