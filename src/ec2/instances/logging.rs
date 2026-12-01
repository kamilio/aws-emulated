use super::*;
use std::os::unix::fs::MetadataExt;

pub(super) fn tick(app: &App) -> Result<(), Error> {
    let rows = {
        let db = app.store.lock()?;
        let mut statement = db.prepare(
            "SELECT r.account,r.region,r.id,json_extract(r.document,'$.instanceState.name')
             FROM ec2_resources r LEFT JOIN ec2_log_sources s
             ON s.account=r.account AND s.region=r.region AND s.instance=r.id
             WHERE r.kind='instance' AND COALESCE(json_extract(r.attributes,'$.runtime'),'')!='eks'
             AND (json_extract(r.document,'$.instanceState.name')!='terminated' OR COALESCE(s.finished,0)=0)",
        )?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    for (account, region, id, state) in rows {
        let ctx = Context {
            account,
            region,
            endpoint: app.endpoint.clone(),
            identity: None,
            access_key: String::new(),
        };
        if let Err(error) = sync(app, &ctx, &id, &state) {
            tracing::warn!(%id, %error, "EC2 console log delivery will retry");
        }
    }
    Ok(())
}

fn checkpoint(
    db: &Connection,
    ctx: &Context,
    id: &str,
    identity: &str,
    offset: u64,
    finished: bool,
) -> Result<(), Error> {
    db.execute(
        "INSERT INTO ec2_log_sources(account,region,instance,file_identity,offset,finished) VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(account,region,instance) DO UPDATE SET file_identity=excluded.file_identity,offset=excluded.offset,finished=excluded.finished",
        params![ctx.account, ctx.region, id, identity, i64::try_from(offset).map_err(runtime_error)?, finished],
    )?;
    Ok(())
}

pub(super) fn sync(app: &App, ctx: &Context, id: &str, state: &str) -> Result<(), Error> {
    let path = app.instances.console_path(id);
    let mut file = match fs::File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if state == "terminated" {
                checkpoint(&*app.store.lock()?, ctx, id, "", 0, true)?;
            }
            return Ok(());
        }
        Err(error) => return Err(runtime_error(error)),
    };
    let metadata = file.metadata().map_err(runtime_error)?;
    let identity = format!("{}:{}", metadata.dev(), metadata.ino());
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let previous: Option<(String, i64)> = tx.query_row(
        "SELECT file_identity,offset FROM ec2_log_sources WHERE account=?1 AND region=?2 AND instance=?3",
        params![ctx.account, ctx.region, id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    let offset = previous
        .filter(|(old, offset)| {
            old == &identity && *offset >= 0 && *offset as u64 <= metadata.len()
        })
        .map(|(_, offset)| offset as u64)
        .unwrap_or(0);
    let (consumed, events) =
        aws_mock::logs::read_output(&mut file, offset, matches!(state, "stopped" | "terminated"))?;
    let finished = state == "terminated" && offset + consumed as u64 == metadata.len();
    if consumed == 0 && !finished {
        drop(tx);
        drop(db);
        aws_mock::logs::reclaim_output(&path, &metadata, offset);
        return Ok(());
    }
    if !events.is_empty() {
        let group = format!("/aws/ec2/{id}");
        for (action, input) in [
            ("CreateLogGroup", json!({"logGroupName":group})),
            (
                "CreateLogStream",
                json!({"logGroupName":group,"logStreamName":"console"}),
            ),
        ] {
            if let Err(error) = aws_mock::logs::dispatch(&tx, ctx, action, &input)
                && error.code != "ResourceAlreadyExistsException"
            {
                return Err(error);
            }
        }
        aws_mock::logs::dispatch(
            &tx,
            ctx,
            "PutLogEvents",
            &json!({"logGroupName":group,"logStreamName":"console","logEvents":events}),
        )?;
    }
    checkpoint(&tx, ctx, id, &identity, offset + consumed as u64, finished)?;
    tx.commit()?;
    drop(db);
    aws_mock::logs::reclaim_output(&path, &metadata, offset + consumed as u64);
    Ok(())
}
