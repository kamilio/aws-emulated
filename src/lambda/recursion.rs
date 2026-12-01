use super::*;

pub(super) fn allows(db: &Connection, ctx: &Context, name: &str) -> Result<bool, Error> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM lambda_recursion_configs WHERE account=?1 AND region=?2 AND name=?3 AND mode='Allow')",params![ctx.account,ctx.region,name],|r|r.get(0))?)
}

pub(super) fn configuration(
    db: &Connection,
    ctx: &Context,
    name: &str,
    qualifier: &str,
    method: &Method,
    input: &Value,
) -> Result<Response, Error> {
    let version = aliases::version(db, ctx, name, qualifier, false)?;
    if !exists(db, ctx, name, &version)? {
        return Err(not_found("Function not found"));
    }
    match *method {
        Method::PUT => {
            let mode = input["RecursiveLoop"]
                .as_str()
                .filter(|v| matches!(*v, "Allow" | "Terminate"))
                .ok_or_else(|| {
                    Error::new(
                        "ValidationException",
                        "recursiveLoop must be Allow or Terminate",
                    )
                })?;
            db.execute("INSERT INTO lambda_recursion_configs(account,region,name,mode) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET mode=excluded.mode",params![ctx.account,ctx.region,name,mode])?;
            Ok(axum::Json(json!({"RecursiveLoop":mode})).into_response())
        }
        Method::GET => Ok(axum::Json(
            json!({"RecursiveLoop":if allows(db,ctx,name)? {"Allow"} else {"Terminate"}}),
        )
        .into_response()),
        _ => Err(Error::unsupported("Lambda recursion configuration method")),
    }
}
