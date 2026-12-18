use super::*;

impl Task {
    pub fn is_rdsdata(&self) -> bool {
        self.resource.contains(":states:::aws-sdk:rdsdata:")
    }

    pub async fn deliver_rdsdata(
        self,
        store: &Store,
        api: &std::sync::Arc<crate::rdsdata::DataApi>,
        services: Option<&crate::discovery::Discovery>,
        #[cfg(feature = "rds")] databases: Option<&crate::rds::Databases>,
    ) -> Result<(), Error> {
        let live: bool = store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM stepfunctions_tasks t JOIN stepfunctions_executions e ON e.arn=t.execution WHERE t.id=?1 AND t.deadline>?2 AND e.status='RUNNING')",
            params![self.id, now()],
            |row| row.get(0),
        )?;
        if !live {
            return Ok(());
        }
        let operation = match self.resource.rsplit(':').next().unwrap_or_default() {
            "batchExecuteStatement" => Some("BatchExecuteStatement"),
            "beginTransaction" => Some("BeginTransaction"),
            "commitTransaction" => Some("CommitTransaction"),
            "executeStatement" => Some("ExecuteStatement"),
            "rollbackTransaction" => Some("RollbackTransaction"),
            _ => None,
        };
        let result = if let Some(operation) = operation {
            let input = members(&self.input, false);
            api.dispatch(
                store,
                &self.ctx,
                operation,
                &input,
                services,
                #[cfg(feature = "rds")]
                databases,
            )
            .await
            .map(|result| members(&result, true))
        } else {
            Err(Error::new(
                "UnsupportedOperationException",
                "Unsupported RDS Data API task",
            ))
        };
        let completed = now();
        let outcome = match result {
            Ok(result) => json!({"result": result}),
            Err(error) => {
                json!({"error": {"code": format!("RdsData.{}", error.code), "message": error.message}})
            }
        };
        self.persist(store, &outcome, completed).await
    }
}

// RDS Data API has only structures and lists, no map or document shapes.
// SQL, JSON strings, column names and database values are scalar strings.
fn members(value: &Value, upper: bool) -> Value {
    match value {
        Value::Array(values) => {
            Value::Array(values.iter().map(|value| members(value, upper)).collect())
        }
        Value::Object(values) => Value::Object(
            values
                .iter()
                .map(|(key, value)| {
                    let mut chars = key.chars();
                    let name = chars
                        .next()
                        .map(|first| {
                            format!(
                                "{}{}",
                                if upper {
                                    first.to_ascii_uppercase()
                                } else {
                                    first.to_ascii_lowercase()
                                },
                                chars.as_str(),
                            )
                        })
                        .unwrap_or_default();
                    (name, members(value, upper))
                })
                .collect(),
        ),
        _ => value.clone(),
    }
}
