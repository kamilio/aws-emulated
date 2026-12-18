use super::*;

/// A validated service invocation prepared before releasing the database lock.
pub(crate) struct Invocation {
    ctx: Context,
    #[cfg(any(feature = "stepfunctions", feature = "apigateway", feature = "apigatewayv2"))]
    name: String,
    #[cfg(any(feature = "stepfunctions", feature = "apigateway", feature = "apigatewayv2"))]
    qualifier: String,
    config: Value,
    code: Vec<u8>,
    payload: Bytes,
    context: Option<String>,
    logs: bool,
    #[cfg(any(feature = "stepfunctions", feature = "apigateway", feature = "apigatewayv2"))]
    pub asynchronous: bool,
}
impl Invocation {
    pub fn prepare(
        db: &Connection,
        ctx: &Context,
        input: &Value,
        version: Option<&str>,
    ) -> Result<Self, Error> {
        if !input.is_object() {
            return Err(invalid("Lambda invocation parameters must be an object"));
        }
        for key in input.as_object().expect("parameters").keys() {
            if ![
                "FunctionName",
                "Qualifier",
                "Payload",
                "InvocationType",
                "ClientContext",
                "LogType",
            ]
            .contains(&key.as_str())
            {
                return Err(invalid(&format!(
                    "Unsupported Lambda invocation parameter {key}"
                )));
            }
        }
        let qualifier = input
            .get("Qualifier")
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| invalid("Qualifier must be a string"))
            })
            .transpose()?;
        let (name, qualifier) = resolve(ctx, required(input, "FunctionName")?, qualifier)?;
        let (mut config, code, _) = load(db, ctx, &name, version.unwrap_or(&qualifier), true)?;
        config["FunctionArn"] = json!(function_arn(ctx, &name, &qualifier));
        let invocation_type = input
            .get("InvocationType")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid InvocationType")))
            .transpose()?
            .unwrap_or("RequestResponse");
        if !matches!(invocation_type, "RequestResponse" | "Event") {
            return Err(invalid(
                "Service Lambda invocations support RequestResponse or Event",
            ));
        }
        let logs = match input
            .get("LogType")
            .and_then(Value::as_str)
            .unwrap_or("None")
        {
            "None" => false,
            "Tail" => true,
            _ => return Err(invalid("Invalid LogType")),
        };
        let payload = serde_json::to_vec(input.get("Payload").unwrap_or(&json!({})))?;
        let context = input
            .get("ClientContext")
            .map(|value| {
                let raw = value
                    .as_str()
                    .filter(|v| v.len() <= 3583)
                    .ok_or_else(|| invalid("Invalid ClientContext"))?;
                let raw = base64::engine::general_purpose::STANDARD
                    .decode(raw)
                    .map_err(|_| invalid("ClientContext must be base64 JSON"))?;
                let value: Value = serde_json::from_slice(&raw)
                    .map_err(|_| invalid("ClientContext must be base64 JSON"))?;
                if !value.is_object() {
                    return Err(invalid("ClientContext must be an object"));
                }
                Ok(value.to_string())
            })
            .transpose()?;
        Ok(Self {
            ctx: ctx.clone(),
            #[cfg(any(feature = "stepfunctions", feature = "apigateway", feature = "apigatewayv2"))]
            name,
            #[cfg(any(feature = "stepfunctions", feature = "apigateway", feature = "apigatewayv2"))]
            qualifier,
            config,
            code,
            payload: payload.into(),
            context,
            logs,
            #[cfg(any(feature = "stepfunctions", feature = "apigateway", feature = "apigatewayv2"))]
            asynchronous: invocation_type == "Event",
        })
    }
    #[cfg(any(feature = "stepfunctions", feature = "apigateway", feature = "apigatewayv2"))]
    pub fn version(&self) -> &str {
        self.config["Version"].as_str().expect("version")
    }
    #[cfg(any(feature = "stepfunctions", feature = "apigateway", feature = "apigatewayv2"))]
    pub fn enqueue(&self, db: &Connection, request_id: &str) -> Result<Value, Error> {
        events::enqueue(
            db,
            &self.ctx,
            &self.name,
            &self.qualifier,
            self.version(),
            &self.payload,
            0,
        )?;
        Ok(
            json!({"StatusCode":202,"SdkHttpMetadata":{"HttpStatusCode":202},"SdkResponseMetadata":{"RequestId":request_id}}),
        )
    }
    #[cfg(any(feature = "stepfunctions", feature = "ssm"))]
    pub async fn invoke(self, runtimes: &Runtimes, request_id: &str) -> Result<Value, Error> {
        let result = self.invoke_response(runtimes, request_id).await?;
        if result.get("FunctionError").is_some() {
            let payload = &result["Payload"];
            return Err(Error::new(
                payload["errorType"]
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .unwrap_or("Lambda.Unknown"),
                payload.to_string(),
            ));
        }
        Ok(result)
    }
    pub async fn invoke_response(
        self,
        runtimes: &Runtimes,
        request_id: &str,
    ) -> Result<Value, Error> {
        let output = runtimes
            .invoke(
                &self.ctx,
                &self.config,
                &self.code,
                self.payload,
                self.context,
                self.logs,
                request_id,
                None,
                || Ok(()),
            )
            .await
            .map_err(|error| {
                Error::new(
                    &format!(
                        "Lambda.{}",
                        if error.code == "InternalError" {
                            "ServiceException"
                        } else {
                            &error.code
                        }
                    ),
                    error.message,
                )
            })?;
        let payload: Value = serde_json::from_slice(&output.body).map_err(|_| {
            Error::new(
                "Lambda.InvalidResponseContentException",
                "Lambda returned invalid JSON",
            )
        })?;
        let mut result = json!({"StatusCode":200,"ExecutedVersion":self.config["Version"],"Payload":payload,"SdkHttpMetadata":{"HttpStatusCode":200,"HttpHeaders":{"x-amzn-requestid":request_id,"content-type":"application/json","x-amz-executed-version":self.config["Version"]}},"SdkResponseMetadata":{"RequestId":request_id}});
        if output.failed {
            result["FunctionError"] = json!("Unhandled");
        }
        if self.logs {
            result["LogResult"] =
                json!(base64::engine::general_purpose::STANDARD.encode(&output.logs));
        }
        Ok(result)
    }
}
