use super::*;
pub(super) fn bad(message: impl Into<String>) -> Error {
    Error::new("InvalidDefinition", message)
}
fn positive(value: &Value, maximum: u64) -> bool {
    value.as_u64().is_some_and(|v| v > 0 && v <= maximum)
}
pub(super) fn task(resource: &str) -> Result<(&str, &str, bool), Error> {
    let parts: Vec<_> = resource.split(':').collect();
    if matches!(parts.as_slice(), ["arn", "aws" | "aws-cn" | "aws-us-gov", "lambda", _, _, "function", name] | ["arn", "aws" | "aws-cn" | "aws-us-gov", "lambda", _, _, "function", name, _] if !name.is_empty())
    {
        return Ok(("lambda", "invoke", false));
    }
    if matches!(parts.as_slice(), ["arn", "aws" | "aws-cn" | "aws-us-gov", "states", region, account, "activity", name] if !region.is_empty() && !account.is_empty() && !name.is_empty())
    {
        return Ok(("activity", "run", false));
    }
    if parts.len() < 7
        || parts[0] != "arn"
        || !matches!(parts[1], "aws" | "aws-cn" | "aws-us-gov")
        || parts[2] != "states"
        || !parts[3].is_empty()
        || !parts[4].is_empty()
    {
        return Err(Error::unsupported("Step Functions task resource"));
    }
    if parts.len() == 8
        && parts[5] == "states"
        && parts[6] == "startExecution.sync"
        && parts[7] == "2"
    {
        return Ok(("states", "startExecution.sync:2", false));
    }
    let (service, action, sdk) = if parts.len() == 8 && parts[5] == "aws-sdk" {
        (parts[6], parts[7], true)
    } else if parts.len() == 7 {
        (parts[5], parts[6], false)
    } else {
        return Err(Error::unsupported(
            "Step Functions task integration pattern",
        ));
    };
    if service == "states" && sdk || service == "sfn" && !sdk {
        return Err(Error::unsupported(
            "Step Functions task integration pattern",
        ));
    }
    let action = if sdk && callbacks::is_callback(resource) {
        if !matches!(service, "ecs" | "scheduler" | "eventbridge" | "cloudwatch" | "dynamodb" | "kinesis" | "sns" | "sqs") {
            return Err(Error::unsupported("AWS SDK callback integration"));
        }
        let operation = action.strip_suffix(".waitForTaskToken").expect("callback");
        if operation.contains('.') {
            return Err(Error::unsupported("AWS SDK callback integration"));
        }
        operation
    } else {
        action
    };
    if sdk && service == "rdsdata" && matches!(action,
        "executeStatement" | "batchExecuteStatement" | "beginTransaction"
        | "commitTransaction" | "rollbackTransaction"
    ) {
        return Ok((service, action, sdk));
    }
    if sdk && service == "ecs" && matches!(action,
        "describeExpressGatewayService" | "describeGateway" | "describeGatewayResources" | "describeGatewayRoute"
        | "listGatewayClusterAssociations" | "listGatewayRoutes" | "listGateways"
        | "describeCapacityProviders" | "describeClusters" | "describeContainerInstances"
        | "describeDaemon" | "describeDaemonDeployments" | "describeDaemonRevisions"
        | "describeDaemonTaskDefinition" | "describeServiceDeployments" | "describeServiceRevisions"
        | "describeServices" | "describeTaskDefinition" | "describeTaskSets" | "describeTasks"
        | "getTaskProtection" | "listAccountSettings" | "listAttributes" | "listClusters"
        | "listContainerInstances" | "listDaemonDeployments" | "listDaemonTaskDefinitions"
        | "listDaemons" | "listServiceDeployments" | "listServices" | "listServicesByNamespace"
        | "listTagsForResource" | "listTaskDefinitionFamilies" | "listTaskDefinitions" | "listTasks"
        | "stopTask" | "tagResource" | "untagResource" | "updateTaskProtection"
    ) {
        return Ok((service, action, sdk));
    }
    if sdk && service == "sns" && matches!(action,
        "checkIfPhoneNumberIsOptedOut" | "optInPhoneNumber" | "listOriginationNumbers"
        | "listPhoneNumbersOptedOut" | "getDataProtectionPolicy" | "putDataProtectionPolicy"
        | "addPermission" | "confirmSubscription" | "createPlatformApplication"
        | "createPlatformEndpoint" | "createSMSSandboxPhoneNumber" | "createTopic"
        | "deleteEndpoint" | "deletePlatformApplication" | "deleteSMSSandboxPhoneNumber"
        | "deleteTopic" | "getEndpointAttributes" | "getPlatformApplicationAttributes"
        | "getSMSAttributes" | "getSMSSandboxAccountStatus" | "getSubscriptionAttributes"
        | "getTopicAttributes" | "listEndpointsByPlatformApplication" | "listPlatformApplications"
        | "listSMSSandboxPhoneNumbers" | "listSubscriptions" | "listSubscriptionsByTopic"
        | "listTagsForResource" | "listTopics" | "publishBatch"
        | "removePermission" | "setEndpointAttributes" | "setPlatformApplicationAttributes"
        | "setSMSAttributes" | "setSubscriptionAttributes" | "setTopicAttributes"
        | "subscribe" | "tagResource" | "unsubscribe"
        | "untagResource" | "verifySMSSandboxPhoneNumber"
    ) {
        return Ok((service, action, sdk));
    }
    if sdk && service == "sqs" && matches!(action,
        "addPermission" | "cancelMessageMoveTask" | "changeMessageVisibility"
        | "changeMessageVisibilityBatch" | "createQueue" | "deleteMessage"
        | "deleteMessageBatch" | "deleteQueue" | "getQueueAttributes" | "getQueueUrl"
        | "listDeadLetterSourceQueues" | "listMessageMoveTasks" | "listQueueTags" | "listQueues"
        | "purgeQueue" | "receiveMessage" | "removePermission" | "sendMessageBatch"
        | "setQueueAttributes" | "startMessageMoveTask" | "tagQueue" | "untagQueue"
    ) {
        return Ok((service, action, sdk));
    }
    if sdk && service == "scheduler" && matches!(action,
        "createSchedule" | "updateSchedule" | "deleteSchedule" | "getSchedule" | "listSchedules"
        | "createScheduleGroup" | "deleteScheduleGroup" | "getScheduleGroup" | "listScheduleGroups"
        | "tagResource" | "untagResource" | "listTagsForResource"
    ) {
        return Ok((service, action, sdk));
    }
    if sdk && service == "eventbridge" && matches!(action,
        "activateEventSource" | "cancelReplay" | "createArchive"
        | "createEndpoint" | "createEventBus" | "createPartnerEventSource"
        | "deactivateEventSource" | "deleteArchive" | "deleteEndpoint"
        | "deleteEventBus" | "deletePartnerEventSource" | "deleteRule"
        | "describeArchive" | "describeEndpoint" | "describeEventBus"
        | "describeEventSource" | "describePartnerEventSource" | "describeReplay"
        | "describeRule" | "disableRule" | "enableRule"
        | "listArchives" | "listEndpoints" | "listEventBuses"
        | "listEventSources" | "listPartnerEventSourceAccounts" | "listPartnerEventSources"
        | "listReplays" | "listRuleNamesByTarget" | "listRules"
        | "listTagsForResource" | "listTargetsByRule" | "putEvents"
        | "putPartnerEvents" | "putPermission" | "putRule"
        | "putTargets" | "removePermission" | "removeTargets"
        | "startReplay" | "tagResource" | "testEventPattern"
        | "untagResource" | "updateArchive" | "updateEndpoint"
        | "updateEventBus"
    ) {
        return Ok((service, action, sdk));
    }
    if !sdk && service == "events" && matches!(action, "putEvents" | "putEvents.waitForTaskToken") {
        return Ok((service, action, sdk));
    }
    if sdk && service == "cloudwatch" && matches!(action,
        "createResourceMetricsConfiguration" | "deleteAlarmMuteRule" | "deleteAlarms"
        | "deleteAnomalyDetector" | "deleteDashboards" | "deleteInsightRules"
        | "deleteMetricDataQueryDefinition" | "deleteMetricStream" | "deleteResourceMetricsConfiguration"
        | "describeAlarmContributors" | "describeAlarmHistory" | "describeAlarms"
        | "describeAlarmsForMetric" | "describeAnomalyDetectors" | "describeInsightRules"
        | "disableAlarmActions" | "disableInsightRules" | "enableAlarmActions"
        | "enableInsightRules" | "getAlarmMuteRule" | "getDashboard"
        | "getInsightRuleReport" | "getMetricData" | "getMetricDataQueryDefinition"
        | "getMetricStatistics" | "getMetricStream" | "getOTelEnrichment"
        | "getResourceMetricsConfiguration" | "listAlarmMuteRules" | "listDashboards"
        | "listManagedInsightRules" | "listMetricDataQueryDefinitions" | "listMetricStreams"
        | "listMetrics" | "listTagsForResource" | "putAlarmMuteRule"
        | "putAnomalyDetector" | "putCompositeAlarm" | "putDashboard"
        | "putInsightRule" | "putLogAlarm" | "putManagedInsightRules"
        | "putMetricAlarm" | "putMetricData" | "putMetricDataQueryDefinition"
        | "putMetricStream" | "setAlarmState" | "startMetricStreams"
        | "startOTelEnrichment" | "stopMetricStreams" | "stopOTelEnrichment"
        | "tagResource" | "untagResource" | "updateOTelEnrichment"
        | "updateResourceMetricsConfiguration"
    ) {
        return Ok((service, action, sdk));
    }
    if sdk && service == "kinesis" && matches!(action,
        "acknowledgeDeadLetterQueueRecords" | "acknowledgeQueueRecords" | "addTagsToStream"
        | "createChannel" | "createQueue" | "createStream"
        | "decreaseStreamRetentionPeriod" | "deleteChannel" | "deleteQueue"
        | "deleteStream" | "deregisterStreamConsumer" | "describeAccountSettings"
        | "describeChannel" | "describeLimits" | "describeQueue"
        | "describeStream" | "describeStreamConsumer" | "describeStreamSummary"
        | "disableEnhancedMonitoring" | "enableEnhancedMonitoring" | "getRecords"
        | "getShardIterator" | "increaseStreamRetentionPeriod" | "listChannels"
        | "listQueues" | "listShards" | "listStreamConsumers"
        | "listStreams" | "listTagsForResource" | "listTagsForStream"
        | "mergeShards" | "putRecord" | "putRecords"
        | "receiveDeadLetterQueueRecords" | "receiveQueueRecords" | "registerStreamConsumer"
        | "removeTagsFromStream" | "restoreDeadLetterQueueRecords" | "splitShard"
        | "startStreamEncryption" | "stopStreamEncryption" | "tagResource"
        | "untagResource" | "updateAccountSettings" | "updateChannel"
        | "updateDeadLetterQueueRecordsVisibility" | "updateMaxRecordSize" | "updateQueue"
        | "updateQueueRecordsVisibility" | "updateShardCount" | "updateStreamMode"
        | "updateStreamRecordDistributionStrategy" | "updateStreamWarmThroughput"
    ) {
        return Ok((service, action, sdk));
    }
    if sdk && service == "dynamodb" && matches!(action,
        "batchExecuteStatement" | "batchGetItem" | "batchWriteItem"
        | "cancelBulkOperation" | "createBackup" | "createGlobalTable"
        | "createTable" | "deleteBackup" | "deleteResourcePolicy"
        | "deleteTable" | "describeBackup" | "describeBulkOperation"
        | "describeContinuousBackups" | "describeContributorInsights" | "describeEndpoints"
        | "describeExport" | "describeGlobalTable" | "describeGlobalTableSettings"
        | "describeImport" | "describeKinesisStreamingDestination" | "describeLimits"
        | "describeTable" | "describeTableReplicaAutoScaling" | "describeTimeToLive"
        | "disableKinesisStreamingDestination" | "enableKinesisStreamingDestination" | "executeStatement"
        | "executeTransaction" | "exportTableToPointInTime" | "getResourcePolicy"
        | "importTable" | "listBackups" | "listBulkOperations"
        | "listContributorInsights" | "listExports" | "listGlobalTables"
        | "listImports" | "listTables" | "listTagsOfResource"
        | "putResourcePolicy" | "query" | "restoreTableFromBackup"
        | "restoreTableToPointInTime" | "scan" | "searchVectors"
        | "startBulkPutItems" | "tagResource" | "transactGetItems"
        | "transactWriteItems" | "untagResource" | "updateContinuousBackups"
        | "updateContributorInsights" | "updateGlobalTable" | "updateGlobalTableSettings"
        | "updateKinesisStreamingDestination" | "updateTable" | "updateTableReplicaAutoScaling"
        | "updateTimeToLive"
    ) {
        return Ok((service, action, sdk));
    }
    if !matches!(
        (service, action),
        ("lambda", "invoke" | "invoke.waitForTaskToken")
            | (
                "states",
                "startExecution" | "startExecution.sync" | "startExecution.waitForTaskToken"
            )
            | (
                "sfn",
                "startExecution"
                    | "startSyncExecution"
                    | "sendTaskSuccess"
                    | "sendTaskFailure"
                    | "sendTaskHeartbeat"
            )
            | ("ecs", "runTask" | "runTask.sync" | "runTask.waitForTaskToken")
            | ("sqs", "sendMessage" | "sendMessage.waitForTaskToken")
            | ("sns", "publish" | "publish.waitForTaskToken")
            | (
                "dynamodb",
                "getItem" | "putItem" | "updateItem" | "deleteItem"
            )
    ) {
        return Err(Error::unsupported(&format!(
            "Step Functions {service}:{action}"
        )));
    }
    if service == "ecs" && sdk && action.ends_with(".sync") {
        return Err(Error::unsupported("ECS task integration pattern"));
    }
    Ok((service, action, sdk))
}
pub(super) fn validate(raw: &str, express: bool) -> Result<Value, Error> {
    if raw.is_empty() || raw.len() > 1024 * 1024 {
        return Err(bad("Definition must contain 1 to 1048576 bytes"));
    }
    let definition: Value =
        serde_json::from_str(raw).map_err(|e| bad(format!("Invalid definition JSON: {e}")))?;
    graph(&definition, 0, express, definition["QueryLanguage"] == "JSONata", &std::collections::BTreeSet::new())?;
    Ok(definition)
}
fn graph(definition: &Value, depth: usize, express: bool, root_jsonata: bool, outer: &std::collections::BTreeSet<String>) -> Result<(), Error> {
    if depth > 32 {
        return Err(bad("Nested workflows exceed the local depth limit of 32"));
    }
    let root = definition
        .as_object()
        .ok_or_else(|| bad("Definition must be an object"))?;
    for key in root.keys() {
        if depth > 0 && matches!(key.as_str(), "Version" | "TimeoutSeconds" | "QueryLanguage") {
            return Err(bad(format!("Nested workflow does not support {key}")));
        }
        if ![
            "StartAt",
            "States",
            "Comment",
            "Version",
            "TimeoutSeconds",
            "QueryLanguage",
        ]
        .contains(&key.as_str())
        {
            return Err(Error::unsupported(&format!("ASL field {key}")));
        }
    }
    if definition
        .get("QueryLanguage")
        .is_some_and(|v| v != "JSONPath" && v != "JSONata")
    {
        return Err(bad("QueryLanguage must be JSONPath or JSONata"));
    }
    if definition.get("Version").is_some_and(|v| v != "1.0") {
        return Err(bad("Version must be 1.0"));
    }
    if definition
        .get("TimeoutSeconds")
        .is_some_and(|v| !positive(v, 99999999))
    {
        return Err(bad("Invalid workflow TimeoutSeconds"));
    }
    let states = definition["States"]
        .as_object()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| bad("States must be a nonempty object"))?;
    let start = definition["StartAt"]
        .as_str()
        .filter(|v| states.contains_key(*v))
        .ok_or_else(|| bad("StartAt must name a state"))?;
    // Determine the whole scope first: a later outer assignment also forbids shadowing.
    let mut scope = outer.clone();
    for state in states.values() {
        let jsonata = state.get("QueryLanguage").map_or(root_jsonata, |v| v == "JSONata");
        let result = matches!(state["Type"].as_str(), Some("Task" | "Map" | "Parallel"));
        let mut fields = vec![(state.get("Assign"), result, false)];
        for (key, error) in [("Choices", false), ("Catch", true)] {
            for entry in state[key].as_array().into_iter().flatten() {
                fields.push((entry.get("Assign"), false, error));
                if key == "Choices" && jsonata && let Some(output) = entry.get("Output") {
                    super::jsonata::validate(output, false, false)?;
                }
            }
        }
        for (assign, result, error) in fields {
            if let Some(assign) = assign {
                for name in variables::validate(assign, jsonata, result, error)? {
                    if outer.contains(&name) { return Err(bad(format!("Variable {name} is assigned in an outer scope"))); }
                    scope.insert(name);
                }
            }
        }
    }
    let mut terminal = false;
    let mut edges: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (n, state) in states {
        if n.is_empty() || n.chars().count() > 128 {
            return Err(bad("State names contain 1 to 128 characters"));
        }
        let state = state
            .as_object()
            .ok_or_else(|| bad("States must be objects"))?;
        let kind = state
            .get("Type")
            .and_then(Value::as_str)
            .ok_or_else(|| bad("State Type is required"))?;
        if !matches!(
            kind,
            "Pass" | "Task" | "Choice" | "Wait" | "Succeed" | "Fail" | "Map" | "Parallel"
        ) {
            return Err(Error::unsupported(&format!("ASL {kind} state")));
        }
        let jsonata = state.get("QueryLanguage").map_or(root_jsonata, |v| v == "JSONata");
        if state.get("QueryLanguage").is_some_and(|v| v != "JSONPath" && v != "JSONata")
            || root_jsonata && !jsonata {
            return Err(bad("A JSONata workflow cannot switch states to JSONPath"));
        }
        let mut transitions = Vec::new();
        for key in state.keys() {
            let allowed = matches!(
                key.as_str(),
                "Type" | "Comment" | "InputPath" | "OutputPath" | "QueryLanguage"
            ) || matches!(kind, "Pass" | "Task" | "Wait" | "Map" | "Parallel")
                && matches!(key.as_str(), "Next" | "End")
                || matches!(kind, "Pass" | "Task" | "Map" | "Parallel")
                    && matches!(key.as_str(), "Parameters" | "ResultPath")
                || kind == "Pass" && key == "Result"
                || matches!(kind, "Task" | "Map" | "Parallel")
                    && matches!(key.as_str(), "ResultSelector" | "Retry" | "Catch")
                || kind == "Parallel" && key == "Branches"
                || kind == "Map"
                    && matches!(
                        key.as_str(),
                        "ItemsPath"
                            | "Iterator"
                            | "ItemProcessor"
                            | "ItemSelector"
                            | "ItemBatcher"
                            | "ItemReader"
                            | "ResultWriter"
                            | "MaxConcurrency"
                            | "MaxConcurrencyPath"
                            | "Label" | "ToleratedFailureCount" | "ToleratedFailureCountPath" | "ToleratedFailurePercentage" | "ToleratedFailurePercentagePath"
                    )
                || kind == "Task"
                    && matches!(
                        key.as_str(),
                        "Resource"
                            | "TimeoutSeconds"
                            | "TimeoutSecondsPath"
                            | "HeartbeatSeconds"
                            | "HeartbeatSecondsPath"
                    )
                || kind == "Wait"
                    && matches!(
                        key.as_str(),
                        "Seconds" | "SecondsPath" | "Timestamp" | "TimestampPath"
                    )
                || kind == "Choice" && matches!(key.as_str(), "Choices" | "Default")
                || kind == "Fail"
                    && matches!(key.as_str(), "Error" | "Cause" | "ErrorPath" | "CausePath");
            let allowed = allowed || !matches!(kind, "Succeed" | "Fail") && key == "Assign" || jsonata && (
                kind != "Fail" && key == "Output"
                || matches!(kind, "Task" | "Parallel") && key == "Arguments"
                || kind == "Map" && key == "Items"
            );
            if !allowed {
                return Err(Error::unsupported(&format!("ASL {kind}.{key}")));
            }
        }
        if jsonata {
            if ["InputPath", "OutputPath", "Parameters", "ResultSelector", "ResultPath", "Result",
                "ItemsPath", "MaxConcurrencyPath", "TimeoutSecondsPath", "HeartbeatSecondsPath",
                "SecondsPath", "TimestampPath", "ErrorPath", "CausePath"]
                .iter().any(|key| state.contains_key(*key)) {
                return Err(bad("JSONata states do not support JSONPath data fields"));
            }
            for key in ["Arguments", "Output", "Items", "ItemSelector", "MaxConcurrency",
                "Seconds", "Timestamp", "TimeoutSeconds", "HeartbeatSeconds", "Error", "Cause"] {
                if let Some(value) = state.get(key) {
                    super::jsonata::validate(value, key == "Output" && matches!(kind, "Task" | "Map" | "Parallel"), false)?;
                }
            }
        }
        for key in ["InputPath", "OutputPath", "ResultPath"] {
            if let Some(value) = state.get(key)
                && !value.is_null()
            {
                let path = value
                    .as_str()
                    .ok_or_else(|| bad(format!("{key} must be a path or null")))?;
                if key == "ResultPath" {
                    data::reference(path).map_err(|e| bad(e.message))?;
                } else {
                    data::validate_path(path).map_err(|e| bad(e.message))?;
                }
            }
        }
        for key in ["Parameters", "ResultSelector", "ItemSelector"] {
            if let Some(value) = state.get(key) {
                if jsonata { continue; }
                if !value.is_object() {
                    return Err(bad(format!("{key} must be an object")));
                }
                data::validate_template(value).map_err(|e| {
                    if e.code == "NotImplemented" {
                        e
                    } else {
                        bad(e.message)
                    }
                })?;
            }
        }
        if matches!(kind, "Succeed" | "Fail") {
            terminal = true;
        } else if kind != "Choice" {
            if state.get("Next").is_some() == state.get("End").is_some() {
                return Err(bad(format!(
                    "State {n} requires exactly one of Next or End"
                )));
            }
            if let Some(next) = state.get("Next") {
                transitions.push(
                    next.as_str()
                        .ok_or_else(|| bad("Next must be a state name"))?,
                );
            }
            if let Some(end) = state.get("End") {
                if end != true {
                    return Err(bad("End must be true"));
                }
                terminal = true;
            }
        }
        if matches!(kind, "Task" | "Map" | "Parallel") {
            for key in ["Retry", "Catch"] {
                if let Some(entries) = state.get(key) {
                    let entries = entries
                        .as_array()
                        .ok_or_else(|| bad(format!("{key} must be an array")))?;
                    for (index, entry) in entries.iter().enumerate() {
                        let errors = entry["ErrorEquals"]
                            .as_array()
                            .filter(|v| {
                                !v.is_empty()
                                    && v.iter().all(|e| e.as_str().is_some_and(|v| !v.is_empty()))
                            })
                            .ok_or_else(|| bad("ErrorEquals must list error names"))?;
                        if errors.iter().any(|v| v == "States.ALL")
                            && (errors.len() != 1 || index + 1 != entries.len())
                        {
                            return Err(bad("States.ALL must stand alone in the last handler"));
                        }
                        if key == "Catch" {
                            if jsonata {
                                if entry.get("ResultPath").is_some() { return Err(bad("JSONata Catch does not support ResultPath")); }
                                if let Some(value) = entry.get("Output") { super::jsonata::validate(value, false, true)?; }
                            } else if entry.get("Output").is_some() {
                                return Err(bad("JSONPath Catch does not support Output"));
                            }
                            transitions.push(
                                entry["Next"]
                                    .as_str()
                                    .ok_or_else(|| bad("Catch Next is required"))?,
                            );
                            if let Some(path) = entry.get("ResultPath")
                                && !path.is_null()
                            {
                                data::reference(
                                    path.as_str()
                                        .ok_or_else(|| bad("Invalid catch ResultPath"))?,
                                )
                                .map_err(|e| bad(e.message))?;
                            }
                        } else {
                            for (key, maximum) in [("IntervalSeconds", 99999999), ("MaxDelaySeconds", 31622400)] {
                                if entry.get(key).is_some_and(|v| !positive(v, maximum)) {
                                    return Err(bad(format!("Invalid {key}")));
                                }
                            }
                            if entry
                                .get("MaxAttempts")
                                .is_some_and(|v| !v.as_u64().is_some_and(|v| v <= 99999999))
                            {
                                return Err(bad("Invalid MaxAttempts"));
                            }
                            if entry
                                .get("BackoffRate")
                                .is_some_and(|v| !v.as_f64().is_some_and(|v| v >= 1.0))
                            {
                                return Err(bad("Invalid BackoffRate"));
                            }
                            if entry
                                .get("JitterStrategy")
                                .is_some_and(|v| v != "NONE" && v != "FULL")
                            {
                                return Err(bad("Invalid JitterStrategy"));
                            }
                        }
                    }
                }
            }
        }
        match kind {
            "Task" => {
                if express
                    && state
                        .get("Resource")
                        .and_then(Value::as_str)
                        .is_some_and(callbacks::is_callback)
                {
                    return Err(bad(format!(
                        "Express state machine does not support '.waitForTaskToken' service integration in state {n}"
                    )));
                }
                if express && state.get("Resource").and_then(Value::as_str)
                    .is_some_and(|v| v.ends_with(":ecs:runTask.sync")) {
                    return Err(bad(format!("Express state machine does not support '.sync' service integration in state {n}")));
                }
                task(
                    state
                        .get("Resource")
                        .and_then(Value::as_str)
                        .ok_or_else(|| bad("Task Resource is required"))?,
                )?;
                if state.contains_key("HeartbeatSeconds")
                    || state.contains_key("HeartbeatSecondsPath")
                {
                    if !callbacks::is_callback(state["Resource"].as_str().expect("resource"))
                        && !activities::is_activity(state["Resource"].as_str().expect("resource"))
                    {
                        return Err(Error::unsupported("Heartbeat on a non-callback task"));
                    }
                    if state.contains_key("HeartbeatSeconds")
                        && state.contains_key("HeartbeatSecondsPath")
                    {
                        return Err(bad("Only one heartbeat interval may be supplied"));
                    }
                    if state
                        .get("HeartbeatSeconds")
                        .is_some_and(|v| !(positive(v, 99999999) || jsonata && super::jsonata::expression(v)))
                    {
                        return Err(bad("Invalid task HeartbeatSeconds"));
                    }
                    if let (Some(heartbeat), Some(timeout)) = (
                        state.get("HeartbeatSeconds").and_then(Value::as_u64),
                        state.get("TimeoutSeconds").and_then(Value::as_u64),
                    ) && heartbeat >= timeout
                    {
                        return Err(bad("HeartbeatSeconds must be less than TimeoutSeconds"));
                    }
                    if let Some(path) = state.get("HeartbeatSecondsPath") {
                        data::validate_reference(
                            path.as_str().ok_or_else(|| bad("Invalid heartbeat path"))?,
                        )
                        .map_err(|e| bad(e.message))?;
                    }
                }
                if state
                    .get("TimeoutSeconds")
                    .is_some_and(|v| !(positive(v, 99999999) || jsonata && super::jsonata::expression(v)))
                {
                    return Err(bad("Invalid task TimeoutSeconds"));
                }
                if state.contains_key("TimeoutSeconds") && state.contains_key("TimeoutSecondsPath")
                {
                    return Err(bad("Only one task timeout may be supplied"));
                }
                if let Some(path) = state.get("TimeoutSecondsPath") {
                    data::validate_reference(path.as_str().ok_or_else(|| bad("Invalid timeout path"))?)
                        .map_err(|e| bad(e.message))?;
                }
            }
            "Parallel" => {
                let branches = state
                    .get("Branches")
                    .and_then(Value::as_array)
                    .filter(|branches| !branches.is_empty())
                    .ok_or_else(|| bad("Parallel requires nonempty Branches"))?;
                for branch in branches {
                    graph(branch, depth + 1, express, root_jsonata, &scope)?;
                }
            }
            "Map" => {
                let distributed=state.get("ItemProcessor").is_some_and(|v|v["ProcessorConfig"]["Mode"]=="DISTRIBUTED");
                if distributed && express {
                    return Err(bad("Distributed Map requires a Standard parent"));
                }
                if distributed && jsonata {
                    return Err(Error::unsupported("Distributed Map requires a JSONPath parent"));
                }
                if let Some(batcher)=state.get("ItemBatcher") {if !distributed{return Err(Error::unsupported("ItemBatcher requires Distributed Map"));}super::map_runs::validate_batcher(batcher)?;}
                if let Some(reader)=state.get("ItemReader") {if !distributed{return Err(Error::unsupported("ItemReader requires Distributed Map"));}if state.contains_key("ItemsPath"){return Err(Error::unsupported("Use ReaderConfig.ItemsPointer for S3 JSON selection"));}super::item_reader::validate(reader)?;}
                if let Some(writer)=state.get("ResultWriter") {if !distributed{return Err(Error::unsupported("ResultWriter requires Distributed Map"));}super::result_writer::validate(writer)?;}
                for (key,max,integer) in [("ToleratedFailureCount",u64::MAX as f64,true),("ToleratedFailurePercentage",100.0,false)] {
                    let path_key=format!("{key}Path");
                    if !distributed && (state.contains_key(key) || state.contains_key(&path_key)){return Err(bad("Failure thresholds require Distributed Map"));}
                    if state.contains_key(key) && state.contains_key(&path_key){return Err(bad("Failure threshold value and path are mutually exclusive"));}
                    if let Some(value)=state.get(key) {if value.as_f64().is_none_or(|v|v<0.0 || v>max) || integer && value.as_u64().is_none(){return Err(bad("Invalid failure threshold"));}}
                    if let Some(path)=state.get(&path_key){data::validate_reference(path.as_str().ok_or_else(||bad("Invalid failure threshold path"))?).map_err(|e|bad(e.message))?;}
                }
                if let Some(label)=state.get("Label") {if !distributed || label.as_str().is_none_or(|v|v.is_empty() || v.len()>40 || !v.bytes().all(|c|c.is_ascii_alphanumeric() || matches!(c,b'_'|b'-'))){return Err(bad("Invalid Distributed Map label"));}}

                if state.contains_key("Iterator") == state.contains_key("ItemProcessor") {
                    return Err(bad("Map requires exactly one of Iterator or ItemProcessor"));
                }
                if state.contains_key("Parameters") && state.contains_key("ItemSelector") {
                    return Err(bad(
                        "Map Parameters and ItemSelector are mutually exclusive",
                    ));
                }
                if state.contains_key("MaxConcurrency") && state.contains_key("MaxConcurrencyPath")
                {
                    return Err(bad("Map concurrency value and path are mutually exclusive"));
                }
                if state
                    .get("MaxConcurrency")
                    .is_some_and(|v| !(v.as_u64().is_some_and(|v| v <= if distributed {10000}else{40}) || jsonata && super::jsonata::expression(v)))
                {
                    return Err(bad("Map MaxConcurrency exceeds the processor limit"));
                }
                for key in ["ItemsPath", "MaxConcurrencyPath"] {
                    if let Some(path) = state.get(key) {
                        data::validate_reference(
                            path.as_str().ok_or_else(|| bad(format!("Invalid {key}")))?,
                        )
                        .map_err(|e| bad(e.message))?;
                    }
                }
                let mut processor = state
                    .get("ItemProcessor")
                    .or_else(|| state.get("Iterator"))
                    .and_then(Value::as_object)
                    .ok_or_else(|| bad("Map processor must be a workflow object"))?
                    .clone();
                let mut child_express = express;
                if let Some(config) = processor.remove("ProcessorConfig") {
                    if !state.contains_key("ItemProcessor") {
                        return Err(bad("Iterator cannot contain ProcessorConfig"));
                    }
                    if distributed {
                        child_express = config["ExecutionType"] == "EXPRESS";
                        if !matches!(config["ExecutionType"].as_str(), Some("STANDARD" | "EXPRESS")) || config.as_object().is_none_or(|fields|fields.keys().any(|key|!matches!(key.as_str(),"Mode"|"ExecutionType"))) {return Err(bad("Distributed Map requires STANDARD or EXPRESS child executions"));}
                    } else if config.as_object().is_none_or(|fields| fields.keys().any(|key| key != "Mode")) || config.get("Mode").is_some_and(|mode| mode != "INLINE") {
                        return Err(Error::unsupported("Map processor configuration"));
                    }
                }
                graph(&Value::Object(processor), depth + 1, child_express, root_jsonata, &scope)?;
            }
            "Choice" => {
                let choices = state
                    .get("Choices")
                    .and_then(Value::as_array)
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| bad("Choice requires nonempty Choices"))?;
                for choice in choices {
                    if jsonata {
                        super::jsonata::validate_choice(choice)?;
                    } else {
                        validate_choice(choice, true)?;
                    }
                    transitions.push(
                        choice["Next"]
                            .as_str()
                            .ok_or_else(|| bad("Choice Next is required"))?,
                    );
                }
                if let Some(next) = state.get("Default") {
                    transitions.push(
                        next.as_str()
                            .ok_or_else(|| bad("Default must be a state name"))?,
                    );
                }
            }
            "Wait" => {
                if ["Seconds", "SecondsPath", "Timestamp", "TimestampPath"]
                    .iter()
                    .filter(|k| state.contains_key(**k))
                    .count()
                    != 1
                {
                    return Err(bad("Wait requires exactly one duration or timestamp"));
                }
                if state
                    .get("Seconds")
                    .is_some_and(|v| !(v.as_u64().is_some_and(|v| v <= 99999999) || jsonata && super::jsonata::expression(v)))
                {
                    return Err(bad("Invalid Wait Seconds"));
                }
                if let Some(v) = state.get("Timestamp")
                    && !(jsonata && super::jsonata::expression(v))
                    && !v
                        .as_str()
                        .is_some_and(|v| chrono::DateTime::parse_from_rfc3339(v).is_ok())
                {
                    return Err(bad("Invalid Wait Timestamp"));
                }
                for key in ["SecondsPath", "TimestampPath"] {
                    if let Some(path) = state.get(key) {
                        data::validate_reference(path.as_str().ok_or_else(|| bad("Invalid Wait path"))?)
                            .map_err(|e| bad(e.message))?;
                    }
                }
            }
            "Fail" => {
                for key in ["Error", "Cause"] {
                    let path = format!("{key}Path");
                    if state.contains_key(key) && state.contains_key(&path) {
                        return Err(bad(format!("{key} and {path} are mutually exclusive")));
                    }
                    if state.get(key).is_some_and(|v| !v.is_string()) {
                        return Err(bad(format!("{key} must be a string")));
                    }
                    if let Some(path) = state.get(&path) {
                        data::validate_reference(path.as_str().ok_or_else(|| bad("Invalid failure path"))?)
                            .map_err(|e| bad(e.message))?;
                    }
                }
            }
            _ => {}
        }
        for next in &transitions {
            if !states.contains_key(*next) {
                return Err(bad(format!("State {n} references missing state {next}")));
            }
        }
        edges.insert(n, transitions);
    }
    if !terminal {
        return Err(bad("Workflow requires a terminal state"));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut pending = vec![start];
    while let Some(n) = pending.pop() {
        if seen.insert(n) {
            pending.extend(edges[n].iter().copied());
        }
    }
    if seen.len() != states.len() {
        return Err(bad("Workflow contains unreachable states"));
    }
    Ok(())
}
const COMPARATORS: &[&str] = &[
    "StringEquals",
    "StringLessThan",
    "StringGreaterThan",
    "StringLessThanEquals",
    "StringGreaterThanEquals",
    "StringMatches",
    "NumericEquals",
    "NumericLessThan",
    "NumericGreaterThan",
    "NumericLessThanEquals",
    "NumericGreaterThanEquals",
    "BooleanEquals",
    "TimestampEquals",
    "TimestampLessThan",
    "TimestampGreaterThan",
    "TimestampLessThanEquals",
    "TimestampGreaterThanEquals",
    "IsNull",
    "IsPresent",
    "IsNumeric",
    "IsString",
    "IsBoolean",
    "IsTimestamp",
];
fn validate_choice(choice: &Value, top: bool) -> Result<(), Error> {
    let map = choice
        .as_object()
        .ok_or_else(|| bad("Choice rule must be an object"))?;
    if top && !choice["Next"].is_string() {
        return Err(bad("Choice rule requires Next"));
    }
    let logical = ["And", "Or", "Not"]
        .iter()
        .filter(|k| map.contains_key(**k))
        .copied()
        .collect::<Vec<_>>();
    if !logical.is_empty() {
        if logical.len() != 1
            || map
                .keys()
                .any(|k| k != logical[0] && !(top && matches!(k.as_str(), "Next" | "Assign")) && k != "Comment")
        {
            return Err(bad("Invalid logical choice"));
        }
        if logical[0] == "Not" {
            validate_choice(&choice["Not"], false)?;
        } else {
            for rule in choice[logical[0]]
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| bad("Logical choice needs rules"))?
            {
                validate_choice(rule, false)?;
            }
        }
        return Ok(());
    }
    data::validate_reference(
        choice["Variable"]
            .as_str()
            .ok_or_else(|| bad("Choice Variable is required"))?
            .strip_prefix('$')
            .filter(|v| v.starts_with('$'))
            .unwrap_or(choice["Variable"].as_str().expect("variable")),
    )
    .map_err(|e| bad(e.message))?;
    let comparisons = map
        .keys()
        .filter(|k| !matches!(k.as_str(), "Next" | "Variable" | "Comment") && !(top && k.as_str() == "Assign"))
        .collect::<Vec<_>>();
    if comparisons.len() != 1 {
        return Err(bad("A choice comparison needs exactly one operator"));
    }
    let key = comparisons[0];
    let op = key.strip_suffix("Path").unwrap_or(key);
    if !COMPARATORS.contains(&op) {
        return Err(bad(format!("Unknown choice comparator {key}")));
    }
    let expected = &choice[key];
    if key.ends_with("Path") {
        if op.starts_with("Is") || op == "StringMatches" {
            return Err(bad("Invalid path comparator"));
        }
        data::validate_reference(
            expected
                .as_str()
                .ok_or_else(|| bad("Invalid comparator path"))?,
        )
        .map_err(|e| bad(e.message))?;
    } else if (op.starts_with("Is") || op == "BooleanEquals") && !expected.is_boolean()
        || op.starts_with("Numeric") && !expected.is_number()
        || (op.starts_with("String") || op.starts_with("Timestamp")) && !expected.is_string()
    {
        return Err(bad("Invalid choice comparison value"));
    }
    Ok(())
}
pub(super) fn choice(choice: &Value, input: &Value, context: &Value, variables: &Value) -> Result<bool, Error> {
    for key in ["And", "Or"] {
        if let Some(rules) = choice[key].as_array() {
            for rule in rules {
                let result = self::choice(rule, input, context, variables)?;
                if key == "And" && !result {
                    return Ok(false);
                }
                if key == "Or" && result {
                    return Ok(true);
                }
            }
            return Ok(key == "And");
        }
    }
    if let Some(rule) = choice.get("Not") {
        return self::choice(rule, input, context, variables).map(|v| !v);
    }
    let value = data::select(required(choice, "Variable")?, input, context, variables);
    let (operator, expected) = choice
        .as_object()
        .expect("choice")
        .iter()
        .find(|(k, _)| !matches!(k.as_str(), "Next" | "Variable" | "Comment" | "Assign"))
        .expect("comparison");
    if operator == "IsPresent" {
        return Ok(value.is_ok() == expected.as_bool().expect("boolean"));
    }
    let value = value?;
    let expected = if operator.ends_with("Path") {
        data::select(expected.as_str().expect("path"), input, context, variables)?
    } else {
        expected.clone()
    };
    let operator = operator.strip_suffix("Path").unwrap_or(operator);
    if operator.starts_with("Is") {
        let result = match operator {
            "IsNull" => value.is_null(),
            "IsString" => value.is_string(),
            "IsNumeric" => value.is_number(),
            "IsBoolean" => value.is_boolean(),
            "IsTimestamp" => value
                .as_str()
                .is_some_and(|v| chrono::DateTime::parse_from_rfc3339(v).is_ok()),
            _ => false,
        };
        return Ok(result == expected.as_bool().expect("boolean"));
    }
    if operator == "StringMatches" {
        let Some(value) = value.as_str() else {
            return Ok(false);
        };
        let mut regex = String::from("(?s)^");
        let mut chars = expected.as_str().expect("pattern").chars();
        while let Some(c) = chars.next() {
            if c == '*' {
                regex.push_str(".*");
            } else if c == '\\' {
                regex.push_str(&regex::escape(
                    &chars
                        .next()
                        .ok_or_else(|| {
                            Error::new("States.Runtime", "Invalid StringMatches escape")
                        })?
                        .to_string(),
                ));
            } else {
                regex.push_str(&regex::escape(&c.to_string()));
            }
        }
        regex.push('$');
        return Ok(regex::Regex::new(&regex)
            .map_err(|e| Error::new("States.Runtime", e.to_string()))?
            .is_match(value));
    }
    let comparison = if operator.starts_with("String") {
        value.as_str().zip(expected.as_str()).map(|(a, b)| a.cmp(b))
    } else if operator.starts_with("Numeric") {
        value
            .as_f64()
            .zip(expected.as_f64())
            .and_then(|(a, b)| a.partial_cmp(&b))
    } else if operator.starts_with("Boolean") {
        value
            .as_bool()
            .zip(expected.as_bool())
            .map(|(a, b)| a.cmp(&b))
    } else {
        value
            .as_str()
            .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
            .zip(
                expected
                    .as_str()
                    .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok()),
            )
            .map(|(a, b)| a.cmp(&b))
    };
    let Some(order) = comparison else {
        return Ok(false);
    };
    Ok(if operator.ends_with("LessThanEquals") {
        order.is_le()
    } else if operator.ends_with("GreaterThanEquals") {
        order.is_ge()
    } else if operator.ends_with("LessThan") {
        order.is_lt()
    } else if operator.ends_with("GreaterThan") {
        order.is_gt()
    } else {
        order.is_eq()
    })
}
