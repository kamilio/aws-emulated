use super::*;
pub(super) use aws_mock::elbv2_catalog::associations;
use aws_mock::elbv2_catalog::{group_associations, targets_checked};
use std::net::TcpListener;

fn tag_set(value: &Value) -> BTreeSet<(&str, &str)> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .map(|tag| (text(tag, "Key"), text(tag, "Value")))
        .collect()
}
fn action_settings(actions: &Value) -> Value {
    let mut actions = actions.clone();
    for action in actions.as_array_mut().into_iter().flatten() {
        if action.get("Order").is_none() {
            action["Order"] = json!(1);
        }
        if action["Type"] == "forward" {
            let mut groups = aws_mock::elbv2_catalog::forward_groups(action)
                .into_iter()
                .map(|(arn, weight)| json!({"TargetGroupArn":arn,"Weight":weight}))
                .collect::<Vec<_>>();
            groups.sort_by(|a, b| text(a, "TargetGroupArn").cmp(text(b, "TargetGroupArn")));
            let config = action["ForwardConfig"]["TargetGroupStickinessConfig"].clone();
            action
                .as_object_mut()
                .expect("action")
                .remove("TargetGroupArn");
            action["ForwardConfig"] = json!({"TargetGroups":groups});
            if config["Enabled"] == true {
                action["ForwardConfig"]["TargetGroupStickinessConfig"] = config;
            }
        }
        if action["Type"] == "fixed-response" {
            let config = action["FixedResponseConfig"]
                .as_object_mut()
                .expect("fixed response");
            config.entry("ContentType").or_insert(json!("text/plain"));
            config.entry("MessageBody").or_insert(json!(""));
        }
        if action["Type"] == "redirect" {
            let config = action["RedirectConfig"].as_object_mut().expect("redirect");
            for (key, value) in [
                ("Host", "#{host}"),
                ("Path", "/#{path}"),
                ("Port", "#{port}"),
                ("Protocol", "#{protocol}"),
                ("Query", "#{query}"),
            ] {
                config.entry(key).or_insert(json!(value));
            }
        }
    }
    actions
}
pub(super) fn name(input: &Value) -> Result<&str, Error> {
    let name = required(input, "Name")?;
    if name.len() > 32
        || name.starts_with('-')
        || name.ends_with('-')
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(invalid("Invalid resource name"));
    }
    Ok(name)
}
pub(super) fn network(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    lb: &mut Value,
    checked: &Value,
) -> Result<(), Error> {
    let dual = match text(lb, "IpAddressType") {
        "ipv4" => false,
        "dualstack" => true,
        "dualstack-without-public-ipv4" if lb["Type"] == "application" && lb["Scheme"] == "internet-facing" => true,
        _ => return Err(Error::new("InvalidConfigurationRequest", "Invalid IP address type for this load balancer")),
    };
    let missing_ipv6 = || Error::new("InvalidSubnet", "Every dual-stack subnet requires an associated IPv6 CIDR");
    if checked["network"].is_object() {
        if dual && checked["network"]["Ipv6Enabled"] != true {
            return Err(missing_ipv6());
        }
        if lb.get("VpcId").is_some() && lb["VpcId"] != checked["network"]["VpcId"] {
            return Err(Error::new("InvalidConfigurationRequest", "A load balancer cannot move to another VPC"));
        }
        for key in ["VpcId", "AvailabilityZones", "SecurityGroups"] {
            lb[key] = checked["network"][key].clone();
        }
        return Ok(());
    }
    #[cfg(not(feature = "ec2"))]
    {
        let _ = (db, ctx, input, lb);
        return Err(Error::unsupported(
            "Restore EC2 to use the saved local network catalog",
        ));
    }
    #[cfg(feature = "ec2")]
    {
        if input.get("SubnetMappings").is_some() {
            return Err(Error::unsupported("Subnet mappings"));
        }
        let mut subnets = strings(input, "Subnets");
        if dual && subnets.is_empty() {
            subnets = list(lb, "AvailabilityZones").iter().map(|z| text(z, "SubnetId").to_owned()).collect();
        }
        if !subnets.is_empty() {
            let mut zones = BTreeSet::new();
            let mut vpc = None;
            let mut placements = vec![];
            for id in subnets {
                let subnet = ec2::load(db, ctx, "subnet", &id).map_err(|e| invalid(e.message))?;
                if dual && !list(&subnet, "ipv6CidrBlockAssociationSet").iter()
                    .any(|a| a["ipv6CidrBlockState"]["state"] == "associated")
                {
                    return Err(missing_ipv6());
                }
                if !zones.insert(text(&subnet, "availabilityZone").to_owned()) {
                    return Err(invalid("Only one subnet per Availability Zone is allowed"));
                }
                if vpc.as_ref().is_some_and(|id| id != &subnet["vpcId"]) {
                    return Err(invalid("Subnets must belong to one VPC"));
                }
                vpc = Some(subnet["vpcId"].clone());
                placements.push(json!({"ZoneName":subnet["availabilityZone"],"SubnetId":id,"LoadBalancerAddresses":[]}));
            }
            if zones.len() < 2 && lb["Type"] != "network" {
                return Err(invalid(
                    "An application load balancer requires at least two Availability Zones",
                ));
            }
            let vpc = vpc.expect("subnets");
            if lb.get("VpcId").is_some() && lb["VpcId"] != vpc {
                return Err(Error::new("InvalidConfigurationRequest", "A load balancer cannot move to another VPC"));
            }
            lb["VpcId"] = vpc;
            lb["AvailabilityZones"] = json!(placements);
        }
        if !lb["AvailabilityZones"].is_array() {
            return Err(invalid("Subnets are required"));
        }
        if input.get("SecurityGroups").is_some() {
            lb["SecurityGroups"] = input["SecurityGroups"].clone();
        }
        if !lb["SecurityGroups"].is_array() && lb["Type"] == "network" {
            lb["SecurityGroups"] = json!([]);
        }
        if !lb["SecurityGroups"].is_array() {
            let group = ec2::list(db, ctx, "security-group")?
                .into_iter()
                .find(|g| g["vpcId"] == lb["VpcId"] && g["groupName"] == "default")
                .ok_or_else(|| invalid("Default security group is missing"))?;
            lb["SecurityGroups"] = json!([group["groupId"]]);
        }
        for id in strings(lb, "SecurityGroups") {
            let group =
                ec2::load(db, ctx, "security-group", &id).map_err(|e| invalid(e.message))?;
            if group["vpcId"] != lb["VpcId"] {
                return Err(invalid("Security group belongs to a different VPC"));
            }
        }
        Ok(())
    }
}
fn defaults(kind: &str, resource: &Value) -> Value {
    if kind == "targetgroup" && resource["TargetType"] == "lambda" {
        return json!({"lambda.multi_value_headers.enabled":"false"});
    }
    if super::network::is_network(resource) {
        return match kind {
            "loadbalancer" => {
                json!({"deletion_protection.enabled":"false","load_balancing.cross_zone.enabled":"false",
                "access_logs.s3.enabled":"false","access_logs.s3.bucket":"","access_logs.s3.prefix":"",
                "dns_record.client_routing_policy":"any_availability_zone","zonal_shift.config.enabled":"false","secondary_ips.auto_assigned.per_subnet":"0"})
            }
            "targetgroup" => {
                json!({"deregistration_delay.timeout_seconds":"300","deregistration_delay.connection_termination.enabled":"false",
                "proxy_protocol_v2.enabled":"false","preserve_client_ip.enabled":if resource["TargetType"]=="instance" {"true"} else {"false"},
                "stickiness.enabled":"false","stickiness.type":"source_ip","load_balancing.cross_zone.enabled":"use_load_balancer_configuration",
                "target_health_state.unhealthy.connection_termination.enabled":"true","target_health_state.unhealthy.draining_interval_seconds":"0",
                "target_group_health.dns_failover.minimum_healthy_targets.count":"1","target_group_health.dns_failover.minimum_healthy_targets.percentage":"off",
                "target_group_health.unhealthy_state_routing.minimum_healthy_targets.count":"1","target_group_health.unhealthy_state_routing.minimum_healthy_targets.percentage":"off"})
            }
            _ if resource["Protocol"] == "TCP" => json!({"tcp.idle_timeout.seconds":"350"}),
            _ => json!({}),
        };
    }
    match kind {
        "loadbalancer" => json!({
            "deletion_protection.enabled":"false","load_balancing.cross_zone.enabled":"true","zonal_shift.config.enabled":"false",
            "idle_timeout.timeout_seconds":"60","client_keep_alive.seconds":"3600",
            "routing.http2.enabled":"true","routing.http.desync_mitigation_mode":"defensive",
            "routing.http.drop_invalid_header_fields.enabled":"false","routing.http.preserve_host_header.enabled":"false",
            "routing.http.x_amzn_tls_version_and_cipher_suite.enabled":"false","routing.http.xff_client_port.enabled":"false",
            "routing.http.xff_header_processing.mode":"append","waf.fail_open.enabled":"false",
            "access_logs.s3.enabled":"false","access_logs.s3.bucket":"","access_logs.s3.prefix":"",
            "connection_logs.s3.enabled":"false","connection_logs.s3.bucket":"","connection_logs.s3.prefix":"",
            "health_check_logs.s3.enabled":"false","health_check_logs.s3.bucket":"","health_check_logs.s3.prefix":""
        }),
        "targetgroup" => json!({
            "deregistration_delay.timeout_seconds":"300","stickiness.enabled":"false","stickiness.type":"lb_cookie",
            "stickiness.lb_cookie.duration_seconds":"86400","stickiness.app_cookie.duration_seconds":"86400","stickiness.app_cookie.cookie_name":"",
            "load_balancing.cross_zone.enabled":"use_load_balancer_configuration","load_balancing.algorithm.type":"round_robin",
            "load_balancing.algorithm.anomaly_mitigation":"off","slow_start.duration_seconds":"0",
            "target_group_health.dns_failover.minimum_healthy_targets.count":"1","target_group_health.dns_failover.minimum_healthy_targets.percentage":"off",
            "target_group_health.unhealthy_state_routing.minimum_healthy_targets.count":"1","target_group_health.unhealthy_state_routing.minimum_healthy_targets.percentage":"off"
        }),
        _ => json!({"routing.http.response.server.enabled":"true"}),
    }
}
fn attributes(
    kind: &str,
    resource: &Value,
    private: &mut Value,
    input: &Value,
) -> Result<Value, Error> {
    let default = defaults(kind, resource);
    if !private["attributes"].is_object() {
        private["attributes"] = default.clone();
    }
    for attr in list(input, "Attributes") {
        let key = required(&attr, "Key")?;
        let value = required(&attr, "Value").or_else(|error| {
            if attr["Value"] == "" {
                Ok("")
            } else {
                Err(error)
            }
        })?;
        if default.get(key).is_none() {
            return Err(Error::unsupported(&format!("Attribute {key}")));
        }
        let valid = match (kind, key) {
            ("targetgroup", "lambda.multi_value_headers.enabled") => {
                matches!(value, "true" | "false")
            }
            ("loadbalancer", "load_balancing.cross_zone.enabled")
                if resource["Type"] == "network" =>
            {
                matches!(value, "true" | "false")
            }
            (
                "targetgroup",
                "deregistration_delay.connection_termination.enabled"
                | "target_health_state.unhealthy.connection_termination.enabled",
            ) if super::network::is_network(resource) => matches!(value, "true" | "false"),
            ("targetgroup", "preserve_client_ip.enabled")
                if super::network::is_network(resource) =>
            {
                value == "false" || default[key] == value
            }
            ("listener", "tcp.idle_timeout.seconds") if resource["Protocol"] == "TCP" => {
                value.parse::<u64>().is_ok_and(|n| (60..=6000).contains(&n))
            }
            (
                "loadbalancer",
                "deletion_protection.enabled"
                | "routing.http.preserve_host_header.enabled"
                | "routing.http.xff_client_port.enabled"
                | "routing.http2.enabled",
            ) => matches!(value, "true" | "false"),
            ("loadbalancer", "idle_timeout.timeout_seconds") => {
                value.parse::<u64>().is_ok_and(|n| (1..=4000).contains(&n))
            }
            ("loadbalancer", "routing.http.xff_header_processing.mode") => {
                matches!(value, "append" | "preserve" | "remove")
            }
            ("targetgroup", "load_balancing.algorithm.type")
                if !super::network::is_network(resource) =>
            {
                matches!(
                    value,
                    "round_robin" | "least_outstanding_requests" | "weighted_random"
                )
            }
            ("targetgroup", "stickiness.enabled") if !super::network::is_network(resource) => {
                matches!(value, "true" | "false")
            }
            ("targetgroup", "stickiness.type") if !super::network::is_network(resource) => {
                matches!(value, "lb_cookie" | "app_cookie")
            }
            (
                "targetgroup",
                "stickiness.lb_cookie.duration_seconds" | "stickiness.app_cookie.duration_seconds",
            ) if !super::network::is_network(resource) => value
                .parse::<u64>()
                .is_ok_and(|n| (1..=604800).contains(&n)),
            ("targetgroup", "stickiness.app_cookie.cookie_name")
                if !super::network::is_network(resource) =>
            {
                value.len() <= 256
                    && value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
                    && !value.starts_with("AWSALB")
            }
            ("targetgroup", "deregistration_delay.timeout_seconds") => {
                value.parse::<u64>().is_ok_and(|n| n <= 3600)
            }
            ("listener", "routing.http.response.server.enabled") => {
                matches!(value, "true" | "false")
            }
            _ => default.get(key).is_some_and(|v| v == value),
        };
        if !valid {
            return Err(Error::unsupported(&format!("Attribute {key}={value}")));
        }
        private["attributes"][key] = json!(value);
    }
    if private["attributes"]["load_balancing.algorithm.type"] == "weighted_random"
        && private["attributes"]["stickiness.enabled"] == "true"
    {
        return Err(invalid(
            "Weighted random routing cannot be used with target stickiness",
        ));
    }
    if private["attributes"]["stickiness.enabled"] == "true"
        && private["attributes"]["stickiness.type"] == "app_cookie"
        && text(&private["attributes"], "stickiness.app_cookie.cookie_name").is_empty()
    {
        return Err(invalid("Application stickiness requires a cookie name"));
    }
    Ok(
        json!({"Attributes":private["attributes"].as_object().expect("attributes").iter().map(|(key,value)|json!({"Key":key,"Value":value})).collect::<Vec<_>>()}),
    )
}
fn sticky_action(action: &Value, attributes: &Value) -> Result<(), Error> {
    if attributes["stickiness.enabled"] == "true"
        && aws_mock::elbv2_catalog::forward_groups(action).len() > 1
    {
        if attributes["stickiness.type"] == "app_cookie" {
            return Err(invalid(
                "Application stickiness cannot be used with weighted target groups",
            ));
        }
        if action["ForwardConfig"]["TargetGroupStickinessConfig"]["Enabled"] != true {
            return Err(invalid(
                "Sticky targets in a weighted action require target-group stickiness",
            ));
        }
    }
    Ok(())
}
fn health(group: &mut Value, input: &Value, create: bool) -> Result<(), Error> {
    let network = super::network::is_network(group);
    let lambda = group["TargetType"] == "lambda";
    if lambda {
        for key in ["HealthCheckProtocol", "HealthCheckPort"] {
            if input.get(key).is_some() {
                return Err(invalid(format!(
                    "{key} cannot be specified for Lambda targets"
                )));
            }
        }
    }
    for (key, default) in [
        ("HealthCheckProtocol", if network { "TCP" } else { "HTTP" }),
        ("HealthCheckPort", "traffic-port"),
        ("HealthCheckPath", "/"),
    ] {
        if lambda && key != "HealthCheckPath" {
            continue;
        }
        if create || group.get(key).is_none() || input.get(key).is_some() {
            group[key] = json!(input[key].as_str().unwrap_or(default));
        }
    }
    if !lambda
        && !matches!(text(group, "HealthCheckProtocol"), "HTTP" | "HTTPS")
        && !(network && group["HealthCheckProtocol"] == "TCP")
    {
        return Err(Error::unsupported("Health check protocol"));
    }
    let port = text(group, "HealthCheckPort");
    if !lambda && port != "traffic-port" && !port.parse::<u16>().is_ok_and(|p| p > 0) {
        return Err(invalid("Invalid health check port"));
    }
    if !text(group, "HealthCheckPath").starts_with('/') {
        return Err(invalid("Health check path must start with /"));
    }
    if !lambda
        && input.get("HealthCheckEnabled").is_some()
        && !boolean(input, "HealthCheckEnabled", true)?
    {
        return Err(invalid(
            "Health checks cannot be disabled for instance/IP targets",
        ));
    }
    group["HealthCheckEnabled"] = json!(boolean(
        input,
        "HealthCheckEnabled",
        if create {
            !lambda
        } else {
            group["HealthCheckEnabled"].as_bool().unwrap_or(!lambda)
        }
    )?);
    for (key, default, min, max) in [
        (
            "HealthCheckIntervalSeconds",
            if lambda { 35 } else { 30 },
            5,
            300,
        ),
        (
            "HealthCheckTimeoutSeconds",
            if lambda {
                30
            } else if network {
                if group["HealthCheckProtocol"] == "HTTP" {
                    6
                } else {
                    10
                }
            } else {
                5
            },
            2,
            120,
        ),
        ("HealthyThresholdCount", 5, 2, 10),
        ("UnhealthyThresholdCount", 2, 2, 10),
    ] {
        if create || input.get(key).is_some() {
            group[key] = json!(integer(input, key, default, min, max)?);
        }
    }
    if group["HealthCheckProtocol"] == "TCP" {
        if input.get("HealthCheckPath").is_some() || input.get("Matcher").is_some() {
            return Err(invalid(
                "TCP health checks do not use paths or HTTP matchers",
            ));
        }
        let fields = group.as_object_mut().expect("group");
        fields.remove("HealthCheckPath");
        fields.remove("Matcher");
        return Ok(());
    }
    if create || group.get("Matcher").is_none() || input.get("Matcher").is_some() {
        group["Matcher"] = input
            .get("Matcher")
            .cloned()
            .unwrap_or(json!({"HttpCode":if network {"200-399"} else {"200"}}));
    }
    if group["Matcher"].get("GrpcCode").is_some() {
        return Err(Error::unsupported("gRPC health checks"));
    }
    runtime::status_match(required(&group["Matcher"], "HttpCode")?, 200, network)?;
    Ok(())
}
fn actions(
    db: &Connection,
    ctx: &Context,
    lb: &Value,
    input: &Value,
    field: &str,
) -> Result<Value, Error> {
    let mut actions = list(input, field);
    if actions.len() != 1 {
        return Err(Error::unsupported(
            "Exactly one terminal action is supported",
        ));
    }
    let action = &mut actions[0];
    if action.get("Order").is_some() {
        action["Order"] = json!(integer(action, "Order", 1, 1, 50000)?);
    }
    if lb["Type"] == "network" && action["Type"] != "forward" {
        return Err(invalid("Network load balancers require a forward action"));
    }
    match required(action, "Type")? {
        "forward" => {
            if action.get("ForwardConfig").is_some() {
                let mut groups = list(&action["ForwardConfig"], "TargetGroups");
                if groups.is_empty() || groups.len() > 5 {
                    return Err(invalid("Forward actions require one to five target groups"));
                }
                let mut seen = BTreeSet::new();
                for group in &mut groups {
                    if !seen.insert(required(group, "TargetGroupArn")?.to_owned()) {
                        return Err(invalid("Duplicate forward target group"));
                    }
                    group["Weight"] = json!(integer(group, "Weight", 1, 0, 999)?);
                }
                if action.get("TargetGroupArn").is_some()
                    && (groups.len() != 1
                        || action["TargetGroupArn"] != groups[0]["TargetGroupArn"])
                {
                    return Err(invalid("Forward target group ARNs differ"));
                }
                if lb["Type"] == "network" && groups.len() == 1 {
                    action["TargetGroupArn"] = groups[0]["TargetGroupArn"].clone();
                }
                action["ForwardConfig"]["TargetGroups"] = json!(groups);
                if action["ForwardConfig"]
                    .get("TargetGroupStickinessConfig")
                    .is_some()
                {
                    let config = &mut action["ForwardConfig"]["TargetGroupStickinessConfig"];
                    let enabled = boolean(config, "Enabled", false)?;
                    if enabled && lb["Type"] == "network" {
                        return Err(Error::unsupported("Sticky network target-group forwarding"));
                    }
                    if enabled && config.get("DurationSeconds").is_none() {
                        return Err(invalid(
                            "DurationSeconds is required when group stickiness is enabled",
                        ));
                    }
                    if config.get("DurationSeconds").is_some() {
                        config["DurationSeconds"] =
                            json!(integer(config, "DurationSeconds", 1, 1, 604800)?);
                    }
                    config["Enabled"] = json!(enabled);
                }
            } else {
                required(action, "TargetGroupArn")?;
            }
            for (arn, _) in aws_mock::elbv2_catalog::forward_groups(action) {
                let (target, private) = load(db, ctx, "targetgroup", arn)?;
                sticky_action(action, &private["attributes"])?;
                if super::network::is_network(&target) != (lb["Type"] == "network") {
                    return Err(invalid(
                        "Target group protocol does not match the load balancer type",
                    ));
                }
                if target["IpAddressType"] == "ipv6" && lb["IpAddressType"] == "ipv4" {
                    return Err(invalid("IPv6 target groups require a dual-stack load balancer"));
                }
                if target["TargetType"] != "lambda" && target["VpcId"] != lb["VpcId"] {
                    return Err(invalid("Target group and load balancer VPCs differ"));
                }
            }
        }
        "fixed-response" => {
            let config = &action["FixedResponseConfig"];
            let code = required(config, "StatusCode")?
                .parse::<u16>()
                .map_err(|_| invalid("Invalid fixed response status"))?;
            if !(200..=599).contains(&code)
                || (300..=399).contains(&code)
                || text(config, "MessageBody").len() > 1024
            {
                return Err(invalid("Invalid fixed response"));
            }
            if !matches!(
                text(config, "ContentType"),
                "" | "text/plain"
                    | "text/css"
                    | "text/html"
                    | "application/javascript"
                    | "application/json"
            ) {
                return Err(invalid("Invalid fixed response content type"));
            }
        }
        "redirect" => {
            let config = &action["RedirectConfig"];
            if !matches!(text(config, "StatusCode"), "HTTP_301" | "HTTP_302") {
                return Err(invalid("Invalid redirect status"));
            }
            if !matches!(
                text(config, "Protocol"),
                "" | "HTTP" | "HTTPS" | "#{protocol}"
            ) {
                return Err(invalid("Invalid redirect protocol"));
            }
            if !text(config, "Path").is_empty() && !text(config, "Path").starts_with('/') {
                return Err(invalid("Invalid redirect path"));
            }
        }
        _ => return Err(Error::unsupported("Listener action")),
    }
    Ok(json!(actions))
}
fn conditions(input: &Value) -> Result<Value, Error> {
    let mut rows = list(input, "Conditions");
    if rows.is_empty() {
        return Err(invalid("Conditions are required"));
    }
    let mut count = 0;
    for row in &mut rows {
        let config = match required(row, "Field")? {
            "path-pattern" => "PathPatternConfig",
            "host-header" => "HostHeaderConfig",
            "http-request-method" => "HttpRequestMethodConfig",
            "http-header" => "HttpHeaderConfig",
            "query-string" => "QueryStringConfig",
            "source-ip" => "SourceIpConfig",
            _ => return Err(Error::unsupported("Rule condition")),
        };
        if row[config].get("RegexValues").is_some() {
            return Err(Error::unsupported("Regex rule conditions"));
        }
        if row.get(config).is_none() {
            row[config] = json!({"Values":list(row,"Values")});
        }
        let values = list(&row[config], "Values");
        if values.is_empty() || values.len() > 3 {
            return Err(invalid("Each condition requires one to three values"));
        }
        count += values.len();
        if config == "HttpHeaderConfig" {
            required(&row[config], "HttpHeaderName")?;
        }
        if matches!(config, "PathPatternConfig" | "HostHeaderConfig") {
            row["Values"] = json!(values);
        }
    }
    if count > 5 {
        return Err(invalid("At most five condition values are allowed"));
    }
    Ok(json!(rows))
}

fn remove_listener(db: &Connection, ctx: &Context, arn: &str) -> Result<(), Error> {
    for (rule, private) in resources(db, ctx, "rule")? {
        if private["listener"] == arn {
            delete(db, ctx, "rule", required(&rule, "RuleArn")?)?;
        }
    }
    delete(db, ctx, "listener", arn)
}
fn bind_socket(host: &str, port: u16) -> Result<TcpListener, Error> {
    let socket = TcpListener::bind((host, port))
    .map_err(|e| {
        Error::new(
            "InvalidConfigurationRequest",
            format!("Cannot bind local listener: {e}"),
        )
    })?;
    socket
        .set_nonblocking(true)
        .map_err(|e| Error::internal(e.to_string()))?;
    Ok(socket)
}

pub(super) fn bind(
    lb: &Value, listener: &Value, private: &mut Value, native: bool,
) -> Result<Vec<TcpListener>, Error> {
    let port = if native { private["nativePort"].as_u64().unwrap_or(0) } else { listener["Port"].as_u64().expect("port") };
    let socket = bind_socket(required(lb, "DNSName")?, port as u16)?;
    let port = socket.local_addr().map_err(|e| Error::internal(e.to_string()))?.port();
    if native {
        private["nativePort"] = json!(port);
    }
    let mut sockets = vec![socket];
    if lb["IpAddressType"] != "ipv4" {
        sockets.push(bind_socket("::1", port)?);
    }
    Ok(sockets)
}

pub(super) fn prepare_load_balancer(
    app: &App,
    db: &Connection,
    ctx: &Context,
    input: &Value,
    checked: &Value,
) -> Result<(Value, Value, bool), Error> {
    let name = name(input)?;
    if input["Type"]
        .as_str()
        .is_some_and(|v| !matches!(v, "application" | "network"))
    {
        return Err(Error::unsupported(
            "Only application and network load balancers are supported",
        ));
    }
    for k in [
        "CustomerOwnedIpv4Pool",
        "EnablePrefixForIpv6SourceNat",
        "IpamPools",
    ] {
        if input.get(k).is_some() {
            return Err(Error::unsupported(k));
        }
    }
    let scheme = input["Scheme"].as_str().unwrap_or("internet-facing");
    if !matches!(scheme, "internet-facing" | "internal") {
        return Err(invalid("Invalid scheme"));
    }
    let id = uuid::Uuid::new_v4().simple().to_string();
    let bytes = uuid::Uuid::new_v4().into_bytes();
    let address = format!(
        "127.{}.{}.{}",
        128 + bytes[0] % 64,
        bytes[1],
        1 + bytes[2] % 254
    );
    let kind = input["Type"].as_str().unwrap_or("application");
    let prefix = if kind == "network" { "net" } else { "app" };
    let mut lb = json!({"LoadBalancerArn":arn(ctx,&format!("loadbalancer/{prefix}/{name}/{}",&id[..16])),"LoadBalancerName":name,"DNSName":address,"CanonicalHostedZoneId":aws_mock::elbv2_catalog::HOSTED_ZONE,"CreatedTime":chrono::Utc::now().to_rfc3339(),"Scheme":scheme,"Type":kind,"IpAddressType":input["IpAddressType"].as_str().unwrap_or("ipv4"),"State":{"Code":"active"}});
    if checked["network"].is_object() {
        lb["LoadBalancerArn"] = checked["network"]["owner"].clone();
    }
    network(db, ctx, input, &mut lb, checked)?;
    if kind == "network" && !strings(&lb, "SecurityGroups").is_empty() {
        lb["EnforceSecurityGroupInboundRulesOnPrivateLinkTraffic"] = json!("on");
    }
    let requested_tags = tags(input)?;
    if let Some((existing, private)) = resources(db, ctx, "loadbalancer")?
        .into_iter()
        .find(|(lb, _)| lb["LoadBalancerName"] == name)
    {
        let expected_subnets = lb["AvailabilityZones"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|zone| text(zone, "SubnetId"))
            .collect::<BTreeSet<_>>();
        let actual_subnets = existing["AvailabilityZones"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|zone| text(zone, "SubnetId"))
            .collect::<BTreeSet<_>>();
        if ["Scheme", "Type", "IpAddressType", "VpcId"]
            .iter()
            .all(|field| existing[field] == lb[field])
            && expected_subnets == actual_subnets
            && strings(&existing, "SecurityGroups")
                .into_iter()
                .collect::<BTreeSet<_>>()
                == strings(&lb, "SecurityGroups")
                    .into_iter()
                    .collect::<BTreeSet<_>>()
            && tag_set(&private["tags"]) == tag_set(&requested_tags)
        {
            return Ok((existing, private, true));
        }
        return Err(Error::new(
            "DuplicateLoadBalancerName",
            "A load balancer with this name has different settings",
        ));
    }
    let mut private = json!({"tags":requested_tags,"attributes":defaults("loadbalancer", &lb),"network":checked["network"]["token"]});
    if kind == "application"
        && let Some(owner) =
            aws_mock::elbv2_catalog::metrics::default_owner(db, app.services.is_some())?
    {
        private["metricsOwner"] = json!(owner);
    }
    Ok((lb, private, false))
}

pub(super) fn handle(
    app: &Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
    checked: &Value,
) -> Result<Value, Error> {
    let _operation = app
        .load_balancers
        .operations
        .lock()
        .map_err(|_| Error::internal("Listener state is poisoned"))?;
    let mut starts = Vec::new();
    let mut stop_ipv6 = Vec::new();
    let mut stops = vec![];
    let result = {
        let mut db = app.store.lock()?;
        let tx = db.transaction()?;
        let result = match action {
            "DescribeLoadBalancers"
            | "DescribeTargetGroups"
            | "DescribeListeners"
            | "DescribeRules" => {
                let (kind, field, selector, name_field) = match action {
                    "DescribeLoadBalancers" => (
                        "loadbalancer",
                        "LoadBalancers",
                        "LoadBalancerArns",
                        "LoadBalancerName",
                    ),
                    "DescribeTargetGroups" => (
                        "targetgroup",
                        "TargetGroups",
                        "TargetGroupArns",
                        "TargetGroupName",
                    ),
                    "DescribeListeners" => ("listener", "Listeners", "ListenerArns", ""),
                    _ => ("rule", "Rules", "RuleArns", ""),
                };
                let selected = strings(input, selector);
                let names = strings(input, "Names");
                let mut rows = resources(&tx, ctx, kind)?;
                for arn in &selected {
                    load(&tx, ctx, kind, arn)?;
                }
                for name in &names {
                    if !rows.iter().any(|(v, _)| v[name_field] == *name) {
                        return Err(missing(kind));
                    }
                }
                if let Some(lb) = input["LoadBalancerArn"].as_str() {
                    load(&tx, ctx, "loadbalancer", lb)?;
                }
                if let Some(listener) = input["ListenerArn"].as_str() {
                    let (row, _) = load(&tx, ctx, "listener", listener)?;
                    if action == "DescribeRules" && super::network::is_network(&row) {
                        return Err(invalid("Network listeners do not support routing rules"));
                    }
                }
                rows.retain(|(v, p)| {
                    (selected.is_empty() || selected.iter().any(|a| v[key(kind)] == *a))
                        && (names.is_empty() || names.iter().any(|n| v[name_field] == *n))
                        && (kind != "listener"
                            || input.get("LoadBalancerArn").is_none()
                            || v["LoadBalancerArn"] == input["LoadBalancerArn"])
                        && (kind != "rule"
                            || input.get("ListenerArn").is_none()
                            || p["listener"] == input["ListenerArn"])
                });
                let mut documents = vec![];
                let mut groups = (kind == "targetgroup").then(|| group_associations(&tx, ctx)).transpose()?;
                for (mut doc, _) in rows {
                    if let Some(groups) = &mut groups {
                        doc["LoadBalancerArns"] =
                            json!(groups.remove(required(&doc, "TargetGroupArn")?).unwrap_or_default());
                        if input.get("LoadBalancerArn").is_some()
                            && !list(&doc, "LoadBalancerArns").contains(&input["LoadBalancerArn"])
                        {
                            continue;
                        }
                    }
                    if kind == "listener" {
                        doc = super::tls::public_listener(doc);
                    }
                    documents.push(doc);
                }
                if kind == "rule" {
                    documents
                        .sort_by_key(|v| text(v, "Priority").parse::<u32>().unwrap_or(u32::MAX));
                }
                page(ctx, action, input, field, documents)?
            }
            "DeleteLoadBalancer" => {
                let arn = required(input, "LoadBalancerArn")?;
                #[cfg(feature = "ec2")]
                if tx.query_row("SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc-endpoint-service' AND EXISTS(SELECT 1 FROM json_each(document,'$.networkLoadBalancerArnSet') WHERE value=?3))",params![ctx.account,ctx.region,arn],|r|r.get::<_,bool>(0))? {
                    return Err(Error::new("ResourceInUse", "Load balancer is associated with a VPC endpoint service"));
                }
                match load(&tx, ctx, "loadbalancer", arn) {
                    Err(e) if e.code == "LoadBalancerNotFound" => {}
                    Err(e) => return Err(e),
                    Ok((_, private)) => {
                        if private["attributes"]["deletion_protection.enabled"] == "true" {
                            return Err(Error::new(
                                "OperationNotPermitted",
                                "Deletion protection is enabled",
                            ));
                        }
                        for (listener, _) in resources(&tx, ctx, "listener")? {
                            if listener["LoadBalancerArn"] == arn {
                                let id = required(&listener, "ListenerArn")?;
                                remove_listener(&tx, ctx, id)?;
                                stops.push(id.to_owned());
                            }
                        }
                        delete(&tx, ctx, "loadbalancer", arn)?;
                    }
                }
                json!({})
            }
            "SetSecurityGroups" | "SetSubnets" | "SetIpAddressType" => {
                let (mut lb, mut private) = load(
                    &tx,
                    ctx,
                    "loadbalancer",
                    required(input, "LoadBalancerArn")?,
                )?;
                if action == "SetSecurityGroups" && lb["Type"] == "network" {
                    let had_groups = !strings(&lb, "SecurityGroups").is_empty();
                    let has_groups = !strings(input, "SecurityGroups").is_empty();
                    if had_groups != has_groups {
                        return Err(Error::new(
                            "InvalidConfigurationRequest",
                            "Network load balancers must retain their initial use of security groups",
                        ));
                    }
                }
                let was_ipv4 = lb["IpAddressType"] == "ipv4";
                if action == "SetIpAddressType" {
                    lb["IpAddressType"] = json!(required(input, "IpAddressType")?);
                }
                network(&tx, ctx, input, &mut lb, checked)?;
                if let Some(units) = private["capacity"]["units"].as_i64() {
                    super::capacity::validate(&lb, units)?;
                }
                if checked["network"].is_object() {
                    private["network"] = checked["network"]["token"].clone();
                }
                if !was_ipv4 && lb["IpAddressType"] == "ipv4" {
                    let arn = required(&lb, "LoadBalancerArn")?;
                    for (group, balancers) in group_associations(&tx, ctx)? {
                        if balancers.contains(arn)
                            && load(&tx, ctx, "targetgroup", &group)?.0["IpAddressType"] == "ipv6"
                        {
                            return Err(Error::new("InvalidConfigurationRequest",
                                "Detach IPv6 target groups before switching to IPv4"));
                        }
                    }
                }
                if was_ipv4 != (lb["IpAddressType"] == "ipv4") {
                    for (listener, state) in resources(&tx, ctx, "listener")? {
                        if listener["LoadBalancerArn"] != lb["LoadBalancerArn"] {
                            continue;
                        }
                        if was_ipv4 {
                            let port = state["nativePort"].as_u64().or_else(|| listener["Port"].as_u64())
                                .ok_or_else(|| Error::internal("Missing listener port"))?;
                            starts.push((listener, bind_socket("::1", port as u16)?));
                        } else {
                            stop_ipv6.push(required(&listener, "ListenerArn")?.to_owned());
                        }
                    }
                }
                if let Some(value) =
                    input.get("EnforceSecurityGroupInboundRulesOnPrivateLinkTraffic")
                {
                    if action != "SetSecurityGroups"
                        || lb["Type"] != "network"
                        || strings(&lb, "SecurityGroups").is_empty()
                        || !matches!(value.as_str(), Some("on" | "off"))
                    {
                        return Err(invalid(
                            "PrivateLink inbound enforcement requires a network load balancer with security groups and on/off",
                        ));
                    }
                    lb["EnforceSecurityGroupInboundRulesOnPrivateLinkTraffic"] = value.clone();
                }
                save(&tx, ctx, "loadbalancer", &lb, &private)?;
                let key = match action {
                    "SetSecurityGroups" => "SecurityGroupIds",
                    "SetSubnets" => "AvailabilityZones",
                    _ => "IpAddressType",
                };
                let mut response =
                    json!({key:lb[if key=="SecurityGroupIds"{"SecurityGroups"}else{key}]});
                if action == "SetSecurityGroups"
                    && let Some(value) =
                        lb.get("EnforceSecurityGroupInboundRulesOnPrivateLinkTraffic")
                {
                    response["EnforceSecurityGroupInboundRulesOnPrivateLinkTraffic"] =
                        value.clone();
                }
                response
            }
            "DescribeCapacityReservation" | "ModifyCapacityReservation" => {
                super::capacity::reservation(&tx, ctx, input, action == "ModifyCapacityReservation")?
            }
            "CreateTargetGroup" => {
                let name = name(input)?;
                let kind = input["TargetType"].as_str().unwrap_or("instance");
                if !matches!(kind, "instance" | "ip" | "lambda") {
                    return Err(Error::unsupported("Target type"));
                }
                if input["ProtocolVersion"]
                    .as_str()
                    .is_some_and(|v| !matches!(v, "" | "HTTP1"))
                    || input.get("TargetControlPort").is_some()
                {
                    return Err(Error::unsupported(
                        "Target group protocol version or control port",
                    ));
                }
                let id = uuid::Uuid::new_v4().simple().to_string();
                let mut group = json!({"TargetGroupArn":arn(ctx,&format!("targetgroup/{name}/{}",&id[..16])),"TargetGroupName":name,"TargetType":kind,"LoadBalancerArns":[]});
                if kind == "lambda" {
                    for key in [
                        "Protocol",
                        "Port",
                        "VpcId",
                        "ProtocolVersion",
                        "IpAddressType",
                    ] {
                        if input.get(key).is_some() {
                            return Err(invalid(format!(
                                "{key} cannot be specified for Lambda targets"
                            )));
                        }
                    }
                } else {
                    let protocol = required(input, "Protocol")?;
                    if !matches!(protocol, "HTTP" | "HTTPS" | "TCP" | "TLS") {
                        return Err(Error::unsupported("Target protocol"));
                    }
                    let vpc = required(input, "VpcId")?;
                    if checked["network"].is_object() {
                        if checked["network"]["VpcId"] != vpc {
                            return Err(invalid("Target group VPC changed"));
                        }
                        group["TargetGroupArn"] = checked["network"]["owner"].clone();
                    } else {
                        #[cfg(feature = "ec2")]
                        ec2::load(&tx, ctx, "vpc", vpc)?;
                        #[cfg(not(feature = "ec2"))]
                        return Err(Error::unsupported(
                            "Restore EC2 to use the saved local network catalog",
                        ));
                    }
                    group["Protocol"] = json!(protocol);
                    group["ProtocolVersion"] = json!("HTTP1");
                    group["Port"] = json!(integer(input, "Port", 0, 1, 65535)?);
                    group["VpcId"] = json!(vpc);
                    let family = input["IpAddressType"].as_str().unwrap_or("ipv4");
                    if !matches!(family, "ipv4" | "ipv6") {
                        return Err(invalid("Invalid target group IP address type"));
                    }
                    group["IpAddressType"] = json!(family);
                }
                if super::network::is_network(&group) {
                    if input["ProtocolVersion"]
                        .as_str()
                        .is_some_and(|v| !v.is_empty())
                    {
                        return Err(invalid("Network target groups do not use ProtocolVersion"));
                    }
                    group
                        .as_object_mut()
                        .expect("group")
                        .remove("ProtocolVersion");
                }
                health(&mut group, input, true)?;
                let requested_tags = tags(input)?;
                if let Some((mut existing, private)) = resources(&tx, ctx, "targetgroup")?
                    .into_iter()
                    .find(|(g, _)| g["TargetGroupName"] == name)
                {
                    if group
                        .as_object()
                        .expect("group")
                        .iter()
                        .all(|(key, value)| {
                            matches!(key.as_str(), "TargetGroupArn" | "LoadBalancerArns")
                                || existing[key] == *value
                        })
                        && tag_set(&private["tags"]) == tag_set(&requested_tags)
                    {
                        existing["LoadBalancerArns"] = json!(associations(
                            &tx,
                            ctx,
                            required(&existing, "TargetGroupArn")?
                        )?);
                        return Ok(json!({"TargetGroups":[existing]}));
                    }
                    return Err(Error::new(
                        "DuplicateTargetGroupName",
                        "A target group with this name has different settings",
                    ));
                }
                save(
                    &tx,
                    ctx,
                    "targetgroup",
                    &group,
                    &json!({"tags":requested_tags,"attributes":defaults("targetgroup", &group),"targets":[],"network":checked["network"]["token"]}),
                )?;
                json!({"TargetGroups":[group]})
            }
            "ModifyTargetGroup" => {
                let (mut group, mut private) =
                    load(&tx, ctx, "targetgroup", required(input, "TargetGroupArn")?)?;
                let previous = group["HealthCheckEnabled"].clone();
                health(&mut group, input, false)?;
                if group["TargetType"] == "lambda" && group["HealthCheckEnabled"] != previous {
                    for target in private["targets"].as_array_mut().expect("targets") {
                        target["generation"] = json!(uuid::Uuid::new_v4().to_string());
                        target["nextCheck"] = json!(0);
                        target["successes"] = json!(0);
                        target["failures"] = json!(0);
                        if target.get("removeAt").is_none() {
                            target["health"] =
                                json!({"State":"initial","Reason":"Elb.InitialHealthChecking"});
                        }
                    }
                }
                save(&tx, ctx, "targetgroup", &group, &private)?;
                group["LoadBalancerArns"] =
                    json!(associations(&tx, ctx, required(&group, "TargetGroupArn")?)?);
                json!({"TargetGroups":[group]})
            }
            "DeleteTargetGroup" => {
                let id = required(input, "TargetGroupArn")?;
                let asg_table: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='autoscaling_groups')",[],|r|r.get(0))?;
                let asg_attached = asg_table && tx.query_row("SELECT EXISTS(SELECT 1 FROM autoscaling_groups, json_each(json_extract(document,'$.TargetGroupARNs')) WHERE account=?1 AND region=?2 AND json_each.value=?3)",params![ctx.account,ctx.region,id],|r|r.get::<_,bool>(0))?;
                let ecs_table: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='ecs_services')",[],|r|r.get(0))?;
                let ecs_attached = ecs_table && (tx.query_row("SELECT EXISTS(SELECT 1 FROM ecs_services s, json_each(s.document,'$.loadBalancers') b WHERE s.account=?1 AND s.region=?2 AND json_extract(s.document,'$.status')!='INACTIVE' AND (json_extract(b.value,'$.targetGroupArn')=?3 OR json_extract(b.value,'$.advancedConfiguration.alternateTargetGroupArn')=?3))",params![ctx.account,ctx.region,id],|r|r.get::<_,bool>(0))?
                    || tx.query_row("SELECT EXISTS(SELECT 1 FROM ecs_tasks t, json_each(t.internal,'$.loadBalancers') b WHERE t.account=?1 AND t.region=?2 AND json_extract(t.internal,'$.cleaned')=0 AND (json_extract(b.value,'$.targetGroupArn')=?3 OR json_extract(b.value,'$.advancedConfiguration.alternateTargetGroupArn')=?3))",params![ctx.account,ctx.region,id],|r|r.get::<_,bool>(0))?);
                let remote_asg_attached = tx.query_row("SELECT EXISTS(SELECT 1 FROM elbv2_autoscaling_references r, json_each(r.request,'$.groups') g WHERE r.account=?1 AND r.region=?2 AND r.released=0 AND g.value=?3)",params![ctx.account,ctx.region,id],|r|r.get::<_,bool>(0))?;
                let remote_ecs_attached = tx.query_row("SELECT EXISTS(SELECT 1 FROM elbv2_ecs_references r, json_each(r.request,'$.groups') g WHERE r.account=?1 AND r.region=?2 AND r.released=0 AND g.value=?3)",params![ctx.account,ctx.region,id],|r|r.get::<_,bool>(0))?;
                if asg_attached || remote_asg_attached || ecs_attached || remote_ecs_attached || !associations(&tx, ctx, id)?.is_empty() {
                    return Err(Error::new(
                        "ResourceInUse",
                        "Target group is referenced by a listener, rule or service",
                    ));
                }
                delete(&tx, ctx, "targetgroup", id)?;
                json!({})
            }
            "CreateListener" | "ModifyListener" => {
                let creating = action == "CreateListener";
                let (mut listener, mut private) = if creating {
                    (
                        json!({"LoadBalancerArn":required(input,"LoadBalancerArn")?}),
                        json!({"tags":tags(input)?,"attributes":{}}),
                    )
                } else {
                    load(&tx, ctx, "listener", required(input, "ListenerArn")?)?
                };
                let old_port = listener["Port"].clone();
                let old_protocol = listener["Protocol"].clone();
                let lb_id = required(&listener, "LoadBalancerArn")?;
                let (lb, lb_private) = load(&tx, ctx, "loadbalancer", lb_id)?;
                if input.get("MutualAuthentication").is_some() {
                    return Err(Error::unsupported("MutualAuthentication"));
                }
                if creating || input.get("Protocol").is_some() {
                    let protocol = required(input, "Protocol")?;
                    if !(if lb["Type"] == "network" {
                        matches!(protocol, "TCP" | "TLS")
                    } else {
                        matches!(protocol, "HTTP" | "HTTPS")
                    }) {
                        return Err(Error::unsupported(
                            "Listener protocol for this load balancer type",
                        ));
                    }
                    if protocol == "TLS" && lb_private["capacity"]["units"].as_i64().unwrap_or(0) > 0 {
                        return Err(Error::new("InvalidConfigurationRequest", "Network capacity reservations cannot be combined with TLS listeners"));
                    }
                    listener["Protocol"] = json!(protocol);
                }
                if creating || (lb["Type"] == "network" && old_protocol != listener["Protocol"]) {
                    private["attributes"] = defaults("listener", &listener);
                }
                super::tls::validate(&tx, ctx, &mut listener, input, &checked["certificates"])?;
                super::certificate_catalog::save(&mut private, &checked["certificates"]);
                if creating || input.get("Port").is_some() {
                    listener["Port"] = json!(integer(input, "Port", 0, 1, 65535)?);
                }
                if creating || input.get("DefaultActions").is_some() {
                    listener["DefaultActions"] = actions(&tx, ctx, &lb, input, "DefaultActions")?;
                }
                if lb["Type"] == "network" {
                    let mut protocols = BTreeSet::new();
                    for (arn, _) in
                        aws_mock::elbv2_catalog::forward_groups(&listener["DefaultActions"][0])
                    {
                        let (target, _) = load(&tx, ctx, "targetgroup", arn)?;
                        protocols.insert(required(&target, "Protocol")?.to_owned());
                        if listener["Protocol"] == "TCP" && target["Protocol"] != "TCP" {
                            return Err(invalid("TCP listeners require TCP target groups"));
                        }
                    }
                    if protocols.len() > 1 {
                        return Err(invalid(
                            "Network listener target groups must use the same protocol",
                        ));
                    }
                }
                if creating {
                    listener["ListenerArn"] = json!(arn(
                        ctx,
                        &format!(
                            "listener/{}/{}",
                            required(&lb, "LoadBalancerArn")?
                                .split_once("loadbalancer/")
                                .expect("ARN")
                                .1,
                            &uuid::Uuid::new_v4().simple().to_string()[..16]
                        )
                    ));
                }
                if creating && checked["certificates"].is_object() {
                    listener["ListenerArn"] = checked["certificates"]["owner"].clone();
                }
                for (other, _) in resources(&tx, ctx, "listener")? {
                    if other["LoadBalancerArn"] == listener["LoadBalancerArn"]
                        && other["Port"] == listener["Port"]
                        && other["ListenerArn"] != listener["ListenerArn"]
                    {
                        if creating
                            && other["Protocol"] == listener["Protocol"]
                            && other["Certificates"][0] == listener["Certificates"][0]
                            && other["SslPolicy"] == listener["SslPolicy"]
                            && action_settings(&other["DefaultActions"])
                                == action_settings(&listener["DefaultActions"])
                        {
                            return Ok(json!({"Listeners":[super::tls::public_listener(other)]}));
                        }
                        return Err(Error::new(
                            "DuplicateListener",
                            "Listener port already exists with different settings",
                        ));
                    }
                }
                if creating || old_port != listener["Port"] {
                    private.as_object_mut().expect("listener state").remove("nativePort");
                    for socket in bind(&lb, &listener, &mut private, app.native_aws)? {
                        starts.push((listener.clone(), socket));
                    }
                }
                save(&tx, ctx, "listener", &listener, &private)?;
                if lb["Type"] != "network" {
                    let rule_arn = required(&listener, "ListenerArn")?.replacen(
                        ":listener/",
                        ":listener-rule/",
                        1,
                    ) + "/default";
                    let rule = json!({"RuleArn":rule_arn,"Priority":"default","Conditions":[],"Actions":listener["DefaultActions"],"IsDefault":true});
                    save(
                        &tx,
                        ctx,
                        "rule",
                        &rule,
                        &json!({"listener":listener["ListenerArn"],"tags":[]}),
                    )?;
                }
                json!({"Listeners":[super::tls::public_listener(listener)]})
            }
            "DeleteListener" => {
                let id = required(input, "ListenerArn")?;
                remove_listener(&tx, ctx, id)?;
                stops.push(id.to_owned());
                json!({})
            }
            "CreateRule" | "ModifyRule" => {
                if input.get("Transforms").is_some() {
                    return Err(Error::unsupported("Rule transforms"));
                }
                let creating = action == "CreateRule";
                let (mut rule, private) = if creating {
                    (
                        json!({"IsDefault":false}),
                        json!({"listener":required(input,"ListenerArn")?,"tags":tags(input)?}),
                    )
                } else {
                    load(&tx, ctx, "rule", required(input, "RuleArn")?)?
                };
                if rule["IsDefault"] == true {
                    return Err(Error::new(
                        "OperationNotPermitted",
                        "Modify the listener to change its default rule",
                    ));
                }
                let listener_id = required(&private, "listener")?;
                let (listener, _) = load(&tx, ctx, "listener", listener_id)?;
                let (lb, _) = load(
                    &tx,
                    ctx,
                    "loadbalancer",
                    required(&listener, "LoadBalancerArn")?,
                )?;
                if lb["Type"] == "network" {
                    return Err(invalid("Network listeners do not support routing rules"));
                }
                if creating {
                    let priority = integer(input, "Priority", 0, 1, 50000)?.to_string();
                    if resources(&tx, ctx, "rule")?
                        .iter()
                        .any(|(r, p)| p["listener"] == listener_id && r["Priority"] == priority)
                    {
                        return Err(Error::new("PriorityInUse", "Rule priority is in use"));
                    }
                    rule["Priority"] = json!(priority);
                    rule["RuleArn"] = json!(
                        listener_id.replacen(":listener/", ":listener-rule/", 1)
                            + "/"
                            + &uuid::Uuid::new_v4().simple().to_string()[..16]
                    );
                }
                if creating || input.get("Conditions").is_some() {
                    rule["Conditions"] = conditions(input)?;
                }
                if creating || input.get("Actions").is_some() {
                    rule["Actions"] = actions(&tx, ctx, &lb, input, "Actions")?;
                }
                save(&tx, ctx, "rule", &rule, &private)?;
                json!({"Rules":[rule]})
            }
            "DeleteRule" => {
                let id = required(input, "RuleArn")?;
                match load(&tx, ctx, "rule", id) {
                    Ok((rule, _)) if rule["IsDefault"] == true => {
                        return Err(Error::new(
                            "OperationNotPermitted",
                            "Cannot delete the default rule",
                        ));
                    }
                    Err(e) if e.code != "RuleNotFound" => return Err(e),
                    _ => {}
                }
                delete(&tx, ctx, "rule", id)?;
                json!({})
            }
            "SetRulePriorities" => {
                let changes = list(input, "RulePriorities");
                let mut rows = resources(&tx, ctx, "rule")?;
                let mut changed = BTreeSet::new();
                for change in changes {
                    let id = required(&change, "RuleArn")?;
                    if !changed.insert(id.to_owned()) {
                        return Err(invalid("Duplicate rule"));
                    }
                    let row = rows
                        .iter_mut()
                        .find(|(r, _)| r["RuleArn"] == id)
                        .ok_or_else(|| missing("rule"))?;
                    if row.0["IsDefault"] == true {
                        return Err(Error::new(
                            "OperationNotPermitted",
                            "Cannot reprioritize default rule",
                        ));
                    }
                    row.0["Priority"] =
                        json!(integer(&change, "Priority", 0, 1, 50000)?.to_string());
                }
                let mut priorities = BTreeSet::new();
                let mut result = vec![];
                for (rule, private) in rows {
                    if !priorities.insert((
                        text(&private, "listener").to_owned(),
                        text(&rule, "Priority").to_owned(),
                    )) {
                        return Err(Error::new("PriorityInUse", "Rule priority is in use"));
                    }
                    if changed.contains(text(&rule, "RuleArn")) {
                        save(&tx, ctx, "rule", &rule, &private)?;
                        result.push(rule);
                    }
                }
                json!({"Rules":result})
            }
            "RegisterTargets" | "DeregisterTargets" | "DescribeTargetHealth" => {
                targets_checked(&tx, ctx, action, input, &checked["targets"])?
            }

            "DescribeLoadBalancerAttributes"
            | "ModifyLoadBalancerAttributes"
            | "DescribeTargetGroupAttributes"
            | "ModifyTargetGroupAttributes"
            | "DescribeListenerAttributes"
            | "ModifyListenerAttributes" => {
                let kind = if action.contains("LoadBalancer") {
                    "loadbalancer"
                } else if action.contains("TargetGroup") {
                    "targetgroup"
                } else {
                    "listener"
                };
                let (doc, mut private) = load(&tx, ctx, kind, required(input, key(kind))?)?;
                let result = attributes(
                    kind,
                    &doc,
                    &mut private,
                    if action.starts_with("Modify") {
                        input
                    } else {
                        &Value::Null
                    },
                )?;
                if action.starts_with("Modify") {
                    if kind == "targetgroup" {
                        for kind in ["listener", "rule"] {
                            for (resource, _) in resources(&tx, ctx, kind)? {
                                for action in list(
                                    &resource,
                                    if kind == "listener" {
                                        "DefaultActions"
                                    } else {
                                        "Actions"
                                    },
                                ) {
                                    if aws_mock::elbv2_catalog::forward_groups(&action)
                                        .iter()
                                        .any(|(arn, _)| *arn == text(&doc, "TargetGroupArn"))
                                    {
                                        sticky_action(&action, &private["attributes"])?;
                                    }
                                }
                            }
                        }
                    }
                    save(&tx, ctx, kind, &doc, &private)?;
                }
                result
            }
            "AddTags" | "RemoveTags" | "DescribeTags" => {
                let mut result = vec![];
                for id in strings(input, "ResourceArns") {
                    let kind = if id.contains(":loadbalancer/") {
                        "loadbalancer"
                    } else if id.contains(":targetgroup/") {
                        "targetgroup"
                    } else if id.contains(":listener/") {
                        "listener"
                    } else {
                        "rule"
                    };
                    let (doc, mut private) = load(&tx, ctx, kind, &id)?;
                    let mut rows = list(&private, "tags");
                    if action == "AddTags" {
                        for tag in list(&json!({"Tags":tags(input)?}), "Tags") {
                            rows.retain(|t| t["Key"] != tag["Key"]);
                            rows.push(tag);
                        }
                        tags(&json!({"Tags":rows}))?;
                    } else if action == "RemoveTags" {
                        let keys = strings(input, "TagKeys");
                        rows.retain(|t| !keys.iter().any(|key| t["Key"] == *key));
                    }
                    if action != "DescribeTags" {
                        private["tags"] = json!(rows);
                        save(&tx, ctx, kind, &doc, &private)?;
                    } else {
                        result.push(json!({"ResourceArn":id,"Tags":rows}));
                    }
                }
                if action == "DescribeTags" {
                    json!({"TagDescriptions":result})
                } else {
                    json!({})
                }
            }
            "DescribeSSLPolicies" => super::tls::policies(ctx, input)?,
            "AddListenerCertificates"
            | "RemoveListenerCertificates"
            | "DescribeListenerCertificates" => {
                super::tls::update_certificates(&tx, ctx, action, input, &checked["certificates"])?
            }
            "DescribeAccountLimits" => {
                json!({"Limits":[{"Name":"application-load-balancers","Max":"50"},{"Name":"target-groups","Max":"3000"},{"Name":"listeners-per-application-load-balancer","Max":"50"},{"Name":"rules-per-application-load-balancer","Max":"100"}]})
            }
            _ => return Err(Error::unsupported(action)),
        };
        tx.commit()?;
        result
    };
    for arn in stops {
        app.load_balancers.stop(&arn)?;
    }
    for arn in stop_ipv6 {
        app.load_balancers.stop_family(&arn, true)?;
    }
    for (listener, socket) in starts {
        app.load_balancers
            .start(app, ctx.clone(), &listener, socket)?;
    }
    Ok(result)
}
