use super::forwarding::cookies;
use super::*;
use axum::http::HeaderMap;
use rusqlite::OptionalExtension;

pub(super) struct TargetCookie {
    group: String,
    pub target: Value,
    token: String,
    app_cookie: String,
    duration: i64,
    carried: bool,
}
impl TargetCookie {
    pub fn read(
        db: &Connection,
        ctx: &Context,
        lb: &str,
        group: &Value,
        attributes: &Value,
        headers: &HeaderMap,
    ) -> Result<Option<Self>, Error> {
        if attributes["stickiness.enabled"] != "true" || group["TargetType"] == "lambda" {
            return Ok(None);
        }
        let application = attributes["stickiness.type"] == "app_cookie";
        let app_cookie = if application {
            text(attributes, "stickiness.app_cookie.cookie_name")
        } else {
            ""
        };
        let duration = text(
            attributes,
            if application {
                "stickiness.app_cookie.duration_seconds"
            } else {
                "stickiness.lb_cookie.duration_seconds"
            },
        )
        .parse::<i64>()
        .unwrap_or(86400);
        let token = if application {
            cookies(headers).find(|(name, _)| *name == "AWSALBAPP-0")
        } else {
            cookies(headers)
                .find(|(name, _)| *name == "AWSALBCORS")
                .or_else(|| cookies(headers).find(|(name, _)| *name == "AWSALB"))
        }
        .map(|(_, token)| token)
        .filter(|token| token.len() == 32 && token.bytes().all(|b| b.is_ascii_hexdigit()));
        let now = chrono::Utc::now().timestamp_millis();
        let group = required(group, "TargetGroupArn")?;
        let mut target = None;
        let mut reuse = false;
        if let Some(token) = token {
            if !application || cookies(headers).any(|(name, _)| name == app_cookie) {
                target = db.query_row(
                    "SELECT target FROM elbv2_target_cookies WHERE token=?1 AND account=?2 AND region=?3 AND load_balancer=?4 AND target_group=?5 AND app_cookie=?6 AND expires>?7 AND refreshed>?8 AND refreshed<=?7",
                    params![token,ctx.account,ctx.region,lb,group,app_cookie,now,now-duration*1000], |r| r.get::<_,String>(0),
                ).optional()?;
            }
            // One opaque application cookie retains pins for multiple rule groups.
            reuse = application && db.query_row(
                "SELECT EXISTS(SELECT 1 FROM elbv2_target_cookies WHERE token=?1 AND account=?2 AND region=?3 AND load_balancer=?4 AND app_cookie!='' AND expires>?5)",
                params![token,ctx.account,ctx.region,lb,now], |r| r.get::<_,bool>(0),
            )?;
        }
        let carried = target.is_some();
        Ok(Some(Self {
            group: group.to_owned(),
            target: target
                .map(|v| serde_json::from_str(&v))
                .transpose()?
                .unwrap_or(Value::Null),
            token: if carried || reuse {
                token.expect("carried cookie").to_owned()
            } else {
                uuid::Uuid::new_v4().simple().to_string()
            },
            app_cookie: app_cookie.to_owned(),
            duration,
            carried,
        }))
    }
    pub fn matches(&self, target: &Value) -> bool {
        self.carried && self.target["Id"] == target["Id"] && self.target["Port"] == target["Port"]
    }
    pub fn finish(
        self,
        db: &Connection,
        ctx: &Context,
        lb: &str,
        request: &HeaderMap,
        response: &mut HeaderMap,
    ) -> Result<(), Error> {
        let application = !self.app_cookie.is_empty();
        if application
            && !self.carried
            && !response
                .get_all("set-cookie")
                .iter()
                .filter_map(|v| v.to_str().ok())
                .any(|v| {
                    v.split_once('=')
                        .is_some_and(|(name, _)| name.trim() == self.app_cookie)
                })
        {
            return Ok(());
        }
        let now = chrono::Utc::now().timestamp_millis();
        // Configuration can disappear while a backend is serving this request.
        // Complete its response without resurrecting the deleted group's pin.
        let saved = db.execute(
            "INSERT INTO elbv2_target_cookies(token,account,region,load_balancer,target_group,target,app_cookie,refreshed,expires)
             SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9
             WHERE EXISTS(SELECT 1 FROM elbv2_resources WHERE account=?2 AND region=?3 AND kind='targetgroup' AND arn=?5)
               AND EXISTS(SELECT 1 FROM elbv2_resources WHERE account=?2 AND region=?3 AND kind='loadbalancer' AND arn=?4)
             ON CONFLICT(token,target_group) DO UPDATE SET target=excluded.target,app_cookie=excluded.app_cookie,refreshed=excluded.refreshed,expires=excluded.expires",
            params![self.token,ctx.account,ctx.region,lb,self.group,self.target.to_string(),self.app_cookie,now,now+self.duration*1000],
        )?;
        if saved == 0 {
            return Ok(());
        }
        let expires = chrono::DateTime::from_timestamp_millis(now + 604_800_000)
            .expect("cookie expiry")
            .format("%a, %d %b %Y %H:%M:%S GMT");
        let value = format!("{}; Path=/; Expires={expires}", self.token);
        if application {
            let chrome = request
                .get("user-agent")
                .and_then(|v| v.to_str().ok())
                .and_then(|ua| ua.split_once("Chrome/"))
                .and_then(|(_, version)| version.split('.').next()?.parse::<u32>().ok())
                .is_some_and(|v| v >= 80);
            let cors = if chrome && request.contains_key("origin") {
                "; SameSite=None; Secure"
            } else {
                ""
            };
            response.append(
                "set-cookie",
                format!("AWSALBAPP-0={value}{cors}")
                    .parse()
                    .expect("application cookie"),
            );
        } else {
            response.append(
                "set-cookie",
                format!("AWSALB={value}").parse().expect("target cookie"),
            );
            response.append(
                "set-cookie",
                format!("AWSALBCORS={value}; SameSite=None; Secure")
                    .parse()
                    .expect("target CORS cookie"),
            );
        }
        Ok(())
    }
}
