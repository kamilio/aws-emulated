//! Validate signed IAM AUTH tokens, then let the native engine enforce user ACLs.
use super::*;
use std::sync::Arc;

#[derive(Clone)]
pub(super) struct Identity {
    pub store: Arc<Store>,
    #[cfg(feature = "discovery")]
    pub services: Option<crate::discovery::Discovery>,
}
#[derive(Clone)]
pub(super) struct Cache {
    pub identity: Identity,
    pub context: Context,
    pub group: String,
}
impl Cache {
    // None means ordinary password authentication. An IAM user always gets a
    // substituted password, including on rejection, so its native password is
    // never usable directly through the public listener.
    pub(super) async fn password(&self, username: &[u8], token: &[u8]) -> Option<(String, bool)> {
        let username = std::str::from_utf8(username).ok()?;
        let (user, group, host, serverless) = {
            let db = self.identity.store.lock().ok()?;
            let group = load(&db, &self.context, "replicationgroup", &self.group).ok()?;
            let users = group["UserGroupIds"].as_array()?;
            let users = load(&db, &self.context, "usergroup", users.first()?.as_str()?).ok()?;
            let user = users["UserIds"]
                .as_array()?
                .iter()
                .filter_map(|id| load(&db, &self.context, "user", id.as_str()?).ok())
                .find(|u| u["UserName"] == username)?;
            if user["Authentication"]["Type"] != "iam" {
                return None;
            }
            let host = text(&group["Local"], "Serverless")
                .unwrap_or(&self.group)
                .to_owned();
            let serverless = group["Local"].get("Serverless").is_some();
            (user, group, host, serverless)
        };
        let valid = async {
            if user["Status"] == "deleting" || user["UserId"] != username {
                return None;
            }
            let token = std::str::from_utf8(token).ok()?;
            if token.len() > 16384 {
                return None;
            }
            let url = url::Url::parse(&format!("http://{token}")).ok()?;
            let fields = url.query_pairs().collect::<BTreeMap<_, _>>();
            if fields.get("User").map(|v| v.as_ref()) != Some(username)
                || fields.get("ResourceType").map(|v| v.as_ref())
                    != serverless.then_some("ServerlessCache")
            {
                return None;
            }
            let verified = crate::msk_identity::verify(
                &self.identity.store,
                &self.context,
                &host,
                "ELASTICACHE_IAM",
                token.as_bytes(),
                #[cfg(feature = "discovery")]
                self.identity.services.as_ref(),
            )
            .await
            .ok()?;
            self.authorized(&verified, &group, &user).await.ok()?;
            // Recheck revocation after a remote credential verification.
            let db = self.identity.store.lock().ok()?;
            let current = load(&db, &self.context, "user", username).ok()?;
            if current["Local"]["IamPassword"] != user["Local"]["IamPassword"]
                || current["Authentication"]["Type"] != "iam"
                || current["Status"] == "deleting"
            {
                return None;
            }
            text(&current["Local"], "IamPassword").map(str::to_owned)
        }
        .await;
        Some(match valid {
            Some(password) => (password, true),
            None => (uuid::Uuid::new_v4().simple().to_string(), false),
        })
    }
    async fn authorized(&self, verified: &Value, group: &Value, user: &Value) -> Result<(), Error> {
        let denied = || Error::new("AccessDenied", "IAM cache connection denied");
        if text(verified, "Principal").is_some_and(|v| v.ends_with(":root")) {
            return Ok(());
        }
        let mut caller = self.context.clone();
        caller.endpoint = format!("https://{}", self.group);
        caller.identity = Some(verified["Identity"].clone());
        caller.access_key = required(verified, "AccessKeyId")?.into();
        let identity = caller.identity.as_ref().unwrap();
        if identity["Arn"] != verified["Principal"] {
            return Err(denied());
        }
        let id = if identity["SessionType"] == "Federation" {
            required(identity, "IssuerId")?
        } else {
            required(identity, "UserId")?.split(':').next().unwrap()
        };
        #[allow(unused_mut)]
        let (mut snapshot, local) = {
            let db = self.identity.store.lock()?;
            let local = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='iam_resources')",
                [],
                |r| r.get::<_, bool>(0),
            )?;
            (crate::iam_identity::snapshot(&db, &caller, id)?, local)
        };
        #[cfg(feature = "discovery")]
        if !local {
            snapshot =
                crate::iam_identity::remote(self.identity.services.as_ref(), &caller, id).await?;
        }
        #[cfg(not(feature = "discovery"))]
        let _ = local;
        if !snapshot["Entity"].is_object() {
            return Err(denied());
        }
        let mut conditions = crate::iam_policy::context(&caller, &snapshot["Entity"]);
        conditions.insert("aws:resourceaccount".into(), json!(caller.account));
        let cache = if let Some(name) = text(&group["Local"], "Serverless") {
            load(
                &*self.identity.store.lock()?,
                &caller,
                "serverlesscache",
                name,
            )?
        } else {
            group.clone()
        };
        for resource in [&cache, user] {
            let mut conditions = conditions.clone();
            if let Some(tags) = resource["Tags"].as_object() {
                for (key, value) in tags {
                    conditions.insert(
                        format!("aws:resourcetag/{}", key.to_lowercase()),
                        value.clone(),
                    );
                }
            }
            let arn = required(resource, "ARN")?;
            let mut allowed = false;
            for policy in snapshot["Policies"].as_array().ok_or_else(denied)? {
                let (allow, deny) =
                    crate::iam_policy::evaluate(policy, "elasticache:Connect", arn, &conditions)?;
                if deny {
                    return Err(denied());
                }
                allowed |= allow;
            }
            if !allowed {
                return Err(denied());
            }
            if !snapshot["Boundary"].is_null() {
                let (allow, deny) = crate::iam_policy::evaluate(
                    &snapshot["Boundary"],
                    "elasticache:Connect",
                    arn,
                    &conditions,
                )?;
                if !allow || deny {
                    return Err(denied());
                }
            }
        }
        Ok(())
    }
}
