//! Render active run snapshots into normal Agent-evaluated feature flag variants.
use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(super) fn active(
    db: &Connection,
    ctx: &Context,
    env: &str,
    profile: &str,
) -> Result<Vec<Value>, Error> {
    let application = env.split('/').nth(1).unwrap_or_default();
    let environment = env.rsplit('/').next().unwrap_or_default();
    let profile = profile.rsplit('/').next().unwrap_or_default();
    let mut stmt=db.prepare("SELECT document FROM appconfig_runs WHERE account=?1 AND region=?2 AND json_extract(document,'$.Status')='RUNNING' AND json_extract(document,'$.ExperimentDefinitionSnapshot.ApplicationId')=?3 AND json_extract(document,'$.ExperimentDefinitionSnapshot.EnvironmentId')=?4 AND json_extract(document,'$.ExperimentDefinitionSnapshot.ConfigurationProfileId')=?5 ORDER BY definition,run")?;
    let rows = stmt
        .query_map(
            params![ctx.account, ctx.region, application, environment, profile],
            |r| r.get::<_, String>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|r| serde_json::from_str(&r).map_err(Into::into))
        .collect()
}
pub(super) fn revision(version: &str, runs: &[Value]) -> String {
    if runs.is_empty() {
        return version.to_owned();
    }
    // Descriptive edits do not change delivered bytes or invalidate polling caches.
    let state = runs
        .iter()
        .map(|r| {
            json!([
                r["ExperimentDefinitionId"],
                r["Run"],
                r["ExperimentDefinitionSnapshot"],
                r["ExposurePercentage"],
                r["TreatmentOverrides"]
            ])
        })
        .collect::<Vec<_>>();
    let digest = Sha256::digest(serde_json::to_vec(&state).expect("run state"));
    format!("{version}-experiment-{}", URL_SAFE_NO_PAD.encode(digest))
}
fn variant(treatment: &Value, rule: String) -> Result<Value, Error> {
    let mut attrs = json!({});
    for (name, value) in treatment["FlagValue"]["AttributeValues"]
        .as_object()
        .into_iter()
        .flatten()
    {
        attrs[name] = value
            .as_object()
            .and_then(|v| v.values().next())
            .cloned()
            .ok_or_else(|| invalid("Invalid experiment attribute value"))?;
    }
    Ok(
        json!({"name":format!("__{}__",required(treatment,"Key")?),"enabled":treatment["FlagValue"]["Enabled"],"attributeValues":attrs,"rule":rule}),
    )
}
pub(super) fn variants(runs: &[Value]) -> Result<BTreeMap<String, Vec<Value>>, Error> {
    let mut result = BTreeMap::new();
    for run in runs {
        let snapshot = &run["ExperimentDefinitionSnapshot"];
        let audience = required(snapshot, "AudienceRule")?;
        if !feature_flags::valid_rule(audience) {
            return Err(invalid("Unsupported experiment AudienceRule"));
        }
        let mut treatments = vec![&snapshot["Control"]];
        treatments.extend(snapshot["Treatments"].as_array().into_iter().flatten());
        let mut variants = Vec::new();
        for (entity, key) in run["TreatmentOverrides"]["Inline"]
            .as_object()
            .into_iter()
            .flatten()
        {
            let treatment = treatments
                .iter()
                .find(|t| t["Key"] == *key)
                .ok_or_else(|| invalid("Unknown treatment override"))?;
            variants.push(variant(
                treatment,
                format!("(eq $entityId {})", json!(entity)),
            )?);
        }
        let exposure = run["ExposurePercentage"].as_f64().unwrap_or(0.0);
        if exposure > 0.0 {
            let seed = format!(
                "{}:{}:{}:{}",
                snapshot["ApplicationId"].as_str().unwrap_or_default(),
                snapshot["EnvironmentId"].as_str().unwrap_or_default(),
                snapshot["Id"].as_str().unwrap_or_default(),
                run["Run"]
            );
            let total = treatments
                .iter()
                .filter_map(|t| t["Weight"].as_f64())
                .sum::<f64>();
            if !total.is_finite() || total <= 0.0 {
                return Err(invalid("Invalid experiment weights"));
            }
            let mut cumulative = 0.0;
            for treatment in treatments {
                let weight = treatment["Weight"].as_f64().unwrap_or(0.0);
                cumulative += weight;
                if weight <= 0.0 {
                    continue;
                }
                let rule = format!(
                    "(and (contains $entityId \"\") (not (eq $entityId \"\")) {audience} (split by::$entityId pct::{exposure} seed::{}) (split by::$entityId pct::{} seed::{}))",
                    json!(format!("{seed}:exposure")),
                    (cumulative / total * 100.0).min(100.0),
                    json!(format!("{seed}:assignment"))
                );
                variants.push(variant(treatment, rule)?);
            }
        }
        if !variants.is_empty() {
            result.insert(required(snapshot, "FlagKey")?.to_owned(), variants);
        }
    }
    Ok(result)
}
