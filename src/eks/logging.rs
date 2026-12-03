//! AWS control-plane selectors; k3s exports API-server and audit records.
use super::*;

const TYPES: [&str; 5] = [
    "api",
    "audit",
    "authenticator",
    "controllerManager",
    "scheduler",
];

pub(super) fn enabled(logging: &Value, kind: &str) -> bool {
    logging["clusterLogging"].as_array().is_some_and(|entries| {
        entries.iter().any(|entry| {
            entry["enabled"] == true
                && entry["types"]
                    .as_array()
                    .is_some_and(|types| types.iter().any(|value| value == kind))
        })
    })
}

pub(super) fn merge(previous: &Value, requested: &Value) -> Result<Value, Error> {
    if !requested.is_null() {
        fields(requested, &["clusterLogging"])?;
    }
    let mut enabled: BTreeSet<_> = TYPES
        .into_iter()
        .filter(|kind| enabled(previous, kind))
        .collect();
    if let Some(entries) = requested
        .get("clusterLogging")
        .filter(|value| !value.is_null())
    {
        for entry in entries
            .as_array()
            .ok_or_else(|| invalid("clusterLogging must be an array"))?
        {
            if entry.is_null() {
                continue;
            }
            fields(entry, &["types", "enabled"])?;
            let on = if entry["enabled"].is_null() {
                false
            } else {
                boolean(entry, "enabled", false)?
            };
            if let Some(types) = entry.get("types").filter(|value| !value.is_null()) {
                for kind in types
                    .as_array()
                    .ok_or_else(|| invalid("Log types must be an array"))?
                {
                    let kind = kind
                        .as_str()
                        .ok_or_else(|| invalid("Invalid control plane log type"))?;
                    let kind = TYPES
                        .into_iter()
                        .find(|known| *known == kind)
                        .ok_or_else(|| invalid("Invalid control plane log type"))?;
                    if on {
                        enabled.insert(kind);
                    } else {
                        enabled.remove(kind);
                    }
                }
            }
        }
    }
    let mut entries = Vec::new();
    for on in [true, false] {
        let types: Vec<_> = TYPES
            .into_iter()
            .filter(|kind| enabled.contains(kind) == on)
            .collect();
        if !types.is_empty() {
            entries.push(json!({"types":types,"enabled":on}));
        }
    }
    Ok(json!({"clusterLogging":entries}))
}

// https://docs.aws.amazon.com/eks/latest/best-practices/auditing-and-logging.html
// EKS Best Practices Guide audit policy: sensitive resource bodies are omitted,
// ordinary reads record requests, and writes record both requests and responses.
pub(super) fn audit_policy() -> Value {
    let groups = [
        "",
        "admissionregistration.k8s.io",
        "apiextensions.k8s.io",
        "apiregistration.k8s.io",
        "apps",
        "authentication.k8s.io",
        "authorization.k8s.io",
        "autoscaling",
        "batch",
        "certificates.k8s.io",
        "extensions",
        "metrics.k8s.io",
        "networking.k8s.io",
        "policy",
        "rbac.authorization.k8s.io",
        "scheduling.k8s.io",
        "settings.k8s.io",
        "storage.k8s.io",
    ];
    let resources: Vec<_> = groups
        .into_iter()
        .map(|group| json!({"group":group}))
        .collect();
    json!({"apiVersion":"audit.k8s.io/v1","kind":"Policy","rules":[
        {"level":"RequestResponse","namespaces":["kube-system"],"verbs":["update","patch","delete"],"resources":[{"group":"","resources":["configmaps"],"resourceNames":["aws-auth"]}],"omitStages":["RequestReceived"]},
        {"level":"None","users":["system:kube-proxy"],"verbs":["watch"],"resources":[{"group":"","resources":["endpoints","services","services/status"]}]},
        {"level":"None","users":["kubelet"],"verbs":["get"],"resources":[{"group":"","resources":["nodes","nodes/status"]}]},
        {"level":"None","userGroups":["system:nodes"],"verbs":["get"],"resources":[{"group":"","resources":["nodes","nodes/status"]}]},
        {"level":"None","users":["system:kube-controller-manager","system:kube-scheduler","system:serviceaccount:kube-system:endpoint-controller"],"verbs":["get","update"],"namespaces":["kube-system"],"resources":[{"group":"","resources":["endpoints"]}]},
        {"level":"None","users":["system:apiserver"],"verbs":["get"],"resources":[{"group":"","resources":["namespaces","namespaces/status","namespaces/finalize"]}]},
        {"level":"None","users":["system:kube-controller-manager"],"verbs":["get","list"],"resources":[{"group":"metrics.k8s.io"}]},
        {"level":"None","nonResourceURLs":["/healthz*","/version","/swagger*"]},
        {"level":"None","resources":[{"group":"","resources":["events"]}]},
        {"level":"Request","users":["kubelet","system:node-problem-detector","system:serviceaccount:kube-system:node-problem-detector"],"verbs":["update","patch"],"resources":[{"group":"","resources":["nodes/status","pods/status"]}],"omitStages":["RequestReceived"]},
        {"level":"Request","userGroups":["system:nodes"],"verbs":["update","patch"],"resources":[{"group":"","resources":["nodes/status","pods/status"]}],"omitStages":["RequestReceived"]},
        {"level":"Request","users":["system:serviceaccount:kube-system:namespace-controller"],"verbs":["deletecollection"],"omitStages":["RequestReceived"]},
        {"level":"Metadata","resources":[{"group":"","resources":["secrets","configmaps"]},{"group":"authentication.k8s.io","resources":["tokenreviews"]}],"omitStages":["RequestReceived"]},
        {"level":"Request","resources":[{"group":"","resources":["serviceaccounts/token"]}]},
        {"level":"Request","verbs":["get","list","watch"],"resources":resources,"omitStages":["RequestReceived"]},
        {"level":"RequestResponse","resources":resources,"omitStages":["RequestReceived"]},
        {"level":"Metadata","omitStages":["RequestReceived"]}
    ]})
}
