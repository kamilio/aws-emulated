use super::*;

// Aggregate each report as it is read. Item details can be much larger than
// the counts, and are not needed by either summary operation.
#[derive(Default)]
pub(super) struct Counts {
    compliant: [usize; 6],
    noncompliant: [usize; 6],
    execution: Value,
}

impl Counts {
    fn add(&mut self, status: &Value, severity: &Value) {
        let buckets = if status == "COMPLIANT" {
            &mut self.compliant
        } else {
            &mut self.noncompliant
        };
        let rank = SEVERITIES
            .iter()
            .position(|s| severity == *s)
            .expect("validated severity");
        buckets[rank] += 1;
    }
    pub(super) fn report(&mut self, report: &Value) {
        for item in report["Items"].as_array().expect("stored items") {
            self.add(&item["Status"], &item["Severity"]);
        }
        let execution = &report["ExecutionSummary"];
        if execution["ExecutionTime"].as_f64() > self.execution["ExecutionTime"].as_f64() {
            self.execution = execution.clone();
        }
    }
    fn summary(&self, kind: &str) -> Value {
        let counts = |values: &[usize; 6], key: &str| {
            json!({
                (key):values.iter().sum::<usize>(),
                "SeveritySummary":{"CriticalCount":values[0],"HighCount":values[1],"MediumCount":values[2],
                "LowCount":values[3],"InformationalCount":values[4],"UnspecifiedCount":values[5]}
            })
        };
        json!({"ComplianceType":kind,"CompliantSummary":counts(&self.compliant,"CompliantCount"),
              "NonCompliantSummary":counts(&self.noncompliant,"NonCompliantCount")})
    }
    pub(super) fn resource(self, kind: &str, id: &str) -> Value {
        let mut result = self.summary(kind);
        let (status, counts) = if self.noncompliant.iter().any(|n| *n > 0) {
            ("NON_COMPLIANT", self.noncompliant)
        } else {
            ("COMPLIANT", self.compliant)
        };
        result["ResourceType"] = json!("ManagedInstance");
        result["ResourceId"] = json!(id);
        result["Status"] = json!(status);
        result["OverallSeverity"] =
            json!(SEVERITIES[counts.iter().position(|n| *n > 0).expect("nonempty report")]);
        result["ExecutionSummary"] = self.execution;
        result
    }
}

pub(super) fn aggregate(resources: Vec<Value>) -> Vec<Value> {
    let mut groups = BTreeMap::<String, Counts>::new();
    for resource in resources {
        let kind = resource["ComplianceType"].as_str().unwrap().to_owned();
        groups
            .entry(kind)
            .or_default()
            .add(&resource["Status"], &resource["OverallSeverity"]);
    }
    groups
        .into_iter()
        .map(|(kind, counts)| counts.summary(&kind))
        .collect()
}
