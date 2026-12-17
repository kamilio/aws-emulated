use super::traces::Segment;
use super::*;
use sha2::{Digest, Sha256};
const BUCKETS: [f64; 9] = [0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0];
pub(super) struct Counts {
    start: f64,
    end: f64,
    ok: u64,
    error: u64,
    throttle: u64,
    fault: u64,
    total_time: f64,
    longest: f64,
    buckets: [u64; 9],
}
impl Counts {
    pub(super) fn new() -> Self {
        Self {
            start: f64::INFINITY,
            end: f64::NEG_INFINITY,
            ok: 0,
            error: 0,
            throttle: 0,
            fault: 0,
            total_time: 0.0,
            longest: 0.0,
            buckets: [0; 9],
        }
    }
    pub(super) fn add(&mut self, node: &Segment) {
        self.start = self.start.min(node.start);
        self.end = self.end.max(node.end);
        self.total_time += node.end - node.start;
        self.longest = self.longest.max(node.end - node.start);
        if node.fault {
            self.fault += 1
        } else if node.throttle {
            self.throttle += 1
        } else if node.error {
            self.error += 1
        } else {
            self.ok += 1
        }
        for (index, upper) in BUCKETS.iter().enumerate() {
            if node.end - node.start <= *upper {
                self.buckets[index] += 1
            }
        }
    }
    pub(super) fn series(&self, timestamp: i64, service: bool) -> Value {
        let summary = self.value("ResponseTimeHistogram")["SummaryStatistics"].clone();
        let mut histogram = Vec::new();
        let mut previous = 0;
        for (upper, count) in BUCKETS.iter().zip(self.buckets) {
            if count > previous {
                histogram.push(json!({"Value":upper,"Count":count-previous}));
            }
            previous = count;
        }
        let total = self.ok + self.error + self.throttle + self.fault;
        if total > previous {
            histogram.push(json!({"Value":self.longest,"Count":total-previous}));
        }
        json!({"Timestamp":timestamp,if service {"ServiceSummaryStatistics"} else {"EdgeSummaryStatistics"}:summary,"ResponseTimeHistogram":histogram})
    }
    fn value(&self, histogram: &str) -> Value {
        json!({"StartTime":self.start,"EndTime":self.end,"SummaryStatistics":{"OkCount":self.ok,"ErrorStatistics":{"ThrottleCount":self.throttle,"OtherCount":self.error,"TotalCount":self.error+self.throttle},"FaultStatistics":{"OtherCount":self.fault,"TotalCount":self.fault},"TotalCount":self.ok+self.error+self.throttle+self.fault,"TotalResponseTime":self.total_time},histogram:BUCKETS.iter().zip(self.buckets).map(|(v,count)|json!({"Value":v,"Count":count})).collect::<Vec<_>>()})
    }
}
pub(super) fn build(
    traces: impl IntoIterator<Item = Result<Vec<Segment>, Error>>,
) -> Result<Value, Error> {
    let mut services: BTreeMap<String, (Counts, Option<String>)> = BTreeMap::new();
    let mut edges: BTreeMap<(String, String), Counts> = BTreeMap::new();
    for trace in traces {
        let trace = trace?;
        let by_id: BTreeMap<_, _> = trace.iter().map(|n| (n.id.as_str(), n)).collect();
        for node in &trace {
            let (counts, kind) = services
                .entry(node.name.clone())
                .or_insert_with(|| (Counts::new(), None));
            counts.add(node);
            if kind.is_none() {
                *kind = node.kind.clone()
            }
            if let Some(parent) = by_id.get(node.parent.as_str())
                && parent.name != node.name
            {
                edges
                    .entry((parent.name.clone(), node.name.clone()))
                    .or_insert_with(Counts::new)
                    .add(node)
            }
        }
    }
    let mut used = BTreeSet::new();
    let mut references = BTreeMap::new();
    for name in services.keys() {
        let hash = Sha256::digest(name.as_bytes());
        let mut id = u32::from_be_bytes(hash[..4].try_into().expect("hash")) & 0x7fff_ffff;
        while !used.insert(id) {
            id = (id + 1) & 0x7fff_ffff
        }
        references.insert(name.clone(), id);
    }
    let mut result = BTreeMap::new();
    for (name, (counts, kind)) in services {
        let mut value = counts.value("DurationHistogram");
        value["ReferenceId"] = json!(references[&name]);
        value["Name"] = json!(name);
        value["Names"] = json!([name]);
        value["Edges"] = json!([]);
        value["State"] = json!(if counts.fault > 0 {
            "fault"
        } else if counts.throttle > 0 {
            "throttle"
        } else if counts.error > 0 {
            "error"
        } else {
            "ok"
        });
        if let Some(kind) = kind {
            value["Type"] = json!(kind)
        }
        result.insert(name, value);
    }
    for ((source, destination), counts) in edges {
        let mut edge = counts.value("ResponseTimeHistogram");
        edge["ReferenceId"] = json!(references[&destination]);
        result.get_mut(&source).expect("source")["Edges"]
            .as_array_mut()
            .expect("edges")
            .push(edge)
    }
    Ok(json!(result.into_values().collect::<Vec<_>>()))
}
