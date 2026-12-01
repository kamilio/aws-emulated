//! CloudWatch's length-delimited OTLP 0.7 and 1.0 metric stream records.
use prost::Message;
use serde_json::Value;

#[derive(Clone, PartialEq, Message)]
struct Export {
    #[prost(message, repeated, tag = "1")]
    resources: Vec<ResourceMetrics>,
}
#[derive(Clone, PartialEq, Message)]
struct ResourceMetrics {
    #[prost(message, optional, tag = "1")]
    resource: Option<Resource>,
    #[prost(message, repeated, tag = "2")]
    scopes: Vec<Scope>,
}
#[derive(Clone, PartialEq, Message)]
struct Resource {
    #[prost(message, repeated, tag = "1")]
    attributes: Vec<KeyValue>,
}
#[derive(Clone, PartialEq, Message)]
struct Scope {
    #[prost(message, repeated, tag = "2")]
    metrics: Vec<Metric>,
}
#[derive(Clone, PartialEq, Message)]
struct Metric {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "3")]
    unit: String,
    #[prost(message, optional, tag = "11")]
    summary: Option<Summary>,
}
#[derive(Clone, PartialEq, Message)]
struct Summary {
    // The enclosed message's attributes changed wire types between releases.
    #[prost(bytes = "vec", repeated, tag = "1")]
    points: Vec<Vec<u8>>,
}
#[derive(Clone, PartialEq, Message)]
struct Point {
    #[prost(fixed64, tag = "2")]
    start: u64,
    #[prost(fixed64, tag = "3")]
    end: u64,
    #[prost(fixed64, tag = "4")]
    count: u64,
    #[prost(double, tag = "5")]
    sum: f64,
    #[prost(message, repeated, tag = "6")]
    quantiles: Vec<Quantile>,
    #[prost(message, repeated, tag = "7")]
    attributes: Vec<KeyValue>,
}
#[derive(Clone, PartialEq, Message)]
struct LegacyPoint {
    #[prost(message, repeated, tag = "1")]
    labels: Vec<Label>,
    #[prost(fixed64, tag = "2")]
    start: u64,
    #[prost(fixed64, tag = "3")]
    end: u64,
    #[prost(fixed64, tag = "4")]
    count: u64,
    #[prost(double, tag = "5")]
    sum: f64,
    #[prost(message, repeated, tag = "6")]
    quantiles: Vec<Quantile>,
}
#[derive(Clone, PartialEq, Message)]
struct Quantile {
    #[prost(double, tag = "1")]
    quantile: f64,
    #[prost(double, tag = "2")]
    value: f64,
}
#[derive(Clone, PartialEq, Message)]
struct KeyValue {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(message, optional, tag = "2")]
    value: Option<AnyValue>,
}
#[derive(Clone, PartialEq, Message)]
struct AnyValue {
    #[prost(string, optional, tag = "1")]
    string: Option<String>,
    #[prost(message, optional, tag = "6")]
    list: Option<Resource>,
}
#[derive(Clone, PartialEq, Message)]
struct Label {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(string, tag = "2")]
    value: String,
}
fn attribute(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            string: Some(value.into()),
            list: None,
        }),
    }
}
fn unit(value: &str) -> String {
    if let Some(base) = value.strip_suffix("/Second") {
        return format!("{}/s", unit(base));
    }
    match value {
        "Seconds" => "s",
        "Microseconds" => "us",
        "Milliseconds" => "ms",
        "Bytes" => "By",
        "Kilobytes" => "kBy",
        "Megabytes" => "MBy",
        "Gigabytes" => "GBy",
        "Terabytes" => "TBy",
        "Bits" => "bit",
        "Kilobits" => "kbit",
        "Megabits" => "Mbit",
        "Gigabits" => "Gbit",
        "Terabits" => "Tbit",
        "Percent" => "%",
        "Count" => "{Count}",
        "None" => "1",
        other => other,
    }
    .into()
}
pub(super) fn encode(record: &Value, stream: &Value) -> Vec<u8> {
    let text = |key| record[key].as_str().expect("rendered metric text");
    let values = &record["value"];
    let mut quantiles = vec![
        Quantile {
            quantile: 0.0,
            value: values["min"].as_f64().expect("min"),
        },
        Quantile {
            quantile: 1.0,
            value: values["max"].as_f64().expect("max"),
        },
    ];
    for (key, value) in values.as_object().expect("statistics") {
        if let Some(p) = key.strip_prefix('p').and_then(|p| p.parse::<f64>().ok()) {
            quantiles.push(Quantile {
                quantile: p / 100.0,
                value: value.as_f64().expect("percentile"),
            });
        }
    }
    quantiles.sort_by(|a, b| a.quantile.total_cmp(&b.quantile));
    quantiles.dedup_by(|a, b| a.quantile == b.quantile);
    let start = record["timestamp"].as_u64().expect("timestamp") * 1_000_000;
    let end = start + 60_000_000_000;
    let count = values["count"].as_f64().expect("count") as u64;
    let sum = values["sum"].as_f64().expect("sum");
    let dimensions = record["dimensions"].as_object().expect("dimensions");
    let point = if stream["OutputFormat"] == "opentelemetry0.7" {
        let mut labels = vec![
            Label {
                key: "Namespace".into(),
                value: text("namespace").into(),
            },
            Label {
                key: "MetricName".into(),
                value: text("metric_name").into(),
            },
        ];
        labels.extend(dimensions.iter().map(|(key, value)| Label {
            key: key.clone(),
            value: value.as_str().expect("dimension value").into(),
        }));
        LegacyPoint {
            labels,
            start,
            end,
            count,
            sum,
            quantiles,
        }
        .encode_to_vec()
    } else {
        let attributes = vec![
            attribute("Namespace", text("namespace")),
            attribute("MetricName", text("metric_name")),
            KeyValue {
                key: "Dimensions".into(),
                value: Some(AnyValue {
                    string: None,
                    list: Some(Resource {
                        attributes: dimensions
                            .iter()
                            .map(|(key, value)| {
                                attribute(key, value.as_str().expect("dimension value"))
                            })
                            .collect(),
                    }),
                }),
            },
        ];
        Point {
            start,
            end,
            count,
            sum,
            quantiles,
            attributes,
        }
        .encode_to_vec()
    };
    Export {
        resources: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![
                    attribute("cloud.provider", "aws"),
                    attribute("cloud.account.id", text("account_id")),
                    attribute("cloud.region", text("region")),
                    attribute(
                        "aws.exporter.arn",
                        stream["Arn"].as_str().expect("stream ARN"),
                    ),
                ],
            }),
            scopes: vec![Scope {
                metrics: vec![Metric {
                    name: format!(
                        "amazonaws.com/{}/{}",
                        text("namespace"),
                        text("metric_name")
                    ),
                    unit: unit(text("unit")),
                    summary: Some(Summary {
                        points: vec![point],
                    }),
                }],
            }],
        }],
    }
    .encode_length_delimited_to_vec()
}
