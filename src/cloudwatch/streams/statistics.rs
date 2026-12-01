use serde_json::Value;

#[derive(Clone, Copy)]
pub(super) enum Bound {
    Value(f64),
    Percent(f64),
}

pub(super) enum Statistic {
    Basic(&'static str),
    Percentile(f64),
    Bounded {
        family: &'static str,
        low: Option<Bound>,
        high: Option<Bound>,
    },
}

fn decimal(value: &str) -> Option<f64> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'-'))
    {
        return None;
    }
    value.parse::<f64>().ok().filter(|v| v.is_finite())
}
fn percent(value: &str) -> Option<f64> {
    decimal(value).filter(|v| (0.0..=100.0).contains(v))
}
fn bound(value: &str) -> Option<Option<Bound>> {
    if value.is_empty() {
        return Some(None);
    }
    Some(Some(if let Some(value) = value.strip_suffix('%') {
        Bound::Percent(percent(value)?)
    } else {
        Bound::Value(decimal(value)?)
    }))
}
impl Statistic {
    pub(super) fn parse(name: &str) -> Option<Self> {
        for (name_value, key) in [
            ("Average", "average"),
            ("Sum", "sum"),
            ("SampleCount", "count"),
            ("Minimum", "min"),
            ("Maximum", "max"),
        ] {
            if name == name_value {
                return Some(Self::Basic(key));
            }
        }
        if let Some(value) = name.strip_prefix('p') {
            return percent(value).map(Self::Percentile);
        }
        if name == "IQM" {
            return Some(Self::Bounded {
                family: "TM",
                low: Some(Bound::Percent(25.0)),
                high: Some(Bound::Percent(75.0)),
            });
        }
        let family = match name.get(..2)?.to_ascii_uppercase().as_str() {
            "TM" => "TM",
            "TC" => "TC",
            "TS" => "TS",
            "WM" => "WM",
            "PR" => "PR",
            _ => return None,
        };
        let suffix = &name[2..];
        let (low, high) =
            if let Some(span) = suffix.strip_prefix('(').and_then(|v| v.strip_suffix(')')) {
                if &name[..2] != family {
                    return None;
                }
                let (low, high) = span.split_once(':')?;
                if low.is_empty() && high.is_empty() {
                    return None;
                }
                (bound(low)?, bound(high)?)
            } else {
                if family == "PR" || name[..2] != family.to_ascii_lowercase() {
                    return None;
                }
                (
                    Some(Bound::Percent(0.0)),
                    Some(Bound::Percent(percent(suffix)?)),
                )
            };
        if matches!((low,high),(Some(Bound::Value(a)),Some(Bound::Value(b))) | (Some(Bound::Percent(a)),Some(Bound::Percent(b))) if a>b)
        {
            return None;
        }
        if family == "PR"
            && (matches!(low, Some(Bound::Percent(_))) || matches!(high, Some(Bound::Percent(_))))
        {
            return None;
        }
        Some(Self::Bounded { family, low, high })
    }
    pub(super) fn is_percentile(&self) -> bool {
        matches!(self, Self::Percentile(_))
    }
    pub(super) fn value(&self, basic: &Value, distribution: Option<&[(f64, f64)]>) -> Option<f64> {
        if let Self::Basic(key) = self {
            return if *key == "average" {
                Some(basic["sum"].as_f64()? / basic["count"].as_f64()?)
            } else {
                basic[*key].as_f64()
            };
        }
        let values = distribution?;
        let total: f64 = values.iter().map(|v| v.1).sum();
        if total <= 0.0 || values.iter().any(|v| v.0 < 0.0) {
            return None;
        }
        let percentile = |p: f64| {
            let rank = total * p / 100.0;
            let mut seen = 0.0;
            for (value, count) in values {
                seen += count;
                if seen >= rank {
                    return *value;
                }
            }
            values.last().expect("positive population").0
        };
        let result = match *self {
            Self::Percentile(p) => percentile(p),
            Self::Bounded { family, low, high } => {
                let edge = |value, fallback| match value {
                    Some(Bound::Value(value)) => value,
                    Some(Bound::Percent(p)) => percentile(p),
                    None => fallback,
                };
                if family == "WM" {
                    let lower = edge(low, f64::NEG_INFINITY);
                    let upper = edge(high, f64::INFINITY);
                    if lower > upper {
                        return None;
                    }
                    values
                        .iter()
                        .map(|(v, n)| v.max(lower).min(upper) * n)
                        .sum::<f64>()
                        / total
                } else {
                    let lower_rank = match low {
                        Some(Bound::Percent(p)) => total * p / 100.0,
                        _ => 0.0,
                    };
                    let upper_rank = match high {
                        Some(Bound::Percent(p)) => total * p / 100.0,
                        _ => total,
                    };
                    let mut position = 0.0;
                    let mut count = 0.0;
                    let mut sum = 0.0;
                    for (value, weight) in values {
                        let next = position + weight;
                        // AWS absolute-value ranges exclude the lower bound and include the upper.
                        let inside = low.is_none_or(|b| !matches!(b,Bound::Value(v) if *value<=v))
                            && high.is_none_or(|b| !matches!(b,Bound::Value(v) if *value>v));
                        if inside {
                            let kept = (next.min(upper_rank) - position.max(lower_rank)).max(0.0);
                            count += kept;
                            sum += value * kept;
                        }
                        position = next;
                    }
                    match family {
                        "TC" => count,
                        "TS" => sum,
                        "PR" => count / total * 100.0,
                        _ if count > 0.0 => sum / count,
                        _ => return None,
                    }
                }
            }
            Self::Basic(_) => unreachable!(),
        };
        result.is_finite().then_some(result)
    }
}
