use super::*;

// Approximate city centers for AWS Local Zone groups.
// https://docs.aws.amazon.com/local-zones/latest/ug/available-local-zones.html
fn local_center(group: &str) -> Option<(f64, f64)> {
    Some(match group {
        "af-south-1-los-1" => (6.52, 3.38),
        "ap-northeast-1-tpe-1" => (25.03, 121.57),
        "ap-south-1-ccu-1" => (22.57, 88.36),
        "ap-south-1-del-1" => (28.61, 77.21),
        "ap-southeast-1-han-1" => (21.03, 105.85),
        "ap-southeast-1-mnl-1" => (14.6, 120.98),
        "ap-southeast-2-akl-1" => (-36.85, 174.76),
        "ap-southeast-2-per-1" => (-31.95, 115.86),
        "eu-central-1-ath-1" => (37.98, 23.73),
        "eu-central-1-ham-1" => (53.55, 10.0),
        "eu-central-1-ist-1" => (41.01, 28.98),
        "eu-central-1-waw-1" => (52.23, 21.01),
        "eu-north-1-cph-1" => (55.68, 12.57),
        "eu-north-1-hel-1" => (60.17, 24.94),
        "us-east-1-atl-1" | "us-east-1-atl-2" => (33.75, -84.39),
        "us-east-1-bog-1" => (4.71, -74.07),
        "us-east-1-bos-1" => (42.36, -71.06),
        "us-east-1-bue-1" => (-34.6, -58.38),
        "us-east-1-chi-1" | "us-east-1-chi-2" => (41.88, -87.63),
        "us-east-1-dfw-1" | "us-east-1-dfw-2" => (32.78, -96.8),
        "us-east-1-iah-1" | "us-east-1-iah-2" => (29.76, -95.37),
        "us-east-1-lim-1" => (-12.05, -77.04),
        "us-east-1-mci-1" => (39.1, -94.58),
        "us-east-1-mia-1" | "us-east-1-mia-2" => (25.76, -80.19),
        "us-east-1-msp-1" => (44.98, -93.27),
        "us-east-1-nyc-1" | "us-east-1-nyc-2" => (40.71, -74.01),
        "us-east-1-phl-1" => (39.95, -75.16),
        "us-east-1-scl-1" => (-33.45, -70.67),
        "us-west-2-den-1" => (39.74, -104.99),
        "us-west-2-hnl-1" => (21.31, -157.86),
        "us-west-2-las-1" | "us-west-2-las-2" => (36.17, -115.14),
        "us-west-2-lax-1" => (34.05, -118.24),
        "us-west-2-pdx-1" => (45.52, -122.68),
        "us-west-2-phx-1" | "us-west-2-phx-2" => (33.45, -112.07),
        "us-west-2-sea-1" => (47.61, -122.33),
        _ => return None,
    })
}

fn coordinate(value: &str, max: u16) -> Option<f64> {
    let unsigned = value.strip_prefix(['+', '-']).unwrap_or(value);
    let (degrees, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if degrees.is_empty()
        || degrees.len() > if max == 90 { 2 } else { 3 }
        || fraction.len() > 2
        || !degrees
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    value
        .parse::<f64>()
        .ok()
        .filter(|n| n.abs() <= f64::from(max))
}

pub(super) fn point(location: &Value) -> Option<(f64, f64)> {
    if let Some(region) = location.get("AWSRegion") {
        return region_center(region.as_str()?);
    }
    if let Some(group) = location.get("LocalZoneGroup") {
        return local_center(group.as_str()?);
    }
    let coords = &location["Coordinates"];
    Some((
        coordinate(text(coords, "Latitude"), 90)?,
        coordinate(text(coords, "Longitude"), 180)?,
    ))
}

// Distinct named destinations can share an approximate city center.
pub(super) fn same_location(a: &Value, b: &Value) -> bool {
    a["AWSRegion"] == b["AWSRegion"]
        && a["LocalZoneGroup"] == b["LocalZoneGroup"]
        && (a.get("Coordinates").is_none() || point(a) == point(b))
}

pub(super) fn canonical(location: &Value) -> Result<Value, Error> {
    let invalid = || {
        Error::new(
            "InvalidChangeBatch",
            "Specify one valid AWS region, local zone group or coordinate pair",
        )
    };
    let fields = location.as_object().ok_or_else(invalid)?;
    if fields.len() != 1 + usize::from(fields.contains_key("Bias"))
        || location
            .get("Coordinates")
            .is_some_and(|c| c.as_object().is_none_or(|m| m.len() != 2))
        || point(location).is_none()
    {
        return Err(invalid());
    }
    let mut value = location.clone();
    if let Some(bias) = location.get("Bias") {
        let bias = bias
            .as_i64()
            .or_else(|| bias.as_str()?.parse().ok())
            .filter(|n| (-99..=99).contains(n))
            .ok_or_else(|| {
                Error::new(
                    "InvalidChangeBatch",
                    "Bias must be an integer from -99 to 99",
                )
            })?;
        value["Bias"] = json!(bias);
    }
    Ok(value)
}
