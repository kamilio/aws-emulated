//! Native bitmap charts over the same metric/math evaluator as GetMetricData.
//! Fonts and rasterization differ from AWS; unsupported presentation options fail explicitly.
use super::*;
use font8x8::UnicodeFonts;

const COLORS: [[u8; 3]; 8] = [
    [31, 119, 180],
    [255, 127, 14],
    [44, 160, 44],
    [214, 39, 40],
    [148, 103, 189],
    [140, 86, 75],
    [227, 119, 194],
    [23, 190, 207],
];
fn color(value: Option<&Value>, fallback: [u8; 3]) -> Result<[u8; 3], Error> {
    let Some(value) = value else {
        return Ok(fallback);
    };
    let s = value
        .as_str()
        .filter(|s| s.len() == 7 && s.starts_with('#'))
        .ok_or_else(|| invalid("Colors must be #RRGGBB"))?;
    let n = u32::from_str_radix(&s[1..], 16).map_err(|_| invalid("Invalid color"))?;
    Ok([(n >> 16) as u8, (n >> 8) as u8, n as u8])
}
fn time(value: &str, anchor: f64) -> Result<f64, Error> {
    if let Ok(date) = chrono::DateTime::parse_from_rfc3339(value) {
        return Ok(date.timestamp_millis() as f64 / 1000.0);
    }
    let pattern =
        regex::Regex::new(r"^(-?)P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$")
            .unwrap();
    let captures = pattern
        .captures(value)
        .ok_or_else(|| invalid("Time must be ISO8601 or a relative duration"))?;
    if (2..=5).all(|n| captures.get(n).is_none()) {
        return Err(invalid("Empty duration"));
    }
    let mut seconds = 0.0;
    for (index, factor) in [(2, 86400.0), (3, 3600.0), (4, 60.0), (5, 1.0)] {
        if let Some(v) = captures.get(index) {
            seconds += v
                .as_str()
                .parse::<f64>()
                .map_err(|_| invalid("Invalid duration"))?
                * factor;
        }
    }
    let result = anchor
        + if &captures[1] == "-" {
            -seconds
        } else {
            seconds
        };
    if !result.is_finite() {
        return Err(invalid("Invalid time"));
    }
    Ok(result)
}
fn supported(value: &Value, fields: &[&str], kind: &str) -> Result<(), Error> {
    let object = value
        .as_object()
        .ok_or_else(|| invalid(format!("{kind} must be an object")))?;
    for key in object.keys() {
        if !fields.contains(&key.as_str()) {
            return Err(Error::unsupported(&format!("Metric widget {kind}.{key}")));
        }
    }
    Ok(())
}
struct Style {
    color: [u8; 3],
    axis: usize,
}
struct Canvas {
    width: i32,
    height: i32,
    pixels: Vec<u8>,
}
impl Canvas {
    fn new(width: i32, height: i32, background: [u8; 3]) -> Self {
        Self {
            width,
            height,
            pixels: background.repeat((width * height) as usize),
        }
    }
    fn pixel(&mut self, x: i32, y: i32, color: [u8; 3]) {
        if x >= 0 && y >= 0 && x < self.width && y < self.height {
            let at = ((y * self.width + x) * 3) as usize;
            self.pixels[at..at + 3].copy_from_slice(&color);
        }
    }
    fn line(&mut self, mut x: i32, mut y: i32, x2: i32, y2: i32, color: [u8; 3]) {
        let dx = (x2 - x).abs();
        let sx = if x < x2 { 1 } else { -1 };
        let dy = -(y2 - y).abs();
        let sy = if y < y2 { 1 } else { -1 };
        let mut error = dx + dy;
        loop {
            self.pixel(x, y, color);
            if x == x2 && y == y2 {
                break;
            }
            let e = 2 * error;
            if e >= dy {
                error += dy;
                x += sx;
            }
            if e <= dx {
                error += dx;
                y += sy;
            }
        }
    }
    fn text(&mut self, x: i32, y: i32, text: &str, color: [u8; 3]) {
        for (index, c) in text.chars().enumerate() {
            let left = x + index as i32 * 8;
            if left >= self.width {
                break;
            }
            let glyph = font8x8::BASIC_FONTS
                .get(c)
                .or_else(|| font8x8::BASIC_FONTS.get('?'))
                .unwrap();
            for (row, bits) in glyph.iter().enumerate() {
                for col in 0..8 {
                    if bits & (1 << col) != 0 {
                        self.pixel(left + col, y + row as i32, color);
                    }
                }
            }
        }
    }
}
fn dimension(widget: &Value, key: &str, default: i32) -> Result<i32, Error> {
    widget.get(key).map_or(Ok(default), |v| {
        v.as_i64()
            .filter(|n| (1..=2000).contains(n))
            .map(|v| v as i32)
            .ok_or_else(|| invalid(format!("{key} must be 1 to 2000")))
    })
}
fn axis(options: &Value) -> Result<(), Error> {
    supported(options, &["min", "max", "label", "showUnits"], "yAxis")?;
    for key in ["min", "max"] {
        if let Some(v) = options.get(key) {
            number(v, key)?;
        }
    }
    if let Some(v) = options.get("label") {
        if !v.is_string() {
            return Err(invalid("Axis label must be a string"));
        }
    }
    if let Some(v) = options.get("showUnits") {
        if !v.is_boolean() {
            return Err(invalid("showUnits must be boolean"));
        }
        if v == true {
            return Err(Error::unsupported(
                "Metric widget automatic unit labels; use an axis label",
            ));
        }
    }
    if let (Some(min), Some(max)) = (options["min"].as_f64(), options["max"].as_f64()) {
        if min >= max {
            return Err(invalid("Axis min must be below max"));
        }
    }
    Ok(())
}
pub(super) fn handle(store: &Store, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if !matches!(
        input
            .get("OutputFormat")
            .map(|v| v
                .as_str()
                .ok_or_else(|| invalid("OutputFormat must be a string")))
            .transpose()?
            .unwrap_or("png"),
        "png" | "image/png"
    ) {
        return Err(invalid("OutputFormat must be png or image/png"));
    }
    let raw = required(input, "MetricWidget")?;
    if raw.len() > 100 * 1024 {
        return Err(invalid("MetricWidget exceeds 100 KiB"));
    }
    let widget: Value =
        serde_json::from_str(raw).map_err(|_| invalid("MetricWidget must be JSON"))?;
    supported(
        &widget,
        &[
            "width",
            "height",
            "metrics",
            "start",
            "end",
            "period",
            "stat",
            "region",
            "title",
            "theme",
            "view",
            "yAxis",
            "legend",
            "timezone",
            "annotations",
            "sparkline",
            "stacked",
            "liveData",
        ],
        "properties",
    )?;
    if widget.get("view").is_some_and(|v| v != "timeSeries") {
        return Err(Error::unsupported(
            "Metric widget views other than timeSeries",
        ));
    }
    for key in ["sparkline", "stacked", "liveData"] {
        if let Some(v) = widget.get(key) {
            if !v.is_boolean() {
                return Err(invalid(format!("{key} must be boolean")));
            }
            if v == true {
                return Err(Error::unsupported(&format!("Metric widget {key}")));
            }
        }
    }
    let width = dimension(&widget, "width", 600)?;
    let height = dimension(&widget, "height", 395)?;
    let dark = match widget
        .get("theme")
        .map(|v| v.as_str().ok_or_else(|| invalid("theme must be a string")))
        .transpose()?
        .unwrap_or("light")
    {
        "light" => false,
        "dark" => true,
        _ => return Err(invalid("Invalid theme")),
    };
    let title = widget
        .get("title")
        .map(|v| v.as_str().ok_or_else(|| invalid("title must be a string")))
        .transpose()?
        .unwrap_or("");
    let legend = if let Some(v) = widget.get("legend") {
        supported(v, &["position"], "legend")?;
        match v
            .get("position")
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| invalid("legend position must be a string"))
            })
            .transpose()?
            .unwrap_or("bottom")
        {
            "bottom" => true,
            "hidden" => false,
            _ => return Err(Error::unsupported("Metric widget legend position")),
        }
    } else {
        true
    };
    let mut context = ctx.clone();
    if let Some(region) = widget.get("region") {
        context.region = region
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Invalid region"))?
            .to_owned();
    }
    let anchor = now();
    let start = time(
        widget
            .get("start")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid start")))
            .transpose()?
            .unwrap_or("-PT3H"),
        anchor,
    )?;
    let end = time(
        widget
            .get("end")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid end")))
            .transpose()?
            .unwrap_or("PT0S"),
        anchor,
    )?;
    if start < 0.0 || start >= end {
        return Err(invalid("start must precede end"));
    }
    let default_period = widget.get("period").cloned().unwrap_or(json!(300));
    period(&json!({"Period":default_period}))?;
    let stat = widget.get("stat").cloned().unwrap_or(json!("Average"));
    let rows = widget["metrics"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 100)
        .ok_or_else(|| invalid("metrics must contain 1 to 100 entries"))?;
    let mut previous: Vec<Value> = vec![];
    let mut queries = vec![];
    let mut styles = BTreeMap::new();
    for (index, row) in rows.iter().enumerate() {
        let row = row
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Metric rows must be nonempty arrays"))?;
        let expression = row.len() == 1 && row[0].is_object();
        let options = if expression {
            row[0].clone()
        } else {
            row.last()
                .filter(|v| v.is_object())
                .cloned()
                .unwrap_or(json!({}))
        };
        supported(
            &options,
            &[
                "expression",
                "id",
                "label",
                "color",
                "yAxis",
                "visible",
                "stat",
                "period",
                "unit",
                "region",
                "accountId",
            ],
            "metric options",
        )?;
        if options.get("region").is_some_and(|v| v != &context.region) {
            return Err(Error::unsupported("Mixed-region metric widget rows"));
        }
        let id = options
            .get("id")
            .cloned()
            .unwrap_or(json!(format!("m{index}")));
        let mut query =
            json!({"Id":id,"ReturnData":options.get("visible").cloned().unwrap_or(json!(true))});
        if let Some(label) = options.get("label") {
            query["Label"] = label.clone();
        }
        if let Some(account) = options.get("accountId") {
            query["AccountId"] = account.clone();
        }
        let period = options
            .get("period")
            .cloned()
            .unwrap_or(default_period.clone());
        if expression {
            query["Expression"] = options
                .get("expression")
                .cloned()
                .ok_or_else(|| invalid("Expression row requires expression"))?;
            query["Period"] = period;
        } else {
            if options.get("expression").is_some() {
                return Err(invalid("Expression must be in its own row"));
            }
            let count = row.len() - usize::from(row.last().is_some_and(Value::is_object));
            if count < 2 || count % 2 != 0 || count > 62 {
                return Err(invalid(
                    "Metric rows require namespace, name and dimension pairs",
                ));
            }
            let mut values = row[..count].to_vec();
            for (position, value) in values.iter_mut().enumerate() {
                if value == "." {
                    *value = previous
                        .get(position)
                        .cloned()
                        .ok_or_else(|| invalid("Metric shorthand has no previous value"))?;
                }
                if !value.is_string() {
                    return Err(invalid("Metric names/dimensions must be strings"));
                }
            }
            let dimensions = values[2..]
                .chunks(2)
                .map(|v| json!({"Name":v[0],"Value":v[1]}))
                .collect::<Vec<_>>();
            query["MetricStat"] = json!({"Metric":{"Namespace":values[0],"MetricName":values[1],"Dimensions":dimensions},"Stat":options.get("stat").unwrap_or(&stat),"Period":period});
            if let Some(unit) = options.get("unit") {
                query["MetricStat"]["Unit"] = unit.clone();
            }
            previous = values;
        }
        let side = match options
            .get("yAxis")
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| invalid("yAxis must be left or right"))
            })
            .transpose()?
            .unwrap_or("left")
        {
            "left" => 0,
            "right" => 1,
            _ => return Err(invalid("Invalid metric yAxis")),
        };
        styles.insert(
            required(&query, "Id")?.to_owned(),
            Style {
                color: color(options.get("color"), COLORS[index % COLORS.len()])?,
                axis: side,
            },
        );
        queries.push(query);
    }
    let axes = widget.get("yAxis").cloned().unwrap_or(json!({}));
    supported(&axes, &["left", "right"], "yAxis")?;
    for side in ["left", "right"] {
        if let Some(v) = axes.get(side) {
            axis(v)?;
        }
    }
    let annotations = widget.get("annotations").cloned().unwrap_or(json!({}));
    supported(&annotations, &["horizontal", "vertical"], "annotations")?;
    for key in ["horizontal", "vertical"] {
        if let Some(values) = annotations.get(key) {
            let values = values
                .as_array()
                .filter(|v| v.len() <= 100)
                .ok_or_else(|| invalid("Annotations must be an array of at most100 items"))?;
            for value in values {
                supported(
                    value,
                    &["value", "label", "color", "yAxis", "visible"],
                    "annotation",
                )?;
                color(value.get("color"), [128, 128, 128])?;
                if key == "horizontal" {
                    number(&value["value"], "annotation value")?;
                } else {
                    time(required(value, "value")?, anchor)?;
                }
                if value.get("label").is_some_and(|v| !v.is_string()) {
                    return Err(invalid("Annotation label must be a string"));
                }
                if value.get("visible").is_some_and(|v| !v.is_boolean()) {
                    return Err(invalid("Annotation visible must be boolean"));
                }
                if value
                    .get("yAxis")
                    .is_some_and(|v| v != "left" && v != "right")
                {
                    return Err(invalid("Invalid annotation yAxis"));
                }
            }
        }
    }
    let timezone = widget
        .get("timezone")
        .map(|v| v.as_str().ok_or_else(|| invalid("Invalid timezone")))
        .transpose()?
        .unwrap_or("+0000");
    let offset = chrono::DateTime::parse_from_str(
        &format!("2000-01-01 00:00 {timezone}"),
        "%Y-%m-%d %H:%M %z",
    )
    .map_err(|_| invalid("timezone must be a numeric UTC offset"))?
    .offset()
    .local_minus_utc();
    // Only metric evaluation needs the shared store. PNG rendering is CPU work outside its lock.
    let result = {
        let mut db = store.lock()?;
        let tx = db.transaction()?;
        let value = data(
            &tx,
            &context,
            &json!({"StartTime":start,"EndTime":end,"MetricDataQueries":queries,"ScanBy":"TimestampAscending"}),
        )?;
        tx.commit()?;
        value
    };
    if result.get("NextToken").is_some() {
        return Err(Error::unsupported(
            "Metric widget exceeds 100800 datapoints; increase period",
        ));
    }
    let results = result["MetricDataResults"].as_array().unwrap();
    let bg = if dark { [24, 28, 32] } else { [255, 255, 255] };
    let fg = if dark { [225, 225, 225] } else { [45, 45, 45] };
    let grid = if dark { [65, 70, 75] } else { [220, 225, 230] };
    let mut canvas = Canvas::new(width, height, bg);
    let left = (width / 8).min(60);
    let right = width - 1 - (width / 8).min(60);
    let top = (height / 8).min(36);
    let bottom = height - 1 - (height / 5).min(if legend { 64 } else { 32 });
    let mut bounds = [(0.0f64, 1.0f64); 2];
    for series in results {
        let style = &styles[required(series, "Id")?];
        for value in series["Values"].as_array().unwrap() {
            let v = number(value, "metric result")?;
            bounds[style.axis].0 = bounds[style.axis].0.min(v);
            bounds[style.axis].1 = bounds[style.axis].1.max(v);
        }
    }
    for annotation in annotations["horizontal"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|a| a["visible"] != false)
    {
        let side = usize::from(annotation["yAxis"] == "right");
        let value = number(&annotation["value"], "annotation value")?;
        bounds[side].0 = bounds[side].0.min(value);
        bounds[side].1 = bounds[side].1.max(value);
    }
    for (index, side) in ["left", "right"].iter().enumerate() {
        if let Some(v) = axes[side]["min"].as_f64() {
            bounds[index].0 = v;
        }
        if let Some(v) = axes[side]["max"].as_f64() {
            bounds[index].1 = v;
        }
        if bounds[index].0 >= bounds[index].1 {
            if axes[side].get("max").is_none() {
                bounds[index].1 = bounds[index].0 + bounds[index].0.abs().max(1.0) * 0.1;
            } else if axes[side].get("min").is_none() {
                bounds[index].0 = bounds[index].1 - bounds[index].1.abs().max(1.0) * 0.1;
            } else {
                return Err(invalid("Axis min must be below max"));
            }
        }
    }
    let x = |t: f64| {
        left + (((t - start) / (end - start)).clamp(0.0, 1.0) * (right - left) as f64).round()
            as i32
    };
    let y = |v: f64, side: usize| {
        bottom
            - (((v - bounds[side].0) / (bounds[side].1 - bounds[side].0)).clamp(0.0, 1.0)
                * (bottom - top) as f64)
                .round() as i32
    };
    for n in 0..=4 {
        let row = top + (bottom - top) * n / 4;
        canvas.line(left, row, right, row, grid);
        if width >= 150 {
            canvas.text(
                0,
                row - 4,
                &format!(
                    "{:.2}",
                    bounds[0].1 - (bounds[0].1 - bounds[0].0) * n as f64 / 4.0
                ),
                fg,
            );
        }
    }
    if styles.values().any(|s| s.axis == 1) {
        canvas.line(right, top, right, bottom, fg);
        for n in 0..=4 {
            let row = top + (bottom - top) * n / 4;
            canvas.text(
                right + 4,
                row - 4,
                &format!(
                    "{:.2}",
                    bounds[1].1 - (bounds[1].1 - bounds[1].0) * n as f64 / 4.0
                ),
                fg,
            );
        }
    }
    canvas.line(left, top, left, bottom, fg);
    canvas.line(left, bottom, right, bottom, fg);
    canvas.text(left, 4, title, fg);
    let mut any = false;
    for (index, series) in results.iter().enumerate() {
        let style = &styles[required(series, "Id")?];
        let values = series["Values"].as_array().unwrap();
        let stamps = series["Timestamps"].as_array().unwrap();
        let mut previous = None;
        for (value, stamp) in values.iter().zip(stamps) {
            let point = (
                x(number(stamp, "metric timestamp")?),
                y(number(value, "metric value")?, style.axis),
            );
            if let Some((px, py)) = previous {
                canvas.line(px, py, point.0, point.1, style.color);
            }
            canvas.pixel(point.0, point.1, style.color);
            canvas.pixel(point.0 + 1, point.1, style.color);
            previous = Some(point);
            any = true;
        }
        if legend {
            let row = bottom + 24 + (index / 2) as i32 * 12;
            let column = left + (index % 2) as i32 * ((right - left) / 2);
            canvas.line(column, row + 3, column + 12, row + 3, style.color);
            canvas.text(
                column + 16,
                row,
                series["Label"].as_str().unwrap_or("metric"),
                fg,
            );
        }
    }
    for key in ["horizontal", "vertical"] {
        for annotation in annotations[key]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|a| a["visible"] != false)
        {
            let color = color(annotation.get("color"), [180, 70, 70])?;
            let label = annotation["label"].as_str().unwrap_or("");
            if key == "horizontal" {
                let value = number(&annotation["value"], "annotation value")?;
                let side = usize::from(annotation["yAxis"] == "right");
                if value >= bounds[side].0 && value <= bounds[side].1 {
                    let row = y(value, side);
                    canvas.line(left, row, right, row, color);
                    canvas.text(left + 4, row - 10, label, color);
                }
            } else {
                let t = time(required(annotation, "value")?, anchor)?;
                if t >= start && t <= end {
                    let column = x(t);
                    canvas.line(column, top, column, bottom, color);
                    canvas.text(column + 4, top + 4, label, color);
                }
            }
        }
    }
    if !any {
        canvas.text(
            left + (right - left) / 2 - 28,
            top + (bottom - top) / 2,
            "NO DATA",
            fg,
        );
    }
    for (position, t) in [(left, start), (right - 40, end)] {
        let text = chrono::DateTime::from_timestamp((t + offset as f64) as i64, 0)
            .map(|v| v.format("%H:%M").to_string())
            .unwrap_or_default();
        canvas.text(position, bottom + 8, &text, fg);
    }
    for (side, position) in [("left", left), ("right", right - 80)] {
        if let Some(label) = axes[side]["label"].as_str() {
            canvas.text(position, top - 12, label, fg);
        }
    }
    let mut bytes = vec![];
    {
        let mut encoder = png::Encoder::new(&mut bytes, width as u32, height as u32);
        encoder.set_color(png::ColorType::Rgb);
        encoder.set_depth(png::BitDepth::Eight);
        encoder.set_compression(png::Compression::Fast);
        let mut writer = encoder
            .write_header()
            .map_err(|e| Error::internal(e.to_string()))?;
        writer
            .write_image_data(&canvas.pixels)
            .map_err(|e| Error::internal(e.to_string()))?;
    }
    Ok(json!({"MetricWidgetImage":base64::engine::general_purpose::STANDARD.encode(bytes)}))
}
