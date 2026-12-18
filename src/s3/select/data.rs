use super::*;

pub(super) struct Rows {
    pub columns: Vec<String>,
    pub values: Vec<Vec<Value>>,
}
// Advance both boundaries to the next record start, retaining a partial final record.
fn lines(bytes: &[u8], range: std::ops::Range<usize>, delimiter: u8) -> &[u8] {
    let next = |pos: usize| {
        if pos == 0 || bytes[pos - 1] == delimiter {
            pos
        } else {
            bytes[pos..]
                .iter()
                .position(|b| *b == delimiter)
                .map_or(bytes.len(), |i| pos + i + 1)
        }
    };
    &bytes[next(range.start)..next(range.end)]
}

pub(super) fn parse(
    input: roxmltree::Node<'_, '_>,
    bytes: &[u8],
    range: Option<std::ops::Range<usize>>,
) -> Result<(Rows, usize), Error> {
    let csv = child(input, "CSV");
    let json = child(input, "JSON");
    let parquet = child(input, "Parquet");
    if usize::from(csv.is_some()) + usize::from(json.is_some()) + usize::from(parquet.is_some())
        != 1
    {
        return Err(failure(
            "InvalidRequest",
            "Specify exactly one input format",
        ));
    }
    if parquet.is_some() {
        use parquet::file::reader::FileReader;
        let (reader, processed) = crate::parquet_rows::open(bytes, false, range)
            .map_err(|message| failure("ParquetParsingError", message))?;
        let metadata = reader.metadata().file_metadata();
        let fields = metadata.schema().get_fields();
        let count = reader
            .metadata()
            .row_groups()
            .iter()
            .try_fold(0usize, |n, group| n.checked_add(group.num_rows() as usize))
            .ok_or_else(|| failure("ParquetParsingError", "Invalid row count"))?;
        if processed > MAX_BYTES
            || count > 100_000
            || fields.len() > 1000
            || count * fields.len() > 2_000_000
        {
            return Err(Error::unsupported("S3 Select local Parquet input limits"));
        }
        let columns = fields.iter().map(|field| field.name().to_owned()).collect();
        let invalid = |error| {
            failure(
                "ParquetParsingError",
                format!("Invalid Parquet record: {error}"),
            )
        };
        let mut values = Vec::with_capacity(count);
        let mut decoded = 0;
        for row in reader.get_row_iter(None).map_err(invalid)? {
            let row = row.map_err(invalid)?;
            let cells: Vec<_> = row
                .get_column_iter()
                .map(|(_, field)| match field {
                    parquet::record::Field::ListInternal(list) => list
                        .elements()
                        .last()
                        .map_or(Value::Null, |last| last.to_json_value()),
                    _ => field.to_json_value(),
                })
                .collect();
            decoded += serde_json::to_vec(&cells)?.len();
            if decoded > MAX_BYTES || values.len() >= count {
                return Err(Error::unsupported(
                    "S3 Select local decoded Parquet input limits",
                ));
            }
            values.push(cells);
        }
        return Ok((Rows { columns, values }, processed));
    }
    if let Some(config) = csv {
        let header = option(config, "FileHeaderInfo", "NONE");
        if !matches!(header, "NONE" | "IGNORE" | "USE") {
            return Err(failure("InvalidFileHeaderInfo", "Invalid FileHeaderInfo"));
        }
        let quote = single(config, "QuoteCharacter", b'"')?;
        let escape = single(config, "QuoteEscapeCharacter", b'"')?;
        let record = single(config, "RecordDelimiter", b'\n')?;
        let allow = option(config, "AllowQuotedRecordDelimiter", "false");
        if !matches!(allow, "true" | "false") {
            return Err(failure(
                "InvalidRequest",
                "Invalid AllowQuotedRecordDelimiter",
            ));
        }
        let mut builder = csv::ReaderBuilder::new();
        builder
            .has_headers(false)
            .flexible(true)
            .delimiter(single(config, "FieldDelimiter", b',')?)
            .quote(quote)
            .double_quote(escape == quote)
            .escape((escape != quote).then_some(escape));
        builder.terminator(if record == b'\n' {
            csv::Terminator::CRLF
        } else {
            csv::Terminator::Any(record)
        });
        builder.comment(Some(single(config, "Comments", b'#')?));
        let (prefix, bytes) = if let Some(mut range) = range {
            let header_end = if header == "NONE" {
                0
            } else {
                bytes
                    .iter()
                    .position(|b| *b == record)
                    .map_or(bytes.len(), |i| i + 1)
            };
            range.start = range.start.max(header_end);
            range.end = range.end.max(header_end);
            (&bytes[..header_end], lines(bytes, range, record))
        } else {
            (&bytes[..0], bytes)
        };
        let mut reader = builder.from_reader(prefix.chain(bytes));
        let mut columns = Vec::new();
        let mut values = Vec::new();
        for (index, record) in reader.records().enumerate() {
            let record = record.map_err(|e| failure("CSVParsingError", e.to_string()))?;
            if index == 0 && header != "NONE" {
                if header == "USE" {
                    columns = record.iter().map(str::to_owned).collect();
                }
                continue;
            }
            if allow == "false" && record.iter().any(|v| v.contains(['\r', '\n'])) {
                return Err(failure(
                    "CSVParsingError",
                    "Quoted record delimiters require AllowQuotedRecordDelimiter",
                ));
            }
            if record.len() > 1000
                || values.len() >= 100_000
                || (values.len() + 1) * record.len() > 2_000_000
            {
                return Err(Error::unsupported("S3 Select local row/column/cell limits"));
            }
            values.push(
                record
                    .iter()
                    .map(|v| Value::String(v.to_owned()))
                    .collect::<Vec<_>>(),
            );
        }
        let width = values.iter().map(Vec::len).max().unwrap_or(columns.len());
        if header != "USE" {
            columns = (1..=width).map(|i| format!("_{i}")).collect();
        }
        if width > columns.len() {
            return Err(failure(
                "CSVParsingError",
                "More fields than header columns",
            ));
        }
        if values.len() * columns.len() > 2_000_000 {
            return Err(Error::unsupported("S3 Select local cell limit"));
        }
        for row in &mut values {
            row.resize(columns.len(), Value::Null);
        }
        return Ok((Rows { columns, values }, bytes.len()));
    }
    let bytes = range.map_or(bytes, |r| lines(bytes, r, b'\n'));
    let config = json.expect("JSON input");
    let mut records = Vec::new();
    match option(config, "Type", "") {
        "LINES" => {
            let text = std::str::from_utf8(bytes)
                .map_err(|_| failure("JSONParsingError", "JSON must be UTF-8"))?;
            for line in text.lines().filter(|v| !v.trim().is_empty()) {
                if records.len() >= 100_000 {
                    return Err(Error::unsupported("S3 Select local row limit"));
                }
                records.push(
                    serde_json::from_str::<Value>(line)
                        .map_err(|e| failure("JSONParsingError", e.to_string()))?,
                );
            }
        }
        "DOCUMENT" => {
            let value = serde_json::from_slice::<Value>(bytes)
                .map_err(|e| failure("JSONParsingError", e.to_string()))?;
            records.push(value);
        }
        _ => {
            return Err(failure(
                "InvalidJsonType",
                "JSON Type must be DOCUMENT or LINES",
            ));
        }
    }
    if records.iter().any(|v| !v.is_object()) {
        return Err(Error::unsupported(
            "S3 Select JSON array/scalar roots; use object records",
        ));
    }
    let mut columns = Vec::new();
    for row in &records {
        for key in row.as_object().expect("object").keys() {
            if !columns.contains(key) {
                columns.push(key.clone());
                if columns.len() > 1000 || columns.len() * records.len() > 2_000_000 {
                    return Err(Error::unsupported("S3 Select local column/cell limits"));
                }
            }
        }
    }
    let values = records
        .iter()
        .map(|row| {
            columns
                .iter()
                .map(|c| row.get(c).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    Ok((Rows { columns, values }, bytes.len()))
}

pub(super) fn serialize(output: roxmltree::Node<'_, '_>, rows: &Rows) -> Result<Vec<u8>, Error> {
    let csv = child(output, "CSV");
    let json = child(output, "JSON");
    if csv.is_some() == json.is_some() {
        return Err(failure(
            "InvalidRequest",
            "Specify exactly one output format",
        ));
    }
    if let Some(config) = json {
        let delimiter = delimiter(config)?;
        if delimiter.is_empty() || delimiter.len() > 2 {
            return Err(failure("InvalidRequest", "Invalid JSON record delimiter"));
        }
        let mut bytes = Vec::new();
        for row in &rows.values {
            let object: serde_json::Map<String, Value> = rows
                .columns
                .iter()
                .cloned()
                .zip(row.iter().cloned())
                .collect();
            bytes.extend(serde_json::to_vec(&object)?);
            bytes.extend(delimiter.as_bytes());
        }
        return Ok(bytes);
    }
    let config = csv.expect("CSV output");
    let delimiter = delimiter(config)?;
    let quote = single(config, "QuoteCharacter", b'"')?;
    let escape = single(config, "QuoteEscapeCharacter", b'"')?;
    let fields = option(config, "QuoteFields", "ASNEEDED");
    if !matches!(fields, "ALWAYS" | "ASNEEDED") {
        return Err(failure("InvalidQuoteFields", "Invalid QuoteFields"));
    }
    let mut builder = csv::WriterBuilder::new();
    builder
        .delimiter(single(config, "FieldDelimiter", b',')?)
        .quote(quote)
        .double_quote(escape == quote)
        .escape(escape)
        .quote_style(if fields == "ALWAYS" {
            csv::QuoteStyle::Always
        } else {
            csv::QuoteStyle::Necessary
        });
    builder.terminator(match delimiter.as_ref() {
        "\r\n" => csv::Terminator::CRLF,
        v if v.len() == 1 && v.is_ascii() => csv::Terminator::Any(v.as_bytes()[0]),
        _ => return Err(failure("InvalidRequest", "Invalid CSV record delimiter")),
    });
    let mut writer = builder.from_writer(Vec::new());
    for row in &rows.values {
        writer
            .write_record(row.iter().map(|v| match v {
                Value::Null => String::new(),
                Value::String(v) => v.clone(),
                v => v.to_string(),
            }))
            .map_err(|e| failure("InternalError", e.to_string()))?;
    }
    writer
        .into_inner()
        .map_err(|e| failure("InternalError", e.to_string()))
}
