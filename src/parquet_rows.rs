use axum::body::Bytes;
use parquet::{
    basic::Compression,
    file::reader::{FileReader, SerializedFileReader},
};

// Both consumers enforce separate limits on the JSON emitted from these pages.
pub(crate) fn open(
    bytes: &[u8],
    allow_zstd: bool,
    range: Option<std::ops::Range<usize>>,
) -> Result<(SerializedFileReader<Bytes>, usize), String> {
    let invalid = |error| format!("Invalid Parquet data: {error}");
    let mut options = parquet::file::serialized_reader::ReadOptionsBuilder::new();
    if let Some(range) = range {
        // S3 selects on the first page. The library's with_range uses group midpoints.
        options = options.with_predicate(Box::new(move |group, _| {
            group
                .columns()
                .iter()
                .map(|c| {
                    c.dictionary_page_offset()
                        .unwrap_or_else(|| c.data_page_offset())
                })
                .min()
                .is_some_and(|start| range.contains(&(start as usize)))
        }));
    }
    let reader =
        SerializedFileReader::new_with_options(Bytes::copy_from_slice(bytes), options.build())
            .map_err(invalid)?;
    let mut expanded = 0usize;
    for group in reader.metadata().row_groups() {
        for column in group.columns() {
            match column.compression() {
                Compression::UNCOMPRESSED | Compression::SNAPPY | Compression::GZIP(_) => {}
                Compression::ZSTD(_) if allow_zstd => {}
                codec => return Err(format!("Unsupported Parquet compression: {codec}")),
            }
            expanded = expanded
                .checked_add(column.uncompressed_size() as usize)
                .ok_or("Invalid Parquet expanded size")?;
        }
    }
    Ok((reader, expanded))
}
