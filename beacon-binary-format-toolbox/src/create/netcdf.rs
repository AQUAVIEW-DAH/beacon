use beacon_arrow_netcdf::reader::*;
use beacon_binary_format::entry::{ArrayCollection, Column, Entry};
use futures::StreamExt;

pub const FILE_EXTENSION: &str = "nc";

/// Match the chunk size that `parquet.rs` uses for its RecordBatch reader.
const CHUNK_SIZE: usize = 128_000;

pub async fn read_entry(path: &str, skip_column_on_error: bool) -> Result<Entry, anyhow::Error> {
    let reader = NetCDFArrowReader::new(path)?;

    let mut stream = reader.read_as_arrow_stream(CHUNK_SIZE).await?;

    let mut array_collections = vec![];
    while let Some(batch_result) = stream.next().await {
        let batch = match batch_result {
            Ok(b) => b,
            Err(err) => {
                if skip_column_on_error {
                    eprintln!("Error reading NetCDF batch: {}", err);
                    continue;
                }
                return Err(err);
            }
        };

        let batch_schema = batch.schema();
        let mut columns = Vec::new();
        for i in 0..batch.num_columns() {
            let array = batch.column(i);
            let field = batch_schema.field(i);
            let name = field.name().to_string();
            let column = Column::try_from_arrow(name, array.clone()).map_err(|e| {
                anyhow::anyhow!(
                    "Failed to convert column '{}' to Column: {}",
                    field.name(),
                    e
                )
            })?;
            columns.push(column);
        }

        let array_collection = ArrayCollection::new(
            "netcdf_collection",
            Box::new(columns.into_iter()),
        );
        array_collections.push(array_collection);
    }

    match array_collections.len() {
        0 => Err(anyhow::anyhow!(
            "No valid record batches found in the NetCDF file."
        )),
        1 => {
            let entry = Entry::new(array_collections.into_iter().next().unwrap());
            Ok(entry)
        }
        _ => {
            let entry = Entry::new_chunked(Box::new(array_collections.into_iter()));
            Ok(entry)
        }
    }
}
