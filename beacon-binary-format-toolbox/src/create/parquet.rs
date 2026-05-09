use beacon_binary_format::entry::Entry;
use beacon_binary_format::entry::{ArrayCollection, Column};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::fs::File;

pub const FILE_EXTENSION: &str = "parquet";

pub fn read_entry(path: &str) -> Result<Entry, anyhow::Error> {
    // Open the Parquet file
    let file =
        File::open(path).map_err(|e| anyhow::anyhow!("Failed to open Parquet file: {}", e))?;

    // Create a Parquet reader
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| anyhow::anyhow!("Failed to create Parquet reader: {}", e))?;

    let reader = builder
        .with_batch_size(128_000)
        .build()
        .map_err(|e| anyhow::anyhow!("Failed to build Parquet record batch reader: {}", e))?;

    // Stream each Arrow RecordBatch as its own ArrayCollection on demand.
    // The iterator owns the parquet reader (and the underlying File), so
    // batches stay paged in only while the BBFWriter consumes them. The
    // previous accumulate-into-Vec approach OOMed on Parquets > a few GB
    // of expanded row data (e.g. 20M-row WOD with hundreds of columns).
    let collections = reader.map(|batch_result| {
        let batch = batch_result.expect("Failed to read Parquet record batch");
        let batch_schema = batch.schema();
        let mut columns = Vec::new();
        for i in 0..batch.num_columns() {
            let array = batch.column(i);
            let field = batch_schema.field(i);
            let name = field.name().to_string();
            let column = Column::try_from_arrow(name, array.clone())
                .expect("Failed to convert arrow array to Column");
            columns.push(column);
        }
        ArrayCollection::new("parquet_collection", Box::new(columns.into_iter()))
    });

    Ok(Entry::new_chunked(Box::new(collections)))
}
