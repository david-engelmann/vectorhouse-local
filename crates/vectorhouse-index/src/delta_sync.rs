//! Real Delta table reader and watermark tracker powered by `delta-rs`.

use std::collections::HashMap;
use std::path::Path;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Date64Array, FixedSizeListArray, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeListArray, LargeStringArray,
    ListArray, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, NaiveDate, Utc};
use deltalake::kernel::scalars::ScalarExt;
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};
use url::Url;

use crate::error::IndexError;

/// Tracks the last Delta table version synced into an index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaSyncWatermark {
    /// Resolved Delta table URI or path.
    pub table_uri: String,
    /// Delta log version last ingested.
    pub version: i64,
    /// UNIX epoch timestamp (ms) when the sync completed.
    pub last_synced_at_ms: i64,
    /// Row count loaded at that version.
    pub row_count: usize,
}

/// Snapshot read from a Delta table via `delta-rs`.
#[derive(Debug, Clone)]
pub struct DeltaTableRead {
    /// Resolved table URI.
    pub table_uri: String,
    /// Committed Delta table version.
    pub version: i64,
    /// Rows converted to JSON maps (including partition column values).
    pub rows: Vec<Map<String, Value>>,
}

/// Converts a local path or URI string into a `url::Url` suitable for `deltalake::open_table_with_storage_options`.
pub fn resolve_table_url(raw: &str) -> Result<Url, IndexError> {
    if raw.contains("://") {
        Url::parse(raw)
            .map_err(|e| IndexError::DeltaSync(format!("invalid table URI `{raw}`: {e}")))
    } else {
        let path = Path::new(raw);
        let abs = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| IndexError::DeltaSync(format!("failed to resolve cwd: {e}")))?
                .join(path)
        };
        Url::from_directory_path(&abs).map_err(|_| {
            IndexError::DeltaSync(format!(
                "failed to convert local path `{}` to file URI",
                abs.display()
            ))
        })
    }
}

/// Returns the committed Delta table version without reading Parquet data files.
pub async fn peek_delta_version(
    table_uri: &str,
    storage_options: &HashMap<String, String>,
) -> Result<i64, IndexError> {
    let url = resolve_table_url(table_uri)?;
    let table = deltalake::open_table_with_storage_options(url, storage_options.clone())
        .await
        .map_err(|e| {
            IndexError::DeltaSync(format!("failed to open Delta table `{table_uri}`: {e}"))
        })?;
    table
        .version()
        .ok_or_else(|| {
            IndexError::DeltaSync(format!(
                "Delta table `{table_uri}` has no committed version"
            ))
        })
        .and_then(|v| {
            i64::try_from(v)
                .map_err(|_| IndexError::DeltaSync(format!("Delta version {v} overflows i64")))
        })
}

/// Reads all active Parquet rows from a Delta table via `delta-rs` and `parquet`.
pub async fn read_delta_table(
    table_uri: &str,
    storage_options: &HashMap<String, String>,
) -> Result<DeltaTableRead, IndexError> {
    let url = resolve_table_url(table_uri)?;
    let table = deltalake::open_table_with_storage_options(url.clone(), storage_options.clone())
        .await
        .map_err(|e| {
            IndexError::DeltaSync(format!("failed to open Delta table `{table_uri}`: {e}"))
        })?;

    let version_u64 = table.version().ok_or_else(|| {
        IndexError::DeltaSync(format!(
            "Delta table `{table_uri}` has no committed version"
        ))
    })?;
    let version = i64::try_from(version_u64)
        .map_err(|_| IndexError::DeltaSync(format!("Delta version {version_u64} overflows i64")))?;
    let snapshot = table
        .snapshot()
        .map_err(|e| IndexError::DeltaSync(format!("failed to load Delta snapshot: {e}")))?;

    let store = table.object_store();
    let files: Vec<(object_store::path::Path, HashMap<String, Option<String>>)> = snapshot
        .log_data()
        .into_iter()
        .map(|add| {
            let obj_path = add.object_store_path();
            let partitions: HashMap<String, Option<String>> = add
                .partition_values()
                .map(|p| {
                    p.fields()
                        .iter()
                        .zip(p.values().iter())
                        .map(|(f, v)| {
                            let s = if v.is_null() {
                                None
                            } else {
                                Some(ScalarExt::serialize(v))
                            };
                            (f.name().to_string(), s)
                        })
                        .collect()
                })
                .unwrap_or_default();
            (obj_path, partitions)
        })
        .collect();
    drop(table);

    let mut rows = Vec::new();

    for (obj_path, partitions) in files {
        let bytes = store
            .get(&obj_path)
            .await
            .map_err(|e| {
                IndexError::DeltaSync(format!("failed reading parquet `{obj_path}`: {e}"))
            })?
            .bytes()
            .await
            .map_err(|e| {
                IndexError::DeltaSync(format!("failed buffering parquet `{obj_path}`: {e}"))
            })?;

        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .map_err(|e| IndexError::DeltaSync(format!("invalid parquet `{obj_path}`: {e}")))?;
        let reader = builder
            .build()
            .map_err(|e| IndexError::DeltaSync(format!("failed building parquet reader: {e}")))?;

        for batch_res in reader {
            let batch = batch_res.map_err(|e| {
                IndexError::DeltaSync(format!("failed decoding parquet batch: {e}"))
            })?;
            append_record_batch(&batch, &partitions, &mut rows)?;
        }
    }

    Ok(DeltaTableRead {
        table_uri: url.to_string(),
        version,
        rows,
    })
}

fn append_record_batch(
    batch: &RecordBatch,
    partitions: &HashMap<String, Option<String>>,
    out: &mut Vec<Map<String, Value>>,
) -> Result<(), IndexError> {
    let schema = batch.schema();
    for row_idx in 0..batch.num_rows() {
        let mut map = Map::with_capacity(schema.fields().len() + partitions.len());
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(col_idx);
            let value = array_value_to_json(col, row_idx)?;
            map.insert(field.name().clone(), value);
        }
        for (k, v) in partitions {
            if !map.contains_key(k) {
                let json_val = match v {
                    Some(s) => Value::String(s.clone()),
                    None => Value::Null,
                };
                map.insert(k.clone(), json_val);
            }
        }
        out.push(map);
    }
    Ok(())
}

fn array_value_to_json(array: &ArrayRef, row: usize) -> Result<Value, IndexError> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    match array.data_type() {
        DataType::Null => Ok(Value::Null),
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|a| Value::Bool(a.value(row)))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast BooleanArray".into())),
        DataType::Int8 => array
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast Int8Array".into())),
        DataType::Int16 => array
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast Int16Array".into())),
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast Int32Array".into())),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast Int64Array".into())),
        DataType::UInt8 => array
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast UInt8Array".into())),
        DataType::UInt16 => array
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast UInt16Array".into())),
        DataType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast UInt32Array".into())),
        DataType::UInt64 => array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| Value::Number(Number::from(a.value(row))))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast UInt64Array".into())),
        DataType::Float32 => {
            let a = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| IndexError::DeltaSync("failed to downcast Float32Array".into()))?;
            let v = f64::from(a.value(row));
            Ok(Number::from_f64(v)
                .map(Value::Number)
                .unwrap_or(Value::Null))
        }
        DataType::Float64 => {
            let a = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| IndexError::DeltaSync("failed to downcast Float64Array".into()))?;
            Ok(Number::from_f64(a.value(row))
                .map(Value::Number)
                .unwrap_or(Value::Null))
        }
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| Value::String(a.value(row).to_string()))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast StringArray".into())),
        DataType::LargeUtf8 => array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| Value::String(a.value(row).to_string()))
            .ok_or_else(|| IndexError::DeltaSync("failed to downcast LargeStringArray".into())),
        DataType::Date32 => {
            let a = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| IndexError::DeltaSync("failed to downcast Date32Array".into()))?;
            let base = NaiveDate::from_ymd_opt(1970, 1, 1)
                .ok_or_else(|| IndexError::DeltaSync("invalid epoch date".into()))?;
            let d = base + chrono::Duration::days(i64::from(a.value(row)));
            Ok(Value::String(d.format("%Y-%m-%d").to_string()))
        }
        DataType::Date64 => {
            let a = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .ok_or_else(|| IndexError::DeltaSync("failed to downcast Date64Array".into()))?;
            let dt = DateTime::<Utc>::from_timestamp_millis(a.value(row))
                .map(|d| d.format("%Y-%m-%d").to_string())
                .unwrap_or_default();
            Ok(Value::String(dt))
        }
        DataType::Timestamp(unit, _) => {
            let dt_opt = match unit {
                arrow::datatypes::TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .and_then(|a| DateTime::<Utc>::from_timestamp(a.value(row), 0)),
                arrow::datatypes::TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .and_then(|a| DateTime::<Utc>::from_timestamp_millis(a.value(row))),
                arrow::datatypes::TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .and_then(|a| DateTime::<Utc>::from_timestamp_micros(a.value(row))),
                arrow::datatypes::TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .map(|a| DateTime::<Utc>::from_timestamp_nanos(a.value(row))),
            };
            Ok(Value::String(
                dt_opt.map(|d| d.to_rfc3339()).unwrap_or_default(),
            ))
        }
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| IndexError::DeltaSync("failed to downcast ListArray".into()))?;
            let sub = list.value(row);
            let mut items = Vec::with_capacity(sub.len());
            for i in 0..sub.len() {
                items.push(array_value_to_json(&sub, i)?);
            }
            Ok(Value::Array(items))
        }
        DataType::LargeList(_) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| IndexError::DeltaSync("failed to downcast LargeListArray".into()))?;
            let sub = list.value(row);
            let mut items = Vec::with_capacity(sub.len());
            for i in 0..sub.len() {
                items.push(array_value_to_json(&sub, i)?);
            }
            Ok(Value::Array(items))
        }
        DataType::FixedSizeList(_, _) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    IndexError::DeltaSync("failed to downcast FixedSizeListArray".into())
                })?;
            let sub = list.value(row);
            let mut items = Vec::with_capacity(sub.len());
            for i in 0..sub.len() {
                items.push(array_value_to_json(&sub, i)?);
            }
            Ok(Value::Array(items))
        }
        other => Err(IndexError::DeltaSync(format!(
            "unsupported Arrow data type in Delta table: {other:?}"
        ))),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Float32Builder, Int64Array, ListBuilder, StringArray};
    use arrow::datatypes::{Field, Schema};
    use deltalake::kernel::{ArrayType, DataType as KernelDataType, PrimitiveType, StructField};
    use deltalake::operations::create::CreateBuilder;
    use deltalake::writer::{DeltaWriter, RecordBatchWriter};

    use super::*;

    #[tokio::test]
    async fn reads_real_delta_table_and_tracks_version() {
        let dir = tempfile::tempdir().unwrap();
        let uri = resolve_table_url(dir.path().to_str().unwrap()).unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("text", DataType::Utf8, false),
            Field::new("year", DataType::Int64, false),
            Field::new(
                "embedding",
                DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
                true,
            ),
        ]));

        let mut emb = ListBuilder::new(Float32Builder::new());
        emb.values().append_slice(&[1.0, 0.0, 0.0]);
        emb.append(true);
        emb.values().append_slice(&[0.0, 1.0, 0.0]);
        emb.append(true);

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["doc-1", "doc-2"])),
                Arc::new(StringArray::from(vec!["first doc", "second doc"])),
                Arc::new(Int64Array::from(vec![2024, 2025])),
                Arc::new(emb.finish()),
            ],
        )
        .unwrap();

        let mut table = CreateBuilder::new()
            .with_location(uri.to_string())
            .with_columns(vec![
                StructField::new(
                    "id",
                    KernelDataType::Primitive(PrimitiveType::String),
                    false,
                ),
                StructField::new(
                    "text",
                    KernelDataType::Primitive(PrimitiveType::String),
                    false,
                ),
                StructField::new(
                    "year",
                    KernelDataType::Primitive(PrimitiveType::Long),
                    false,
                ),
                StructField::new(
                    "embedding",
                    KernelDataType::Array(Box::new(ArrayType::new(
                        KernelDataType::Primitive(PrimitiveType::Float),
                        true,
                    ))),
                    true,
                ),
            ])
            .await
            .unwrap();
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();
        writer.write(batch).await.unwrap();
        let ver = writer.flush_and_commit(&mut table).await.unwrap();
        assert_eq!(ver, 1);

        let read = read_delta_table(dir.path().to_str().unwrap(), &HashMap::new())
            .await
            .unwrap();
        assert_eq!(read.version, 1);
        assert_eq!(read.rows.len(), 2);
        assert_eq!(read.rows[0]["id"], "doc-1");
        assert_eq!(read.rows[1]["year"], 2025);
        assert_eq!(
            peek_delta_version(dir.path().to_str().unwrap(), &HashMap::new())
                .await
                .unwrap(),
            1
        );
    }
}
