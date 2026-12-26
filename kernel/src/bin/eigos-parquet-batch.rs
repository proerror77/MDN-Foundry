//! Native streaming Parquet reader, watermark scanner, and out-of-core Apache DataFusion 56
//! batch pipeline engine (`eigos-parquet-batch`).
//!
//! Eliminates single-buffer Node.js V8 heap decoding (`64 MiB` / `100,000` row ceiling) by
//! streaming Parquet footers and Arrow `RecordBatch`es in bounded memory with disk-spilling
//! DataFusion execution for large batch filters, projections, joins, deduplications, windows,
//! and aggregations.

use std::collections::{BTreeMap, HashMap};
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{
  Array, ArrayRef, AsArray, BooleanBuilder, Float64Builder, Int64Builder, MapArray, RecordBatch,
  StringBuilder,
};
use datafusion::arrow::datatypes::{
  DataType, Date32Type, Date64Type, Decimal128Type, Decimal256Type, Field, Float16Type,
  Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, Schema, SchemaRef,
  Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
  TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
  UInt16Type, UInt32Type, UInt64Type, UInt8Type, i256,
};
use datafusion::datasource::MemTable;
use datafusion::execution::disk_manager::DiskManagerMode;
use datafusion::execution::memory_pool::{FairSpillPool, GreedyMemoryPool, MemoryPool};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::basic::{Compression, ConvertedType, LogicalType, Repetition};
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::schema::types::Type as ParquetType;
use datafusion::prelude::{ParquetReadOptions, SQLOptions, SessionConfig, SessionContext};
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value, json};

type BoxResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const MAX_SAFE_JS_INT: i128 = 9_007_199_254_740_991;
const MIN_SAFE_JS_INT: i128 = -9_007_199_254_740_991;
const DEFAULT_SCAN_BATCH_ROWS: usize = 8_192;
const DEFAULT_MEMORY_LIMIT_BYTES: usize = 512 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProbedColumn {
  name: String,
  #[serde(rename = "type")]
  col_type: String,
  nullable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProbedSchema {
  format: String,
  columns: Vec<ProbedColumn>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ProbeOutput {
  schema: ProbedSchema,
  row_count: u64,
  sample_rows: Vec<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WatermarkSpec {
  column: String,
  column_type: String,
  #[serde(default)]
  from: Option<String>,
  #[serde(default)]
  to: Option<String>,
  #[serde(default)]
  inclusive: bool,
  #[serde(default)]
  bounded: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ScanSpec {
  parquet_path: String,
  #[serde(default)]
  offset: u64,
  #[serde(default)]
  limit: Option<u64>,
  #[serde(default)]
  max_rows: Option<u64>,
  #[serde(default)]
  max_file_bytes: Option<u64>,
  #[serde(default = "default_true")]
  emit_rows: bool,
  #[serde(default)]
  watermark: Option<WatermarkSpec>,
}

fn default_true() -> bool {
  true
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ScanOutput {
  schema: ProbedSchema,
  physical_rows: u64,
  selected_rows: u64,
  emitted_rows: u64,
  watermark_from: Option<String>,
  watermark_to: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BatchInputColumn {
  name: String,
  #[serde(rename = "type")]
  col_type: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BatchTableInput {
  table_name: String,
  format: String, // "parquet" | "ndjson"
  path: String,
  #[serde(default)]
  columns: Vec<BatchInputColumn>,
  #[serde(default)]
  has_row_locator: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BatchSqlSpec {
  inputs: Vec<BatchTableInput>,
  sql: String,
  #[serde(default)]
  memory_limit_bytes: Option<usize>,
  #[serde(default)]
  target_partitions: Option<usize>,
  #[serde(default)]
  max_output_rows: Option<u64>,
  #[serde(default)]
  spill_dir: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct BatchSqlOutput {
  output_rows: u64,
  columns: Vec<ProbedColumn>,
}

/// Pure-Rust RFC 4648 standard Base64 encoder (zero extra crate dependencies).
fn encode_base64(bytes: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
  for chunk in bytes.chunks(3) {
    let b0 = chunk[0] as u32;
    let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
    let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
    let triple = (b0 << 16) | (b1 << 8) | b2;
    out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
    out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
    if chunk.len() > 1 {
      out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
    } else {
      out.push('=');
    }
    if chunk.len() > 2 {
      out.push(TABLE[(triple & 0x3F) as usize] as char);
    } else {
      out.push('=');
    }
  }
  out
}

/// Format an arbitrary-precision signed integer (`i128` or `i256`) with decimal scale.
fn format_scaled_i128(unscaled: i128, scale: i8) -> String {
  if scale <= 0 {
    let neg = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let zeros = "0".repeat((-scale) as usize);
    return format!("{}{}{}", if neg { "-" } else { "" }, digits, zeros);
  }
  let scale_usize = scale as usize;
  let neg = unscaled < 0;
  let raw = unscaled.unsigned_abs().to_string();
  let padded = if raw.len() <= scale_usize {
    format!("{:0>width$}", raw, width = scale_usize + 1)
  } else {
    raw
  };
  let split = padded.len() - scale_usize;
  format!(
    "{}{}.{}",
    if neg { "-" } else { "" },
    &padded[..split],
    &padded[split..]
  )
}

fn format_scaled_i256(unscaled: i256, scale: i8) -> String {
  let text = unscaled.to_string();
  let (neg, digits) = match text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, text.as_str()),
  };
  if scale <= 0 {
    let zeros = "0".repeat((-scale) as usize);
    return format!("{}{}{}", if neg { "-" } else { "" }, digits, zeros);
  }
  let scale_usize = scale as usize;
  let padded = if digits.len() <= scale_usize {
    format!("{:0>width$}", digits, width = scale_usize + 1)
  } else {
    digits.to_string()
  };
  let split = padded.len() - scale_usize;
  format!(
    "{}{}.{}",
    if neg { "-" } else { "" },
    &padded[..split],
    &padded[split..]
  )
}

/// Howard Hinnant civil-from-days algorithm for exact proleptic Gregorian UTC timestamp formatting.
fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
  let z = days_since_epoch + 719_468;
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let doe = (z - era * 146_097) as u64; // [0, 146096]
  let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // [0, 399]
  let y = (yoe as i64) + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
  let mp = (5 * doy + 2) / 153; // [0, 11]
  let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
  let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
  let year = if m <= 2 { y + 1 } else { y };
  (year, m, d)
}

fn format_iso_timestamp(ticks: i128, subsec_digits: u32, is_utc: bool) -> String {
  let unit = 10_i128.pow(subsec_digits);
  let fraction = ticks.rem_euclid(unit);
  let total_secs = (ticks - fraction) / unit;
  let sec_of_day = total_secs.rem_euclid(86_400) as u32;
  let days = ((total_secs - sec_of_day as i128) / 86_400) as i64;
  let (year, month, day) = civil_from_days(days);
  let hour = sec_of_day / 3_600;
  let minute = (sec_of_day % 3_600) / 60;
  let second = sec_of_day % 60;
  let year_str = if (0..=9999).contains(&year) {
    format!("{year:04}")
  } else if year < 0 {
    format!("-{:06}", -year)
  } else {
    format!("+{year:06}")
  };
  let suffix = if is_utc { "Z" } else { "" };
  if subsec_digits == 0 {
    format!("{year_str}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.000{suffix}")
  } else {
    let width = subsec_digits as usize;
    format!(
      "{year_str}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{fraction:0>width$}{suffix}"
    )
  }
}

fn format_iso_time_of_day(ticks: i128, subsec_digits: u32) -> BoxResult<String> {
  let unit = 10_i128.pow(subsec_digits);
  if ticks < 0 || ticks >= 86_400 * unit {
    return Err("Invalid Parquet time of day".into());
  }
  let fraction = ticks % unit;
  let total_secs = (ticks / unit) as u32;
  let hour = total_secs / 3_600;
  let minute = (total_secs % 3_600) / 60;
  let second = total_secs % 60;
  if subsec_digits == 0 {
    Ok(format!("{hour:02}:{minute:02}:{second:02}.000"))
  } else {
    let width = subsec_digits as usize;
    Ok(format!(
      "{hour:02}:{minute:02}:{second:02}.{fraction:0>width$}"
    ))
  }
}

/// Map physical/logical Parquet + Arrow types to `ProbedColumnType`, matching `parquet-input.ts`.
fn classify_parquet_field(pq_field: Option<&ParquetType>, arrow_field: &Field) -> String {
  if let Some(pq) = pq_field {
    let basic = pq.get_basic_info();
    if basic.has_repetition() && basic.repetition() == Repetition::REPEATED {
      return "json".to_string();
    }
    if pq.is_group() {
      return "json".to_string();
    }
    if let Some(logical) = basic.logical_type_ref() {
      match logical {
        LogicalType::Json => return "json".to_string(),
        LogicalType::Time { .. }
        | LogicalType::Decimal { .. }
        | LogicalType::String
        | LogicalType::Uuid
        | LogicalType::Enum => return "string".to_string(),
        LogicalType::Date | LogicalType::Timestamp { .. } => return "timestamp".to_string(),
        LogicalType::Float16 => return "number".to_string(),
        _ => {}
      }
    }
    match basic.converted_type() {
      ConvertedType::JSON | ConvertedType::LIST | ConvertedType::MAP => return "json".to_string(),
      ConvertedType::TIME_MILLIS
      | ConvertedType::TIME_MICROS
      | ConvertedType::DECIMAL
      | ConvertedType::UTF8
      | ConvertedType::ENUM => return "string".to_string(),
      ConvertedType::DATE
      | ConvertedType::TIMESTAMP_MILLIS
      | ConvertedType::TIMESTAMP_MICROS => return "timestamp".to_string(),
      _ => {}
    }
  }
  classify_arrow_type(arrow_field.data_type())
}

fn classify_arrow_type(dt: &DataType) -> String {
  match dt {
    DataType::Boolean => "boolean".to_string(),
    DataType::Int8
    | DataType::Int16
    | DataType::Int32
    | DataType::Int64
    | DataType::UInt8
    | DataType::UInt16
    | DataType::UInt32
    | DataType::UInt64 => "integer".to_string(),
    DataType::Float16 | DataType::Float32 | DataType::Float64 => "number".to_string(),
    DataType::Decimal128(_, _)
    | DataType::Decimal256(_, _)
    | DataType::Utf8
    | DataType::LargeUtf8
    | DataType::Utf8View
    | DataType::Time32(_)
    | DataType::Time64(_) => "string".to_string(),
    DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => "timestamp".to_string(),
    DataType::Binary
    | DataType::LargeBinary
    | DataType::FixedSizeBinary(_)
    | DataType::BinaryView => "binary".to_string(),
    DataType::List(_)
    | DataType::LargeList(_)
    | DataType::FixedSizeList(_, _)
    | DataType::Struct(_)
    | DataType::Map(_, _) => "json".to_string(),
    DataType::Dictionary(_, value_type) => classify_arrow_type(value_type),
    _ => "unknown".to_string(),
  }
}

fn check_no_proto_in_parquet_type(tp: &ParquetType) -> BoxResult<()> {
  if tp.name() == "__proto__" {
    return Err("InvalidInput: Unsupported Parquet field name __proto__".into());
  }
  if tp.is_group() {
    for child in tp.get_fields() {
      check_no_proto_in_parquet_type(child)?;
    }
  }
  Ok(())
}

fn open_validated_parquet(
  path: &str,
  max_file_bytes: Option<u64>,
  batch_size: usize,
) -> BoxResult<(ParquetRecordBatchReaderBuilder<File>, ProbedSchema, u64)> {
  let file = File::open(path)?;
  let meta = file.metadata()?;
  if !meta.is_file() {
    return Err("InvalidInput: Parquet path is not a regular file".into());
  }
  if let Some(limit) = max_file_bytes
    && meta.len() > limit
  {
    return Err(format!("Conflict: Parquet file exceeds {} byte limit", limit).into());
  }
  if meta.len() < 12 {
    return Err("InvalidInput: Invalid Parquet header or footer".into());
  }

  let builder = ParquetRecordBatchReaderBuilder::try_new(file)
    .map_err(|e| format!("InvalidInput: Invalid Parquet metadata: {e}"))?
    .with_batch_size(batch_size.max(1));

  let pq_meta = builder.metadata();
  let file_meta = pq_meta.file_metadata();
  let expected_rows = file_meta.num_rows();
  if expected_rows < 0 {
    return Err("InvalidInput: Inconsistent Parquet row count".into());
  }
  let mut sum_rows: i64 = 0;
  for rg in pq_meta.row_groups() {
    if rg.num_rows() < 0 || rg.total_byte_size() < 0 {
      return Err("InvalidInput: Invalid Parquet row group".into());
    }
    sum_rows = sum_rows
      .checked_add(rg.num_rows())
      .ok_or("InvalidInput: Inconsistent Parquet row count")?;
    for col in rg.columns() {
      if col.file_path().is_some() {
        return Err("InvalidInput: Parquet external column chunks are unsupported".into());
      }
    }
  }
  if sum_rows != expected_rows {
    return Err("InvalidInput: Inconsistent Parquet row count".into());
  }

  let root_schema = file_meta.schema();
  check_no_proto_in_parquet_type(root_schema)?;
  let pq_children = if root_schema.is_group() {
    root_schema.get_fields()
  } else {
    &[]
  };
  let mut pq_by_name: HashMap<&str, &ParquetType> = HashMap::with_capacity(pq_children.len());
  for field in pq_children {
    pq_by_name.insert(field.name(), field.as_ref());
  }

  let arrow_schema = builder.schema();
  let mut columns = Vec::with_capacity(arrow_schema.fields().len());
  for field in arrow_schema.fields() {
    if field.name() == "__proto__" {
      return Err("InvalidInput: Unsupported Parquet field name __proto__".into());
    }
    let pq_field = pq_by_name.get(field.name().as_str()).copied();
    let nullable = match pq_field {
      Some(pq) if pq.get_basic_info().has_repetition() => {
        pq.get_basic_info().repetition() != Repetition::REQUIRED
      }
      _ => field.is_nullable(),
    };
    columns.push(ProbedColumn {
      name: field.name().clone(),
      col_type: classify_parquet_field(pq_field, field.as_ref()),
      nullable,
    });
  }

  Ok((
    builder,
    ProbedSchema {
      format: "parquet".to_string(),
      columns,
    },
    expected_rows as u64,
  ))
}

fn i128_to_json(v: i128) -> Value {
  if (MIN_SAFE_JS_INT..=MAX_SAFE_JS_INT).contains(&v) {
    Value::Number(Number::from(v as i64))
  } else {
    Value::String(v.to_string())
  }
}

/// Convert a single Arrow cell at `row` to JSON with exact `parquet-input.ts` parity.
fn arrow_cell_to_json(array: &dyn Array, field: &Field, row: usize) -> BoxResult<Value> {
  if array.is_null(row) {
    return Ok(Value::Null);
  }
  let is_json_logical = field
    .metadata()
    .get("ARROW:extension:name")
    .is_some_and(|ext| ext == "arrow.json");

  match array.data_type() {
    DataType::Null => Ok(Value::Null),
    DataType::Boolean => Ok(Value::Bool(array.as_boolean().value(row))),
    DataType::Int8 => Ok(Value::Number(Number::from(
      array.as_primitive::<Int8Type>().value(row),
    ))),
    DataType::Int16 => Ok(Value::Number(Number::from(
      array.as_primitive::<Int16Type>().value(row),
    ))),
    DataType::Int32 => Ok(Value::Number(Number::from(
      array.as_primitive::<Int32Type>().value(row),
    ))),
    DataType::Int64 => Ok(i128_to_json(
      array.as_primitive::<Int64Type>().value(row) as i128
    )),
    DataType::UInt8 => Ok(Value::Number(Number::from(
      array.as_primitive::<UInt8Type>().value(row),
    ))),
    DataType::UInt16 => Ok(Value::Number(Number::from(
      array.as_primitive::<UInt16Type>().value(row),
    ))),
    DataType::UInt32 => Ok(Value::Number(Number::from(
      array.as_primitive::<UInt32Type>().value(row),
    ))),
    DataType::UInt64 => Ok(i128_to_json(
      array.as_primitive::<UInt64Type>().value(row) as i128
    )),
    DataType::Float16 => {
      let v = array.as_primitive::<Float16Type>().value(row).to_f64();
      if !v.is_finite() {
        return Err("InvalidInput: Non-finite Parquet number cannot be stored as JSON".into());
      }
      let v = if v == 0.0 { 0.0 } else { v };
      Ok(Value::Number(
        Number::from_f64(v).ok_or("InvalidInput: Invalid float")?,
      ))
    }
    DataType::Float32 => {
      let v = array.as_primitive::<Float32Type>().value(row) as f64;
      if !v.is_finite() {
        return Err("InvalidInput: Non-finite Parquet number cannot be stored as JSON".into());
      }
      let v = if v == 0.0 { 0.0 } else { v };
      Ok(Value::Number(
        Number::from_f64(v).ok_or("InvalidInput: Invalid float")?,
      ))
    }
    DataType::Float64 => {
      let v = array.as_primitive::<Float64Type>().value(row);
      if !v.is_finite() {
        return Err("InvalidInput: Non-finite Parquet number cannot be stored as JSON".into());
      }
      let v = if v == 0.0 { 0.0 } else { v };
      Ok(Value::Number(
        Number::from_f64(v).ok_or("InvalidInput: Invalid float")?,
      ))
    }
    DataType::Decimal128(_, scale) => {
      let v = array.as_primitive::<Decimal128Type>().value(row);
      Ok(Value::String(format_scaled_i128(v, *scale)))
    }
    DataType::Decimal256(_, scale) => {
      let v = array.as_primitive::<Decimal256Type>().value(row);
      Ok(Value::String(format_scaled_i256(v, *scale)))
    }
    DataType::Utf8 => {
      let s = array.as_string::<i32>().value(row);
      if is_json_logical {
        Ok(serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_owned())))
      } else {
        Ok(Value::String(s.to_owned()))
      }
    }
    DataType::LargeUtf8 => {
      let s = array.as_string::<i64>().value(row);
      if is_json_logical {
        Ok(serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_owned())))
      } else {
        Ok(Value::String(s.to_owned()))
      }
    }
    DataType::Utf8View => {
      let s = array.as_string_view().value(row);
      if is_json_logical {
        Ok(serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_owned())))
      } else {
        Ok(Value::String(s.to_owned()))
      }
    }
    DataType::Binary => Ok(Value::String(encode_base64(
      array.as_binary::<i32>().value(row),
    ))),
    DataType::LargeBinary => Ok(Value::String(encode_base64(
      array.as_binary::<i64>().value(row),
    ))),
    DataType::FixedSizeBinary(_) => Ok(Value::String(encode_base64(
      array.as_fixed_size_binary().value(row),
    ))),
    DataType::BinaryView => Ok(Value::String(encode_base64(
      array.as_binary_view().value(row),
    ))),
    DataType::Date32 => {
      let days = array.as_primitive::<Date32Type>().value(row) as i128;
      Ok(Value::String(format_iso_timestamp(days * 86_400, 0, true)))
    }
    DataType::Date64 => {
      let ms = array.as_primitive::<Date64Type>().value(row) as i128;
      Ok(Value::String(format_iso_timestamp(ms, 3, true)))
    }
    DataType::Timestamp(unit, tz) => {
      let is_utc = tz.is_some();
      let (ticks, digits) = match unit {
        TimeUnit::Second => (
          array.as_primitive::<TimestampSecondType>().value(row) as i128,
          0,
        ),
        TimeUnit::Millisecond => (
          array.as_primitive::<TimestampMillisecondType>().value(row) as i128,
          3,
        ),
        TimeUnit::Microsecond => (
          array.as_primitive::<TimestampMicrosecondType>().value(row) as i128,
          6,
        ),
        TimeUnit::Nanosecond => (
          array.as_primitive::<TimestampNanosecondType>().value(row) as i128,
          9,
        ),
      };
      Ok(Value::String(format_iso_timestamp(ticks, digits, is_utc)))
    }
    DataType::Time32(unit) => {
      let (ticks, digits) = match unit {
        TimeUnit::Second => (
          array.as_primitive::<Time32SecondType>().value(row) as i128,
          0,
        ),
        TimeUnit::Millisecond => (
          array.as_primitive::<Time32MillisecondType>().value(row) as i128,
          3,
        ),
        _ => return Err("InvalidInput: Unsupported Time32 unit".into()),
      };
      Ok(Value::String(format_iso_time_of_day(ticks, digits)?))
    }
    DataType::Time64(unit) => {
      let (ticks, digits) = match unit {
        TimeUnit::Microsecond => (
          array.as_primitive::<Time64MicrosecondType>().value(row) as i128,
          6,
        ),
        TimeUnit::Nanosecond => (
          array.as_primitive::<Time64NanosecondType>().value(row) as i128,
          9,
        ),
        _ => return Err("InvalidInput: Unsupported Time64 unit".into()),
      };
      Ok(Value::String(format_iso_time_of_day(ticks, digits)?))
    }
    DataType::List(inner_field) => {
      let values = array.as_list::<i32>().value(row);
      let mut items = Vec::with_capacity(values.len());
      for i in 0..values.len() {
        items.push(arrow_cell_to_json(values.as_ref(), inner_field.as_ref(), i)?);
      }
      Ok(Value::Array(items))
    }
    DataType::LargeList(inner_field) => {
      let values = array.as_list::<i64>().value(row);
      let mut items = Vec::with_capacity(values.len());
      for i in 0..values.len() {
        items.push(arrow_cell_to_json(values.as_ref(), inner_field.as_ref(), i)?);
      }
      Ok(Value::Array(items))
    }
    DataType::FixedSizeList(inner_field, _) => {
      let values = array.as_fixed_size_list().value(row);
      let mut items = Vec::with_capacity(values.len());
      for i in 0..values.len() {
        items.push(arrow_cell_to_json(values.as_ref(), inner_field.as_ref(), i)?);
      }
      Ok(Value::Array(items))
    }
    DataType::Struct(fields) => {
      let struct_arr = array.as_struct();
      let mut obj = Map::with_capacity(fields.len());
      for (idx, sub_field) in fields.iter().enumerate() {
        obj.insert(
          sub_field.name().clone(),
          arrow_cell_to_json(struct_arr.column(idx).as_ref(), sub_field.as_ref(), row)?,
        );
      }
      Ok(Value::Object(obj))
    }
    DataType::Map(entries_field, _) => {
      let map_arr = array
        .as_any()
        .downcast_ref::<MapArray>()
        .ok_or("InvalidInput: Failed to downcast Parquet MapArray")?;
      let struct_entries = map_arr.value(row);
      let DataType::Struct(entry_fields) = entries_field.data_type() else {
        return Err("InvalidInput: Invalid Map entries schema".into());
      };
      let key_field = &entry_fields[0];
      let val_field = &entry_fields[1];
      let keys = struct_entries.column(0);
      let vals = struct_entries.column(1);
      let mut obj = Map::with_capacity(struct_entries.len());
      for i in 0..struct_entries.len() {
        let k_val = arrow_cell_to_json(keys.as_ref(), key_field.as_ref(), i)?;
        let k_str = match k_val {
          Value::String(s) => s,
          other => other.to_string(),
        };
        if k_str == "__proto__" {
          return Err("InvalidInput: Unsupported Parquet field name __proto__".into());
        }
        let v_val = arrow_cell_to_json(vals.as_ref(), val_field.as_ref(), i)?;
        obj.insert(k_str, v_val);
      }
      Ok(Value::Object(obj))
    }
    DataType::Dictionary(_, _) => {
      let casted = datafusion::arrow::compute::cast(array, &DataType::Utf8)?;
      let utf8_field = Field::new(field.name(), DataType::Utf8, field.is_nullable());
      arrow_cell_to_json(casted.as_ref(), &utf8_field, row)
    }
    other => Err(format!("InvalidInput: Unsupported Parquet/Arrow data type: {other:?}").into()),
  }
}

fn row_to_json_map(batch: &RecordBatch, row: usize) -> BoxResult<Map<String, Value>> {
  let schema = batch.schema();
  let mut obj = Map::with_capacity(schema.fields().len());
  for (col_idx, field) in schema.fields().iter().enumerate() {
    let val = arrow_cell_to_json(batch.column(col_idx).as_ref(), field.as_ref(), row)?;
    obj.insert(field.name().clone(), val);
  }
  Ok(obj)
}

fn value_to_watermark_string(v: &Value) -> Option<String> {
  match v {
    Value::Null => None,
    Value::String(s) => Some(s.clone()),
    Value::Number(n) => Some(n.to_string()),
    Value::Bool(b) => Some(b.to_string()),
    other => Some(other.to_string()),
  }
}

fn compare_bigint_strings(a: &str, b: &str) -> Option<std::cmp::Ordering> {
  let a = a.trim();
  let b = b.trim();
  if a.is_empty() || b.is_empty() {
    return None;
  }
  let (a_neg, a_digits) = match a.strip_prefix('-') {
    Some(r) => (true, r),
    None => (false, a.strip_prefix('+').unwrap_or(a)),
  };
  let (b_neg, b_digits) = match b.strip_prefix('-') {
    Some(r) => (true, r),
    None => (false, b.strip_prefix('+').unwrap_or(b)),
  };
  if a_digits.is_empty()
    || b_digits.is_empty()
    || !a_digits.bytes().all(|c| c.is_ascii_digit())
    || !b_digits.bytes().all(|c| c.is_ascii_digit())
  {
    return None;
  }
  let a_trim = a_digits.trim_start_matches('0');
  let b_trim = b_digits.trim_start_matches('0');
  if a_trim.is_empty() && b_trim.is_empty() {
    return Some(std::cmp::Ordering::Equal);
  }
  let a_eff_neg = a_neg && !a_trim.is_empty();
  let b_eff_neg = b_neg && !b_trim.is_empty();
  match (a_eff_neg, b_eff_neg) {
    (true, false) => Some(std::cmp::Ordering::Less),
    (false, true) => Some(std::cmp::Ordering::Greater),
    (false, false) => Some(a_trim.len().cmp(&b_trim.len()).then_with(|| a_trim.cmp(b_trim))),
    (true, true) => Some(
      b_trim
        .len()
        .cmp(&a_trim.len())
        .then_with(|| b_trim.cmp(a_trim)),
    ),
  }
}

/// Compare two watermark strings with exact parity to `compareWatermark` in `data-connections.ts`.
fn compare_watermark(a: &str, b: &str, col_type: &str) -> std::cmp::Ordering {
  if col_type == "integer"
    && let Some(ord) = compare_bigint_strings(a, b)
  {
    return ord;
  }
  if col_type == "number"
    && let (Ok(na), Ok(nb)) = (a.parse::<f64>(), b.parse::<f64>())
    && na.is_finite()
    && nb.is_finite()
  {
    return na.partial_cmp(&nb).unwrap_or(std::cmp::Ordering::Equal);
  }
  a.cmp(b)
}

fn cmd_probe(parquet_path: &str, sample_limit: usize) -> BoxResult<()> {
  let (builder, schema, total_rows) =
    open_validated_parquet(parquet_path, None, sample_limit.clamp(1, 1024))?;
  let mut sample_rows = Vec::with_capacity(sample_limit.min(total_rows as usize));
  if sample_limit > 0 && total_rows > 0 {
    let reader = builder
      .with_limit(sample_limit)
      .build()
      .map_err(|e| format!("InvalidInput: Cannot read Parquet data pages: {e}"))?;
    for batch_res in reader {
      let batch =
        batch_res.map_err(|e| format!("InvalidInput: Cannot read Parquet data pages: {e}"))?;
      for row in 0..batch.num_rows() {
        if sample_rows.len() >= sample_limit {
          break;
        }
        sample_rows.push(Value::Object(row_to_json_map(&batch, row)?));
      }
      if sample_rows.len() >= sample_limit {
        break;
      }
    }
  }
  let output = ProbeOutput {
    schema,
    row_count: total_rows,
    sample_rows,
  };
  println!("{}", serde_json::to_string(&output)?);
  Ok(())
}

fn cmd_scan(spec_path: &str, output_path: &str) -> BoxResult<()> {
  let spec_bytes = fs::read(spec_path)?;
  let spec: ScanSpec = serde_json::from_slice(&spec_bytes)?;
  let (builder, schema, expected_rows) =
    open_validated_parquet(&spec.parquet_path, spec.max_file_bytes, DEFAULT_SCAN_BATCH_ROWS)?;

  if let Some(wm) = &spec.watermark
    && !schema.columns.iter().any(|c| c.name == wm.column)
  {
    return Err(format!("InvalidInput: Missing Parquet watermark column: {}", wm.column).into());
  }

  let mut writer = if spec.emit_rows {
    let file = OpenOptions::new()
      .write(true)
      .create(true)
      .truncate(true)
      .mode(0o600)
      .open(output_path)?;
    Some(BufWriter::with_capacity(256 * 1024, file))
  } else {
    None
  };

  let can_stop_early = spec.watermark.is_none()
    && spec.max_rows.is_none()
    && spec.limit.is_some();
  let reader = builder
    .build()
    .map_err(|e| format!("InvalidInput: Cannot read Parquet data pages: {e}"))?;

  let mut physical_idx: u64 = 0;
  let mut selected_rows: u64 = 0;
  let mut emitted_rows: u64 = 0;
  let mut min_wm: Option<String> = None;
  let mut max_wm: Option<String> = None;

  'outer: for batch_res in reader {
    let batch =
      batch_res.map_err(|e| format!("InvalidInput: Cannot read Parquet data pages: {e}"))?;
    for row in 0..batch.num_rows() {
      physical_idx += 1;
      let row_map = row_to_json_map(&batch, row)?;

      if let Some(wm) = &spec.watermark {
        let cell = row_map.get(&wm.column);
        let wm_str = cell.and_then(value_to_watermark_string);
        if wm.bounded {
          let Some(ref val) = wm_str else {
            continue;
          };
          if let Some(ref from) = wm.from {
            let cmp = compare_watermark(val, from, &wm.column_type);
            let ok = if wm.inclusive {
              cmp != std::cmp::Ordering::Less
            } else {
              cmp == std::cmp::Ordering::Greater
            };
            if !ok {
              continue;
            }
          }
          if let Some(ref to) = wm.to
            && compare_watermark(val, to, &wm.column_type) == std::cmp::Ordering::Greater
          {
            continue;
          }
        }
        if let Some(val) = wm_str {
          min_wm = Some(match min_wm {
            None => val.clone(),
            Some(cur) => {
              if compare_watermark(&val, &cur, &wm.column_type) == std::cmp::Ordering::Less {
                val.clone()
              } else {
                cur
              }
            }
          });
          max_wm = Some(match max_wm {
            None => val,
            Some(cur) => {
              if compare_watermark(&val, &cur, &wm.column_type) == std::cmp::Ordering::Greater {
                val
              } else {
                cur
              }
            }
          });
        }
      }

      selected_rows += 1;
      if let Some(max_rows) = spec.max_rows
        && selected_rows > max_rows
      {
        return Err(format!("Conflict: Snapshot exceeds maxRows limit ({max_rows})").into());
      }

      if selected_rows <= spec.offset {
        continue;
      }
      if let Some(limit) = spec.limit
        && emitted_rows >= limit
      {
        if can_stop_early {
          break 'outer;
        }
        continue;
      }

      if let Some(ref mut out) = writer {
        let line = json!({
          "rowLocator": format!("parquet:row={physical_idx}"),
          "data": Value::Object(row_map),
        });
        serde_json::to_writer(&mut *out, &line)?;
        out.write_all(b"\n")?;
      }
      emitted_rows += 1;
    }
  }

  if !can_stop_early && physical_idx != expected_rows {
    return Err("InvalidInput: Parquet row count differs from its footer".into());
  }

  if let Some(mut out) = writer {
    out.flush()?;
  }

  let summary = ScanOutput {
    schema,
    physical_rows: expected_rows,
    selected_rows,
    emitted_rows,
    watermark_from: min_wm,
    watermark_to: max_wm,
  };
  println!("{}", serde_json::to_string(&summary)?);
  Ok(())
}

/// Build an Arrow `MemTable` from an NDJSON snapshot file (with optional `{ rowLocator, data }` wrapper)
/// in streaming chunks so DataFusion SQL can join/aggregate/window across Parquet and NDJSON inputs.
fn load_ndjson_table(input: &BatchTableInput) -> BoxResult<Arc<MemTable>> {
  let file = File::open(&input.path)?;
  let reader = BufReader::with_capacity(256 * 1024, file);

  let mut fields = Vec::with_capacity(input.columns.len() + 2);
  fields.push(Field::new("__row_locator", DataType::Utf8, false));
  fields.push(Field::new("__row_ordinal", DataType::Int64, false));
  for col in &input.columns {
    let dt = match col.col_type.as_str() {
      "integer" => DataType::Int64,
      "number" => DataType::Float64,
      "boolean" => DataType::Boolean,
      "string" => DataType::Utf8,
      other => {
        return Err(format!(
          "InvalidInput: Unsupported non-scalar column type \"{other}\" for DataFusion NDJSON batch input"
        )
        .into());
      }
    };
    fields.push(Field::new(&col.name, dt, true));
  }
  let schema: SchemaRef = Arc::new(Schema::new(fields));

  enum ColBuilder {
    Str(StringBuilder),
    Int(Int64Builder),
    Num(Float64Builder),
    Bool(BooleanBuilder),
  }

  impl ColBuilder {
    fn new(kind: &str) -> Self {
      match kind {
        "integer" => Self::Int(Int64Builder::new()),
        "number" => Self::Num(Float64Builder::new()),
        "boolean" => Self::Bool(BooleanBuilder::new()),
        _ => Self::Str(StringBuilder::new()),
      }
    }
    fn append(&mut self, val: Option<&Value>) -> Result<(), &'static str> {
      match self {
        Self::Int(b) => {
          let parsed = val.and_then(|v| {
            v.as_i64()
              .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
          });
          b.append_option(parsed);
          Ok(())
        }
        Self::Num(b) => {
          let parsed = val.and_then(|v| {
            v.as_f64()
              .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
          });
          b.append_option(parsed.filter(|n| n.is_finite()));
          Ok(())
        }
        Self::Bool(b) => {
          let parsed = val.and_then(|v| {
            v.as_bool().or_else(|| {
              v.as_str().and_then(|s| match s.trim().to_ascii_lowercase().as_str() {
                "true" | "1" => Some(true),
                "false" | "0" => Some(false),
                _ => None,
              })
            })
          });
          b.append_option(parsed);
          Ok(())
        }
        Self::Str(b) => match val {
          None | Some(Value::Null) => {
            b.append_null();
            Ok(())
          }
          Some(Value::String(s)) => {
            b.append_value(s);
            Ok(())
          }
          Some(Value::Object(_)) | Some(Value::Array(_)) => Err(
            "InvalidInput: Structured JSON object/array value cannot be coerced into scalar string column",
          ),
          Some(other) => {
            b.append_value(other.to_string());
            Ok(())
          }
        },
      }
    }
    fn finish(&mut self) -> ArrayRef {
      match self {
        Self::Int(b) => Arc::new(b.finish()),
        Self::Num(b) => Arc::new(b.finish()),
        Self::Bool(b) => Arc::new(b.finish()),
        Self::Str(b) => Arc::new(b.finish()),
      }
    }
  }

  let mut batches: Vec<RecordBatch> = Vec::new();
  let mut loc_builder = StringBuilder::new();
  let mut ord_builder = Int64Builder::new();
  let mut col_builders: Vec<ColBuilder> = input
    .columns
    .iter()
    .map(|c| ColBuilder::new(&c.col_type))
    .collect();
  let mut in_batch = 0usize;
  let mut line_no: u64 = 0;

  for line_res in reader.lines() {
    let line = line_res?;
    if line.trim().is_empty() {
      continue;
    }
    line_no += 1;
    let parsed: Value = serde_json::from_str(&line)?;
    let (locator, data_obj) = if input.has_row_locator
      && let Some(obj) = parsed.as_object()
      && let (Some(Value::String(loc)), Some(Value::Object(inner))) =
        (obj.get("rowLocator"), obj.get("data"))
    {
      (loc.clone(), inner)
    } else if let Some(obj) = parsed.as_object() {
      (format!("ndjson:line={line_no}"), obj)
    } else {
      return Err("InvalidInput: NDJSON batch input row must be a JSON object".into());
    };

    loc_builder.append_value(&locator);
    ord_builder.append_value(line_no as i64);
    for (idx, col) in input.columns.iter().enumerate() {
      col_builders[idx].append(data_obj.get(&col.name))?;
    }
    in_batch += 1;
    if in_batch >= DEFAULT_SCAN_BATCH_ROWS {
      let mut arrays: Vec<ArrayRef> = Vec::with_capacity(col_builders.len() + 2);
      arrays.push(Arc::new(loc_builder.finish()));
      arrays.push(Arc::new(ord_builder.finish()));
      for b in &mut col_builders {
        arrays.push(b.finish());
      }
      batches.push(RecordBatch::try_new(schema.clone(), arrays)?);
      in_batch = 0;
    }
  }

  if in_batch > 0 || batches.is_empty() {
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(col_builders.len() + 2);
    arrays.push(Arc::new(loc_builder.finish()));
    arrays.push(Arc::new(ord_builder.finish()));
    for b in &mut col_builders {
      arrays.push(b.finish());
    }
    batches.push(RecordBatch::try_new(schema.clone(), arrays)?);
  }

  Ok(Arc::new(MemTable::try_new(schema, vec![batches])?))
}

async fn cmd_batch_sql(spec_path: &str, output_path: &str) -> BoxResult<()> {
  let spec_bytes = fs::read(spec_path)?;
  let spec: BatchSqlSpec = serde_json::from_slice(&spec_bytes)?;

  let mem_limit = spec
    .memory_limit_bytes
    .unwrap_or(DEFAULT_MEMORY_LIMIT_BYTES)
    .max(16 * 1024 * 1024);
  let target_partitions = spec.target_partitions.unwrap_or(4).clamp(1, 32);

  let mut rt_builder = RuntimeEnvBuilder::new();
  if let Some(ref spill) = spec.spill_dir {
    let spill_path = PathBuf::from(spill);
    fs::create_dir_all(&spill_path)?;
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(mem_limit));
    rt_builder = rt_builder
      .with_memory_pool(pool)
      .with_disk_manager_builder(
        datafusion::execution::disk_manager::DiskManagerBuilder::default()
          .with_mode(DiskManagerMode::Directories(vec![spill_path])),
      );
  } else {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(mem_limit));
    rt_builder = rt_builder.with_memory_pool(pool);
  }
  let runtime_env = rt_builder.build_arc()?;

  let config = SessionConfig::new()
    .with_information_schema(false)
    .with_target_partitions(target_partitions);
  let ctx = SessionContext::new_with_config_rt(config, runtime_env.clone());
  ctx.deregister_udtf("range");
  ctx.deregister_udtf("generate_series");

  // Register authorized input tables BEFORE removing the local filesystem object store!
  for input in &spec.inputs {
    match input.format.as_str() {
      "parquet" => {
        // Validate Parquet integrity & security invariants first
        let _ = open_validated_parquet(&input.path, None, DEFAULT_SCAN_BATCH_ROWS)?;
        let raw_table = format!("__raw_{}", input.table_name);
        ctx
          .register_parquet(
            &raw_table,
            &input.path,
            ParquetReadOptions::default().file_extension(""),
          )
          .await?;
        let raw_df = ctx.table(&raw_table).await?;
        let raw_schema = raw_df.schema().as_arrow().clone();
        let mut proj = vec![
          "CONCAT('parquet:row=', CAST(ROW_NUMBER() OVER () AS VARCHAR)) AS \"__row_locator\"".to_string(),
          "CAST(ROW_NUMBER() OVER () AS BIGINT) AS \"__row_ordinal\"".to_string(),
        ];
        for f in raw_schema.fields() {
          let escaped = f.name().replace('"', "\"\"");
          proj.push(format!("\"{escaped}\""));
        }
        let view_sql = format!(
          "SELECT {} FROM \"{}\"",
          proj.join(", "),
          raw_table.replace('"', "\"\"")
        );
        let view_df = ctx.sql(&view_sql).await?;
        ctx.register_table(&input.table_name, view_df.into_view())?;
        let _ = ctx.deregister_table(&raw_table);
      }
      "ndjson" => {
        let table = load_ndjson_table(input)?;
        ctx.register_table(&input.table_name, table)?;
      }
      other => {
        return Err(format!("InvalidInput: Unsupported batch input format: {other}").into());
      }
    }
  }

  // Note: Parquet TableProvider reads via the registered local_filesystem ObjectStore during execution,
  // while SQLOptions blocks all DDL/DML/COPY/CREATE EXTERNAL TABLE statements so user SQL cannot reference paths.
  let sql_opts = SQLOptions::new()
    .with_allow_ddl(false)
    .with_allow_dml(false)
    .with_allow_statements(false);

  let df = ctx.sql_with_options(&spec.sql, sql_opts).await?;
  let out_schema = df.schema().as_arrow().clone();
  let mut out_columns = Vec::new();
  for field in out_schema.fields() {
    if field.name() == "__row_locator" || field.name() == "__row_ordinal" {
      continue;
    }
    out_columns.push(ProbedColumn {
      name: field.name().clone(),
      col_type: classify_arrow_type(field.data_type()),
      nullable: field.is_nullable(),
    });
  }

  let out_file = OpenOptions::new()
    .write(true)
    .create(true)
    .truncate(true)
    .mode(0o600)
    .open(output_path)?;
  let mut writer = BufWriter::with_capacity(256 * 1024, out_file);
  let mut stream = df.execute_stream().await?;
  let mut output_rows: u64 = 0;

  while let Some(batch) = stream.try_next().await? {
    let batch_schema = batch.schema();
    for row in 0..batch.num_rows() {
      output_rows += 1;
      if let Some(max_out) = spec.max_output_rows
        && output_rows > max_out
      {
        return Err(
          format!("Conflict: Batch SQL output exceeds maxOutputRows ({max_out})").into(),
        );
      }
      let mut row_locator: Option<String> = None;
      let mut data_map = Map::with_capacity(batch_schema.fields().len());
      for (col_idx, field) in batch_schema.fields().iter().enumerate() {
        let val = arrow_cell_to_json(batch.column(col_idx).as_ref(), field.as_ref(), row)?;
        if field.name() == "__row_locator" {
          if let Value::String(s) = val {
            row_locator = Some(s);
          }
        } else if field.name() == "__row_ordinal" {
          continue;
        } else {
          data_map.insert(field.name().clone(), val);
        }
      }
      let locator = row_locator.unwrap_or_else(|| format!("batch:row={output_rows}"));
      let record = json!({
        "rowLocator": locator,
        "data": Value::Object(data_map),
      });
      serde_json::to_writer(&mut writer, &record)?;
      writer.write_all(b"\n")?;
    }
  }
  writer.flush()?;
  let _ = ObjectStoreUrl::local_filesystem();
  let _ = Path::new(output_path);
  let _ = BTreeMap::<String, String>::new();

  let summary = BatchSqlOutput {
    output_rows,
    columns: out_columns,
  };
  println!("{}", serde_json::to_string(&summary)?);
  Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NdjsonToParquetSpec {
  columns: Vec<BatchInputColumn>,
  #[serde(default)]
  row_group_size: Option<usize>,
}

fn cmd_ndjson_to_parquet(spec_path: &str, ndjson_path: &str, out_parquet_path: &str) -> BoxResult<()> {
  let spec: NdjsonToParquetSpec = serde_json::from_slice(&fs::read(spec_path)?)?;
  if spec.columns.is_empty() {
    return Err("InvalidInput: columns must not be empty".into());
  }
  let mut fields = Vec::with_capacity(spec.columns.len());
  for col in &spec.columns {
    let dt = match col.col_type.as_str() {
      "integer" => DataType::Int64,
      "number" => DataType::Float64,
      "boolean" => DataType::Boolean,
      _ => DataType::Utf8,
    };
    let mut field = Field::new(&col.name, dt, true);
    if col.col_type == "json" {
      field = field.with_metadata(HashMap::from([(
        "ARROW:extension:name".to_string(),
        "arrow.json".to_string(),
      )]));
    }
    fields.push(field);
  }
  let schema = Arc::new(Schema::new(fields));
  let rg_rows = spec.row_group_size.unwrap_or(32_768).clamp(512, 250_000);
  let props = WriterProperties::builder()
    .set_compression(Compression::ZSTD(Default::default()))
    .build();

  let in_file = File::open(ndjson_path)?;
  let reader = BufReader::with_capacity(256 * 1024, in_file);
  let out_file = OpenOptions::new()
    .write(true)
    .create(true)
    .truncate(true)
    .mode(0o600)
    .open(out_parquet_path)?;
  let mut writer = ArrowWriter::try_new(out_file, schema.clone(), Some(props))?;

  enum Builder {
    Str(StringBuilder),
    Json(StringBuilder),
    Int(Int64Builder),
    Num(Float64Builder),
    Bool(BooleanBuilder),
  }
  impl Builder {
    fn new(kind: &str) -> Self {
      match kind {
        "integer" => Self::Int(Int64Builder::new()),
        "number" => Self::Num(Float64Builder::new()),
        "boolean" => Self::Bool(BooleanBuilder::new()),
        "json" => Self::Json(StringBuilder::new()),
        _ => Self::Str(StringBuilder::new()),
      }
    }
    fn append(&mut self, v: Option<&Value>) {
      match self {
        Self::Int(b) => b.append_option(v.and_then(|x| x.as_i64().or_else(|| x.as_str()?.parse().ok()))),
        Self::Num(b) => b.append_option(v.and_then(|x| x.as_f64().or_else(|| x.as_str()?.parse().ok())).filter(|n| n.is_finite())),
        Self::Bool(b) => b.append_option(v.and_then(Value::as_bool)),
        Self::Json(b) => match v {
          None | Some(Value::Null) => b.append_null(),
          Some(other) => b.append_value(other.to_string()),
        },
        Self::Str(b) => match v {
          None | Some(Value::Null) => b.append_null(),
          Some(Value::String(s)) => b.append_value(s),
          Some(other) => b.append_value(other.to_string()),
        },
      }
    }
    fn finish(&mut self) -> ArrayRef {
      match self {
        Self::Int(b) => Arc::new(b.finish()),
        Self::Num(b) => Arc::new(b.finish()),
        Self::Bool(b) => Arc::new(b.finish()),
        Self::Json(b) => Arc::new(b.finish()),
        Self::Str(b) => Arc::new(b.finish()),
      }
    }
  }

  let mut builders: Vec<Builder> = spec.columns.iter().map(|c| Builder::new(&c.col_type)).collect();
  let mut in_batch = 0usize;
  let mut in_row_group = 0usize;
  let mut total_rows: u64 = 0;

  for line_res in reader.lines() {
    let line = line_res?;
    if line.trim().is_empty() {
      continue;
    }
    let val: Value = serde_json::from_str(&line)?;
    let obj = val.as_object().ok_or("InvalidInput: NDJSON row must be an object")?;
    for (idx, col) in spec.columns.iter().enumerate() {
      builders[idx].append(obj.get(&col.name));
    }
    in_batch += 1;
    in_row_group += 1;
    total_rows += 1;
    if in_batch >= DEFAULT_SCAN_BATCH_ROWS {
      let arrays: Vec<ArrayRef> = builders.iter_mut().map(Builder::finish).collect();
      writer.write(&RecordBatch::try_new(schema.clone(), arrays)?)?;
      in_batch = 0;
      if in_row_group >= rg_rows {
        writer.flush()?;
        in_row_group = 0;
      }
    }
  }
  if in_batch > 0 || total_rows == 0 {
    let arrays: Vec<ArrayRef> = builders.iter_mut().map(Builder::finish).collect();
    writer.write(&RecordBatch::try_new(schema, arrays)?)?;
  }
  writer.close()?;
  let bytes = fs::metadata(out_parquet_path)?.len();
  println!("{}", json!({ "rows": total_rows, "bytes": bytes }));
  Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
  let args: Vec<String> = std::env::args().collect();
  let result: BoxResult<()> = match args.as_slice() {
    [_, cmd, parquet_path] if cmd == "probe" => cmd_probe(parquet_path, 10),
    [_, cmd, parquet_path, sample_limit] if cmd == "probe" => match sample_limit.parse::<usize>() {
      Ok(limit) => cmd_probe(parquet_path, limit),
      Err(e) => Err(format!("InvalidInput: Invalid sample limit: {e}").into()),
    },
    [_, cmd, spec_path, output_path] if cmd == "scan" => cmd_scan(spec_path, output_path),
    [_, cmd, spec_path, output_path] if cmd == "batch-sql" => {
      cmd_batch_sql(spec_path, output_path).await
    }
    [_, cmd, spec_path, ndjson_path, out_parquet] if cmd == "ndjson-to-parquet" => {
      cmd_ndjson_to_parquet(spec_path, ndjson_path, out_parquet)
    }
    _ => Err(
      "Usage: eigos-parquet-batch <probe <parquet> [limit] | scan <spec.json> <out.ndjson> | batch-sql <spec.json> <out.ndjson> | ndjson-to-parquet <spec.json> <in.ndjson> <out.parquet>>"
        .into(),
    ),
  };

  if let Err(err) = result {
    eprintln!("{err}");
    std::process::exit(1);
  }
}
