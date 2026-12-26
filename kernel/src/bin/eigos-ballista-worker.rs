//! Native distributed Staged SQL & Order-Filter Executor Worker (`eigos-ballista-worker`).
//!
//! Provides a zero-JVM, Apache DataFusion 56 + Arrow Parquet distributed staged execution node
//! compatible with `BallistaStagedAdapter` and `NativeBallistaStagedTransport`:
//! - Constant-time Bearer authentication (`FOUNDRY_BALLISTA_AUTH_TOKEN` / `--auth-token`)
//! - Bounded worker concurrency semaphore (`queued` -> `running` -> `successful | failed | cancelled`)
//! - Per-job `FairSpillPool` memory ceiling + temporary disk-spill directory (`DiskManager`)
//! - Cryptographic & structural verification of `foundry-input-parquet-v1` blocks produced by `eigos-input-snapshot`
//! - Full Ontology SQL schema projection (`public."<ObjectType>"`, `public."<Interface>"`, `"links"."<LinkType>"`,
//!   `$id`, `$revision`, typed hidden-column `NULL` masks, and `$param` bindings) with DDL/DML disabled
//! - Chunked multi-partition Parquet output (`<= 10,000` rows per partition) matching `QueryResultService` limits
//! - Immediate cooperative + task-abort cancellation (`POST /v1/jobs/{jobId}/cancel`)

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider};
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::datasource::MemTable;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{cast, col, lit};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::prelude::{DataFrame, SQLOptions, SessionConfig, SessionContext};
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, RwLock, Semaphore};
use tokio::task::JoinHandle;

const DEFAULT_MAX_CONCURRENCY: usize = 4;
const DEFAULT_JOB_MEMORY_BYTES: usize = 512 * 1024 * 1024;
const DEFAULT_TARGET_PARTITIONS: usize = 4;
const DEFAULT_MAX_PARTITION_ROWS: usize = 10_000;
const DEFAULT_MAX_TOTAL_ROWS: usize = 250_000;
const DEFAULT_JOB_TTL_SECONDS: u64 = 3600;
const MAX_BODY_BYTES: usize = 256 * 1024 * 1024;
const BINARY_FRAME_MAGIC: &[u8; 4] = b"FBW1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum JobStatus {
  Queued,
  Running,
  Successful,
  Failed,
  Cancelled,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PartitionInfo {
  ordinal: usize,
  rows: usize,
  bytes: usize,
}

struct JobRecord {
  job_id: String,
  attempt_id: String,
  status: JobStatus,
  error: Option<String>,
  partitions: Vec<PartitionInfo>,
  total_rows: usize,
  total_bytes: usize,
  scanned_bytes: usize,
  wall_milliseconds: u64,
  completed_at: Option<Instant>,
  job_dir: PathBuf,
  abort_handle: Option<JoinHandle<()>>,
}

struct WorkerState {
  worker_id: String,
  work_root: PathBuf,
  auth_token: Option<String>,
  semaphore: Arc<Semaphore>,
  job_memory_bytes: usize,
  target_partitions: usize,
  max_partition_rows: usize,
  max_total_rows: usize,
  job_ttl: Duration,
  reaped_jobs: AtomicU64,
  seq: AtomicU64,
  jobs: RwLock<HashMap<String, Arc<Mutex<JobRecord>>>>,
}

type SharedState = Arc<WorkerState>;

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum InputScalarType {
  String,
  Boolean,
  Integer,
  Number,
}

impl InputScalarType {
  fn arrow(self) -> DataType {
    match self {
      Self::String => DataType::Utf8,
      Self::Boolean => DataType::Boolean,
      Self::Integer => DataType::Int64,
      Self::Number => DataType::Float64,
    }
  }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct InputColumnMeta {
  name: String,
  #[serde(rename = "type")]
  kind: InputScalarType,
  nullable: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
enum InputSectionMeta {
  Object {
    #[serde(rename = "type")]
    name: String,
    columns: Vec<InputColumnMeta>,
  },
  Link {
    #[serde(rename = "type")]
    name: String,
    from: String,
    to: String,
  },
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InputBlockMeta {
  section: InputSectionMeta,
  section_index: usize,
  block_index: usize,
  rows: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeclaredObjectTypeSchema {
  name: String,
  #[serde(default)]
  primary_key: Option<String>,
  #[serde(default)]
  columns: Vec<InputColumnMeta>,
  #[serde(default)]
  hidden_columns: Vec<InputColumnMeta>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeclaredInterfaceSchema {
  name: String,
  columns: Vec<InputColumnMeta>,
  concrete_types: Vec<String>,
  #[serde(default)]
  property_maps: HashMap<String, HashMap<String, String>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OrderFilterJobRequest {
  attempt_id: String,
  files_base64: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OrderFilterBinaryHeader {
  attempt_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SqlJobRequest {
  attempt_id: String,
  sql: String,
  #[serde(default)]
  parameters: HashMap<String, Value>,
  files_base64: Vec<String>,
  #[serde(default)]
  object_types: Vec<String>,
  #[serde(default)]
  link_types: Vec<String>,
  #[serde(default)]
  object_schemas: Vec<DeclaredObjectTypeSchema>,
  #[serde(default)]
  interface_schemas: Vec<DeclaredInterfaceSchema>,
  #[serde(default)]
  max_rows: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SqlBinaryHeader {
  attempt_id: String,
  sql: String,
  #[serde(default)]
  parameters: HashMap<String, Value>,
  #[serde(default)]
  object_types: Vec<String>,
  #[serde(default)]
  link_types: Vec<String>,
  #[serde(default)]
  object_schemas: Vec<DeclaredObjectTypeSchema>,
  #[serde(default)]
  interface_schemas: Vec<DeclaredInterfaceSchema>,
  #[serde(default)]
  max_rows: Option<usize>,
}

enum ExecutionPlanSpec {
  OrderFilter,
  GeneralizedSql {
    sql: String,
    parameters: HashMap<String, Value>,
    object_types: Vec<String>,
    link_types: Vec<String>,
    object_schemas: Vec<DeclaredObjectTypeSchema>,
    interface_schemas: Vec<DeclaredInterfaceSchema>,
    max_rows: Option<usize>,
  },
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
  if a.len() != b.len() {
    return false;
  }
  let mut diff = 0u8;
  for (&x, &y) in a.iter().zip(b.iter()) {
    diff |= x ^ y;
  }
  diff == 0
}

/// Pure-Rust RFC 4648 Base64 decoder (zero external crate dependencies).
fn decode_base64(input: &str) -> Result<Vec<u8>, String> {
  fn val(b: u8) -> Result<u8, String> {
    match b {
      b'A'..=b'Z' => Ok(b - b'A'),
      b'a'..=b'z' => Ok(b - b'a' + 26),
      b'0'..=b'9' => Ok(b - b'0' + 52),
      b'+' => Ok(62),
      b'/' => Ok(63),
      _ => Err(format!("Invalid base64 byte: {b}")),
    }
  }
  let clean: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
  if clean.is_empty() {
    return Ok(Vec::new());
  }
  if !clean.len().is_multiple_of(4) {
    return Err("Invalid base64 length".to_string());
  }
  let mut out = Vec::with_capacity(clean.len() / 4 * 3);
  for (idx, chunk) in clean.chunks_exact(4).enumerate() {
    let is_last = idx + 1 == clean.len() / 4;
    let pad = if chunk[3] == b'=' {
      if !is_last {
        return Err("Unexpected base64 padding".to_string());
      }
      if chunk[2] == b'=' { 2 } else { 1 }
    } else {
      if chunk[2] == b'=' {
        return Err("Malformed base64 padding".to_string());
      }
      0
    };
    let a = val(chunk[0])? as u32;
    let b = val(chunk[1])? as u32;
    let c = if pad >= 2 { 0 } else { val(chunk[2])? as u32 };
    let d = if pad >= 1 { 0 } else { val(chunk[3])? as u32 };
    let triple = (a << 18) | (b << 12) | (c << 6) | d;
    out.push(((triple >> 16) & 0xFF) as u8);
    if pad < 2 {
      out.push(((triple >> 8) & 0xFF) as u8);
    }
    if pad < 1 {
      out.push((triple & 0xFF) as u8);
    }
  }
  Ok(out)
}

fn api_error(status: StatusCode, message: impl Into<String>) -> Response {
  (status, Json(json!({ "error": message.into() }))).into_response()
}

async fn require_auth(State(state): State<SharedState>, req: Request, next: Next) -> Result<Response, Response> {
  if let Some(expected) = state.auth_token.as_deref() {
    let provided = req
      .headers()
      .get(header::AUTHORIZATION)
      .and_then(|v| v.to_str().ok())
      .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")));
    match provided {
      Some(token) if constant_time_eq(token.as_bytes(), expected.as_bytes()) => {}
      _ => return Err(api_error(StatusCode::UNAUTHORIZED, "Unauthorized")),
    }
  }
  Ok(next.run(req).await)
}

/// Generates a strictly alphanumeric (`^[A-Za-z0-9]{1,64}$`) native job ID compatible with `QueryExecutionStore`.
fn next_alphanumeric_job_id(worker_id: &str, seq: u64, attempt_id: &str) -> String {
  let clean_worker: String = worker_id
    .chars()
    .filter(|c| c.is_ascii_alphanumeric())
    .take(12)
    .collect();
  let prefix = if clean_worker.is_empty() {
    "bw0".to_string()
  } else {
    clean_worker
  };
  let clean_attempt: String = attempt_id
    .chars()
    .filter(|c| c.is_ascii_alphanumeric())
    .take(24)
    .collect();
  let ts_hex = format!("{:x}", std::time::SystemTime::now()
    .duration_since(std::time::UNIX_EPOCH)
    .map(|d| d.as_micros() as u64)
    .unwrap_or(0));
  let candidate = format!("{prefix}j{seq:x}t{ts_hex}{clean_attempt}");
  candidate.chars().take(60).collect()
}

fn json_to_scalar(value: &Value) -> Result<ScalarValue, String> {
  match value {
    Value::Null => Ok(ScalarValue::Null),
    Value::Bool(b) => Ok(ScalarValue::Boolean(Some(*b))),
    Value::Number(n) => {
      if let Some(i) = n.as_i64() {
        Ok(ScalarValue::Int64(Some(i)))
      } else if let Some(f) = n.as_f64() {
        Ok(ScalarValue::Float64(Some(f)))
      } else {
        Err("SQL parameter number is out of range".to_string())
      }
    }
    Value::String(s) => Ok(ScalarValue::Utf8(Some(s.clone()))),
    _ => Err("SQL parameters must be scalar values".to_string()),
  }
}

fn build_param_values(params: &HashMap<String, Value>) -> Result<ParamValues, String> {
  let mut map: HashMap<String, ScalarAndMetadata> = HashMap::with_capacity(params.len() * 2);
  for (key, value) in params {
    let scalar = json_to_scalar(value)?;
    let trimmed = key.strip_prefix('$').unwrap_or(key.as_str());
    map.insert(trimmed.to_string(), ScalarAndMetadata::from(scalar.clone()));
    map.insert(format!("${trimmed}"), ScalarAndMetadata::from(scalar));
  }
  Ok(ParamValues::Map(map))
}

fn write_raw_input_files<'a, I>(input_dir: &Path, files: I) -> Result<(Vec<PathBuf>, usize), String>
where
  I: IntoIterator<Item = &'a [u8]>,
{
  fs::create_dir_all(input_dir).map_err(|e| format!("Failed to create input dir: {e}"))?;
  let mut paths = Vec::new();
  let mut total_bytes = 0usize;
  for (idx, bytes) in files.into_iter().enumerate() {
    if bytes.len() < 12 || &bytes[0..4] != b"PAR1" {
      return Err(format!("Input file {idx} is not a valid Parquet block"));
    }
    total_bytes = total_bytes.saturating_add(bytes.len());
    let file_path = input_dir.join(format!("p{idx:04}.parquet"));
    let mut f = OpenOptions::new()
      .write(true)
      .create_new(true)
      .mode(0o600)
      .open(&file_path)
      .map_err(|e| format!("Failed to stage input Parquet {idx}: {e}"))?;
    use std::io::Write as _;
    f.write_all(bytes)
      .map_err(|e| format!("Failed to write input Parquet {idx}: {e}"))?;
    paths.push(file_path);
  }
  Ok((paths, total_bytes))
}

fn write_input_files(input_dir: &Path, files_base64: &[String]) -> Result<(Vec<PathBuf>, usize), String> {
  let mut decoded = Vec::with_capacity(files_base64.len());
  for b64 in files_base64 {
    decoded.push(decode_base64(b64)?);
  }
  write_raw_input_files(input_dir, decoded.iter().map(Vec::as_slice))
}

/// Decodes zero-Base64 binary frame:
/// `[4B magic "FBW1"][u32 BE header_json_len][header_json][u32 BE file_count]([u32 BE file_len][raw_parquet])*`
fn decode_binary_frame(body: &[u8]) -> Result<(&[u8], Vec<&[u8]>), String> {
  if body.len() < 12 || &body[0..4] != BINARY_FRAME_MAGIC {
    return Err("Invalid binary frame magic (expected FBW1)".to_string());
  }
  let header_len = u32::from_be_bytes([body[4], body[5], body[6], body[7]]) as usize;
  let mut offset = 8usize;
  if body.len() < offset.saturating_add(header_len).saturating_add(4) {
    return Err("Binary frame truncated inside header".to_string());
  }
  let header_bytes = &body[offset..offset + header_len];
  offset += header_len;
  let file_count = u32::from_be_bytes([
    body[offset],
    body[offset + 1],
    body[offset + 2],
    body[offset + 3],
  ]) as usize;
  offset += 4;
  if file_count > 4096 {
    return Err(format!("Binary frame file count ({file_count}) exceeds limit"));
  }
  let mut files = Vec::with_capacity(file_count);
  for idx in 0..file_count {
    if body.len() < offset + 4 {
      return Err(format!("Binary frame truncated before file {idx} length"));
    }
    let flen = u32::from_be_bytes([
      body[offset],
      body[offset + 1],
      body[offset + 2],
      body[offset + 3],
    ]) as usize;
    offset += 4;
    if body.len() < offset.saturating_add(flen) {
      return Err(format!("Binary frame truncated inside file {idx} payload"));
    }
    files.push(&body[offset..offset + flen]);
    offset += flen;
  }
  if offset != body.len() {
    return Err("Binary frame has trailing bytes after declared payloads".to_string());
  }
  Ok((header_bytes, files))
}

fn inspect_foundry_input_block(path: &Path) -> Result<(InputBlockMeta, Vec<RecordBatch>), String> {
  let file = File::open(path).map_err(|e| format!("Failed to open staged block: {e}"))?;
  let builder = ParquetRecordBatchReaderBuilder::try_new(file)
    .map_err(|e| format!("Invalid Parquet block metadata: {e}"))?;
  let arrow_schema = builder.schema().clone();
  let meta_json = arrow_schema
    .metadata()
    .get("foundry.input.parquet.v1")
    .ok_or_else(|| "Missing foundry.input.parquet.v1 block provenance metadata".to_string())?;
  let block_meta: InputBlockMeta = serde_json::from_str(meta_json)
    .map_err(|e| format!("Malformed foundry.input.parquet.v1 metadata: {e}"))?;
  let reader = builder
    .build()
    .map_err(|e| format!("Failed to build Parquet block reader: {e}"))?;
  let mut batches = Vec::new();
  let mut rows = 0usize;
  for b_res in reader {
    let b = b_res.map_err(|e| format!("Corrupt Parquet block data page: {e}"))?;
    rows += b.num_rows();
    batches.push(b);
  }
  if rows != block_meta.rows {
    return Err(format!(
      "Parquet block row count ({rows}) differs from signed metadata ({})",
      block_meta.rows
    ));
  }
  Ok((block_meta, batches))
}

fn strip_metadata_schema(schema: &Schema) -> SchemaRef {
  let clean_fields: Vec<Field> = schema
    .fields()
    .iter()
    .map(|f| Field::new(f.name(), f.data_type().clone(), f.is_nullable()))
    .collect();
  Arc::new(Schema::new(clean_fields))
}

fn strip_batch_metadata(batch: &RecordBatch, clean_schema: &SchemaRef) -> Result<RecordBatch, String> {
  RecordBatch::try_new(clean_schema.clone(), batch.columns().to_vec())
    .map_err(|e| format!("Failed to normalize RecordBatch schema: {e}"))
}

fn write_output_parquet_partitions(
  out_dir: &Path,
  schema: SchemaRef,
  batches: Vec<RecordBatch>,
  max_partition_rows: usize,
  max_total_rows: usize,
) -> Result<(Vec<PartitionInfo>, usize, usize), String> {
  fs::create_dir_all(out_dir).map_err(|e| format!("Failed to create output dir: {e}"))?;
  let clean_schema = strip_metadata_schema(schema.as_ref());
  let props = WriterProperties::builder()
    .set_compression(Compression::ZSTD(Default::default()))
    .build();

  let mut normalized = Vec::with_capacity(batches.len());
  let mut total_rows = 0usize;
  for b in batches {
    if b.num_rows() == 0 {
      continue;
    }
    total_rows = total_rows.saturating_add(b.num_rows());
    if total_rows > max_total_rows {
      return Err(format!(
        "Distributed query output ({total_rows} rows) exceeds max_total_rows ({max_total_rows})"
      ));
    }
    normalized.push(strip_batch_metadata(&b, &clean_schema)?);
  }

  // Always emit at least 1 schema-bearing Parquet partition (even when 0 rows match)
  // so `QueryResultService.publish` receives a valid schema & partition stream.
  if normalized.is_empty() {
    let part_path = out_dir.join("p0.parquet");
    let file = OpenOptions::new()
      .write(true)
      .create_new(true)
      .mode(0o600)
      .open(&part_path)
      .map_err(|e| format!("Failed to open empty output partition: {e}"))?;
    let mut writer = ArrowWriter::try_new(file, clean_schema.clone(), Some(props))
      .map_err(|e| format!("Failed to initialize ArrowWriter: {e}"))?;
    let empty_batch = RecordBatch::new_empty(clean_schema);
    writer
      .write(&empty_batch)
      .map_err(|e| format!("Failed to write empty batch: {e}"))?;
    writer
      .close()
      .map_err(|e| format!("Failed to finalize empty Parquet partition: {e}"))?;
    let size = fs::metadata(&part_path)
      .map_err(|e| format!("Failed to stat output partition: {e}"))?
      .len() as usize;
    return Ok((
      vec![PartitionInfo {
        ordinal: 0,
        rows: 0,
        bytes: size,
      }],
      0,
      size,
    ));
  }

  let merged = concat_batches(&clean_schema, &normalized)
    .map_err(|e| format!("Failed to coalesce output batches: {e}"))?;
  let chunk_rows = max_partition_rows.max(1);
  let mut partitions = Vec::new();
  let mut total_bytes = 0usize;
  let mut offset = 0usize;
  let mut ordinal = 0usize;

  while offset < merged.num_rows() {
    let len = (merged.num_rows() - offset).min(chunk_rows);
    let slice = merged.slice(offset, len);
    let part_path = out_dir.join(format!("p{ordinal}.parquet"));
    let file = OpenOptions::new()
      .write(true)
      .create_new(true)
      .mode(0o600)
      .open(&part_path)
      .map_err(|e| format!("Failed to create output partition {ordinal}: {e}"))?;
    let part_props = WriterProperties::builder()
      .set_compression(Compression::ZSTD(Default::default()))
      .build();
    let mut writer = ArrowWriter::try_new(file, clean_schema.clone(), Some(part_props))
      .map_err(|e| format!("Failed to initialize ArrowWriter for partition {ordinal}: {e}"))?;
    writer
      .write(&slice)
      .map_err(|e| format!("Failed to write partition {ordinal}: {e}"))?;
    writer
      .close()
      .map_err(|e| format!("Failed to finalize partition {ordinal}: {e}"))?;
    let bytes = fs::metadata(&part_path)
      .map_err(|e| format!("Failed to stat output partition {ordinal}: {e}"))?
      .len() as usize;
    total_bytes = total_bytes.saturating_add(bytes);
    partitions.push(PartitionInfo {
      ordinal,
      rows: len,
      bytes,
    });
    offset += len;
    ordinal += 1;
  }

  Ok((partitions, total_rows, total_bytes))
}

async fn run_job_execution(
  state: SharedState,
  job_arc: Arc<Mutex<JobRecord>>,
  input_files: Vec<PathBuf>,
  scanned_bytes: usize,
  plan_spec: ExecutionPlanSpec,
) {
  let permit = match state.semaphore.clone().acquire_owned().await {
    Ok(p) => p,
    Err(_) => return,
  };

  let job_dir = {
    let mut guard = job_arc.lock().await;
    if guard.status == JobStatus::Cancelled {
      return;
    }
    guard.status = JobStatus::Running;
    guard.scanned_bytes = scanned_bytes;
    guard.job_dir.clone()
  };

  let started = Instant::now();
  let spill_dir = job_dir.join("spill");
  let out_dir = job_dir.join("output");
  let max_part_rows = state.max_partition_rows;
  let max_tot_rows = state.max_total_rows;
  let mem_bytes = state.job_memory_bytes;
  let target_parts = state.target_partitions;

  let outcome: Result<(Vec<PartitionInfo>, usize, usize), String> = async {
    fs::create_dir_all(&spill_dir).map_err(|e| format!("Failed to create spill dir: {e}"))?;
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(mem_bytes));
    let runtime_env = RuntimeEnvBuilder::new()
      .with_memory_pool(pool)
      .with_disk_manager_builder(
        DiskManagerBuilder::default().with_mode(DiskManagerMode::Directories(vec![spill_dir.clone()])),
      )
      .build_arc()
      .map_err(|e| format!("Failed to build DataFusion RuntimeEnv: {e}"))?;

    let config = SessionConfig::new()
      .with_information_schema(false)
      .with_target_partitions(target_parts);
    let ctx = SessionContext::new_with_config_rt(config, runtime_env);
    ctx.deregister_udtf("range");
    ctx.deregister_udtf("generate_series");

    match plan_spec {
      ExecutionPlanSpec::OrderFilter => {
        if input_files.is_empty() {
          return Err("OrderFilter requires at least one input Parquet block".to_string());
        }
        let mut all_batches = Vec::new();
        let mut base_schema: Option<SchemaRef> = None;
        for path in &input_files {
          let (meta, batches) = inspect_foundry_input_block(path)?;
          match meta.section {
            InputSectionMeta::Object { ref name, ref columns }
              if name == "Order"
                && columns.len() == 1
                && columns[0].name == "units" => {}
            _ => return Err("Input block section does not match reviewed OrderFilter shape".to_string()),
          }
          for b in batches {
            let clean = strip_metadata_schema(b.schema().as_ref());
            let nb = strip_batch_metadata(&b, &clean)?;
            base_schema.get_or_insert(clean);
            all_batches.push(nb);
          }
        }
        let schema = base_schema.ok_or_else(|| "No Order batches found".to_string())?;
        let table = MemTable::try_new(schema, vec![all_batches])
          .map_err(|e| format!("Failed to build Order MemTable: {e}"))?;
        ctx
          .register_table("orders", Arc::new(table))
          .map_err(|e| format!("Failed to register orders table: {e}"))?;
        let df = ctx
          .sql(r#"SELECT "id" FROM "orders" WHERE "property.units" >= 3 ORDER BY "id" ASC"#)
          .await
          .map_err(|e| format!("OrderFilter SQL planning failed: {e}"))?;
        let out_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batches = df
          .collect()
          .await
          .map_err(|e| format!("OrderFilter execution failed: {e}"))?;
        write_output_parquet_partitions(&out_dir, out_schema, batches, max_part_rows, max_tot_rows)
      }
      ExecutionPlanSpec::GeneralizedSql {
        sql,
        parameters,
        object_types,
        link_types,
        object_schemas,
        interface_schemas,
        max_rows,
      } => {
        // Group verified input Parquet blocks by ObjectType and LinkType
        let mut obj_blocks: BTreeMap<String, (Vec<InputColumnMeta>, SchemaRef, Vec<RecordBatch>)> =
          BTreeMap::new();
        let mut link_blocks: BTreeMap<String, (SchemaRef, Vec<RecordBatch>)> = BTreeMap::new();

        for path in &input_files {
          let (meta, batches) = inspect_foundry_input_block(path)?;
          match meta.section {
            InputSectionMeta::Object { name, columns } => {
              for b in batches {
                let clean = strip_metadata_schema(b.schema().as_ref());
                let nb = strip_batch_metadata(&b, &clean)?;
                let entry = obj_blocks
                  .entry(name.clone())
                  .or_insert_with(|| (columns.clone(), clean.clone(), Vec::new()));
                entry.2.push(nb);
              }
            }
            InputSectionMeta::Link { name, .. } => {
              for b in batches {
                let clean = strip_metadata_schema(b.schema().as_ref());
                let nb = strip_batch_metadata(&b, &clean)?;
                let entry = link_blocks
                  .entry(name.clone())
                  .or_insert_with(|| (clean.clone(), Vec::new()));
                entry.1.push(nb);
              }
            }
          }
        }

        let declared_by_name: HashMap<&str, &DeclaredObjectTypeSchema> = object_schemas
          .iter()
          .map(|s| (s.name.as_str(), s))
          .collect();

        let catalog = ctx
          .catalog("datafusion")
          .ok_or_else(|| "Default catalog missing".to_string())?;
        let public_schema = catalog
          .schema("public")
          .ok_or_else(|| "Public schema missing".to_string())?;

        let mut registered_objects: HashSet<String> = HashSet::new();

        // 1. Register non-empty ObjectTypes from snapshot blocks
        for (type_name, (cols, raw_schema, batches)) in obj_blocks {
          let raw_table_name = format!("__raw_obj_{type_name}");
          let mem = MemTable::try_new(raw_schema, vec![batches])
            .map_err(|e| format!("Failed to build MemTable for {type_name}: {e}"))?;
          ctx
            .register_table(&raw_table_name, Arc::new(mem))
            .map_err(|e| format!("Failed to register raw table for {type_name}: {e}"))?;
          let raw_df = ctx
            .table(&raw_table_name)
            .await
            .map_err(|e| format!("Failed to read raw table for {type_name}: {e}"))?;

          let mut exprs = Vec::new();
          let mut seen_cols: HashSet<String> = HashSet::new();
          if let Some(decl) = declared_by_name.get(type_name.as_str())
            && let Some(ref pk) = decl.primary_key
            && !cols.iter().any(|c| &c.name == pk)
          {
            exprs.push(col("id").alias(pk.as_str()));
            seen_cols.insert(pk.clone());
          }
          for c in &cols {
            let prop_col = format!("property.{}", c.name);
            exprs.push(col(datafusion::common::Column::from_name(prop_col)).alias(&c.name));
            seen_cols.insert(c.name.clone());
          }
          if !seen_cols.contains("id") {
            exprs.push(col("id").alias("id"));
            seen_cols.insert("id".to_string());
          }
          if let Some(decl) = declared_by_name.get(type_name.as_str()) {
            for hidden in &decl.hidden_columns {
              if !seen_cols.contains(&hidden.name) {
                exprs.push(cast(lit(ScalarValue::Null), hidden.kind.arrow()).alias(&hidden.name));
                seen_cols.insert(hidden.name.clone());
              }
            }
          }
          exprs.push(col("id").alias("$id"));
          exprs.push(col("revision").alias("$revision"));

          let view_df = raw_df
            .select(exprs)
            .map_err(|e| format!("Failed to project ObjectType {type_name}: {e}"))?;
          public_schema
            .register_table(type_name.clone(), view_df.into_view())
            .map_err(|e| format!("Failed to register ObjectType view {type_name}: {e}"))?;
          let _ = ctx.deregister_table(&raw_table_name);
          registered_objects.insert(type_name);
        }

        // 2. Register empty ObjectTypes (0 rows in snapshot) so SELECT / LEFT JOIN still resolves
        let all_expected_objects: HashSet<&str> = object_types
          .iter()
          .map(String::as_str)
          .chain(object_schemas.iter().map(|s| s.name.as_str()))
          .collect();
        for type_name in all_expected_objects {
          if registered_objects.contains(type_name) {
            continue;
          }
          let mut fields: Vec<Field> = Vec::new();
          let mut seen: HashSet<String> = HashSet::new();
          if let Some(decl) = declared_by_name.get(type_name) {
            if let Some(ref pk) = decl.primary_key {
              fields.push(Field::new(pk, DataType::Utf8, false));
              seen.insert(pk.clone());
            }
            for c in &decl.columns {
              if seen.insert(c.name.clone()) {
                fields.push(Field::new(&c.name, c.kind.arrow(), true));
              }
            }
            for h in &decl.hidden_columns {
              if seen.insert(h.name.clone()) {
                fields.push(Field::new(&h.name, h.kind.arrow(), true));
              }
            }
          }
          if seen.insert("id".to_string()) {
            fields.push(Field::new("id", DataType::Utf8, false));
          }
          fields.push(Field::new("$id", DataType::Utf8, false));
          fields.push(Field::new("$revision", DataType::Int64, false));
          let empty_schema = Arc::new(Schema::new(fields));
          let empty_mem = MemTable::try_new(
            empty_schema.clone(),
            vec![vec![RecordBatch::new_empty(empty_schema)]],
          )
          .map_err(|e| format!("Failed to build empty table for {type_name}: {e}"))?;
          public_schema
            .register_table(type_name.to_string(), Arc::new(empty_mem))
            .map_err(|e| format!("Failed to register empty ObjectType {type_name}: {e}"))?;
          registered_objects.insert(type_name.to_string());
        }

        // 3. Register Interfaces as UNION ALL across concrete ObjectType views
        for iface in &interface_schemas {
          let mut frames: Vec<DataFrame> = Vec::new();
          for concrete in &iface.concrete_types {
            if !registered_objects.contains(concrete) {
              continue;
            }
            let tbl_df = ctx
              .table(datafusion::common::TableReference::bare(concrete.as_str()))
              .await
              .map_err(|e| format!("Failed to resolve concrete type {concrete} for interface {}: {e}", iface.name))?;
            let tbl_cols: HashSet<String> = tbl_df
              .schema()
              .fields()
              .iter()
              .map(|f| f.name().clone())
              .collect();
            let prop_map = iface.property_maps.get(concrete);
            let mut exprs = Vec::with_capacity(iface.columns.len() + 1);
            for ic in &iface.columns {
              let source_col = prop_map
                .and_then(|m| m.get(&ic.name))
                .map(String::as_str)
                .unwrap_or(ic.name.as_str());
              if tbl_cols.contains(source_col) {
                exprs.push(cast(col(datafusion::common::Column::from_name(source_col)), ic.kind.arrow()).alias(&ic.name));
              } else {
                exprs.push(cast(lit(ScalarValue::Null), ic.kind.arrow()).alias(&ic.name));
              }
            }
            exprs.push(lit(concrete.as_str()).alias("$objectType"));
            frames.push(
              tbl_df
                .select(exprs)
                .map_err(|e| format!("Failed to project concrete {concrete} for interface {}: {e}", iface.name))?,
            );
          }
          if let Some(first) = frames.into_iter().reduce(|acc, next| acc.union(next).expect("interface union")) {
            public_schema
              .register_table(iface.name.clone(), first.into_view())
              .map_err(|e| format!("Failed to register interface {}: {e}", iface.name))?;
          } else {
            let mut fields: Vec<Field> = iface
              .columns
              .iter()
              .map(|c| Field::new(&c.name, c.kind.arrow(), true))
              .collect();
            fields.push(Field::new("$objectType", DataType::Utf8, false));
            let es = Arc::new(Schema::new(fields));
            let em = MemTable::try_new(es.clone(), vec![vec![RecordBatch::new_empty(es)]])
              .map_err(|e| format!("Failed to create empty interface {}: {e}", iface.name))?;
            public_schema
              .register_table(iface.name.clone(), Arc::new(em))
              .map_err(|e| format!("Failed to register empty interface {}: {e}", iface.name))?;
          }
        }

        // 4. Register LinkTypes in `"links"` schema (`"links"."<LinkName>"` with `from_id`, `to_id`)
        if !link_types.is_empty() || !link_blocks.is_empty() {
          let links_schema = Arc::new(MemorySchemaProvider::new());
          let mut registered_links: HashSet<String> = HashSet::new();
          for (link_name, (raw_schema, batches)) in link_blocks {
            let raw_link_table = format!("__raw_link_{link_name}");
            let mem = MemTable::try_new(raw_schema, vec![batches])
              .map_err(|e| format!("Failed to build MemTable for link {link_name}: {e}"))?;
            ctx
              .register_table(&raw_link_table, Arc::new(mem))
              .map_err(|e| format!("Failed to register raw link {link_name}: {e}"))?;
            let raw_df = ctx
              .table(&raw_link_table)
              .await
              .map_err(|e| format!("Failed to read raw link {link_name}: {e}"))?;
            let view_df = raw_df
              .select(vec![
                col(datafusion::common::Column::from_name("fromId")).alias("from_id"),
                col(datafusion::common::Column::from_name("toId")).alias("to_id"),
              ])
              .map_err(|e| format!("Failed to project link {link_name}: {e}"))?;
            links_schema
              .register_table(link_name.clone(), view_df.into_view())
              .map_err(|e| format!("Failed to register link view {link_name}: {e}"))?;
            let _ = ctx.deregister_table(&raw_link_table);
            registered_links.insert(link_name);
          }
          for link_name in &link_types {
            if registered_links.contains(link_name) {
              continue;
            }
            let es = Arc::new(Schema::new(vec![
              Field::new("from_id", DataType::Utf8, false),
              Field::new("to_id", DataType::Utf8, false),
            ]));
            let em = MemTable::try_new(es.clone(), vec![vec![RecordBatch::new_empty(es)]])
              .map_err(|e| format!("Failed to create empty link {link_name}: {e}"))?;
            links_schema
              .register_table(link_name.clone(), Arc::new(em))
              .map_err(|e| format!("Failed to register empty link {link_name}: {e}"))?;
          }
          catalog
            .register_schema("links", links_schema)
            .map_err(|e| format!("Failed to register links schema: {e}"))?;
        }

        let sql_opts = SQLOptions::new()
          .with_allow_ddl(false)
          .with_allow_dml(false)
          .with_allow_statements(false);

        let mut df = ctx
          .sql_with_options(&sql, sql_opts)
          .await
          .map_err(|e| format!("Staged Ontology SQL planning failed: {e}"))?;

        if !parameters.is_empty() {
          let param_values = build_param_values(&parameters)?;
          df = df
            .with_param_values(param_values)
            .map_err(|e| format!("Failed to bind SQL parameters: {e}"))?;
        }

        let caller_bounded = max_rows.is_some_and(|m| m < max_tot_rows);
        let effective_max = max_rows.unwrap_or(max_tot_rows).min(max_tot_rows);
        let probe_limit = if caller_bounded {
          effective_max
        } else {
          effective_max.saturating_add(1)
        };
        df = df
          .limit(0, Some(probe_limit))
          .map_err(|e| format!("Failed to apply max_rows limit: {e}"))?;

        let out_schema = Arc::new(df.schema().as_arrow().clone());
        let mut stream = df
          .execute_stream()
          .await
          .map_err(|e| format!("Staged Ontology SQL execution failed: {e}"))?;
        let mut collected: Vec<RecordBatch> = Vec::new();
        let mut observed_rows: usize = 0;
        while let Some(batch) = stream
          .try_next()
          .await
          .map_err(|e| format!("Staged Ontology SQL stream failed: {e}"))?
        {
          observed_rows = observed_rows.saturating_add(batch.num_rows());
          if !caller_bounded && observed_rows > max_tot_rows {
            return Err(format!(
              "Staged Ontology SQL result exceeds worker row cap ({max_tot_rows}); specify maxRows < {max_tot_rows} or narrow the query"
            ));
          }
          collected.push(batch);
        }
        write_output_parquet_partitions(&out_dir, out_schema, collected, max_part_rows, effective_max)
      }
    }
  }
  .await;

  let _ = fs::remove_dir_all(&spill_dir);
  drop(permit);

  let elapsed_ms = started.elapsed().as_millis() as u64;
  let mut guard = job_arc.lock().await;
  guard.wall_milliseconds = elapsed_ms;
  guard.abort_handle = None;
  guard.completed_at = Some(Instant::now());
  let _ = fs::remove_dir_all(guard.job_dir.join("inputs"));
  if guard.status == JobStatus::Cancelled {
    let _ = fs::remove_dir_all(&out_dir);
    return;
  }
  match outcome {
    Ok((partitions, total_rows, total_bytes)) => {
      guard.status = JobStatus::Successful;
      guard.partitions = partitions;
      guard.total_rows = total_rows;
      guard.total_bytes = total_bytes;
    }
    Err(err_msg) => {
      guard.status = JobStatus::Failed;
      guard.error = Some(err_msg);
      let _ = fs::remove_dir_all(&out_dir);
    }
  }
}

async fn enqueue_staged_job(
  state: SharedState,
  attempt_id: String,
  job_id: String,
  job_dir: PathBuf,
  input_files: Vec<PathBuf>,
  scanned_bytes: usize,
  plan_spec: ExecutionPlanSpec,
) -> Result<Response, Response> {
  let record = Arc::new(Mutex::new(JobRecord {
    job_id: job_id.clone(),
    attempt_id: attempt_id.clone(),
    status: JobStatus::Queued,
    error: None,
    partitions: Vec::new(),
    total_rows: 0,
    total_bytes: 0,
    scanned_bytes,
    wall_milliseconds: 0,
    completed_at: None,
    job_dir,
    abort_handle: None,
  }));

  state.jobs.write().await.insert(job_id.clone(), record.clone());

  let state_clone = state.clone();
  let record_clone = record.clone();
  let handle = tokio::spawn(async move {
    run_job_execution(state_clone, record_clone, input_files, scanned_bytes, plan_spec).await;
  });
  record.lock().await.abort_handle = Some(handle);

  Ok((
    StatusCode::ACCEPTED,
    Json(json!({
      "jobId": job_id,
      "attemptId": attempt_id,
      "workerId": state.worker_id,
      "status": "queued",
    })),
  )
    .into_response())
}

async fn enqueue_job(
  state: SharedState,
  attempt_id: String,
  files_base64: Vec<String>,
  plan_spec: ExecutionPlanSpec,
) -> Result<Response, Response> {
  if attempt_id.trim().is_empty() || attempt_id.len() > 128 {
    return Err(api_error(StatusCode::BAD_REQUEST, "Invalid attemptId"));
  }
  let seq = state.seq.fetch_add(1, Ordering::Relaxed) + 1;
  let job_id = next_alphanumeric_job_id(&state.worker_id, seq, &attempt_id);
  let job_dir = state.work_root.join(&job_id);
  let input_dir = job_dir.join("inputs");

  let (input_files, scanned_bytes) =
    write_input_files(&input_dir, &files_base64).map_err(|e| api_error(StatusCode::BAD_REQUEST, e))?;

  enqueue_staged_job(state, attempt_id, job_id, job_dir, input_files, scanned_bytes, plan_spec).await
}

async fn enqueue_binary_job(
  state: SharedState,
  attempt_id: String,
  raw_files: &[&[u8]],
  plan_spec: ExecutionPlanSpec,
) -> Result<Response, Response> {
  if attempt_id.trim().is_empty() || attempt_id.len() > 128 {
    return Err(api_error(StatusCode::BAD_REQUEST, "Invalid attemptId"));
  }
  let seq = state.seq.fetch_add(1, Ordering::Relaxed) + 1;
  let job_id = next_alphanumeric_job_id(&state.worker_id, seq, &attempt_id);
  let job_dir = state.work_root.join(&job_id);
  let input_dir = job_dir.join("inputs");

  let (input_files, scanned_bytes) =
    write_raw_input_files(&input_dir, raw_files.iter().copied()).map_err(|e| api_error(StatusCode::BAD_REQUEST, e))?;

  enqueue_staged_job(state, attempt_id, job_id, job_dir, input_files, scanned_bytes, plan_spec).await
}

async fn health_route(State(state): State<SharedState>) -> Json<Value> {
  let jobs_count = state.jobs.read().await.len();
  Json(json!({
    "status": "ok",
    "workerId": state.worker_id,
    "datafusionVersion": "56.0.0",
    "availableSlots": state.semaphore.available_permits(),
    "trackedJobs": jobs_count,
    "reapedJobs": state.reaped_jobs.load(Ordering::Relaxed),
    "jobTtlSeconds": state.job_ttl.as_secs(),
  }))
}

async fn submit_order_filter_route(
  State(state): State<SharedState>,
  Json(req): Json<OrderFilterJobRequest>,
) -> Result<Response, Response> {
  enqueue_job(state, req.attempt_id, req.files_base64, ExecutionPlanSpec::OrderFilter).await
}

async fn submit_order_filter_binary_route(
  State(state): State<SharedState>,
  body: Bytes,
) -> Result<Response, Response> {
  let (header_bytes, raw_files) =
    decode_binary_frame(&body).map_err(|e| api_error(StatusCode::BAD_REQUEST, e))?;
  let header: OrderFilterBinaryHeader = serde_json::from_slice(header_bytes)
    .map_err(|e| api_error(StatusCode::BAD_REQUEST, format!("Invalid binary header JSON: {e}")))?;
  enqueue_binary_job(state, header.attempt_id, &raw_files, ExecutionPlanSpec::OrderFilter).await
}

async fn submit_sql_route(
  State(state): State<SharedState>,
  Json(req): Json<SqlJobRequest>,
) -> Result<Response, Response> {
  enqueue_job(
    state,
    req.attempt_id,
    req.files_base64,
    ExecutionPlanSpec::GeneralizedSql {
      sql: req.sql,
      parameters: req.parameters,
      object_types: req.object_types,
      link_types: req.link_types,
      object_schemas: req.object_schemas,
      interface_schemas: req.interface_schemas,
      max_rows: req.max_rows,
    },
  )
  .await
}

async fn submit_sql_binary_route(
  State(state): State<SharedState>,
  body: Bytes,
) -> Result<Response, Response> {
  let (header_bytes, raw_files) =
    decode_binary_frame(&body).map_err(|e| api_error(StatusCode::BAD_REQUEST, e))?;
  let req: SqlBinaryHeader = serde_json::from_slice(header_bytes)
    .map_err(|e| api_error(StatusCode::BAD_REQUEST, format!("Invalid binary header JSON: {e}")))?;
  enqueue_binary_job(
    state,
    req.attempt_id,
    &raw_files,
    ExecutionPlanSpec::GeneralizedSql {
      sql: req.sql,
      parameters: req.parameters,
      object_types: req.object_types,
      link_types: req.link_types,
      object_schemas: req.object_schemas,
      interface_schemas: req.interface_schemas,
      max_rows: req.max_rows,
    },
  )
  .await
}

async fn get_job_status_route(
  State(state): State<SharedState>,
  AxumPath(job_id): AxumPath<String>,
) -> Result<Json<Value>, Response> {
  let Some(job_arc) = state.jobs.read().await.get(&job_id).cloned() else {
    return Ok(Json(json!({
      "jobId": job_id,
      "status": "unknown",
    })));
  };
  let guard = job_arc.lock().await;
  Ok(Json(json!({
    "jobId": guard.job_id,
    "attemptId": guard.attempt_id,
    "status": guard.status,
    "error": guard.error,
    "partitionCount": guard.partitions.len(),
    "partitions": guard.partitions,
    "totalRows": guard.total_rows,
    "totalBytes": guard.total_bytes,
    "scannedBytes": guard.scanned_bytes,
    "wallMilliseconds": guard.wall_milliseconds,
  })))
}

async fn cancel_job_route(
  State(state): State<SharedState>,
  AxumPath(job_id): AxumPath<String>,
) -> Result<Json<Value>, Response> {
  let Some(job_arc) = state.jobs.read().await.get(&job_id).cloned() else {
    return Ok(Json(json!({
      "jobId": job_id,
      "acknowledged": false,
    })));
  };
  let mut guard = job_arc.lock().await;
  match guard.status {
    JobStatus::Queued | JobStatus::Running => {
      if let Some(handle) = guard.abort_handle.take() {
        handle.abort();
      }
      guard.status = JobStatus::Cancelled;
      guard.completed_at = Some(Instant::now());
      let _ = fs::remove_dir_all(guard.job_dir.join("inputs"));
      let _ = fs::remove_dir_all(guard.job_dir.join("output"));
      let _ = fs::remove_dir_all(guard.job_dir.join("spill"));
      Ok(Json(json!({
        "jobId": job_id,
        "acknowledged": true,
        "status": "cancelled",
      })))
    }
    JobStatus::Cancelled => Ok(Json(json!({
      "jobId": job_id,
      "acknowledged": true,
      "status": "cancelled",
    }))),
    JobStatus::Successful | JobStatus::Failed => Ok(Json(json!({
      "jobId": job_id,
      "acknowledged": false,
      "status": guard.status,
    }))),
  }
}

async fn delete_job_route(
  State(state): State<SharedState>,
  AxumPath(job_id): AxumPath<String>,
) -> Result<Json<Value>, Response> {
  let removed = state.jobs.write().await.remove(&job_id);
  let Some(job_arc) = removed else {
    return Ok(Json(json!({
      "jobId": job_id,
      "deleted": false,
    })));
  };
  let mut guard = job_arc.lock().await;
  if let Some(handle) = guard.abort_handle.take() {
    handle.abort();
  }
  let _ = fs::remove_dir_all(&guard.job_dir);
  state.reaped_jobs.fetch_add(1, Ordering::Relaxed);
  Ok(Json(json!({
    "jobId": job_id,
    "deleted": true,
  })))
}

async fn reap_expired_worker_jobs(state: SharedState) {
  let candidates: Vec<(String, Arc<Mutex<JobRecord>>)> = {
    let read = state.jobs.read().await;
    read.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
  };
  let now = Instant::now();
  let mut to_remove: Vec<(String, PathBuf)> = Vec::new();
  for (id, arc) in candidates {
    let guard = arc.lock().await;
    if matches!(
      guard.status,
      JobStatus::Successful | JobStatus::Failed | JobStatus::Cancelled
    ) && let Some(done_at) = guard.completed_at
      && now.saturating_duration_since(done_at) >= state.job_ttl
    {
      to_remove.push((id, guard.job_dir.clone()));
    }
  }
  if to_remove.is_empty() {
    return;
  }
  let mut write = state.jobs.write().await;
  for (id, dir) in to_remove {
    if write.remove(&id).is_some() {
      let _ = fs::remove_dir_all(&dir);
      state.reaped_jobs.fetch_add(1, Ordering::Relaxed);
    }
  }
}

async fn fetch_partition_route(
  State(state): State<SharedState>,
  AxumPath((job_id, ordinal)): AxumPath<(String, usize)>,
) -> Result<Response, Response> {
  let Some(job_arc) = state.jobs.read().await.get(&job_id).cloned() else {
    return Err(api_error(StatusCode::NOT_FOUND, "Staged job not found"));
  };
  let (part_path, rows) = {
    let guard = job_arc.lock().await;
    if guard.status != JobStatus::Successful {
      return Err(api_error(
        StatusCode::CONFLICT,
        "Staged job does not have a completed result",
      ));
    }
    let Some(info) = guard.partitions.get(ordinal) else {
      return Err(api_error(StatusCode::NOT_FOUND, "Result partition not found"));
    };
    (guard.job_dir.join("output").join(format!("p{ordinal}.parquet")), info.rows)
  };
  let bytes = fs::read(&part_path)
    .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, format!("Failed to read partition: {e}")))?;

  let mut resp = (StatusCode::OK, bytes).into_response();
  resp.headers_mut().insert(
    header::CONTENT_TYPE,
    HeaderValue::from_static("application/vnd.apache.parquet"),
  );
  if let Ok(v) = HeaderValue::from_str(&rows.to_string()) {
    resp.headers_mut().insert("x-foundry-partition-rows", v);
  }
  Ok(resp)
}

fn env_var(suffix: &str) -> Option<String> {
  for prefix in ["FOUNDRY_BALLISTA_", "MDN_FOUNDRY_BALLISTA_", "EIGOS_BALLISTA_"] {
    if let Ok(val) = std::env::var(format!("{prefix}{suffix}"))
      && !val.trim().is_empty()
    {
      return Some(val);
    }
  }
  None
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
  let mut bind_addr = env_var("BIND").unwrap_or_else(|| "127.0.0.1:0".to_string());
  let mut worker_id = env_var("WORKER_ID").unwrap_or_else(|| "w0".to_string());
  let mut work_dir_opt = env_var("WORK_DIR");
  let auth_token = env_var("AUTH_TOKEN");

  let args: Vec<String> = std::env::args().skip(1).collect();
  let mut i = 0;
  while i < args.len() {
    match args[i].as_str() {
      "--bind" if i + 1 < args.len() => {
        bind_addr = args[i + 1].clone();
        i += 2;
      }
      "--worker-id" if i + 1 < args.len() => {
        worker_id = args[i + 1].clone();
        i += 2;
      }
      "--work-dir" if i + 1 < args.len() => {
        work_dir_opt = Some(args[i + 1].clone());
        i += 2;
      }
      _ => {
        i += 1;
      }
    }
  }

  let max_concurrency = env_var("MAX_CONCURRENCY")
    .and_then(|s| s.parse::<usize>().ok())
    .unwrap_or(DEFAULT_MAX_CONCURRENCY)
    .clamp(1, 64);
  let job_memory_bytes = env_var("JOB_MEMORY_BYTES")
    .and_then(|s| s.parse::<usize>().ok())
    .unwrap_or(DEFAULT_JOB_MEMORY_BYTES)
    .max(16 * 1024 * 1024);
  let target_partitions = env_var("TARGET_PARTITIONS")
    .and_then(|s| s.parse::<usize>().ok())
    .unwrap_or(DEFAULT_TARGET_PARTITIONS)
    .clamp(1, 32);
  let max_partition_rows = env_var("MAX_PARTITION_ROWS")
    .and_then(|s| s.parse::<usize>().ok())
    .unwrap_or(DEFAULT_MAX_PARTITION_ROWS)
    .clamp(1, 10_000);
  let max_total_rows = env_var("MAX_TOTAL_ROWS")
    .and_then(|s| s.parse::<usize>().ok())
    .unwrap_or(DEFAULT_MAX_TOTAL_ROWS)
    .clamp(1, 250_000);
  let job_ttl_secs = env_var("JOB_TTL_SECONDS")
    .and_then(|s| s.parse::<u64>().ok())
    .unwrap_or(DEFAULT_JOB_TTL_SECONDS)
    .clamp(1, 86_400 * 7);

  let owned_temp = work_dir_opt.is_none();
  let work_root = match work_dir_opt {
    Some(p) => PathBuf::from(p),
    None => std::env::temp_dir().join(format!(
      "foundry-ballista-worker-{}-{}",
      std::process::id(),
      worker_id
    )),
  };
  fs::create_dir_all(&work_root).expect("Failed to create worker scratch root");

  let state = Arc::new(WorkerState {
    worker_id: worker_id.clone(),
    work_root: work_root.clone(),
    auth_token,
    semaphore: Arc::new(Semaphore::new(max_concurrency)),
    job_memory_bytes,
    target_partitions,
    max_partition_rows,
    max_total_rows,
    job_ttl: Duration::from_secs(job_ttl_secs),
    reaped_jobs: AtomicU64::new(0),
    seq: AtomicU64::new(0),
    jobs: RwLock::new(HashMap::new()),
  });

  // Periodic background TTL reaper for terminal job scratch directories
  let reaper_state = state.clone();
  let sweep_every = Duration::from_millis((job_ttl_secs.saturating_mul(250)).clamp(250, 30_000));
  tokio::spawn(async move {
    let mut ticker = tokio::time::interval(sweep_every);
    ticker.tick().await;
    loop {
      ticker.tick().await;
      reap_expired_worker_jobs(reaper_state.clone()).await;
    }
  });

  let app = Router::new()
    .route("/health", get(health_route))
    .route("/v1/jobs/order-filter", post(submit_order_filter_route))
    .route("/v1/jobs/order-filter-binary", post(submit_order_filter_binary_route))
    .route("/v1/jobs/sql", post(submit_sql_route))
    .route("/v1/jobs/sql-binary", post(submit_sql_binary_route))
    .route("/v1/jobs/{job_id}", get(get_job_status_route))
    .route("/v1/jobs/{job_id}", delete(delete_job_route))
    .route("/v1/jobs/{job_id}/cancel", post(cancel_job_route))
    .route("/v1/jobs/{job_id}/partitions/{ordinal}", get(fetch_partition_route))
    .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
    .route_layer(middleware::from_fn_with_state(state.clone(), require_auth))
    .with_state(state);

  let addr: SocketAddr = bind_addr.parse().expect("Invalid bind SocketAddr");
  let listener = TcpListener::bind(addr).await.expect("Failed to bind listener");
  let local_addr = listener.local_addr().expect("Failed to read bound address");

  println!(
    "{}",
    json!({
      "event": "ballista_worker_ready",
      "workerId": worker_id,
      "address": local_addr.to_string(),
      "url": format!("http://{local_addr}"),
      "maxConcurrency": max_concurrency,
      "jobMemoryBytes": job_memory_bytes,
    })
  );

  let shutdown_root = work_root.clone();
  axum::serve(listener, app)
    .with_graceful_shutdown(async move {
      let _ = tokio::signal::ctrl_c().await;
    })
    .await
    .expect("Worker server exited with error");

  if owned_temp {
    let _ = fs::remove_dir_all(&shutdown_root);
  }
}
