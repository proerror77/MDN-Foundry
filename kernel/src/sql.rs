//! Isolated Apache DataFusion SQL execution for Ontology SQL queries (`POST /sql/query`).
//!
//! Creates an isolated per-request `SessionContext` with DDL/DML/information_schema disabled,
//! zero local filesystem object stores, a bounded `GreedyMemoryPool`, and `tokio::time::timeout`.
//! Every registered ObjectType, Interface, and LinkType view enforces Owner/Org/Shared scopes,
//! Scenario overlays, row-level security predicates, derived columns, and pre-query property/cell
//! Marking masks (`CAST(NULL AS <type>)` / `CASE WHEN <pred> THEN col ELSE NULL END`) so hidden
//! values can never leak via `WHERE` / row-count side channels.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{
  DataType, Date32Type, Date64Type, Decimal128Type, Field, Schema, SchemaRef, TimeUnit,
  TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider};
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::{DataFusionError, ParamValues, Result as DfResult, ScalarValue};
use datafusion::execution::memory_pool::{
  GreedyMemoryPool, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{cast, lit, when, Expr, JoinType};
use datafusion::prelude::{DataFrame, SQLOptions, SessionConfig, SessionContext};
use serde::Deserialize;
use serde_json::{json, Map, Number, Value};
use tokio::sync::Semaphore;

use crate::arrow_util::{array_value_to_json, empty_table};
use crate::fulltext::{sql_ft_match_udf, sql_ft_score_udf};
use crate::overlay::Overlay;
use crate::predicate::predicate;
use crate::query::{base, edges, kinds_of, objects, read_stats, Ctx};
use crate::store::Snapshot;
use crate::types::{
  column, data_type, edge_schema, failure, internal, invalid, kernel_env, partitions, ColumnDef, DerivedSpec,
  Failure, Kind, MemberSpec, ParentFilter, Predicate, ScenarioRequest,
};

/// Default per-query SQL memory budget (128 MiB), overridable via `FOUNDRY_KERNEL_SQL_MAX_BYTES` / `MDN_FOUNDRY_KERNEL_SQL_MAX_BYTES` / `EIGOS_KERNEL_SQL_MAX_BYTES`.
const DEFAULT_SQL_MAX_BYTES: usize = 128 * 1024 * 1024;
/// Default shared global SQL memory budget (512 MiB), overridable via `FOUNDRY_KERNEL_SQL_GLOBAL_MAX_BYTES` / `MDN_FOUNDRY_KERNEL_SQL_GLOBAL_MAX_BYTES` / `EIGOS_KERNEL_SQL_GLOBAL_MAX_BYTES`.
const DEFAULT_SQL_GLOBAL_MAX_BYTES: usize = 512 * 1024 * 1024;
/// Default concurrent SQL queries allowed in flight, overridable via `FOUNDRY_KERNEL_SQL_MAX_CONCURRENCY` / `MDN_FOUNDRY_KERNEL_SQL_MAX_CONCURRENCY` / `EIGOS_KERNEL_SQL_MAX_CONCURRENCY`.
const DEFAULT_SQL_MAX_CONCURRENCY: usize = 8;
const MAX_SQL_CONCURRENCY: usize = 64;
const DEFAULT_MAX_ROWS: usize = 1_000;
const HARD_MAX_ROWS: usize = 10_000;
const DEFAULT_TIMEOUT_MS: u64 = 5_000;
const MIN_TIMEOUT_MS: u64 = 100;
const MAX_TIMEOUT_MS: u64 = 30_000;

fn env_usize(suffix: &str) -> Option<usize> {
  kernel_env(suffix)
    .and_then(|v| v.parse::<usize>().ok())
    .filter(|&v| v > 0)
}

pub fn sql_max_bytes() -> usize {
  env_usize("SQL_MAX_BYTES").unwrap_or(DEFAULT_SQL_MAX_BYTES)
}

pub fn sql_global_max_bytes() -> usize {
  env_usize("SQL_GLOBAL_MAX_BYTES")
    .unwrap_or(DEFAULT_SQL_GLOBAL_MAX_BYTES)
    .max(sql_max_bytes())
}

pub fn sql_max_concurrency() -> usize {
  env_usize("SQL_MAX_CONCURRENCY")
    .unwrap_or(DEFAULT_SQL_MAX_CONCURRENCY)
    .clamp(1, MAX_SQL_CONCURRENCY)
}

/// Shared concurrency semaphore and memory ceilings for `/sql/query`.
pub struct SqlLimits {
  pub semaphore: Arc<Semaphore>,
  pub global_pool: Arc<GreedyMemoryPool>,
  pub per_query_bytes: usize,
}

impl SqlLimits {
  pub fn new(max_concurrency: usize, global_bytes: usize, per_query_bytes: usize) -> Self {
    Self {
      semaphore: Arc::new(Semaphore::new(max_concurrency.max(1))),
      global_pool: Arc::new(GreedyMemoryPool::new(global_bytes.max(1))),
      per_query_bytes: per_query_bytes.max(1),
    }
  }
}

fn global_sql_limits() -> &'static SqlLimits {
  static LIMITS: OnceLock<SqlLimits> = OnceLock::new();
  LIMITS.get_or_init(|| {
    SqlLimits::new(
      sql_max_concurrency(),
      sql_global_max_bytes(),
      sql_max_bytes(),
    )
  })
}

/// Enforces both a per-query `GreedyMemoryPool` and a process-wide shared `GreedyMemoryPool`.
#[derive(Debug)]
struct LayeredMemoryPool {
  local: GreedyMemoryPool,
  global: Arc<GreedyMemoryPool>,
}

impl LayeredMemoryPool {
  fn new(per_query_bytes: usize, global: Arc<GreedyMemoryPool>) -> Self {
    Self {
      local: GreedyMemoryPool::new(per_query_bytes),
      global,
    }
  }
}

impl fmt::Display for LayeredMemoryPool {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "LayeredMemoryPool(local={}, global={})",
      self.local, self.global
    )
  }
}

impl MemoryPool for LayeredMemoryPool {
  fn name(&self) -> &str {
    "LayeredMemoryPool"
  }

  fn grow(&self, reservation: &MemoryReservation, additional: usize) {
    self.local.grow(reservation, additional);
    self.global.grow(reservation, additional);
  }

  fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
    self.local.shrink(reservation, shrink);
    self.global.shrink(reservation, shrink);
  }

  fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DfResult<()> {
    self.local.try_grow(reservation, additional)?;
    if let Err(err) = self.global.try_grow(reservation, additional) {
      self.local.shrink(reservation, additional);
      return Err(err);
    }
    Ok(())
  }

  fn reserved(&self) -> usize {
    self.local.reserved()
  }

  fn memory_limit(&self) -> MemoryLimit {
    self.local.memory_limit()
  }
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SqlColumnSpec {
  pub name: String,
  pub kind: Kind,
  /// Underlying column in the object table (defaults to `name`).
  #[serde(default)]
  pub source: Option<String>,
  /// Unconditionally hidden by property-level security or classification.
  #[serde(default)]
  pub hidden: bool,
  /// Conditional cell-level policy predicate (`CASE WHEN <policy> THEN col ELSE NULL END`).
  #[serde(default)]
  pub policy: Option<Predicate>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SqlObjectTypeSpec {
  pub name: String,
  pub columns: Vec<SqlColumnSpec>,
  #[serde(default)]
  pub denied: bool,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SqlInterfaceImplSpec {
  pub object_type: String,
  pub columns: Vec<SqlColumnSpec>,
  #[serde(default)]
  pub denied: bool,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SqlInterfaceSpec {
  pub name: String,
  pub columns: Vec<ColumnDef>,
  pub implementations: Vec<SqlInterfaceImplSpec>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SqlLinkTypeSpec {
  pub name: String,
  #[serde(default)]
  pub denied: bool,
  #[serde(default)]
  pub from_type: String,
  #[serde(default)]
  pub to_type: String,
  #[serde(default)]
  pub from_denied: bool,
  #[serde(default)]
  pub to_denied: bool,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SqlQueryRequest {
  pub owner: String,
  #[serde(default)]
  pub scopes: Vec<String>,
  #[serde(default)]
  pub type_scopes: HashMap<String, Vec<String>>,
  pub sql: String,
  #[serde(default)]
  pub parameters: HashMap<String, Value>,
  #[serde(default)]
  pub object_types: Vec<SqlObjectTypeSpec>,
  #[serde(default)]
  pub interfaces: Vec<SqlInterfaceSpec>,
  #[serde(default)]
  pub link_types: Vec<SqlLinkTypeSpec>,
  #[serde(default)]
  pub members: Vec<MemberSpec>,
  #[serde(default)]
  pub rows: HashMap<String, Predicate>,
  #[serde(default)]
  pub derived: HashMap<String, Vec<DerivedSpec>>,
  #[serde(default)]
  pub parent_filters: HashMap<String, ParentFilter>,
  pub projection: Option<String>,
  pub min_commit: Option<i64>,
  #[serde(default)]
  pub min_commits: HashMap<String, i64>,
  pub wait_ms: Option<u64>,
  #[serde(default)]
  pub scenario: Option<ScenarioRequest>,
  pub max_rows: Option<usize>,
  pub timeout_ms: Option<u64>,
  #[serde(default)]
  pub explain: bool,
}

fn map_sql_error(err: DataFusionError) -> Failure {
  let msg = err.to_string();
  match &err {
    DataFusionError::SQL(_, _)
    | DataFusionError::Plan(_)
    | DataFusionError::SchemaError(_, _)
    | DataFusionError::NotImplemented(_) => invalid(msg),
    DataFusionError::ResourcesExhausted(_) => failure(StatusCode::INSUFFICIENT_STORAGE, msg),
    _ => {
      if msg.contains("ResourcesExhausted") || msg.contains("Failed to allocate additional") {
        failure(StatusCode::INSUFFICIENT_STORAGE, msg)
      } else if msg.contains("SQL error") || msg.contains("Error during planning") || msg.contains("No field named") {
        invalid(msg)
      } else {
        internal(msg)
      }
    }
  }
}

fn json_to_scalar(value: &Value) -> Result<ScalarValue, Failure> {
  match value {
    Value::Null => Ok(ScalarValue::Null),
    Value::Bool(b) => Ok(ScalarValue::Boolean(Some(*b))),
    Value::Number(n) => {
      if let Some(i) = n.as_i64() {
        Ok(ScalarValue::Int64(Some(i)))
      } else if let Some(f) = n.as_f64() {
        Ok(ScalarValue::Float64(Some(f)))
      } else {
        Err(invalid("SQL parameter number is out of range"))
      }
    }
    Value::String(s) => Ok(ScalarValue::Utf8(Some(s.clone()))),
    _ => Err(invalid("SQL parameters must be scalar values (string, number, boolean, or null)")),
  }
}

fn build_param_values(params: &HashMap<String, Value>) -> Result<ParamValues, Failure> {
  let mut map: HashMap<String, ScalarAndMetadata> = HashMap::with_capacity(params.len() * 2);
  for (key, value) in params {
    let scalar = json_to_scalar(value)?;
    let trimmed = key.strip_prefix('$').unwrap_or(key.as_str());
    map.insert(trimmed.to_string(), ScalarAndMetadata::from(scalar.clone()));
    map.insert(format!("${trimmed}"), ScalarAndMetadata::from(scalar));
  }
  Ok(ParamValues::Map(map))
}

fn projected_column_expr(
  col: &SqlColumnSpec,
  kinds: &HashMap<String, Kind>,
  target_dt: Option<DataType>,
) -> Result<Expr, Failure> {
  let dt = target_dt.unwrap_or_else(|| data_type(col.kind));
  if col.hidden {
    return Ok(cast(lit(ScalarValue::Null), dt).alias(&col.name));
  }
  let source_name = col.source.as_deref().unwrap_or(&col.name);
  if !kinds.contains_key(source_name) {
    return Ok(cast(lit(ScalarValue::Null), dt).alias(&col.name));
  }
  let raw_expr = {
    let base_expr = column(source_name);
    if kinds.get(source_name).copied().map(data_type).as_ref() != Some(&dt) {
      cast(base_expr, dt.clone())
    } else {
      base_expr
    }
  };
  let masked = if let Some(pred) = &col.policy {
    let cond = predicate(pred, kinds)?;
    when(cond, raw_expr)
      .otherwise(cast(lit(ScalarValue::Null), dt))
      .map_err(internal)?
  } else {
    raw_expr
  };
  Ok(masked.alias(&col.name))
}

fn empty_schema_for_columns(columns: &[SqlColumnSpec]) -> SchemaRef {
  Arc::new(Schema::new(
    columns
      .iter()
      .map(|c| Field::new(&c.name, data_type(c.kind), true))
      .collect::<Vec<_>>(),
  ))
}

fn empty_schema_for_interface(columns: &[ColumnDef]) -> SchemaRef {
  let mut fields: Vec<Field> = columns
    .iter()
    .map(|c| Field::new(&c.name, data_type(c.kind), true))
    .collect();
  fields.push(Field::new("$objectType", DataType::Utf8, false));
  Arc::new(Schema::new(fields))
}

async fn build_object_view(
  snapshot: &Snapshot,
  owner: &Ctx,
  spec: &SqlObjectTypeSpec,
) -> Result<Arc<dyn datafusion::catalog::TableProvider>, Failure> {
  if spec.denied {
    return Ok(empty_table(empty_schema_for_columns(&spec.columns))?);
  }
  let frame = objects(snapshot, owner, &spec.name, None).await?;
  owner.read_full_base(&spec.name, false);
  let kinds = kinds_of(snapshot, owner, &spec.name)?;
  let mut exprs = Vec::with_capacity(spec.columns.len());
  for col in &spec.columns {
    exprs.push(projected_column_expr(col, &kinds, None)?);
  }
  let projected = frame.select(exprs).map_err(internal)?;
  Ok(projected.into_view())
}

async fn build_interface_view(
  snapshot: &Snapshot,
  owner: &Ctx,
  spec: &SqlInterfaceSpec,
) -> Result<Arc<dyn datafusion::catalog::TableProvider>, Failure> {
  let target_types: HashMap<&str, DataType> = spec
    .columns
    .iter()
    .map(|c| (c.name.as_str(), data_type(c.kind)))
    .collect();
  let mut frames: Vec<DataFrame> = Vec::new();
  for imp in &spec.implementations {
    if imp.denied {
      continue;
    }
    let frame = objects(snapshot, owner, &imp.object_type, None).await?;
    owner.read_full_base(&imp.object_type, false);
    let kinds = kinds_of(snapshot, owner, &imp.object_type)?;
    let mut exprs = Vec::with_capacity(spec.columns.len() + 1);
    let col_map: HashMap<&str, &SqlColumnSpec> =
      imp.columns.iter().map(|c| (c.name.as_str(), c)).collect();
    for def in &spec.columns {
      let dt = target_types.get(def.name.as_str()).cloned().unwrap_or_else(|| data_type(def.kind));
      if let Some(col_spec) = col_map.get(def.name.as_str()) {
        exprs.push(projected_column_expr(col_spec, &kinds, Some(dt))?);
      } else {
        exprs.push(cast(lit(ScalarValue::Null), dt).alias(&def.name));
      }
    }
    exprs.push(lit(imp.object_type.as_str()).alias("$objectType"));
    frames.push(frame.select(exprs).map_err(internal)?);
  }
  let mut iter = frames.into_iter();
  let Some(first) = iter.next() else {
    return Ok(empty_table(empty_schema_for_interface(&spec.columns))?);
  };
  let unioned = iter.try_fold(first, |acc, next| acc.union(next)).map_err(internal)?;
  Ok(unioned.into_view())
}

async fn build_link_view(
  snapshot: &Snapshot,
  owner: &Ctx,
  spec: &SqlLinkTypeSpec,
) -> Result<Arc<dyn datafusion::catalog::TableProvider>, Failure> {
  if spec.denied || spec.from_denied || spec.to_denied {
    return Ok(empty_table(edge_schema())?);
  }
  let mut frame = edges(snapshot, owner, &spec.name)?;
  if !spec.from_type.is_empty() {
    let from_base = base(snapshot, owner, &spec.from_type).await?;
    owner.read_full_base(&spec.from_type, false);
    let from_ids = from_base
      .select(vec![column("$id").alias("$lfrom"), column("$scope").alias("$lfrom_scope")])
      .map_err(internal)?;
    frame = frame
      .join(
        from_ids,
        JoinType::LeftSemi,
        &["from_id", "from_scope"],
        &["$lfrom", "$lfrom_scope"],
        None,
      )
      .map_err(internal)?;
  }
  if !spec.to_type.is_empty() {
    let to_base = base(snapshot, owner, &spec.to_type).await?;
    owner.read_full_base(&spec.to_type, false);
    let to_ids = to_base
      .select(vec![column("$id").alias("$lto"), column("$scope").alias("$lto_scope")])
      .map_err(internal)?;
    frame = frame
      .join(
        to_ids,
        JoinType::LeftSemi,
        &["to_id", "to_scope"],
        &["$lto", "$lto_scope"],
        None,
      )
      .map_err(internal)?;
  }
  Ok(frame.into_view())
}

fn sql_array_value_to_json(array: &dyn Array, row: usize) -> Result<Value, Failure> {
  if array.is_null(row) {
    return Ok(Value::Null);
  }
  match array.data_type() {
    DataType::Decimal128(_, scale) => {
      let raw = array.as_primitive::<Decimal128Type>().value(row);
      let scaled = (raw as f64) / 10_f64.powi(*scale as i32);
      Ok(Number::from_f64(scaled).map(Value::Number).unwrap_or_else(|| Value::String(raw.to_string())))
    }
    DataType::Date32 => {
      let days = array.as_primitive::<Date32Type>().value(row);
      Ok(Value::Number(Number::from(days)))
    }
    DataType::Date64 => {
      let ms = array.as_primitive::<Date64Type>().value(row);
      Ok(Value::Number(Number::from(ms)))
    }
    DataType::Timestamp(unit, _) => {
      let v = match unit {
        TimeUnit::Second => array.as_primitive::<TimestampSecondType>().value(row),
        TimeUnit::Millisecond => array.as_primitive::<TimestampMillisecondType>().value(row),
        TimeUnit::Microsecond => array.as_primitive::<TimestampMicrosecondType>().value(row),
        TimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().value(row),
      };
      Ok(Value::Number(Number::from(v)))
    }
    DataType::Struct(fields) => {
      let struct_arr = array.as_struct();
      let mut obj = Map::with_capacity(fields.len());
      for (idx, field) in fields.iter().enumerate() {
        obj.insert(field.name().clone(), sql_array_value_to_json(struct_arr.column(idx).as_ref(), row)?);
      }
      Ok(Value::Object(obj))
    }
    DataType::List(_) => {
      let values = array.as_list::<i32>().value(row);
      let mut items = Vec::with_capacity(values.len());
      for i in 0..values.len() {
        items.push(sql_array_value_to_json(values.as_ref(), i)?);
      }
      Ok(Value::Array(items))
    }
    DataType::LargeList(_) => {
      let values = array.as_list::<i64>().value(row);
      let mut items = Vec::with_capacity(values.len());
      for i in 0..values.len() {
        items.push(sql_array_value_to_json(values.as_ref(), i)?);
      }
      Ok(Value::Array(items))
    }
    _ => array_value_to_json(array, row),
  }
}

fn format_data_type(dt: &DataType) -> String {
  match dt {
    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".to_string(),
    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => "integer".to_string(),
    DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => "number".to_string(),
    DataType::Boolean => "boolean".to_string(),
    DataType::List(inner) | DataType::LargeList(inner) => format!("array<{}>", format_data_type(inner.data_type())),
    DataType::Null => "null".to_string(),
    other => format!("{other:?}"),
  }
}

/// Builds an isolated per-request `SessionContext` with layered per-query + global memory pool,
/// NO local filesystem (`file://`) ObjectStore, `information_schema` disabled, and `range` / `generate_series` UDTFs removed.
pub(crate) fn build_sandboxed_sql_context(limits: &SqlLimits) -> Result<SessionContext, Failure> {
  let pool: Arc<dyn MemoryPool> = Arc::new(LayeredMemoryPool::new(
    limits.per_query_bytes,
    limits.global_pool.clone(),
  ));
  let runtime_env = RuntimeEnvBuilder::new()
    .with_memory_pool(pool)
    .build_arc()
    .map_err(internal)?;
  // Remove default LocalFileSystem (`file://`) ObjectStore so any filesystem URL fails closed.
  let _ = runtime_env.deregister_object_store(ObjectStoreUrl::local_filesystem().as_ref());
  let config = SessionConfig::new()
    .with_information_schema(false)
    .with_target_partitions(partitions());
  let sql_ctx = SessionContext::new_with_config_rt(config, runtime_env);
  // Unregister unbounded row-generator UDTFs (`range`, `generate_series`).
  sql_ctx.deregister_udtf("range");
  sql_ctx.deregister_udtf("generate_series");
  // Register safe pure-Rust full-text scalar UDFs (`ft_match`, `ft_score`).
  sql_ctx.register_udf(sql_ft_match_udf());
  sql_ctx.register_udf(sql_ft_score_udf());
  Ok(sql_ctx)
}

/// Executes an isolated, read-only Ontology SQL query against the in-memory Arrow `Snapshot`.
pub async fn execute_sql_query(
  snapshot: &Snapshot,
  request: SqlQueryRequest,
  overlay: Option<Arc<Overlay>>,
) -> Result<Value, Failure> {
  execute_sql_query_with_limits(snapshot, request, overlay, global_sql_limits()).await
}

pub async fn execute_sql_query_with_limits(
  snapshot: &Snapshot,
  request: SqlQueryRequest,
  overlay: Option<Arc<Overlay>>,
  limits: &SqlLimits,
) -> Result<Value, Failure> {
  let started = Instant::now();
  let timeout_ms = request
    .timeout_ms
    .unwrap_or(DEFAULT_TIMEOUT_MS)
    .clamp(MIN_TIMEOUT_MS, MAX_TIMEOUT_MS);

  let _permit = tokio::time::timeout(
    Duration::from_millis(timeout_ms),
    limits.semaphore.clone().acquire_owned(),
  )
  .await
  .map_err(|_| {
    failure(
      StatusCode::SERVICE_UNAVAILABLE,
      "Ontology SQL concurrency limit reached; retry shortly",
    )
  })?
  .map_err(|_| internal("SQL concurrency semaphore closed"))?;

  let effective_scopes = if request.scopes.is_empty() {
    vec![request.owner.clone()]
  } else {
    request.scopes.clone()
  };
  let scenario = overlay.map(|ov| {
    let single = request
      .scenario
      .as_ref()
      .map(|s| s.single.clone())
      .unwrap_or_default();
    (ov, single)
  });

  let owner_ctx = Ctx {
    owner: request.owner.clone(),
    scopes: effective_scopes,
    type_scopes: request.type_scopes,
    rows: request.rows,
    derived: request.derived,
    parent_filters: request.parent_filters,
    columns: tokio::sync::Mutex::new(HashMap::new()),
    reads: std::sync::Mutex::new(Vec::new()),
    scenario,
  };

  let sql_ctx = build_sandboxed_sql_context(limits)?;

  let catalog = sql_ctx
    .catalog("datafusion")
    .ok_or_else(|| internal("Default catalog missing"))?;
  let public_schema = catalog
    .schema("public")
    .ok_or_else(|| internal("Public schema missing"))?;

  let sql_options = SQLOptions::new()
    .with_allow_ddl(false)
    .with_allow_dml(false)
    .with_allow_statements(false);

  let max_rows = request
    .max_rows
    .unwrap_or(DEFAULT_MAX_ROWS)
    .clamp(1, HARD_MAX_ROWS);
  let remaining_ms = timeout_ms.saturating_sub(started.elapsed().as_millis() as u64).max(1);

  let object_types = request.object_types;
  let interfaces = request.interfaces;
  let link_types = request.link_types;
  let members = request.members;
  let sql_text = request.sql;
  let params = request.parameters;
  let want_explain = request.explain;

  let fut = async move {
    // Parse the SQL statement once and discover ONLY the tables/interfaces/links actually referenced,
    // so untouched catalog tables are neither registered nor audited in `read_stats`.
    let initial_state = sql_ctx.state();
    let dialect = initial_state.config().options().sql_parser.dialect;
    let statement = initial_state
      .sql_to_statement(&sql_text, &dialect)
      .map_err(map_sql_error)?;
    let table_refs = initial_state
      .resolve_table_references(&statement)
      .map_err(map_sql_error)?;

    let mut public_refs: HashSet<String> = HashSet::new();
    let mut links_refs: HashSet<String> = HashSet::new();
    for tref in &table_refs {
      let catalog_ok = matches!(tref.catalog(), None | Some("datafusion"));
      if !catalog_ok {
        continue;
      }
      match tref.schema() {
        None | Some("public") => {
          public_refs.insert(tref.table().to_string());
        }
        Some("links") => {
          links_refs.insert(tref.table().to_string());
        }
        _ => {}
      }
    }

    // Register ONLY referenced ObjectTypes with pre-query property/cell masks baked in.
    for spec in &object_types {
      if !public_refs.contains(&spec.name) {
        continue;
      }
      let provider = build_object_view(snapshot, &owner_ctx, spec).await?;
      public_schema
        .register_table(spec.name.clone(), provider)
        .map_err(internal)?;
    }

    // Register ONLY referenced Interfaces with per-type property masks + "$objectType" UNION ALL.
    for spec in &interfaces {
      if !public_refs.contains(&spec.name) {
        continue;
      }
      let provider = build_interface_view(snapshot, &owner_ctx, spec).await?;
      public_schema
        .register_table(spec.name.clone(), provider)
        .map_err(internal)?;
    }

    // Register ONLY referenced LinkTypes in the `"links"` schema, semi-joined against readable endpoint rows.
    if !links_refs.is_empty() && !link_types.is_empty() {
      let links_schema = Arc::new(MemorySchemaProvider::new());
      let mut any_registered = false;
      for spec in &link_types {
        if !links_refs.contains(&spec.name) {
          continue;
        }
        let provider = build_link_view(snapshot, &owner_ctx, spec).await?;
        links_schema
          .register_table(spec.name.clone(), provider)
          .map_err(internal)?;
        any_registered = true;
      }
      if any_registered {
        catalog
          .register_schema("links", links_schema)
          .map_err(internal)?;
      }
    }

    let plan = sql_ctx
      .state()
      .statement_to_plan(statement)
      .await
      .map_err(map_sql_error)?;
    sql_options.verify_plan(&plan).map_err(map_sql_error)?;
    let mut df = sql_ctx
      .execute_logical_plan(plan)
      .await
      .map_err(map_sql_error)?;

    if !params.is_empty() {
      let param_values = build_param_values(&params)?;
      df = df.with_param_values(param_values).map_err(map_sql_error)?;
    }

    let explain_plan = if want_explain {
      let explain_batches = df
        .clone()
        .explain(false, false)
        .map_err(map_sql_error)?
        .collect()
        .await
        .map_err(map_sql_error)?;
      let mut lines = Vec::new();
      for batch in &explain_batches {
        if batch.num_columns() >= 2 {
          for row in 0..batch.num_rows() {
            let plan_type = sql_array_value_to_json(batch.column(0).as_ref(), row)?;
            let plan_text = sql_array_value_to_json(batch.column(1).as_ref(), row)?;
            if let (Some(t), Some(p)) = (plan_type.as_str(), plan_text.as_str()) {
              lines.push(format!("{t}:\n{p}"));
            }
          }
        }
      }
      Some(lines.join("\n\n"))
    } else {
      None
    };

    let output_schema = df.schema().as_arrow().clone();
    let limited = df.limit(0, Some(max_rows + 1)).map_err(map_sql_error)?;
    let batches: Vec<RecordBatch> = limited.collect().await.map_err(map_sql_error)?;

    let columns: Vec<Value> = output_schema
      .fields()
      .iter()
      .map(|f| json!({ "name": f.name(), "dataType": format_data_type(f.data_type()) }))
      .collect();

    let mut rows: Vec<Value> = Vec::new();
    let mut truncated = false;
    for batch in &batches {
      let fields = batch.schema();
      for row in 0..batch.num_rows() {
        if rows.len() >= max_rows {
          truncated = true;
          break;
        }
        let mut obj = Map::with_capacity(fields.fields().len());
        for (idx, field) in fields.fields().iter().enumerate() {
          obj.insert(
            field.name().clone(),
            sql_array_value_to_json(batch.column(idx).as_ref(), row)?,
          );
        }
        rows.push(Value::Object(obj));
      }
      if truncated {
        break;
      }
    }

    let reads = if members.is_empty() {
      Vec::new()
    } else {
      read_stats(snapshot, &owner_ctx, &members).await?
    };
    let row_count = rows.len();
    let execution_ms = started.elapsed().as_secs_f64() * 1000.0;
    let mut out = json!({
      "columns": columns,
      "rows": rows,
      "rowCount": row_count,
      "truncated": truncated,
      "executionMs": execution_ms,
      "reads": reads,
    });
    if let Some(plan) = explain_plan {
      out["explainPlan"] = Value::String(plan);
    }
    Ok::<Value, Failure>(out)
  };

  match tokio::time::timeout(Duration::from_millis(remaining_ms), fut).await {
    Ok(result) => result,
    Err(_) => Err(failure(
      StatusCode::GATEWAY_TIMEOUT,
      format!("Ontology SQL query timed out after {timeout_ms}ms"),
    )),
  }
}


#[cfg(test)]
mod tests {
  use super::*;
  use crate::arrow_util::{empty_table, strings_table, ObjectBuilder};
  use crate::store::{LinkStore, OwnerLinkStore, OwnerTypeStore, Snapshot, TypeStore};
  use crate::types::{edge_schema, object_schema, LoadRequest, TypeDef};
  use datafusion::arrow::array::StringBuilder;
  use std::collections::HashSet;

  fn make_snapshot() -> Snapshot {
    let order_def = TypeDef {
      name: "Order".to_string(),
      columns: vec![
        ColumnDef { name: "id".to_string(), kind: Kind::String },
        ColumnDef { name: "region".to_string(), kind: Kind::String },
        ColumnDef { name: "amount".to_string(), kind: Kind::Integer },
        ColumnDef { name: "secretCode".to_string(), kind: Kind::String },
        ColumnDef { name: "tier".to_string(), kind: Kind::String },
      ],
      classification: None,
      classified_fields: vec![],
    };
    let item_def = TypeDef {
      name: "Item".to_string(),
      columns: vec![
        ColumnDef { name: "id".to_string(), kind: Kind::String },
        ColumnDef { name: "title".to_string(), kind: Kind::String },
        ColumnDef { name: "price".to_string(), kind: Kind::Number },
      ],
      classification: None,
      classified_fields: vec![],
    };

    let mut ob = ObjectBuilder::new(&order_def);
    let ranks = HashMap::new();
    ob.push(&order_def, "o1", &json!({"id":"o1","region":"US","amount":100,"secretCode":"TOP-999","tier":"gold"}), &ranks);
    ob.push(&order_def, "o2", &json!({"id":"o2","region":"EU","amount":250,"secretCode":"TOP-500","tier":"basic"}), &ranks);
    let order_schema = object_schema(&order_def);
    let order_batch = ob.finish(order_schema.clone()).unwrap();
    let order_owner = OwnerTypeStore::from_base_batches(&order_def, order_schema.clone(), vec![order_batch]).unwrap();

    let mut ib = ObjectBuilder::new(&item_def);
    ib.push(&item_def, "i1", &json!({"id":"i1","title":"Widget","price":19.5}), &ranks);
    let item_schema = object_schema(&item_def);
    let item_batch = ib.finish(item_schema.clone()).unwrap();
    let item_owner = OwnerTypeStore::from_base_batches(&item_def, item_schema.clone(), vec![item_batch]).unwrap();

    let mut from_b = StringBuilder::new();
    let mut to_b = StringBuilder::new();
    let mut from_scope_b = StringBuilder::new();
    let mut to_scope_b = StringBuilder::new();
    from_b.append_value("o1");
    to_b.append_value("i1");
    from_scope_b.append_value("alice");
    to_scope_b.append_value("alice");
    let (link_table, _) = strings_table(edge_schema(), vec![from_b, to_b, from_scope_b, to_scope_b]).unwrap();

    let mut types = HashMap::new();
    let mut order_owners = HashMap::new();
    order_owners.insert("alice".to_string(), order_owner);
    types.insert("Order".to_string(), Arc::new(TypeStore {
      def: Arc::new(order_def.clone()),
      empty: empty_table(order_schema.clone()).unwrap(),
      schema: order_schema,
      owners: order_owners,
    }));

    let mut item_owners = HashMap::new();
    item_owners.insert("alice".to_string(), item_owner);
    types.insert("Item".to_string(), Arc::new(TypeStore {
      def: Arc::new(item_def.clone()),
      empty: empty_table(item_schema.clone()).unwrap(),
      schema: item_schema,
      owners: item_owners,
    }));

    let mut edges = HashMap::new();
    let mut link_owners = HashMap::new();
    link_owners.insert("alice".to_string(), OwnerLinkStore {
      base: link_table,
      base_rows: 1,
      base_bytes: 128,
      changed: Arc::default(),
      overlay: None,
      overlay_bytes: 0,
    });
    edges.insert("HasItem".to_string(), Arc::new(LinkStore {
      empty: empty_table(edge_schema()).unwrap(),
      owners: link_owners,
    }));

    let mut kinds = HashMap::new();
    kinds.insert("Order".to_string(), order_def.columns.iter().map(|c| (c.name.clone(), c.kind)).collect());
    kinds.insert("Item".to_string(), item_def.columns.iter().map(|c| (c.name.clone(), c.kind)).collect());

    Snapshot {
      request: Arc::new(LoadRequest {
        database: "postgres://unused".to_string(),
        schema: "public".to_string(),
        projection: "p1".to_string(),
        release: None,
        definition_digest: None,
        types: vec![order_def, item_def],
        links: vec!["HasItem".to_string()],
        ranks,
        process_logs: vec![],
      }),
      ctx: SessionContext::new(),
      kinds,
      classified: HashSet::new(),
      classified_fields: HashSet::new(),
      process_logs: vec![],
      links: vec!["HasItem".to_string()],
      types,
      edges,
      applied: HashMap::from([("alice".to_string(), 1)]),
      storage_identity: Some("test".to_string()),
      rls_restricted: false,
      lazy_tiering: false,
      loaded_scopes: HashSet::from(["alice".to_string()]),
      evicted_scopes: HashSet::new(),
      objects: 3,
      edge_count: 1,
      bytes: 2048,
    }
  }

  #[tokio::test]
  async fn sql_param_binding_masking_links_and_interfaces() {
    let snapshot = make_snapshot();

    // 1. Parameter binding + hidden column side-channel proof
    let req = SqlQueryRequest {
      owner: "alice".to_string(),
      scopes: vec!["alice".to_string()],
      type_scopes: HashMap::new(),
      sql: r#"SELECT "id", "secretCode", "tier" FROM "Order" WHERE "amount" >= $minAmt AND "secretCode" > 'A'"#.to_string(),
      parameters: HashMap::from([("minAmt".to_string(), json!(50))]),
      object_types: vec![SqlObjectTypeSpec {
        name: "Order".to_string(),
        columns: vec![
          SqlColumnSpec { name: "id".to_string(), kind: Kind::String, source: None, hidden: false, policy: None },
          SqlColumnSpec { name: "amount".to_string(), kind: Kind::Integer, source: None, hidden: false, policy: None },
          SqlColumnSpec { name: "secretCode".to_string(), kind: Kind::String, source: None, hidden: true, policy: None },
          SqlColumnSpec {
            name: "tier".to_string(),
            kind: Kind::String,
            source: None,
            hidden: false,
            policy: Some(Predicate::Eq { column: "region".to_string(), value: json!("US") }),
          },
        ],
        denied: false,
      }],
      interfaces: vec![],
      link_types: vec![],
      members: vec![],
      rows: HashMap::new(),
      derived: HashMap::new(),
      parent_filters: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      max_rows: Some(100),
      timeout_ms: Some(5000),
      explain: true,
    };
    let res = execute_sql_query(&snapshot, req, None).await.unwrap();
    // Because secretCode is masked to NULL BEFORE query execution, WHERE "secretCode" > 'A' returns 0 rows!
    assert_eq!(res["rowCount"], json!(0));
    assert!(res["explainPlan"].as_str().unwrap().contains("logical_plan"));

    // 2. Cell policy masking + LinkType JOIN + Interface UNION ALL
    let req2 = SqlQueryRequest {
      owner: "alice".to_string(),
      scopes: vec!["alice".to_string()],
      type_scopes: HashMap::new(),
      sql: r#"SELECT o."id", o."tier", i."title", e."$objectType"
              FROM "Order" o
              JOIN "links"."HasItem" l ON o."id" = l."from_id"
              JOIN "Item" i ON l."to_id" = i."id"
              JOIN "Entity" e ON e."id" = o."id"
              WHERE o."amount" >= $minAmt"#.to_string(),
      parameters: HashMap::from([("minAmt".to_string(), json!(50))]),
      object_types: vec![
        SqlObjectTypeSpec {
          name: "Order".to_string(),
          columns: vec![
            SqlColumnSpec { name: "id".to_string(), kind: Kind::String, source: None, hidden: false, policy: None },
            SqlColumnSpec { name: "amount".to_string(), kind: Kind::Integer, source: None, hidden: false, policy: None },
            SqlColumnSpec {
              name: "tier".to_string(),
              kind: Kind::String,
              source: None,
              hidden: false,
              policy: Some(Predicate::Eq { column: "region".to_string(), value: json!("US") }),
            },
          ],
          denied: false,
        },
        SqlObjectTypeSpec {
          name: "Item".to_string(),
          columns: vec![
            SqlColumnSpec { name: "id".to_string(), kind: Kind::String, source: None, hidden: false, policy: None },
            SqlColumnSpec { name: "title".to_string(), kind: Kind::String, source: None, hidden: false, policy: None },
          ],
          denied: false,
        },
      ],
      interfaces: vec![SqlInterfaceSpec {
        name: "Entity".to_string(),
        columns: vec![ColumnDef { name: "id".to_string(), kind: Kind::String }],
        implementations: vec![
          SqlInterfaceImplSpec {
            object_type: "Order".to_string(),
            columns: vec![SqlColumnSpec { name: "id".to_string(), kind: Kind::String, source: None, hidden: false, policy: None }],
            denied: false,
          },
          SqlInterfaceImplSpec {
            object_type: "Item".to_string(),
            columns: vec![SqlColumnSpec { name: "id".to_string(), kind: Kind::String, source: None, hidden: false, policy: None }],
            denied: false,
          },
        ],
      }],
      link_types: vec![SqlLinkTypeSpec { name: "HasItem".to_string(), denied: false, from_type: "Order".to_string(), to_type: "Item".to_string(), from_denied: false, to_denied: false }],
      members: vec![],
      rows: HashMap::new(),
      derived: HashMap::new(),
      parent_filters: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      max_rows: Some(100),
      timeout_ms: Some(5000),
      explain: false,
    };
    let res2 = execute_sql_query(&snapshot, req2, None).await.unwrap();
    assert_eq!(res2["rowCount"], json!(1));
    assert_eq!(res2["rows"][0]["id"], json!("o1"));
    assert_eq!(res2["rows"][0]["tier"], json!("gold"));
    assert_eq!(res2["rows"][0]["title"], json!("Widget"));
    assert_eq!(res2["rows"][0]["$objectType"], json!("Order"));

    // 3. Reject DDL & information_schema
    let ddl_req = SqlQueryRequest {
      owner: "alice".to_string(),
      scopes: vec!["alice".to_string()],
      type_scopes: HashMap::new(),
      sql: "CREATE TABLE hacked (x INT)".to_string(),
      parameters: HashMap::new(),
      object_types: vec![],
      interfaces: vec![],
      link_types: vec![],
      members: vec![],
      rows: HashMap::new(),
      derived: HashMap::new(),
      parent_filters: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      max_rows: None,
      timeout_ms: None,
      explain: false,
    };
    assert!(execute_sql_query(&snapshot, ddl_req, None).await.is_err());

    let info_req = SqlQueryRequest {
      owner: "alice".to_string(),
      scopes: vec!["alice".to_string()],
      type_scopes: HashMap::new(),
      sql: "SELECT * FROM information_schema.tables".to_string(),
      parameters: HashMap::new(),
      object_types: vec![],
      interfaces: vec![],
      link_types: vec![],
      members: vec![],
      rows: HashMap::new(),
      derived: HashMap::new(),
      parent_filters: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      max_rows: None,
      timeout_ms: None,
      explain: false,
    };
    assert!(execute_sql_query(&snapshot, info_req, None).await.is_err());
  }

  #[tokio::test]
  async fn sql_concurrency_semaphore_and_global_memory_pool_enforce_bounds() {
    use datafusion::execution::memory_pool::MemoryConsumer;

    // 1. LayeredMemoryPool enforces both per-query and shared global ceilings and rolls back local on global failure.
    let global = Arc::new(GreedyMemoryPool::new(100));
    let pool_a: Arc<dyn MemoryPool> = Arc::new(LayeredMemoryPool::new(80, global.clone()));
    let pool_b: Arc<dyn MemoryPool> = Arc::new(LayeredMemoryPool::new(80, global.clone()));
    let res_a = MemoryConsumer::new("query_a").register(&pool_a);
    let res_b = MemoryConsumer::new("query_b").register(&pool_b);

    res_a.try_grow(70).unwrap();
    assert_eq!(pool_a.reserved(), 70);
    assert_eq!(global.reserved(), 70);

    // Per-query cap rejects +20 on query_a (70 + 20 > 80)
    assert!(res_a.try_grow(20).is_err());
    assert_eq!(pool_a.reserved(), 70);
    assert_eq!(global.reserved(), 70);

    // Shared global cap rejects +40 on query_b (70 + 40 > 100) and rolls back pool_b's local reservation
    assert!(res_b.try_grow(40).is_err());
    assert_eq!(pool_b.reserved(), 0);
    assert_eq!(global.reserved(), 70);

    // Within remaining global cap (30) succeeds
    res_b.try_grow(30).unwrap();
    assert_eq!(pool_b.reserved(), 30);
    assert_eq!(global.reserved(), 100);

    drop(res_a);
    drop(res_b);
    assert_eq!(global.reserved(), 0);

    // 2. Bounded concurrency semaphore returns 503 when all permits are held past timeout.
    let snapshot = make_snapshot();
    let limits = SqlLimits::new(1, 1024 * 1024, 512 * 1024);
    let held = limits.semaphore.clone().acquire_owned().await.unwrap();
    let req = SqlQueryRequest {
      owner: "alice".to_string(),
      scopes: vec!["alice".to_string()],
      type_scopes: HashMap::new(),
      sql: "SELECT 1 AS n".to_string(),
      parameters: HashMap::new(),
      object_types: vec![],
      interfaces: vec![],
      link_types: vec![],
      members: vec![],
      rows: HashMap::new(),
      derived: HashMap::new(),
      parent_filters: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      max_rows: None,
      timeout_ms: Some(100),
      explain: false,
    };
    let err = execute_sql_query_with_limits(&snapshot, req, None, &limits)
      .await
      .unwrap_err();
    assert_eq!(err.0, StatusCode::SERVICE_UNAVAILABLE);
    drop(held);

    // Once permit is released, query succeeds cleanly.
    let req_ok = SqlQueryRequest {
      owner: "alice".to_string(),
      scopes: vec!["alice".to_string()],
      type_scopes: HashMap::new(),
      sql: "SELECT 1 AS n".to_string(),
      parameters: HashMap::new(),
      object_types: vec![],
      interfaces: vec![],
      link_types: vec![],
      members: vec![],
      rows: HashMap::new(),
      derived: HashMap::new(),
      parent_filters: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      max_rows: None,
      timeout_ms: Some(1000),
      explain: false,
    };
    let ok = execute_sql_query_with_limits(&snapshot, req_ok, None, &limits)
      .await
      .unwrap();
    assert_eq!(ok["rowCount"], json!(1));
  }

  #[tokio::test]
  async fn sql_plan_driven_read_stats_audits_only_referenced_tables_and_enforces_rls() {
    let mut snapshot = make_snapshot();
    // Mark Order as classified with rank & compartments in a fresh classified Order store
    let order_def = TypeDef {
      name: "Order".to_string(),
      columns: vec![
        ColumnDef { name: "id".to_string(), kind: Kind::String },
        ColumnDef { name: "region".to_string(), kind: Kind::String },
        ColumnDef { name: "amount".to_string(), kind: Kind::Integer },
      ],
      classification: Some("classification".to_string()),
      classified_fields: vec![],
    };
    let ranks = HashMap::from([("PUBLIC".to_string(), 1), ("SECRET".to_string(), 3)]);
    let mut ob = ObjectBuilder::new(&order_def);
    ob.push(&order_def, "o1", &json!({"id":"o1","region":"US","amount":100,"classification":{"sensitivity":"PUBLIC","compartments":["A"]}}), &ranks);
    ob.push(&order_def, "o2", &json!({"id":"o2","region":"EU","amount":250,"classification":{"sensitivity":"SECRET","compartments":["B"]}}), &ranks);
    let order_schema = object_schema(&order_def);
    let order_batch = ob.finish(order_schema.clone()).unwrap();
    let order_owner = OwnerTypeStore::from_base_batches(&order_def, order_schema.clone(), vec![order_batch]).unwrap();
    snapshot.classified.insert("Order".to_string());
    snapshot.types.insert("Order".to_string(), Arc::new(TypeStore {
      def: Arc::new(order_def),
      empty: empty_table(order_schema.clone()).unwrap(),
      schema: order_schema,
      owners: HashMap::from([("alice".to_string(), order_owner)]),
    }));

    let all_objects = || vec![
      SqlObjectTypeSpec {
        name: "Order".to_string(),
        columns: vec![
          SqlColumnSpec { name: "id".to_string(), kind: Kind::String, source: None, hidden: false, policy: None },
          SqlColumnSpec { name: "region".to_string(), kind: Kind::String, source: None, hidden: false, policy: None },
          SqlColumnSpec { name: "amount".to_string(), kind: Kind::Integer, source: None, hidden: false, policy: None },
        ],
        denied: false,
      },
      SqlObjectTypeSpec {
        name: "Item".to_string(),
        columns: vec![
          SqlColumnSpec { name: "id".to_string(), kind: Kind::String, source: None, hidden: false, policy: None },
          SqlColumnSpec { name: "title".to_string(), kind: Kind::String, source: None, hidden: false, policy: None },
        ],
        denied: false,
      },
    ];
    let all_ifaces = || vec![SqlInterfaceSpec {
      name: "Entity".to_string(),
      columns: vec![ColumnDef { name: "id".to_string(), kind: Kind::String }],
      implementations: vec![
        SqlInterfaceImplSpec {
          object_type: "Order".to_string(),
          columns: vec![SqlColumnSpec { name: "id".to_string(), kind: Kind::String, source: None, hidden: false, policy: None }],
          denied: false,
        },
        SqlInterfaceImplSpec {
          object_type: "Item".to_string(),
          columns: vec![SqlColumnSpec { name: "id".to_string(), kind: Kind::String, source: None, hidden: false, policy: None }],
          denied: false,
        },
      ],
    }];
    let all_links = || vec![SqlLinkTypeSpec {
      name: "HasItem".to_string(),
      denied: false,
      from_type: "Order".to_string(),
      to_type: "Item".to_string(),
      from_denied: false,
      to_denied: false,
    }];
    let all_members = || vec![
      MemberSpec { r#type: "Order".to_string(), track: false, markings: None, classified_fields: vec![] },
      MemberSpec { r#type: "Item".to_string(), track: false, markings: None, classified_fields: vec![] },
    ];

    // 1. Single-table SQL: ONLY Order audited (with exact rank=3, compartments=["A","B"], count=2), NOT untouched Item!
    let r1 = execute_sql_query(&snapshot, SqlQueryRequest {
      owner: "alice".into(), scopes: vec!["alice".into()], type_scopes: HashMap::new(),
      sql: r#"SELECT "id" FROM "Order" WHERE "region" = 'US'"#.into(),
      parameters: HashMap::new(), object_types: all_objects(), interfaces: all_ifaces(), link_types: all_links(),
      members: all_members(), rows: HashMap::new(), derived: HashMap::new(), parent_filters: HashMap::new(),
      projection: None, min_commit: None, min_commits: HashMap::new(), wait_ms: None, scenario: None,
      max_rows: Some(100), timeout_ms: Some(5000), explain: false,
    }, None).await.unwrap();
    let reads1 = r1["reads"].as_array().unwrap();
    assert_eq!(reads1.len(), 1);
    assert_eq!(reads1[0]["type"], json!("Order"));
    assert_eq!(reads1[0]["count"], json!(2));
    assert_eq!(reads1[0]["rank"], json!(3));
    assert_eq!(reads1[0]["compartments"], json!(["A", "B"]));

    // 2. Interface SQL: BOTH Order and Item audited!
    let r2 = execute_sql_query(&snapshot, SqlQueryRequest {
      owner: "alice".into(), scopes: vec!["alice".into()], type_scopes: HashMap::new(),
      sql: r#"SELECT "id", "$objectType" FROM "Entity""#.into(),
      parameters: HashMap::new(), object_types: all_objects(), interfaces: all_ifaces(), link_types: all_links(),
      members: all_members(), rows: HashMap::new(), derived: HashMap::new(), parent_filters: HashMap::new(),
      projection: None, min_commit: None, min_commits: HashMap::new(), wait_ms: None, scenario: None,
      max_rows: Some(100), timeout_ms: Some(5000), explain: false,
    }, None).await.unwrap();
    let types2: HashSet<&str> = r2["reads"].as_array().unwrap().iter().map(|r| r["type"].as_str().unwrap()).collect();
    assert_eq!(types2, HashSet::from(["Order", "Item"]));

    // 3. LinkType SQL: BOTH endpoint types (Order, Item) audited!
    let r3 = execute_sql_query(&snapshot, SqlQueryRequest {
      owner: "alice".into(), scopes: vec!["alice".into()], type_scopes: HashMap::new(),
      sql: r#"SELECT "from_id", "to_id" FROM "links"."HasItem""#.into(),
      parameters: HashMap::new(), object_types: all_objects(), interfaces: all_ifaces(), link_types: all_links(),
      members: all_members(), rows: HashMap::new(), derived: HashMap::new(), parent_filters: HashMap::new(),
      projection: None, min_commit: None, min_commits: HashMap::new(), wait_ms: None, scenario: None,
      max_rows: Some(100), timeout_ms: Some(5000), explain: false,
    }, None).await.unwrap();
    let types3: HashSet<&str> = r3["reads"].as_array().unwrap().iter().map(|r| r["type"].as_str().unwrap()).collect();
    assert_eq!(types3, HashSet::from(["Order", "Item"]));

    // 4. RLS-filtered SQL: read_stats sees ONLY RLS-visible Order row (o1: count=1, rank=1, compartments=["A"])!
    let r4 = execute_sql_query(&snapshot, SqlQueryRequest {
      owner: "alice".into(), scopes: vec!["alice".into()], type_scopes: HashMap::new(),
      sql: r#"SELECT "id" FROM "Order""#.into(),
      parameters: HashMap::new(), object_types: all_objects(), interfaces: all_ifaces(), link_types: all_links(),
      members: all_members(),
      rows: HashMap::from([("Order".to_string(), Predicate::Eq { column: "region".into(), value: json!("US") })]),
      derived: HashMap::new(), parent_filters: HashMap::new(),
      projection: None, min_commit: None, min_commits: HashMap::new(), wait_ms: None, scenario: None,
      max_rows: Some(100), timeout_ms: Some(5000), explain: false,
    }, None).await.unwrap();
    let reads4 = r4["reads"].as_array().unwrap();
    assert_eq!(reads4.len(), 1);
    assert_eq!(reads4[0]["count"], json!(1));
    assert_eq!(reads4[0]["rank"], json!(1));
    assert_eq!(reads4[0]["compartments"], json!(["A"]));
  }

  #[tokio::test]
  async fn sql_sandbox_blocks_local_fs_and_generator_udtfs() {
    let limits = SqlLimits::new(2, 1024 * 1024, 512 * 1024);
    let sql_ctx = build_sandboxed_sql_context(&limits).unwrap();

    // 1. Default LocalFileSystem (`file://`) object store must be removed from RuntimeEnv.
    assert!(
      sql_ctx
        .runtime_env()
        .object_store(ObjectStoreUrl::local_filesystem())
        .is_err(),
      "file:// LocalFileSystem object store must be deregistered in sandboxed SQL context"
    );

    // 2. Built-in generator UDTFs (`range`, `generate_series`) must be unregistered.
    assert!(!sql_ctx.state().table_functions().contains_key("range"));
    assert!(!sql_ctx.state().table_functions().contains_key("generate_series"));
    assert!(sql_ctx.sql("SELECT * FROM range(1, 5)").await.is_err());
    assert!(sql_ctx.sql("SELECT * FROM generate_series(1, 5)").await.is_err());
    assert!(sql_ctx.sql("SELECT * FROM 'file:///etc/passwd'").await.is_err());

    // 3. End-to-end execute_sql_query must reject generator UDTFs and file:// table references.
    let snapshot = make_snapshot();
    for bad_sql in [
      "SELECT * FROM range(1, 10)",
      "SELECT * FROM generate_series(1, 10)",
      "SELECT * FROM 'file:///etc/passwd'",
    ] {
      let err = execute_sql_query(
        &snapshot,
        SqlQueryRequest {
          owner: "alice".into(),
          scopes: vec!["alice".into()],
          type_scopes: HashMap::new(),
          sql: bad_sql.into(),
          parameters: HashMap::new(),
          object_types: vec![],
          interfaces: vec![],
          link_types: vec![],
          members: vec![],
          rows: HashMap::new(),
          derived: HashMap::new(),
          parent_filters: HashMap::new(),
          projection: None,
          min_commit: None,
          min_commits: HashMap::new(),
          wait_ms: None,
          scenario: None,
          max_rows: Some(100),
          timeout_ms: Some(5000),
          explain: false,
        },
        None,
      )
      .await
      .unwrap_err();
      assert_eq!(err.0, StatusCode::BAD_REQUEST, "expected 400 for {bad_sql}, got {err:?}");
    }
  }

  #[tokio::test]
  async fn sql_link_view_enforces_from_scope_and_to_scope() {
    let mut snapshot = make_snapshot();
    let order_def = snapshot.types["Order"].def.clone();
    let item_def = snapshot.types["Item"].def.clone();
    let order_schema = snapshot.types["Order"].schema.clone();
    let item_schema = snapshot.types["Item"].schema.clone();
    let ranks = HashMap::new();

    // org:a has Order("o1") and Item("i1"); org:b ALSO has Item("i1") and Item("i2").
    // alice queries scopes ["org:a", "org:b"], so "i1" resolves to scope "org:a" (shadowing "org:b"),
    // while "i2" resolves to scope "org:b".
    let mut ob_a = ObjectBuilder::new(&order_def);
    ob_a.push(&order_def, "o1", &json!({"id":"o1","region":"US","amount":10}), &ranks);
    let mut ib_a = ObjectBuilder::new(&item_def);
    ib_a.push(&item_def, "i1", &json!({"id":"i1","title":"OrgA-Item","price":1.0}), &ranks);
    let mut ib_b = ObjectBuilder::new(&item_def);
    ib_b.push(&item_def, "i1", &json!({"id":"i1","title":"OrgB-Item","price":2.0}), &ranks);
    ib_b.push(&item_def, "i2", &json!({"id":"i2","title":"OrgB-Only","price":3.0}), &ranks);

    let mut order_owners = HashMap::new();
    order_owners.insert(
      "org:a".to_string(),
      OwnerTypeStore::from_base_batches(&order_def, order_schema.clone(), vec![ob_a.finish(order_schema.clone()).unwrap()]).unwrap(),
    );
    snapshot.types.insert("Order".to_string(), Arc::new(TypeStore {
      def: order_def,
      empty: empty_table(order_schema.clone()).unwrap(),
      schema: order_schema,
      owners: order_owners,
    }));

    let mut item_owners = HashMap::new();
    item_owners.insert(
      "org:a".to_string(),
      OwnerTypeStore::from_base_batches(&item_def, item_schema.clone(), vec![ib_a.finish(item_schema.clone()).unwrap()]).unwrap(),
    );
    item_owners.insert(
      "org:b".to_string(),
      OwnerTypeStore::from_base_batches(&item_def, item_schema.clone(), vec![ib_b.finish(item_schema.clone()).unwrap()]).unwrap(),
    );
    snapshot.types.insert("Item".to_string(), Arc::new(TypeStore {
      def: item_def,
      empty: empty_table(item_schema.clone()).unwrap(),
      schema: item_schema,
      owners: item_owners,
    }));

    // Edges in org:a:
    //  1) o1 (org:a) -> i1 (org:b): MUST NOT match visible i1 (which is in org:a)!
    //  2) o1 (org:a) -> i2 (org:b): MUST match visible i2 (which is in org:b)!
    //  3) o1 (org:b) -> i1 (org:a): MUST NOT match visible o1 (which is in org:a)!
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::datasource::MemTable;
    let es = edge_schema();
    let edge_batch = RecordBatch::try_new(
      es.clone(),
      vec![
        Arc::new(StringArray::from(vec!["o1", "o1", "o1"])) as ArrayRef,
        Arc::new(StringArray::from(vec!["i1", "i2", "i1"])) as ArrayRef,
        Arc::new(StringArray::from(vec!["org:a", "org:a", "org:b"])) as ArrayRef,
        Arc::new(StringArray::from(vec!["org:b", "org:b", "org:a"])) as ArrayRef,
      ],
    ).unwrap();
    let mut link_owners = HashMap::new();
    link_owners.insert("org:a".to_string(), OwnerLinkStore {
      base: Arc::new(MemTable::try_new(es.clone(), vec![vec![edge_batch]]).unwrap()),
      base_rows: 3,
      base_bytes: 0,
      changed: Arc::default(),
      overlay: None,
      overlay_bytes: 0,
    });
    snapshot.edges.insert("HasItem".to_string(), Arc::new(LinkStore {
      empty: empty_table(es).unwrap(),
      owners: link_owners,
    }));

    let res = execute_sql_query(
      &snapshot,
      SqlQueryRequest {
        owner: "alice".into(),
        scopes: vec!["org:a".into(), "org:b".into()],
        type_scopes: HashMap::new(),
        sql: r#"SELECT "from_id", "to_id" FROM "links"."HasItem" ORDER BY "to_id""#.into(),
        parameters: HashMap::new(),
        object_types: vec![
          SqlObjectTypeSpec {
            name: "Order".into(),
            columns: vec![SqlColumnSpec { name: "id".into(), kind: Kind::String, source: None, hidden: false, policy: None }],
            denied: false,
          },
          SqlObjectTypeSpec {
            name: "Item".into(),
            columns: vec![SqlColumnSpec { name: "id".into(), kind: Kind::String, source: None, hidden: false, policy: None }],
            denied: false,
          },
        ],
        interfaces: vec![],
        link_types: vec![SqlLinkTypeSpec {
          name: "HasItem".into(),
          denied: false,
          from_type: "Order".into(),
          to_type: "Item".into(),
          from_denied: false,
          to_denied: false,
        }],
        members: vec![],
        rows: HashMap::new(),
        derived: HashMap::new(),
        parent_filters: HashMap::new(),
        projection: None,
        min_commit: None,
        min_commits: HashMap::new(),
        wait_ms: None,
        scenario: None,
        max_rows: Some(100),
        timeout_ms: Some(5000),
        explain: false,
      },
      None,
    )
    .await
    .unwrap();

    assert_eq!(res["rows"], json!([{ "from_id": "o1", "to_id": "i2" }]));
  }
}
