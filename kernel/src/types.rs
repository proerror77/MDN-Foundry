//! Core request/response types, schemas, constants, and error helpers for the EIGOS query kernel.

use std::collections::HashMap;
use std::ffi::OsString;
use std::sync::Arc;

use axum::http::StatusCode;
use axum::Json;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::Column;
use datafusion::logical_expr::Expr;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::spatial::GeoPolygon;

/// Protocol level answered by this kernel:
/// 1: Object Set pages and aggregations;
/// 2: query pages (C4b) and Scenario overlays (C5a);
/// 3: classified fields, derived hidden/policy, parent-object semi-joins & ProcessLog pushdown (P5A);
/// 4: pure-Rust STR R-tree spatial engine + Time-Series Sync / GTSR windowing (P4A/P4B).
pub const PROTOCOL: u32 = 4;

/// Number of rows accumulated before flushing a batch during initial load.
pub const BATCH: usize = 65536;

/// Maximum cached Scenario overlays kept in memory.
pub const OVERLAYS: usize = 64;

/// Maximum row IDs reported for a tracked type (matches the reference complete-evaluation limit).
pub const TRACKED: usize = 10000;

pub const COMPLETE_SET_LIMIT: usize = 10_000;
pub const AGGREGATE_GROUP_LIMIT: usize = 10_000;

/// Maximum objects one step of a derived relationship may reach from one object.
pub const DERIVED_REACH: i64 = 10000;

/// Zod's integers are IEEE-754 safe integers.
pub const SAFE_LIMIT: f64 = 9007199254740992.0;

pub type Failure = (StatusCode, Json<Value>);

pub fn failure(status: StatusCode, message: impl ToString) -> Failure {
  (status, Json(json!({ "error": message.to_string() })))
}
pub fn internal(error: impl ToString) -> Failure {
  let msg = error.to_string();
  if msg.contains("CROSS_CRS:") {
    return failure(StatusCode::CONFLICT, msg);
  }
  failure(StatusCode::INTERNAL_SERVER_ERROR, msg)
}
pub fn invalid(error: impl ToString) -> Failure { failure(StatusCode::BAD_REQUEST, error) }
/// The kernel cannot answer from what it has applied; the caller evaluates the query with the reference.
pub fn stale(reason: &str) -> Failure { failure(StatusCode::CONFLICT, format!("stale: {reason}")) }
/// The reference fails these evaluations or memory budget forbids serving them; caller falls back to reference.
pub fn fallback(reason: &str) -> Failure { failure(StatusCode::UNPROCESSABLE_ENTITY, format!("fallback: {reason}")) }
/// Hard memory limit reached while loading or restoring a projection.
pub fn over_budget(reason: &str) -> Failure { failure(StatusCode::INSUFFICIENT_STORAGE, format!("over_budget: {reason}")) }

#[derive(Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Kind { String, Integer, Number, Boolean, Strings, Geopoint }

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, Debug)]
pub struct ColumnDef { pub name: String, pub kind: Kind }

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, Debug)]
pub struct TypeDef {
  pub name: String,
  pub columns: Vec<ColumnDef>,
  pub classification: Option<String>,
  #[serde(default, rename = "classifiedFields")]
  pub classified_fields: Vec<String>,
}

/// ProcessLog materialization definition: derives rows and links from `edit_history` of `object_type`.
#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, Debug)]
#[serde(rename_all = "camelCase")]
pub struct ProcessLogDef {
  pub name: String,
  pub object_type: String,
  pub property: String,
  pub link: String,
  pub release: String,
}

/// Resolves a kernel environment variable with canonical precedence:
/// `FOUNDRY_KERNEL_<SUFFIX>` > `MDN_FOUNDRY_KERNEL_<SUFFIX>` > `EIGOS_KERNEL_<SUFFIX>`.
pub fn kernel_env(suffix: &str) -> Option<String> {
  kernel_env_from(suffix, |key| std::env::var(key).ok())
}

/// Pure resolver for `kernel_env`, testable without mutating process-wide environment variables.
pub fn kernel_env_from(suffix: &str, mut get: impl FnMut(&str) -> Option<String>) -> Option<String> {
  get(&format!("FOUNDRY_KERNEL_{suffix}"))
    .filter(|v| !v.is_empty())
    .or_else(|| get(&format!("MDN_FOUNDRY_KERNEL_{suffix}")).filter(|v| !v.is_empty()))
    .or_else(|| get(&format!("EIGOS_KERNEL_{suffix}")).filter(|v| !v.is_empty()))
}

/// Resolves an OS-string kernel environment variable with canonical precedence:
/// `FOUNDRY_KERNEL_<SUFFIX>` > `MDN_FOUNDRY_KERNEL_<SUFFIX>` > `EIGOS_KERNEL_<SUFFIX>`.
pub fn kernel_env_os(suffix: &str) -> Option<OsString> {
  std::env::var_os(format!("FOUNDRY_KERNEL_{suffix}"))
    .filter(|v| !v.is_empty())
    .or_else(|| std::env::var_os(format!("MDN_FOUNDRY_KERNEL_{suffix}")).filter(|v| !v.is_empty()))
    .or_else(|| std::env::var_os(format!("EIGOS_KERNEL_{suffix}")).filter(|v| !v.is_empty()))
}

#[derive(Deserialize, Clone, Debug)]
pub struct LoadRequest {
  pub database: String,
  pub schema: String,
  pub projection: String,
  #[serde(default)]
  pub release: Option<String>,
  #[serde(default, rename = "definitionDigest")]
  pub definition_digest: Option<String>,
  pub types: Vec<TypeDef>,
  pub links: Vec<String>,
  pub ranks: HashMap<String, i64>,
  #[serde(default, rename = "processLogs")]
  pub process_logs: Vec<ProcessLogDef>,
}

#[derive(Deserialize, Debug)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum Predicate {
  All { predicates: Vec<Predicate> },
  Any { predicates: Vec<Predicate> },
  Not { predicate: Box<Predicate> },
  Const { value: bool },
  Eq { column: String, value: Value },
  Ne { column: String, value: Value },
  Gt { column: String, value: Value },
  Gte { column: String, value: Value },
  Lt { column: String, value: Value },
  Lte { column: String, value: Value },
  In { column: String, values: Vec<Value> },
  Contains { column: String, value: String },
  /// Every element of a string list is one of `values`; a missing list is empty.
  Subset { column: String, values: Vec<String> },
  /// A string list holds at least one of `values`.
  HasAny { column: String, values: Vec<String> },
  /// Pure-Rust spatial predicates (Protocol >= 4).
  #[serde(rename = "withinBBox", rename_all = "camelCase")]
  WithinBBox { column: String, crs: String, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64 },
  #[serde(rename = "withinDistanceMeters", rename_all = "camelCase")]
  WithinDistanceMeters { column: String, crs: String, lat: f64, lng: f64, meters: f64 },
  #[serde(rename = "withinPolygon", rename_all = "camelCase")]
  WithinPolygon { column: String, crs: String, polygon: GeoPolygon },
  /// Pure-Rust full-text predicates (inverted BM25 index + DataFusion scalar UDFs).
  FullText { column: String, value: String, #[serde(default)] r#match: Option<String> },
  Phrase { column: String, value: String },
  Prefix { column: String, value: String },
}

#[derive(Deserialize, Debug)]
pub struct Reference { pub r#type: String, pub id: String }

pub fn yes() -> bool { true }

/// One move of a traversal step. `candidates`: the move's filter reads derived values, so the reference reads every visible
/// target before it filters them.
#[derive(Deserialize, Debug)]
pub struct Move {
  pub source: String,
  pub link: String,
  pub forward: bool,
  pub target: String,
  pub filter: Option<Predicate>,
  #[serde(default)]
  pub candidates: bool,
}

#[derive(Deserialize, Debug)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum SetNode {
  Empty,
  /// `candidates`: the filter reads derived values, so the reference reads every readable row of the type.
  Scan { r#type: String, filter: Option<Predicate>, #[serde(default)] candidates: bool },
  /// `enrich` is false for the source of a relationship query, which the reference reads without its derived values.
  Refs { refs: Vec<Reference>, #[serde(default = "yes")] enrich: bool },
  Union { sets: Vec<SetNode> },
  Intersect { sets: Vec<SetNode> },
  Except { left: Box<SetNode>, right: Box<SetNode> },
  /// Each step lists one move per possible source type; a set's objects of other types do not continue.
  Traverse { set: Box<SetNode>, steps: Vec<Vec<Move>> },
  BoundedTraverse { set: Box<SetNode>, steps: Vec<Vec<Move>>, limit: usize },
}

#[derive(Deserialize, Debug)]
pub struct Metric { pub name: String, pub op: String, pub column: Option<String> }

/// A field an aggregation or query order reads on one member type.
#[derive(Deserialize, Debug)]
pub struct PartField {
  pub name: String,
  pub column: Option<String>,
  #[serde(default)]
  pub hidden: bool,
  pub policy: Option<Predicate>,
}

/// One member type of an aggregation or query order and the fields it contributes.
#[derive(Deserialize, Debug)]
pub struct Part { pub r#type: String, pub fields: Vec<PartField> }

/// One key of a query's order: an output field, descending or not; nulls come last either way.
#[derive(Deserialize, Debug)]
pub struct OrderKey { pub name: String, #[serde(default)] pub desc: bool }

#[derive(Deserialize, Debug)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Output {
  Page { offset: usize, limit: usize },
  #[serde(rename_all = "camelCase")]
  Query { offset: usize, limit: usize, parts: Vec<Part>, kinds: HashMap<String, Kind>, order: Vec<OrderKey> },
  #[serde(rename_all = "camelCase")]
  Aggregate { parts: Vec<Part>, kinds: HashMap<String, Kind>, group_by: Vec<String>, metrics: Vec<Metric> },
}

/// A visible stored property carrying a classification label, with an optional row-dependent cell policy.
#[derive(Deserialize, Debug)]
pub struct ClassifiedFieldSpec {
  pub name: String,
  pub policy: Option<Predicate>,
}

/// Parent-object visibility semi-join for linked-security types (`BusinessDocumentChunk`, `ProcessLog`).
#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct ParentFilter {
  pub key_column: String,
  pub parent_type: String,
  pub parent_predicate: Option<Predicate>,
}

/// How to report one type the evaluation reads.
#[derive(Deserialize, Debug)]
pub struct MemberSpec {
  pub r#type: String,
  #[serde(default)]
  pub track: bool,
  pub markings: Option<String>,
  #[serde(default, rename = "classifiedFields")]
  pub classified_fields: Vec<ClassifiedFieldSpec>,
}

/// A Scenario a query reads.
#[derive(Deserialize, Clone, Debug)]
pub struct ScenarioRequest {
  pub id: String,
  pub owner: Option<String>,
  pub revision: i64,
  #[serde(default)]
  pub single: HashMap<String, (bool, bool)>,
}

#[derive(Deserialize, Debug)]
pub struct CaseBranch {
  pub when: Derived,
  pub then: Derived,
}

/// A derived value over one type's rows.
#[derive(Deserialize, Debug)]
#[allow(clippy::enum_variant_names)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum Derived {
  Literal { value: f64 },
  ScalarLiteral { #[serde(default)] kind: Option<Kind>, value: Value },
  Field { column: String, #[serde(default)] hidden: bool, policy: Option<Predicate> },
  Derived { column: String },
  Arith { kind: String, left: Box<Derived>, right: Box<Derived> },
  Coalesce { kind: Kind, value: Box<Derived>, fallback: Box<Derived> },
  Compare { comparator: String, numeric: bool, left: Box<Derived>, right: Box<Derived> },
  #[serde(rename_all = "camelCase")]
  Case { kind: Kind, branches: Vec<CaseBranch>, else_expr: Box<Derived> },
  Linked { steps: Vec<LinkStep>, aggregate: String, value: Option<Box<Derived>>, #[serde(default)] filter: Option<Predicate> },
}

/// One step of a derived relationship path.
#[derive(Deserialize, Debug)]
pub struct LinkStep { pub link: String, pub forward: bool, pub target: String, #[serde(default = "yes")] pub visible: bool }

/// A derived column and the bounds its property schema puts on its numbers.
#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct DerivedSpec {
  pub column: String,
  pub kind: Kind,
  pub expr: Derived,
  #[serde(default)]
  pub hidden: bool,
  pub policy: Option<Predicate>,
  pub minimum: Option<f64>,
  pub maximum: Option<f64>,
  pub exclusive_minimum: Option<f64>,
  pub exclusive_maximum: Option<f64>,
}

/// The bounds of the corresponding PostgreSQL Object Set evaluation.
#[derive(Clone, Copy, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub enum SetBounds {
  Complete,
  StoredPage,
  StoredAggregate,
}

/// Unknown fields are refused (422, so the client answers from the reference).
#[derive(Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct QueryRequest {
  pub owner: String,
  #[serde(default)]
  pub scopes: Vec<String>,
  #[serde(default, rename = "typeScopes")]
  pub type_scopes: HashMap<String, Vec<String>>,
  pub set: SetNode,
  pub output: Output,
  #[serde(rename = "setBounds")]
  pub set_bounds: Option<SetBounds>,
  #[serde(default)]
  pub members: Vec<MemberSpec>,
  #[serde(default)]
  pub rows: HashMap<String, Predicate>,
  #[serde(default)]
  pub derived: HashMap<String, Vec<DerivedSpec>>,
  #[serde(default, rename = "parentFilters")]
  pub parent_filters: HashMap<String, ParentFilter>,
  pub projection: Option<String>,
  #[serde(rename = "minCommit")]
  pub min_commit: Option<i64>,
  #[serde(default, rename = "minCommits")]
  pub min_commits: HashMap<String, i64>,
  #[serde(rename = "waitMs")]
  pub wait_ms: Option<u64>,
  #[serde(default)]
  pub scenario: Option<ScenarioRequest>,
  #[serde(default)]
  pub hydrate: bool,
}

pub fn column(name: &str) -> Expr { Expr::Column(Column::new_unqualified(name)) }

pub fn data_type(kind: Kind) -> DataType {
  match kind {
    Kind::String | Kind::Geopoint => DataType::Utf8,
    Kind::Integer => DataType::Int64,
    Kind::Number => DataType::Float64,
    Kind::Boolean => DataType::Boolean,
    Kind::Strings => DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
  }
}

pub use eigos_kernel_core::key::{cmp_json_str, quote, ref_key, write_ref_key_with_encoded_type};

/// Legacy per-owner object table schema (without `$revision` and `__raw_json`), kept for backward-compatible Parquet restore.
pub fn legacy_object_schema(def: &TypeDef) -> SchemaRef {
  let mut fields = vec![
    Field::new("$id", DataType::Utf8, false),
    Field::new("$key", DataType::Utf8, false),
  ];
  for c in &def.columns { fields.push(Field::new(&c.name, data_type(c.kind), true)); }
  if def.classification.is_some() {
    fields.push(Field::new("$rank", DataType::Int64, true));
    fields.push(Field::new("$compartments", data_type(Kind::Strings), true));
  }
  if !def.classified_fields.is_empty() {
    fields.push(Field::new("$present_classified", data_type(Kind::Strings), true));
  }
  Arc::new(Schema::new(fields))
}

/// Per-owner object table schema (no `$owner` column since storage is partitioned by owner).
/// Appends nullable `$revision` (`Int64`) and `__raw_json` (`Utf8`) so `/query` can return hydrated objects from `Snapshot`
/// while remaining layout-compatible with legacy checkpoints that lack these trailing columns.
pub fn object_schema(def: &TypeDef) -> SchemaRef {
  let base = legacy_object_schema(def);
  let mut fields = Vec::with_capacity(base.fields().len() + 2);
  for f in base.fields() { fields.push((**f).clone()); }
  fields.push(Field::new("$revision", DataType::Int64, true));
  fields.push(Field::new("__raw_json", DataType::Utf8, true));
  Arc::new(Schema::new(fields))
}

/// Checkpoint object Parquet schema: `$owner` prepended to `object_schema`.
pub fn checkpoint_object_schema(def: &TypeDef) -> SchemaRef {
  let inner = object_schema(def);
  let mut fields = Vec::with_capacity(inner.fields().len() + 1);
  fields.push(Field::new("$owner", DataType::Utf8, false));
  for f in inner.fields() { fields.push((**f).clone()); }
  Arc::new(Schema::new(fields))
}

/// Legacy checkpoint object Parquet schema (`$owner` prepended to `legacy_object_schema`).
pub fn legacy_checkpoint_object_schema(def: &TypeDef) -> SchemaRef {
  let inner = legacy_object_schema(def);
  let mut fields = Vec::with_capacity(inner.fields().len() + 1);
  fields.push(Field::new("$owner", DataType::Utf8, false));
  for f in inner.fields() { fields.push((**f).clone()); }
  Arc::new(Schema::new(fields))
}

pub fn strings_schema(names: &[&str]) -> SchemaRef {
  Arc::new(Schema::new(names.iter().map(|name| Field::new(*name, DataType::Utf8, false)).collect::<Vec<_>>()))
}

/// Per-owner edge table schema (no `$owner` column since storage is partitioned by owner).
/// Preserves explicit endpoint scopes (`from_scope`, `to_scope`) so cross-scope identical IDs never collide.
pub fn edge_schema() -> SchemaRef { strings_schema(&["from_id", "to_id", "from_scope", "to_scope"]) }

/// Checkpoint edge Parquet schema: `$owner` prepended to `edge_schema`.
pub fn checkpoint_edge_schema() -> SchemaRef { strings_schema(&["$owner", "from_id", "to_id", "from_scope", "to_scope"]) }

/// Legacy checkpoint edge Parquet schema (without `from_scope` / `to_scope`), kept for backward-compatible Parquet restore.
pub fn legacy_checkpoint_edge_schema() -> SchemaRef { strings_schema(&["$owner", "from_id", "to_id"]) }

/// Scenario staged link schema for one owner.
pub fn scenario_link_schema() -> SchemaRef {
  Arc::new(Schema::new(vec![
    Field::new("from_id", DataType::Utf8, false),
    Field::new("to_id", DataType::Utf8, false),
    Field::new("from_scope", DataType::Utf8, false),
    Field::new("to_scope", DataType::Utf8, false),
    Field::new("$sremoved", DataType::Boolean, false),
  ]))
}

/// Target DataFusion parallelism.
pub fn partitions() -> usize { std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4) }
