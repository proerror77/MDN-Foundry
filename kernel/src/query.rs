//! Query execution: owner-scoped scans/traversals, direct STR R-tree spatial materialization,
//! single-pass materialization for Page/Query/Aggregate, and single-pass / O(1) `read_stats`.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{
  Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, LargeStringArray, RecordBatch, StringArray,
  StringBuilder, StringViewArray, UInt32Array,
};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::functions_aggregate::expr_fn::{avg, count, max, min, sum};
use datafusion::functions_nested::expr_fn::array_has_any;
use datafusion::logical_expr::{cast, lit, when, Expr, JoinType};
use datafusion::prelude::{DataFrame, SessionContext};
use futures_util::{future::BoxFuture, TryStreamExt};
use serde_json::{json, Map, Value};

use crate::arrow_util::{
  array_value_to_json, bool_at, cmp_f64, collect_string_list_cell, collect_string_list_column, f64_at, fnv1a,
  fnv1a_update, fnv1a_update_order_cell, i64_at, req_str_at, str_at, strings_table, table_of, FNV1A_OFFSET_BASIS,
};
use crate::derived::{derived_column, enrich};
use crate::overlay::Overlay;
use crate::predicate::{fulltext_match_all, is_direct_fulltext, predicate, split_spatial_conjuncts, string_list};
use crate::spatial::{check_bbox, check_distance, check_polygon, decode_geopoint, RowLoc};
use crate::store::{OwnerTypeStore, Snapshot};
use crate::types::{
  cmp_json_str, column, data_type, fallback, internal, invalid, ref_key, strings_schema, DerivedSpec, Failure, Kind,
  MemberSpec, Output, ParentFilter, Part, Predicate, QueryRequest, SetBounds, SetNode, AGGREGATE_GROUP_LIMIT,
  COMPLETE_SET_LIMIT, TRACKED,
};

const COMPLETE_SET_OVERFLOW: &str = "object set exceeds the complete evaluation limit";
const FRONTIER_OVERFLOW: &str = "traversal exceeds the selected frontier limit";
const CANDIDATE_OVERFLOW: &str = "object set query exceeds the complete candidate limit";

/// Backing source for a recorded read in `Ctx::reads`.
#[derive(Clone)]
pub enum ReadSource {
  /// The entire readable `base(snapshot, owner, kind)` (avoids `LeftSemi` self-join; enables O(1) base metadata path).
  FullBase,
  /// Already-materialized distinct rows of `kind` carrying base columns (avoids re-execution and `LeftSemi` join).
  Materialized(Arc<Vec<RecordBatch>>),
  /// Lazy `$id`-only DataFrame (general fallback for multi-branch or non-materialized plans).
  Ids(DataFrame),
}

/// One row set the evaluation reads, as the reference reads it.
pub struct Read {
  pub kind: String,
  pub source: ReadSource,
  pub enrich: bool,
}

/// One query execution context: actor owner, readable scopes, per-type scope overrides, row predicates, derived columns,
/// parent filters, cached derived frames, and recorded read sets.
pub struct Ctx {
  #[allow(dead_code)]
  pub owner: String,
  pub scopes: Vec<String>,
  pub type_scopes: HashMap<String, Vec<String>>,
  pub rows: HashMap<String, Predicate>,
  pub derived: HashMap<String, Vec<DerivedSpec>>,
  pub parent_filters: HashMap<String, ParentFilter>,
  pub columns: tokio::sync::Mutex<HashMap<(String, String), DataFrame>>,
  pub reads: std::sync::Mutex<Vec<Read>>,
  /// The Scenario the query reads, with the single-valued ends of each link.
  #[allow(clippy::type_complexity)]
  pub scenario: Option<(Arc<Overlay>, HashMap<String, (bool, bool)>)>,
}

impl Ctx {
  pub fn scopes_for<'a>(&'a self, kind: &str) -> &'a [String] {
    self.type_scopes.get(kind).map(Vec::as_slice).unwrap_or(&self.scopes)
  }

  pub fn read(&self, kind: &str, frame: DataFrame, enrich: bool) -> Result<(), Failure> {
    let ids = frame.select(vec![column("$id")]).map_err(internal)?;
    self.reads.lock().unwrap().push(Read {
      kind: kind.to_string(),
      source: ReadSource::Ids(ids),
      enrich,
    });
    Ok(())
  }

  pub fn read_full_base(&self, kind: &str, enrich: bool) {
    self.reads.lock().unwrap().push(Read {
      kind: kind.to_string(),
      source: ReadSource::FullBase,
      enrich,
    });
  }

  pub fn read_materialized(&self, kind: &str, batches: Arc<Vec<RecordBatch>>, enrich: bool) {
    self.reads.lock().unwrap().push(Read {
      kind: kind.to_string(),
      source: ReadSource::Materialized(batches),
      enrich,
    });
  }

  /// True when `owner.scenario` overlays rows of `kind` for an authorized scope.
  fn scenario_overlays_type(&self, kind: &str) -> bool {
    self
      .scenario
      .as_ref()
      .filter(|(overlay, _)| self.scopes_for(kind).iter().any(|s| s == &overlay.owner))
      .and_then(|(overlay, _)| overlay.objects.get(kind))
      .is_some()
  }
}

fn refs_schema() -> SchemaRef {
  Arc::new(Schema::new(vec![
    Field::new("$type", DataType::Utf8, false),
    Field::new("$id", DataType::Utf8, false),
    Field::new("$key", DataType::Utf8, false),
    Field::new("$scope", DataType::Utf8, false),
  ]))
}

fn refs_frame(ctx: &SessionContext, refs: &[(String, String, String)]) -> Result<DataFrame, Failure> {
  let schema = refs_schema();
  let (mut t, mut i, mut k, mut s) = (
    StringBuilder::new(),
    StringBuilder::new(),
    StringBuilder::new(),
    StringBuilder::new(),
  );
  for (kind, id, scope) in refs {
    t.append_value(kind);
    i.append_value(id);
    k.append_value(ref_key(kind, id));
    s.append_value(scope);
  }
  let batch = RecordBatch::try_new(
    schema,
    vec![
      Arc::new(t.finish()) as ArrayRef,
      Arc::new(i.finish()),
      Arc::new(k.finish()),
      Arc::new(s.finish()),
    ],
  )
  .map_err(internal)?;
  ctx.read_batch(batch).map_err(internal)
}

fn refs_frame_from_batches(
  ctx: &SessionContext,
  kind: &str,
  batches: &[RecordBatch],
  default_scope: Option<&str>,
) -> Result<DataFrame, Failure> {
  let schema = refs_schema();
  let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
  if total == 0 {
    return ctx.read_batch(RecordBatch::new_empty(schema)).map_err(internal);
  }
  let mut t_b = StringBuilder::with_capacity(total, total * kind.len());
  let mut id_b = StringBuilder::with_capacity(total, total * 16);
  let mut key_b = StringBuilder::with_capacity(total, total * (kind.len() + 20));
  let mut scope_b = StringBuilder::with_capacity(total, total * 16);
  for batch in batches {
    let n = batch.num_rows();
    if n == 0 { continue; }
    let bs = batch.schema();
    let id_col = batch.column(bs.index_of("$id").map_err(internal)?).as_ref();
    let key_col = batch.column(bs.index_of("$key").map_err(internal)?).as_ref();
    let scope_col = bs.index_of("$scope").ok().map(|idx| batch.column(idx).as_ref());
    for row in 0..n {
      let scope_val = match scope_col {
        Some(col) => req_str_at(col, row)?,
        None => default_scope.ok_or_else(|| internal("Missing $scope column in materialized batch"))?,
      };
      t_b.append_value(kind);
      id_b.append_value(req_str_at(id_col, row)?);
      key_b.append_value(req_str_at(key_col, row)?);
      scope_b.append_value(scope_val);
    }
  }
  let batch = RecordBatch::try_new(
    schema,
    vec![
      Arc::new(t_b.finish()) as ArrayRef,
      Arc::new(id_b.finish()),
      Arc::new(key_b.finish()),
      Arc::new(scope_b.finish()),
    ],
  )
  .map_err(internal)?;
  ctx.read_batch(batch).map_err(internal)
}

/// The rows of a type the query may read: scoped to the authorized partitions in precedence order,
/// with Scenario overlays applied ONLY to the Scenario's own scope BEFORE merging multi-scope precedence
/// (matching PostgreSQL `scopedViewTables`), carrying `$scope`, under the type's row predicate and optional parent-object semi-join.
pub fn base<'a>(snapshot: &'a Snapshot, owner: &'a Ctx, kind: &'a str) -> BoxFuture<'a, Result<DataFrame, Failure>> {
  Box::pin(async move {
    let kinds = snapshot.kinds.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
    let store = snapshot.types.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
    let scenario_overlay = owner
      .scenario
      .as_ref()
      .and_then(|(overlay, _)| overlay.objects.get(kind).map(|pair| (overlay.owner.as_str(), pair)));

    let mut visited_scopes: HashSet<&str> = HashSet::new();
    let mut scope_frames: Vec<DataFrame> = Vec::new();
    for scope in owner.scopes_for(kind) {
      if !visited_scopes.insert(scope.as_str()) {
        continue;
      }
      let has_live = store.owners.contains_key(scope);
      let is_scenario_scope = scenario_overlay.is_some_and(|(so, _)| so == scope);
      if !has_live && !is_scenario_scope {
        continue;
      }
      let mut scope_frame = snapshot.object_rows_for(kind, scope)?;
      // In a Scenario, apply LeftAnti delete + staged union ONLY to the Scenario's own scope BEFORE merging precedence!
      if let Some((so, (changed, staged))) = scenario_overlay
        && so == scope
      {
        scope_frame = scope_frame
          .join(snapshot.ctx.read_table(changed.clone()).map_err(internal)?, JoinType::LeftAnti, &["$id"], &["$sid"], None)
          .map_err(internal)?
          .union(snapshot.ctx.read_table(staged.clone()).map_err(internal)?)
          .map_err(internal)?;
      }
      scope_frame = scope_frame.with_column("$scope", lit(scope.clone())).map_err(internal)?;
      scope_frames.push(scope_frame);
    }

    let mut iter = scope_frames.into_iter();
    let mut frame = match iter.next() {
      None => snapshot
        .ctx
        .read_table(store.empty.clone())
        .map_err(internal)?
        .with_column("$scope", lit(""))
        .map_err(internal)?,
      Some(first) => {
        let mut acc = first;
        for next in iter {
          let seen = acc.clone().select(vec![column("$id").alias("$seen_id")]).map_err(internal)?;
          let deduped = next
            .join(seen, JoinType::LeftAnti, &["$id"], &["$seen_id"], None)
            .map_err(internal)?;
          acc = acc.union(deduped).map_err(internal)?;
        }
        acc
      }
    };

    if let Some(rows) = owner.rows.get(kind) { frame = frame.filter(predicate(rows, kinds)?).map_err(internal)?; }
    if let Some(pf) = owner.parent_filters.get(kind) {
      let mut parents = base(snapshot, owner, &pf.parent_type).await?;
      if let Some(p_pred) = &pf.parent_predicate {
        let p_kinds = snapshot.kinds.get(&pf.parent_type).ok_or_else(|| invalid(format!("Type {} is not loaded", pf.parent_type)))?;
        parents = parents.filter(predicate(p_pred, p_kinds)?).map_err(internal)?;
      }
      let parent_ids = parents.select(vec![column("$id").alias("$pid")]).map_err(internal)?;
      frame = frame
        .join_on(parent_ids, JoinType::LeftSemi, [column(&pf.key_column).eq(column("$pid"))])
        .map_err(internal)?;
    }
    Ok(frame)
  })
}

/// A link's edges scoped to the authorized partitions, preserving `(from_id, to_id, from_scope, to_scope)`.
/// In a Scenario, applies staged edge overrides and single-valued end replacements ONLY to the Scenario's own scope
/// BEFORE unioning with other authorized scopes (matching PostgreSQL `scopedViewTables`).
pub fn edges(snapshot: &Snapshot, owner: &Ctx, link: &str) -> Result<DataFrame, Failure> {
  let store = snapshot.edges.get(link).ok_or_else(|| invalid(format!("Link {link} is not loaded")))?;
  let scenario_overlay = owner
    .scenario
    .as_ref()
    .and_then(|(overlay, single)| {
      overlay.links.get(link).map(|staged| (overlay.owner.as_str(), staged, single))
    });

  let mut visited_scopes: HashSet<&str> = HashSet::new();
  let mut scope_frames: Vec<DataFrame> = Vec::new();
  for scope in &owner.scopes {
    if !visited_scopes.insert(scope.as_str()) {
      continue;
    }
    let has_live = store.owners.contains_key(scope);
    let is_scenario_scope = scenario_overlay.is_some_and(|(so, _, _)| so == scope);
    if !has_live && !is_scenario_scope {
      continue;
    }
    let mut frame = snapshot.edge_rows_for(link, scope)?;
    if let Some((so, staged_tbl, single)) = scenario_overlay
      && so == scope
    {
      let staged = snapshot.ctx.read_table(staged_tbl.clone()).map_err(internal)?;
      let added = staged.clone().filter(!column("$sremoved")).map_err(internal)?;
      frame = frame
        .join(
          staged.clone().select(vec![column("from_id").alias("$sfrom"), column("to_id").alias("$sto")]).map_err(internal)?,
          JoinType::LeftAnti,
          &["from_id", "to_id"],
          &["$sfrom", "$sto"],
          None,
        )
        .map_err(internal)?;
      let (single_from, single_to) = single.get(link).copied().unwrap_or((false, false));
      if single_from {
        frame = frame
          .join(
            added.clone().select(vec![column("from_id").alias("$sfrom")]).map_err(internal)?,
            JoinType::LeftAnti,
            &["from_id"],
            &["$sfrom"],
            None,
          )
          .map_err(internal)?;
      }
      if single_to {
        frame = frame
          .join(
            added.clone().select(vec![column("to_id").alias("$sto")]).map_err(internal)?,
            JoinType::LeftAnti,
            &["to_id"],
            &["$sto"],
            None,
          )
          .map_err(internal)?;
      }
      frame = frame
        .union(
          added
            .select(vec![column("from_id"), column("to_id"), column("from_scope"), column("to_scope")])
            .map_err(internal)?,
        )
        .map_err(internal)?;
    }
    scope_frames.push(frame);
  }
  let mut iter = scope_frames.into_iter();
  let Some(first) = iter.next() else {
    return snapshot.ctx.read_table(store.empty.clone()).map_err(internal);
  };
  let mut acc = first;
  let mut multi = false;
  for next in iter {
    multi = true;
    acc = acc.union(next).map_err(internal)?;
  }
  if multi {
    acc.distinct().map_err(internal)
  } else {
    Ok(acc)
  }
}

/// The column kinds a type's reads carry: its stored columns and the derived columns the query asked for.
pub fn kinds_of(snapshot: &Snapshot, owner: &Ctx, kind: &str) -> Result<HashMap<String, Kind>, Failure> {
  let mut kinds = snapshot.kinds.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?.clone();
  for spec in owner.derived.get(kind).into_iter().flatten() { kinds.insert(spec.column.clone(), spec.kind); }
  Ok(kinds)
}

/// Returns the single active `(scope, OwnerTypeStore)` if at most one authorized scope holds rows of `kind`.
/// Returns `Ok(None)` if 0 scopes hold rows, `Ok(Some((scope, store)))` if 1 scope holds rows, or `Err(())` if >=2 scopes hold rows.
fn single_active_owner_store<'a>(snapshot: &'a Snapshot, owner: &'a Ctx, kind: &str) -> Result<Option<(&'a str, &'a OwnerTypeStore)>, ()> {
  let Some(type_store) = snapshot.types.get(kind) else { return Ok(None) };
  let mut active: Option<(&'a str, &'a OwnerTypeStore)> = None;
  for scope in owner.scopes_for(kind) {
    if let Some(s) = type_store.owners.get(scope) {
      if let Some((prev_scope, _)) = active {
        if prev_scope == scope.as_str() {
          continue;
        }
        return Err(());
      }
      active = Some((scope.as_str(), s));
    }
  }
  Ok(active)
}

/// Evaluates one direct positive spatial predicate (`WithinBBox`, `WithinDistanceMeters`, `WithinPolygon`)
/// against a single-scope `OwnerTypeStore` using the STR R-tree's native `(f64, f64)` coordinates and
/// `(batch_idx, row_idx)` direct Arrow `take_record_batch`, including on-the-fly merging of uncompacted delta rows.
///
/// Returns:
/// - `Ok(Some((scope, batches)))` when accelerated directly (exact spatial matches only, zero DataFusion scan!),
/// - `Ok(None)` when falling back to DataFusion UDF evaluation (multi-scope, scenario overlay, mixed CRS with pre-filter, etc.),
/// - `Err(Failure)` on invalid column kind or exact cross-CRS error (409 Conflict).
fn try_direct_spatial_take(
  snapshot: &Snapshot,
  owner: &Ctx,
  kind: &str,
  sp: &Predicate,
  all_kinds: &HashMap<String, Kind>,
  has_pre_filter: bool,
) -> Result<Option<(String, Vec<RecordBatch>)>, Failure> {
  let (col_name, q_crs) = match sp {
    Predicate::WithinBBox { column, crs, .. }
    | Predicate::WithinDistanceMeters { column, crs, .. }
    | Predicate::WithinPolygon { column, crs, .. } => (column.as_str(), crs.as_str()),
    _ => return Ok(None),
  };
  if all_kinds.get(col_name) != Some(&Kind::Geopoint) {
    return Err(invalid(format!("{col_name} is not a geopoint")));
  }
  if owner.scenario_overlays_type(kind) {
    return Ok(None);
  }
  let (scope_name, owner_store) = match single_active_owner_store(snapshot, owner, kind) {
    Ok(Some(pair)) => pair,
    Ok(None) => return Ok(Some((String::new(), Vec::new()))),
    Err(()) => return Ok(None),
  };

  let Some(tree) = owner_store.spatial.get(col_name) else {
    // Owner store has no spatial tree (e.g. empty or column absent).
    if owner_store.base_rows == 0 && owner_store.changed.is_empty() {
      return Ok(Some((scope_name.to_string(), Vec::new())));
    }
    return Ok(None);
  };

  // CRS safety: if base contains any point with a different CRS, fall back to the UDF path
  // (which enforces non-spatial short-circuiting and exact deleted-row handling).
  if !tree.all_match_crs(q_crs) {
    return Ok(None);
  }

  // Evaluate live uncompacted delta rows when `base_rows > 0 && !changed.is_empty()`.
  let mut delta_taken: Option<RecordBatch> = None;
  if owner_store.base_rows > 0
    && !owner_store.changed.is_empty()
    && let Some(live_batch) = &owner_store.overlay_live
    && live_batch.num_rows() > 0
  {
    let schema = live_batch.schema();
    if let Ok(col_idx) = schema.index_of(col_name) {
      let geo_col = live_batch.column(col_idx).as_ref();
      let mut hit_rows: Vec<u32> = Vec::new();
      for row in 0..live_batch.num_rows() {
        let Some(raw) = str_at(geo_col, row)? else { continue };
        let Some((p_crs, lat, lng)) = decode_geopoint(raw) else { continue };
        if p_crs != q_crs {
          if has_pre_filter {
            // An excluded delta row must never trigger a cross-CRS error.
            return Ok(None);
          }
          return Err(internal(format!("CROSS_CRS: stored {p_crs} vs query {q_crs}")));
        }
        let matched = match sp {
          Predicate::WithinBBox { min_lat, min_lng, max_lat, max_lng, .. } => {
            check_bbox(p_crs, lat, lng, q_crs, *min_lat, *min_lng, *max_lat, *max_lng)
          }
          Predicate::WithinDistanceMeters { lat: q_lat, lng: q_lng, meters, .. } => {
            check_distance(p_crs, lat, lng, q_crs, *q_lat, *q_lng, *meters)
          }
          Predicate::WithinPolygon { polygon, .. } => check_polygon(p_crs, lat, lng, q_crs, polygon),
          _ => unreachable!(),
        }
        .map_err(internal)?;
        if matched {
          hit_rows.push(row as u32);
        }
      }
      if !hit_rows.is_empty() {
        let indices = UInt32Array::from(hit_rows);
        delta_taken = Some(take_record_batch(live_batch, &indices).map_err(internal)?);
      }
    }
  }

  // Evaluate exact spatial predicate directly on R-tree native `(f64, f64)` leaves!
  // When `base_rows == 0`, `tree` indexes `overlay_live` directly so nothing is skipped.
  let has_base_delta = owner_store.base_rows > 0 && !owner_store.changed.is_empty();
  let locs = match sp {
    Predicate::WithinBBox { min_lat, min_lng, max_lat, max_lng, .. } => {
      if has_base_delta {
        tree.query_bbox_locs(q_crs, *min_lat, *min_lng, *max_lat, *max_lng, |id| owner_store.changed.contains_key(id))
      } else {
        tree.query_bbox_locs(q_crs, *min_lat, *min_lng, *max_lat, *max_lng, |_| false)
      }
    }
    Predicate::WithinDistanceMeters { lat, lng, meters, .. } => {
      if has_base_delta {
        tree.query_distance_locs(q_crs, *lat, *lng, *meters, |id| owner_store.changed.contains_key(id))
      } else {
        tree.query_distance_locs(q_crs, *lat, *lng, *meters, |_| false)
      }
    }
    Predicate::WithinPolygon { polygon, .. } => {
      if has_base_delta {
        tree.query_polygon_locs(q_crs, polygon, |id| owner_store.changed.contains_key(id))
      } else {
        tree.query_polygon_locs(q_crs, polygon, |_| false)
      }
    }
    _ => unreachable!(),
  }
  .map_err(internal)?;

  let mut batches = owner_store.take_indexed_locs(locs)?;
  if let Some(db) = delta_taken
    && db.num_rows() > 0
  {
    batches.push(db);
  }
  Ok(Some((scope_name.to_string(), batches)))
}

/// Applies `owner.rows`, `owner.parent_filters`, `owner.derived`, and any remaining non-spatial / spatial filters
/// to a pre-narrowed `DataFrame` (used after direct R-tree take).
async fn apply_post_spatial_pipeline(
  snapshot: &Snapshot,
  owner: &Ctx,
  kind: &str,
  mut frame: DataFrame,
  non_spatial: &[&Predicate],
  remaining_spatial: &[&Predicate],
  all_kinds: &HashMap<String, Kind>,
) -> Result<DataFrame, Failure> {
  let stored_kinds = snapshot.kinds.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
  if let Some(rows) = owner.rows.get(kind) {
    frame = frame.filter(predicate(rows, stored_kinds)?).map_err(internal)?;
  }
  if let Some(pf) = owner.parent_filters.get(kind) {
    let mut parents = base(snapshot, owner, &pf.parent_type).await?;
    if let Some(p_pred) = &pf.parent_predicate {
      let p_kinds = snapshot
        .kinds
        .get(&pf.parent_type)
        .ok_or_else(|| invalid(format!("Type {} is not loaded", pf.parent_type)))?;
      parents = parents.filter(predicate(p_pred, p_kinds)?).map_err(internal)?;
    }
    let parent_ids = parents.select(vec![column("$id").alias("$pid")]).map_err(internal)?;
    frame = frame
      .join_on(parent_ids, JoinType::LeftSemi, [column(&pf.key_column).eq(column("$pid"))])
      .map_err(internal)?;
  }
  for (i, spec) in owner.derived.get(kind).into_iter().flatten().enumerate() {
    let key = format!("$d{i}");
    let values = derived_column(snapshot, owner, kind, &spec.column)
      .await?
      .select(vec![column("$did").alias(key.clone()), column("$value").alias(spec.column.clone())])
      .map_err(internal)?;
    frame = frame.join(values, JoinType::Left, &["$id"], &[key.as_str()], None).map_err(internal)?;
  }
  for ns in non_spatial {
    frame = frame.filter(predicate(ns, all_kinds)?).map_err(internal)?;
  }
  if (!non_spatial.is_empty() || owner.rows.contains_key(kind) || owner.parent_filters.contains_key(kind))
    && !remaining_spatial.is_empty()
  {
    let schema = frame.schema().as_arrow().clone();
    let batches = frame.collect().await.map_err(internal)?;
    let filtered = batches.into_iter().filter(|b| b.num_rows() > 0).collect::<Vec<_>>();
    let table = table_of(Arc::new(schema), filtered)?;
    frame = snapshot.ctx.read_table(table).map_err(internal)?;
  }
  for sp in remaining_spatial {
    frame = frame.filter(predicate(sp, all_kinds)?).map_err(internal)?;
  }
  Ok(frame)
}

/// Evaluates one direct positive full-text predicate (`FullText`, `Phrase`, `Prefix`) against a clean
/// single-scope `OwnerTypeStore` (no uncompacted delta, no Scenario overlay) using its per-column pure-Rust
/// inverted index and direct Arrow `take_record_batch` on `(batch_idx, row_idx)`.
fn try_direct_fulltext_take(
  snapshot: &Snapshot,
  owner: &Ctx,
  kind: &str,
  ft: &Predicate,
  all_kinds: &HashMap<String, Kind>,
) -> Result<Option<(String, Vec<RecordBatch>)>, Failure> {
  let col_name = match ft {
    Predicate::FullText { column, r#match, .. } => {
      let _ = fulltext_match_all(r#match.as_deref())?;
      column.as_str()
    }
    Predicate::Phrase { column, .. } | Predicate::Prefix { column, .. } => column.as_str(),
    _ => return Ok(None),
  };
  if all_kinds.get(col_name) != Some(&Kind::String) {
    return Err(invalid(format!("{col_name} is not a string")));
  }
  // Derived string columns are not in the stored-column inverted index; let DataFusion evaluate them after enrichment.
  if snapshot.kinds.get(kind).and_then(|k| k.get(col_name)) != Some(&Kind::String) {
    return Ok(None);
  }
  if owner.scenario_overlays_type(kind) {
    return Ok(None);
  }
  let (scope_name, owner_store) = match single_active_owner_store(snapshot, owner, kind) {
    Ok(Some(pair)) => pair,
    Ok(None) => return Ok(Some((String::new(), Vec::new()))),
    Err(()) => return Ok(None),
  };
  // Any uncompacted delta falls back to scalar UDF evaluation over merged live rows so edits/deletes never serve stale postings.
  if !owner_store.changed.is_empty() {
    return Ok(None);
  }
  if owner_store.base_rows == 0 {
    return Ok(Some((scope_name.to_string(), Vec::new())));
  }
  let Some(col_idx) = owner_store.fulltext.column(col_name) else {
    return Ok(None);
  };
  let raw_locs = match ft {
    Predicate::FullText { value, r#match, .. } => {
      let match_all = fulltext_match_all(r#match.as_deref())?;
      col_idx.match_full_text(value, match_all)
    }
    Predicate::Phrase { value, .. } => col_idx.match_phrase(value),
    Predicate::Prefix { value, .. } => col_idx.match_prefix(value),
    _ => unreachable!(),
  };
  let locs: Vec<RowLoc> = raw_locs
    .into_iter()
    .map(|(batch_idx, row_idx)| RowLoc { batch_idx, row_idx })
    .collect();
  let batches = owner_store.take_indexed_locs(locs)?;
  Ok(Some((scope_name.to_string(), batches)))
}

fn find_direct_fulltext_take(
  snapshot: &Snapshot,
  owner: &Ctx,
  kind: &str,
  non_spatial: &[&Predicate],
  all_kinds: &HashMap<String, Kind>,
) -> Result<Option<(usize, String, Vec<RecordBatch>)>, Failure> {
  for (i, pred) in non_spatial.iter().enumerate() {
    if !is_direct_fulltext(pred) {
      continue;
    }
    if let Some((scope_name, batches)) = try_direct_fulltext_take(snapshot, owner, kind, pred, all_kinds)? {
      return Ok(Some((i, scope_name, batches)));
    }
  }
  Ok(None)
}

/// The readable rows of a type with its derived columns, under an optional filter.
/// Accelerates spatial predicates with direct STR R-tree `(batch_idx, row_idx)` take and
/// full-text predicates with direct inverted-index `(batch_idx, row_idx)` take while preserving
/// exact cross-CRS short-circuit, delta, multi-scope, and Scenario overlay semantics.
pub async fn objects(snapshot: &Snapshot, owner: &Ctx, kind: &str, filter: Option<&Predicate>) -> Result<DataFrame, Failure> {
  if let Some(p) = filter {
    let all_kinds = kinds_of(snapshot, owner, kind)?;
    let (non_spatial, spatial) = split_spatial_conjuncts(p);
    if !spatial.is_empty() {
      let has_pre_filter =
        !non_spatial.is_empty() || owner.rows.contains_key(kind) || owner.parent_filters.contains_key(kind);
      if let Some((sp_idx, scope_name, batches)) = find_direct_spatial_take(snapshot, owner, kind, &spatial, &all_kinds, has_pre_filter)? {
        let type_store = snapshot.types.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
        let remaining_spatial: Vec<&Predicate> = spatial
          .iter()
          .enumerate()
          .filter_map(|(i, &sp)| (i != sp_idx).then_some(sp))
          .collect();
        let table = table_of(type_store.schema.clone(), batches)?;
        let frame = snapshot
          .ctx
          .read_table(table)
          .map_err(internal)?
          .with_column("$scope", lit(scope_name))
          .map_err(internal)?;
        return apply_post_spatial_pipeline(snapshot, owner, kind, frame, &non_spatial, &remaining_spatial, &all_kinds)
          .await;
      }
    }
    if let Some((ft_idx, scope_name, batches)) = find_direct_fulltext_take(snapshot, owner, kind, &non_spatial, &all_kinds)? {
      let type_store = snapshot.types.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
      let remaining_non_spatial: Vec<&Predicate> = non_spatial
        .iter()
        .enumerate()
        .filter_map(|(i, &ns)| (i != ft_idx).then_some(ns))
        .collect();
      let table = table_of(type_store.schema.clone(), batches)?;
      let frame = snapshot
        .ctx
        .read_table(table)
        .map_err(internal)?
        .with_column("$scope", lit(scope_name))
        .map_err(internal)?;
      return apply_post_spatial_pipeline(snapshot, owner, kind, frame, &remaining_non_spatial, &spatial, &all_kinds)
        .await;
    }
  }
  objects_fallback(snapshot, owner, kind, filter).await
}

/// Materializes the readable rows of `kind` under `filter` into non-empty `RecordBatch`es ONCE,
/// optionally pushing down `projected_cols` into DataFusion so wide unused columns (like `__raw_json`) are never copied.
/// Returns `(batches, default_scope)` where `default_scope` is populated on zero-copy single-owner fast paths whose batches omit `$scope`.
async fn objects_batches(
  snapshot: &Snapshot,
  owner: &Ctx,
  kind: &str,
  filter: Option<&Predicate>,
  projected_cols: Option<&[String]>,
  maximum: Option<usize>,
) -> Result<(Arc<Vec<RecordBatch>>, Option<String>), Failure> {
  if let Some(p) = filter {
    let all_kinds = kinds_of(snapshot, owner, kind)?;
    let (non_spatial, spatial) = split_spatial_conjuncts(p);
    if !spatial.is_empty() {
      let has_pre_filter =
        !non_spatial.is_empty() || owner.rows.contains_key(kind) || owner.parent_filters.contains_key(kind);
      if let Some((sp_idx, scope_name, batches)) = find_direct_spatial_take(snapshot, owner, kind, &spatial, &all_kinds, has_pre_filter)? {
        let remaining_spatial: Vec<&Predicate> = spatial
          .iter()
          .enumerate()
          .filter_map(|(i, &sp)| (i != sp_idx).then_some(sp))
          .collect();
        if non_spatial.is_empty()
          && remaining_spatial.is_empty()
          && !owner.rows.contains_key(kind)
          && !owner.parent_filters.contains_key(kind)
          && !owner.derived.contains_key(kind)
        {
          // Pure R-tree direct materialization: zero DataFusion planning or execution!
          check_batch_size(&batches, maximum, COMPLETE_SET_OVERFLOW)?;
          return Ok((Arc::new(batches), Some(scope_name)));
        }
        let type_store = snapshot.types.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
        let table = table_of(type_store.schema.clone(), batches)?;
        let frame = snapshot
          .ctx
          .read_table(table)
          .map_err(internal)?
          .with_column("$scope", lit(scope_name.clone()))
          .map_err(internal)?;
        let mut finished = apply_post_spatial_pipeline(
          snapshot,
          owner,
          kind,
          frame,
          &non_spatial,
          &remaining_spatial,
          &all_kinds,
        )
        .await?;
        if let Some(cols) = projected_cols {
          let exprs: Vec<Expr> = cols.iter().map(|c| column(c)).collect();
          finished = finished.select(exprs).map_err(internal)?;
        }
        let collected = collect_bounded(finished, maximum, COMPLETE_SET_OVERFLOW).await?;
        return Ok((Arc::new(collected), Some(scope_name)));
      }
    }
    if let Some((ft_idx, scope_name, batches)) = find_direct_fulltext_take(snapshot, owner, kind, &non_spatial, &all_kinds)? {
      let remaining_non_spatial: Vec<&Predicate> = non_spatial
        .iter()
        .enumerate()
        .filter_map(|(i, &ns)| (i != ft_idx).then_some(ns))
        .collect();
      if remaining_non_spatial.is_empty()
        && spatial.is_empty()
        && !owner.rows.contains_key(kind)
        && !owner.parent_filters.contains_key(kind)
        && !owner.derived.contains_key(kind)
      {
        // Pure inverted-index direct materialization: zero DataFusion planning or execution!
        check_batch_size(&batches, maximum, COMPLETE_SET_OVERFLOW)?;
        return Ok((Arc::new(batches), Some(scope_name)));
      }
      let type_store = snapshot.types.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
      let table = table_of(type_store.schema.clone(), batches)?;
      let frame = snapshot
        .ctx
        .read_table(table)
        .map_err(internal)?
        .with_column("$scope", lit(scope_name.clone()))
        .map_err(internal)?;
      let mut finished = apply_post_spatial_pipeline(
        snapshot,
        owner,
        kind,
        frame,
        &remaining_non_spatial,
        &spatial,
        &all_kinds,
      )
      .await?;
      if let Some(cols) = projected_cols {
        let exprs: Vec<Expr> = cols.iter().map(|c| column(c)).collect();
        finished = finished.select(exprs).map_err(internal)?;
      }
      let collected = collect_bounded(finished, maximum, COMPLETE_SET_OVERFLOW).await?;
      return Ok((Arc::new(collected), Some(scope_name)));
    }
  } else if !owner.rows.contains_key(kind)
    && !owner.parent_filters.contains_key(kind)
    && !owner.derived.contains_key(kind)
    && !owner.scenario_overlays_type(kind)
    && let Ok(opt_store) = single_active_owner_store(snapshot, owner, kind)
  {
    match opt_store {
      None => return Ok((Arc::new(Vec::new()), Some(String::new()))),
      Some((scope_name, store)) if store.changed.is_empty() => {
        // Unfiltered clean single-scope scan: zero-copy Arc clone of base batches!
        check_batch_size(&store.base_batches, maximum, COMPLETE_SET_OVERFLOW)?;
        return Ok((store.base_batches.clone(), Some(scope_name.to_string())));
      }
      _ => {}
    }
  }
  let mut frame = objects_fallback(snapshot, owner, kind, filter).await?;
  if let Some(cols) = projected_cols {
    let exprs: Vec<Expr> = cols.iter().map(|c| column(c)).collect();
    frame = frame.select(exprs).map_err(internal)?;
  }
  let collected = collect_bounded(frame, maximum, COMPLETE_SET_OVERFLOW).await?;
  Ok((Arc::new(collected), None))
}

fn check_batch_size(batches: &[RecordBatch], maximum: Option<usize>, reason: &str) -> Result<(), Failure> {
  if maximum.is_some_and(|limit| batches.iter().map(RecordBatch::num_rows).sum::<usize>() > limit) {
    return Err(fallback(reason));
  }
  Ok(())
}

/// One extra row proves overflow after visibility and matching. No truncated frame can escape.
async fn collect_bounded(frame: DataFrame, maximum: Option<usize>, reason: &str) -> Result<Vec<RecordBatch>, Failure> {
  let frame = match maximum {
    Some(limit) => frame.limit(0, Some(limit.saturating_add(1))).map_err(internal)?,
    None => frame,
  };
  let mut batches = frame.collect().await.map_err(internal)?;
  check_batch_size(&batches, maximum, reason)?;
  batches.retain(|b| b.num_rows() > 0);
  Ok(batches)
}

async fn check_scan_candidates(snapshot: &Snapshot, owner: &Ctx, kind: &str) -> Result<(), Failure> {
  let candidates = base(snapshot, owner, kind).await?.select(vec![column("$id")]).map_err(internal)?;
  collect_bounded(candidates, Some(COMPLETE_SET_LIMIT), CANDIDATE_OVERFLOW).await?;
  Ok(())
}

fn find_direct_spatial_take(
  snapshot: &Snapshot,
  owner: &Ctx,
  kind: &str,
  spatial: &[&Predicate],
  all_kinds: &HashMap<String, Kind>,
  has_pre_filter: bool,
) -> Result<Option<(usize, String, Vec<RecordBatch>)>, Failure> {
  for (i, sp) in spatial.iter().enumerate() {
    if let Some((scope_name, batches)) = try_direct_spatial_take(snapshot, owner, kind, sp, all_kinds, has_pre_filter)? {
      return Ok(Some((i, scope_name, batches)));
    }
  }
  Ok(None)
}

async fn objects_fallback(
  snapshot: &Snapshot,
  owner: &Ctx,
  kind: &str,
  filter: Option<&Predicate>,
) -> Result<DataFrame, Failure> {
  let mut frame = base(snapshot, owner, kind).await?;
  for (i, spec) in owner.derived.get(kind).into_iter().flatten().enumerate() {
    let key = format!("$d{i}");
    let values = derived_column(snapshot, owner, kind, &spec.column)
      .await?
      .select(vec![column("$did").alias(key.clone()), column("$value").alias(spec.column.clone())])
      .map_err(internal)?;
    frame = frame.join(values, JoinType::Left, &["$id"], &[key.as_str()], None).map_err(internal)?;
  }
  if let Some(p) = filter {
    let all_kinds = kinds_of(snapshot, owner, kind)?;
    let (non_spatial, spatial) = split_spatial_conjuncts(p);
    // 1. Apply non-spatial filters first so excluded rows never trigger cross-CRS UDF errors.
    for ns in &non_spatial {
      frame = frame.filter(predicate(ns, &all_kinds)?).map_err(internal)?;
    }
    // 2. If non-spatial filters exist alongside spatial predicates, materialize intermediate rows
    //    so DataFusion cannot push spatial UDFs below non-spatial filters.
    if !non_spatial.is_empty() && !spatial.is_empty() {
      let schema = frame.schema().as_arrow().clone();
      let batches = frame.collect().await.map_err(internal)?;
      let filtered = batches.into_iter().filter(|b| b.num_rows() > 0).collect::<Vec<_>>();
      let table = table_of(Arc::new(schema), filtered)?;
      frame = snapshot.ctx.read_table(table).map_err(internal)?;
    }
    // 3. Apply remaining spatial UDF predicates.
    for sp in &spatial {
      frame = frame.filter(predicate(sp, &all_kinds)?).map_err(internal)?;
    }
  }
  Ok(frame)
}

fn as_refs(frame: DataFrame, kind: &str) -> Result<DataFrame, Failure> {
  frame
    .select(vec![
      lit(kind.to_string()).alias("$type"),
      column("$id"),
      column("$key"),
      column("$scope"),
    ])
    .map_err(internal)
}

fn distinct_union(ctx: &SessionContext, frames: Vec<DataFrame>) -> Result<DataFrame, Failure> {
  let mut iter = frames.into_iter();
  let Some(first) = iter.next() else { return refs_frame(ctx, &[]) };
  iter.try_fold(first, |acc, next| acc.union(next)).map_err(internal)?.distinct().map_err(internal)
}

/// Per-scope cardinality estimates order work; authorization, membership and read evidence are evaluated for every operand.
fn estimated_rows(snapshot: &Snapshot, ctx: &Ctx, node: &SetNode) -> usize {
  let population = |kind: &str| {
    let Some(t) = snapshot.types.get(kind) else { return 0 };
    ctx
      .scopes_for(kind)
      .iter()
      .filter_map(|s| t.owners.get(s))
      .map(|o| o.base_rows.saturating_add(o.changed.len()))
      .fold(0, usize::saturating_add)
  };
  match node {
    SetNode::Empty => 0,
    SetNode::Refs { refs, .. } => refs.len(),
    SetNode::Scan { r#type, filter, .. } => match filter {
      Some(Predicate::Const { value: false }) => 0,
      Some(Predicate::Eq { column, .. }) if column == "$id" => 1,
      Some(Predicate::In { column, values }) if column == "$id" => values.len(),
      _ => population(r#type),
    },
    SetNode::Union { sets } => sets.iter().map(|s| estimated_rows(snapshot, ctx, s)).fold(0, usize::saturating_add),
    SetNode::Intersect { sets } => sets.iter().map(|s| estimated_rows(snapshot, ctx, s)).min().unwrap_or(0),
    SetNode::Except { left, .. } => estimated_rows(snapshot, ctx, left),
    SetNode::Traverse { set, steps } | SetNode::BoundedTraverse { set, steps, .. } => {
      steps.iter().fold(estimated_rows(snapshot, ctx, set), |current, step| {
        step
          .iter()
          .map(|m| {
            let link_edges = snapshot
              .edges
              .get(&m.link)
              .map_or(0, |link| {
                ctx
                  .scopes
                  .iter()
                  .filter_map(|s| link.owners.get(s))
                  .map(|o| o.base_rows.saturating_add(o.changed.len()))
                  .fold(0, usize::saturating_add)
              });
            current.saturating_mul(link_edges).div_ceil(population(&m.source).max(1)).min(population(&m.target))
          })
          .fold(0, usize::saturating_add)
      })
    }
  }
}

/// Consume visible target batches only up to the first excess distinct identity. Never return a truncated complete set.
async fn bounded_frontier(ctx: &SessionContext, frames: Vec<DataFrame>, limit: usize, reason: &str) -> Result<DataFrame, Failure> {
  let mut seen: HashMap<(String, String), String> = HashMap::new();
  for frame in frames {
    let frame = frame
      .select(vec![
        cast(column("$type"), DataType::Utf8),
        cast(column("$id"), DataType::Utf8),
        cast(column("$scope"), DataType::Utf8),
      ])
      .map_err(internal)?;
    let mut stream = frame.execute_stream().await.map_err(internal)?;
    while let Some(batch) = stream.try_next().await.map_err(internal)? {
      let types = batch.column(0).as_ref();
      let ids = batch.column(1).as_ref();
      let scopes = batch.column(2).as_ref();
      for row in 0..batch.num_rows() {
        let key = (req_str_at(types, row)?.to_owned(), req_str_at(ids, row)?.to_owned());
        seen.entry(key).or_insert_with(|| req_str_at(scopes, row).unwrap_or("").to_owned());
        if seen.len() > limit { return Err(fallback(reason)); }
      }
    }
  }
  let items: Vec<(String, String, String)> = seen.into_iter().map(|((t, id), s)| (t, id, s)).collect();
  refs_frame(ctx, &items)
}

/// Evaluates a set node and records the rows the reference reads for it.
fn set_frame<'a>(snapshot: &'a Snapshot, owner: &'a Ctx, node: &'a SetNode, bounds: Option<SetBounds>) -> BoxFuture<'a, Result<DataFrame, Failure>> {
  Box::pin(async move {
    let ctx = &snapshot.ctx;
    let complete = matches!(bounds, Some(SetBounds::Complete));
    let child_bounds = bounds.filter(|_| complete);
    let maximum = complete.then_some(COMPLETE_SET_LIMIT);
    match node {
      SetNode::Empty => refs_frame(ctx, &[]),
      SetNode::Scan { r#type, filter, candidates } => {
        if complete && *candidates { check_scan_candidates(snapshot, owner, r#type).await?; }
        let (matched, default_scope) = objects_batches(snapshot, owner, r#type, filter.as_ref(), None, maximum).await?;
        if *candidates {
          owner.read_full_base(r#type, true);
        } else {
          owner.read_materialized(r#type, matched.clone(), true);
        }
        refs_frame_from_batches(ctx, r#type, &matched, default_scope.as_deref())
      }
      SetNode::Refs { refs, enrich } => {
        // Only references to existing objects of loaded types remain.
        let mut by_type: HashMap<&str, Vec<String>> = HashMap::new();
        for r in refs {
          if snapshot.kinds.contains_key(&r.r#type) {
            by_type.entry(&r.r#type).or_default().push(r.id.clone());
          }
        }
        let mut frames = Vec::new();
        for (kind, items) in by_type {
          let mut id_b = StringBuilder::with_capacity(items.len(), items.iter().map(String::len).sum());
          for id in &items { id_b.append_value(id); }
          let (wanted_tbl, _) = strings_table(strings_schema(&["wanted"]), vec![id_b])?;
          let wanted = ctx.read_table(wanted_tbl).map_err(internal)?;
          let existing = objects(snapshot, owner, kind, None)
            .await?
            .join(wanted, JoinType::LeftSemi, &["$id"], &["wanted"], None)
            .map_err(internal)?;
          let existing_batches: Arc<Vec<RecordBatch>> = Arc::new(
            existing
              .collect()
              .await
              .map_err(internal)?
              .into_iter()
              .filter(|b| b.num_rows() > 0)
              .collect(),
          );
          owner.read_materialized(kind, existing_batches.clone(), *enrich);
          frames.push(refs_frame_from_batches(ctx, kind, &existing_batches, None)?);
        }
        distinct_union(ctx, frames)
      }
      SetNode::Union { sets } => {
        let mut frames = Vec::new();
        for s in sets { frames.push(set_frame(snapshot, owner, s, child_bounds).await?); }
        match maximum {
          Some(limit) => bounded_frontier(ctx, frames, limit, COMPLETE_SET_OVERFLOW).await,
          None => distinct_union(ctx, frames),
        }
      }
      SetNode::Intersect { sets } => {
        let mut operands: Vec<_> = sets.iter().collect();
        operands.sort_by_cached_key(|s| estimated_rows(snapshot, owner, s));
        let mut iter = operands.into_iter();
        let first = iter.next().ok_or_else(|| invalid("Empty intersection"))?;
        let mut frame = set_frame(snapshot, owner, first, child_bounds).await?;
        for other in iter {
          frame = frame
            .join(set_frame(snapshot, owner, other, child_bounds).await?, JoinType::LeftSemi, &["$key"], &["$key"], None)
            .map_err(internal)?;
        }
        Ok(frame)
      }
      SetNode::Except { left, right } => {
        let left_small = estimated_rows(snapshot, owner, left) <= estimated_rows(snapshot, owner, right);
        if left_small {
          set_frame(snapshot, owner, left, child_bounds)
            .await?
            .except(set_frame(snapshot, owner, right, child_bounds).await?)
            .map_err(internal)?
            .distinct()
            .map_err(internal)
        } else {
          let exclusions = set_frame(snapshot, owner, right, child_bounds).await?;
          exclusions
            .join(set_frame(snapshot, owner, left, child_bounds).await?, JoinType::RightAnti, &["$key"], &["$key"], None)
            .map_err(internal)
        }
      }
      SetNode::Traverse { set, steps } | SetNode::BoundedTraverse { set, steps, .. } => {
        let mut current = set_frame(snapshot, owner, set, child_bounds).await?;
        for (index, step) in steps.iter().enumerate() {
          let frontier = match node {
            SetNode::BoundedTraverse { limit, .. } => Some((*limit, FRONTIER_OVERFLOW)),
            _ if complete || matches!(bounds, Some(SetBounds::StoredPage)) && index + 1 == steps.len() =>
              Some((COMPLETE_SET_LIMIT, COMPLETE_SET_OVERFLOW)),
            _ => None,
          };
          let mut frames = Vec::new();
          for m in step {
            if !snapshot.links.contains(&m.link) { return Err(invalid(format!("Link {} is not loaded", m.link))); }
            let sources = current
              .clone()
              .filter(column("$type").eq(lit(m.source.clone())))
              .map_err(internal)?
              .select(vec![
                column("$id").alias("source"),
                column("$scope").alias("source_scope"),
              ])
              .map_err(internal)?;
            let (from, from_scope, to, to_scope) = if m.forward {
              ("from_id", "from_scope", "to_id", "to_scope")
            } else {
              ("to_id", "to_scope", "from_id", "from_scope")
            };
            let link_edges = edges(snapshot, owner, &m.link)?
              .join(sources, JoinType::LeftSemi, &[from, from_scope], &["source", "source_scope"], None)
              .map_err(internal)?
              .select(vec![
                column(to).alias("target"),
                column(to_scope).alias("target_scope"),
              ])
              .map_err(internal)?;
            let reached = objects(snapshot, owner, &m.target, None)
              .await?
              .join(link_edges, JoinType::LeftSemi, &["$id", "$scope"], &["target", "target_scope"], None)
              .map_err(internal)?;
            if m.candidates {
              let reached_batches = Arc::new(collect_bounded(reached, maximum, CANDIDATE_OVERFLOW).await?);
              owner.read_materialized(&m.target, reached_batches.clone(), true);
              let targets_frame = if let Some(p) = &m.filter {
                if reached_batches.is_empty() {
                  refs_frame(ctx, &[])?
                } else {
                  let schema = reached_batches[0].schema();
                  let tbl = table_of(schema, reached_batches.as_ref().clone())?;
                  let filtered = ctx
                    .read_table(tbl)
                    .map_err(internal)?
                    .filter(predicate(p, &kinds_of(snapshot, owner, &m.target)?)?)
                    .map_err(internal)?;
                  as_refs(filtered, &m.target)?
                }
              } else {
                refs_frame_from_batches(ctx, &m.target, &reached_batches, None)?
              };
              frames.push(targets_frame);
            } else {
              let targets = match &m.filter {
                Some(p) => reached.filter(predicate(p, &kinds_of(snapshot, owner, &m.target)?)?).map_err(internal)?,
                None => reached,
              };
              // Materialize target rows once so `read_stats` never re-executes the traversal join.
              let (max, reason) = frontier.map_or((None, COMPLETE_SET_OVERFLOW), |(limit, reason)| (Some(limit), reason));
              let target_batches = Arc::new(collect_bounded(targets, max, reason).await?);
              owner.read_materialized(&m.target, target_batches.clone(), true);
              frames.push(refs_frame_from_batches(ctx, &m.target, &target_batches, None)?);
            }
          }
          current = match frontier {
            Some((limit, reason)) => bounded_frontier(ctx, frames, limit, reason).await?,
            None => distinct_union(ctx, frames)?,
          };
        }
        Ok(current)
      }
    }
  })
}

/// Converts a `ReadSource` into an `$id`-only `DataFrame` (only used when combining multiple heterogeneous reads).
pub(crate) async fn read_source_to_ids(snapshot: &Snapshot, owner: &Ctx, kind: &str, src: ReadSource) -> Result<DataFrame, Failure> {
  match src {
    ReadSource::Ids(df) => Ok(df),
    ReadSource::FullBase => base(snapshot, owner, kind).await?.select(vec![column("$id")]).map_err(internal),
    ReadSource::Materialized(batches) => {
      let mut builder = StringBuilder::new();
      for batch in batches.iter() {
        let n = batch.num_rows();
        if n == 0 { continue; }
        let id_idx = batch.schema().index_of("$id").map_err(internal)?;
        let id_col = batch.column(id_idx).as_ref();
        for row in 0..n {
          builder.append_value(req_str_at(id_col, row)?);
        }
      }
      let (tbl, _) = strings_table(strings_schema(&["$id"]), vec![builder])?;
      snapshot.ctx.read_table(tbl).map_err(internal)
    }
  }
}

struct BatchReadStats {
  total: usize,
  max_rank: Option<i64>,
  compartments: BTreeSet<String>,
  tracked_ids: Vec<String>,
  over_limit: bool,
  markings_set: BTreeSet<String>,
  observed_plain: BTreeSet<String>,
}

/// Pure-Rust single-pass scan of materialized Arrow batches for `read_stats`, avoiding DataFusion re-execution.
fn scan_batches_read_stats(
  batches: &[RecordBatch],
  classified: bool,
  track: bool,
  markings_col_name: Option<&str>,
  plain_classified: &HashSet<&str>,
) -> Result<BatchReadStats, Failure> {
  let mut total = 0usize;
  let mut max_rank: Option<i64> = None;
  let mut compartments = BTreeSet::new();
  let mut tracked_ids = Vec::new();
  let mut over_limit = false;
  let mut markings_set = BTreeSet::new();
  let mut observed_plain = BTreeSet::new();

  for batch in batches {
    let n = batch.num_rows();
    if n == 0 { continue; }
    total += n;
    let schema = batch.schema();
    if classified {
      if let Ok(r_idx) = schema.index_of("$rank") {
        let arr = batch.column(r_idx).as_ref();
        if arr.data_type() == &DataType::Int64 {
          let prim = arr.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
          if prim.null_count() == 0 {
            for &v in prim.values() {
              max_rank = Some(max_rank.map_or(v, |m| m.max(v)));
            }
          } else {
            for row in 0..n {
              if !prim.is_null(row) {
                let v = prim.value(row);
                max_rank = Some(max_rank.map_or(v, |m| m.max(v)));
              }
            }
          }
        } else {
          for row in 0..n {
            if let Some(v) = i64_at(arr, row)? {
              max_rank = Some(max_rank.map_or(v, |m| m.max(v)));
            }
          }
        }
      }
      if let Ok(c_idx) = schema.index_of("$compartments") {
        collect_string_list_column(batch.column(c_idx).as_ref(), &mut compartments)?;
      }
    }
    if track && !over_limit {
      if total > TRACKED {
        over_limit = true;
        tracked_ids.clear();
        tracked_ids.shrink_to_fit();
      } else {
        let id_idx = schema.index_of("$id").map_err(internal)?;
        let arr = batch.column(id_idx).as_ref();
        tracked_ids.reserve(n);
        for row in 0..n {
          tracked_ids.push(req_str_at(arr, row)?.to_owned());
        }
      }
    }
    if let Some(m_name) = markings_col_name {
      let m_idx = schema.index_of(m_name).map_err(internal)?;
      collect_string_list_column(batch.column(m_idx).as_ref(), &mut markings_set)?;
    }
    if !plain_classified.is_empty()
      && let Ok(pc_idx) = schema.index_of("$present_classified")
    {
      collect_string_list_column(batch.column(pc_idx).as_ref(), &mut observed_plain)?;
    }
  }
  if !plain_classified.is_empty() {
    observed_plain.retain(|name| plain_classified.contains(name.as_str()));
  }
  Ok(BatchReadStats {
    total,
    max_rank,
    compartments,
    tracked_ids,
    over_limit,
    markings_set,
    observed_plain,
  })
}

/// Computes per-type read statistics without redundant DataFusion executions or pointless `base.join(base, LeftSemi)`
/// self-joins, using O(1) `BaseReadMeta` for clean full-table scans and direct Rust scans for materialized sets.
pub(crate) async fn read_stats(snapshot: &Snapshot, owner: &Ctx, specs: &[MemberSpec]) -> Result<Vec<Value>, Failure> {
  let mut by_type: HashMap<String, Vec<(ReadSource, bool)>> = HashMap::new();
  for read in owner.reads.lock().unwrap().iter() {
    by_type.entry(read.kind.clone()).or_default().push((read.source.clone(), read.enrich));
  }

  let mut out = Vec::with_capacity(by_type.len());
  for (kind, entries) in by_type {
    let spec = specs.iter().find(|s| s.r#type == kind).ok_or_else(|| invalid(format!("The planner did not describe {kind}")))?;
    let classified = snapshot.classified.contains(&kind);
    let markings_valid = spec
      .markings
      .as_ref()
      .map(|name| snapshot.kinds.get(&kind).and_then(|k| k.get(name)) == Some(&Kind::Strings));
    let has_policy_cf = spec.classified_fields.iter().any(|cf| cf.policy.is_some());
    let plain_cf: HashSet<&str> = if !spec.classified_fields.is_empty() && snapshot.classified_fields.contains(&kind) {
      spec.classified_fields.iter().filter(|cf| cf.policy.is_none()).map(|cf| cf.name.as_str()).collect()
    } else {
      HashSet::new()
    };
    let has_parent_filter = owner.parent_filters.contains_key(&kind);
    let has_full_base = entries.iter().any(|(s, _)| matches!(s, ReadSource::FullBase));
    let any_enriched = entries.iter().any(|(_, e)| *e);
    let all_enriched = entries.iter().all(|(_, e)| *e);
    let guarded_derived: Vec<&DerivedSpec> = if owner.derived.contains_key(&kind) && any_enriched {
      owner
        .derived
        .get(&kind)
        .into_iter()
        .flatten()
        .filter(|s| !s.hidden && s.policy.is_some())
        .collect()
    } else {
      Vec::new()
    };

    // Fast Path A: FullBase on a single clean owner partition without RLS/scenario/parent/policy checks -> O(1)!
    if has_full_base
      && !owner.rows.contains_key(&kind)
      && !has_parent_filter
      && !owner.scenario_overlays_type(&kind)
      && !has_policy_cf
      && guarded_derived.is_empty()
      && let Ok(opt_store) = single_active_owner_store(snapshot, owner, &kind)
    {
      match opt_store {
        None => continue,
        Some((_, store)) if store.changed.is_empty() => {
          let total = store.base_rows;
          if total == 0 { continue; }
          if markings_valid == Some(false) {
            return Err(invalid(format!("{} is not a string list", spec.markings.as_deref().unwrap())));
          }
          let mut entry = Map::new();
          entry.insert("type".into(), json!(kind));
          entry.insert("count".into(), json!(total));
          if classified {
            entry.insert("rank".into(), match store.base_meta.max_rank { Some(r) => json!(r), None => Value::Null });
            entry.insert("compartments".into(), json!(store.base_meta.compartments.as_ref()));
          }
          if spec.track {
            if total > TRACKED {
              entry.insert("overLimit".into(), json!(true));
            } else {
              let mut tracked_ids = Vec::with_capacity(total);
              for batch in store.base_batches.iter() {
                let n = batch.num_rows();
                if n == 0 { continue; }
                let id_col = batch.column(batch.schema().index_of("$id").map_err(internal)?).as_ref();
                for row in 0..n { tracked_ids.push(req_str_at(id_col, row)?.to_owned()); }
              }
              entry.insert("ids".into(), json!(tracked_ids));
            }
          }
          if let Some(m_name) = spec.markings.as_deref() {
            let mut markings_set = BTreeSet::new();
            for batch in store.base_batches.iter() {
              let n = batch.num_rows();
              if n == 0 { continue; }
              let arr = batch.column(batch.schema().index_of(m_name).map_err(internal)?).as_ref();
              for row in 0..n { collect_string_list_cell(arr, row, &mut markings_set)?; }
            }
            entry.insert("markings".into(), json!(markings_set.into_iter().collect::<Vec<_>>()));
          }
          if !plain_cf.is_empty() {
            let observed: Vec<&String> = store
              .base_meta
              .present_classified
              .iter()
              .filter(|name| plain_cf.contains(name.as_str()))
              .collect();
            if !observed.is_empty() {
              entry.insert("classifiedFields".into(), json!(observed));
            }
          }
          if owner.derived.contains_key(&kind) && any_enriched {
            if entries.iter().any(|(s, e)| *e && matches!(s, ReadSource::FullBase)) {
              entry.insert("enriched".into(), json!(true));
            } else {
              let mut any_rows = false;
              for (src, e) in &entries {
                if !*e { continue; }
                match src {
                  ReadSource::Materialized(b) if b.iter().any(|rb| rb.num_rows() > 0) => {
                    any_rows = true;
                    break;
                  }
                  ReadSource::Ids(df)
                    if df.clone().limit(0, Some(1)).map_err(internal)?.count().await.map_err(internal)? > 0 =>
                  {
                    any_rows = true;
                    break;
                  }
                  _ => {}
                }
              }
              if any_rows { entry.insert("enriched".into(), json!(true)); }
            }
          }
          out.push(Value::Object(entry));
          continue;
        }
        _ => {}
      }
    }

    // Fast Path B: Single Materialized read -> direct pure-Rust scan (zero DataFusion re-execution or LeftSemi join!).
    if entries.len() == 1
      && let ReadSource::Materialized(ref batches) = entries[0].0
    {
      let markings_col_name = if markings_valid == Some(true) { spec.markings.as_deref() } else { None };
      let BatchReadStats {
        total,
        max_rank,
        compartments,
        tracked_ids,
        over_limit,
        markings_set,
        observed_plain: mut observed_cf,
      } = scan_batches_read_stats(batches, classified, spec.track, markings_col_name, &plain_cf)?;
      if total == 0 { continue; }
      if markings_valid == Some(false) {
        return Err(invalid(format!("{} is not a string list", spec.markings.as_deref().unwrap())));
      }
      let mut entry = Map::new();
      entry.insert("type".into(), json!(kind));
      entry.insert("count".into(), json!(total));
      if classified {
        entry.insert("rank".into(), match max_rank { Some(r) => json!(r), None => Value::Null });
        entry.insert("compartments".into(), json!(compartments.into_iter().collect::<Vec<_>>()));
      }
      if spec.track {
        if over_limit { entry.insert("overLimit".into(), json!(true)); }
        else { entry.insert("ids".into(), json!(tracked_ids)); }
      }
      if spec.markings.is_some() {
        entry.insert("markings".into(), json!(markings_set.into_iter().collect::<Vec<_>>()));
      }
      // Only create a DataFusion frame over the already-filtered batches if policy/parent/guarded checks need it.
      if has_policy_cf || has_parent_filter || !guarded_derived.is_empty() {
        let schema = batches[0].schema();
        let rows_frame = snapshot
          .ctx
          .read_table(table_of(schema, batches.as_ref().clone())?)
          .map_err(internal)?;
        if has_policy_cf && snapshot.classified_fields.contains(&kind) {
          let stored_kinds = snapshot.kinds.get(&kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
          for cf in spec.classified_fields.iter().filter(|cf| cf.policy.is_some()) {
            let p = cf.policy.as_ref().unwrap();
            let has_field = coalesce(vec![
              array_has_any(column("$present_classified"), string_list(std::slice::from_ref(&cf.name))),
              lit(false),
            ]);
            let matched = rows_frame
              .clone()
              .filter(predicate(p, stored_kinds)?.and(has_field))
              .map_err(internal)?
              .limit(0, Some(1))
              .map_err(internal)?
              .count()
              .await
              .map_err(internal)?;
            if matched > 0 { observed_cf.insert(cf.name.clone()); }
          }
        }
        if !observed_cf.is_empty() {
          entry.insert("classifiedFields".into(), json!(observed_cf.into_iter().collect::<Vec<_>>()));
        }
        if let Some(pf) = owner.parent_filters.get(&kind) {
          attach_parent_read_stats(snapshot, owner, specs, pf, &rows_frame, &mut entry).await?;
        }
        if owner.derived.contains_key(&kind) && any_enriched {
          entry.insert("enriched".into(), json!(true));
          if !guarded_derived.is_empty() {
            let stored_kinds = snapshot.kinds.get(&kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
            let mut derived_seen = Vec::new();
            for dspec in &guarded_derived {
              let matched = rows_frame
                .clone()
                .filter(predicate(dspec.policy.as_ref().unwrap(), stored_kinds)?)
                .map_err(internal)?
                .limit(0, Some(1))
                .map_err(internal)?
                .count()
                .await
                .map_err(internal)?;
              if matched > 0 { derived_seen.push(dspec.column.clone()); }
            }
            if !derived_seen.is_empty() {
              entry.insert("enrichedDerived".into(), json!(derived_seen));
            }
          }
        }
      } else {
        if !observed_cf.is_empty() {
          entry.insert("classifiedFields".into(), json!(observed_cf.into_iter().collect::<Vec<_>>()));
        }
        if owner.derived.contains_key(&kind) && any_enriched {
          entry.insert("enriched".into(), json!(true));
        }
      }
      out.push(Value::Object(entry));
      continue;
    }

    // General Path C: FullBase (with RLS/delta/policies) skips LeftSemi self-join; otherwise union IDs + LeftSemi.
    let rows_frame = if has_full_base {
      base(snapshot, owner, &kind).await?
    } else {
      let mut id_frames = Vec::with_capacity(entries.len());
      for (src, _) in &entries {
        let df = read_source_to_ids(snapshot, owner, &kind, src.clone()).await?;
        id_frames.push(df.select(vec![column("$id").alias("$rid")]).map_err(internal)?);
      }
      let mut iter = id_frames.into_iter();
      let first = iter.next().ok_or_else(|| invalid("No reads"))?;
      let ids = iter.try_fold(first, |acc, next| acc.union(next)).map_err(internal)?;
      base(snapshot, owner, &kind)
        .await?
        .join(ids, JoinType::LeftSemi, &["$id"], &["$rid"], None)
        .map_err(internal)?
    };

    let mut total = 0usize;
    let mut max_rank: Option<i64> = None;
    let mut compartments = BTreeSet::new();
    let mut tracked_ids = Vec::new();
    let mut over_limit = false;
    let mut markings_set = BTreeSet::new();

    if !classified && !spec.track && spec.markings.is_none() {
      total = rows_frame.clone().count().await.map_err(internal)?;
    } else {
      let mut proj = Vec::new();
      let id_col = if spec.track { let idx = proj.len(); proj.push(column("$id")); Some(idx) } else { None };
      let (rank_col, comp_col) = if classified {
        let r = proj.len(); proj.push(column("$rank"));
        let c = proj.len(); proj.push(column("$compartments"));
        (Some(r), Some(c))
      } else { (None, None) };
      let markings_col = if markings_valid == Some(true) {
        let m = proj.len(); proj.push(column(spec.markings.as_deref().unwrap()));
        Some(m)
      } else { None };
      if proj.is_empty() { proj.push(column("$id")); }

      let projected = rows_frame.clone().select(proj).map_err(internal)?;
      let mut stream = projected.execute_stream().await.map_err(internal)?;
      while let Some(batch) = stream.try_next().await.map_err(internal)? {
        let n = batch.num_rows();
        if n == 0 { continue; }
        total += n;
        if let Some(idx) = rank_col {
          let arr = batch.column(idx).as_ref();
          for row in 0..n {
            if let Some(v) = i64_at(arr, row)? { max_rank = Some(max_rank.map_or(v, |m| m.max(v))); }
          }
        }
        if let Some(idx) = comp_col {
          let arr = batch.column(idx).as_ref();
          for row in 0..n { collect_string_list_cell(arr, row, &mut compartments)?; }
        }
        if let Some(idx) = id_col && !over_limit {
          if total > TRACKED {
            over_limit = true;
            tracked_ids.clear();
            tracked_ids.shrink_to_fit();
          } else {
            let arr = batch.column(idx).as_ref();
            tracked_ids.reserve(n);
            for row in 0..n { tracked_ids.push(req_str_at(arr, row)?.to_owned()); }
          }
        }
        if let Some(idx) = markings_col {
          let arr = batch.column(idx).as_ref();
          for row in 0..n { collect_string_list_cell(arr, row, &mut markings_set)?; }
        }
      }
    }

    if total == 0 { continue; }
    if markings_valid == Some(false) {
      let name = spec.markings.as_deref().unwrap();
      return Err(invalid(format!("{name} is not a string list")));
    }

    let mut entry = Map::new();
    entry.insert("type".into(), json!(kind));
    entry.insert("count".into(), json!(total));
    if classified {
      entry.insert("rank".into(), match max_rank { Some(r) => json!(r), None => Value::Null });
      entry.insert("compartments".into(), json!(compartments.into_iter().collect::<Vec<_>>()));
    }
    if spec.track {
      if over_limit { entry.insert("overLimit".into(), json!(true)); }
      else { entry.insert("ids".into(), json!(tracked_ids)); }
    }
    if spec.markings.is_some() {
      entry.insert("markings".into(), json!(markings_set.into_iter().collect::<Vec<_>>()));
    }
    if !spec.classified_fields.is_empty() && snapshot.classified_fields.contains(&kind) {
      let stored_kinds = snapshot.kinds.get(&kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
      let mut observed = BTreeSet::new();
      if !plain_cf.is_empty() {
        let pc_proj = rows_frame
          .clone()
          .filter(column("$present_classified").is_not_null())
          .map_err(internal)?
          .select(vec![column("$present_classified")])
          .map_err(internal)?;
        let mut pc_stream = pc_proj.execute_stream().await.map_err(internal)?;
        let mut all_present = BTreeSet::new();
        while let Some(batch) = pc_stream.try_next().await.map_err(internal)? {
          let arr = batch.column(0).as_ref();
          for row in 0..batch.num_rows() { collect_string_list_cell(arr, row, &mut all_present)?; }
        }
        for name in all_present {
          if plain_cf.contains(name.as_str()) { observed.insert(name); }
        }
      }
      for cf in spec.classified_fields.iter().filter(|cf| cf.policy.is_some()) {
        let p = cf.policy.as_ref().unwrap();
        let has_field = coalesce(vec![
          array_has_any(column("$present_classified"), string_list(std::slice::from_ref(&cf.name))),
          lit(false),
        ]);
        let matched = rows_frame
          .clone()
          .filter(predicate(p, stored_kinds)?.and(has_field))
          .map_err(internal)?
          .limit(0, Some(1))
          .map_err(internal)?
          .count()
          .await
          .map_err(internal)?;
        if matched > 0 { observed.insert(cf.name.clone()); }
      }
      if !observed.is_empty() {
        entry.insert("classifiedFields".into(), json!(observed.into_iter().collect::<Vec<_>>()));
      }
    }
    if let Some(pf) = owner.parent_filters.get(&kind) {
      attach_parent_read_stats(snapshot, owner, specs, pf, &rows_frame, &mut entry).await?;
    }
    if owner.derived.contains_key(&kind) && any_enriched {
      if all_enriched && guarded_derived.is_empty() {
        entry.insert("enriched".into(), json!(true));
      } else {
        let mut enriched_dfs = Vec::new();
        for (src, e) in &entries {
          if *e {
            enriched_dfs.push(read_source_to_ids(snapshot, owner, &kind, src.clone()).await?);
          }
        }
        let mut iter = enriched_dfs.into_iter();
        let first = iter.next().ok_or_else(|| invalid("No reads"))?;
        let enriched_union = iter.try_fold(first, |acc, next| acc.union(next)).map_err(internal)?;
        let any = enriched_union.clone().limit(0, Some(1)).map_err(internal)?.count().await.map_err(internal)?;
        if any > 0 {
          entry.insert("enriched".into(), json!(true));
          if !guarded_derived.is_empty() {
            let stored_kinds = snapshot.kinds.get(&kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
            let eids = enriched_union.select(vec![column("$id").alias("$eid")]).map_err(internal)?;
            let erows = base(snapshot, owner, &kind)
              .await?
              .join(eids, JoinType::LeftSemi, &["$id"], &["$eid"], None)
              .map_err(internal)?;
            let mut derived_seen = Vec::new();
            for dspec in &guarded_derived {
              let matched = erows
                .clone()
                .filter(predicate(dspec.policy.as_ref().unwrap(), stored_kinds)?)
                .map_err(internal)?
                .limit(0, Some(1))
                .map_err(internal)?
                .count()
                .await
                .map_err(internal)?;
              if matched > 0 { derived_seen.push(dspec.column.clone()); }
            }
            if !derived_seen.is_empty() {
              entry.insert("enrichedDerived".into(), json!(derived_seen));
            }
          }
        }
      }
    }
    out.push(Value::Object(entry));
  }
  Ok(out)
}

async fn attach_parent_read_stats(
  snapshot: &Snapshot,
  owner: &Ctx,
  specs: &[MemberSpec],
  pf: &ParentFilter,
  rows_frame: &DataFrame,
  entry: &mut Map<String, Value>,
) -> Result<(), Failure> {
  let parent_spec = specs
    .iter()
    .find(|s| s.r#type == pf.parent_type)
    .ok_or_else(|| invalid(format!("The planner did not describe {}", pf.parent_type)))?;
  let parent_ids = rows_frame
    .clone()
    .select(vec![column(&pf.key_column).alias("$pid")])
    .map_err(internal)?
    .distinct()
    .map_err(internal)?;
  let parent_rows = base(snapshot, owner, &pf.parent_type)
    .await?
    .join_on(parent_ids, JoinType::LeftSemi, [column("$id").eq(column("$pid"))])
    .map_err(internal)?;
  let p_classified = snapshot.classified.contains(&pf.parent_type);
  let p_markings_valid = parent_spec
    .markings
    .as_ref()
    .map(|name| snapshot.kinds.get(&pf.parent_type).and_then(|k| k.get(name)) == Some(&Kind::Strings));
  if p_markings_valid == Some(false) {
    return Err(invalid(format!("{} is not a string list", parent_spec.markings.as_deref().unwrap())));
  }
  let mut p_proj = vec![column("$id")];
  let (p_rank_col, p_comp_col) = if p_classified {
    let r = p_proj.len(); p_proj.push(column("$rank"));
    let c = p_proj.len(); p_proj.push(column("$compartments"));
    (Some(r), Some(c))
  } else { (None, None) };
  let p_mark_col = if p_markings_valid == Some(true) {
    let m = p_proj.len(); p_proj.push(column(parent_spec.markings.as_deref().unwrap()));
    Some(m)
  } else { None };
  let mut p_stream = parent_rows.select(p_proj).map_err(internal)?.execute_stream().await.map_err(internal)?;
  let (mut p_total, mut p_rank, mut p_comps, mut p_ids, mut p_over, mut p_marks) =
    (0usize, None::<i64>, BTreeSet::new(), Vec::new(), false, BTreeSet::new());
  while let Some(batch) = p_stream.try_next().await.map_err(internal)? {
    let n = batch.num_rows();
    if n == 0 { continue; }
    p_total += n;
    if !p_over {
      if p_total > TRACKED { p_over = true; p_ids.clear(); p_ids.shrink_to_fit(); }
      else {
        let arr = batch.column(0).as_ref();
        for row in 0..n { p_ids.push(req_str_at(arr, row)?.to_owned()); }
      }
    }
    if let Some(idx) = p_rank_col {
      let arr = batch.column(idx).as_ref();
      for row in 0..n { if let Some(v) = i64_at(arr, row)? { p_rank = Some(p_rank.map_or(v, |m| m.max(v))); } }
    }
    if let Some(idx) = p_comp_col {
      let arr = batch.column(idx).as_ref();
      for row in 0..n { collect_string_list_cell(arr, row, &mut p_comps)?; }
    }
    if let Some(idx) = p_mark_col {
      let arr = batch.column(idx).as_ref();
      for row in 0..n { collect_string_list_cell(arr, row, &mut p_marks)?; }
    }
  }
  if p_total > 0 {
    let mut p_entry = Map::new();
    p_entry.insert("type".into(), json!(pf.parent_type));
    p_entry.insert("count".into(), json!(p_total));
    if p_classified {
      p_entry.insert("rank".into(), match p_rank { Some(r) => json!(r), None => Value::Null });
      p_entry.insert("compartments".into(), json!(p_comps.into_iter().collect::<Vec<_>>()));
    }
    if p_over { p_entry.insert("overLimit".into(), json!(true)); }
    else { p_entry.insert("ids".into(), json!(p_ids)); }
    if parent_spec.markings.is_some() {
      p_entry.insert("markings".into(), json!(p_marks.into_iter().collect::<Vec<_>>()));
    }
    entry.insert("parentRead".into(), Value::Object(p_entry));
  }
  Ok(())
}

/// Validates a `Part`'s types, fields, columns, and cell policies, and constructs the DataFusion projection list.
fn validate_part_projection(
  snapshot: &Snapshot,
  owner: &Ctx,
  part: &Part,
  kinds: &HashMap<String, Kind>,
  leading: Vec<Expr>,
) -> Result<Vec<Expr>, Failure> {
  let local = kinds_of(snapshot, owner, &part.r#type)?;
  let mut projection = leading;
  for field in &part.fields {
    let kind = *kinds.get(&field.name).ok_or_else(|| invalid(format!("No kind for {}", field.name)))?;
    let null = || ScalarValue::try_from(&data_type(kind)).map(lit).map_err(internal);
    let value = match &field.column {
      None => null()?,
      Some(_) if field.hidden => null()?,
      Some(name) => {
        if !local.contains_key(name) { return Err(invalid(format!("Unknown column {name} of {}", part.r#type))); }
        let value = cast(column(name), data_type(kind));
        match &field.policy {
          Some(policy) => when(predicate(policy, &local)?, value).otherwise(null()?).map_err(internal)?,
          None => value,
        }
      }
    };
    projection.push(value.alias(field.name.clone()));
  }
  Ok(projection)
}

/// Builds a member `DataFrame` for one type using only that type's matched IDs.
async fn part_frame_for_ids(
  snapshot: &Snapshot,
  owner: &Ctx,
  part: &Part,
  ids: &[String],
  projection: Vec<Expr>,
) -> Result<DataFrame, Failure> {
  let mut builder = StringBuilder::with_capacity(ids.len(), ids.iter().map(String::len).sum());
  for id in ids { builder.append_value(id); }
  let (member_table, _) = strings_table(strings_schema(&["member"]), vec![builder])?;
  let members = snapshot.ctx.read_table(member_table).map_err(internal)?;
  let rows = objects(snapshot, owner, &part.r#type, None)
    .await?
    .join(members, JoinType::LeftSemi, &["$id"], &["member"], None)
    .map_err(internal)?;
  rows.select(projection).map_err(internal)
}

fn format_membership(count: u64, sum: u64) -> String { format!("{count:x}-{sum:016x}") }

/// Hydrates page rows directly from already-materialized `RecordBatch`es by `(batch_idx, row_idx)`,
/// eliminating `hydrate_page_rows`'s extra DataFusion `LeftSemi` join!
fn hydrate_from_batches(
  kind: &str,
  batches: &[RecordBatch],
  page_locs: &[(usize, usize)],
  derived_cols: &[String],
) -> Result<Option<Vec<Value>>, Failure> {
  if page_locs.is_empty() {
    return Ok(Some(Vec::new()));
  }
  let mut out = Vec::with_capacity(page_locs.len());
  for &(b_idx, row) in page_locs {
    let batch = &batches[b_idx];
    let schema = batch.schema();
    let Ok(rev_idx) = schema.index_of("$revision") else { return Ok(None) };
    let Ok(raw_idx) = schema.index_of("__raw_json") else { return Ok(None) };
    let id_idx = schema.index_of("$id").map_err(internal)?;
    let id = req_str_at(batch.column(id_idx).as_ref(), row)?;
    let Some(rev) = i64_at(batch.column(rev_idx).as_ref(), row)? else { return Ok(None) };
    let Some(raw_str) = str_at(batch.column(raw_idx).as_ref(), row)? else { return Ok(None) };
    let props: Value = serde_json::from_str(raw_str).map_err(internal)?;
    let mut entry = Map::with_capacity(5);
    entry.insert("type".into(), Value::String(kind.to_owned()));
    entry.insert("id".into(), Value::String(id.to_owned()));
    entry.insert("revision".into(), json!(rev));
    entry.insert("properties".into(), props);
    if !derived_cols.is_empty() {
      let mut d_map = Map::with_capacity(derived_cols.len());
      for d_name in derived_cols {
        let d_idx = schema.index_of(d_name).map_err(internal)?;
        d_map.insert(d_name.clone(), array_value_to_json(batch.column(d_idx).as_ref(), row)?);
      }
      entry.insert("derived".into(), Value::Object(d_map));
    }
    out.push(Value::Object(entry));
  }
  Ok(Some(out))
}

/// Materializes full object `{ type, id, revision, properties, derived? }` payloads for a single page of `(type, id)` pairs
/// directly from the same immutable `Snapshot` (and Scenario `Overlay`), returning `Ok(None)` cleanly if any row came from
/// a legacy checkpoint without `$revision` / `__raw_json` so the TypeScript client falls back to `hydrate()`.
async fn hydrate_page_rows(
  snapshot: &Snapshot,
  owner: &Ctx,
  page_refs: &[(&str, &str)],
) -> Result<Option<Vec<Value>>, Failure> {
  if page_refs.is_empty() {
    return Ok(Some(Vec::new()));
  }
  let mut ids_by_type: HashMap<&str, HashSet<&str>> = HashMap::new();
  for &(t, id) in page_refs {
    ids_by_type.entry(t).or_default().insert(id);
  }
  let mut by_ref: HashMap<(String, String), Value> = HashMap::with_capacity(page_refs.len());
  for (kind, id_set) in ids_by_type {
    let mut builder = StringBuilder::with_capacity(id_set.len(), id_set.iter().map(|s| s.len()).sum());
    for &id in &id_set {
      builder.append_value(id);
    }
    let (wanted_table, _) = strings_table(strings_schema(&["$hid"]), vec![builder])?;
    let wanted = snapshot.ctx.read_table(wanted_table).map_err(internal)?;
    let rows = objects(snapshot, owner, kind, None)
      .await?
      .join(wanted, JoinType::LeftSemi, &["$id"], &["$hid"], None)
      .map_err(internal)?;
    let row_schema = rows.schema().as_arrow().clone();
    if row_schema.index_of("$revision").is_err() || row_schema.index_of("__raw_json").is_err() {
      return Ok(None);
    }
    let derived_cols: Vec<String> = owner
      .derived
      .get(kind)
      .map(|specs| specs.iter().map(|s| s.column.clone()).collect())
      .unwrap_or_default();
    let mut proj = Vec::with_capacity(3 + derived_cols.len());
    proj.push(column("$id"));
    proj.push(column("$revision"));
    proj.push(column("__raw_json"));
    for d in &derived_cols {
      proj.push(column(d));
    }
    let batches = rows.select(proj).map_err(internal)?.collect().await.map_err(internal)?;
    for batch in &batches {
      let n = batch.num_rows();
      if n == 0 { continue; }
      let id_col = batch.column(0).as_ref();
      let rev_col = batch.column(1).as_ref();
      let raw_col = batch.column(2).as_ref();
      for row in 0..n {
        let id = req_str_at(id_col, row)?;
        let Some(rev) = i64_at(rev_col, row)? else { return Ok(None) };
        let Some(raw_str) = str_at(raw_col, row)? else { return Ok(None) };
        let props: Value = serde_json::from_str(raw_str).map_err(internal)?;
        let mut entry = Map::with_capacity(5);
        entry.insert("type".into(), Value::String(kind.to_owned()));
        entry.insert("id".into(), Value::String(id.to_owned()));
        entry.insert("revision".into(), json!(rev));
        entry.insert("properties".into(), props);
        if !derived_cols.is_empty() {
          let mut d_map = Map::with_capacity(derived_cols.len());
          for (d_idx, d_name) in derived_cols.iter().enumerate() {
            d_map.insert(d_name.clone(), array_value_to_json(batch.column(3 + d_idx).as_ref(), row)?);
          }
          entry.insert("derived".into(), Value::Object(d_map));
        }
        by_ref.insert((kind.to_owned(), id.to_owned()), Value::Object(entry));
      }
    }
  }
  let mut out = Vec::with_capacity(page_refs.len());
  for &(t, id) in page_refs {
    let Some(val) = by_ref.get(&(t.to_owned(), id.to_owned())) else { return Ok(None) };
    out.push(val.clone());
  }
  Ok(Some(out))
}

/// Pre-downcasted string column accessor hoisted outside sort comparators.
enum StrCol<'a> {
  Utf8(&'a StringArray),
  LargeUtf8(&'a LargeStringArray),
  Utf8View(&'a StringViewArray),
}

impl<'a> StrCol<'a> {
  fn from_array(array: &'a dyn Array) -> Result<Self, Failure> {
    match array.data_type() {
      DataType::Utf8 => Ok(StrCol::Utf8(array.as_string::<i32>())),
      DataType::LargeUtf8 => Ok(StrCol::LargeUtf8(array.as_string::<i64>())),
      DataType::Utf8View => Ok(StrCol::Utf8View(array.as_string_view())),
      other => Err(internal(format!("Expected string array, got {other:?}"))),
    }
  }

  #[inline]
  fn value(&self, row: usize) -> &'a str {
    match self {
      StrCol::Utf8(a) => a.value(row),
      StrCol::LargeUtf8(a) => a.value(row),
      StrCol::Utf8View(a) => a.value(row),
    }
  }
}

/// Pre-downcasted order column accessor hoisted per batch to eliminate per-comparison dynamic dispatch.
enum OrderCol<'a> {
  AlwaysNull,
  Utf8(&'a StringArray),
  LargeUtf8(&'a LargeStringArray),
  Utf8View(&'a StringViewArray),
  Int64(&'a Int64Array),
  Float64(&'a Float64Array),
  Bool(&'a BooleanArray),
  Generic(&'a dyn Array, Kind),
}

impl<'a> OrderCol<'a> {
  fn from_array(array: &'a dyn Array, kind: Kind) -> Result<Self, Failure> {
    Ok(match (kind, array.data_type()) {
      (Kind::String, DataType::Utf8) => OrderCol::Utf8(array.as_string::<i32>()),
      (Kind::String, DataType::LargeUtf8) => OrderCol::LargeUtf8(array.as_string::<i64>()),
      (Kind::String, DataType::Utf8View) => OrderCol::Utf8View(array.as_string_view()),
      (Kind::Integer, DataType::Int64) => OrderCol::Int64(array.as_primitive()),
      (Kind::Number, DataType::Float64) => OrderCol::Float64(array.as_primitive()),
      (Kind::Boolean, DataType::Boolean) => OrderCol::Bool(array.as_boolean()),
      (Kind::Strings, _) => return Err(internal("Cannot order by string list")),
      (Kind::Geopoint, _) => return Err(internal("Cannot order by geopoint")),
      _ => OrderCol::Generic(array, kind),
    })
  }

  #[inline]
  fn cmp_cells(&self, ra: usize, other: &Self, rb: usize) -> Result<Ordering, Failure> {
    match (self, other) {
      (OrderCol::AlwaysNull, OrderCol::AlwaysNull) => Ok(Ordering::Equal),
      (OrderCol::AlwaysNull, _) => Ok(Ordering::Greater),
      (_, OrderCol::AlwaysNull) => Ok(Ordering::Less),
      (OrderCol::Int64(a), OrderCol::Int64(b)) => match (a.is_null(ra), b.is_null(rb)) {
        (true, true) => Ok(Ordering::Equal),
        (true, false) => Ok(Ordering::Greater),
        (false, true) => Ok(Ordering::Less),
        (false, false) => Ok(a.value(ra).cmp(&b.value(rb))),
      },
      (OrderCol::Float64(a), OrderCol::Float64(b)) => match (a.is_null(ra), b.is_null(rb)) {
        (true, true) => Ok(Ordering::Equal),
        (true, false) => Ok(Ordering::Greater),
        (false, true) => Ok(Ordering::Less),
        (false, false) => Ok(cmp_f64(a.value(ra), b.value(rb))),
      },
      (OrderCol::Utf8(a), OrderCol::Utf8(b)) => match (a.is_null(ra), b.is_null(rb)) {
        (true, true) => Ok(Ordering::Equal),
        (true, false) => Ok(Ordering::Greater),
        (false, true) => Ok(Ordering::Less),
        (false, false) => {
          let (sa, sb) = (a.value(ra), b.value(rb));
          // Fast path: for pure ASCII strings, UTF-8 byte order == UTF-16 code-unit order.
          if sa.is_ascii() && sb.is_ascii() {
            Ok(sa.as_bytes().cmp(sb.as_bytes()))
          } else {
            Ok(sa.encode_utf16().cmp(sb.encode_utf16()))
          }
        }
      },
      (OrderCol::Bool(a), OrderCol::Bool(b)) => match (a.is_null(ra), b.is_null(rb)) {
        (true, true) => Ok(Ordering::Equal),
        (true, false) => Ok(Ordering::Greater),
        (false, true) => Ok(Ordering::Less),
        (false, false) => Ok(a.value(ra).cmp(&b.value(rb))),
      },
      _ => {
        let ca = self.as_dyn();
        let cb = other.as_dyn();
        let (Some(ca), Some(cb)) = (ca, cb) else {
          return Ok(Ordering::Equal);
        };
        match (ca.is_null(ra), cb.is_null(rb)) {
          (true, true) => Ok(Ordering::Equal),
          (true, false) => Ok(Ordering::Greater),
          (false, true) => Ok(Ordering::Less),
          (false, false) => match self.kind() {
            Kind::String => {
              let sa = req_str_at(ca, ra)?;
              let sb = req_str_at(cb, rb)?;
              if sa.is_ascii() && sb.is_ascii() {
                Ok(sa.as_bytes().cmp(sb.as_bytes()))
              } else {
                Ok(sa.encode_utf16().cmp(sb.encode_utf16()))
              }
            }
            Kind::Integer => Ok(i64_at(ca, ra)?.unwrap().cmp(&i64_at(cb, rb)?.unwrap())),
            Kind::Number => Ok(cmp_f64(f64_at(ca, ra)?.unwrap(), f64_at(cb, rb)?.unwrap())),
            Kind::Boolean => Ok(bool_at(ca, ra)?.unwrap().cmp(&bool_at(cb, rb)?.unwrap())),
            Kind::Strings => Err(internal("Cannot order by string list")),
            Kind::Geopoint => Err(internal("Cannot order by geopoint")),
          },
        }
      }
    }
  }

  fn as_dyn(&self) -> Option<&'a dyn Array> {
    match self {
      OrderCol::AlwaysNull => None,
      OrderCol::Utf8(a) => Some(*a),
      OrderCol::LargeUtf8(a) => Some(*a),
      OrderCol::Utf8View(a) => Some(*a),
      OrderCol::Int64(a) => Some(*a),
      OrderCol::Float64(a) => Some(*a),
      OrderCol::Bool(a) => Some(*a),
      OrderCol::Generic(a, _) => Some(*a),
    }
  }

  fn kind(&self) -> Kind {
    match self {
      OrderCol::AlwaysNull => Kind::String,
      OrderCol::Utf8(_) | OrderCol::LargeUtf8(_) | OrderCol::Utf8View(_) => Kind::String,
      OrderCol::Int64(_) => Kind::Integer,
      OrderCol::Float64(_) => Kind::Number,
      OrderCol::Bool(_) => Kind::Boolean,
      OrderCol::Generic(_, k) => *k,
    }
  }
}

struct BatchSortView<'a> {
  ids: StrCol<'a>,
  types: Option<StrCol<'a>>,
  cols: Vec<(OrderCol<'a>, bool)>,
}

/// Compares two rows using hoisted typed column views and zero-allocation `cmp_json_str` tie-breakers.
#[inline]
fn compare_batch_views(
  views: &[BatchSortView<'_>],
  jtypes: &HashMap<String, String>,
  a: (usize, usize),
  b: (usize, usize),
) -> Result<Ordering, Failure> {
  let va = &views[a.0];
  let vb = &views[b.0];
  for ((ca, desc), (cb, _)) in va.cols.iter().zip(vb.cols.iter()) {
    let base_ord = ca.cmp_cells(a.1, cb, b.1)?;
    if base_ord != Ordering::Equal {
      // Note: null comparisons return Greater/Less with nulls-last; only non-null ties reverse on `desc`!
      // Check if either cell was null so nulls remain last in both ascending and descending directions.
      let a_null = ca.as_dyn().is_none_or(|arr| arr.is_null(a.1));
      let b_null = cb.as_dyn().is_none_or(|arr| arr.is_null(b.1));
      return Ok(if !a_null && !b_null && *desc { base_ord.reverse() } else { base_ord });
    }
  }
  // Tie-breakers: JSON-encoded type (when multi-type), then JSON-encoded id (zero-alloc `cmp_json_str`!).
  if let (Some(ta_col), Some(tb_col)) = (&va.types, &vb.types) {
    let ta = ta_col.value(a.1);
    let tb = tb_col.value(b.1);
    if ta != tb {
      let ord = match (jtypes.get(ta), jtypes.get(tb)) {
        (Some(x), Some(y)) => x.cmp(y),
        _ => cmp_json_str(ta, tb),
      };
      if ord != Ordering::Equal { return Ok(ord); }
    }
  }
  let ida = va.ids.value(a.1);
  let idb = vb.ids.value(b.1);
  Ok(cmp_json_str(ida, idb))
}

/// Sorts and slices `(batch_idx, row_idx)` positions for `Output::Query`, returning the top-`[offset..end]` positions.
fn sort_query_positions(
  views: &[BatchSortView<'_>],
  jtypes: &HashMap<String, String>,
  positions: &mut [(usize, usize)],
  offset: usize,
  limit: usize,
) -> Result<Vec<(usize, usize)>, Failure> {
  if offset >= positions.len() || limit == 0 {
    return Ok(Vec::new());
  }
  let end = offset.saturating_add(limit).min(positions.len());
  let mut cmp_err: Option<Failure> = None;
  let mut cmp = |a: &(usize, usize), b: &(usize, usize)| -> Ordering {
    if cmp_err.is_some() { return Ordering::Equal; }
    match compare_batch_views(views, jtypes, *a, *b) {
      Ok(ord) => ord,
      Err(err) => {
        cmp_err = Some(err);
        Ordering::Equal
      }
    }
  };
  if end < positions.len() {
    positions.select_nth_unstable_by(end - 1, &mut cmp);
  }
  positions[..end].sort_unstable_by(&mut cmp);
  if let Some(err) = cmp_err { return Err(err); }
  Ok(positions[offset..end].to_vec())
}

/// Computes the minimal Arrow column projection required by a `SetNode::Scan` query so DataFusion
/// pushes projection down into `DataSourceExec` and never copies wide unused columns (like `__raw_json`) across 50k rows.
fn scan_needed_columns(
  snapshot: &Snapshot,
  owner: &Ctx,
  scan_type: &str,
  members: &[MemberSpec],
  output: &Output,
  want_hydrate: bool,
) -> Option<Vec<String>> {
  // If any policy or guarded derived check needs arbitrary stored columns, keep full schema.
  if owner.derived.contains_key(scan_type) {
    return None;
  }
  let mut cols: Vec<String> = Vec::with_capacity(8);
  let mut push_unique = |name: &str| {
    if !cols.iter().any(|c| c == name) {
      cols.push(name.to_owned());
    }
  };
  push_unique("$id");
  push_unique("$key");

  if snapshot.classified.contains(scan_type) {
    push_unique("$rank");
    push_unique("$compartments");
  }
  if let Some(spec) = members.iter().find(|s| s.r#type == scan_type) {
    if spec.classified_fields.iter().any(|cf| cf.policy.is_some()) {
      return None;
    }
    if !spec.classified_fields.is_empty() && snapshot.classified_fields.contains(scan_type) {
      push_unique("$present_classified");
    }
    if let Some(m) = spec.markings.as_deref()
      && snapshot.kinds.get(scan_type).and_then(|k| k.get(m)) == Some(&Kind::Strings)
    {
      push_unique(m);
    }
  }
  if let Some(pf) = owner.parent_filters.get(scan_type) {
    push_unique(&pf.key_column);
  }
  match output {
    Output::Page { .. } => {}
    Output::Query { parts, .. } | Output::Aggregate { parts, .. } => {
      if let Some(part) = parts.iter().find(|p| p.r#type == scan_type) {
        let local = snapshot.kinds.get(scan_type)?;
        for field in &part.fields {
          if field.policy.is_some() {
            return None;
          }
          if !field.hidden
            && let Some(col_name) = field.column.as_deref()
          {
            if !local.contains_key(col_name) {
              return None;
            }
            push_unique(col_name);
          }
        }
      }
    }
  }
  // If hydration is requested and we cannot use the fast pure-Rust single-owner store lookup, include raw columns.
  if want_hydrate
    && (owner.scenario_overlays_type(scan_type) || single_active_owner_store(snapshot, owner, scan_type).is_err())
  {
    return None;
  }
  Some(cols)
}

/// Pure-Rust O(N_scan_ids) hydration for a small page of IDs directly from a single-owner store's
/// `overlay_live` + `base_batches`, avoiding copying 12+ MB of `__raw_json` during DataFusion filter execution
/// and avoiding a DataFusion `LeftSemi` hash join.
fn hydrate_from_single_owner(
  store: &OwnerTypeStore,
  kind: &str,
  page_ids: &[&str],
) -> Result<Option<Vec<Value>>, Failure> {
  if page_ids.is_empty() {
    return Ok(Some(Vec::new()));
  }
  let mut remaining: HashSet<&str> = page_ids.iter().copied().collect();
  let mut by_id: HashMap<String, Value> = HashMap::with_capacity(remaining.len());

  let extract_from_batch = |batch: &RecordBatch,
                            skip_changed: bool,
                            remaining: &mut HashSet<&str>,
                            by_id: &mut HashMap<String, Value>|
   -> Result<bool, Failure> {
    let n = batch.num_rows();
    if n == 0 || remaining.is_empty() {
      return Ok(true);
    }
    let schema = batch.schema();
    let Ok(rev_idx) = schema.index_of("$revision") else { return Ok(false) };
    let Ok(raw_idx) = schema.index_of("__raw_json") else { return Ok(false) };
    let id_idx = schema.index_of("$id").map_err(internal)?;
    let id_col = batch.column(id_idx).as_ref();
    let rev_col = batch.column(rev_idx).as_ref();
    let raw_col = batch.column(raw_idx).as_ref();

    let mut visit_row = |id: &str, row: usize| -> Result<Option<bool>, Failure> {
      if !remaining.contains(id) {
        return Ok(Some(false));
      }
      if skip_changed && store.changed.contains_key(id) {
        return Ok(Some(false));
      }
      let Some(rev) = i64_at(rev_col, row)? else { return Ok(None) };
      let Some(raw_str) = str_at(raw_col, row)? else { return Ok(None) };
      let props: Value = serde_json::from_str(raw_str).map_err(internal)?;
      let mut entry = Map::with_capacity(4);
      entry.insert("type".into(), Value::String(kind.to_owned()));
      entry.insert("id".into(), Value::String(id.to_owned()));
      entry.insert("revision".into(), json!(rev));
      entry.insert("properties".into(), props);
      by_id.insert(id.to_owned(), Value::Object(entry));
      remaining.remove(id);
      Ok(Some(remaining.is_empty()))
    };

    if id_col.data_type() == &DataType::Utf8 {
      let strs = id_col.as_string::<i32>();
      for row in 0..n {
        match visit_row(strs.value(row), row)? {
          None => return Ok(false),
          Some(true) => break,
          Some(false) => {}
        }
      }
    } else {
      for row in 0..n {
        match visit_row(req_str_at(id_col, row)?, row)? {
          None => return Ok(false),
          Some(true) => break,
          Some(false) => {}
        }
      }
    }
    Ok(true)
  };

  if let Some(live) = &store.overlay_live
    && !extract_from_batch(live, false, &mut remaining, &mut by_id)?
  {
    return Ok(None);
  }
  let has_changed = !store.changed.is_empty();
  for batch in store.base_batches.iter() {
    if remaining.is_empty() {
      break;
    }
    if !extract_from_batch(batch, has_changed, &mut remaining, &mut by_id)? {
      return Ok(None);
    }
  }
  let mut out = Vec::with_capacity(page_ids.len());
  for &id in page_ids {
    let Some(val) = by_id.get(id) else { return Ok(None) };
    out.push(val.clone());
  }
  Ok(Some(out))
}

/// Stored pushdowns in PostgreSQL decline when the seed or any hop target has no readable scope
/// (`Objects.storedSelection` / `Objects.storedSetSelection`), falling back to bounded complete evaluation.
fn has_empty_scope(owner: &Ctx, node: &SetNode) -> bool {
  match node {
    SetNode::Empty => false,
    SetNode::Scan { r#type, .. } => owner.scopes_for(r#type).is_empty(),
    SetNode::Refs { refs, .. } => refs.iter().any(|r| owner.scopes_for(&r.r#type).is_empty()),
    SetNode::Union { sets } | SetNode::Intersect { sets } => sets.iter().any(|s| has_empty_scope(owner, s)),
    SetNode::Except { left, right } => has_empty_scope(owner, left) || has_empty_scope(owner, right),
    SetNode::Traverse { set, steps } | SetNode::BoundedTraverse { set, steps, .. } => {
      has_empty_scope(owner, set)
        || steps
          .iter()
          .flatten()
          .any(|m| owner.scopes_for(&m.source).is_empty() || owner.scopes_for(&m.target).is_empty())
    }
  }
}

pub async fn query(snapshot: &Snapshot, request: QueryRequest, overlay: Option<Arc<Overlay>>) -> Result<Value, Failure> {
  let started = Instant::now();
  let want_hydrate = request.hydrate;
  let scopes = if request.scopes.is_empty() {
    vec![request.owner.clone()]
  } else {
    request.scopes
  };
  let owner = Ctx {
    owner: request.owner,
    scopes,
    type_scopes: request.type_scopes,
    rows: request.rows,
    derived: request.derived,
    parent_filters: request.parent_filters,
    columns: Default::default(),
    reads: Default::default(),
    scenario: overlay.map(|o| (o, request.scenario.map(|s| s.single).unwrap_or_default())),
  };
  let set_bounds = match request.set_bounds {
    Some(SetBounds::StoredPage | SetBounds::StoredAggregate) if has_empty_scope(&owner, &request.set) => {
      Some(SetBounds::Complete)
    }
    other => other,
  };
  let maximum = match set_bounds {
    Some(SetBounds::Complete | SetBounds::StoredPage) => Some(COMPLETE_SET_LIMIT),
    _ => None,
  };
  let bound_groups = set_bounds.is_some();

  // Single-pass fast path when the root set is `SetNode::Scan`: materialize ONLY needed columns ONCE,
  // reusing them across `read_stats`, `Output::Page`, `Output::Query` (sorting + hydration), and `Output::Aggregate`!
  if let SetNode::Scan { r#type: scan_type, filter, candidates } = &request.set {
    let projected_cols = scan_needed_columns(snapshot, &owner, scan_type, &request.members, &request.output, want_hydrate);
    if matches!(set_bounds, Some(SetBounds::Complete)) && *candidates {
      check_scan_candidates(snapshot, &owner, scan_type).await?;
    }
    let (matched_batches, _) = objects_batches(snapshot, &owner, scan_type, filter.as_ref(), projected_cols.as_deref(), maximum).await?;
    if *candidates {
      owner.read_full_base(scan_type, true);
    } else {
      owner.read_materialized(scan_type, matched_batches.clone(), true);
    }
    enrich(snapshot, &owner).await?;
    let reads = read_stats(snapshot, &owner, &request.members).await?;
    return execute_scan_output(
      snapshot,
      &owner,
      scan_type,
      &matched_batches,
      request.output,
      reads,
      want_hydrate,
      started,
      bound_groups,
    )
    .await;
  }

  // General path for composite sets (`Traverse`, `Union`, `Intersect`, `Except`, `Refs`, `Empty`).
  let frame = set_frame(snapshot, &owner, &request.set, set_bounds).await?;
  let set_batches = collect_bounded(frame, maximum, COMPLETE_SET_OVERFLOW).await?;
  enrich(snapshot, &owner).await?;
  let reads = read_stats(snapshot, &owner, &request.members).await?;

  match request.output {
    Output::Page { offset, limit } => {
      let approx: usize = set_batches.iter().map(RecordBatch::num_rows).sum();
      let mut total = 0u64;
      let mut sum = 0u64;
      let mut distinct_types: HashSet<String> = HashSet::new();
      let mut entries: Vec<(&str, &str, &str)> = Vec::with_capacity(approx);

      for batch in &set_batches {
        let n = batch.num_rows();
        if n == 0 { continue; }
        let types_col = batch.column(0).as_ref();
        let ids_col = batch.column(1).as_ref();
        let keys_col = batch.column(2).as_ref();
        for row in 0..n {
          let t = req_str_at(types_col, row)?;
          let id = req_str_at(ids_col, row)?;
          let key = req_str_at(keys_col, row)?;
          total += 1;
          sum = sum.wrapping_add(fnv1a(key));
          if !distinct_types.contains(t) { distinct_types.insert(t.to_owned()); }
          entries.push((key, t, id));
        }
      }

      let page_pairs: Vec<(&str, &str)> = if offset < entries.len() && limit > 0 {
        let end = offset.saturating_add(limit).min(entries.len());
        if end < entries.len() {
          entries.select_nth_unstable_by(end - 1, |a, b| a.0.cmp(b.0));
        }
        entries[..end].sort_unstable_by(|a, b| a.0.cmp(b.0));
        entries[offset..end].iter().map(|&(_, t, id)| (t, id)).collect()
      } else {
        Vec::new()
      };
      let refs: Vec<Value> = page_pairs.iter().map(|&(t, id)| json!({ "type": t, "id": id })).collect();
      let hydrated = if want_hydrate { hydrate_page_rows(snapshot, &owner, &page_pairs).await? } else { None };
      let types: Vec<Value> = distinct_types.into_iter().map(Value::String).collect();
      let mut out = json!({
        "total": total,
        "refs": refs,
        "types": types,
        "membership": format_membership(total, sum),
        "reads": reads,
        "elapsedMs": started.elapsed().as_secs_f64() * 1000.0
      });
      if let Some(items) = hydrated {
        out["hydrated"] = Value::Array(items);
      }
      Ok(out)
    }

    Output::Query { offset, limit, parts, kinds, order } => {
      let mut total = 0u64;
      let mut set_sum = 0u64;
      let mut ids_by_type: HashMap<String, Vec<String>> = HashMap::new();
      for batch in &set_batches {
        let n = batch.num_rows();
        if n == 0 { continue; }
        let types_col = batch.column(0).as_ref();
        let ids_col = batch.column(1).as_ref();
        let keys_col = batch.column(2).as_ref();
        for row in 0..n {
          let t = req_str_at(types_col, row)?;
          let id = req_str_at(ids_col, row)?;
          let key = req_str_at(keys_col, row)?;
          total += 1;
          set_sum = set_sum.wrapping_add(fnv1a(key));
          ids_by_type.entry(t.to_owned()).or_default().push(id.to_owned());
        }
      }

      let covered: HashSet<&str> = parts.iter().map(|part| part.r#type.as_str()).collect();
      for t in ids_by_type.keys() {
        if !covered.contains(t.as_str()) {
          return Err(invalid(format!("No order part for members of \"{t}\"")));
        }
      }

      let mut validated_parts = Vec::with_capacity(parts.len());
      for part in &parts {
        let leading = vec![column("$key"), lit(part.r#type.clone()).alias("$type"), column("$id")];
        let projection = validate_part_projection(snapshot, &owner, part, &kinds, leading)?;
        validated_parts.push((part, projection));
      }
      if !parts.is_empty() {
        for key in &order {
          match kinds.get(&key.name) {
            Some(Kind::String | Kind::Integer | Kind::Number | Kind::Boolean) => {}
            _ => return Err(invalid(format!("Cannot order by {}", key.name))),
          }
        }
      }

      let (refs, hydrated, membership) = if parts.is_empty() || total == 0 {
        let empty_hyd = if want_hydrate { Some(Vec::new()) } else { None };
        (Vec::new(), empty_hyd, format_membership(total, set_sum))
      } else {
        let mut frames = Vec::new();
        for (part, projection) in validated_parts {
          let Some(ids) = ids_by_type.get(&part.r#type) else { continue };
          if ids.is_empty() { continue; }
          frames.push(part_frame_for_ids(snapshot, &owner, part, ids, projection).await?);
        }
        let mut iter = frames.into_iter();
        match iter.next() {
          None => {
            let empty_hyd = if want_hydrate { Some(Vec::new()) } else { None };
            (Vec::new(), empty_hyd, format_membership(total, set_sum))
          }
          Some(first) => {
            let members = iter.try_fold(first, |acc, next| acc.union(next)).map_err(internal)?;
            let member_batches = members.collect().await.map_err(internal)?;
            let member_rows: usize = member_batches.iter().map(RecordBatch::num_rows).sum();
            let mut order_cols: Vec<(usize, Kind, bool)> = Vec::with_capacity(order.len());
            if let Some(first_batch) = member_batches.first() {
              let schema = first_batch.schema();
              for key in &order {
                let col_idx = schema.index_of(&key.name).map_err(internal)?;
                let kind = *kinds.get(&key.name).ok_or_else(|| invalid(format!("Cannot order by {}", key.name)))?;
                order_cols.push((col_idx, kind, key.desc));
              }
            }

            let mut m_count = 0u64;
            let mut m_sum = 0u64;
            let mut scratch = String::with_capacity(64);
            let mut positions: Vec<(usize, usize)> = if offset < member_rows && limit > 0 {
              Vec::with_capacity(member_rows)
            } else {
              Vec::new()
            };

            for (b_idx, batch) in member_batches.iter().enumerate() {
              let n = batch.num_rows();
              if n == 0 { continue; }
              let keys_col = batch.column(0).as_ref();
              for row in 0..n {
                let key = req_str_at(keys_col, row)?;
                let mut h = FNV1A_OFFSET_BASIS;
                fnv1a_update(&mut h, key.as_bytes());
                for &(col_idx, kind, _) in &order_cols {
                  fnv1a_update(&mut h, &[0u8]);
                  fnv1a_update_order_cell(&mut h, &mut scratch, batch.column(col_idx).as_ref(), row, kind)?;
                }
                m_count += 1;
                m_sum = m_sum.wrapping_add(h);
                if offset < member_rows && limit > 0 { positions.push((b_idx, row)); }
              }
            }

            let page_pairs: Vec<(&str, &str)> = if offset < positions.len() && limit > 0 {
              let jtypes: HashMap<String, String> =
                parts.iter().map(|p| (p.r#type.clone(), serde_json::to_string(&p.r#type).unwrap())).collect();
              let mut views = Vec::with_capacity(member_batches.len());
              for batch in &member_batches {
                let mut cols = Vec::with_capacity(order_cols.len());
                for &(col_idx, kind, desc) in &order_cols {
                  cols.push((OrderCol::from_array(batch.column(col_idx).as_ref(), kind)?, desc));
                }
                views.push(BatchSortView {
                  ids: StrCol::from_array(batch.column(2).as_ref())?,
                  types: Some(StrCol::from_array(batch.column(1).as_ref())?),
                  cols,
                });
              }
              let top = sort_query_positions(&views, &jtypes, &mut positions, offset, limit)?;
              let mut pairs = Vec::with_capacity(top.len());
              for (b_idx, row) in top {
                let batch = &member_batches[b_idx];
                let t = req_str_at(batch.column(1).as_ref(), row)?;
                let id = req_str_at(batch.column(2).as_ref(), row)?;
                pairs.push((t, id));
              }
              pairs
            } else {
              Vec::new()
            };
            let refs: Vec<Value> = page_pairs.iter().map(|&(t, id)| json!({ "type": t, "id": id })).collect();
            let hydrated = if want_hydrate { hydrate_page_rows(snapshot, &owner, &page_pairs).await? } else { None };
            (refs, hydrated, format_membership(m_count, m_sum))
          }
        }
      };

      let mut out = json!({
        "total": total,
        "refs": refs,
        "membership": membership,
        "reads": reads,
        "elapsedMs": started.elapsed().as_secs_f64() * 1000.0
      });
      if let Some(items) = hydrated {
        out["hydrated"] = Value::Array(items);
      }
      Ok(out)
    }

    Output::Aggregate { parts, kinds, group_by, metrics } => {
      if parts.is_empty() { return Err(invalid("An aggregation needs a member type")); }
      let mut validated_parts = Vec::with_capacity(parts.len());
      for part in &parts {
        let projection = validate_part_projection(snapshot, &owner, part, &kinds, vec![column("$key")])?;
        validated_parts.push((part, projection));
      }
      let _ = build_aggregate_exprs(&kinds, &metrics)?;
      for g in &group_by {
        if !kinds.contains_key(g) { return Err(invalid(format!("Unknown group column {g}"))); }
      }

      let mut ids_by_type: HashMap<String, Vec<String>> = HashMap::new();
      let mut total_members = 0usize;
      for batch in &set_batches {
        let n = batch.num_rows();
        if n == 0 { continue; }
        let types_col = batch.column(0).as_ref();
        let ids_col = batch.column(1).as_ref();
        for row in 0..n {
          let t = req_str_at(types_col, row)?;
          let id = req_str_at(ids_col, row)?;
          total_members += 1;
          ids_by_type.entry(t.to_owned()).or_default().push(id.to_owned());
        }
      }

      if total_members == 0 {
        return Ok(empty_aggregate_response(&group_by, &metrics, reads, started));
      }

      let mut frames = Vec::new();
      for (part, projection) in validated_parts {
        let Some(ids) = ids_by_type.get(&part.r#type) else { continue };
        if ids.is_empty() { continue; }
        frames.push(part_frame_for_ids(snapshot, &owner, part, ids, projection).await?);
      }
      let mut iter = frames.into_iter();
      let Some(first) = iter.next() else {
        return Ok(empty_aggregate_response(&group_by, &metrics, reads, started));
      };
      let objects = iter.try_fold(first, |acc, next| acc.union(next)).map_err(internal)?;
      finish_aggregate(objects, &group_by, &metrics, reads, started, bound_groups).await
    }
  }
}

/// Single-pass output executor for `SetNode::Scan` operating directly on `matched_batches`
/// with zero redundant DataFusion `LeftSemi` joins for `Page`, `Query`, `Aggregate`, and hydration!
#[allow(clippy::too_many_arguments)]
async fn execute_scan_output(
  snapshot: &Snapshot,
  owner: &Ctx,
  scan_type: &str,
  matched_batches: &Arc<Vec<RecordBatch>>,
  output: Output,
  reads: Vec<Value>,
  want_hydrate: bool,
  started: Instant,
  bound_groups: bool,
) -> Result<Value, Failure> {
  let derived_cols: Vec<String> = owner
    .derived
    .get(scan_type)
    .map(|specs| specs.iter().map(|s| s.column.clone()).collect())
    .unwrap_or_default();

  match output {
    Output::Page { offset, limit } => {
      let approx: usize = matched_batches.iter().map(RecordBatch::num_rows).sum();
      let mut total = 0u64;
      let mut sum = 0u64;
      let mut entries: Vec<(&str, usize, usize)> = Vec::with_capacity(approx);

      for (b_idx, batch) in matched_batches.iter().enumerate() {
        let n = batch.num_rows();
        if n == 0 { continue; }
        let schema = batch.schema();
        let keys_col = batch.column(schema.index_of("$key").map_err(internal)?).as_ref();
        for row in 0..n {
          let key = req_str_at(keys_col, row)?;
          total += 1;
          sum = sum.wrapping_add(fnv1a(key));
          entries.push((key, b_idx, row));
        }
      }

      let page_locs: Vec<(usize, usize)> = if offset < entries.len() && limit > 0 {
        let end = offset.saturating_add(limit).min(entries.len());
        if end < entries.len() {
          entries.select_nth_unstable_by(end - 1, |a, b| a.0.cmp(b.0));
        }
        entries[..end].sort_unstable_by(|a, b| a.0.cmp(b.0));
        entries[offset..end].iter().map(|&(_, b_idx, row)| (b_idx, row)).collect()
      } else {
        Vec::new()
      };
      let mut refs = Vec::with_capacity(page_locs.len());
      let mut page_ids = Vec::with_capacity(page_locs.len());
      for &(b_idx, row) in &page_locs {
        let batch = &matched_batches[b_idx];
        let id = req_str_at(batch.column(batch.schema().index_of("$id").map_err(internal)?).as_ref(), row)?;
        page_ids.push(id);
        refs.push(json!({ "type": scan_type, "id": id }));
      }
      let hydrated = if want_hydrate {
        let has_raw = matched_batches
          .first()
          .is_some_and(|b| b.schema().index_of("__raw_json").is_ok() && b.schema().index_of("$revision").is_ok());
        if has_raw {
          hydrate_from_batches(scan_type, matched_batches, &page_locs, &derived_cols)?
        } else if !owner.scenario_overlays_type(scan_type)
          && derived_cols.is_empty()
          && let Ok(Some((_, store))) = single_active_owner_store(snapshot, owner, scan_type)
        {
          hydrate_from_single_owner(store, scan_type, &page_ids)?
        } else {
          let pairs: Vec<(&str, &str)> = page_ids.iter().map(|&id| (scan_type, id)).collect();
          hydrate_page_rows(snapshot, owner, &pairs).await?
        }
      } else {
        None
      };
      let types: Vec<Value> = if total > 0 { vec![Value::String(scan_type.to_owned())] } else { Vec::new() };
      let mut out = json!({
        "total": total,
        "refs": refs,
        "types": types,
        "membership": format_membership(total, sum),
        "reads": reads,
        "elapsedMs": started.elapsed().as_secs_f64() * 1000.0
      });
      if let Some(items) = hydrated {
        out["hydrated"] = Value::Array(items);
      }
      Ok(out)
    }

    Output::Query { offset, limit, parts, kinds, order } => {
      let total_usize: usize = matched_batches.iter().map(RecordBatch::num_rows).sum();
      let total = total_usize as u64;

      if total > 0 && !parts.iter().any(|p| p.r#type == scan_type) {
        return Err(invalid(format!("No order part for members of \"{scan_type}\"")));
      }

      // Always validate all parts and order keys even when total == 0 so invalid plans fail consistently.
      let mut validated_parts = Vec::with_capacity(parts.len());
      for part in &parts {
        let leading = vec![column("$key"), lit(part.r#type.clone()).alias("$type"), column("$id")];
        let projection = validate_part_projection(snapshot, owner, part, &kinds, leading)?;
        validated_parts.push((part, projection));
      }
      if !parts.is_empty() {
        for key in &order {
          match kinds.get(&key.name) {
            Some(Kind::String | Kind::Integer | Kind::Number | Kind::Boolean) => {}
            _ => return Err(invalid(format!("Cannot order by {}", key.name))),
          }
        }
      }

      let (refs, hydrated, membership) = if parts.is_empty() || total == 0 {
        let mut set_sum = 0u64;
        if total > 0 {
          for batch in matched_batches.iter() {
            let n = batch.num_rows();
            if n == 0 { continue; }
            let keys_col = batch.column(batch.schema().index_of("$key").map_err(internal)?).as_ref();
            for row in 0..n { set_sum = set_sum.wrapping_add(fnv1a(req_str_at(keys_col, row)?)); }
          }
        }
        let empty_hyd = if want_hydrate { Some(Vec::new()) } else { None };
        (Vec::new(), empty_hyd, format_membership(total, set_sum))
      } else {
        let (scan_part, scan_proj) = validated_parts
          .into_iter()
          .find(|(p, _)| p.r#type == scan_type)
          .ok_or_else(|| invalid(format!("No order part for members of \"{scan_type}\"")))?;

        let first_schema = matched_batches[0].schema();
        // Check if every order key can be read directly from `matched_batches` (no cell policy or type cast).
        let mut direct_order: Option<Vec<(Option<usize>, Kind, bool)>> = Some(Vec::with_capacity(order.len()));
        for key in &order {
          let target_kind = *kinds.get(&key.name).ok_or_else(|| invalid(format!("Cannot order by {}", key.name)))?;
          let Some(pf) = scan_part.fields.iter().find(|f| f.name == key.name) else {
            direct_order = None;
            break;
          };
          if pf.policy.is_some() {
            direct_order = None;
            break;
          }
          let col_opt = match &pf.column {
            None => None,
            Some(_) if pf.hidden => None,
            Some(col_name) => {
              let Ok(idx) = first_schema.index_of(col_name) else {
                direct_order = None;
                break;
              };
              if first_schema.field(idx).data_type() != &data_type(target_kind) {
                direct_order = None;
                break;
              }
              Some(idx)
            }
          };
          if let Some(ref mut v) = direct_order {
            v.push((col_opt, target_kind, key.desc));
          }
        }

        if let Some(order_spec) = direct_order {
          // ZERO-DATAFUSION direct sort, membership digest, and hydration directly on `matched_batches`!
          let id_idx = first_schema.index_of("$id").map_err(internal)?;
          let key_idx = first_schema.index_of("$key").map_err(internal)?;
          let mut m_count = 0u64;
          let mut m_sum = 0u64;
          let mut scratch = String::with_capacity(64);
          let need_page = offset < total_usize && limit > 0;
          let mut positions: Vec<(usize, usize)> = if need_page { Vec::with_capacity(total_usize) } else { Vec::new() };

          for (b_idx, batch) in matched_batches.iter().enumerate() {
            let n = batch.num_rows();
            if n == 0 { continue; }
            let keys_col = batch.column(key_idx).as_ref();
            for row in 0..n {
              let key = req_str_at(keys_col, row)?;
              let mut h = FNV1A_OFFSET_BASIS;
              fnv1a_update(&mut h, key.as_bytes());
              for &(col_opt, kind, _) in &order_spec {
                fnv1a_update(&mut h, &[0u8]);
                match col_opt {
                  Some(col_idx) => fnv1a_update_order_cell(&mut h, &mut scratch, batch.column(col_idx).as_ref(), row, kind)?,
                  None => fnv1a_update(&mut h, &[1u8]),
                }
              }
              m_count += 1;
              m_sum = m_sum.wrapping_add(h);
              if need_page { positions.push((b_idx, row)); }
            }
          }

          let top_locs = if need_page {
            let empty_jtypes = HashMap::new();
            let mut views = Vec::with_capacity(matched_batches.len());
            for batch in matched_batches.iter() {
              let mut cols = Vec::with_capacity(order_spec.len());
              for &(col_opt, kind, desc) in &order_spec {
                let oc = match col_opt {
                  Some(idx) => OrderCol::from_array(batch.column(idx).as_ref(), kind)?,
                  None => OrderCol::AlwaysNull,
                };
                cols.push((oc, desc));
              }
              views.push(BatchSortView {
                ids: StrCol::from_array(batch.column(id_idx).as_ref())?,
                types: None,
                cols,
              });
            }
            sort_query_positions(&views, &empty_jtypes, &mut positions, offset, limit)?
          } else {
            Vec::new()
          };

          let mut refs = Vec::with_capacity(top_locs.len());
          let mut page_ids = Vec::with_capacity(top_locs.len());
          for &(b_idx, row) in &top_locs {
            let batch = &matched_batches[b_idx];
            let id = req_str_at(batch.column(id_idx).as_ref(), row)?;
            page_ids.push(id);
            refs.push(json!({ "type": scan_type, "id": id }));
          }
          let hydrated = if want_hydrate {
            let has_raw = matched_batches
              .first()
              .is_some_and(|b| b.schema().index_of("__raw_json").is_ok() && b.schema().index_of("$revision").is_ok());
            if has_raw {
              hydrate_from_batches(scan_type, matched_batches, &top_locs, &derived_cols)?
            } else if !owner.scenario_overlays_type(scan_type)
              && derived_cols.is_empty()
              && let Ok(Some((_, store))) = single_active_owner_store(snapshot, owner, scan_type)
            {
              hydrate_from_single_owner(store, scan_type, &page_ids)?
            } else {
              let pairs: Vec<(&str, &str)> = page_ids.iter().map(|&id| (scan_type, id)).collect();
              hydrate_page_rows(snapshot, owner, &pairs).await?
            }
          } else {
            None
          };
          (refs, hydrated, format_membership(m_count, m_sum))
        } else {
          // Order key has a cell policy or type cast: project ONLY the already-filtered `matched_batches` (no LeftSemi join!).
          let tbl = table_of(first_schema, matched_batches.as_ref().clone())?;
          let member_batches = snapshot
            .ctx
            .read_table(tbl)
            .map_err(internal)?
            .select(scan_proj)
            .map_err(internal)?
            .collect()
            .await
            .map_err(internal)?;
          let member_rows: usize = member_batches.iter().map(RecordBatch::num_rows).sum();
          let mut order_cols: Vec<(usize, Kind, bool)> = Vec::with_capacity(order.len());
          if let Some(first_batch) = member_batches.first() {
            let schema = first_batch.schema();
            for key in &order {
              let col_idx = schema.index_of(&key.name).map_err(internal)?;
              let kind = *kinds.get(&key.name).ok_or_else(|| invalid(format!("Cannot order by {}", key.name)))?;
              order_cols.push((col_idx, kind, key.desc));
            }
          }
          let mut m_count = 0u64;
          let mut m_sum = 0u64;
          let mut scratch = String::with_capacity(64);
          let need_page = offset < member_rows && limit > 0;
          let mut positions: Vec<(usize, usize)> = if need_page { Vec::with_capacity(member_rows) } else { Vec::new() };
          for (b_idx, batch) in member_batches.iter().enumerate() {
            let n = batch.num_rows();
            if n == 0 { continue; }
            let keys_col = batch.column(0).as_ref();
            for row in 0..n {
              let key = req_str_at(keys_col, row)?;
              let mut h = FNV1A_OFFSET_BASIS;
              fnv1a_update(&mut h, key.as_bytes());
              for &(col_idx, kind, _) in &order_cols {
                fnv1a_update(&mut h, &[0u8]);
                fnv1a_update_order_cell(&mut h, &mut scratch, batch.column(col_idx).as_ref(), row, kind)?;
              }
              m_count += 1;
              m_sum = m_sum.wrapping_add(h);
              if need_page { positions.push((b_idx, row)); }
            }
          }
          let page_pairs: Vec<(&str, &str)> = if need_page {
            let empty_jtypes = HashMap::new();
            let mut views = Vec::with_capacity(member_batches.len());
            for batch in &member_batches {
              let mut cols = Vec::with_capacity(order_cols.len());
              for &(col_idx, kind, desc) in &order_cols {
                cols.push((OrderCol::from_array(batch.column(col_idx).as_ref(), kind)?, desc));
              }
              views.push(BatchSortView {
                ids: StrCol::from_array(batch.column(2).as_ref())?,
                types: None,
                cols,
              });
            }
            let top = sort_query_positions(&views, &empty_jtypes, &mut positions, offset, limit)?;
            top
              .into_iter()
              .map(|(b_idx, row)| Ok((scan_type, req_str_at(member_batches[b_idx].column(2).as_ref(), row)?)))
              .collect::<Result<Vec<_>, Failure>>()?
          } else {
            Vec::new()
          };
          let refs: Vec<Value> = page_pairs.iter().map(|&(t, id)| json!({ "type": t, "id": id })).collect();
          let hydrated = if want_hydrate { hydrate_page_rows(snapshot, owner, &page_pairs).await? } else { None };
          (refs, hydrated, format_membership(m_count, m_sum))
        }
      };

      let mut out = json!({
        "total": total,
        "refs": refs,
        "membership": membership,
        "reads": reads,
        "elapsedMs": started.elapsed().as_secs_f64() * 1000.0
      });
      if let Some(items) = hydrated {
        out["hydrated"] = Value::Array(items);
      }
      Ok(out)
    }

    Output::Aggregate { parts, kinds, group_by, metrics } => {
      if parts.is_empty() { return Err(invalid("An aggregation needs a member type")); }
      let mut validated_parts = Vec::with_capacity(parts.len());
      for part in &parts {
        let projection = validate_part_projection(snapshot, owner, part, &kinds, vec![column("$key")])?;
        validated_parts.push((part, projection));
      }
      let _ = build_aggregate_exprs(&kinds, &metrics)?;
      for g in &group_by {
        if !kinds.contains_key(g) { return Err(invalid(format!("Unknown group column {g}"))); }
      }

      let total_members: usize = matched_batches.iter().map(RecordBatch::num_rows).sum();
      if total_members == 0 {
        return Ok(empty_aggregate_response(&group_by, &metrics, reads, started));
      }
      let Some((_, scan_proj)) = validated_parts.into_iter().find(|(p, _)| p.r#type == scan_type) else {
        return Ok(empty_aggregate_response(&group_by, &metrics, reads, started));
      };
      // Project & aggregate directly over the already-filtered `matched_batches` (eliminates full re-scan + LeftSemi join!).
      let schema = matched_batches[0].schema();
      let tbl = table_of(schema, matched_batches.as_ref().clone())?;
      let projected = snapshot.ctx.read_table(tbl).map_err(internal)?.select(scan_proj).map_err(internal)?;
      finish_aggregate(projected, &group_by, &metrics, reads, started, bound_groups).await
    }
  }
}

fn build_aggregate_exprs(kinds: &HashMap<String, Kind>, metrics: &[crate::types::Metric]) -> Result<Vec<Expr>, Failure> {
  let mut aggregates = vec![min(column("$key")).alias("$first"), count(lit(1i64)).alias("$count")];
  for m in metrics {
    let target = || {
      m.column
        .as_ref()
        .filter(|c| kinds.contains_key(*c))
        .map(|c| column(c))
        .ok_or_else(|| invalid(format!("Metric {} needs a loaded column", m.name)))
    };
    aggregates.push(
      match (m.op.as_str(), &m.column) {
        ("count", None) => count(lit(1i64)),
        ("count", Some(_)) => count(target()?),
        ("sum", _) => sum(target()?),
        ("min", _) => min(target()?),
        ("max", _) => max(target()?),
        ("avg", _) => avg(target()?),
        (other, _) => return Err(invalid(format!("Unknown metric {other}"))),
      }
      .alias(format!("m:{}", m.name)),
    );
  }
  Ok(aggregates)
}

fn empty_aggregate_response(
  group_by: &[String],
  metrics: &[crate::types::Metric],
  reads: Vec<Value>,
  started: Instant,
) -> Value {
  let items = if group_by.is_empty() {
    let values: Map<String, Value> = metrics
      .iter()
      .map(|m| (m.name.clone(), if m.op == "count" { json!(0) } else { Value::Null }))
      .collect();
    vec![json!({ "group": {}, "metrics": values })]
  } else {
    Vec::new()
  };
  json!({
    "count": 0,
    "items": items,
    "reads": reads,
    "elapsedMs": started.elapsed().as_secs_f64() * 1000.0
  })
}

async fn finish_aggregate(
  objects: DataFrame,
  group_by: &[String],
  metrics: &[crate::types::Metric],
  reads: Vec<Value>,
  started: Instant,
  bound_groups: bool,
) -> Result<Value, Failure> {
  let mut aggregates = vec![min(column("$key")).alias("$first"), count(lit(1i64)).alias("$count")];
  for m in metrics {
    let expr = match (m.op.as_str(), &m.column) {
      ("count", None) => count(lit(1i64)),
      ("count", Some(c)) => count(column(c)),
      ("sum", Some(c)) => sum(column(c)),
      ("min", Some(c)) => min(column(c)),
      ("max", Some(c)) => max(column(c)),
      ("avg", Some(c)) => avg(column(c)),
      (other, _) => return Err(invalid(format!("Unknown metric {other}"))),
    };
    aggregates.push(expr.alias(format!("m:{}", m.name)));
  }
  let grouped = objects
    .aggregate(group_by.iter().map(|g| column(g)).collect(), aggregates)
    .map_err(internal)?
    .sort(vec![column("$first").sort(true, false)])
    .map_err(internal)?;

  let batches = collect_bounded(grouped, bound_groups.then_some(AGGREGATE_GROUP_LIMIT), "object set exceeds the aggregate group limit").await?;
  let mut total = 0i64;
  let mut items = Vec::with_capacity(batches.iter().map(RecordBatch::num_rows).sum());
  for batch in &batches {
    let n = batch.num_rows();
    if n == 0 { continue; }
    let schema = batch.schema();
    let count_idx = schema.index_of("$count").map_err(internal)?;
    let group_indices: Vec<(&str, usize)> = group_by
      .iter()
      .map(|g| Ok((g.as_str(), schema.index_of(g).map_err(internal)?)))
      .collect::<Result<_, Failure>>()?;
    let metric_indices: Vec<(&str, usize)> = metrics
      .iter()
      .map(|m| Ok((m.name.as_str(), schema.index_of(&format!("m:{}", m.name)).map_err(internal)?)))
      .collect::<Result<_, Failure>>()?;

    let count_col = batch.column(count_idx).as_ref();
    for row in 0..n {
      total += i64_at(count_col, row)?.unwrap_or(0);
      let mut group = Map::with_capacity(group_indices.len());
      for &(name, idx) in &group_indices {
        group.insert(name.to_owned(), array_value_to_json(batch.column(idx).as_ref(), row)?);
      }
      let mut values = Map::with_capacity(metric_indices.len());
      for &(name, idx) in &metric_indices {
        let col = batch.column(idx).as_ref();
        if !col.is_null(row)
          && matches!(col.data_type(), DataType::Float64 | DataType::Float32)
          && let Some(v) = f64_at(col, row)?
          && !v.is_finite()
        {
          return Err(fallback("numeric aggregation overflow"));
        }
        values.insert(name.to_owned(), array_value_to_json(col, row)?);
      }
      items.push(json!({ "group": group, "metrics": values }));
    }
  }
  Ok(json!({
    "count": total,
    "items": items,
    "reads": reads,
    "elapsedMs": started.elapsed().as_secs_f64() * 1000.0
  }))
}

/// Helper kept for compatibility with any caller needing optional string extraction.
#[allow(dead_code)]
pub fn optional_str(array: &dyn datafusion::arrow::array::Array, row: usize) -> Result<Option<&str>, Failure> {
  str_at(array, row)
}
