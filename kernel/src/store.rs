//! Owner-partitioned in-memory storage, initial projection loading, per-owner compaction, and memory budget enforcement.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringBuilder, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::JoinType;
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
use futures_util::{pin_mut, TryStreamExt};
use serde_json::Value;
use tokio_postgres::IsolationLevel;

use crate::arrow_util::{
  collect_string_list_cell, empty_table, i64_at, req_str_at, str_at, strings_table, table_of, ObjectBuilder,
  BUILDER_BASE_OVERHEAD,
};
use crate::fulltext::FullTextIndex;
use crate::pg::{PgOpError, PgPool};
use crate::server::AppState;
use crate::spatial::{decode_geopoint, IndexedSpatialPoint, RowLoc, SpatialTree};
use crate::types::{
  column, edge_schema, internal, invalid, kernel_env, object_schema, over_budget, partitions, quote, strings_schema,
  Failure, Kind, LoadRequest, ProcessLogDef, TypeDef, BATCH,
};

/// Estimated heap overhead per `changed` entry (BTreeMap node + key + optional JSON value).
const CHANGED_ENTRY_OVERHEAD: usize = 96;

/// Changed rows past which an owner's changes for a type or link are folded into its base rows:
/// at least this many, or a sixteenth of that owner's base rows. `FOUNDRY_KERNEL_COMPACT` / `EIGOS_KERNEL_COMPACT` overrides it.
pub fn compact_limit() -> usize {
  kernel_env("COMPACT").and_then(|v| v.parse().ok()).unwrap_or(4096)
}

/// Optional memory budget in bytes from `FOUNDRY_KERNEL_MAX_BYTES` / `MDN_FOUNDRY_KERNEL_MAX_BYTES` / `EIGOS_KERNEL_MAX_BYTES`.
pub fn max_bytes() -> Option<usize> {
  kernel_env("MAX_BYTES")
    .and_then(|v| v.parse::<usize>().ok())
    .filter(|&v| v > 0)
}

/// True when `FOUNDRY_KERNEL_LAZY_OWNERS` (`1` / `true`) enables demand-paged owner loading on `/load`
/// so multi-tenant deployments whose total DB exceeds `FOUNDRY_KERNEL_MAX_BYTES` page hot owners in/out via LRU.
pub fn lazy_owners_enabled() -> bool {
  kernel_env("LAZY_OWNERS")
    .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
}

/// Checks whether `table` in `schema_quoted` has a non-dropped column named `col`.
pub async fn table_has_column(
  tx: &tokio_postgres::Transaction<'_>,
  schema_quoted: &str,
  table: &str,
  col: &str,
) -> Result<bool, tokio_postgres::Error> {
  let rel = format!("{schema_quoted}.{table}");
  let row = tx
    .query_one(
      "SELECT EXISTS (
         SELECT 1 FROM pg_catalog.pg_attribute
          WHERE attrelid = pg_catalog.to_regclass($1::text)
            AND attname = $2
            AND NOT attisdropped
       )",
      &[&rel, &col],
    )
    .await?;
  Ok(row.get(0))
}

/// Builds per-column pure-Rust STR R-trees from one owner's Arrow batches for any `Kind::Geopoint` column,
/// storing native `(f64, f64)` coordinates alongside direct `(batch_idx, row_idx)` locations and interned CRS tags.
pub fn build_spatial_from_batches(def: &TypeDef, batches: &[RecordBatch]) -> Result<HashMap<String, Arc<SpatialTree>>, Failure> {
  let geo_cols: Vec<&str> = def.columns.iter().filter(|c| c.kind == Kind::Geopoint).map(|c| c.name.as_str()).collect();
  if geo_cols.is_empty() { return Ok(HashMap::new()); }
  let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
  let mut by_col: HashMap<&str, (Vec<String>, Vec<IndexedSpatialPoint>)> = geo_cols
    .iter()
    .map(|&c| (c, (Vec::new(), Vec::with_capacity(total_rows))))
    .collect();
  for (b_idx, batch) in batches.iter().enumerate() {
    if batch.num_rows() == 0 { continue; }
    let batch_idx = u32::try_from(b_idx).map_err(internal)?;
    let schema = batch.schema();
    let id_col = batch.column(schema.index_of("$id").map_err(internal)?).as_ref();
    for &col_name in &geo_cols {
      let Ok(col_idx) = schema.index_of(col_name) else { continue };
      let col = batch.column(col_idx).as_ref();
      let (crs_values, pts) = by_col.get_mut(col_name).unwrap();
      for row in 0..batch.num_rows() {
        let Some(raw) = str_at(col, row)? else { continue };
        let Some((crs, lat, lng)) = decode_geopoint(raw) else { continue };
        let crs_idx = match crs_values.iter().position(|c| c == crs) {
          Some(idx) => idx as u16,
          None => {
            let idx = crs_values.len() as u16;
            crs_values.push(crs.to_owned());
            idx
          }
        };
        pts.push(IndexedSpatialPoint {
          id: req_str_at(id_col, row)?.to_owned(),
          lat,
          lng,
          batch_idx,
          row_idx: row as u32,
          crs_idx,
        });
      }
    }
  }
  Ok(
    by_col
      .into_iter()
      .map(|(c, (crs_values, pts))| (c.to_owned(), Arc::new(SpatialTree::build_indexed(crs_values, pts))))
      .collect(),
  )
}

/// Builds per-column pure-Rust inverted BM25 full-text indexes from one owner's Arrow batches
/// for every `Kind::String` column (parallel to `build_spatial_from_batches`).
pub fn build_fulltext_from_batches(def: &TypeDef, batches: &[RecordBatch]) -> Result<Arc<FullTextIndex>, Failure> {
  Ok(Arc::new(FullTextIndex::build_from_batches(def, batches)?))
}

/// Precomputed base-partition security metadata for O(1) `read_stats` on unfiltered base scans.
#[derive(Clone, Default, Debug)]
pub struct BaseReadMeta {
  pub max_rank: Option<i64>,
  pub compartments: Arc<Vec<String>>,
  pub present_classified: Arc<Vec<String>>,
}

/// Computes `BaseReadMeta` in a single pass over one owner's base batches.
pub fn compute_base_read_meta(def: &TypeDef, batches: &[RecordBatch]) -> Result<BaseReadMeta, Failure> {
  if def.classification.is_none() && def.classified_fields.is_empty() {
    return Ok(BaseReadMeta::default());
  }
  let mut max_rank: Option<i64> = None;
  let mut compartments = BTreeSet::new();
  let mut present_classified = BTreeSet::new();
  for batch in batches {
    let n = batch.num_rows();
    if n == 0 { continue; }
    let schema = batch.schema();
    if def.classification.is_some() {
      if let Ok(r_idx) = schema.index_of("$rank") {
        let arr = batch.column(r_idx).as_ref();
        for row in 0..n {
          if let Some(v) = i64_at(arr, row)? {
            max_rank = Some(max_rank.map_or(v, |m| m.max(v)));
          }
        }
      }
      if let Ok(c_idx) = schema.index_of("$compartments") {
        let arr = batch.column(c_idx).as_ref();
        for row in 0..n {
          collect_string_list_cell(arr, row, &mut compartments)?;
        }
      }
    }
    if !def.classified_fields.is_empty()
      && let Ok(pc_idx) = schema.index_of("$present_classified")
    {
      let arr = batch.column(pc_idx).as_ref();
      for row in 0..n {
        collect_string_list_cell(arr, row, &mut present_classified)?;
      }
    }
  }
  Ok(BaseReadMeta {
    max_rank,
    compartments: Arc::new(compartments.into_iter().collect()),
    present_classified: Arc::new(present_classified.into_iter().collect()),
  })
}

/// One live delta entry in `OwnerTypeStore.changed`: revision, parsed JSON value, and serialized JSON text.
#[derive(Clone, Debug)]
pub struct ChangedRow {
  pub revision: i64,
  pub properties: Value,
  pub raw_json: String,
}

impl ChangedRow {
  pub fn new(revision: i64, properties: Value, raw_json: Option<String>) -> Self {
    let raw_json = raw_json.unwrap_or_else(|| serde_json::to_string(&properties).unwrap_or_else(|_| "{}".to_string()));
    Self { revision, properties, raw_json }
  }
}

/// One owner's rows of one object type: base batches plus incremental changes since last load/compaction.
#[derive(Clone)]
pub struct OwnerTypeStore {
  pub base: Arc<MemTable>,
  /// Direct zero-copy handles to the exact base batches indexed by `spatial` (`(batch_idx, row_idx)`).
  pub base_batches: Arc<Vec<RecordBatch>>,
  pub base_rows: usize,
  pub base_bytes: usize,
  /// Precomputed `$rank`, `$compartments`, and `$present_classified` over `base_batches`.
  pub base_meta: BaseReadMeta,
  /// Changed rows since last compaction, keyed by object `$id`; `None` represents a deletion.
  pub changed: Arc<BTreeMap<String, Option<ChangedRow>>>,
  /// The changed keys (`$cid`) and the changed rows that currently exist; `None` while `changed` is empty.
  pub overlay: Option<(Arc<MemTable>, Arc<MemTable>)>,
  /// Direct handle to the single live changed `RecordBatch` (same buffers as `overlay.1`).
  pub overlay_live: Option<RecordBatch>,
  pub overlay_bytes: usize,
  /// Pure-Rust STR R-tree spatial index per `Kind::Geopoint` column over `base_batches` (or `overlay_live` when `base_rows == 0`).
  pub spatial: HashMap<String, Arc<SpatialTree>>,
  /// Pure-Rust inverted BM25 full-text index per `Kind::String` column over `base_batches` (or `overlay_live` when `base_rows == 0`).
  pub fulltext: Arc<FullTextIndex>,
}

impl OwnerTypeStore {
  pub fn empty(empty_base: Arc<MemTable>) -> Self {
    Self {
      base: empty_base,
      base_batches: Arc::default(),
      base_rows: 0,
      base_bytes: 0,
      base_meta: BaseReadMeta::default(),
      changed: Arc::default(),
      overlay: None,
      overlay_live: None,
      overlay_bytes: 0,
      spatial: HashMap::new(),
      fulltext: Arc::default(),
    }
  }

  /// Constructs an `OwnerTypeStore` from finalized base Arrow batches, building spatial + full-text indexes and `BaseReadMeta`.
  pub fn from_base_batches(def: &TypeDef, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<Self, Failure> {
    let base_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let base_bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    let spatial = build_spatial_from_batches(def, &batches)?;
    let fulltext = build_fulltext_from_batches(def, &batches)?;
    let base_meta = compute_base_read_meta(def, &batches)?;
    let base_batches = Arc::new(batches);
    let base = table_of(schema, base_batches.as_ref().clone())?;
    Ok(Self {
      base,
      base_batches,
      base_rows,
      base_bytes,
      base_meta,
      changed: Arc::default(),
      overlay: None,
      overlay_live: None,
      overlay_bytes: 0,
      spatial,
      fulltext,
    })
  }

  pub fn bytes(&self) -> usize { self.base_bytes.saturating_add(self.overlay_bytes) }

  /// Takes matching rows directly from `base_batches` (or `overlay_live` when `base_rows == 0`) by `(batch_idx, row_idx)`.
  pub fn take_indexed_locs(&self, mut locs: Vec<RowLoc>) -> Result<Vec<RecordBatch>, Failure> {
    if locs.is_empty() {
      return Ok(Vec::new());
    }
    locs.sort_unstable();
    let source_slice: &[RecordBatch] = if self.base_rows == 0 {
      match &self.overlay_live {
        Some(batch) => std::slice::from_ref(batch),
        None => return Ok(Vec::new()),
      }
    } else {
      self.base_batches.as_slice()
    };
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < locs.len() {
      let b_idx = locs[i].batch_idx as usize;
      let mut j = i + 1;
      while j < locs.len() && locs[j].batch_idx as usize == b_idx {
        j += 1;
      }
      let indices = UInt32Array::from_iter_values(locs[i..j].iter().map(|loc| loc.row_idx));
      let taken = take_record_batch(&source_slice[b_idx], &indices).map_err(internal)?;
      if taken.num_rows() > 0 {
        out.push(taken);
      }
      i = j;
    }
    Ok(out)
  }

  /// Rebuilds ONLY this owner's overlay tables from its `changed` delta map.
  pub fn refresh(&mut self, def: &TypeDef, schema: &SchemaRef, ranks: &HashMap<String, i64>) -> Result<(), Failure> {
    if self.changed.is_empty() {
      self.overlay = None;
      self.overlay_live = None;
      self.overlay_bytes = 0;
      if self.base_rows == 0 {
        self.spatial.clear();
        self.fulltext = Arc::default();
      }
      return Ok(());
    }
    let mut ids = StringBuilder::new();
    let mut builder = ObjectBuilder::new(def);
    let mut delta_heap = 0usize;
    for (id, row) in self.changed.iter() {
      ids.append_value(id);
      delta_heap = delta_heap.saturating_add(CHANGED_ENTRY_OVERHEAD).saturating_add(id.len());
      if let Some(entry) = row {
        delta_heap = delta_heap.saturating_add(entry.raw_json.len());
        builder.push_with_raw(def, id, entry.revision, &entry.properties, Some(entry.raw_json.as_str()), ranks);
      }
    }
    let live = builder.finish(schema.clone())?;
    let live_bytes = live.get_array_memory_size();
    let (keys_table, keys_bytes) = strings_table(strings_schema(&["$cid"]), vec![ids])?;
    let live_table = Arc::new(MemTable::try_new(schema.clone(), vec![vec![live.clone()]]).map_err(internal)?);
    if self.base_rows == 0 {
      self.spatial = build_spatial_from_batches(def, std::slice::from_ref(&live))?;
      self.fulltext = build_fulltext_from_batches(def, std::slice::from_ref(&live))?;
    }
    self.overlay = Some((keys_table, live_table));
    self.overlay_live = Some(live);
    self.overlay_bytes = keys_bytes.saturating_add(live_bytes).saturating_add(delta_heap);
    Ok(())
  }
}

/// One type's rows partitioned strictly by owner.
#[derive(Clone)]
pub struct TypeStore {
  pub def: Arc<TypeDef>,
  pub schema: SchemaRef,
  pub empty: Arc<MemTable>,
  pub owners: HashMap<String, OwnerTypeStore>,
}

/// One owner's edges of one link type.
#[derive(Clone)]
pub struct OwnerLinkStore {
  pub base: Arc<MemTable>,
  pub base_rows: usize,
  pub base_bytes: usize,
  /// Changed edges `(from_id, to_id)` -> `Some((from_scope, to_scope))` (linked) or `None` (unlinked).
  pub changed: Arc<BTreeMap<(String, String), Option<(String, String)>>>,
  /// Changed keys (`$cfrom`, `$cto`) and live changed edges (`from_id`, `to_id`, `from_scope`, `to_scope`).
  pub overlay: Option<(Arc<MemTable>, Arc<MemTable>)>,
  pub overlay_bytes: usize,
}

impl OwnerLinkStore {
  pub fn empty(empty_base: Arc<MemTable>) -> Self {
    Self { base: empty_base, base_rows: 0, base_bytes: 0, changed: Arc::default(), overlay: None, overlay_bytes: 0 }
  }

  pub fn bytes(&self) -> usize { self.base_bytes.saturating_add(self.overlay_bytes) }

  /// Rebuilds ONLY this owner's link overlay tables from its `changed` delta map.
  pub fn refresh(&mut self) -> Result<(), Failure> {
    if self.changed.is_empty() {
      self.overlay = None;
      self.overlay_bytes = 0;
      return Ok(());
    }
    let (mut froms, mut tos) = (StringBuilder::new(), StringBuilder::new());
    let (mut live_froms, mut live_tos, mut live_from_scopes, mut live_to_scopes) =
      (StringBuilder::new(), StringBuilder::new(), StringBuilder::new(), StringBuilder::new());
    for ((from, to), present) in self.changed.iter() {
      froms.append_value(from);
      tos.append_value(to);
      if let Some((from_scope, to_scope)) = present {
        live_froms.append_value(from);
        live_tos.append_value(to);
        live_from_scopes.append_value(from_scope);
        live_to_scopes.append_value(to_scope);
      }
    }
    let (keys_table, keys_bytes) = strings_table(strings_schema(&["$cfrom", "$cto"]), vec![froms, tos])?;
    let (live_table, live_bytes) = strings_table(
      edge_schema(),
      vec![live_froms, live_tos, live_from_scopes, live_to_scopes],
    )?;
    self.overlay = Some((keys_table, live_table));
    self.overlay_bytes = keys_bytes
      .saturating_add(live_bytes)
      .saturating_add(self.changed.len().saturating_mul(CHANGED_ENTRY_OVERHEAD));
    Ok(())
  }
}

/// One link's edges partitioned strictly by owner.
#[derive(Clone)]
pub struct LinkStore {
  pub empty: Arc<MemTable>,
  pub owners: HashMap<String, OwnerLinkStore>,
}

/// One immutable version of a loaded projection.
/// Applying commits clones only the touched type/link `Arc`s and the single touched owner's delta map.
#[derive(Clone)]
pub struct Snapshot {
  pub ctx: SessionContext,
  pub request: Arc<LoadRequest>,
  pub kinds: HashMap<String, HashMap<String, Kind>>,
  pub classified: HashSet<String>,
  pub classified_fields: HashSet<String>,
  pub links: Vec<String>,
  pub process_logs: Vec<(ProcessLogDef, HashSet<String>)>,
  pub types: HashMap<String, Arc<TypeStore>>,
  pub edges: HashMap<String, Arc<LinkStore>>,
  /// The last commit applied for each owner: the rows reflect it and every earlier commit of that owner.
  pub applied: HashMap<String, i64>,
  /// Database storage identity UUID recorded when the snapshot was loaded, preventing cross-database checkpoint reuse.
  pub storage_identity: Option<String>,
  /// True when PostgreSQL Row-Level Security was active on `objects` during initial `/load`, requiring lazy per-scope loads.
  pub rls_restricted: bool,
  /// True when demand-paged owner tiering (`FOUNDRY_KERNEL_LAZY_OWNERS=1`) deferred bulk owner ingestion at `/load`.
  pub lazy_tiering: bool,
  /// Owner/organization/shared scopes whose current state is resident in memory.
  pub loaded_scopes: HashSet<String>,
  /// Cold scopes previously resident in memory that were evicted under `FOUNDRY_KERNEL_MAX_BYTES` pressure.
  pub evicted_scopes: HashSet<String>,
  pub objects: usize,
  pub edge_count: usize,
  pub bytes: usize,
}

impl Snapshot {
  /// True when `scope` is currently not resident in memory and must be fetched on demand before querying.
  pub fn scope_needs_load(&self, scope: &str) -> bool {
    self.evicted_scopes.contains(scope)
      || ((self.rls_restricted || self.lazy_tiering) && !self.loaded_scopes.contains(scope))
  }
  /// Returns ONE owner's current rows of `kind`, directly addressing that owner's partition with zero cross-tenant scanning.
  pub fn object_rows_for(&self, kind: &str, owner: &str) -> Result<DataFrame, Failure> {
    let store = self.types.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
    let Some(owner_store) = store.owners.get(owner) else {
      return self.ctx.read_table(store.empty.clone()).map_err(internal);
    };
    if owner_store.base_rows == 0 {
      return match &owner_store.overlay {
        Some((_, live)) => self.ctx.read_table(live.clone()).map_err(internal),
        None => self.ctx.read_table(store.empty.clone()).map_err(internal),
      };
    }
    let mut frame = self.ctx.read_table(owner_store.base.clone()).map_err(internal)?;
    if let Some((keys, live)) = &owner_store.overlay {
      frame = frame
        .join(self.ctx.read_table(keys.clone()).map_err(internal)?, JoinType::LeftAnti, &["$id"], &["$cid"], None)
        .map_err(internal)?
        .union(self.ctx.read_table(live.clone()).map_err(internal)?)
        .map_err(internal)?;
    }
    Ok(frame)
  }

  /// Returns rows of `kind` across `scopes` in precedence order (earlier scope wins on `$id` collision),
  /// taking a zero-join fast path whenever at most one scope in `scopes` holds rows of `kind`.
  #[allow(dead_code)]
  pub fn object_rows_for_scopes(&self, kind: &str, scopes: &[String]) -> Result<DataFrame, Failure> {
    let store = self.types.get(kind).ok_or_else(|| invalid(format!("Type {kind} is not loaded")))?;
    let present: Vec<&str> = scopes
      .iter()
      .map(String::as_str)
      .filter(|&s| store.owners.contains_key(s))
      .collect();
    match present.as_slice() {
      [] => self.ctx.read_table(store.empty.clone()).map_err(internal),
      [single] => self.object_rows_for(kind, single),
      [first, rest @ ..] => {
        let mut acc = self.object_rows_for(kind, first)?;
        for &scope in rest {
          let seen = acc.clone().select(vec![column("$id").alias("$seen_id")]).map_err(internal)?;
          let next = self
            .object_rows_for(kind, scope)?
            .join(seen, JoinType::LeftAnti, &["$id"], &["$seen_id"], None)
            .map_err(internal)?;
          acc = acc.union(next).map_err(internal)?;
        }
        Ok(acc)
      }
    }
  }

  /// Returns ONE owner's current edges of `link`, directly addressing that owner's partition with zero cross-tenant scanning.
  pub fn edge_rows_for(&self, link: &str, owner: &str) -> Result<DataFrame, Failure> {
    let store = self.edges.get(link).ok_or_else(|| invalid(format!("Link {link} is not loaded")))?;
    let Some(owner_store) = store.owners.get(owner) else {
      return self.ctx.read_table(store.empty.clone()).map_err(internal);
    };
    if owner_store.base_rows == 0 {
      return match &owner_store.overlay {
        Some((_, live)) => self.ctx.read_table(live.clone()).map_err(internal),
        None => self.ctx.read_table(store.empty.clone()).map_err(internal),
      };
    }
    let mut frame = self.ctx.read_table(owner_store.base.clone()).map_err(internal)?;
    if let Some((keys, live)) = &owner_store.overlay {
      frame = frame
        .join(
          self.ctx.read_table(keys.clone()).map_err(internal)?,
          JoinType::LeftAnti,
          &["from_id", "to_id"],
          &["$cfrom", "$cto"],
          None,
        )
        .map_err(internal)?
        .union(self.ctx.read_table(live.clone()).map_err(internal)?)
        .map_err(internal)?;
    }
    Ok(frame)
  }

  /// Returns edges of `link` across `scopes`, taking a zero-join fast path whenever at most one scope holds edges.
  #[allow(dead_code)]
  pub fn edge_rows_for_scopes(&self, link: &str, scopes: &[String]) -> Result<DataFrame, Failure> {
    let store = self.edges.get(link).ok_or_else(|| invalid(format!("Link {link} is not loaded")))?;
    let present: Vec<&str> = scopes
      .iter()
      .map(String::as_str)
      .filter(|&s| store.owners.contains_key(s))
      .collect();
    match present.as_slice() {
      [] => self.ctx.read_table(store.empty.clone()).map_err(internal),
      [single] => self.edge_rows_for(link, single),
      [first, rest @ ..] => {
        let mut acc = self.edge_rows_for(link, first)?;
        for &scope in rest {
          acc = acc.union(self.edge_rows_for(link, scope)?).map_err(internal)?;
        }
        acc.distinct().map_err(internal)
      }
    }
  }

  pub fn position(&self, owner: &str) -> i64 { self.applied.get(owner).copied().unwrap_or(0) }

  /// Total number of distinct owner partitions holding data in this snapshot.
  pub fn owner_count(&self) -> usize {
    let mut owners: HashSet<&str> = HashSet::new();
    for store in self.types.values() {
      for owner in store.owners.keys() { owners.insert(owner.as_str()); }
    }
    for store in self.edges.values() {
      for owner in store.owners.keys() { owners.insert(owner.as_str()); }
    }
    owners.len()
  }

  /// Total number of uncompacted delta entries across all owner partitions.
  pub fn changed_count(&self) -> usize {
    let type_changes: usize = self.types.values().flat_map(|t| t.owners.values()).map(|o| o.changed.len()).sum();
    let link_changes: usize = self.edges.values().flat_map(|l| l.owners.values()).map(|o| o.changed.len()).sum();
    type_changes + link_changes
  }
}

/// Evicts the least-recently-used unpinned owner/org scopes from `snapshot` until `snapshot.bytes <= target_max_bytes`
/// or no unpinned resident scopes remain. Evicted scopes are recorded in `snapshot.evicted_scopes` and transparently
/// reloaded from PostgreSQL on their next query via `ensure_scopes_loaded`.
pub fn evict_cold_scopes(
  snapshot: &mut Snapshot,
  lru_ticks: &HashMap<String, u64>,
  target_max_bytes: usize,
  pinned_scopes: &HashSet<String>,
) -> usize {
  if snapshot.bytes <= target_max_bytes {
    return 0;
  }
  let mut candidates_set: HashSet<String> = snapshot.loaded_scopes.iter().cloned().collect();
  for store in snapshot.types.values() {
    for owner in store.owners.keys() {
      candidates_set.insert(owner.clone());
    }
  }
  for store in snapshot.edges.values() {
    for owner in store.owners.keys() {
      candidates_set.insert(owner.clone());
    }
  }
  let mut candidates: Vec<(u64, String)> = candidates_set
    .into_iter()
    .filter(|scope| !pinned_scopes.contains(scope))
    .map(|scope| (lru_ticks.get(&scope).copied().unwrap_or(0), scope))
    .collect();
  candidates.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

  let mut evicted = 0usize;
  for (_, scope) in candidates {
    if snapshot.bytes <= target_max_bytes {
      break;
    }
    let mut removed_any = false;
    for store_arc in snapshot.types.values_mut() {
      if store_arc.owners.contains_key(&scope) {
        let store = Arc::make_mut(store_arc);
        if let Some(prev) = store.owners.remove(&scope) {
          snapshot.objects = snapshot.objects.saturating_sub(prev.base_rows);
          snapshot.bytes = snapshot.bytes.saturating_sub(prev.bytes());
          removed_any = true;
        }
      }
    }
    for store_arc in snapshot.edges.values_mut() {
      if store_arc.owners.contains_key(&scope) {
        let store = Arc::make_mut(store_arc);
        if let Some(prev) = store.owners.remove(&scope) {
          snapshot.edge_count = snapshot.edge_count.saturating_sub(prev.base_rows);
          snapshot.bytes = snapshot.bytes.saturating_sub(prev.bytes());
          removed_any = true;
        }
      }
    }
    let was_loaded = snapshot.loaded_scopes.remove(&scope);
    snapshot.applied.remove(&scope);
    if removed_any || was_loaded {
      snapshot.evicted_scopes.insert(scope);
      evicted += 1;
    }
  }
  evicted
}

/// Folds ONLY ONE owner's changed rows for `kind` into that owner's base rows once they pass the threshold (or `force` is set).
pub async fn compact_type_owner(snapshot: &mut Snapshot, kind: &str, owner: &str, force: bool) -> Result<(), Failure> {
  let Some(store) = snapshot.types.get(kind) else { return Ok(()) };
  let Some(owner_store) = store.owners.get(owner) else { return Ok(()) };
  if owner_store.changed.is_empty() { return Ok(()); }
  if !force && owner_store.changed.len() <= compact_limit().max(owner_store.base_rows / 16) { return Ok(()); }

  let old_bytes = owner_store.bytes();
  let old_rows = owner_store.base_rows;
  let def = store.def.clone();
  let schema = store.schema.clone();
  let batches: Vec<RecordBatch> = snapshot
    .object_rows_for(kind, owner)?
    .collect()
    .await
    .map_err(internal)?
    .into_iter()
    .filter(|b| b.num_rows() > 0)
    .collect();
  let new_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
  let new_bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();

  let store_mut = Arc::make_mut(snapshot.types.get_mut(kind).unwrap());
  if new_rows == 0 {
    store_mut.owners.remove(owner);
  } else {
    let rebuilt = OwnerTypeStore::from_base_batches(&def, schema, batches)?;
    store_mut.owners.insert(owner.to_string(), rebuilt);
  }
  snapshot.objects = snapshot.objects.saturating_sub(old_rows).saturating_add(new_rows);
  snapshot.bytes = snapshot.bytes.saturating_sub(old_bytes).saturating_add(new_bytes);
  Ok(())
}

/// Folds ONLY ONE owner's changed edges for `link` into that owner's base edges once they pass the threshold (or `force` is set).
pub async fn compact_link_owner(snapshot: &mut Snapshot, link: &str, owner: &str, force: bool) -> Result<(), Failure> {
  let Some(store) = snapshot.edges.get(link) else { return Ok(()) };
  let Some(owner_store) = store.owners.get(owner) else { return Ok(()) };
  if owner_store.changed.is_empty() { return Ok(()); }
  if !force && owner_store.changed.len() <= compact_limit().max(owner_store.base_rows / 16) { return Ok(()); }

  let old_bytes = owner_store.bytes();
  let old_rows = owner_store.base_rows;
  let batches: Vec<RecordBatch> = snapshot
    .edge_rows_for(link, owner)?
    .collect()
    .await
    .map_err(internal)?
    .into_iter()
    .filter(|b| b.num_rows() > 0)
    .collect();
  let new_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
  let new_bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();

  let store_mut = Arc::make_mut(snapshot.edges.get_mut(link).unwrap());
  if new_rows == 0 {
    store_mut.owners.remove(owner);
  } else {
    let entry = store_mut.owners.get_mut(owner).unwrap();
    entry.base = table_of(edge_schema(), batches)?;
    entry.base_rows = new_rows;
    entry.base_bytes = new_bytes;
    entry.changed = Arc::default();
    entry.overlay = None;
    entry.overlay_bytes = 0;
  }
  snapshot.edge_count = snapshot.edge_count.saturating_sub(old_rows).saturating_add(new_rows);
  snapshot.bytes = snapshot.bytes.saturating_sub(old_bytes).saturating_add(new_bytes);
  Ok(())
}

/// Checks memory budget during loading/restoring and aborts early before OOM.
pub fn check_budget(bytes: usize, limit: Option<usize>) -> Result<(), Failure> {
  if let Some(max) = limit
    && bytes > max
  {
    return Err(over_budget(&format!("projection size {bytes} bytes exceeds EIGOS_KERNEL_MAX_BYTES ({max})")));
  }
  Ok(())
}

/// Incrementally accumulates streamed object rows into per-owner builders while accounting for
/// ALL unfinished builder allocations against `EIGOS_KERNEL_MAX_BYTES` on every row.
pub struct ObjectLoadAccumulator<'a> {
  def: &'a TypeDef,
  schema: SchemaRef,
  by_owner: HashMap<String, (ObjectBuilder, Vec<RecordBatch>, usize, usize, usize)>,
  pending_bytes: usize,
  pub rows: usize,
}

impl<'a> ObjectLoadAccumulator<'a> {
  pub fn new(def: &'a TypeDef, schema: SchemaRef) -> Self {
    Self { def, schema, by_owner: HashMap::new(), pending_bytes: 0, rows: 0 }
  }

  #[cfg(test)]
  pub fn pending_bytes(&self) -> usize { self.pending_bytes }

  #[allow(dead_code)]
  pub fn push(
    &mut self,
    owner: &str,
    id: &str,
    properties: &Value,
    ranks: &HashMap<String, i64>,
    committed_bytes: &mut usize,
    budget: Option<usize>,
  ) -> Result<(), Failure> {
    self.push_with_raw(owner, id, 1, properties, None, ranks, committed_bytes, budget)
  }

  #[allow(clippy::too_many_arguments)]
  pub fn push_with_raw(
    &mut self,
    owner: &str,
    id: &str,
    revision: i64,
    properties: &Value,
    raw_json: Option<&str>,
    ranks: &HashMap<String, i64>,
    committed_bytes: &mut usize,
    budget: Option<usize>,
  ) -> Result<(), Failure> {
    let entry = match self.by_owner.get_mut(owner) {
      Some(existing) => existing,
      None => {
        self.by_owner.insert(owner.to_string(), (ObjectBuilder::new(self.def), Vec::new(), 0, 0, 0));
        self.by_owner.get_mut(owner).unwrap()
      }
    };
    if entry.0.len == 0 {
      entry.4 = entry.4.saturating_add(BUILDER_BASE_OVERHEAD);
      self.pending_bytes = self.pending_bytes.saturating_add(BUILDER_BASE_OVERHEAD);
    }
    let delta = entry.0.push_with_raw(self.def, id, revision, properties, raw_json, ranks);
    entry.4 = entry.4.saturating_add(delta);
    self.pending_bytes = self.pending_bytes.saturating_add(delta);
    self.rows += 1;
    check_budget(committed_bytes.saturating_add(self.pending_bytes), budget)?;
    if entry.0.len == BATCH {
      let est = entry.4;
      entry.4 = 0;
      self.pending_bytes = self.pending_bytes.saturating_sub(est);
      let batch = std::mem::replace(&mut entry.0, ObjectBuilder::new(self.def)).finish(self.schema.clone())?;
      let batch_bytes = batch.get_array_memory_size();
      let batch_rows = batch.num_rows();
      *committed_bytes = committed_bytes.saturating_add(batch_bytes);
      check_budget(committed_bytes.saturating_add(self.pending_bytes), budget)?;
      entry.2 += batch_rows;
      entry.3 += batch_bytes;
      entry.1.push(batch);
    }
    Ok(())
  }

  pub fn finish(
    mut self,
    committed_bytes: &mut usize,
    budget: Option<usize>,
  ) -> Result<HashMap<String, OwnerTypeStore>, Failure> {
    let mut owner_stores = HashMap::with_capacity(self.by_owner.len());
    for (owner, (builder, mut batches, mut base_rows, mut base_bytes, pending_est)) in self.by_owner {
      self.pending_bytes = self.pending_bytes.saturating_sub(pending_est);
      if builder.len > 0 {
        let batch = builder.finish(self.schema.clone())?;
        let batch_bytes = batch.get_array_memory_size();
        let batch_rows = batch.num_rows();
        *committed_bytes = committed_bytes.saturating_add(batch_bytes);
        check_budget(committed_bytes.saturating_add(self.pending_bytes), budget)?;
        base_rows += batch_rows;
        base_bytes += batch_bytes;
        batches.push(batch);
      }
      if base_rows > 0 {
        let spatial = build_spatial_from_batches(self.def, &batches)?;
        let fulltext = build_fulltext_from_batches(self.def, &batches)?;
        let base_meta = compute_base_read_meta(self.def, &batches)?;
        let base_batches = Arc::new(batches);
        owner_stores.insert(owner, OwnerTypeStore {
          base: table_of(self.schema.clone(), base_batches.as_ref().clone())?,
          base_batches,
          base_rows,
          base_bytes,
          base_meta,
          changed: Arc::default(),
          overlay: None,
          overlay_live: None,
          overlay_bytes: 0,
          spatial,
          fulltext,
        });
      }
    }
    Ok(owner_stores)
  }
}

/// Incrementally accumulates streamed link edges into per-(link, owner) builders while accounting
/// for ALL unfinished builder allocations against `EIGOS_KERNEL_MAX_BYTES` on every edge.
struct LinkOwnerAcc {
  froms: StringBuilder,
  tos: StringBuilder,
  from_scopes: StringBuilder,
  to_scopes: StringBuilder,
  batches: Vec<RecordBatch>,
  pending: usize,
  base_rows: usize,
  base_bytes: usize,
  pending_est: usize,
}

impl LinkOwnerAcc {
  fn new() -> Self {
    Self {
      froms: StringBuilder::new(),
      tos: StringBuilder::new(),
      from_scopes: StringBuilder::new(),
      to_scopes: StringBuilder::new(),
      batches: Vec::new(),
      pending: 0,
      base_rows: 0,
      base_bytes: 0,
      pending_est: 0,
    }
  }
}

pub struct LinkLoadAccumulator {
  schema: SchemaRef,
  by_link: HashMap<String, HashMap<String, LinkOwnerAcc>>,
  pending_bytes: usize,
  pub edges: usize,
}

impl LinkLoadAccumulator {
  pub fn new(links: &[String], schema: SchemaRef) -> Self {
    let mut by_link = HashMap::with_capacity(links.len());
    for link in links {
      by_link.insert(link.clone(), HashMap::new());
    }
    Self { schema, by_link, pending_bytes: 0, edges: 0 }
  }

  #[cfg(test)]
  pub fn pending_bytes(&self) -> usize { self.pending_bytes }

  #[allow(clippy::too_many_arguments)]
  pub fn push(
    &mut self,
    link: &str,
    owner: &str,
    from_id: &str,
    to_id: &str,
    from_scope: &str,
    to_scope: &str,
    committed_bytes: &mut usize,
    budget: Option<usize>,
  ) -> Result<(), Failure> {
    let Some(link_owners) = self.by_link.get_mut(link) else { return Ok(()) };
    let entry = link_owners.entry(owner.to_string()).or_insert_with(LinkOwnerAcc::new);
    if entry.pending == 0 {
      entry.pending_est = entry.pending_est.saturating_add(BUILDER_BASE_OVERHEAD);
      self.pending_bytes = self.pending_bytes.saturating_add(BUILDER_BASE_OVERHEAD);
    }
    entry.froms.append_value(from_id);
    entry.tos.append_value(to_id);
    entry.from_scopes.append_value(from_scope);
    entry.to_scopes.append_value(to_scope);
    entry.pending += 1;
    let delta = 16usize
      .saturating_add(from_id.len())
      .saturating_add(to_id.len())
      .saturating_add(from_scope.len())
      .saturating_add(to_scope.len());
    entry.pending_est = entry.pending_est.saturating_add(delta);
    self.pending_bytes = self.pending_bytes.saturating_add(delta);
    self.edges += 1;
    check_budget(committed_bytes.saturating_add(self.pending_bytes), budget)?;
    if entry.pending == BATCH {
      let est = entry.pending_est;
      entry.pending_est = 0;
      self.pending_bytes = self.pending_bytes.saturating_sub(est);
      let batch = RecordBatch::try_new(
        self.schema.clone(),
        vec![
          Arc::new(entry.froms.finish()) as ArrayRef,
          Arc::new(entry.tos.finish()),
          Arc::new(entry.from_scopes.finish()),
          Arc::new(entry.to_scopes.finish()),
        ],
      )
      .map_err(internal)?;
      let batch_bytes = batch.get_array_memory_size();
      let batch_rows = batch.num_rows();
      *committed_bytes = committed_bytes.saturating_add(batch_bytes);
      check_budget(committed_bytes.saturating_add(self.pending_bytes), budget)?;
      entry.base_rows += batch_rows;
      entry.base_bytes += batch_bytes;
      entry.batches.push(batch);
      entry.pending = 0;
    }
    Ok(())
  }

  pub fn finish(
    mut self,
    committed_bytes: &mut usize,
    budget: Option<usize>,
  ) -> Result<HashMap<String, Arc<LinkStore>>, Failure> {
    let mut edges = HashMap::with_capacity(self.by_link.len());
    for (link, link_owners) in self.by_link {
      let mut owner_stores = HashMap::with_capacity(link_owners.len());
      for (owner, mut acc) in link_owners {
        self.pending_bytes = self.pending_bytes.saturating_sub(acc.pending_est);
        if acc.pending > 0 {
          let batch = RecordBatch::try_new(
            self.schema.clone(),
            vec![
              Arc::new(acc.froms.finish()) as ArrayRef,
              Arc::new(acc.tos.finish()),
              Arc::new(acc.from_scopes.finish()),
              Arc::new(acc.to_scopes.finish()),
            ],
          )
          .map_err(internal)?;
          let batch_bytes = batch.get_array_memory_size();
          let batch_rows = batch.num_rows();
          *committed_bytes = committed_bytes.saturating_add(batch_bytes);
          check_budget(committed_bytes.saturating_add(self.pending_bytes), budget)?;
          acc.base_rows += batch_rows;
          acc.base_bytes += batch_bytes;
          acc.batches.push(batch);
        }
        if acc.base_rows > 0 {
          owner_stores.insert(owner, OwnerLinkStore {
            base: table_of(self.schema.clone(), acc.batches)?,
            base_rows: acc.base_rows,
            base_bytes: acc.base_bytes,
            changed: Arc::default(),
            overlay: None,
            overlay_bytes: 0,
          });
        }
      }
      edges.insert(
        link,
        Arc::new(LinkStore { empty: empty_table(self.schema.clone())?, owners: owner_stores }),
      );
    }
    Ok(edges)
  }
}

/// Resolves the lineage of ancestor releases for a ProcessLog release digest.
pub async fn ancestor_releases_tx(
  tx: &tokio_postgres::Transaction<'_>,
  schema: &str,
  release: &str,
) -> Result<HashSet<String>, tokio_postgres::Error> {
  let sql = format!(
    "WITH RECURSIVE process_releases AS (
       SELECT digest, prepared_from FROM {schema}.releases WHERE digest=$1
       UNION ALL
       SELECT r.digest, r.prepared_from FROM {schema}.releases r JOIN process_releases p ON r.digest=p.prepared_from
     ) SELECT digest FROM process_releases"
  );
  let rows = tx.query(sql.as_str(), &[&release]).await?;
  Ok(rows.into_iter().map(|row| row.get::<_, String>(0)).collect())
}

pub async fn resolve_process_logs(
  pool: &Arc<PgPool>,
  database: &str,
  schema_raw: &str,
  defs: &[ProcessLogDef],
) -> Result<Vec<(ProcessLogDef, HashSet<String>)>, Failure> {
  if defs.is_empty() { return Ok(Vec::new()); }
  let schema = quote(schema_raw);
  let defs_owned = defs.to_vec();
  pool
    .run(database, move |client| {
      let schema = schema.clone();
      let defs_owned = defs_owned.clone();
      Box::pin(async move {
        let tx = client
          .build_transaction()
          .isolation_level(IsolationLevel::RepeatableRead)
          .read_only(true)
          .start()
          .await?;
        let mut cache: HashMap<String, HashSet<String>> = HashMap::new();
        let mut out = Vec::with_capacity(defs_owned.len());
        for pl in &defs_owned {
          let ancestors = match cache.get(&pl.release) {
            Some(known) => known.clone(),
            None => {
              let fetched = ancestor_releases_tx(&tx, &schema, &pl.release).await?;
              cache.insert(pl.release.clone(), fetched.clone());
              fetched
            }
          };
          out.push((pl.clone(), ancestors));
        }
        tx.commit().await?;
        Ok::<_, PgOpError>(out)
      })
    })
    .await
}

/// Loads a projection and its commit positions from one RepeatableRead snapshot of PostgreSQL,
/// bucketing rows directly into per-owner partitions.
pub async fn load(pool: &Arc<PgPool>, request: LoadRequest) -> Result<Snapshot, Failure> {
  let budget = max_bytes();
  let lazy = lazy_owners_enabled();
  let request = Arc::new(request);
  let req = request.clone();
  pool
    .run(&request.database, move |client| {
      let req = req.clone();
      Box::pin(async move {
        let tx = client
          .build_transaction()
          .isolation_level(IsolationLevel::RepeatableRead)
          .read_only(true)
          .start()
          .await?;
        let parts = partitions();
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(parts));
        let schema = quote(&req.schema);
        let (mut kinds, mut classified, mut classified_fields, mut types) =
          (HashMap::new(), HashSet::new(), HashSet::new(), HashMap::new());
        let (mut objects, mut bytes) = (0usize, 0usize);

        let mut release_cache: HashMap<String, HashSet<String>> = HashMap::new();
        let mut process_logs: Vec<(ProcessLogDef, HashSet<String>)> = Vec::new();
        let mut process_log_by_name: HashMap<String, (ProcessLogDef, Vec<String>)> = HashMap::new();
        for pl in &req.process_logs {
          let ancestors = match release_cache.get(&pl.release) {
            Some(known) => known.clone(),
            None => {
              let fetched = ancestor_releases_tx(&tx, &schema, &pl.release).await?;
              release_cache.insert(pl.release.clone(), fetched.clone());
              fetched
            }
          };
          process_log_by_name.insert(pl.name.clone(), (pl.clone(), ancestors.iter().cloned().collect()));
          process_logs.push((pl.clone(), ancestors));
        }

        let e_schema = edge_schema();
        let mut link_acc = LinkLoadAccumulator::new(&req.links, e_schema);

        for def in &req.types {
          let table = object_schema(def);
          let mut acc = ObjectLoadAccumulator::new(def, table.clone());
          if !lazy {
            if let Some((pl, ancestor_list)) = process_log_by_name.get(&def.name) {
              let sql = format!(
                "SELECT h.owner, lpad(h.sequence::text,20,'0') AS id, h.id AS process_id,
                  jsonb_build_object(
                    'id', lpad(h.sequence::text,20,'0'),
                    'name', $2::text||'.'||$3::text||' · '||h.sequence,
                    'processId', h.id,
                    'property', $3::text,
                    'oldState', h.before_values->$3::text,
                    'newState', h.after_values->$3::text,
                    'timestamp', coalesce(h.observed_at,h.happened_at),
                    'recordedAt', h.happened_at,
                    'sequence', h.sequence::text,
                    'action', h.action,
                    'requestId', h.request_id,
                    'taskId', h.task_id,
                    'source', h.source,
                    'actor', h.actor,
                    'release', h.release
                  )::text AS properties
                FROM {schema}.edit_history h
                WHERE h.release=ANY($1::text[]) AND h.type=$2
                  AND h.operation <> 'bitemporal_backfill'
                  AND (h.before_values->$3::text) IS DISTINCT FROM (h.after_values->$3::text)
                  AND (h.before_values->$3::text IS NULL OR jsonb_typeof(h.before_values->$3::text) IN ('string','null'))
                  AND (h.after_values->$3::text IS NULL OR jsonb_typeof(h.after_values->$3::text) IN ('string','null'))"
              );
              let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![ancestor_list, &pl.object_type, &pl.property];
              let rows = tx.query_raw(sql.as_str(), params).await?;
              pin_mut!(rows);
              while let Some(row) = rows.try_next().await? {
                let row_owner: &str = row.get(0);
                let row_id: &str = row.get(1);
                let process_id: &str = row.get(2);
                let raw_str: &str = row.get(3);
                let properties: Value = serde_json::from_str(raw_str).map_err(internal)?;
                acc.push_with_raw(row_owner, row_id, 1, &properties, Some(raw_str), &req.ranks, &mut bytes, budget)?;
                link_acc.push(&pl.link, row_owner, row_id, process_id, row_owner, row_owner, &mut bytes, budget)?;
              }
            } else {
              let sql = format!("SELECT owner, id, revision, properties::text FROM {schema}.objects WHERE projection::text=$1 AND type=$2");
              let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&req.projection, &def.name];
              let rows = tx.query_raw(sql.as_str(), params).await?;
              pin_mut!(rows);
              while let Some(row) = rows.try_next().await? {
                let owner: &str = row.get(0);
                let id: &str = row.get(1);
                let revision: i64 = row.get(2);
                let raw_str: &str = row.get(3);
                let properties: Value = serde_json::from_str(raw_str).map_err(internal)?;
                acc.push_with_raw(owner, id, revision, &properties, Some(raw_str), &req.ranks, &mut bytes, budget)?;
              }
            }
          }
          objects += acc.rows;
          let owner_stores = acc.finish(&mut bytes, budget)?;
          if def.classification.is_some() { classified.insert(def.name.clone()); }
          if !def.classified_fields.is_empty() { classified_fields.insert(def.name.clone()); }
          kinds.insert(def.name.clone(), def.columns.iter().map(|c| (c.name.clone(), c.kind)).collect());
          types.insert(
            def.name.clone(),
            Arc::new(TypeStore {
              def: Arc::new(def.clone()),
              empty: empty_table(table.clone())?,
              schema: table,
              owners: owner_stores,
            }),
          );
        }

        if !lazy {
          let has_link_scopes = table_has_column(&tx, &schema, "links", "from_scope").await?
            && table_has_column(&tx, &schema, "links", "to_scope").await?;
          let sql = if has_link_scopes {
            format!("SELECT owner, type, from_id, to_id, COALESCE(from_scope, owner), COALESCE(to_scope, owner) FROM {schema}.links WHERE projection::text=$1")
          } else {
            format!("SELECT owner, type, from_id, to_id, owner, owner FROM {schema}.links WHERE projection::text=$1")
          };
          let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&req.projection];
          let rows = tx.query_raw(sql.as_str(), params).await?;
          pin_mut!(rows);
          while let Some(row) = rows.try_next().await? {
            let owner: &str = row.get(0);
            let link: &str = row.get(1);
            let from_id: &str = row.get(2);
            let to_id: &str = row.get(3);
            let from_scope: &str = row.get(4);
            let to_scope: &str = row.get(5);
            link_acc.push(link, owner, from_id, to_id, from_scope, to_scope, &mut bytes, budget)?;
          }
        }
        let edge_count = link_acc.edges;
        let edges = link_acc.finish(&mut bytes, budget)?;

        let storage_identity: Option<String> = tx
          .query_opt(format!("SELECT id::text FROM {schema}.storage_identity WHERE singleton = true").as_str(), &[])
          .await?
          .map(|r| r.get(0));
        let objects_rel = format!("{schema}.objects");
        let rls_restricted: bool = tx
          .query_one("SELECT pg_catalog.row_security_active(pg_catalog.to_regclass($1::text))", &[&objects_rel])
          .await?
          .get(0);
        let applied: HashMap<String, i64> = if lazy {
          HashMap::new()
        } else {
          let positions = tx
            .query(format!("SELECT owner, max(commit_seq) FROM {schema}.change_commits GROUP BY owner").as_str(), &[])
            .await?;
          positions.iter().map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1))).collect()
        };
        tx.commit().await?;
        let links = req.links.clone();
        // Under active PostgreSQL RLS or lazy owner tiering, leave `loaded_scopes` empty so `ensure_scopes_loaded()`
        // fetches authorized scopes on demand. Under eager non-RLS load, populate resident owners for LRU tracking.
        let mut loaded_scopes = HashSet::new();
        if !rls_restricted && !lazy {
          for store in types.values() {
            for owner in store.owners.keys() {
              loaded_scopes.insert(owner.clone());
            }
          }
          for store in edges.values() {
            for owner in store.owners.keys() {
              loaded_scopes.insert(owner.clone());
            }
          }
          for owner in applied.keys() {
            loaded_scopes.insert(owner.clone());
          }
        }
        Ok::<_, PgOpError>(Snapshot {
          ctx,
          request: req,
          kinds,
          classified,
          classified_fields,
          links,
          process_logs,
          types,
          edges,
          applied,
          storage_identity,
          rls_restricted,
          lazy_tiering: lazy,
          loaded_scopes,
          evicted_scopes: HashSet::new(),
          objects,
          edge_count,
          bytes,
        })
      })
    })
    .await
}

/// Lazily loads any unloaded or LRU-evicted owner/organization scopes on demand, evicting cold unpinned
/// scopes first if needed to stay within `FOUNDRY_KERNEL_MAX_BYTES`.
pub async fn ensure_scopes_loaded(state: &AppState, actor_owner: &str, scopes: &[String]) -> Result<(), Failure> {
  if actor_owner.is_empty() {
    return Ok(());
  }
  {
    let Some(current) = state.snapshot.read().await.clone() else { return Ok(()) };
    if !scopes.iter().any(|s| current.scope_needs_load(s)) {
      return Ok(());
    }
  }

  let _writer = state.writer.lock().await;
  let Some(current) = state.snapshot.read().await.clone() else { return Ok(()) };
  let mut missing: Vec<String> = Vec::new();
  for scope in scopes {
    if current.scope_needs_load(scope) && !missing.contains(scope) {
      missing.push(scope.clone());
    }
  }
  if missing.is_empty() {
    return Ok(());
  }

  let budget = max_bytes();
  let req = current.request.clone();
  let db_url = req.database.clone();
  let process_logs = current.process_logs.clone();
  let actor_owned = actor_owner.to_string();

  let loaded = state
    .pool
    .run(&db_url, move |client| {
      let req = req.clone();
      let process_logs = process_logs.clone();
      let actor_owned = actor_owned.clone();
      let missing = missing.clone();
      Box::pin(async move {
        let tx = client
          .build_transaction()
          .isolation_level(IsolationLevel::RepeatableRead)
          .read_only(true)
          .start()
          .await?;
        let actor_ref = actor_owned.as_str();
        tx.execute("SELECT set_config('eigos.owner', $1, true)", &[&actor_ref]).await?;
        let schema = quote(&req.schema);

        // Only mark scopes that `actor_owner` is authorized to read, so an unauthorized probe can never mark an org empty.
        let orgs_rel = format!("{schema}.organizations");
        let has_orgs: bool = tx
          .query_one("SELECT pg_catalog.to_regclass($1::text) IS NOT NULL", &[&orgs_rel])
          .await?
          .get(0);
        let authorized: Vec<String> = if has_orgs {
          tx.query(
            format!(
              "SELECT s FROM unnest($1::text[]) AS s
               WHERE s = $2 OR s = 'shared:public'
                  OR EXISTS (
                    SELECT 1 FROM {schema}.organizations o
                    JOIN {schema}.organization_members m ON m.organization_id = o.id
                    WHERE 'org:' || o.id = s AND o.status = 'active' AND m.member_owner = $2
                  )"
            )
            .as_str(),
            &[&missing, &actor_ref],
          )
          .await?
          .into_iter()
          .map(|r| r.get::<_, String>(0))
          .collect()
        } else {
          missing.into_iter().filter(|s| s == actor_ref || s == "shared:public").collect()
        };

        if authorized.is_empty() {
          tx.commit().await?;
          return Ok::<_, PgOpError>(None);
        }

        let mut process_log_by_name: HashMap<String, (ProcessLogDef, Vec<String>)> = HashMap::new();
        for (pl, ancestors) in &process_logs {
          process_log_by_name.insert(pl.name.clone(), (pl.clone(), ancestors.iter().cloned().collect()));
        }

        let mut delta_bytes = 0usize;
        let mut added_objects = 0usize;
        let mut loaded_types: HashMap<String, HashMap<String, OwnerTypeStore>> = HashMap::new();
        let e_schema = edge_schema();
        let mut link_acc = LinkLoadAccumulator::new(&req.links, e_schema);

        for def in &req.types {
          let table = object_schema(def);
          let mut acc = ObjectLoadAccumulator::new(def, table);
          if let Some((pl, ancestor_list)) = process_log_by_name.get(&def.name) {
            let sql = format!(
              "SELECT h.owner, lpad(h.sequence::text,20,'0') AS id, h.id AS process_id,
                jsonb_build_object(
                  'id', lpad(h.sequence::text,20,'0'),
                  'name', $2::text||'.'||$3::text||' · '||h.sequence,
                  'processId', h.id,
                  'property', $3::text,
                  'oldState', h.before_values->$3::text,
                  'newState', h.after_values->$3::text,
                  'timestamp', coalesce(h.observed_at,h.happened_at),
                  'recordedAt', h.happened_at,
                  'sequence', h.sequence::text,
                  'action', h.action,
                  'requestId', h.request_id,
                  'taskId', h.task_id,
                  'source', h.source,
                  'actor', h.actor,
                  'release', h.release
                )::text AS properties
              FROM {schema}.edit_history h
              WHERE h.owner = ANY($4::text[]) AND h.release = ANY($1::text[]) AND h.type = $2
                AND h.operation <> 'bitemporal_backfill'
                AND (h.before_values->$3::text) IS DISTINCT FROM (h.after_values->$3::text)
                AND (h.before_values->$3::text IS NULL OR jsonb_typeof(h.before_values->$3::text) IN ('string','null'))
                AND (h.after_values->$3::text IS NULL OR jsonb_typeof(h.after_values->$3::text) IN ('string','null'))"
            );
            let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
              vec![ancestor_list, &pl.object_type, &pl.property, &authorized];
            let rows = tx.query_raw(sql.as_str(), params).await?;
            pin_mut!(rows);
            while let Some(row) = rows.try_next().await? {
              let row_owner: &str = row.get(0);
              let row_id: &str = row.get(1);
              let process_id: &str = row.get(2);
              let raw_str: &str = row.get(3);
              let properties: Value = serde_json::from_str(raw_str).map_err(internal)?;
              acc.push_with_raw(row_owner, row_id, 1, &properties, Some(raw_str), &req.ranks, &mut delta_bytes, budget)?;
              link_acc.push(&pl.link, row_owner, row_id, process_id, row_owner, row_owner, &mut delta_bytes, budget)?;
            }
          } else {
            let sql = format!(
              "SELECT owner, id, revision, properties::text FROM {schema}.objects
               WHERE projection::text = $1 AND type = $2 AND owner = ANY($3::text[])"
            );
            let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&req.projection, &def.name, &authorized];
            let rows = tx.query_raw(sql.as_str(), params).await?;
            pin_mut!(rows);
            while let Some(row) = rows.try_next().await? {
              let owner: &str = row.get(0);
              let id: &str = row.get(1);
              let revision: i64 = row.get(2);
              let raw_str: &str = row.get(3);
              let properties: Value = serde_json::from_str(raw_str).map_err(internal)?;
              acc.push_with_raw(owner, id, revision, &properties, Some(raw_str), &req.ranks, &mut delta_bytes, budget)?;
            }
          }
          added_objects += acc.rows;
          let stores = acc.finish(&mut delta_bytes, budget)?;
          if !stores.is_empty() {
            loaded_types.insert(def.name.clone(), stores);
          }
        }

        let has_link_scopes = table_has_column(&tx, &schema, "links", "from_scope").await?
          && table_has_column(&tx, &schema, "links", "to_scope").await?;
        let sql = if has_link_scopes {
          format!(
            "SELECT owner, type, from_id, to_id, COALESCE(from_scope, owner), COALESCE(to_scope, owner) FROM {schema}.links
             WHERE projection::text = $1 AND owner = ANY($2::text[])"
          )
        } else {
          format!(
            "SELECT owner, type, from_id, to_id, owner, owner FROM {schema}.links
             WHERE projection::text = $1 AND owner = ANY($2::text[])"
          )
        };
        let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&req.projection, &authorized];
        let rows = tx.query_raw(sql.as_str(), params).await?;
        pin_mut!(rows);
        while let Some(row) = rows.try_next().await? {
          let owner: &str = row.get(0);
          let link: &str = row.get(1);
          let from_id: &str = row.get(2);
          let to_id: &str = row.get(3);
          let from_scope: &str = row.get(4);
          let to_scope: &str = row.get(5);
          link_acc.push(link, owner, from_id, to_id, from_scope, to_scope, &mut delta_bytes, budget)?;
        }
        let added_edges = link_acc.edges;
        let loaded_edges = link_acc.finish(&mut delta_bytes, budget)?;

        let positions = tx
          .query(
            format!("SELECT owner, max(commit_seq) FROM {schema}.change_commits WHERE owner = ANY($1::text[]) GROUP BY owner").as_str(),
            &[&authorized],
          )
          .await?;
        let applied: Vec<(String, i64)> = positions.iter().map(|r| (r.get::<_, String>(0), r.get::<_, i64>(1))).collect();
        tx.commit().await?;
        Ok::<_, PgOpError>(Some((authorized, loaded_types, loaded_edges, applied, added_objects, added_edges, delta_bytes)))
      })
    })
    .await;

  let Some((authorized, loaded_types, loaded_edges, applied, _added_objects, _added_edges, delta_bytes)) = (match loaded {
    Ok(v) => v,
    Err(err) => {
      if err.0 == axum::http::StatusCode::INSUFFICIENT_STORAGE {
        state.metrics.over_budget.store(true, std::sync::atomic::Ordering::Relaxed);
      }
      return Err(err);
    }
  }) else {
    return Ok(());
  };

  let mut next = (*current).clone();

  // Clear any residual partitions for `authorized` first before measuring room needed for incoming partitions.
  for scope in &authorized {
    for store_arc in next.types.values_mut() {
      if store_arc.owners.contains_key(scope) {
        let store = Arc::make_mut(store_arc);
        if let Some(prev) = store.owners.remove(scope) {
          next.objects = next.objects.saturating_sub(prev.base_rows);
          next.bytes = next.bytes.saturating_sub(prev.bytes());
        }
      }
    }
    for store_arc in next.edges.values_mut() {
      if store_arc.owners.contains_key(scope) {
        let store = Arc::make_mut(store_arc);
        if let Some(prev) = store.owners.remove(scope) {
          next.edge_count = next.edge_count.saturating_sub(prev.base_rows);
          next.bytes = next.bytes.saturating_sub(prev.bytes());
        }
      }
    }
  }

  // If merging `delta_bytes` would exceed `FOUNDRY_KERNEL_MAX_BYTES`, evict coldest unpinned scopes via LRU!
  if let Some(limit) = budget
    && next.bytes.saturating_add(delta_bytes) > limit
  {
    state.overlays.lock().await.clear();
    let mut pinned: HashSet<String> = scopes.iter().cloned().collect();
    for s in &authorized {
      pinned.insert(s.clone());
    }
    let lru_snapshot = state.scope_lru.lock().await.clone();
    let evicted = evict_cold_scopes(&mut next, &lru_snapshot, limit.saturating_sub(delta_bytes), &pinned);
    if evicted > 0 {
      state.metrics.evictions.fetch_add(evicted as u64, std::sync::atomic::Ordering::Relaxed);
    }
    if next.bytes.saturating_add(delta_bytes) > limit {
      state.metrics.over_budget.store(true, std::sync::atomic::Ordering::Relaxed);
      return Err(over_budget(&format!(
        "active scopes require {} bytes which exceeds EIGOS_KERNEL_MAX_BYTES ({limit})",
        next.bytes.saturating_add(delta_bytes)
      )));
    }
  }

  for (kind, owner_map) in loaded_types {
    if let Some(store_arc) = next.types.get_mut(&kind) {
      let store = Arc::make_mut(store_arc);
      for (owner, new_store) in owner_map {
        next.objects = next.objects.saturating_add(new_store.base_rows);
        next.bytes = next.bytes.saturating_add(new_store.bytes());
        store.owners.insert(owner, new_store);
      }
    }
  }
  for (link, link_store_arc) in loaded_edges {
    if let Some(store_arc) = next.edges.get_mut(&link) {
      let store = Arc::make_mut(store_arc);
      for (owner, new_store) in link_store_arc.owners.clone() {
        next.edge_count = next.edge_count.saturating_add(new_store.base_rows);
        next.bytes = next.bytes.saturating_add(new_store.bytes());
        store.owners.insert(owner, new_store);
      }
    }
  }
  for scope in &authorized {
    next.applied.remove(scope);
    next.evicted_scopes.remove(scope);
    next.loaded_scopes.insert(scope.clone());
  }
  for (owner, seq) in applied {
    next.applied.insert(owner, seq);
  }
  state.touch_scopes(&authorized).await;
  state.metrics.over_budget.store(false, std::sync::atomic::Ordering::Relaxed);
  *state.snapshot.write().await = Some(Arc::new(next));
  Ok(())
}
