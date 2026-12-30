//! Native in-memory contiguous f32 SIMD-friendly vector search cache for `semantic_vectors`.
//!
//! Eliminates PostgreSQL JSONB vector wire transfer and V8 JSON parsing when `pgvector` is absent,
//! serving exact cosine Top-K over pre-filtered authorized candidates with revision and `text_digest`
//! freshness verification and bounded LRU memory eviction.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Instant;

use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::RwLock;
use tokio_postgres::types::ToSql;

use crate::pg::{PgOpError, PgPool};
use crate::types::{failure, invalid, kernel_env, quote, Failure};

const DEFAULT_VECTOR_MAX_BYTES: usize = 256 * 1024 * 1024;
const MAX_CACHED_INDEXES: usize = 64;

fn vector_max_bytes() -> usize {
  kernel_env("VECTOR_MAX_BYTES")
    .and_then(|v| v.parse::<usize>().ok())
    .filter(|&v| v > 0)
    .unwrap_or(DEFAULT_VECTOR_MAX_BYTES)
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct VectorIndexKey {
  schema: String,
  ontology: String,
  release: String,
  name: String,
  binding: String,
  dimensions: usize,
}

#[derive(Debug, Clone)]
struct VectorEntry {
  offset: usize,
  revision: i64,
  text_digest: String,
}

struct CachedVectorIndex {
  dimensions: usize,
  row_count: i64,
  max_indexed_at: Option<String>,
  /// Contiguous unit-L2-normalized f32 vectors (`row * dimensions .. (row + 1) * dimensions`).
  flat_vectors: Vec<f32>,
  /// Keyed by `(owner, type, id)` for O(1) lookup of authorized pre-filtered candidates.
  entries: HashMap<(String, String, String), VectorEntry>,
  bytes: usize,
  last_used_tick: AtomicU64,
}

pub struct VectorCache {
  indexes: RwLock<HashMap<VectorIndexKey, Arc<CachedVectorIndex>>>,
  clock: AtomicU64,
}

impl VectorCache {
  pub fn new() -> Arc<Self> {
    Arc::new(Self {
      indexes: RwLock::new(HashMap::new()),
      clock: AtomicU64::new(0),
    })
  }

  fn next_tick(&self) -> u64 {
    self.clock.fetch_add(1, AtomicOrdering::Relaxed) + 1
  }

  pub async fn stats(&self) -> (usize, usize) {
    let guard = self.indexes.read().await;
    let count = guard.len();
    let bytes: usize = guard.values().map(|v| v.bytes).sum();
    (count, bytes)
  }

  async fn insert_with_eviction(&self, key: VectorIndexKey, index: Arc<CachedVectorIndex>) {
    let limit = vector_max_bytes();
    let mut guard = self.indexes.write().await;
    guard.insert(key.clone(), index);
    loop {
      let total: usize = guard.values().map(|v| v.bytes).sum();
      if guard.len() <= MAX_CACHED_INDEXES && (total <= limit || guard.len() <= 1) {
        break;
      }
      let victim = guard
        .iter()
        .filter(|(k, _)| *k != &key)
        .min_by_key(|(_, v)| v.last_used_tick.load(AtomicOrdering::Relaxed))
        .map(|(k, _)| k.clone());
      match victim {
        Some(v) => {
          guard.remove(&v);
        }
        None => break,
      }
    }
  }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VectorCandidate {
  pub owner: String,
  #[serde(rename = "type")]
  pub obj_type: String,
  pub id: String,
  pub revision: i64,
  pub text_digest: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VectorSearchRequest {
  pub ontology: String,
  pub release: String,
  pub name: String,
  pub binding: String,
  pub dimensions: usize,
  #[serde(default)]
  pub scopes: Vec<String>,
  pub query: Vec<f32>,
  pub limit: usize,
  #[serde(default)]
  pub scenario: bool,
  pub candidates: Vec<VectorCandidate>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct VectorHit {
  owner: String,
  #[serde(rename = "type")]
  obj_type: String,
  id: String,
  score: f64,
}

/// 4-way unrolled dot product over equal-length slices for LLVM auto-vectorization (NEON / AVX2).
#[inline]
pub fn dot_f32_unrolled(a: &[f32], b: &[f32]) -> f64 {
  let len = a.len().min(b.len());
  let chunks = len / 4;
  let mut s0 = 0.0f64;
  let mut s1 = 0.0f64;
  let mut s2 = 0.0f64;
  let mut s3 = 0.0f64;
  let mut i = 0;
  for _ in 0..chunks {
    s0 += (a[i] as f64) * (b[i] as f64);
    s1 += (a[i + 1] as f64) * (b[i + 1] as f64);
    s2 += (a[i + 2] as f64) * (b[i + 2] as f64);
    s3 += (a[i + 3] as f64) * (b[i + 3] as f64);
    i += 4;
  }
  let mut total = (s0 + s1) + (s2 + s3);
  while i < len {
    total += (a[i] as f64) * (b[i] as f64);
    i += 1;
  }
  total
}

fn normalize_unit_f32(raw: &[f32]) -> Option<Vec<f32>> {
  let mut norm_sq = 0.0f64;
  for &v in raw {
    if !v.is_finite() {
      return None;
    }
    norm_sq += (v as f64) * (v as f64);
  }
  if norm_sq <= 0.0 || !norm_sq.is_finite() {
    return None;
  }
  let inv = 1.0f64 / norm_sq.sqrt();
  Some(raw.iter().map(|&v| ((v as f64) * inv) as f32).collect())
}

fn parse_json_vector_into(raw: &str, dims: usize, out: &mut Vec<f32>) -> Option<usize> {
  let parsed: Vec<f64> = serde_json::from_str(raw).ok()?;
  if parsed.len() != dims {
    return None;
  }
  let mut norm_sq = 0.0f64;
  for &v in &parsed {
    if !v.is_finite() {
      return None;
    }
    norm_sq += v * v;
  }
  if norm_sq <= 0.0 || !norm_sq.is_finite() {
    return None;
  }
  let inv = 1.0f64 / norm_sq.sqrt();
  let offset = out.len();
  out.reserve(dims);
  for v in parsed {
    out.push((v * inv) as f32);
  }
  Some(offset)
}

async fn load_or_refresh_index(
  pool: &Arc<PgPool>,
  cache: &VectorCache,
  database: &str,
  schema: &str,
  req: &VectorSearchRequest,
) -> Result<(Arc<CachedVectorIndex>, bool), Failure> {
  let key = VectorIndexKey {
    schema: schema.to_string(),
    ontology: req.ontology.clone(),
    release: req.release.clone(),
    name: req.name.clone(),
    binding: req.binding.clone(),
    dimensions: req.dimensions,
  };
  let schema_q = quote(schema);
  let dims_i32 = i32::try_from(req.dimensions).map_err(|_| invalid("dimensions out of range"))?;

  // Fast metadata freshness probe (<0.5ms using index lookup).
  let meta_sql = format!(
    "SELECT count(*)::bigint AS n, max(indexed_at)::text AS latest
     FROM {schema_q}.semantic_vectors
     WHERE ontology = $1 AND release = $2 AND name = $3 AND binding = $4 AND dimensions = $5"
  );
  let ontology = req.ontology.clone();
  let release = req.release.clone();
  let name = req.name.clone();
  let binding = req.binding.clone();
  let (row_count, max_indexed_at): (i64, Option<String>) = pool
    .run(database, |client| {
      let meta_sql = meta_sql.clone();
      let ontology = ontology.clone();
      let release = release.clone();
      let name = name.clone();
      let binding = binding.clone();
      Box::pin(async move {
        let params: [&(dyn ToSql + Sync); 5] = [&ontology, &release, &name, &binding, &dims_i32];
        let meta_row = client.query_one(&meta_sql, &params).await.map_err(PgOpError::Pg)?;
        Ok((meta_row.get(0), meta_row.get(1)))
      })
    })
    .await?;

  {
    let guard = cache.indexes.read().await;
    if let Some(existing) = guard.get(&key)
      && existing.row_count == row_count
      && existing.max_indexed_at == max_indexed_at
    {
      existing.last_used_tick.store(cache.next_tick(), AtomicOrdering::Relaxed);
      return Ok((existing.clone(), true));
    }
  }

  // Load all vectors for this index partition once into a contiguous normalized f32 buffer.
  let load_sql = format!(
    "SELECT owner, type, id, revision, text_digest, vector::text
     FROM {schema_q}.semantic_vectors
     WHERE ontology = $1 AND release = $2 AND name = $3 AND binding = $4 AND dimensions = $5"
  );
  let rows = pool
    .run(database, |client| {
      let load_sql = load_sql.clone();
      let ontology = ontology.clone();
      let release = release.clone();
      let name = name.clone();
      let binding = binding.clone();
      Box::pin(async move {
        let params: [&(dyn ToSql + Sync); 5] = [&ontology, &release, &name, &binding, &dims_i32];
        client.query(&load_sql, &params).await.map_err(PgOpError::Pg)
      })
    })
    .await?;

  let mut flat_vectors = Vec::with_capacity(rows.len().saturating_mul(req.dimensions));
  let mut entries = HashMap::with_capacity(rows.len());
  for row in rows {
    let owner: String = row.get(0);
    let obj_type: String = row.get(1);
    let id: String = row.get(2);
    let revision: i64 = row.get(3);
    let text_digest: String = row.get(4);
    let vec_text: String = row.get(5);
    if let Some(offset) = parse_json_vector_into(&vec_text, req.dimensions, &mut flat_vectors) {
      entries.insert(
        (owner, obj_type, id),
        VectorEntry {
          offset,
          revision,
          text_digest,
        },
      );
    }
  }

  let bytes = flat_vectors.len().saturating_mul(std::mem::size_of::<f32>())
    + entries.len().saturating_mul(160);
  let loaded = Arc::new(CachedVectorIndex {
    dimensions: req.dimensions,
    row_count,
    max_indexed_at,
    flat_vectors,
    entries,
    bytes,
    last_used_tick: AtomicU64::new(cache.next_tick()),
  });
  cache.insert_with_eviction(key, loaded.clone()).await;
  Ok((loaded, false))
}

// Match SQL scope precedence only among fresh entries. Scenario revisions may differ.
fn fresh_entry<'a>(
  entries: &'a HashMap<(String, String, String), VectorEntry>,
  cand: &VectorCandidate,
  scopes: &[String],
  scenario: bool,
) -> Option<&'a VectorEntry> {
  std::iter::once(&cand.owner)
    .chain(scopes.iter().filter(|scope| *scope != &cand.owner))
    .find_map(|scope| {
      entries
        .get(&(scope.clone(), cand.obj_type.clone(), cand.id.clone()))
        .filter(|entry| entry.text_digest == cand.text_digest && (scenario || entry.revision == cand.revision))
    })
}

#[test]
fn vector_precedence_ignores_stale_entries() {
  let cand = VectorCandidate {
    owner: "owner".into(),
    obj_type: "item".into(),
    id: "id".into(),
    revision: 2,
    text_digest: "current".into(),
  };
  let mut entries = HashMap::new();
  for (offset, scope, revision, digest) in [
    (0, "owner", 1, "current"),
    (1, "group", 2, "old"),
    (2, "public", 2, "current"),
  ] {
    entries.insert(
      (scope.into(), cand.obj_type.clone(), cand.id.clone()),
      VectorEntry {
        offset,
        revision,
        text_digest: digest.into(),
      },
    );
  }
  let scopes = ["group".into(), "public".into()];
  assert_eq!(fresh_entry(&entries, &cand, &scopes, false).unwrap().offset, 2);
  assert_eq!(fresh_entry(&entries, &cand, &scopes, true).unwrap().offset, 0);
  assert!(fresh_entry(&entries, &cand, &scopes[..1], false).is_none());
}

pub async fn execute_vector_search(
  pool: &Arc<PgPool>,
  cache: &VectorCache,
  database: &str,
  schema: &str,
  request: VectorSearchRequest,
) -> Result<Value, Failure> {
  let started = Instant::now();
  if request.dimensions == 0 || request.dimensions > 8192 {
    return Err(invalid("Invalid vector dimensions"));
  }
  if request.query.len() != request.dimensions {
    return Err(invalid("Query vector length does not match dimensions"));
  }
  if request.limit == 0 || request.limit > 500 {
    return Err(invalid("Vector search limit must be between 1 and 500"));
  }
  if request.candidates.is_empty() {
    return Ok(json!({
      "items": [],
      "vectorCacheHit": true,
      "candidateCount": 0,
      "matchedCount": 0,
      "elapsedMs": started.elapsed().as_secs_f64() * 1000.0,
    }));
  }

  let q_unit = normalize_unit_f32(&request.query)
    .ok_or_else(|| failure(StatusCode::UNPROCESSABLE_ENTITY, "Query vector cannot be normalized"))?;

  let (index, cache_hit) = load_or_refresh_index(pool, cache, database, schema, &request).await?;
  let dims = index.dimensions;

  let mut scored: Vec<VectorHit> = Vec::with_capacity(request.candidates.len().min(4096));
  let mut matched_count: usize = 0;

  for cand in &request.candidates {
    let Some(entry) = fresh_entry(&index.entries, cand, &request.scopes, request.scenario) else {
      continue;
    };
    let slice = &index.flat_vectors[entry.offset..entry.offset + dims];
    let score = dot_f32_unrolled(slice, &q_unit);
    if !score.is_finite() {
      continue;
    }
    matched_count += 1;
    scored.push(VectorHit {
      owner: cand.owner.clone(),
      obj_type: cand.obj_type.clone(),
      id: cand.id.clone(),
      score,
    });
  }

  // Deterministic ordering matching `semantic.ts` (`score DESC`, then `type ASC`, then `id ASC`).
  scored.sort_by(|a, b| {
    b.score
      .total_cmp(&a.score)
      .then_with(|| a.obj_type.cmp(&b.obj_type))
      .then_with(|| a.id.cmp(&b.id))
  });
  scored.truncate(request.limit);

  Ok(json!({
    "items": scored,
    "vectorCacheHit": cache_hit,
    "candidateCount": request.candidates.len(),
    "matchedCount": matched_count,
    "elapsedMs": started.elapsed().as_secs_f64() * 1000.0,
  }))
}

#[cfg(test)]
mod unit_tests {
  use super::*;

  #[test]
  fn dot_product_and_normalization_exact() {
    let a = normalize_unit_f32(&[3.0, 4.0, 0.0, 0.0, 0.0]).unwrap();
    let b = normalize_unit_f32(&[3.0, 4.0, 0.0, 0.0, 0.0]).unwrap();
    let c = normalize_unit_f32(&[-4.0, 3.0, 0.0, 0.0, 0.0]).unwrap();
    assert!((dot_f32_unrolled(&a, &b) - 1.0).abs() < 1e-6);
    assert!(dot_f32_unrolled(&a, &c).abs() < 1e-6);
  }
}
