//! HTTP server routes, application state, observability metrics, and graceful shutdown.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::rejection::JsonRejection;
use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use tokio::sync::{Mutex, Notify, RwLock};

use crate::checkpoint::{checkpoint, data_dir, restore};
use crate::funnel::{catch_up, catch_up_pinned, latest_commits};
use crate::overlay::{load_overlay, Overlay};
use crate::pg::PgPool;
use crate::query::query;
use crate::sql::{execute_sql_query, SqlQueryRequest};
use crate::store::{ensure_scopes_loaded, load, max_bytes, Snapshot};
use crate::timeseries::{execute_timeseries, TimeSeriesQueryRequest};
use crate::types::{failure, internal, kernel_env, stale, Failure, LoadRequest, QueryRequest, ScenarioRequest, PROTOCOL};
use crate::vector::{execute_vector_search, VectorCache, VectorSearchRequest};

/// Constant-time byte slice equality check for bearer token authentication.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
  if a.len() != b.len() {
    return false;
  }
  let mut diff = 0u8;
  for (&x, &y) in a.iter().zip(b.iter()) {
    diff |= x ^ y;
  }
  diff == 0
}

/// Runtime observability counters exposed via `/health`.
#[derive(Default)]
pub struct Metrics {
  /// How many projections this process has loaded or restored.
  pub loads: AtomicUsize,
  /// Total `/query` requests received.
  pub queries: AtomicU64,
  /// Total queries returned as 422 fallback (reference evaluation or memory budget fallback).
  pub fallbacks: AtomicU64,
  /// Total queries returned as 409 stale (projection/commit/scenario mismatch or catch-up budget limit).
  pub stale: AtomicU64,
  /// Total cold owner/org partitions evicted from memory via LRU under `FOUNDRY_KERNEL_MAX_BYTES`.
  pub evictions: AtomicU64,
  /// True when the last load, catch-up, or overlay operation encountered `EIGOS_KERNEL_MAX_BYTES`.
  pub over_budget: AtomicBool,
}

/// Shared process state: current snapshot, writer serialization lock, pooled PG connections, checkpoint dedup,
/// runtime metrics, Scenario overlay LRU cache, per-owner monotonic LRU clock, and optional loopback bearer token.
pub struct AppState {
  pub snapshot: RwLock<Option<Arc<Snapshot>>>,
  /// Serializes snapshot mutations (`load_route`, `ensure_scopes_loaded`, and `catch_up`) so commits are never lost.
  pub writer: Mutex<()>,
  /// Bounded async PostgreSQL connection pool shared by load, funnel, checkpoint, and overlay readers.
  pub pool: Arc<PgPool>,
  /// In-memory contiguous normalized f32 vector search cache for `semantic_vectors`.
  pub vectors: Arc<VectorCache>,
  /// Last snapshot written as a checkpoint; lock serializes checkpoint writes.
  pub checkpointed: Mutex<Option<(Arc<Snapshot>, Value)>>,
  pub metrics: Metrics,
  /// Monotonic LRU access clock & last-used tick per owner/org scope for hot-warm tiering under memory pressure.
  pub lru_clock: AtomicU64,
  pub scope_lru: Mutex<HashMap<String, u64>>,
  /// Cached Scenario overlays by `(projection, scope_key, scenario_id)` with last-use timestamp.
  #[allow(clippy::type_complexity)]
  pub overlays: Mutex<HashMap<(String, String, String), (Arc<Overlay>, Instant)>>,
  /// Required loopback bearer token from `EIGOS_KERNEL_AUTH_TOKEN`, if configured.
  pub auth_token: Option<String>,
  /// Optional pinned database URL from `EIGOS_KERNEL_DATABASE_URL`.
  pub pinned_database: Option<String>,
  /// Wakes background `follow` immediately when a projection finishes loading so `LISTEN` attaches with zero delay.
  pub load_notify: Notify,
}

pub type Shared = Arc<AppState>;

impl AppState {
  pub fn new() -> Shared {
    Self::with_auth(
      kernel_env("AUTH_TOKEN").filter(|v| !v.is_empty()),
      kernel_env("DATABASE_URL").filter(|v| !v.is_empty()),
    )
  }

  pub fn with_auth(auth_token: Option<String>, pinned_database: Option<String>) -> Shared {
    Arc::new(Self {
      snapshot: RwLock::new(None),
      writer: Mutex::new(()),
      pool: PgPool::new(),
      vectors: VectorCache::new(),
      checkpointed: Mutex::new(None),
      metrics: Metrics::default(),
      lru_clock: AtomicU64::new(0),
      scope_lru: Default::default(),
      overlays: Default::default(),
      auth_token,
      pinned_database,
      load_notify: Notify::new(),
    })
  }

  /// Updates the monotonic LRU access tick for each queried scope.
  pub async fn touch_scopes(&self, scopes: &[String]) {
    if scopes.is_empty() {
      return;
    }
    let mut guard = self.scope_lru.lock().await;
    for scope in scopes {
      let tick = self.lru_clock.fetch_add(1, Ordering::Relaxed) + 1;
      guard.insert(scope.clone(), tick);
    }
  }
}

#[allow(clippy::result_large_err)]
async fn require_bearer_auth(State(state): State<Shared>, req: Request, next: Next) -> Result<Response, Response> {
  if let Some(expected) = state.auth_token.as_deref() {
    let provided = req
      .headers()
      .get(header::AUTHORIZATION)
      .and_then(|v| v.to_str().ok())
      .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")));
    match provided {
      Some(token) if constant_time_eq(token.as_bytes(), expected.as_bytes()) => {}
      _ => return Err(failure(StatusCode::UNAUTHORIZED, "Unauthorized").into_response()),
    }
  }
  Ok(next.run(req).await)
}

pub async fn health(State(state): State<Shared>) -> Json<Value> {
  let snapshot = state.snapshot.read().await.clone();
  let (overlay_count, overlay_bytes) = {
    let overlays = state.overlays.lock().await;
    (overlays.len(), overlays.values().map(|(o, _)| o.bytes).sum::<usize>())
  };
  let (vector_indexes, vector_bytes) = state.vectors.stats().await;
  let limit = max_bytes();
  let queries = state.metrics.queries.load(Ordering::Relaxed);
  let fallbacks = state.metrics.fallbacks.load(Ordering::Relaxed);
  let stale_count = state.metrics.stale.load(Ordering::Relaxed);
  let evictions = state.metrics.evictions.load(Ordering::Relaxed);
  let pool_idle = state.pool.idle_count();

  Json(match snapshot {
    Some(s) => {
      let total_bytes = s.bytes.saturating_add(overlay_bytes);
      let over = state.metrics.over_budget.load(Ordering::Relaxed) || limit.is_some_and(|m| total_bytes > m);
      json!({
        "status": "ok",
        "protocol": PROTOCOL,
        "hydrate": true,
        "sql": true,
        "vector": true,
        "vectorIndexes": vector_indexes,
        "vectorBytes": vector_bytes,
        "loaded": true,
        "loads": state.metrics.loads.load(Ordering::Relaxed),
        "projection": s.request.projection,
        "release": s.request.release,
        "definitionDigest": s.request.definition_digest,
        "objects": s.objects,
        "edges": s.edge_count,
        "changed": s.changed_count(),
        "owners": s.owner_count(),
        "evictedOwners": s.evicted_scopes.len(),
        "evictions": evictions,
        "lazyTiering": s.lazy_tiering,
        "bytes": s.bytes,
        "overlayBytes": overlay_bytes,
        "maxBytes": limit,
        "overBudget": over,
        "queries": queries,
        "fallbacks": fallbacks,
        "stale": stale_count,
        "overlays": overlay_count,
        "poolIdle": pool_idle
      })
    }
    None => json!({
      "status": "ok",
      "protocol": PROTOCOL,
      "hydrate": true,
      "sql": true,
      "vector": true,
      "vectorIndexes": vector_indexes,
      "vectorBytes": vector_bytes,
      "loaded": false,
      "loads": state.metrics.loads.load(Ordering::Relaxed),
      "owners": 0,
      "evictedOwners": 0,
      "evictions": evictions,
      "bytes": 0,
      "overlayBytes": overlay_bytes,
      "maxBytes": limit,
      "overBudget": state.metrics.over_budget.load(Ordering::Relaxed),
      "queries": queries,
      "fallbacks": fallbacks,
      "stale": stale_count,
      "overlays": overlay_count,
      "poolIdle": pool_idle
    }),
  })
}

/// The last commit applied for each owner.
pub async fn positions(State(state): State<Shared>) -> Json<Value> {
  let snapshot = state.snapshot.read().await.clone();
  Json(json!(snapshot.map(|s| s.applied.clone()).unwrap_or_default()))
}

/// Loads a projection: from its last checkpoint when that matches the database, otherwise from storage.
pub async fn load_route(State(state): State<Shared>, Json(request): Json<LoadRequest>) -> Result<Json<Value>, Failure> {
  if let Some(pinned) = state.pinned_database.as_deref()
    && request.database != pinned
  {
    return Err(failure(StatusCode::FORBIDDEN, "Database URL does not match EIGOS_KERNEL_DATABASE_URL"));
  }
  let started = Instant::now();
  let (snapshot, restored) = {
    // The Funnel waits, so no commit is applied to the version this load replaces.
    let _writer = state.writer.lock().await;
    let restored_result = match restore(&state.pool, &request).await {
      Ok(Some(snapshot)) => Ok((snapshot, true)),
      Ok(None) => load(&state.pool, request).await.map(|s| (s, false)),
      Err(err) => Err(err),
    };
    let (snapshot, restored) = match restored_result {
      Ok(pair) => pair,
      Err(err) => {
        if err.0 == StatusCode::INSUFFICIENT_STORAGE {
          state.metrics.over_budget.store(true, Ordering::Relaxed);
        }
        return Err(err);
      }
    };
    state.metrics.over_budget.store(false, Ordering::Relaxed);
    state.overlays.lock().await.clear();
    state.scope_lru.lock().await.clear();
    let snapshot = Arc::new(snapshot);
    *state.snapshot.write().await = Some(snapshot.clone());
    state.metrics.loads.fetch_add(1, Ordering::Relaxed);
    state.load_notify.notify_waiters();
    (snapshot, restored)
  };

  if restored {
    // A restored version is as old as its checkpoint, so every owner's commits since are applied before the load answers.
    let found = latest_commits(&state.pool, &snapshot, 0).await?;
    for (owner, latest) in found {
      if latest > snapshot.position(&owner) {
        catch_up(&state, &owner, &owner, Some(latest)).await?;
      }
    }
  } else if data_dir().is_some() && !snapshot.rls_restricted && !snapshot.lazy_tiering && snapshot.evicted_scopes.is_empty() {
    // A checkpoint of the loaded version lets the next start skip the full load.
    let (state, snapshot) = (state.clone(), snapshot.clone());
    tokio::spawn(async move { let _ = checkpoint(&state, &snapshot).await; });
  }

  let current = state.snapshot.read().await.clone().unwrap_or(snapshot);
  Ok(Json(json!({
    "objects": current.objects,
    "edges": current.edge_count,
    "bytes": current.bytes,
    "owners": current.owner_count(),
    "restored": restored,
    "elapsedMs": started.elapsed().as_secs_f64() * 1000.0
  })))
}

/// Writes a checkpoint of the current version now.
pub async fn checkpoint_route(State(state): State<Shared>) -> Result<Json<Value>, Failure> {
  let snapshot = state
    .snapshot
    .read()
    .await
    .clone()
    .ok_or_else(|| failure(StatusCode::SERVICE_UNAVAILABLE, "No projection is loaded"))?;
  Ok(Json(checkpoint(&state, &snapshot).await?))
}

async fn execute_query(state: &Shared, request: QueryRequest) -> Result<Value, Failure> {
  let unloaded = || failure(StatusCode::SERVICE_UNAVAILABLE, "No projection is loaded");
  let mut snapshot = state.snapshot.read().await.clone().ok_or_else(unloaded)?;
  if request.projection.as_ref().is_some_and(|p| p != &snapshot.request.projection) {
    return Err(stale("the kernel holds another projection"));
  }
  let effective_scopes: Vec<String> = if request.scopes.is_empty() {
    vec![request.owner.clone()]
  } else {
    request.scopes.clone()
  };
  state.touch_scopes(&effective_scopes).await;

  // Lazily populate any unloaded (RLS / lazy-tiered) or LRU-evicted scopes before serving or catching up.
  if effective_scopes.iter().any(|s| snapshot.scope_needs_load(s)) {
    ensure_scopes_loaded(state, &request.owner, &effective_scopes).await?;
    snapshot = state.snapshot.read().await.clone().ok_or_else(unloaded)?;
    if request.projection.as_ref().is_some_and(|p| p != &snapshot.request.projection) {
      return Err(stale("the kernel holds another projection"));
    }
  }

  let mut pending: Vec<(String, i64)> = Vec::new();
  if !request.min_commits.is_empty() {
    for scope in &effective_scopes {
      if let Some(&needed) = request.min_commits.get(scope)
        && snapshot.position(scope) < needed
      {
        pending.push((scope.clone(), needed));
      }
    }
  } else if let Some(needed) = request.min_commit
    && snapshot.position(&request.owner) < needed
  {
    pending.push((request.owner.clone(), needed));
  }

  if !pending.is_empty() {
    let resident_scopes: Vec<String> = effective_scopes
      .iter()
      .filter(|s| !snapshot.scope_needs_load(s))
      .cloned()
      .collect();
    // Scope commits are applied in a task of their own, so a query that stops waiting does not interrupt them.
    let pending_check = pending.clone();
    let pinned_scopes = effective_scopes.clone();
    let task = tokio::spawn({
      let state = state.clone();
      let actor = request.owner.clone();
      async move {
        for (scope, needed) in pending {
          catch_up_pinned(&state, &actor, &scope, Some(needed), &pinned_scopes).await?;
        }
        Ok::<(), Failure>(())
      }
    });
    match tokio::time::timeout(Duration::from_millis(request.wait_ms.unwrap_or(2000)), task).await {
      Ok(Ok(result)) => result?,
      Ok(Err(error)) => return Err(internal(error)),
      Err(_) => return Err(stale("the kernel is still applying the owner's commits")),
    }
    snapshot = state.snapshot.read().await.clone().ok_or_else(unloaded)?;
    if request.projection.as_ref().is_some_and(|p| p != &snapshot.request.projection) {
      return Err(stale("the kernel holds another projection"));
    }
    if resident_scopes.iter().any(|s| snapshot.scope_needs_load(s))
      || effective_scopes.iter().any(|s| snapshot.evicted_scopes.contains(s))
    {
      ensure_scopes_loaded(state, &request.owner, &effective_scopes).await?;
      snapshot = state.snapshot.read().await.clone().ok_or_else(unloaded)?;
      if request.projection.as_ref().is_some_and(|p| p != &snapshot.request.projection) {
        return Err(stale("the kernel holds another projection"));
      }
      if resident_scopes.iter().any(|s| snapshot.scope_needs_load(s))
        || effective_scopes.iter().any(|s| snapshot.evicted_scopes.contains(s))
      {
        return Err(stale("memory budget exceeded"));
      }
    }
    for (scope, needed) in &pending_check {
      if snapshot.position(scope) < *needed {
        return Err(stale("the kernel has not seen the commit"));
      }
    }
  }

  let commit = snapshot.position(&request.owner);
  let commits: HashMap<String, i64> = effective_scopes.iter().map(|s| (s.clone(), snapshot.position(s))).collect();
  let overlay = match &request.scenario {
    Some(scenario) => Some(load_overlay(state, &snapshot, &request.owner, &effective_scopes, scenario).await?),
    None => None,
  };
  let mut value = query(&snapshot, request, overlay).await?;
  value["commit"] = json!(commit);
  value["commits"] = json!(commits);
  Ok(value)
}

pub async fn query_route(
  State(state): State<Shared>,
  payload: Result<Json<QueryRequest>, JsonRejection>,
) -> Result<Json<Value>, Failure> {
  state.metrics.queries.fetch_add(1, Ordering::Relaxed);
  let Json(request) = match payload {
    Ok(json) => json,
    Err(rejection) => {
      if rejection.status() == StatusCode::UNPROCESSABLE_ENTITY {
        state.metrics.fallbacks.fetch_add(1, Ordering::Relaxed);
      }
      return Err(failure(rejection.status(), rejection.body_text()));
    }
  };
  match execute_query(&state, request).await {
    Ok(value) => Ok(Json(value)),
    Err(err) => {
      match err.0 {
        StatusCode::UNPROCESSABLE_ENTITY => { state.metrics.fallbacks.fetch_add(1, Ordering::Relaxed); }
        StatusCode::CONFLICT => { state.metrics.stale.fetch_add(1, Ordering::Relaxed); }
        _ => {}
      }
      Err(err)
    }
  }
}

/// Waits for SIGTERM or SIGINT, then writes a last checkpoint so the next start restores the latest version.
pub async fn shutdown(state: Shared) {
  let terminate = async {
    if let Ok(mut signal) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
      signal.recv().await;
    }
  };
  tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate => {} }
  if data_dir().is_some()
    && let Some(snapshot) = state.snapshot.read().await.clone()
    && !snapshot.rls_restricted
    && !snapshot.lazy_tiering
    && snapshot.evicted_scopes.is_empty()
  {
    let _ = checkpoint(&state, &snapshot).await;
  }
}

#[allow(clippy::too_many_arguments)]
async fn prepare_snapshot(
  state: &Shared,
  owner: &str,
  scopes: &[String],
  projection: Option<&str>,
  min_commit: Option<i64>,
  min_commits: &HashMap<String, i64>,
  wait_ms: Option<u64>,
  scenario: Option<&ScenarioRequest>,
) -> Result<(Arc<Snapshot>, i64, HashMap<String, i64>, Option<Arc<Overlay>>), Failure> {
  let unloaded = || failure(StatusCode::SERVICE_UNAVAILABLE, "No projection is loaded");
  let mut snapshot = state.snapshot.read().await.clone().ok_or_else(unloaded)?;
  if projection.is_some_and(|p| p != snapshot.request.projection.as_str()) {
    return Err(stale("the kernel holds another projection"));
  }
  let effective_scopes: Vec<String> = if scopes.is_empty() {
    vec![owner.to_string()]
  } else {
    scopes.to_vec()
  };
  state.touch_scopes(&effective_scopes).await;

  if effective_scopes.iter().any(|s| snapshot.scope_needs_load(s)) {
    ensure_scopes_loaded(state, owner, &effective_scopes).await?;
    snapshot = state.snapshot.read().await.clone().ok_or_else(unloaded)?;
    if projection.is_some_and(|p| p != snapshot.request.projection.as_str()) {
      return Err(stale("the kernel holds another projection"));
    }
  }

  let mut pending: Vec<(String, i64)> = Vec::new();
  if !min_commits.is_empty() {
    for scope in &effective_scopes {
      if let Some(&needed) = min_commits.get(scope)
        && snapshot.position(scope) < needed
      {
        pending.push((scope.clone(), needed));
      }
    }
  } else if let Some(needed) = min_commit
    && snapshot.position(owner) < needed
  {
    pending.push((owner.to_string(), needed));
  }

  if !pending.is_empty() {
    let resident_scopes: Vec<String> = effective_scopes
      .iter()
      .filter(|s| !snapshot.scope_needs_load(s))
      .cloned()
      .collect();
    let pending_check = pending.clone();
    let pinned_scopes = effective_scopes.clone();
    let task = tokio::spawn({
      let state = state.clone();
      let actor = owner.to_string();
      async move {
        for (scope, needed) in pending {
          catch_up_pinned(&state, &actor, &scope, Some(needed), &pinned_scopes).await?;
        }
        Ok::<(), Failure>(())
      }
    });
    match tokio::time::timeout(Duration::from_millis(wait_ms.unwrap_or(2000)), task).await {
      Ok(Ok(result)) => result?,
      Ok(Err(error)) => return Err(internal(error)),
      Err(_) => return Err(stale("the kernel is still applying the owner's commits")),
    }
    snapshot = state.snapshot.read().await.clone().ok_or_else(unloaded)?;
    if projection.is_some_and(|p| p != snapshot.request.projection.as_str()) {
      return Err(stale("the kernel holds another projection"));
    }
    if resident_scopes.iter().any(|s| snapshot.scope_needs_load(s))
      || effective_scopes.iter().any(|s| snapshot.evicted_scopes.contains(s))
    {
      ensure_scopes_loaded(state, owner, &effective_scopes).await?;
      snapshot = state.snapshot.read().await.clone().ok_or_else(unloaded)?;
      if projection.is_some_and(|p| p != snapshot.request.projection.as_str()) {
        return Err(stale("the kernel holds another projection"));
      }
      if resident_scopes.iter().any(|s| snapshot.scope_needs_load(s))
        || effective_scopes.iter().any(|s| snapshot.evicted_scopes.contains(s))
      {
        return Err(stale("memory budget exceeded"));
      }
    }
    for (scope, needed) in &pending_check {
      if snapshot.position(scope) < *needed {
        return Err(stale("the kernel has not seen the commit"));
      }
    }
  }

  let commit = snapshot.position(owner);
  let commits: HashMap<String, i64> = effective_scopes.iter().map(|s| (s.clone(), snapshot.position(s))).collect();
  let overlay = match scenario {
    Some(sc) => Some(load_overlay(state, &snapshot, owner, &effective_scopes, sc).await?),
    None => None,
  };
  Ok((snapshot, commit, commits, overlay))
}

pub async fn sql_query_route(
  State(state): State<Shared>,
  payload: Result<Json<SqlQueryRequest>, JsonRejection>,
) -> Result<Json<Value>, Failure> {
  state.metrics.queries.fetch_add(1, Ordering::Relaxed);
  let Json(request) = match payload {
    Ok(json) => json,
    Err(rejection) => return Err(failure(rejection.status(), rejection.body_text())),
  };
  let (snapshot, commit, commits, overlay) = prepare_snapshot(
    &state,
    &request.owner,
    &request.scopes,
    request.projection.as_deref(),
    request.min_commit,
    &request.min_commits,
    request.wait_ms,
    request.scenario.as_ref(),
  )
  .await
  .inspect_err(|err| {
    if err.0 == StatusCode::CONFLICT {
      state.metrics.stale.fetch_add(1, Ordering::Relaxed);
    }
  })?;
  let mut value = execute_sql_query(&snapshot, request, overlay).await?;
  value["commit"] = json!(commit);
  value["commits"] = json!(commits);
  Ok(Json(value))
}

pub async fn timeseries_route(
  State(state): State<Shared>,
  Json(request): Json<TimeSeriesQueryRequest>,
) -> Result<Json<Value>, Failure> {
  let snapshot = state
    .snapshot
    .read()
    .await
    .clone()
    .ok_or_else(|| failure(StatusCode::SERVICE_UNAVAILABLE, "No projection is loaded"))?;
  let value = execute_timeseries(
    &state.pool,
    &snapshot.request.database,
    &snapshot.request.schema,
    &snapshot.request.projection,
    request,
  )
  .await?;
  Ok(Json(value))
}

pub async fn vector_search_route(
  State(state): State<Shared>,
  payload: Result<Json<VectorSearchRequest>, JsonRejection>,
) -> Result<Json<Value>, Failure> {
  state.metrics.queries.fetch_add(1, Ordering::Relaxed);
  let Json(request) = match payload {
    Ok(json) => json,
    Err(rejection) => return Err(failure(rejection.status(), rejection.body_text())),
  };
  let snapshot = state
    .snapshot
    .read()
    .await
    .clone()
    .ok_or_else(|| failure(StatusCode::SERVICE_UNAVAILABLE, "No projection is loaded"))?;
  let value = execute_vector_search(
    &state.pool,
    &state.vectors,
    &snapshot.request.database,
    &snapshot.request.schema,
    request,
  )
  .await?;
  Ok(Json(value))
}

pub fn router(state: Shared) -> Router {
  Router::new()
    .route("/health", get(health))
    .route("/positions", get(positions))
    .route("/load", post(load_route))
    .route("/query", post(query_route))
    .route("/sql/query", post(sql_query_route))
    .route("/timeseries/query", post(timeseries_route))
    .route("/vector/search", post(vector_search_route))
    .route("/checkpoint", post(checkpoint_route))
    .route_layer(middleware::from_fn_with_state(state.clone(), require_bearer_auth))
    .layer(axum::extract::DefaultBodyLimit::max(64 * 1024 * 1024))
    .with_state(state)
}
