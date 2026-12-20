//! Scenario overlay loading, caching, and memory-budget-aware eviction.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{BooleanBuilder, RecordBatch, StringBuilder};
use datafusion::datasource::MemTable;
use serde_json::Value;
use tokio_postgres::IsolationLevel;

use crate::arrow_util::ObjectBuilder;
use crate::pg::PgOpError;
use crate::server::Shared;
use crate::store::{max_bytes, table_has_column, Snapshot};
use crate::types::{
  fallback, internal, object_schema, quote, scenario_link_schema, stale, strings_schema, Failure, ScenarioRequest,
  OVERLAYS,
};

/// One owner's Scenario at one revision, as the reference's Scenario view reads it over the live data:
/// - each type's rows the Scenario stages, with `$sid` the ids it changed or deleted, and the staged rows that exist;
/// - each link's staged edges that differ from the live ones, `$sremoved` true for an edge the Scenario removes.
pub struct Overlay {
  pub owner: String,
  pub revision: i64,
  pub objects: HashMap<String, (Arc<MemTable>, Arc<MemTable>)>,
  pub links: HashMap<String, Arc<MemTable>>,
  pub bytes: usize,
}

/// Reads an owner's Scenario at the revision the query saw, or reuses the last read of that revision.
/// Sets `eigos.owner` on the read-only transaction immediately so active PostgreSQL Owner RLS admits authorized
/// private, Organization, and shared Scenario staged rows without dropping them, and skips loading staged rows
/// when `scenario_owner` is not in the caller's `effective_scopes` (e.g. a shared private Scenario metadata reader).
pub async fn load_overlay(
  state: &Shared,
  snapshot: &Snapshot,
  actor_owner: &str,
  effective_scopes: &[String],
  scenario: &ScenarioRequest,
) -> Result<Arc<Overlay>, Failure> {
  let scenario_owner = scenario.owner.as_deref().unwrap_or(actor_owner);
  let can_read_owner = effective_scopes.iter().any(|s| s == scenario_owner);
  let cache_scope = if actor_owner == scenario_owner && can_read_owner {
    scenario_owner.to_string()
  } else {
    format!("{actor_owner}\0{scenario_owner}\0{can_read_owner}")
  };
  let key = (snapshot.request.projection.clone(), cache_scope, scenario.id.clone());
  {
    let mut overlays = state.overlays.lock().await;
    if let Some((known, used)) = overlays.get_mut(&key).filter(|(o, _)| o.revision == scenario.revision) {
      *used = Instant::now();
      return Ok(known.clone());
    }
  }

  let req = snapshot.request.clone();
  let links_list = snapshot.links.clone();
  let actor_owned = actor_owner.to_string();
  let scenario_owner_owned = scenario_owner.to_string();
  let scenario_id = scenario.id.clone();
  let expected_revision = scenario.revision;

  let read = state
    .pool
    .run(&snapshot.request.database, move |client| {
      let req = req.clone();
      let links_list = links_list.clone();
      let actor_owned = actor_owned.clone();
      let scenario_owner_owned = scenario_owner_owned.clone();
      let scenario_id = scenario_id.clone();
      Box::pin(async move {
        let tx = client
          .build_transaction()
          .isolation_level(IsolationLevel::RepeatableRead)
          .read_only(true)
          .start()
          .await?;
        let actor_ref = actor_owned.as_str();
        // Set `eigos.owner` immediately so PostgreSQL RLS admits authorized private/Organization/invited Scenario rows!
        tx.execute("SELECT set_config('eigos.owner', $1, true)", &[&actor_ref]).await?;
        let schema = quote(&req.schema);
        let id = scenario_id.as_str();
        let owner_ref = scenario_owner_owned.as_str();
        // Bound as text and cast, so the indexes on the uuid columns apply.
        let revision: Option<i64> = tx
          .query_opt(
            &format!("SELECT revision FROM {schema}.scenarios WHERE id=($1::text)::uuid AND owner=$2"),
            &[&id, &owner_ref],
          )
          .await?
          .map(|row| row.get(0));
        if revision != Some(expected_revision) {
          let _ = tx.commit().await;
          return Err(PgOpError::App(stale("the Scenario changed")));
        }

        if !can_read_owner {
          tx.commit().await?;
          return Ok::<_, PgOpError>(Arc::new(Overlay {
            owner: scenario_owner_owned,
            revision: expected_revision,
            objects: HashMap::new(),
            links: HashMap::new(),
            bytes: 0,
          }));
        }

        let mut overlay_bytes = 0usize;
        let mut objects = HashMap::new();
        let rows = tx
          .query(
            &format!(
              "SELECT type, id, revision, properties::text FROM {schema}.scenario_objects WHERE scenario_id=($1::text)::uuid AND owner=$2 ORDER BY type"
            ),
            &[&id, &owner_ref],
          )
          .await?;
        type OverlayObjectEdit = (String, i64, Option<(Value, String)>);
        let mut by_type: BTreeMap<String, Vec<OverlayObjectEdit>> = BTreeMap::new();
        for row in &rows {
          let rev: i64 = row.get(2);
          let properties = match row.get::<_, Option<&str>>(3) {
            Some(raw) => Some((serde_json::from_str::<Value>(raw).map_err(internal)?, raw.to_string())),
            None => None,
          };
          by_type.entry(row.get(0)).or_default().push((row.get(1), rev, properties));
        }
        for (kind, staged) in by_type {
          let Some(def) = req.types.iter().find(|t| t.name == kind) else { continue };
          let mut ids = StringBuilder::new();
          let mut builder = ObjectBuilder::new(def);
          for (object, rev, properties) in &staged {
            ids.append_value(object);
            if let Some((properties, raw)) = properties {
              builder.push_with_raw(def, object, *rev, properties, Some(raw.as_str()), &req.ranks);
            }
          }
          let changed = RecordBatch::try_new(strings_schema(&["$sid"]), vec![Arc::new(ids.finish())]).map_err(internal)?;
          let schema = object_schema(def);
          let live = builder.finish(schema.clone())?;
          overlay_bytes = overlay_bytes
            .saturating_add(changed.get_array_memory_size())
            .saturating_add(live.get_array_memory_size());
          objects.insert(
            kind,
            (
              Arc::new(MemTable::try_new(changed.schema(), vec![vec![changed]]).map_err(internal)?),
              Arc::new(MemTable::try_new(schema, vec![vec![live]]).map_err(internal)?),
            ),
          );
        }

        let mut links = HashMap::new();
        let has_scope_cols = table_has_column(&tx, &schema, "scenario_links", "from_scope").await?
          && table_has_column(&tx, &schema, "scenario_links", "to_scope").await?;
        // Include ALL staged scenario_links rows for (scenario_id, owner) so add-then-remove (removed=true)
        // and remove-then-readd (removed=false) unconditionally override live links just like scenario_objects.
        let link_sql = if has_scope_cols {
          format!(
            "SELECT type, from_id, to_id, COALESCE(from_scope, owner), COALESCE(to_scope, owner), removed
             FROM {schema}.scenario_links
             WHERE scenario_id=($1::text)::uuid AND owner=$2 ORDER BY type"
          )
        } else {
          format!(
            "SELECT type, from_id, to_id, owner, owner, removed
             FROM {schema}.scenario_links
             WHERE scenario_id=($1::text)::uuid AND owner=$2 ORDER BY type"
          )
        };
        let rows = tx.query(&link_sql, &[&id, &owner_ref]).await?;
        type StagedLinkRow = (String, String, String, String, bool);
        let mut by_link: BTreeMap<String, Vec<StagedLinkRow>> = BTreeMap::new();
        for row in &rows {
          by_link
            .entry(row.get(0))
            .or_default()
            .push((row.get(1), row.get(2), row.get(3), row.get(4), row.get(5)));
        }
        let link_schema = scenario_link_schema();
        for (link, staged) in by_link {
          if !links_list.contains(&link) { continue; }
          let (mut from, mut to, mut from_scope, mut to_scope, mut removed) = (
            StringBuilder::new(),
            StringBuilder::new(),
            StringBuilder::new(),
            StringBuilder::new(),
            BooleanBuilder::new(),
          );
          for (f, t, fs, ts, r) in &staged {
            from.append_value(f);
            to.append_value(t);
            from_scope.append_value(fs);
            to_scope.append_value(ts);
            removed.append_value(*r);
          }
          let batch = RecordBatch::try_new(
            link_schema.clone(),
            vec![
              Arc::new(from.finish()),
              Arc::new(to.finish()),
              Arc::new(from_scope.finish()),
              Arc::new(to_scope.finish()),
              Arc::new(removed.finish()),
            ],
          )
          .map_err(internal)?;
          overlay_bytes = overlay_bytes.saturating_add(batch.get_array_memory_size());
          links.insert(link, Arc::new(MemTable::try_new(link_schema.clone(), vec![vec![batch]]).map_err(internal)?));
        }
        tx.commit().await?;
        Ok::<_, PgOpError>(Arc::new(Overlay {
          owner: scenario_owner_owned,
          revision: expected_revision,
          objects,
          links,
          bytes: overlay_bytes,
        }))
      })
    })
    .await?;

  let mut overlays = state.overlays.lock().await;
  if let Some(limit) = max_bytes() {
    if snapshot.bytes.saturating_add(read.bytes) > limit {
      overlays.clear();
      state.metrics.over_budget.store(true, Ordering::Relaxed);
      return Err(fallback("memory budget exceeded while loading Scenario overlay"));
    }
    loop {
      let cached: usize = overlays.values().map(|(o, _)| o.bytes).sum();
      if snapshot.bytes.saturating_add(cached).saturating_add(read.bytes) <= limit { break; }
      let Some(oldest) = overlays.iter().min_by_key(|(_, (_, used))| *used).map(|(k, _)| k.clone()) else { break };
      overlays.remove(&oldest);
    }
  }
  overlays.insert(key, (read.clone(), Instant::now()));
  while overlays.len() > OVERLAYS {
    let Some(oldest) = overlays.iter().min_by_key(|(_, (_, used))| *used).map(|(k, _)| k.clone()) else { break };
    overlays.remove(&oldest);
  }
  Ok(read)
}
