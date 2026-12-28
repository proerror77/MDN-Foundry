//! Commit-log ingestion (the Funnel): per-owner delta application, targeted compaction, and background polling.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio_postgres::IsolationLevel;

use crate::pg::{connect_listener, PgOpError, PgPool};
use crate::server::{AppState, Shared};
use crate::store::{
  compact_link_owner, compact_type_owner, evict_cold_scopes, max_bytes, table_has_column, ChangedRow, OwnerLinkStore,
  OwnerTypeStore, Snapshot,
};
use crate::types::{internal, quote, stale, Failure};

pub struct ProcessLogEdit {
  pub object_type: String,
  pub id: String,
  pub sequence: i64,
  pub release: String,
  pub before: Option<String>,
  pub after: Option<String>,
  pub source: Option<String>,
  pub actor: String,
  pub action: Option<String>,
  pub request_id: Option<String>,
  pub task_id: Option<String>,
  pub timestamp: String,
  pub recorded_at: String,
}

/// One owner's commits after `applied`: the latest commit, and in commit order each object's stored value after an edit
/// (none when deleted), each link change, and any ProcessLog source edits.
pub type CommitEdit = (String, String, Option<(i64, String)>);

pub struct LinkCommitEdit {
  pub link: String,
  pub from_id: String,
  pub to_id: String,
  pub from_scope: String,
  pub to_scope: String,
  pub operation: String,
}

pub struct Commits {
  pub latest: i64,
  pub edits: Vec<CommitEdit>,
  pub links: Vec<LinkCommitEdit>,
  pub pl_edits: Vec<ProcessLogEdit>,
}

#[derive(PartialEq)]
enum StateVal<'a> { Absent, Null, Str(&'a str) }

fn state_prop<'a>(v: &'a Option<Value>, prop: &str) -> Option<StateVal<'a>> {
  let Some(obj) = v.as_ref().and_then(Value::as_object) else { return Some(StateVal::Absent); };
  match obj.get(prop) {
    None => Some(StateVal::Absent),
    Some(Value::Null) => Some(StateVal::Null),
    Some(Value::String(s)) => Some(StateVal::Str(s.as_str())),
    _ => None,
  }
}

fn state_json(val: &StateVal<'_>) -> Value {
  match val {
    StateVal::Absent | StateVal::Null => Value::Null,
    StateVal::Str(s) => Value::String((*s).to_string()),
  }
}

pub async fn read_commits(
  pool: &Arc<PgPool>,
  snapshot: &Snapshot,
  actor_owner: &str,
  target_scope: &str,
  applied: i64,
) -> Result<Commits, Failure> {
  let req = snapshot.request.clone();
  let actor_owned = actor_owner.to_string();
  let owner_owned = target_scope.to_string();
  let pl_source_types: Vec<String> = snapshot
    .process_logs
    .iter()
    .map(|(pl, _)| pl.object_type.clone())
    .collect::<HashSet<_>>()
    .into_iter()
    .collect();
  pool
    .run(&snapshot.request.database, move |client| {
      let req = req.clone();
      let actor_owned = actor_owned.clone();
      let owner_owned = owner_owned.clone();
      let pl_source_types = pl_source_types.clone();
      Box::pin(async move {
        let schema = quote(&req.schema);
        let tx = client
          .build_transaction()
          .isolation_level(IsolationLevel::RepeatableRead)
          .read_only(true)
          .start()
          .await?;
        let actor_ref = actor_owned.as_str();
        let owner_ref = owner_owned.as_str();
        // Owner isolation admits this actor's own rows and authorized Organization/shared scopes.
        tx.execute("SELECT set_config('eigos.owner', $1, true)", &[&actor_ref]).await?;
        let latest: i64 = tx
          .query_one(
            format!("SELECT coalesce(max(commit_seq), 0)::bigint FROM {schema}.change_commits WHERE owner=$1").as_str(),
            &[&owner_ref],
          )
          .await?
          .get(0);
        if latest <= applied {
          tx.commit().await?;
          return Ok(Commits { latest, edits: Vec::new(), links: Vec::new(), pl_edits: Vec::new() });
        }
        let projection = &req.projection;
        let edits = tx
          .query(
            format!(
              "SELECT h.type, h.id, coalesce(o.revision, 1)::bigint, h.after_values::text
               FROM {schema}.change_commits c
               JOIN {schema}.edit_history h ON h.xact=c.xact AND h.owner=c.owner
               LEFT JOIN {schema}.objects o
                 ON o.projection=h.projection AND o.owner=h.owner AND o.type=h.type AND o.id=h.id
               WHERE c.owner=$1 AND c.commit_seq>$2 AND c.commit_seq<=$3 AND h.projection::text=$4
                 AND h.operation <> 'bitemporal_backfill'
               ORDER BY c.commit_seq, h.sequence"
            )
            .as_str(),
            &[&owner_ref, &applied, &latest, projection],
          )
          .await?
          .into_iter()
          .map(|row| {
            let rev: i64 = row.get(2);
            let after: Option<String> = row.get(3);
            (row.get(0), row.get(1), after.map(|s| (rev, s)))
          })
          .collect();
        let has_lh_scopes = table_has_column(&tx, &schema, "link_history", "from_scope").await?
          && table_has_column(&tx, &schema, "link_history", "to_scope").await?;
        let has_lk_scopes = table_has_column(&tx, &schema, "links", "from_scope").await?
          && table_has_column(&tx, &schema, "links", "to_scope").await?;
        let links_sql = match (has_lh_scopes, has_lk_scopes) {
          (true, true) => format!(
            "SELECT l.type, l.from_id, l.to_id,
                    COALESCE(l.from_scope, lk.from_scope, l.owner),
                    COALESCE(l.to_scope, lk.to_scope, l.owner),
                    l.operation
             FROM {schema}.change_commits c
             JOIN {schema}.link_history l ON l.xact=c.xact AND l.owner=c.owner
             LEFT JOIN {schema}.links lk
               ON lk.projection=l.projection AND lk.owner=l.owner AND lk.type=l.type
              AND lk.from_type=l.from_type AND lk.from_id=l.from_id
              AND lk.to_type=l.to_type AND lk.to_id=l.to_id
             WHERE c.owner=$1 AND c.commit_seq>$2 AND c.commit_seq<=$3 AND l.projection::text=$4
             ORDER BY c.commit_seq, l.sequence"
          ),
          (false, true) => format!(
            "SELECT l.type, l.from_id, l.to_id,
                    COALESCE(lk.from_scope, l.owner),
                    COALESCE(lk.to_scope, l.owner),
                    l.operation
             FROM {schema}.change_commits c
             JOIN {schema}.link_history l ON l.xact=c.xact AND l.owner=c.owner
             LEFT JOIN {schema}.links lk
               ON lk.projection=l.projection AND lk.owner=l.owner AND lk.type=l.type
              AND lk.from_type=l.from_type AND lk.from_id=l.from_id
              AND lk.to_type=l.to_type AND lk.to_id=l.to_id
             WHERE c.owner=$1 AND c.commit_seq>$2 AND c.commit_seq<=$3 AND l.projection::text=$4
             ORDER BY c.commit_seq, l.sequence"
          ),
          (true, false) => format!(
            "SELECT l.type, l.from_id, l.to_id,
                    COALESCE(l.from_scope, l.owner),
                    COALESCE(l.to_scope, l.owner),
                    l.operation
             FROM {schema}.change_commits c
             JOIN {schema}.link_history l ON l.xact=c.xact AND l.owner=c.owner
             WHERE c.owner=$1 AND c.commit_seq>$2 AND c.commit_seq<=$3 AND l.projection::text=$4
             ORDER BY c.commit_seq, l.sequence"
          ),
          (false, false) => format!(
            "SELECT l.type, l.from_id, l.to_id, l.owner, l.owner, l.operation
             FROM {schema}.change_commits c
             JOIN {schema}.link_history l ON l.xact=c.xact AND l.owner=c.owner
             WHERE c.owner=$1 AND c.commit_seq>$2 AND c.commit_seq<=$3 AND l.projection::text=$4
             ORDER BY c.commit_seq, l.sequence"
          ),
        };
        let links = tx
          .query(links_sql.as_str(), &[&owner_ref, &applied, &latest, projection])
          .await?
          .into_iter()
          .map(|row| LinkCommitEdit {
            link: row.get(0),
            from_id: row.get(1),
            to_id: row.get(2),
            from_scope: row.get(3),
            to_scope: row.get(4),
            operation: row.get(5),
          })
          .collect();
        let pl_edits = if pl_source_types.is_empty() {
          Vec::new()
        } else {
          tx.query(
            format!(
              "SELECT h.type, h.id, h.sequence, h.release, h.before_values::text, h.after_values::text,
                h.source, h.actor, h.action, h.request_id, h.task_id,
                (jsonb_build_object('t', coalesce(h.observed_at, h.happened_at))->>'t') AS ts,
                (jsonb_build_object('r', h.happened_at)->>'r') AS rec
              FROM {schema}.change_commits c
              JOIN {schema}.edit_history h ON h.xact=c.xact AND h.owner=c.owner
              WHERE c.owner=$1 AND c.commit_seq>$2 AND c.commit_seq<=$3
                AND h.operation <> 'bitemporal_backfill'
                AND h.type=ANY($4::text[])
              ORDER BY c.commit_seq, h.sequence"
            )
            .as_str(),
            &[&owner_ref, &applied, &latest, &pl_source_types],
          )
          .await?
          .into_iter()
          .map(|row| ProcessLogEdit {
            object_type: row.get(0),
            id: row.get(1),
            sequence: row.get(2),
            release: row.get(3),
            before: row.get(4),
            after: row.get(5),
            source: row.get(6),
            actor: row.get(7),
            action: row.get(8),
            request_id: row.get(9),
            task_id: row.get(10),
            timestamp: row.get(11),
            recorded_at: row.get(12),
          })
          .collect()
        };
        tx.commit().await?;
        Ok::<_, PgOpError>(Commits { latest, edits, links, pl_edits })
      })
    })
    .await
}

/// Applies ONE owner/scope's commits after the last one applied, up to its latest committed one, as a new snapshot version.
/// `actor_owner` sets `eigos.owner` for PostgreSQL RLS verification while reading `owner`'s commits.
pub async fn catch_up(state: &AppState, actor_owner: &str, owner: &str, needed: Option<i64>) -> Result<(), Failure> {
  let _writer = state.writer.lock().await;
  let Some(current) = state.snapshot.read().await.clone() else { return Ok(()) };
  // Skip background catch-up for non-resident (evicted or unloaded lazy) cold owners;
  // foreground queries reload them via `ensure_scopes_loaded` prior to calling `catch_up`.
  if needed.is_none() && current.scope_needs_load(owner) {
    return Ok(());
  }
  let applied = current.position(owner);
  if needed.is_some_and(|n| applied >= n) { return Ok(()) };

  let commits = read_commits(&state.pool, &current, actor_owner, owner, applied).await?;
  if commits.latest <= applied { return Ok(()); }

  let mut next = (*current).clone();
  let (mut touched_types, mut touched_links) = (HashSet::new(), HashSet::new());

  for (kind, id, after) in commits.edits {
    let Some(store_arc) = next.types.get_mut(&kind) else { continue };
    let row = match after {
      Some((rev, text)) => {
        let val = serde_json::from_str::<Value>(&text).map_err(internal)?;
        Some(ChangedRow::new(rev, val, Some(text)))
      }
      None => None,
    };
    let store = Arc::make_mut(store_arc);
    let empty = store.empty.clone();
    let owner_store = store.owners.entry(owner.to_string()).or_insert_with(|| OwnerTypeStore::empty(empty));
    Arc::make_mut(&mut owner_store.changed).insert(id, row);
    touched_types.insert(kind);
  }

  for edit in commits.links {
    let Some(store_arc) = next.edges.get_mut(&edit.link) else { continue };
    let store = Arc::make_mut(store_arc);
    let empty = store.empty.clone();
    let owner_store = store.owners.entry(owner.to_string()).or_insert_with(|| OwnerLinkStore::empty(empty));
    let val = if edit.operation == "link" {
      Some((edit.from_scope, edit.to_scope))
    } else {
      None
    };
    Arc::make_mut(&mut owner_store.changed).insert((edit.from_id, edit.to_id), val);
    touched_links.insert(edit.link);
  }

  for edit in &commits.pl_edits {
    let before = edit.before.as_deref().map(serde_json::from_str::<Value>).transpose().map_err(internal)?;
    let after = edit.after.as_deref().map(serde_json::from_str::<Value>).transpose().map_err(internal)?;
    for (pl, ancestors) in &current.process_logs {
      if pl.object_type != edit.object_type || !ancestors.contains(&edit.release) { continue; }
      let (Some(b), Some(a)) = (state_prop(&before, &pl.property), state_prop(&after, &pl.property)) else { continue };
      if b == a { continue; }
      let row_id = format!("{:020}", edit.sequence);
      let props = json!({
        "id": row_id,
        "name": format!("{}.{} · {}", pl.object_type, pl.property, edit.sequence),
        "processId": edit.id,
        "property": pl.property,
        "oldState": state_json(&b),
        "newState": state_json(&a),
        "timestamp": edit.timestamp,
        "recordedAt": edit.recorded_at,
        "sequence": edit.sequence.to_string(),
        "action": edit.action,
        "requestId": edit.request_id,
        "taskId": edit.task_id,
        "source": edit.source,
        "actor": edit.actor,
        "release": edit.release,
      });
      if let Some(store_arc) = next.types.get_mut(&pl.name) {
        let store = Arc::make_mut(store_arc);
        let empty = store.empty.clone();
        let owner_store = store.owners.entry(owner.to_string()).or_insert_with(|| OwnerTypeStore::empty(empty));
        Arc::make_mut(&mut owner_store.changed).insert(row_id.clone(), Some(ChangedRow::new(1, props, None)));
        touched_types.insert(pl.name.clone());
      }
      if let Some(edge_arc) = next.edges.get_mut(&pl.link) {
        let store = Arc::make_mut(edge_arc);
        let empty = store.empty.clone();
        let owner_store = store.owners.entry(owner.to_string()).or_insert_with(|| OwnerLinkStore::empty(empty));
        Arc::make_mut(&mut owner_store.changed).insert(
          (row_id, edit.id.clone()),
          Some((owner.to_string(), owner.to_string())),
        );
        touched_links.insert(pl.link.clone());
      }
    }
  }

  let ranks = next.request.ranks.clone();
  for kind in &touched_types {
    let (old_bytes, new_bytes) = {
      let store = Arc::make_mut(next.types.get_mut(kind).unwrap());
      let def = store.def.clone();
      let schema = store.schema.clone();
      let owner_store = store.owners.get_mut(owner).unwrap();
      let old = owner_store.bytes();
      owner_store.refresh(&def, &schema, &ranks)?;
      (old, owner_store.bytes())
    };
    next.bytes = next.bytes.saturating_sub(old_bytes).saturating_add(new_bytes);
    compact_type_owner(&mut next, kind, owner, false).await?;
  }

  for link in &touched_links {
    let (old_bytes, new_bytes) = {
      let store = Arc::make_mut(next.edges.get_mut(link).unwrap());
      let owner_store = store.owners.get_mut(owner).unwrap();
      let old = owner_store.bytes();
      owner_store.refresh()?;
      (old, owner_store.bytes())
    };
    next.bytes = next.bytes.saturating_sub(old_bytes).saturating_add(new_bytes);
    compact_link_owner(&mut next, link, owner, false).await?;
  }

  if let Some(limit) = max_bytes() {
    if next.bytes > limit {
      for kind in &touched_types {
        if next.types.get(kind).and_then(|t| t.owners.get(owner)).is_some_and(|o| o.base_rows > 0) {
          compact_type_owner(&mut next, kind, owner, true).await?;
        }
      }
      for link in &touched_links {
        if next.edges.get(link).and_then(|l| l.owners.get(owner)).is_some_and(|o| o.base_rows > 0) {
          compact_link_owner(&mut next, link, owner, true).await?;
        }
      }
      state.overlays.lock().await.clear();
      if next.bytes > limit {
        let mut pinned = HashSet::from([owner.to_string()]);
        if !actor_owner.is_empty() {
          pinned.insert(actor_owner.to_string());
        }
        let lru_snapshot = state.scope_lru.lock().await.clone();
        let evicted = evict_cold_scopes(&mut next, &lru_snapshot, limit, &pinned);
        if evicted > 0 {
          state.metrics.evictions.fetch_add(evicted as u64, Ordering::Relaxed);
        }
      }
      if next.bytes > limit {
        state.metrics.over_budget.store(true, Ordering::Relaxed);
        return Err(stale("memory budget exceeded"));
      }
    }
    state.metrics.over_budget.store(false, Ordering::Relaxed);
  }

  next.evicted_scopes.remove(owner);
  next.loaded_scopes.insert(owner.to_string());
  next.applied.insert(owner.to_string(), commits.latest);
  *state.snapshot.write().await = Some(Arc::new(next));
  Ok(())
}

/// The latest commit of every owner that committed after `floor`.
/// When PostgreSQL RLS is active (`snapshot.rls_restricted == true`), queries `change_commits` per loaded scope
/// inside a read-only transaction with transaction-local `eigos.owner` configured and reset afterward.
pub async fn latest_commits(pool: &Arc<PgPool>, snapshot: &Snapshot, floor: i64) -> Result<Vec<(String, i64)>, Failure> {
  let req = snapshot.request.clone();
  if snapshot.rls_restricted {
    let mut scopes: Vec<String> = snapshot.loaded_scopes.iter().cloned().collect();
    if scopes.is_empty() {
      return Ok(Vec::new());
    }
    scopes.sort();
    return pool
      .run(&snapshot.request.database, move |client| {
        let req = req.clone();
        let scopes = scopes.clone();
        Box::pin(async move {
          let schema = quote(&req.schema);
          let tx = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
          let mut found = Vec::new();
          let sql = format!("SELECT max(commit_seq) FROM {schema}.change_commits WHERE owner=$1 AND commit_seq>$2");
          for scope in &scopes {
            let scope_ref = scope.as_str();
            tx.execute("SELECT set_config('eigos.owner', $1, true)", &[&scope_ref]).await?;
            let latest: Option<i64> = tx.query_one(sql.as_str(), &[&scope_ref, &floor]).await?.get(0);
            if let Some(seq) = latest {
              found.push((scope.clone(), seq));
            }
          }
          tx.execute("SELECT set_config('eigos.owner', '', true)", &[]).await?;
          tx.commit().await?;
          Ok::<_, PgOpError>(found)
        })
      })
      .await;
  }
  pool
    .run(&snapshot.request.database, move |client| {
      let req = req.clone();
      Box::pin(async move {
        let schema = quote(&req.schema);
        let rows = client
          .query(
            format!("SELECT owner, max(commit_seq) FROM {schema}.change_commits WHERE commit_seq>$1 GROUP BY owner").as_str(),
            &[&floor],
          )
          .await?;
        Ok::<_, PgOpError>(rows.iter().map(|row| (row.get(0), row.get(1))).collect())
      })
    })
    .await
}

#[derive(Deserialize)]
struct ChangeCommitNotification {
  schema: String,
  owner: String,
  commit: i64,
}

/// Fast O(1) index-only lookup of the highest commit_seq in `change_commits` (uses `change_commits_sequence`).
async fn max_commit_seq(pool: &Arc<PgPool>, snapshot: &Snapshot) -> Result<i64, Failure> {
  let req = snapshot.request.clone();
  pool
    .run(&snapshot.request.database, move |client| {
      let req = req.clone();
      Box::pin(async move {
        let schema = quote(&req.schema);
        let row = client
          .query_one(
            format!("SELECT coalesce(max(commit_seq), 0)::bigint FROM {schema}.change_commits").as_str(),
            &[],
          )
          .await?;
        Ok::<_, PgOpError>(row.get(0))
      })
    })
    .await
}

#[derive(Debug, Default, PartialEq, Eq)]
struct SweepSettlement {
  floor: Option<i64>,
  last_highest: Option<i64>,
  settled_sweeps: u8,
}

impl SweepSettlement {
  fn reset(&mut self) {
    self.floor = None;
    self.last_highest = None;
    self.settled_sweeps = 0;
  }

  fn clear_settled(&mut self) {
    self.settled_sweeps = 0;
  }

  fn can_skip_sweep(&self, rls_restricted: bool) -> Option<i64> {
    if !rls_restricted && self.settled_sweeps >= 2 {
      self.last_highest
    } else {
      None
    }
  }

  fn record_sweep(&mut self, rls_restricted: bool, highest: i64, all_caught_up: bool) {
    if rls_restricted {
      return;
    }
    if !all_caught_up {
      self.settled_sweeps = 0;
      return;
    }
    if self.last_highest == Some(highest) {
      self.settled_sweeps = self.settled_sweeps.saturating_add(1);
    } else {
      self.last_highest = Some(highest);
      self.settled_sweeps = 0;
    }
    self.floor = Some((highest - 1000).max(0));
  }
}

/// Keeps every owner's rows current between queries: wakes immediately on `LISTEN eigos_change_commits` notifications
/// and runs a periodic sweep every `listener_every` while LISTEN is healthy (or `every` when disconnected).
pub async fn follow(state: Shared, every: Duration, listener_every: Duration) {
  let mut settlement = SweepSettlement::default();
  let mut seen_loads = 0usize;
  let mut listener: Option<(String, tokio_postgres::Client, UnboundedReceiver<String>)> = None;

  loop {
    let Some(snapshot) = state.snapshot.read().await.clone() else {
      tokio::select! {
        _ = state.load_notify.notified() => {}
        _ = tokio::time::sleep(every) => {}
      }
      continue;
    };

    let loads = state.metrics.loads.load(Ordering::Relaxed);
    let mut need_sweep = false;
    if loads != seen_loads {
      seen_loads = loads;
      settlement.reset();
      need_sweep = true;
    }

    let db_url = snapshot.request.database.clone();
    let listener_valid = listener
      .as_ref()
      .is_some_and(|(url, client, _)| url == &db_url && !client.is_closed());
    if !listener_valid {
      listener = None;
      settlement.clear_settled();
      if let Ok((client, rx)) = connect_listener(&db_url).await
        && client.batch_execute("LISTEN eigos_change_commits").await.is_ok()
      {
        listener = Some((db_url, client, rx));
        need_sweep = true;
      }
    }

    let mut notified_owners: HashMap<String, i64> = HashMap::new();
    if !need_sweep {
      match listener.as_mut() {
        Some((_, _, rx)) => {
          tokio::select! {
            _ = state.load_notify.notified() => {
              continue;
            }
            msg = rx.recv() => {
              match msg {
                Some(first) => {
                  let mut payloads = vec![first];
                  while let Ok(more) = rx.try_recv() {
                    payloads.push(more);
                  }
                  let Some(cur) = state.snapshot.read().await.clone() else { continue };
                  for p in payloads {
                    if let Ok(parsed) = serde_json::from_str::<ChangeCommitNotification>(&p)
                      && parsed.schema == cur.request.schema
                    {
                      let e = notified_owners.entry(parsed.owner).or_insert(0);
                      *e = (*e).max(parsed.commit);
                    }
                  }
                }
                None => {
                  listener = None;
                  settlement.clear_settled();
                  need_sweep = true;
                }
              }
            }
            _ = tokio::time::sleep(listener_every) => {
              need_sweep = true;
            }
          }
        }
        None => {
          tokio::select! {
            _ = state.load_notify.notified() => { continue; }
            _ = tokio::time::sleep(every) => { need_sweep = true; }
          }
        }
      }
    }

    let Some(snapshot) = state.snapshot.read().await.clone() else { continue };
    if !notified_owners.is_empty() {
      settlement.clear_settled();
      for (owner, latest) in notified_owners {
        if (!snapshot.rls_restricted || snapshot.loaded_scopes.contains(&owner)) && latest > snapshot.position(&owner)
          && catch_up(&state, &owner, &owner, Some(latest)).await.is_err()
        {
          settlement.last_highest = None;
        }
      }
      if !need_sweep {
        continue;
      }
    }

    if need_sweep {
      if let Some(prev_highest) = settlement.can_skip_sweep(snapshot.rls_restricted)
        && let Ok(current_max) = max_commit_seq(&state.pool, &snapshot).await
        && current_max <= prev_highest
      {
        continue;
      }
      let from = if snapshot.rls_restricted {
        0
      } else {
        settlement.floor.unwrap_or_else(|| (snapshot.applied.values().copied().max().unwrap_or(0) - 1000).max(0))
      };
      let Ok(found) = latest_commits(&state.pool, &snapshot, from).await else { continue };
      let mut highest = from;
      let mut all_caught_up = true;
      for (owner, latest) in found {
        highest = highest.max(latest);
        if (!snapshot.rls_restricted || snapshot.loaded_scopes.contains(&owner)) && latest > snapshot.position(&owner)
          && catch_up(&state, &owner, &owner, Some(latest)).await.is_err()
        {
          all_caught_up = false;
        }
      }
      settlement.record_sweep(snapshot.rls_restricted, highest, all_caught_up);
    }
  }
}

#[cfg(test)]
mod sweep_settlement_tests {
  use super::SweepSettlement;

  #[test]
  fn failed_catch_up_never_marks_sweeps_settled() {
    let mut s = SweepSettlement::default();
    for _ in 0..4 {
      s.record_sweep(false, 5000, false);
      assert_eq!(s.can_skip_sweep(false), None);
      assert_eq!(s.floor, None);
    }
    // Once all discovered owner positions succeed across consecutive sweeps, the shortcut activates.
    s.record_sweep(false, 5000, true);
    assert_eq!(s.can_skip_sweep(false), None);
    assert_eq!(s.floor, Some(4000));
    s.record_sweep(false, 5000, true);
    assert_eq!(s.can_skip_sweep(false), None);
    s.record_sweep(false, 5000, true);
    assert_eq!(s.can_skip_sweep(false), Some(5000));
    // A subsequent catch-up error immediately disables the shortcut without advancing floor.
    s.record_sweep(false, 6000, false);
    assert_eq!(s.can_skip_sweep(false), None);
    assert_eq!(s.floor, Some(4000));
  }
}
