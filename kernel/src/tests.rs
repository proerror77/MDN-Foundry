use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{
  ArrayRef, BooleanArray, Float64Array, Int64Array, ListBuilder, RecordBatch, StringArray, StringBuilder,
  StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use datafusion::prelude::{SessionConfig, SessionContext};
use serde_json::{json, Value};

use crate::arrow_util::{
  array_value_to_json, batches_to_json_rows, empty_table, table_of, ObjectBuilder,
};
use crate::checkpoint::{
  read_matching_manifest, restore_from_dir, restore_from_dir_with_budget, write_checkpoint_files, Manifest, Position,
  FORMAT,
};
use crate::overlay::Overlay;
use crate::query::query;
use crate::store::{
  check_budget, compact_link_owner, compact_type_owner, ChangedRow, LinkLoadAccumulator, LinkStore,
  ObjectLoadAccumulator, OwnerLinkStore, OwnerTypeStore, Snapshot, TypeStore,
};
use crate::types::{
  edge_schema, object_schema, scenario_link_schema, strings_schema, ColumnDef, Kind, LoadRequest, MemberSpec, Metric,
  Move, OrderKey, Output, Part, PartField, Predicate, QueryRequest, ScenarioRequest, SetBounds, SetNode, TypeDef,
};

fn sample_def() -> TypeDef {
  TypeDef {
    name: "Item".into(),
    columns: vec![
      ColumnDef { name: "name".into(), kind: Kind::String },
      ColumnDef { name: "score".into(), kind: Kind::Integer },
      ColumnDef { name: "ratio".into(), kind: Kind::Number },
      ColumnDef { name: "active".into(), kind: Kind::Boolean },
      ColumnDef { name: "tags".into(), kind: Kind::Strings },
    ],
    classification: Some("cls".into()),
    classified_fields: vec![],
  }
}

fn empty_def() -> TypeDef {
  TypeDef {
    name: "EmptyType".into(),
    columns: vec![ColumnDef { name: "label".into(), kind: Kind::String }],
    classification: None,
    classified_fields: vec![],
  }
}

fn build_snapshot(
  rows_by_owner: HashMap<&str, Vec<(&str, Value)>>,
  edges_by_owner: HashMap<&str, Vec<(&str, &str)>>,
) -> Snapshot {
  let scoped_edges = edges_by_owner
    .into_iter()
    .map(|(owner, list)| (owner, list.into_iter().map(|(f, t)| (f, t, owner, owner)).collect()))
    .collect();
  build_snapshot_with_edge_scopes(rows_by_owner, scoped_edges)
}

fn build_snapshot_with_edge_scopes(
  rows_by_owner: HashMap<&str, Vec<(&str, Value)>>,
  edges_by_owner: HashMap<&str, Vec<(&str, &str, &str, &str)>>,
) -> Snapshot {
  let def = sample_def();
  let empty_t = empty_def();
  let mut ranks = HashMap::new();
  ranks.insert("PUBLIC".into(), 0);
  ranks.insert("INTERNAL".into(), 1);
  ranks.insert("CONFIDENTIAL".into(), 2);

  let request = Arc::new(LoadRequest {
    database: "postgres://unused".into(),
    schema: "eigos".into(),
    projection: "proj-test".into(),
    release: None,
    definition_digest: None,
    types: vec![def.clone(), empty_t.clone()],
    links: vec!["Rel".into(), "EmptyRel".into()],
    ranks: ranks.clone(),
    process_logs: vec![],
  });

  let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
  let schema = object_schema(&def);
  let mut owner_stores = HashMap::new();
  let mut objects = 0usize;
  let mut bytes = 0usize;

  for (owner, rows) in rows_by_owner {
    let mut builder = ObjectBuilder::new(&def);
    for (id, props) in rows { builder.push(&def, id, &props, &ranks); }
    let batch = builder.finish(schema.clone()).unwrap();
    let n = batch.num_rows();
    let b = batch.get_array_memory_size();
    objects += n;
    bytes += b;
    if n > 0 {
      owner_stores.insert(
        owner.to_string(),
        OwnerTypeStore::from_base_batches(&def, schema.clone(), vec![batch]).unwrap(),
      );
    }
  }

  let mut types = HashMap::new();
  types.insert(
    def.name.clone(),
    Arc::new(TypeStore {
      def: Arc::new(def.clone()),
      empty: empty_table(schema.clone()).unwrap(),
      schema,
      owners: owner_stores,
    }),
  );
  let empty_schema = object_schema(&empty_t);
  types.insert(
    empty_t.name.clone(),
    Arc::new(TypeStore {
      def: Arc::new(empty_t.clone()),
      empty: empty_table(empty_schema.clone()).unwrap(),
      schema: empty_schema,
      owners: HashMap::new(),
    }),
  );

  let e_schema = edge_schema();
  let mut link_owners = HashMap::new();
  let mut edge_count = 0usize;
  for (owner, list) in edges_by_owner {
    let (mut froms, mut tos, mut from_scopes, mut to_scopes) = (
      StringBuilder::new(),
      StringBuilder::new(),
      StringBuilder::new(),
      StringBuilder::new(),
    );
    for (f, t, fs, ts) in list {
      froms.append_value(f);
      tos.append_value(t);
      from_scopes.append_value(fs);
      to_scopes.append_value(ts);
    }
    let batch = RecordBatch::try_new(
      e_schema.clone(),
      vec![
        Arc::new(froms.finish()) as ArrayRef,
        Arc::new(tos.finish()),
        Arc::new(from_scopes.finish()),
        Arc::new(to_scopes.finish()),
      ],
    )
    .unwrap();
    let n = batch.num_rows();
    let b = batch.get_array_memory_size();
    edge_count += n;
    bytes += b;
    if n > 0 {
      link_owners.insert(owner.to_string(), OwnerLinkStore {
        base: table_of(e_schema.clone(), vec![batch]).unwrap(),
        base_rows: n,
        base_bytes: b,
        changed: Arc::default(),
        overlay: None,
        overlay_bytes: 0,
      });
    }
  }
  let mut edges = HashMap::new();
  edges.insert(
    "Rel".into(),
    Arc::new(LinkStore { empty: empty_table(e_schema.clone()).unwrap(), owners: link_owners }),
  );
  edges.insert(
    "EmptyRel".into(),
    Arc::new(LinkStore { empty: empty_table(e_schema).unwrap(), owners: HashMap::new() }),
  );

  let mut kinds = HashMap::new();
  kinds.insert(def.name.clone(), def.columns.iter().map(|c| (c.name.clone(), c.kind)).collect());
  kinds.insert(empty_t.name.clone(), empty_t.columns.iter().map(|c| (c.name.clone(), c.kind)).collect());
  let mut classified = HashSet::new();
  classified.insert(def.name.clone());

  Snapshot {
    ctx,
    request,
    kinds,
    classified,
    classified_fields: HashSet::new(),
    process_logs: vec![],
    links: vec!["Rel".into(), "EmptyRel".into()],
    types,
    edges,
    applied: HashMap::from([("alice".into(), 10), ("bob".into(), 5)]),
    storage_identity: Some("storage-test-1".into()),
    rls_restricted: false,
    lazy_tiering: false,
    loaded_scopes: HashSet::new(),
    evicted_scopes: HashSet::new(),
    objects,
    edge_count,
    bytes,
  }
}

#[tokio::test]
async fn catch_up_skips_cold_owners_even_with_a_target_commit() {
  let state = crate::server::AppState::with_auth(None, None);
  for lazy in [true, false] {
    let mut snapshot = build_snapshot(HashMap::new(), HashMap::new());
    snapshot.lazy_tiering = lazy;
    if !lazy {
      snapshot.evicted_scopes.insert("alice".into());
    }
    let original = Arc::new(snapshot);
    *state.snapshot.write().await = Some(original.clone());
    // The fixture has no usable database. No delta read should be attempted.
    crate::funnel::catch_up(&state, "alice", "alice", Some(11))
      .await
      .unwrap();
    let current = state.snapshot.read().await.clone().unwrap();
    assert!(Arc::ptr_eq(&original, &current));
    assert!(current.scope_needs_load("alice"));
  }
}

#[test]
fn direct_arrow_to_json_handles_all_types_and_nulls() {
  let mut list_builder = ListBuilder::new(StringBuilder::new());
  list_builder.values().append_value("a");
  list_builder.values().append_null();
  list_builder.values().append_value("b");
  list_builder.append(true);
  list_builder.append(false);

  let schema = Arc::new(Schema::new(vec![
    Field::new("s", DataType::Utf8, true),
    Field::new("sv", DataType::Utf8View, true),
    Field::new("i", DataType::Int64, true),
    Field::new("f", DataType::Float64, true),
    Field::new("b", DataType::Boolean, true),
    Field::new("l", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true),
  ]));
  let batch = RecordBatch::try_new(
    schema,
    vec![
      Arc::new(StringArray::from(vec![Some("hello"), None])),
      Arc::new(StringViewArray::from(vec![Some("view"), None])),
      Arc::new(Int64Array::from(vec![Some(42), None])),
      Arc::new(Float64Array::from(vec![Some(-0.0), Some(f64::NAN)])),
      Arc::new(BooleanArray::from(vec![Some(true), None])),
      Arc::new(list_builder.finish()),
    ],
  )
  .unwrap();

  let rows = batches_to_json_rows(std::slice::from_ref(&batch)).unwrap();
  assert_eq!(rows.len(), 2);
  assert_eq!(rows[0]["s"], json!("hello"));
  assert_eq!(rows[0]["sv"], json!("view"));
  assert_eq!(rows[0]["i"], json!(42));
  assert_eq!(rows[0]["f"], json!(0.0));
  assert_eq!(rows[0]["b"], json!(true));
  assert_eq!(rows[0]["l"], json!(["a", null, "b"]));

  assert_eq!(rows[1]["s"], Value::Null);
  assert_eq!(rows[1]["sv"], Value::Null);
  assert_eq!(rows[1]["i"], Value::Null);
  assert_eq!(rows[1]["f"], Value::Null);
  assert_eq!(rows[1]["b"], Value::Null);
  assert_eq!(rows[1]["l"], Value::Null);
  assert_eq!(array_value_to_json(batch.column(3).as_ref(), 1).unwrap(), Value::Null);
}

#[tokio::test]
async fn owner_partition_isolation_delta_and_targeted_compaction() {
  let mut snap = build_snapshot(
    HashMap::from([
      (
        "alice",
        vec![
          ("a1", json!({"name": "A1", "score": 10, "active": true, "tags": ["t1"], "cls": {"sensitivity": "INTERNAL", "compartments": ["C1"]}})),
          ("a2", json!({"name": "A2", "score": 20, "active": false, "tags": ["t2"]})),
        ],
      ),
      (
        "bob",
        vec![
          ("b1", json!({"name": "B1", "score": 99, "active": true, "tags": ["secret"]})),
        ],
      ),
    ]),
    HashMap::from([("alice", vec![("a1", "a2")]), ("bob", vec![("b1", "b1")])]),
  );
  assert_eq!(snap.owner_count(), 2);

  // Query alice: must never see bob's rows or tags.
  let req = QueryRequest {
    owner: "alice".into(),
    scopes: vec![],
    type_scopes: HashMap::new(),
    set: SetNode::Scan { r#type: "Item".into(), filter: None, candidates: false },
    set_bounds: None,
    output: Output::Page { offset: 0, limit: 10 },
    members: vec![MemberSpec { r#type: "Item".into(), track: true, markings: Some("tags".into()), classified_fields: vec![] }],
    rows: HashMap::new(),
    parent_filters: HashMap::new(),
    derived: HashMap::new(),
    projection: Some("proj-test".into()),
    min_commit: None,
    min_commits: HashMap::new(),
    wait_ms: None,
    scenario: None,
    hydrate: false,
  };
  let res = query(&snap, req, None).await.unwrap();
  assert_eq!(res["total"], json!(2));
  assert_eq!(res["reads"][0]["rank"], json!(1));
  assert_eq!(res["reads"][0]["compartments"], json!(["C1"]));
  assert_eq!(res["reads"][0]["markings"], json!(["t1", "t2"]));
  let mut ids: Vec<&str> = res["reads"][0]["ids"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
  ids.sort();
  assert_eq!(ids, vec!["a1", "a2"]);

  // Query unknown owner: empty result without error.
  let req_empty = QueryRequest {
    owner: "charlie".into(),
    scopes: vec![],
    type_scopes: HashMap::new(),
    set: SetNode::Scan { r#type: "Item".into(), filter: None, candidates: false },
    set_bounds: None,
    output: Output::Page { offset: 0, limit: 10 },
    members: vec![MemberSpec { r#type: "Item".into(), track: true, markings: None, classified_fields: vec![] }],
    rows: HashMap::new(),
    parent_filters: HashMap::new(),
    derived: HashMap::new(),
    projection: None,
    min_commit: None,
    min_commits: HashMap::new(),
    wait_ms: None,
    scenario: None,
    hydrate: false,
  };
  let res_empty = query(&snap, req_empty, None).await.unwrap();
  assert_eq!(res_empty["total"], json!(0));
  assert_eq!(res_empty["refs"], json!([]));

  // Mutate ONLY alice's delta (edit a1, delete a2, add a3) and check bob's base Arc pointer is untouched!
  let bob_base_ptr = Arc::as_ptr(&snap.types["Item"].owners["bob"].base);
  {
    let ranks = snap.request.ranks.clone();
    let store = Arc::make_mut(snap.types.get_mut("Item").unwrap());
    let def = store.def.clone();
    let schema = store.schema.clone();
    let alice = store.owners.get_mut("alice").unwrap();
    let changed = Arc::make_mut(&mut alice.changed);
    changed.insert("a1".into(), Some(ChangedRow::new(2, json!({"name": "A1-edited", "score": 15}), None)));
    changed.insert("a2".into(), None);
    changed.insert("a3".into(), Some(ChangedRow::new(1, json!({"name": "A3", "score": 30}), None)));
    alice.refresh(&def, &schema, &ranks).unwrap();
  }
  assert_eq!(Arc::as_ptr(&snap.types["Item"].owners["bob"].base), bob_base_ptr);

  // Force-compact ONLY alice; bob stays untouched.
  compact_type_owner(&mut snap, "Item", "alice", true).await.unwrap();
  assert_eq!(Arc::as_ptr(&snap.types["Item"].owners["bob"].base), bob_base_ptr);
  assert_eq!(snap.types["Item"].owners["alice"].base_rows, 2);
  assert!(snap.types["Item"].owners["alice"].changed.is_empty());

  // Link delta + compaction for alice only.
  {
    let store = Arc::make_mut(snap.edges.get_mut("Rel").unwrap());
    let alice = store.owners.get_mut("alice").unwrap();
    let changed = Arc::make_mut(&mut alice.changed);
    changed.insert(("a1".into(), "a2".into()), None);
    changed.insert(("a1".into(), "a3".into()), Some(("alice".into(), "alice".into())));
    alice.refresh().unwrap();
  }
  compact_link_owner(&mut snap, "Rel", "alice", true).await.unwrap();
  assert_eq!(snap.edges["Rel"].owners["alice"].base_rows, 1);
  assert_eq!(snap.edges["Rel"].owners["bob"].base_rows, 1);
}

#[tokio::test]
async fn checkpoint_format_2_roundtrip_and_format_1_fallback() {
  let mut snap = build_snapshot(
    HashMap::from([
      ("alice", vec![("a1", json!({"name": "A1", "score": 1, "tags": ["x"]})), ("a2", json!({"name": "A2", "score": 2}))]),
      ("bob", vec![("b1", json!({"name": "B1", "score": 3, "cls": {"sensitivity": "CONFIDENTIAL", "compartments": ["TOP"]}}))]),
    ]),
    HashMap::from([("alice", vec![("a1", "a2")])]),
  );
  // Add an uncompacted edit & delete to alice before writing checkpoint.
  {
    let ranks = snap.request.ranks.clone();
    let store = Arc::make_mut(snap.types.get_mut("Item").unwrap());
    let def = store.def.clone();
    let schema = store.schema.clone();
    let alice = store.owners.get_mut("alice").unwrap();
    let changed = Arc::make_mut(&mut alice.changed);
    changed.insert("a2".into(), None);
    changed.insert("a3".into(), Some(ChangedRow::new(1, json!({"name": "A3", "score": 30}), None)));
    alice.refresh(&def, &schema, &ranks).unwrap();
  }

  let dir = std::env::temp_dir().join(format!("eigos-kernel-ckpt-test-{}", std::process::id()));
  let _ = std::fs::remove_dir_all(&dir);
  let positions = vec![
    Position { owner: "alice".into(), commit: 10, xact: "100".into() },
    Position { owner: "bob".into(), commit: 5, xact: "101".into() },
  ];
  write_checkpoint_files(&snap, &dir, positions, Instant::now()).await.unwrap();

  let (ckpt_dir, manifest) = read_matching_manifest(&snap.request, &dir).expect("format 2 manifest must match");
  assert_eq!(manifest.format, FORMAT);
  assert_eq!(manifest.objects, 3);
  assert_eq!(manifest.edges, 1);

  let restored = restore_from_dir(&snap.request, &ckpt_dir, manifest).await.unwrap().expect("must restore");
  assert_eq!(restored.objects, 3);
  assert_eq!(restored.edge_count, 1);
  assert_eq!(restored.owner_count(), 2);
  assert_eq!(restored.position("alice"), 10);
  assert_eq!(restored.position("bob"), 5);
  assert_eq!(restored.types["Item"].owners["alice"].base_rows, 2);
  assert_eq!(restored.types["Item"].owners["bob"].base_rows, 1);
  assert!(restored.types["EmptyType"].owners.is_empty());

  // Verify old FORMAT = 1 manifest is rejected (falls back to PG load).
  let old_manifest = Manifest {
    format: 1,
    schema: snap.request.schema.clone(),
    projection: snap.request.projection.clone(),
    release: snap.request.release.clone(),
    definition_digest: snap.request.definition_digest.clone(),
    storage_identity: None,
    rls_restricted: false,
    types: snap.request.types.clone(),
    links: snap.request.links.clone(),
    ranks: snap.request.ranks.clone(),
    process_logs: vec![],
    positions: vec![],
    objects: 0,
    edges: 0,
  };
  std::fs::write(ckpt_dir.join("manifest.json"), serde_json::to_vec(&old_manifest).unwrap()).unwrap();
  assert!(read_matching_manifest(&snap.request, &dir).is_none());

  let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn query_ordering_utf16_nulls_last_json_tiebreak_and_aggregate_empty() {
  // UTF-16 ordering check: U+E000 (0xE000) > U+1F600 (surrogate pair 0xD83D 0xDE00) in UTF-16,
  // whereas in UTF-8 U+E000 (EF 80 80) < U+1F600 (F0 9F 98 80)!
  // JSON tiebreak check: "a!" -> "\"a!\"" (0x21) < "a" -> "\"a\"" (0x22)!
  let snap = build_snapshot(
    HashMap::from([(
      "alice",
      vec![
        ("id-e000", json!({"name": "\u{e000}", "score": 1})),
        ("id-emoji", json!({"name": "\u{1f600}", "score": 2})),
        ("id-null", json!({"score": 3})),
        ("a", json!({"name": "same", "score": 10})),
        ("a!", json!({"name": "same", "score": 10})),
      ],
    )]),
    HashMap::new(),
  );

  let part = Part {
    r#type: "Item".into(),
    fields: vec![
      PartField { name: "name".into(), column: Some("name".into()), hidden: false, policy: None },
      PartField { name: "score".into(), column: Some("score".into()), hidden: false, policy: None },
    ],
  };
  let kinds = HashMap::from([("name".into(), Kind::String), ("score".into(), Kind::Integer)]);

  // Ascending by name: "same" ("a!" before "a"), then U+1F600 (0xD83D), then U+E000 (0xE000), then NULL last!
  let asc = query(
    &snap,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec![],
      type_scopes: HashMap::new(),
      set: SetNode::Scan { r#type: "Item".into(), filter: None, candidates: false },
      set_bounds: None,
      output: Output::Query {
        offset: 0,
        limit: 10,
        parts: vec![part],
        kinds: kinds.clone(),
        order: vec![OrderKey { name: "name".into(), desc: false }],
      },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap();
  let asc_ids: Vec<&str> = asc["refs"].as_array().unwrap().iter().map(|r| r["id"].as_str().unwrap()).collect();
  assert_eq!(asc_ids, vec!["a!", "a", "id-emoji", "id-e000", "id-null"]);

  // Descending by name: U+E000, U+1F600, "same" (still "a!" before "a"), and NULL still LAST!
  let part2 = Part {
    r#type: "Item".into(),
    fields: vec![PartField { name: "name".into(), column: Some("name".into()), hidden: false, policy: None }],
  };
  let desc = query(
    &snap,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec![],
      type_scopes: HashMap::new(),
      set: SetNode::Scan { r#type: "Item".into(), filter: None, candidates: false },
      set_bounds: None,
      output: Output::Query {
        offset: 0,
        limit: 10,
        parts: vec![part2],
        kinds: HashMap::from([("name".into(), Kind::String)]),
        order: vec![OrderKey { name: "name".into(), desc: true }],
      },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap();
  let desc_ids: Vec<&str> = desc["refs"].as_array().unwrap().iter().map(|r| r["id"].as_str().unwrap()).collect();
  assert_eq!(desc_ids, vec!["id-e000", "id-emoji", "a!", "a", "id-null"]);

  // Empty ungrouped aggregate must return 1 item with count=0 and sum=null.
  let empty_agg = query(
    &snap,
    QueryRequest {
      owner: "nobody".into(),
      scopes: vec![],
      type_scopes: HashMap::new(),
      set: SetNode::Scan { r#type: "Item".into(), filter: None, candidates: false },
      set_bounds: None,
      output: Output::Aggregate {
        parts: vec![Part {
          r#type: "Item".into(),
          fields: vec![PartField { name: "score".into(), column: Some("score".into()), hidden: false, policy: None }],
        }],
        kinds: HashMap::from([("score".into(), Kind::Integer)]),
        group_by: vec![],
        metrics: vec![
          Metric { name: "n".into(), op: "count".into(), column: None },
          Metric { name: "total".into(), op: "sum".into(), column: Some("score".into()) },
        ],
      },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(empty_agg["count"], json!(0));
  assert_eq!(empty_agg["items"], json!([{ "group": {}, "metrics": { "n": 0, "total": null } }]));
}

#[tokio::test]
async fn scenario_overlay_and_budget_guard() {
  let snap = build_snapshot(
    HashMap::from([("alice", vec![("a1", json!({"name": "live", "score": 1})), ("a2", json!({"name": "gone", "score": 2}))])]),
    HashMap::from([("alice", vec![("a1", "a2")])]),
  );
  let def = sample_def();
  let schema = object_schema(&def);
  let changed = RecordBatch::try_new(
    strings_schema(&["$sid"]),
    vec![Arc::new(StringArray::from(vec!["a1", "a2", "a3"])) as ArrayRef],
  )
  .unwrap();
  let mut builder = ObjectBuilder::new(&def);
  builder.push(&def, "a1", &json!({"name": "staged-a1", "score": 100}), &snap.request.ranks);
  builder.push(&def, "a3", &json!({"name": "staged-a3", "score": 300}), &snap.request.ranks);
  let live = builder.finish(schema.clone()).unwrap();

  let link_batch = RecordBatch::try_new(
    scenario_link_schema(),
    vec![
      Arc::new(StringArray::from(vec!["a1"])) as ArrayRef,
      Arc::new(StringArray::from(vec!["a3"])),
      Arc::new(StringArray::from(vec!["alice"])),
      Arc::new(StringArray::from(vec!["alice"])),
      Arc::new(BooleanArray::from(vec![false])),
    ],
  )
  .unwrap();

  let overlay = Arc::new(Overlay {
    owner: "alice".into(),
    revision: 7,
    objects: HashMap::from([(
      "Item".into(),
      (
        Arc::new(MemTable::try_new(changed.schema(), vec![vec![changed]]).unwrap()),
        Arc::new(MemTable::try_new(schema, vec![vec![live]]).unwrap()),
      ),
    )]),
    links: HashMap::from([("Rel".into(), Arc::new(MemTable::try_new(scenario_link_schema(), vec![vec![link_batch]]).unwrap()))]),
    bytes: 1024,
  });

  // Single-from link replacement: live a1->a2 is shadowed by staged a1->a3; a2 is deleted in scenario!
  let res = query(
    &snap,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec![],
      type_scopes: HashMap::new(),
      set: SetNode::Traverse {
        set: Box::new(SetNode::Scan {
          r#type: "Item".into(),
          filter: Some(Predicate::Eq { column: "name".into(), value: json!("staged-a1") }),
          candidates: false,
        }),
        steps: vec![vec![crate::types::Move {
          source: "Item".into(),
          link: "Rel".into(),
          forward: true,
          target: "Item".into(),
          filter: None,
          candidates: false,
        }]],
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: true, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: Some(ScenarioRequest {
        id: "scn-1".into(),
        owner: None,
        revision: 7,
        single: HashMap::from([("Rel".into(), (true, false))]),
      }),
      hydrate: false,
    },
    Some(overlay),
  )
  .await
  .unwrap();
  assert_eq!(res["total"], json!(1));
  assert_eq!(res["refs"], json!([{ "type": "Item", "id": "a3" }]));

  // Memory budget guard check.
  assert!(check_budget(100, Some(200)).is_ok());
  let err = check_budget(201, Some(200)).unwrap_err();
  assert_eq!(err.0, axum::http::StatusCode::INSUFFICIENT_STORAGE);
}

#[tokio::test]
async fn read_stats_over_limit_and_aggregate_overflow_fallback() {
  // 10,001 tracked rows must report `overLimit: true` without `ids`.
  let owned_ids: Vec<String> = (0..10_001).map(|i| format!("row-{i:05}")).collect();
  let rows: Vec<(&str, Value)> = owned_ids.iter().map(|id| (id.as_str(), json!({"name": "n", "ratio": 1e308}))).collect();
  let snap = build_snapshot(HashMap::from([("alice", rows)]), HashMap::new());

  let page = query(
    &snap,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec![],
      type_scopes: HashMap::new(),
      set: SetNode::Scan { r#type: "Item".into(), filter: None, candidates: false },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 2 },
      members: vec![MemberSpec { r#type: "Item".into(), track: true, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(page["total"], json!(10_001));
  assert_eq!(page["reads"][0]["overLimit"], json!(true));
  assert!(page["reads"][0].get("ids").is_none());

  // Numeric aggregation overflow (sum of 10,001 * 1e308 -> +inf) must return 422 fallback so Reference throws Conflict.
  let err = query(
    &snap,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec![],
      type_scopes: HashMap::new(),
      set: SetNode::Scan { r#type: "Item".into(), filter: None, candidates: false },
      set_bounds: None,
      output: Output::Aggregate {
        parts: vec![Part {
          r#type: "Item".into(),
          fields: vec![PartField { name: "ratio".into(), column: Some("ratio".into()), hidden: false, policy: None }],
        }],
        kinds: HashMap::from([("ratio".into(), Kind::Number)]),
        group_by: vec![],
        metrics: vec![Metric { name: "s".into(), op: "sum".into(), column: Some("ratio".into()) }],
      },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap_err();
  assert_eq!(err.0, axum::http::StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn incremental_multi_owner_load_and_restore_enforce_memory_budget_before_batch_flush() {
  let def = sample_def();
  let schema = object_schema(&def);
  let ranks = HashMap::from([("PUBLIC".into(), 0)]);

  // 1. Many small owners (< BATCH each): ObjectLoadAccumulator MUST reject mid-stream with 507
  //    well before finishing all 500 owners * 5 rows (2,500 rows).
  let mut obj_acc = ObjectLoadAccumulator::new(&def, schema.clone());
  let mut committed = 0usize;
  let budget = Some(16 * 1024usize);
  let payload = json!({ "name": "x".repeat(300), "score": 42 });
  let mut failed_at = None;
  'outer_obj: for o in 0..500usize {
    let owner = format!("tenant-{o:04}");
    for r in 0..5usize {
      let id = format!("row-{r}");
      if let Err(err) = obj_acc.push(&owner, &id, &payload, &ranks, &mut committed, budget) {
        assert_eq!(err.0, axum::http::StatusCode::INSUFFICIENT_STORAGE);
        failed_at = Some(obj_acc.rows);
        break 'outer_obj;
      }
    }
  }
  let stopped_rows = failed_at.expect("multi-owner object load must abort early on EIGOS_KERNEL_MAX_BYTES");
  assert!(stopped_rows < 200, "expected mid-stream rejection far before 2500 rows, stopped at {stopped_rows}");
  assert!(obj_acc.pending_bytes() > 16 * 1024);

  // 2. Many small owners (< BATCH each) on LinkLoadAccumulator MUST also reject mid-stream with 507.
  let mut link_acc = LinkLoadAccumulator::new(&["Rel".into()], edge_schema());
  let mut link_committed = 0usize;
  let mut link_failed_at = None;
  'outer_link: for o in 0..500usize {
    let owner = format!("tenant-{o:04}");
    for r in 0..5usize {
      let from_id = format!("from-{o:04}-{r:04}-{}", "a".repeat(64));
      let to_id = format!("to-{o:04}-{r:04}-{}", "b".repeat(64));
      if let Err(err) = link_acc.push("Rel", &owner, &from_id, &to_id, &owner, &owner, &mut link_committed, budget) {
        assert_eq!(err.0, axum::http::StatusCode::INSUFFICIENT_STORAGE);
        link_failed_at = Some(link_acc.edges);
        break 'outer_link;
      }
    }
  }
  let stopped_edges = link_failed_at.expect("multi-owner link load must abort early on EIGOS_KERNEL_MAX_BYTES");
  assert!(stopped_edges < 200, "expected mid-stream link rejection far before 2500 edges, stopped at {stopped_edges}");
  assert!(link_acc.pending_bytes() > 16 * 1024);

  // 3. Checkpoint Parquet restore MUST also propagate 507 INSUFFICIENT_STORAGE under a tight budget
  //    (instead of swallowing budget failure as Ok(None)).
  let mut owners_data: HashMap<&str, Vec<(&str, Value)>> = HashMap::new();
  let big_name = "z".repeat(400);
  let owned_keys: Vec<String> = (0..20).map(|i| format!("o-{i:02}")).collect();
  for k in &owned_keys {
    owners_data.insert(k.as_str(), vec![("r1", json!({"name": big_name, "score": 1})), ("r2", json!({"name": big_name, "score": 2}))]);
  }
  let snap = build_snapshot(owners_data, HashMap::new());
  let dir = std::env::temp_dir().join(format!("eigos-kernel-budget-restore-{}", std::process::id()));
  let _ = std::fs::remove_dir_all(&dir);
  write_checkpoint_files(&snap, &dir, vec![], Instant::now()).await.unwrap();
  let (ckpt_dir, manifest) = read_matching_manifest(&snap.request, &dir).unwrap();
  let restore_err = match restore_from_dir_with_budget(&snap.request, &ckpt_dir, manifest, Some(1024)).await {
    Err(err) => err,
    Ok(_) => panic!("expected restore_from_dir_with_budget to fail with 507 INSUFFICIENT_STORAGE"),
  };
  assert_eq!(restore_err.0, axum::http::StatusCode::INSUFFICIENT_STORAGE);
  let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn spatial_large_radius_and_polygon_boundary_candidates() {
  use crate::spatial::{GeoPolygon, SpatialPoint, SpatialTree};

  let index = SpatialTree::build(vec![
    SpatialPoint::new("tokyo".into(), 35.6895, 139.6917, "WGS84".into()),
    SpatialPoint::new("ny".into(), 40.7128, -74.006, "WGS84".into()),
    SpatialPoint::new("sydney".into(), -33.8688, 151.2093, "WGS84".into()),
    SpatialPoint::new("corner".into(), 20.0, 10.0, "WGS84".into()),
  ]);

  // Large radius >= quarter circumference (~10_007_543 m): must include distant points across globe!
  let global_ids = index.candidate_ids_distance(35.6895, 139.6917, 12_000_000.0);
  assert!(global_ids.contains(&"tokyo".to_string()));
  assert!(global_ids.contains(&"ny".to_string()));
  assert!(global_ids.contains(&"sydney".to_string()));

  // Polygon boundary vertex must not be missed by floating-point envelope rounding.
  let poly = GeoPolygon::Polygon {
    coordinates: vec![vec![[0.0, 0.0], [10.0, 0.0], [10.0, 20.0], [0.0, 20.0], [0.0, 0.0]]],
  };
  let poly_ids = index.candidate_ids_polygon(&poly);
  assert!(poly_ids.contains(&"corner".to_string()));
}

#[test]
fn timeseries_iso_parse_and_sparse_range_windowing() {
  use crate::timeseries::parse_iso_ms;
  assert_eq!(parse_iso_ms("1970-01-01T00:00:00Z").unwrap(), 0);
  assert_eq!(parse_iso_ms("2026-11-29T07:30:00.125+08:00").unwrap(), parse_iso_ms("2026-11-28T23:30:00.125Z").unwrap());
  assert!(parse_iso_ms("not-a-timestamp").is_none());
}

#[tokio::test]
async fn multi_scope_precedence_cross_scope_links_and_private_isolation() {
  let snap = build_snapshot_with_edge_scopes(
    HashMap::from([
      ("user-a", vec![("trip-a", json!({"name": "Alice Trip", "score": 10})), ("dup-1", json!({"name": "Private Override", "score": 999}))]),
      ("user-b", vec![("trip-b", json!({"name": "Bob Trip", "score": 20}))]),
      ("org:acme", vec![("place-1", json!({"name": "Acme HQ", "score": 50})), ("dup-1", json!({"name": "Org Version", "score": 5}))]),
      ("shared:public", vec![("venue-1", json!({"name": "Public Airport", "score": 1}))]),
    ]),
    HashMap::from([
      ("user-a", vec![("trip-a", "place-1", "user-a", "org:acme")]),
      ("org:acme", vec![("place-1", "venue-1", "org:acme", "shared:public")]),
    ]),
  );

  // 1. Precedence: user-a querying ["user-a", "org:acme", "shared:public"] sees Private Override (score=999) for dup-1, never user-b!
  let res_a = query(
    &snap,
    QueryRequest {
      owner: "user-a".into(),
      scopes: vec!["user-a".into(), "org:acme".into(), "shared:public".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Scan {
        r#type: "Item".into(),
        filter: Some(Predicate::Eq { column: "score".into(), value: json!(999) }),
        candidates: false,
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: true, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(res_a["refs"], json!([{ "type": "Item", "id": "dup-1" }]));

  // 2. Cross-scope 2-hop traversal for user-a: trip-a (private) -> place-1 (org:acme) -> venue-1 (shared:public)!
  let hop_a = query(
    &snap,
    QueryRequest {
      owner: "user-a".into(),
      scopes: vec!["user-a".into(), "org:acme".into(), "shared:public".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Traverse {
        set: Box::new(SetNode::Refs { refs: vec![crate::types::Reference { r#type: "Item".into(), id: "trip-a".into() }], enrich: false }),
        steps: vec![
          vec![crate::types::Move { source: "Item".into(), link: "Rel".into(), forward: true, target: "Item".into(), filter: None, candidates: false }],
          vec![crate::types::Move { source: "Item".into(), link: "Rel".into(), forward: true, target: "Item".into(), filter: None, candidates: false }],
        ],
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: true, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(hop_a["refs"], json!([{ "type": "Item", "id": "venue-1" }]));

  // 3. Reverse traversal from shared place-1 by user-b (also in org:acme): MUST return 0 private user-a items!
  let rev_b = query(
    &snap,
    QueryRequest {
      owner: "user-b".into(),
      scopes: vec!["user-b".into(), "org:acme".into(), "shared:public".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Traverse {
        set: Box::new(SetNode::Refs { refs: vec![crate::types::Reference { r#type: "Item".into(), id: "place-1".into() }], enrich: false }),
        steps: vec![vec![crate::types::Move {
          source: "Item".into(),
          link: "Rel".into(),
          forward: false,
          target: "Item".into(),
          filter: None,
          candidates: false,
        }]],
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: true, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(rev_b["total"], json!(0));
  assert_eq!(rev_b["refs"], json!([]));
}

#[tokio::test]
async fn bearer_auth_and_tls_dsn_options() {
  use crate::pg::{parse_pg_tls_options, PgSslMode};
  use crate::server::{constant_time_eq, router, AppState};
  use std::net::SocketAddr;

  assert!(constant_time_eq(b"secret-123", b"secret-123"));
  assert!(!constant_time_eq(b"secret-123", b"secret-124"));
  assert!(!constant_time_eq(b"secret-123", b"short"));

  let o1 = parse_pg_tls_options("postgres://u:p@127.0.0.1:5432/db?sslmode=verify-full&sslrootcert=%2Fetc%2Fca.pem&application_name=k");
  assert_eq!(o1.mode, PgSslMode::VerifyFull);
  assert_eq!(o1.root_cert_path.as_deref(), Some("/etc/ca.pem"));
  assert_eq!(o1.cleaned_dsn, "postgres://u:p@127.0.0.1:5432/db?sslmode=require&application_name=k");

  let o2 = parse_pg_tls_options("postgres://u:p@127.0.0.1:5432/db?sslmode=disable");
  assert_eq!(o2.mode, PgSslMode::Disable);
  assert_eq!(o2.cleaned_dsn, "postgres://u:p@127.0.0.1:5432/db?sslmode=disable");

  // Loopback bearer middleware check via live TcpListener.
  let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let state = AppState::with_auth(Some("tok-xyz".into()), Some("postgres://pinned".into()));
  let srv = tokio::spawn(async move {
    let _ = axum::serve(listener, router(state)).await;
  });

  // Raw HTTP probe without external HTTP client crate.
  use tokio::io::{AsyncReadExt, AsyncWriteExt};
  let send_raw = |headers: &'static str| async move {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let req = format!("GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n{headers}\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).await.unwrap();
    resp
  };

  let unauth = send_raw("").await;
  assert!(unauth.starts_with("HTTP/1.1 401 "), "expected 401 without token, got: {unauth}");
  let wrong = send_raw("Authorization: Bearer wrong-token\r\n").await;
  assert!(wrong.starts_with("HTTP/1.1 401 "), "expected 401 on wrong token, got: {wrong}");
  let ok = send_raw("Authorization: Bearer tok-xyz\r\n").await;
  assert!(ok.starts_with("HTTP/1.1 200 "), "expected 200 on valid token, got: {ok}");

  srv.abort();
}

#[tokio::test]
async fn hydrated_query_returns_full_properties_derived_and_falls_back_on_legacy_parquet() {
  use crate::types::{legacy_checkpoint_object_schema, Derived, DerivedSpec};
  use datafusion::parquet::arrow::ArrowWriter;

  let mut snap = build_snapshot(
    HashMap::from([(
      "alice",
      vec![
        ("i-1", json!({"id": "i-1", "name": "2026-01-10T00:00:00Z", "score": 10, "tags": ["a"]})),
        ("i-2", json!({"id": "i-2", "name": "2026-05-15T12:30:00Z", "score": 25, "tags": ["b"]})),
        ("i-3", json!({"id": "i-3", "name": "2026-12-01T23:59:59Z", "score": 40})),
      ],
    )]),
    HashMap::new(),
  );
  // Apply an edit bumping i-2 revision to 3
  {
    let ranks = snap.request.ranks.clone();
    let store = Arc::make_mut(snap.types.get_mut("Item").unwrap());
    let def = store.def.clone();
    let schema = store.schema.clone();
    let alice = store.owners.get_mut("alice").unwrap();
    let changed = Arc::make_mut(&mut alice.changed);
    changed.insert(
      "i-2".into(),
      Some(ChangedRow::new(
        3,
        json!({"id": "i-2", "name": "2026-05-15T12:30:00Z", "score": 250, "tags": ["b", "updated"]}),
        None,
      )),
    );
    alice.refresh(&def, &schema, &ranks).unwrap();
  }

  // 1. String ISO-8601 range pushdown + hydrated Output::Query with derived column
  let res = query(
    &snap,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec!["alice".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Scan {
        r#type: "Item".into(),
        filter: Some(Predicate::All {
          predicates: vec![
            Predicate::Gte { column: "name".into(), value: json!("2026-02-01T00:00:00Z") },
            Predicate::Lt { column: "name".into(), value: json!("2026-12-01T23:59:59Z") },
          ],
        }),
        candidates: false,
      },
      set_bounds: None,
      output: Output::Query {
        offset: 0,
        limit: 10,
        parts: vec![Part {
          r#type: "Item".into(),
          fields: vec![PartField { name: "name".into(), column: Some("name".into()), hidden: false, policy: None }],
        }],
        kinds: HashMap::from([("name".into(), Kind::String)]),
        order: vec![OrderKey { name: "name".into(), desc: false }],
      },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::from([(
        "Item".into(),
        vec![DerivedSpec {
          column: "doubleScore".into(),
          kind: Kind::Integer,
          expr: Derived::Arith {
            kind: "multiply".into(),
            left: Box::new(Derived::Field { column: "score".into(), hidden: false, policy: None }),
            right: Box::new(Derived::Literal { value: 2.0 }),
          },
          hidden: false,
          policy: None,
          minimum: None,
          maximum: None,
          exclusive_minimum: None,
          exclusive_maximum: None,
        }],
      )]),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: true,
    },
    None,
  )
  .await
  .unwrap();

  assert_eq!(res["total"], json!(1));
  assert_eq!(res["refs"], json!([{ "type": "Item", "id": "i-2" }]));
  assert_eq!(res["hydrated"].as_array().unwrap().len(), 1);
  assert_eq!(res["hydrated"][0]["revision"], json!(3));
  assert_eq!(res["hydrated"][0]["properties"]["score"], json!(250));
  assert_eq!(res["hydrated"][0]["derived"]["doubleScore"], json!(500));

  // 2. Write checkpoint and verify restored snapshot STILL returns hydrated objects
  let dir = std::env::temp_dir().join(format!("eigos-kernel-hydrated-ckpt-{}", std::process::id()));
  let _ = std::fs::remove_dir_all(&dir);
  write_checkpoint_files(&snap, &dir, vec![Position { owner: "alice".into(), commit: 4, xact: "44".into() }], Instant::now())
    .await
    .unwrap();
  let (ckpt_dir, manifest) = read_matching_manifest(&snap.request, &dir).unwrap();
  let restored = restore_from_dir(&snap.request, &ckpt_dir, manifest).await.unwrap().unwrap();
  let res_restored = query(
    &restored,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec!["alice".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Scan {
        r#type: "Item".into(),
        filter: Some(Predicate::Eq { column: "score".into(), value: json!(250) }),
        candidates: false,
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: true,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(res_restored["hydrated"][0]["revision"], json!(3));
  assert_eq!(res_restored["hydrated"][0]["properties"]["tags"], json!(["b", "updated"]));

  // 3. Overwrite t0.parquet with a LEGACY FORMAT=3 schema (without $revision / __raw_json)
  //    and verify restore_from_dir succeeds AND query cleanly omits `hydrated` for safe PG fallback!
  let def = sample_def();
  let leg_schema = legacy_checkpoint_object_schema(&def);
  let full_batches = restored.object_rows_for("Item", "alice").unwrap().collect().await.unwrap();
  {
    let f = std::fs::File::create(ckpt_dir.join("t0.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(f, leg_schema.clone(), None).unwrap();
    for b in full_batches {
      if b.num_rows() == 0 { continue; }
      let mut cols: Vec<ArrayRef> = Vec::with_capacity(leg_schema.fields().len());
      cols.push(Arc::new(StringArray::from(vec!["alice"; b.num_rows()])));
      // Take all columns except the trailing $revision and __raw_json
      cols.extend(b.columns()[..b.num_columns() - 2].iter().cloned());
      let leg_batch = RecordBatch::try_new(leg_schema.clone(), cols).unwrap();
      writer.write(&leg_batch).unwrap();
    }
    writer.close().unwrap();
  }
  let (_, leg_manifest) = read_matching_manifest(&snap.request, &dir).unwrap();
  let leg_restored = restore_from_dir(&snap.request, &ckpt_dir, leg_manifest)
    .await
    .unwrap()
    .expect("legacy checkpoint without __raw_json must still restore cleanly");
  let res_leg = query(
    &leg_restored,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec!["alice".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Scan { r#type: "Item".into(), filter: None, candidates: false },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: true,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(res_leg["total"], json!(3));
  assert!(res_leg.get("hydrated").is_none(), "legacy checkpoint rows must omit hydrated so client falls back cleanly");

  let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn spatial_rtree_direct_take_parity_across_base_delta_overlay_and_crs_edge_cases() {
  use crate::spatial::{check_bbox, check_distance, check_polygon, GeoPolygon};

  let asset_def = TypeDef {
    name: "Asset".into(),
    columns: vec![
      ColumnDef { name: "id".into(), kind: Kind::String },
      ColumnDef { name: "status".into(), kind: Kind::String },
      ColumnDef { name: "location".into(), kind: Kind::Geopoint },
    ],
    classification: Some("classification".into()),
    classified_fields: vec![],
  };
  let ranks = HashMap::from([("PUBLIC".into(), 1), ("SECRET".into(), 3)]);
  let schema = object_schema(&asset_def);

  let mut b0 = ObjectBuilder::new(&asset_def);
  let mut b1 = ObjectBuilder::new(&asset_def);
  type AssetMeta<'a> = (String, Option<(&'a str, f64, f64)>, i64);
  let mut all_rows: HashMap<String, AssetMeta<'_>> = HashMap::new();
  for i in 0..40usize {
    let id = format!("a-{i:02}");
    let status = if i % 2 == 0 { "ACTIVE" } else { "IDLE" }.to_string();
    let lat = 35.0 + ((i / 8) as f64) * 0.25;
    let lng = 125.0 + ((i % 8) as f64) * 0.25;
    let rank = if i % 5 == 0 { 3 } else { 1 };
    let sens = if rank == 3 { "SECRET" } else { "PUBLIC" };
    let props = if i == 39 {
      all_rows.insert(id.clone(), (status.clone(), None, rank));
      json!({"id": id, "status": status, "location": null, "classification": {"sensitivity": sens, "compartments": ["C1"]}})
    } else if i == 38 {
      all_rows.insert(id.clone(), (status.clone(), None, rank));
      json!({"id": id, "status": status, "location": {"lat": 35.1, "crs": "WGS84"}, "classification": {"sensitivity": sens, "compartments": ["C1"]}})
    } else {
      all_rows.insert(id.clone(), (status.clone(), Some(("WGS84", lat, lng)), rank));
      json!({"id": id, "status": status, "location": {"lat": lat, "lng": lng, "crs": "WGS84"}, "classification": {"sensitivity": sens, "compartments": ["C1"]}})
    };
    if i < 20 {
      b0.push(&asset_def, &id, &props, &ranks);
    } else {
      b1.push(&asset_def, &id, &props, &ranks);
    }
  }
  let batches = vec![b0.finish(schema.clone()).unwrap(), b1.finish(schema.clone()).unwrap()];
  let alice_store = OwnerTypeStore::from_base_batches(&asset_def, schema.clone(), batches).unwrap();

  let mut bob_store = OwnerTypeStore::empty(empty_table(schema.clone()).unwrap());
  Arc::make_mut(&mut bob_store.changed).insert(
    "b-01".into(),
    Some(ChangedRow::new(
      1,
      json!({"id": "b-01", "status": "ACTIVE", "location": {"lat": 35.05, "lng": 125.05, "crs": "WGS84"}, "classification": {"sensitivity": "PUBLIC", "compartments": ["B"]}}),
      None,
    )),
  );
  bob_store.refresh(&asset_def, &schema, &ranks).unwrap();

  let mut owners = HashMap::new();
  owners.insert("alice".into(), alice_store);
  owners.insert("bob".into(), bob_store);

  let mut snap = Snapshot {
    ctx: SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2)),
    request: Arc::new(LoadRequest {
      database: "postgres://unused".into(),
      schema: "public".into(),
      projection: "p-geo".into(),
      release: None,
      definition_digest: None,
      types: vec![asset_def.clone()],
      links: vec![],
      ranks: ranks.clone(),
      process_logs: vec![],
    }),
    kinds: HashMap::from([(
      "Asset".into(),
      asset_def.columns.iter().map(|c| (c.name.clone(), c.kind)).collect(),
    )]),
    classified: HashSet::from(["Asset".into()]),
    classified_fields: HashSet::new(),
    links: vec![],
    process_logs: vec![],
    types: HashMap::from([(
      "Asset".into(),
      Arc::new(TypeStore {
        def: Arc::new(asset_def.clone()),
        empty: empty_table(schema.clone()).unwrap(),
        schema: schema.clone(),
        owners,
      }),
    )]),
    edges: HashMap::new(),
    applied: HashMap::from([("alice".into(), 1), ("bob".into(), 1)]),
    storage_identity: None,
    rls_restricted: false,
    lazy_tiering: false,
    loaded_scopes: HashSet::from(["alice".into(), "bob".into()]),
    evicted_scopes: HashSet::new(),
    objects: 41,
    edge_count: 0,
    bytes: 4096,
  };

  let run_spatial = |s: &Snapshot, who: &str, pred: Predicate| {
    let s = s.clone();
    let who = who.to_string();
    async move {
      query(
        &s,
        QueryRequest {
          owner: who.clone(),
          scopes: vec![who],
          type_scopes: HashMap::new(),
          set: SetNode::Scan { r#type: "Asset".into(), filter: Some(pred), candidates: false },
          set_bounds: None,
          output: Output::Page { offset: 0, limit: 100 },
          members: vec![MemberSpec { r#type: "Asset".into(), track: true, markings: None, classified_fields: vec![] }],
          rows: HashMap::new(),
          parent_filters: HashMap::new(),
          derived: HashMap::new(),
          projection: None,
          min_commit: None,
          min_commits: HashMap::new(),
          wait_ms: None,
          scenario: None,
          hydrate: true,
        },
        None,
      )
      .await
    }
  };

  let poly = GeoPolygon::Polygon {
    coordinates: vec![vec![[125.0, 35.0], [125.8, 35.0], [125.8, 35.6], [125.0, 35.6], [125.0, 35.0]]],
  };

  let verify_parity = |res: &Value, expected_ids: &mut Vec<String>, expected_rank: Option<i64>| {
    expected_ids.sort();
    let mut got_ids: Vec<String> = res["refs"]
      .as_array()
      .unwrap()
      .iter()
      .map(|r| r["id"].as_str().unwrap().to_string())
      .collect();
    got_ids.sort();
    assert_eq!(got_ids, *expected_ids);
    assert_eq!(res["total"], json!(expected_ids.len()));
    assert_eq!(res["hydrated"].as_array().unwrap().len(), expected_ids.len());
    if expected_ids.is_empty() {
      assert_eq!(res["reads"].as_array().unwrap().len(), 0);
    } else {
      assert_eq!(res["reads"][0]["count"], json!(expected_ids.len()));
      assert_eq!(res["reads"][0]["rank"], match expected_rank { Some(r) => json!(r), None => Value::Null });
    }
  };

  // 1. Base-only parity: Distance, BBox, Polygon
  let mut exp_dist: Vec<String> = all_rows
    .iter()
    .filter(|(_, (_, geo, _))| geo.is_some_and(|(c, la, ln)| check_distance(c, la, ln, "WGS84", 35.25, 125.25, 45_000.0).unwrap()))
    .map(|(id, _)| id.clone())
    .collect();
  let exp_dist_rank = all_rows.iter().filter(|(id, _)| exp_dist.contains(id)).map(|(_, (_, _, r))| *r).max();
  let r_dist = run_spatial(&snap, "alice", Predicate::WithinDistanceMeters {
    column: "location".into(), crs: "WGS84".into(), lat: 35.25, lng: 125.25, meters: 45_000.0,
  }).await.unwrap();
  verify_parity(&r_dist, &mut exp_dist, exp_dist_rank);

  let mut exp_bbox: Vec<String> = all_rows
    .iter()
    .filter(|(_, (_, geo, _))| geo.is_some_and(|(c, la, ln)| check_bbox(c, la, ln, "WGS84", 35.0, 125.0, 35.5, 125.75).unwrap()))
    .map(|(id, _)| id.clone())
    .collect();
  let exp_bbox_rank = all_rows.iter().filter(|(id, _)| exp_bbox.contains(id)).map(|(_, (_, _, r))| *r).max();
  let r_bbox = run_spatial(&snap, "alice", Predicate::WithinBBox {
    column: "location".into(), crs: "WGS84".into(), min_lat: 35.0, min_lng: 125.0, max_lat: 35.5, max_lng: 125.75,
  }).await.unwrap();
  verify_parity(&r_bbox, &mut exp_bbox, exp_bbox_rank);

  let mut exp_poly: Vec<String> = all_rows
    .iter()
    .filter(|(_, (_, geo, _))| geo.is_some_and(|(c, la, ln)| check_polygon(c, la, ln, "WGS84", &poly).unwrap()))
    .map(|(id, _)| id.clone())
    .collect();
  let exp_poly_rank = all_rows.iter().filter(|(id, _)| exp_poly.contains(id)).map(|(_, (_, _, r))| *r).max();
  let r_poly = run_spatial(&snap, "alice", Predicate::WithinPolygon {
    column: "location".into(), crs: "WGS84".into(), polygon: poly.clone(),
  }).await.unwrap();
  verify_parity(&r_poly, &mut exp_poly, exp_poly_rank);

  // Overlay-only owner ("bob", base_rows == 0)
  let r_bob = run_spatial(&snap, "bob", Predicate::WithinDistanceMeters {
    column: "location".into(), crs: "WGS84".into(), lat: 35.0, lng: 125.0, meters: 20_000.0,
  }).await.unwrap();
  verify_parity(&r_bob, &mut vec!["b-01".into()], Some(1));

  // 2. Base + delta mutations: insert inside, insert outside, move inside->outside, move outside->inside, delete inside!
  {
    let store = Arc::make_mut(snap.types.get_mut("Asset").unwrap());
    let alice = store.owners.get_mut("alice").unwrap();
    let changed = Arc::make_mut(&mut alice.changed);
    changed.insert("d-in".into(), Some(ChangedRow::new(2, json!({
      "id": "d-in", "status": "ACTIVE", "location": {"lat": 35.25, "lng": 125.25, "crs": "WGS84"},
      "classification": {"sensitivity": "SECRET", "compartments": ["C1"]}
    }), None)));
    all_rows.insert("d-in".into(), ("ACTIVE".into(), Some(("WGS84", 35.25, 125.25)), 3));
    changed.insert("d-out".into(), Some(ChangedRow::new(2, json!({
      "id": "d-out", "status": "ACTIVE", "location": {"lat": 10.0, "lng": 10.0, "crs": "WGS84"},
      "classification": {"sensitivity": "PUBLIC", "compartments": ["C1"]}
    }), None)));
    all_rows.insert("d-out".into(), ("ACTIVE".into(), Some(("WGS84", 10.0, 10.0)), 1));
    changed.insert("a-09".into(), Some(ChangedRow::new(2, json!({
      "id": "a-09", "status": "IDLE", "location": {"lat": 1.0, "lng": 1.0, "crs": "WGS84"},
      "classification": {"sensitivity": "PUBLIC", "compartments": ["C1"]}
    }), None)));
    all_rows.insert("a-09".into(), ("IDLE".into(), Some(("WGS84", 1.0, 1.0)), 1));
    changed.insert("a-35".into(), Some(ChangedRow::new(2, json!({
      "id": "a-35", "status": "ACTIVE", "location": {"lat": 35.26, "lng": 125.26, "crs": "WGS84"},
      "classification": {"sensitivity": "PUBLIC", "compartments": ["C1"]}
    }), None)));
    all_rows.insert("a-35".into(), ("ACTIVE".into(), Some(("WGS84", 35.26, 125.26)), 1));
    changed.insert("a-01".into(), None);
    all_rows.remove("a-01");
    alice.refresh(&asset_def, &schema, &ranks).unwrap();
  }

  let mut exp_delta_dist: Vec<String> = all_rows
    .iter()
    .filter(|(_, (_, geo, _))| geo.is_some_and(|(c, la, ln)| check_distance(c, la, ln, "WGS84", 35.25, 125.25, 45_000.0).unwrap()))
    .map(|(id, _)| id.clone())
    .collect();
  let exp_delta_rank = all_rows.iter().filter(|(id, _)| exp_delta_dist.contains(id)).map(|(_, (_, _, r))| *r).max();
  let r_delta = run_spatial(&snap, "alice", Predicate::WithinDistanceMeters {
    column: "location".into(), crs: "WGS84".into(), lat: 35.25, lng: 125.25, meters: 45_000.0,
  }).await.unwrap();
  verify_parity(&r_delta, &mut exp_delta_dist, exp_delta_rank);

  // Combined non-spatial + spatial on base + delta
  let mut exp_combo: Vec<String> = all_rows
    .iter()
    .filter(|(_, (st, geo, _))| st == "ACTIVE" && geo.is_some_and(|(c, la, ln)| check_distance(c, la, ln, "WGS84", 35.25, 125.25, 45_000.0).unwrap()))
    .map(|(id, _)| id.clone())
    .collect();
  let exp_combo_rank = all_rows.iter().filter(|(id, _)| exp_combo.contains(id)).map(|(_, (_, _, r))| *r).max();
  let r_combo = run_spatial(&snap, "alice", Predicate::All {
    predicates: vec![
      Predicate::Eq { column: "status".into(), value: json!("ACTIVE") },
      Predicate::WithinDistanceMeters {
        column: "location".into(), crs: "WGS84".into(), lat: 35.25, lng: 125.25, meters: 45_000.0,
      },
    ],
  }).await.unwrap();
  verify_parity(&r_combo, &mut exp_combo, exp_combo_rank);

  // 3. CRS edge case: GCJ-02 delta row with status="EXCLUDED":
  //    - Pure spatial WGS84 query MUST return 409 CONFLICT (CROSS_CRS)
  //    - Combined `status = "ACTIVE" AND WithinDistanceMeters(WGS84)` MUST short-circuit and SUCCEED!
  {
    let store = Arc::make_mut(snap.types.get_mut("Asset").unwrap());
    let alice = store.owners.get_mut("alice").unwrap();
    Arc::make_mut(&mut alice.changed).insert("d-gcj".into(), Some(ChangedRow::new(3, json!({
      "id": "d-gcj", "status": "EXCLUDED", "location": {"lat": 35.25, "lng": 125.25, "crs": "GCJ-02"},
      "classification": {"sensitivity": "PUBLIC", "compartments": ["C1"]}
    }), None)));
    alice.refresh(&asset_def, &schema, &ranks).unwrap();
  }
  let crs_err = run_spatial(&snap, "alice", Predicate::WithinDistanceMeters {
    column: "location".into(), crs: "WGS84".into(), lat: 35.25, lng: 125.25, meters: 45_000.0,
  }).await.unwrap_err();
  assert_eq!(crs_err.0, axum::http::StatusCode::CONFLICT);

  let short_circuit_ok = run_spatial(&snap, "alice", Predicate::All {
    predicates: vec![
      Predicate::Eq { column: "status".into(), value: json!("ACTIVE") },
      Predicate::WithinDistanceMeters {
        column: "location".into(), crs: "WGS84".into(), lat: 35.25, lng: 125.25, meters: 45_000.0,
      },
    ],
  }).await.unwrap();
  verify_parity(&short_circuit_ok, &mut exp_combo, exp_combo_rank);
}

#[tokio::test]
async fn single_pass_query_tie_break_prefix_ids_and_nulls_last_desc() {
  let snap = build_snapshot(
    HashMap::from([(
      "alice",
      vec![
        ("a", json!({"name": "same", "score": 10})),
        ("a ", json!({"name": "same", "score": 10})),
        ("a!", json!({"name": "same", "score": 10})),
        ("a0", json!({"name": "same", "score": 10})),
        ("a\"", json!({"name": "same", "score": 10})),
        ("null-row", json!({"name": "same"})),
      ],
    )]),
    HashMap::new(),
  );

  let res = query(
    &snap,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec!["alice".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Scan { r#type: "Item".into(), filter: None, candidates: false },
      set_bounds: None,
      output: Output::Query {
        offset: 0,
        limit: 10,
        parts: vec![Part {
          r#type: "Item".into(),
          fields: vec![PartField { name: "score".into(), column: Some("score".into()), hidden: false, policy: None }],
        }],
        kinds: HashMap::from([("score".into(), Kind::Integer)]),
        order: vec![OrderKey { name: "score".into(), desc: true }],
      },
      members: vec![MemberSpec { r#type: "Item".into(), track: true, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: true,
    },
    None,
  )
  .await
  .unwrap();

  let mut expected_ties = vec!["a", "a ", "a!", "a0", "a\""];
  expected_ties.sort_by_key(|x| serde_json::to_string(x).unwrap());
  expected_ties.push("null-row");
  let got: Vec<&str> = res["refs"].as_array().unwrap().iter().map(|r| r["id"].as_str().unwrap()).collect();
  assert_eq!(got, expected_ties);
  assert_eq!(res["hydrated"].as_array().unwrap().len(), 6);
  assert_eq!(res["reads"][0]["count"], json!(6));
}

#[tokio::test]
async fn stored_bounds_enforce_complete_limits_when_hop_scope_is_empty() {
  let item_ids: Vec<String> = (1..=10_001).map(|i| format!("item-{i:05}")).collect();
  let mut rows: Vec<(&str, Value)> = Vec::with_capacity(item_ids.len() + 1);
  rows.push(("root", json!({"name": "root", "score": 0})));
  for (idx, id) in item_ids.iter().enumerate() {
    rows.push((id.as_str(), json!({"name": "visible", "score": (idx + 1) as i64})));
  }
  let edges: Vec<(&str, &str)> = item_ids.iter().map(|id| ("root", id.as_str())).collect();
  let snap = build_snapshot(HashMap::from([("alice", rows)]), HashMap::from([("alice", edges)]));

  let make_req = |set: SetNode, set_bounds: SetBounds, output: Output| QueryRequest {
    owner: "alice".into(),
    scopes: vec!["alice".into()],
    type_scopes: HashMap::from([("EmptyType".into(), Vec::new())]),
    set,
    set_bounds: Some(set_bounds),
    output,
    members: vec![
      MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] },
      MemberSpec { r#type: "EmptyType".into(), track: false, markings: None, classified_fields: vec![] },
    ],
    rows: HashMap::new(),
    parent_filters: HashMap::new(),
    derived: HashMap::new(),
    projection: None,
    min_commit: None,
    min_commits: HashMap::new(),
    wait_ms: None,
    scenario: None,
    hydrate: false,
  };
  let agg_output = || Output::Aggregate {
    parts: vec![Part { r#type: "EmptyType".into(), fields: vec![] }],
    kinds: HashMap::new(),
    group_by: vec![],
    metrics: vec![Metric { name: "members".into(), op: "count".into(), column: None }],
  };
  let empty_hop = || Move {
    source: "Item".into(),
    link: "Rel".into(),
    forward: true,
    target: "EmptyType".into(),
    filter: None,
    candidates: false,
  };

  // 10,001 visible seed rows traversing to an empty-scope hop must fail closed with 422 fallback.
  for (bounds, output) in [
    (SetBounds::StoredPage, Output::Page { offset: 0, limit: 2 }),
    (SetBounds::StoredAggregate, agg_output()),
  ] {
    let err = query(
      &snap,
      make_req(
        SetNode::Traverse {
          set: Box::new(SetNode::Scan {
            r#type: "Item".into(),
            filter: Some(Predicate::Eq { column: "name".into(), value: json!("visible") }),
            candidates: false,
          }),
          steps: vec![vec![empty_hop()]],
        },
        bounds,
        output,
      ),
      None,
    )
    .await
    .unwrap_err();
    assert_eq!(err.0, axum::http::StatusCode::UNPROCESSABLE_ENTITY);
  }

  // Multi-hop: 1 seed -> 10,001 intermediate hop -> empty-scope target must also fail closed.
  for (bounds, output) in [
    (SetBounds::StoredPage, Output::Page { offset: 0, limit: 2 }),
    (SetBounds::StoredAggregate, agg_output()),
  ] {
    let err = query(
      &snap,
      make_req(
        SetNode::Traverse {
          set: Box::new(SetNode::Scan {
            r#type: "Item".into(),
            filter: Some(Predicate::Eq { column: "name".into(), value: json!("root") }),
            candidates: false,
          }),
          steps: vec![
            vec![Move {
              source: "Item".into(),
              link: "Rel".into(),
              forward: true,
              target: "Item".into(),
              filter: None,
              candidates: false,
            }],
            vec![empty_hop()],
          ],
        },
        bounds,
        output,
      ),
      None,
    )
    .await
    .unwrap_err();
    assert_eq!(err.0, axum::http::StatusCode::UNPROCESSABLE_ENTITY);
  }

  // Under-limit control (10,000 visible seed rows) succeeds with empty results for both page & aggregate.
  let under_limit = || SetNode::Traverse {
    set: Box::new(SetNode::Scan {
      r#type: "Item".into(),
      filter: Some(Predicate::All {
        predicates: vec![
          Predicate::Eq { column: "name".into(), value: json!("visible") },
          Predicate::Lte { column: "score".into(), value: json!(10_000) },
        ],
      }),
      candidates: false,
    }),
    steps: vec![vec![empty_hop()]],
  };
  let page_res = query(&snap, make_req(under_limit(), SetBounds::StoredPage, Output::Page { offset: 0, limit: 2 }), None)
    .await
    .unwrap();
  assert_eq!(page_res["total"], json!(0));
  assert_eq!(page_res["refs"], json!([]));

  let agg_res = query(&snap, make_req(under_limit(), SetBounds::StoredAggregate, agg_output()), None).await.unwrap();
  assert_eq!(agg_res["count"], json!(0));
  assert_eq!(agg_res["items"], json!([{ "group": {}, "metrics": { "members": 0 } }]));
}

#[test]
fn kernel_env_precedence_prefers_foundry_then_mdn_then_eigos() {
  use crate::types::kernel_env_from;

  let lookup = |entries: &[(&str, &str)]| {
    let map: HashMap<String, String> = entries
      .iter()
      .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
      .collect();
    move |key: &str| map.get(key).cloned()
  };

  assert_eq!(
    kernel_env_from("PORT", lookup(&[("EIGOS_KERNEL_PORT", "8001")])),
    Some("8001".into())
  );
  assert_eq!(
    kernel_env_from(
      "PORT",
      lookup(&[("EIGOS_KERNEL_PORT", "8001"), ("MDN_FOUNDRY_KERNEL_PORT", "8002")])
    ),
    Some("8002".into())
  );
  assert_eq!(
    kernel_env_from(
      "PORT",
      lookup(&[
        ("EIGOS_KERNEL_PORT", "8001"),
        ("MDN_FOUNDRY_KERNEL_PORT", "8002"),
        ("FOUNDRY_KERNEL_PORT", "8003"),
      ])
    ),
    Some("8003".into())
  );
  // Empty higher-precedence env falls through cleanly.
  assert_eq!(
    kernel_env_from(
      "PORT",
      lookup(&[
        ("EIGOS_KERNEL_PORT", "8001"),
        ("MDN_FOUNDRY_KERNEL_PORT", ""),
        ("FOUNDRY_KERNEL_PORT", ""),
      ])
    ),
    Some("8001".into())
  );
  assert_eq!(kernel_env_from("PORT", lookup(&[])), None);
}

#[tokio::test]
async fn health_exposes_release_and_digest_and_checkpoint_validates_and_upgrades_edges() {
  use crate::server::{router, AppState};
  use crate::types::legacy_checkpoint_edge_schema;
  use datafusion::parquet::arrow::ArrowWriter;
  use std::net::SocketAddr;
  use tokio::io::{AsyncReadExt, AsyncWriteExt};

  let mut snap = build_snapshot(
    HashMap::from([("alice", vec![("a1", json!({"name": "A1", "score": 1})), ("a2", json!({"name": "A2", "score": 2}))])]),
    HashMap::from([("alice", vec![("a1", "a2")])]),
  );
  let mut req = (*snap.request).clone();
  req.release = Some("rel-v1".into());
  req.definition_digest = Some("dig-aaa".into());
  snap.request = Arc::new(req);

  // 1. /health exposes release & definitionDigest when loaded.
  let state = AppState::with_auth(None, None);
  *state.snapshot.write().await = Some(Arc::new(snap.clone()));
  let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let srv = tokio::spawn(async move {
    let _ = axum::serve(listener, router(state)).await;
  });
  let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
  stream.write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").await.unwrap();
  let mut raw = String::new();
  stream.read_to_string(&mut raw).await.unwrap();
  srv.abort();
  let body = raw.split("\r\n\r\n").nth(1).expect("http body");
  let health: Value = serde_json::from_str(body).unwrap();
  assert_eq!(health["loaded"], json!(true));
  assert_eq!(health["projection"], json!("proj-test"));
  assert_eq!(health["release"], json!("rel-v1"));
  assert_eq!(health["definitionDigest"], json!("dig-aaa"));

  // 2. Checkpoint manifest enforces release and definitionDigest match.
  let dir = std::env::temp_dir().join(format!("eigos-kernel-release-ckpt-{}", std::process::id()));
  let _ = std::fs::remove_dir_all(&dir);
  write_checkpoint_files(&snap, &dir, vec![Position { owner: "alice".into(), commit: 1, xact: "1".into() }], Instant::now())
    .await
    .unwrap();
  let (ckpt_dir, manifest) = read_matching_manifest(&snap.request, &dir).expect("matching release & digest must match");
  assert_eq!(manifest.release.as_deref(), Some("rel-v1"));
  assert_eq!(manifest.definition_digest.as_deref(), Some("dig-aaa"));

  let mut req_new_rel = (*snap.request).clone();
  req_new_rel.release = Some("rel-v2".into());
  assert!(read_matching_manifest(&req_new_rel, &dir).is_none(), "mismatched release must reject checkpoint");

  let mut req_new_dig = (*snap.request).clone();
  req_new_dig.definition_digest = Some("dig-bbb".into());
  assert!(read_matching_manifest(&req_new_dig, &dir).is_none(), "mismatched definition_digest must reject checkpoint");

  // 3. Legacy 3-column edge Parquet checkpoint ($owner, from_id, to_id) upgrades from_scope/to_scope from $owner.
  let leg_edge_schema = legacy_checkpoint_edge_schema();
  let leg_batch = RecordBatch::try_new(
    leg_edge_schema.clone(),
    vec![
      Arc::new(StringArray::from(vec!["alice"])) as ArrayRef,
      Arc::new(StringArray::from(vec!["a1"])),
      Arc::new(StringArray::from(vec!["a2"])),
    ],
  )
  .unwrap();
  {
    let f = std::fs::File::create(ckpt_dir.join("e0.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(f, leg_edge_schema, None).unwrap();
    writer.write(&leg_batch).unwrap();
    writer.close().unwrap();
  }
  let (_, leg_manifest) = read_matching_manifest(&snap.request, &dir).unwrap();
  let restored = restore_from_dir(&snap.request, &ckpt_dir, leg_manifest).await.unwrap().expect("legacy edge parquet must restore");
  let trav = query(
    &restored,
    QueryRequest {
      owner: "alice".into(),
      scopes: vec!["alice".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Traverse {
        set: Box::new(SetNode::Refs { refs: vec![crate::types::Reference { r#type: "Item".into(), id: "a1".into() }], enrich: false }),
        steps: vec![vec![Move { source: "Item".into(), link: "Rel".into(), forward: true, target: "Item".into(), filter: None, candidates: false }]],
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(trav["refs"], json!([{ "type": "Item", "id": "a2" }]));

  let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn edge_endpoint_scopes_prevent_cross_scope_id_collision_in_traverse_and_derived() {
  use crate::types::{Derived, DerivedSpec, LinkStep};

  // org:a has Item("shared-tgt", score=100) shadowing org:b's Item("shared-tgt", score=200).
  // org:b also has Item("org-b-only", score=77).
  // user-a has Item("src-1") with edges:
  //   - ("src-1", "shared-tgt", from_scope="user-a", to_scope="org:b") -> points to org:b's shadowed target, MUST NOT match org:a's!
  //   - ("src-1", "org-b-only", from_scope="user-a", to_scope="org:b") -> matches org:b's visible target!
  //   - ("src-1", "shared-tgt", from_scope="org:a", to_scope="org:a")  -> wrong from_scope (user-a != org:a), MUST NOT match!
  let snap = build_snapshot_with_edge_scopes(
    HashMap::from([
      ("user-a", vec![("src-1", json!({"name": "Src", "score": 1}))]),
      ("org:a", vec![("shared-tgt", json!({"name": "OrgA-Target", "score": 100}))]),
      (
        "org:b",
        vec![
          ("shared-tgt", json!({"name": "OrgB-Target", "score": 200})),
          ("org-b-only", json!({"name": "OrgB-Only", "score": 77})),
        ],
      ),
    ]),
    HashMap::from([(
      "user-a",
      vec![
        ("src-1", "shared-tgt", "user-a", "org:b"),
        ("src-1", "org-b-only", "user-a", "org:b"),
        ("src-1", "shared-tgt", "org:a", "org:a"),
      ],
    )]),
  );

  // 1. Traverse from user-a's src-1 across scopes ["user-a", "org:a", "org:b"]:
  //    ONLY "org-b-only" matches; "shared-tgt" in org:a is NOT erroneously hit by the org:b or wrong-from_scope edges.
  let trav = query(
    &snap,
    QueryRequest {
      owner: "user-a".into(),
      scopes: vec!["user-a".into(), "org:a".into(), "org:b".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Traverse {
        set: Box::new(SetNode::Refs { refs: vec![crate::types::Reference { r#type: "Item".into(), id: "src-1".into() }], enrich: false }),
        steps: vec![vec![Move { source: "Item".into(), link: "Rel".into(), forward: true, target: "Item".into(), filter: None, candidates: false }]],
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: false,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(trav["refs"], json!([{ "type": "Item", "id": "org-b-only" }]));

  // 2. Derived linked sum over Rel from src-1: must equal 77 (ONLY org-b-only), NOT 177!
  let derived_res = query(
    &snap,
    QueryRequest {
      owner: "user-a".into(),
      scopes: vec!["user-a".into(), "org:a".into(), "org:b".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Scan {
        r#type: "Item".into(),
        filter: Some(Predicate::Eq { column: "name".into(), value: json!("Src") }),
        candidates: false,
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::from([(
        "Item".into(),
        vec![DerivedSpec {
          column: "linkedSum".into(),
          kind: Kind::Integer,
          expr: Derived::Linked {
            steps: vec![LinkStep { link: "Rel".into(), forward: true, target: "Item".into(), visible: true }],
            aggregate: "sum".into(),
            value: Some(Box::new(Derived::Field { column: "score".into(), hidden: false, policy: None })),
            filter: None,
          },
          hidden: false,
          policy: None,
          minimum: None,
          maximum: None,
          exclusive_minimum: None,
          exclusive_maximum: None,
        }],
      )]),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: None,
      hydrate: true,
    },
    None,
  )
  .await
  .unwrap();
  assert_eq!(derived_res["hydrated"][0]["derived"]["linkedSum"], json!(77));
}

#[tokio::test]
async fn scenario_overlay_precedence_applies_deletes_only_to_scenario_scope_and_preserves_link_deltas() {
  let snap = build_snapshot_with_edge_scopes(
    HashMap::from([
      ("user-a", vec![("dup-1", json!({"name": "Private", "score": 100})), ("t1", json!({"name": "T1", "score": 1}))]),
      ("org:acme", vec![("dup-1", json!({"name": "Org", "score": 50})), ("t2", json!({"name": "T2", "score": 2}))]),
    ]),
    HashMap::from([
      ("user-a", vec![("dup-1", "t1", "user-a", "user-a")]),
      ("org:acme", vec![("dup-1", "t2", "org:acme", "org:acme")]),
    ]),
  );
  let def = sample_def();
  let schema = object_schema(&def);

  // Scenario owned by user-a deletes "dup-1" (in changed, absent from live).
  // Under scopes ["user-a", "org:acme"], deleting user-a's override MUST reveal org:acme's "dup-1" (score=50)!
  let changed = RecordBatch::try_new(
    strings_schema(&["$sid"]),
    vec![Arc::new(StringArray::from(vec!["dup-1"])) as ArrayRef],
  )
  .unwrap();
  let empty_live = empty_table(schema.clone()).unwrap();
  let link_batch = RecordBatch::try_new(
    scenario_link_schema(),
    vec![
      Arc::new(StringArray::from(vec!["dup-1", "dup-1"])) as ArrayRef,
      Arc::new(StringArray::from(vec!["t1", "t2"])),
      Arc::new(StringArray::from(vec!["user-a", "org:acme"])),
      Arc::new(StringArray::from(vec!["user-a", "org:acme"])),
      Arc::new(BooleanArray::from(vec![true, true])),
    ],
  )
  .unwrap();
  let overlay_user = Arc::new(Overlay {
    owner: "user-a".into(),
    revision: 1,
    objects: HashMap::from([(
      "Item".into(),
      (Arc::new(MemTable::try_new(changed.schema(), vec![vec![changed.clone()]]).unwrap()), empty_live.clone()),
    )]),
    links: HashMap::from([("Rel".into(), Arc::new(MemTable::try_new(scenario_link_schema(), vec![vec![link_batch]]).unwrap()))]),
    bytes: 512,
  });

  let res_user_del = query(
    &snap,
    QueryRequest {
      owner: "user-a".into(),
      scopes: vec!["user-a".into(), "org:acme".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Refs {
        refs: vec![crate::types::Reference { r#type: "Item".into(), id: "dup-1".into() }],
        enrich: false,
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: Some(ScenarioRequest { id: "scn-u".into(), owner: Some("user-a".into()), revision: 1, single: HashMap::new() }),
      hydrate: true,
    },
    Some(overlay_user.clone()),
  )
  .await
  .unwrap();
  assert_eq!(res_user_del["total"], json!(1));
  assert_eq!(res_user_del["hydrated"][0]["properties"]["name"], json!("Org"));
  assert_eq!(res_user_del["hydrated"][0]["properties"]["score"], json!(50));

  // Traversing from revealed org:acme's dup-1: user-a's Scenario link delete MUST NOT wipe org:acme's link (dup-1 -> t2)!
  let trav_org = query(
    &snap,
    QueryRequest {
      owner: "user-a".into(),
      scopes: vec!["user-a".into(), "org:acme".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Traverse {
        set: Box::new(SetNode::Refs { refs: vec![crate::types::Reference { r#type: "Item".into(), id: "dup-1".into() }], enrich: false }),
        steps: vec![vec![Move { source: "Item".into(), link: "Rel".into(), forward: true, target: "Item".into(), filter: None, candidates: false }]],
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: Some(ScenarioRequest { id: "scn-u".into(), owner: Some("user-a".into()), revision: 1, single: HashMap::new() }),
      hydrate: false,
    },
    Some(overlay_user),
  )
  .await
  .unwrap();
  assert_eq!(trav_org["refs"], json!([{ "type": "Item", "id": "t2" }]));

  // Conversely, a Scenario owned by org:acme deleting "dup-1" MUST NOT delete user-a's higher-precedence "dup-1"!
  let overlay_org = Arc::new(Overlay {
    owner: "org:acme".into(),
    revision: 1,
    objects: HashMap::from([(
      "Item".into(),
      (Arc::new(MemTable::try_new(changed.schema(), vec![vec![changed]]).unwrap()), empty_live),
    )]),
    links: HashMap::new(),
    bytes: 256,
  });
  let res_org_del = query(
    &snap,
    QueryRequest {
      owner: "user-a".into(),
      scopes: vec!["user-a".into(), "org:acme".into()],
      type_scopes: HashMap::new(),
      set: SetNode::Refs {
        refs: vec![crate::types::Reference { r#type: "Item".into(), id: "dup-1".into() }],
        enrich: false,
      },
      set_bounds: None,
      output: Output::Page { offset: 0, limit: 10 },
      members: vec![MemberSpec { r#type: "Item".into(), track: false, markings: None, classified_fields: vec![] }],
      rows: HashMap::new(),
      parent_filters: HashMap::new(),
      derived: HashMap::new(),
      projection: None,
      min_commit: None,
      min_commits: HashMap::new(),
      wait_ms: None,
      scenario: Some(ScenarioRequest { id: "scn-o".into(), owner: Some("org:acme".into()), revision: 1, single: HashMap::new() }),
      hydrate: true,
    },
    Some(overlay_org),
  )
  .await
  .unwrap();
  assert_eq!(res_org_del["total"], json!(1));
  assert_eq!(res_org_del["hydrated"][0]["properties"]["name"], json!("Private"));
  assert_eq!(res_org_del["hydrated"][0]["properties"]["score"], json!(100));
}

#[test]
fn timeseries_limit_applied_after_spatial_filter_and_windowing() {
  use crate::timeseries::{process_timeseries_rows, RawTimeSeriesRow, SpatialFilter, WindowSpec};

  let base_ms: i64 = 1_700_000_000_000;
  let hour_ms: i64 = 3_600_000;
  let start_ms: i64 = (base_ms / hour_ms) * hour_ms;

  // 10 rows: first 5 outside bbox (lat=0, lng=0), next 5 inside bbox (lat=35.1, lng=125.1).
  let rows: Vec<RawTimeSeriesRow> = (0..10i64)
    .map(|i| {
      let inside = i >= 5;
      RawTimeSeriesRow {
        ts_ms: start_ms + i * 60_000,
        value: Some((i + 1) as f64),
        value_str: None,
        lat: Some(if inside { 35.1 } else { 0.0 }),
        lng: Some(if inside { 125.1 } else { 0.0 }),
        altitude: None,
        speed: None,
        crs: Some("WGS84".into()),
        obs_ms: start_ms + i * 60_000,
      }
    })
    .collect();

  // 1. Spatial filter + LIMIT 3 must return 3 matching rows (values 6, 7, 8), NOT 0!
  let spatial_res = process_timeseries_rows(
    rows.clone(),
    Some(&SpatialFilter::WithinBBox {
      crs: "WGS84".into(),
      min_lat: 35.0,
      min_lng: 125.0,
      max_lat: 36.0,
      max_lng: 126.0,
    }),
    None,
    None,
    None,
    "none",
    3,
  )
  .unwrap();
  let pts = spatial_res["points"].as_array().unwrap();
  assert_eq!(pts.len(), 3);
  assert_eq!(pts[0]["value"], json!(6.0));
  assert_eq!(pts[1]["value"], json!(7.0));
  assert_eq!(pts[2]["value"], json!(8.0));

  // 2. Windowing + LIMIT 1 across two 1h buckets (5 rows in hour 0, 5 rows in hour 1):
  //    MUST aggregate ALL 5 rows of hour 0 before truncating to 1 bucket!
  let windowed_rows: Vec<RawTimeSeriesRow> = (0..10i64)
    .map(|i| {
      let ts = start_ms + if i < 5 { i * 60_000 } else { hour_ms + (i - 5) * 60_000 };
      RawTimeSeriesRow {
        ts_ms: ts,
        value: Some(10.0),
        value_str: None,
        lat: Some(if i % 2 == 0 { 35.1 } else { 0.0 }),
        lng: Some(if i % 2 == 0 { 125.1 } else { 0.0 }),
        altitude: None,
        speed: None,
        crs: Some("WGS84".into()),
        obs_ms: ts,
      }
    })
    .collect();

  let win_res = process_timeseries_rows(
    windowed_rows.clone(),
    None,
    Some(&WindowSpec {
      kind: "tumbling".into(),
      size_ms: hour_ms,
      step_ms: None,
      aggregate: "count".into(),
    }),
    None,
    None,
    "none",
    1,
  )
  .unwrap();
  let buckets = win_res["buckets"].as_array().unwrap();
  assert_eq!(buckets.len(), 1);
  assert_eq!(buckets[0]["count"], json!(5));
  assert_eq!(buckets[0]["value"], json!(5.0));

  // 3. Combined spatial filter + windowing + LIMIT 1: hour 0 has 3 matching rows (i = 0, 2, 4).
  let combo_res = process_timeseries_rows(
    windowed_rows,
    Some(&SpatialFilter::WithinBBox {
      crs: "WGS84".into(),
      min_lat: 35.0,
      min_lng: 125.0,
      max_lat: 36.0,
      max_lng: 126.0,
    }),
    Some(&WindowSpec {
      kind: "tumbling".into(),
      size_ms: hour_ms,
      step_ms: None,
      aggregate: "sum".into(),
    }),
    None,
    None,
    "none",
    1,
  )
  .unwrap();
  let combo_buckets = combo_res["buckets"].as_array().unwrap();
  assert_eq!(combo_buckets.len(), 1);
  assert_eq!(combo_buckets[0]["count"], json!(3));
  assert_eq!(combo_buckets[0]["value"], json!(30.0));
}

#[test]
fn fulltext_tokenizer_unicode_and_index_bm25_semantics() {
  use crate::fulltext::{
    eval_bm25_single, eval_full_text, eval_phrase, eval_prefix, tokenize, ColumnIndex, FullTextIndex,
    DEFAULT_BM25_B, DEFAULT_BM25_K1,
  };

  // 1. Tokenizer: ASCII, punctuation/underscore splitting, Unicode scripts, fullwidth NFKC folding, empty inputs.
  assert_eq!(tokenize("Hello, WORLD! 2026"), vec!["hello", "world", "2026"]);
  assert_eq!(tokenize("foo-bar_baz.qux/42"), vec!["foo", "bar", "baz", "qux", "42"]);
  assert_eq!(tokenize("Café NAÏVE 東京 42"), vec!["café", "naïve", "東京", "42"]);
  assert_eq!(tokenize("Привет Мир Δέλτα"), vec!["привет", "мир", "δέλτα"]);
  assert_eq!(tokenize("Ｆｏｕｎｄｒｙ１２３"), vec!["foundry123"]);
  assert!(tokenize("").is_empty());
  assert!(tokenize("   --- !!! ??? _ ").is_empty());

  // 2. ColumnIndex: postings, fullText (all/any), phrase adjacency (including repeated tokens), prefix BTreeMap range scan, BM25 ranking.
  let docs: Vec<((u32, u32), &str)> = vec![
    ((0, 0), "Rust full-text search engine with BM25 ranking"),
    ((0, 1), "Rust engine engine fast rust"),
    ((0, 2), "Python search library for quick prototyping"),
    ((1, 0), "Go go gadget rocket propulsion engineering"),
    ((1, 1), "Go gadget strength cafe café"),
    ((1, 2), "Rust search engine overview in a very long verbose document containing many extra filler words to increase length"),
  ];
  let mut col = ColumnIndex::new();
  for &((b, r), text) in &docs {
    col.index_doc(b, r, text);
  }
  assert_eq!(col.doc_count, docs.len() as u32);
  assert_eq!(col.doc_lens.len(), docs.len());
  assert!(col.avgdl() > 0.0);

  // FullText 'all' vs 'any' + empty query
  assert_eq!(col.match_full_text("rust engine", true), vec![(0, 0), (0, 1), (1, 2)]);
  assert_eq!(col.match_full_text("rust python", false), vec![(0, 0), (0, 1), (0, 2), (1, 2)]);
  assert!(col.match_full_text("   ---  ", true).is_empty());
  assert!(col.match_full_text("", false).is_empty());

  // Phrase adjacency (consecutive tokens only, handles repeated tokens!)
  assert_eq!(col.match_phrase("full text search"), vec![(0, 0)]);
  assert_eq!(col.match_phrase("go go gadget"), vec![(1, 0)]);
  assert_eq!(col.match_phrase("go gadget rocket"), vec![(1, 0)]);
  assert_eq!(col.match_phrase("rust search"), vec![(1, 2)]);
  assert!(col.match_phrase("go rocket").is_empty());
  assert!(col.match_phrase("go go rocket").is_empty());
  assert!(col.match_phrase("!!!").is_empty());

  // Prefix BTreeMap range scan: matches prefixes only (never mid-word substrings like "strength" for "eng")
  assert_eq!(col.match_prefix("eng"), vec![(0, 0), (0, 1), (1, 0), (1, 2)]);
  assert_eq!(col.match_prefix("ru eng"), vec![(0, 0), (0, 1), (1, 2)]);
  assert_eq!(col.match_prefix("caf"), vec![(1, 1)]);
  assert!(col.match_prefix("xyz").is_empty());
  assert!(col.match_prefix("").is_empty());

  // Parity between ColumnIndex and standalone evaluators for every document & query!
  for &(query_str, match_all) in &[("rust engine", true), ("rust python", false), ("missing", true), ("", true)] {
    let idx_hits = col.match_full_text(query_str, match_all);
    let eval_hits: Vec<(u32, u32)> = docs
      .iter()
      .filter(|&&(_, text)| eval_full_text(text, query_str, match_all))
      .map(|&(loc, _)| loc)
      .collect();
    assert_eq!(idx_hits, eval_hits, "fullText parity failed for {query_str:?}");
  }
  for query_str in ["full text search", "go go gadget", "rust search", "go gadget", ""] {
    let idx_hits = col.match_phrase(query_str);
    let eval_hits: Vec<(u32, u32)> = docs
      .iter()
      .filter(|&&(_, text)| eval_phrase(text, query_str))
      .map(|&(loc, _)| loc)
      .collect();
    assert_eq!(idx_hits, eval_hits, "phrase parity failed for {query_str:?}");
  }
  for query_str in ["eng", "ru eng", "caf", "prop rock", ""] {
    let idx_hits = col.match_prefix(query_str);
    let eval_hits: Vec<(u32, u32)> = docs
      .iter()
      .filter(|&&(_, text)| eval_prefix(text, query_str))
      .map(|&(loc, _)| loc)
      .collect();
    assert_eq!(idx_hits, eval_hits, "prefix parity failed for {query_str:?}");
  }

  // BM25 ranking order:
  // 1) Shorter doc (0, 0) vs much longer doc (1, 2) for "rust search engine" (both match all 3 terms with tf=1)
  let s_short = col.bm25_score(0, "rust search engine");
  let s_long = col.bm25_score(5, "rust search engine");
  assert!(s_short > s_long && s_long > 0.0, "shorter field must outrank longer field: {s_short} vs {s_long}");

  // 2) Higher TF doc (0, 1) ("rust engine engine fast rust", tf=2 for both) vs doc (0, 0) (tf=1 for both) for "rust engine"
  let s_high_tf = col.bm25_score(1, "rust engine");
  let s_low_tf = col.bm25_score(0, "rust engine");
  assert!(s_high_tf > s_low_tf, "higher TF + shorter doc must outrank lower TF: {s_high_tf} vs {s_low_tf}");

  // 3) Rare term ("bm25", df=1) has higher IDF contribution than common term ("engine", df=3) in same doc (0, 0)
  let s_rare = col.bm25_score(0, "bm25");
  let s_common = col.bm25_score(0, "engine");
  assert!(s_rare > s_common && s_common > 0.0, "rare term IDF must exceed common term IDF: {s_rare} vs {s_common}");

  // 4) Non-matching / empty query returns 0.0
  assert_eq!(col.bm25_score(2, "bm25"), 0.0);
  assert_eq!(col.bm25_score(0, ""), 0.0);
  assert_eq!(col.bm25_score(999, "rust"), 0.0);

  // 5) rank_bm25 returns descending scores with exact doc locations
  let ranked = col.rank_bm25("rust engine", DEFAULT_BM25_K1, DEFAULT_BM25_B);
  assert_eq!(ranked.len(), 3);
  assert_eq!(ranked[0].1, (0, 1));
  assert!(ranked[0].2 > ranked[1].2 && ranked[1].2 > ranked[2].2);

  // 6) Standalone eval_bm25_single ranking invariants
  assert_eq!(eval_bm25_single("rust engine", ""), 0.0);
  assert_eq!(eval_bm25_single("rust engine", "python"), 0.0);
  assert!(eval_bm25_single("rust engine", "rust engine") > eval_bm25_single("rust compiler", "rust engine"));
  assert!(eval_bm25_single("rust rust code", "rust") > eval_bm25_single("rust other code", "rust"));
  assert!(eval_bm25_single("rust", "rust") > eval_bm25_single("rust programming language systems guide", "rust"));

  // 7) Serde wire format round-trip for Predicate::FullText / Phrase / Prefix
  let p_ft: Predicate = serde_json::from_value(json!({ "op": "fullText", "column": "body", "value": "rust" })).unwrap();
  assert!(matches!(p_ft, Predicate::FullText { ref column, ref value, r#match: None } if column == "body" && value == "rust"));
  let p_any: Predicate = serde_json::from_value(json!({ "op": "fullText", "column": "body", "value": "rust", "match": "any" })).unwrap();
  assert!(matches!(p_any, Predicate::FullText { r#match: Some(ref m), .. } if m == "any"));
  let p_ph: Predicate = serde_json::from_value(json!({ "op": "phrase", "column": "body", "value": "rust engine" })).unwrap();
  assert!(matches!(p_ph, Predicate::Phrase { ref column, ref value } if column == "body" && value == "rust engine"));
  let p_pf: Predicate = serde_json::from_value(json!({ "op": "prefix", "column": "body", "value": "eng" })).unwrap();
  assert!(matches!(p_pf, Predicate::Prefix { ref column, ref value } if column == "body" && value == "eng"));
  assert!(FullTextIndex::new().is_empty());
}

#[tokio::test]
async fn fulltext_query_parity_across_base_delta_compaction_checkpoint_multiscope_and_scenario_overlay() {
  let doc_def = TypeDef {
    name: "Doc".into(),
    columns: vec![
      ColumnDef { name: "id".into(), kind: Kind::String },
      ColumnDef { name: "title".into(), kind: Kind::String },
      ColumnDef { name: "body".into(), kind: Kind::String },
      ColumnDef { name: "region".into(), kind: Kind::String },
      ColumnDef { name: "priority".into(), kind: Kind::Integer },
    ],
    classification: Some("cls".into()),
    classified_fields: vec![],
  };
  let ranks = HashMap::from([("PUBLIC".into(), 1), ("SECRET".into(), 3)]);
  let schema = object_schema(&doc_def);

  // Build 2 base batches for alice (including a row with NULL body).
  let mut b0 = ObjectBuilder::new(&doc_def);
  b0.push(&doc_def, "d1", &json!({"id":"d1","title":"Rust Search Engine","body":"Fast full-text BM25 inverted index","region":"US","priority":1,"cls":{"sensitivity":"PUBLIC","compartments":["A"]}}), &ranks);
  b0.push(&doc_def, "d2", &json!({"id":"d2","title":"Arrow Query Planner","body":"DataFusion vectorized execution engine","region":"EU","priority":2,"cls":{"sensitivity":"SECRET","compartments":["B"]}}), &ranks);
  let mut b1 = ObjectBuilder::new(&doc_def);
  b1.push(&doc_def, "d3", &json!({"id":"d3","title":"Rocket Propulsion Guide","body":"Go go gadget launch sequence","region":"US","priority":3,"cls":{"sensitivity":"PUBLIC","compartments":["A"]}}), &ranks);
  b1.push(&doc_def, "d4", &json!({"id":"d4","title":"Null Body Doc","body":null,"region":"US","priority":4,"cls":{"sensitivity":"PUBLIC","compartments":["A"]}}), &ranks);
  b1.push(&doc_def, "shared-1", &json!({"id":"shared-1","title":"Alice Override Weather","body":"Sunny skies today","region":"US","priority":5,"cls":{"sensitivity":"PUBLIC","compartments":["A"]}}), &ranks);

  let alice_store = OwnerTypeStore::from_base_batches(
    &doc_def,
    schema.clone(),
    vec![b0.finish(schema.clone()).unwrap(), b1.finish(schema.clone()).unwrap()],
  )
  .unwrap();

  // Build org:acme partition with a shadowed `shared-1` (containing "rocket") and an org-only `org-1`.
  let mut bo = ObjectBuilder::new(&doc_def);
  bo.push(&doc_def, "shared-1", &json!({"id":"shared-1","title":"Org Shadowed Rocket","body":"Secret rocket fuel","region":"US","priority":1,"cls":{"sensitivity":"PUBLIC","compartments":["A"]}}), &ranks);
  bo.push(&doc_def, "org-1", &json!({"id":"org-1","title":"Org Engineering Manual","body":"Shared engineering handbook","region":"EU","priority":2,"cls":{"sensitivity":"PUBLIC","compartments":["A"]}}), &ranks);
  let org_store = OwnerTypeStore::from_base_batches(&doc_def, schema.clone(), vec![bo.finish(schema.clone()).unwrap()]).unwrap();

  let mut snap = Snapshot {
    ctx: SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2)),
    request: Arc::new(LoadRequest {
      database: "postgres://unused".into(),
      schema: "public".into(),
      projection: "p-ft".into(),
      release: None,
      definition_digest: None,
      types: vec![doc_def.clone()],
      links: vec![],
      ranks: ranks.clone(),
      process_logs: vec![],
    }),
    kinds: HashMap::from([(
      "Doc".into(),
      doc_def.columns.iter().map(|c| (c.name.clone(), c.kind)).collect(),
    )]),
    classified: HashSet::from(["Doc".into()]),
    classified_fields: HashSet::new(),
    process_logs: vec![],
    links: vec![],
    types: HashMap::from([(
      "Doc".into(),
      Arc::new(TypeStore {
        def: Arc::new(doc_def.clone()),
        empty: empty_table(schema.clone()).unwrap(),
        schema: schema.clone(),
        owners: HashMap::from([("alice".into(), alice_store), ("org:acme".into(), org_store)]),
      }),
    )]),
    edges: HashMap::new(),
    applied: HashMap::from([("alice".into(), 1), ("org:acme".into(), 1)]),
    storage_identity: Some("ft-test".into()),
    rls_restricted: false,
    lazy_tiering: false,
    loaded_scopes: HashSet::from(["alice".into(), "org:acme".into()]),
    evicted_scopes: HashSet::new(),
    objects: 7,
    edge_count: 0,
    bytes: 4096,
  };

  let run_ids = |s: &Snapshot, scopes: Vec<&str>, filter: Predicate, rows: HashMap<String, Predicate>, overlay: Option<Arc<Overlay>>| {
    let s = s.clone();
    let scopes: Vec<String> = scopes.into_iter().map(str::to_string).collect();
    let owner_name = scopes[0].clone();
    async move {
      let res = query(
        &s,
        QueryRequest {
          owner: owner_name,
          scopes,
          type_scopes: HashMap::new(),
          set: SetNode::Scan { r#type: "Doc".into(), filter: Some(filter), candidates: false },
          set_bounds: None,
          output: Output::Page { offset: 0, limit: 100 },
          members: vec![MemberSpec { r#type: "Doc".into(), track: true, markings: None, classified_fields: vec![] }],
          rows,
          parent_filters: HashMap::new(),
          derived: HashMap::new(),
          projection: None,
          min_commit: None,
          min_commits: HashMap::new(),
          wait_ms: None,
          scenario: overlay.as_ref().map(|o| ScenarioRequest {
            id: "scn-ft".into(),
            owner: Some(o.owner.clone()),
            revision: o.revision,
            single: HashMap::new(),
          }),
          hydrate: true,
        },
        overlay,
      )
      .await?;
      let mut ids: Vec<String> = res["refs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect();
      ids.sort();
      Ok::<(Vec<String>, Value), crate::types::Failure>((ids, res))
    }
  };

  // 1. Clean single-scope inverted-index fast path (multi-batch base, no delta, no overlay):
  let (ids, res) = run_ids(&snap, vec!["alice"], Predicate::FullText { column: "title".into(), value: "rust engine".into(), r#match: None }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d1"]);
  assert_eq!(res["hydrated"][0]["properties"]["title"], json!("Rust Search Engine"));
  assert_eq!(res["reads"][0]["rank"], json!(1));

  // match: "any" across title
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::FullText { column: "title".into(), value: "rust arrow".into(), r#match: Some("any".into()) }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d1", "d2"]);

  // Phrase adjacency
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::Phrase { column: "body".into(), value: "go go gadget".into() }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d3"]);

  // Prefix scan
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::Prefix { column: "body".into(), value: "vect exec".into() }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d2"]);

  // Two distinct full-text predicates on the SAME column (verifies DataFusion CSE safety!)
  let (ids, _) = run_ids(
    &snap,
    vec!["alice"],
    Predicate::All {
      predicates: vec![
        Predicate::FullText { column: "body".into(), value: "engine".into(), r#match: None },
        Predicate::FullText { column: "body".into(), value: "vectorized".into(), r#match: None },
      ],
    },
    HashMap::new(),
    None,
  ).await.unwrap();
  assert_eq!(ids, vec!["d2"]);

  // NULL cell semantics: FullText(NULL) == false, Not(FullText(NULL)) == true!
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::Not { predicate: Box::new(Predicate::FullText { column: "body".into(), value: "engine".into(), r#match: None }) }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d1", "d3", "d4", "shared-1"]);

  // RLS row predicate + CBAC enforcement on inverted-index fast path:
  // `Prefix("eng")` matches d1 ("Engine") in title or d2 ("engine") in body; with RLS `region == "US"`, d2 (EU, SECRET) must be excluded!
  let (ids, res_rls) = run_ids(
    &snap,
    vec!["alice"],
    Predicate::Prefix { column: "body".into(), value: "bm25".into() },
    HashMap::from([("Doc".into(), Predicate::Eq { column: "region".into(), value: json!("EU") })]),
    None,
  ).await.unwrap();
  assert!(ids.is_empty());
  assert_eq!(res_rls["reads"], json!([]));

  // Invalid column type and invalid match mode fail closed with 400 Bad Request
  let bad_col = run_ids(&snap, vec!["alice"], Predicate::FullText { column: "priority".into(), value: "1".into(), r#match: None }, HashMap::new(), None).await.unwrap_err();
  assert_eq!(bad_col.0, axum::http::StatusCode::BAD_REQUEST);
  let bad_mode = run_ids(&snap, vec!["alice"], Predicate::FullText { column: "title".into(), value: "rust".into(), r#match: Some("fuzzy".into()) }, HashMap::new(), None).await.unwrap_err();
  assert_eq!(bad_mode.0, axum::http::StatusCode::BAD_REQUEST);

  // 2. Multi-scope precedence: alice's `shared-1` ("Weather") shadows org:acme's `shared-1` ("Rocket")!
  let (ids, _) = run_ids(&snap, vec!["alice", "org:acme"], Predicate::FullText { column: "title".into(), value: "rocket".into(), r#match: None }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d3"], "shadowed org:acme shared-1 must NEVER leak through multi-scope full-text query");
  let (ids, _) = run_ids(&snap, vec!["alice", "org:acme"], Predicate::Prefix { column: "title".into(), value: "eng".into() }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d1", "org-1"]);

  // 3. Scenario overlay: edit d1 to remove "Rust", delete d3, insert d5 with "Rust rocket"!
  let scn_changed = RecordBatch::try_new(
    strings_schema(&["$sid"]),
    vec![Arc::new(StringArray::from(vec!["d1", "d3", "d5"])) as ArrayRef],
  ).unwrap();
  let mut scn_builder = ObjectBuilder::new(&doc_def);
  scn_builder.push(&doc_def, "d1", &json!({"id":"d1","title":"Changed Title Only","body":"No match anymore","region":"US","priority":1}), &ranks);
  scn_builder.push(&doc_def, "d5", &json!({"id":"d5","title":"Rust Rocket Staged","body":"Brand new rocket engine","region":"US","priority":9}), &ranks);
  let scn_live = scn_builder.finish(schema.clone()).unwrap();
  let overlay = Arc::new(Overlay {
    owner: "alice".into(),
    revision: 1,
    objects: HashMap::from([(
      "Doc".into(),
      (
        Arc::new(MemTable::try_new(scn_changed.schema(), vec![vec![scn_changed]]).unwrap()),
        Arc::new(MemTable::try_new(schema.clone(), vec![vec![scn_live]]).unwrap()),
      ),
    )]),
    links: HashMap::new(),
    bytes: 512,
  });
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::FullText { column: "title".into(), value: "rust".into(), r#match: None }, HashMap::new(), Some(overlay.clone())).await.unwrap();
  assert_eq!(ids, vec!["d5"], "scenario edit on d1 must hide stale base posting and surface staged d5");
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::FullText { column: "title".into(), value: "rocket".into(), r#match: None }, HashMap::new(), Some(overlay)).await.unwrap();
  assert_eq!(ids, vec!["d5"], "scenario delete on d3 must hide stale base posting");

  // 4. Incremental delta mutations (edit d1, delete d3, insert d6) -> MUST NOT serve stale base postings!
  {
    let store = Arc::make_mut(snap.types.get_mut("Doc").unwrap());
    let alice = store.owners.get_mut("alice").unwrap();
    let changed = Arc::make_mut(&mut alice.changed);
    changed.insert("d1".into(), Some(ChangedRow::new(2, json!({"id":"d1","title":"Rewritten Python Doc","body":"Totally new text","region":"US","priority":1}), None)));
    changed.insert("d3".into(), None);
    changed.insert("d6".into(), Some(ChangedRow::new(1, json!({"id":"d6","title":"Fresh Rust Engine","body":"Go go gadget delta","region":"US","priority":6}), None)));
    alice.refresh(&doc_def, &schema, &ranks).unwrap();
  }
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::FullText { column: "title".into(), value: "rust engine".into(), r#match: None }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d6"]);
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::Phrase { column: "body".into(), value: "go go gadget".into() }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d6"], "deleted base row d3 must not match; inserted delta row d6 must match");

  // 5. Targeted compaction folds delta and rebuilds FullTextIndex cleanly; fast path re-engages with exact results!
  compact_type_owner(&mut snap, "Doc", "alice", true).await.unwrap();
  assert!(snap.types["Doc"].owners["alice"].changed.is_empty());
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::FullText { column: "title".into(), value: "rust engine".into(), r#match: None }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d6"]);
  let (ids, _) = run_ids(&snap, vec!["alice"], Predicate::FullText { column: "title".into(), value: "python".into(), r#match: None }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d1"]);

  // 6. Checkpoint write + restore rebuilds FullTextIndex cleanly!
  let dir = std::env::temp_dir().join(format!("eigos-kernel-ft-ckpt-{}", std::process::id()));
  let _ = std::fs::remove_dir_all(&dir);
  write_checkpoint_files(&snap, &dir, vec![Position { owner: "alice".into(), commit: 2, xact: "200".into() }], Instant::now()).await.unwrap();
  let (ckpt_dir, manifest) = read_matching_manifest(&snap.request, &dir).unwrap();
  let restored = restore_from_dir(&snap.request, &ckpt_dir, manifest).await.unwrap().unwrap();
  let (ids, _) = run_ids(&restored, vec!["alice"], Predicate::Phrase { column: "body".into(), value: "go go gadget".into() }, HashMap::new(), None).await.unwrap();
  assert_eq!(ids, vec!["d6"]);
  let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sql_fulltext_udfs_bm25_ranking_and_cell_masking_zero_leak() {
  use crate::sql::{execute_sql_query, SqlColumnSpec, SqlObjectTypeSpec, SqlQueryRequest};

  let article_def = TypeDef {
    name: "Article".into(),
    columns: vec![
      ColumnDef { name: "id".into(), kind: Kind::String },
      ColumnDef { name: "title".into(), kind: Kind::String },
      ColumnDef { name: "secretNote".into(), kind: Kind::String },
      ColumnDef { name: "region".into(), kind: Kind::String },
      ColumnDef { name: "tierNote".into(), kind: Kind::String },
    ],
    classification: None,
    classified_fields: vec![],
  };
  let ranks = HashMap::new();
  let schema = object_schema(&article_def);
  let mut b = ObjectBuilder::new(&article_def);
  b.push(&article_def, "a1", &json!({"id":"a1","title":"Rust engine","secretNote":"TOP secret launch","region":"US","tierNote":"gold briefing"}), &ranks);
  b.push(&article_def, "a2", &json!({"id":"a2","title":"Rust rust engine","secretNote":"TOP secret code","region":"EU","tierNote":"classified briefing"}), &ranks);
  b.push(&article_def, "a3", &json!({"id":"a3","title":"Rust systems programming language guide with extra padding words","secretNote":"TOP hidden","region":"US","tierNote":"silver"}), &ranks);
  b.push(&article_def, "a4", &json!({"id":"a4","title":"Python web framework","secretNote":"TOP other","region":"US","tierNote":null}), &ranks);
  let owner_store = OwnerTypeStore::from_base_batches(&article_def, schema.clone(), vec![b.finish(schema.clone()).unwrap()]).unwrap();

  let snap = Snapshot {
    ctx: SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2)),
    request: Arc::new(LoadRequest {
      database: "postgres://unused".into(),
      schema: "public".into(),
      projection: "p-sql-ft".into(),
      release: None,
      definition_digest: None,
      types: vec![article_def.clone()],
      links: vec![],
      ranks,
      process_logs: vec![],
    }),
    kinds: HashMap::from([(
      "Article".into(),
      article_def.columns.iter().map(|c| (c.name.clone(), c.kind)).collect(),
    )]),
    classified: HashSet::new(),
    classified_fields: HashSet::new(),
    process_logs: vec![],
    links: vec![],
    types: HashMap::from([(
      "Article".into(),
      Arc::new(TypeStore {
        def: Arc::new(article_def),
        empty: empty_table(schema.clone()).unwrap(),
        schema,
        owners: HashMap::from([("alice".into(), owner_store)]),
      }),
    )]),
    edges: HashMap::new(),
    applied: HashMap::from([("alice".into(), 1)]),
    storage_identity: None,
    rls_restricted: false,
    lazy_tiering: false,
    loaded_scopes: HashSet::from(["alice".into()]),
    evicted_scopes: HashSet::new(),
    objects: 4,
    edge_count: 0,
    bytes: 2048,
  };

  let article_spec = || vec![SqlObjectTypeSpec {
    name: "Article".into(),
    columns: vec![
      SqlColumnSpec { name: "id".into(), kind: Kind::String, source: None, hidden: false, policy: None },
      SqlColumnSpec { name: "title".into(), kind: Kind::String, source: None, hidden: false, policy: None },
      SqlColumnSpec { name: "secretNote".into(), kind: Kind::String, source: None, hidden: true, policy: None },
      SqlColumnSpec { name: "region".into(), kind: Kind::String, source: None, hidden: false, policy: None },
      SqlColumnSpec {
        name: "tierNote".into(),
        kind: Kind::String,
        source: None,
        hidden: false,
        policy: Some(Predicate::Eq { column: "region".into(), value: json!("US") }),
      },
    ],
    denied: false,
  }];

  let run_sql = |sql: &str| {
    let snap = snap.clone();
    let sql = sql.to_string();
    let specs = article_spec();
    async move {
      execute_sql_query(
        &snap,
        SqlQueryRequest {
          owner: "alice".into(),
          scopes: vec!["alice".into()],
          type_scopes: HashMap::new(),
          sql,
          parameters: HashMap::new(),
          object_types: specs,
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
      .unwrap()
    }
  };

  // 1. ft_match (2-arg default 'all', plus 3-arg 'any' / 'phrase' / 'prefix') & ft_score ranking order
  let r_rank = run_sql(
    r#"SELECT "id", ft_score("title", 'rust engine') AS s
       FROM "Article"
       WHERE ft_match("title", 'rust engine', 'any')
       ORDER BY s DESC, "id" ASC"#,
  ).await;
  let ranked_ids: Vec<&str> = r_rank["rows"].as_array().unwrap().iter().map(|r| r["id"].as_str().unwrap()).collect();
  // a2 ("Rust rust engine": multi-term + higher TF) > a1 ("Rust engine": multi-term) > a3 (single-term + long field)!
  assert_eq!(ranked_ids, vec!["a2", "a1", "a3"]);
  let s2 = r_rank["rows"][0]["s"].as_f64().unwrap();
  let s1 = r_rank["rows"][1]["s"].as_f64().unwrap();
  let s3 = r_rank["rows"][2]["s"].as_f64().unwrap();
  assert!(s2 > s1 && s1 > s3 && s3 > 0.0, "expected strict BM25 ranking s2={s2} > s1={s1} > s3={s3} > 0");

  // 2-arg ft_match requires all tokens ('a1', 'a2' only)
  let r_all = run_sql(r#"SELECT "id" FROM "Article" WHERE ft_match("title", 'rust engine') ORDER BY "id""#).await;
  assert_eq!(r_all["rows"], json!([{ "id": "a1" }, { "id": "a2" }]));

  // 3-arg phrase and prefix modes
  let r_phrase = run_sql(r#"SELECT "id" FROM "Article" WHERE ft_match("title", 'systems programming', 'phrase')"#).await;
  assert_eq!(r_phrase["rows"], json!([{ "id": "a3" }]));
  let r_prefix = run_sql(r#"SELECT "id" FROM "Article" WHERE ft_match("title", 'pyth frame', 'prefix')"#).await;
  assert_eq!(r_prefix["rows"], json!([{ "id": "a4" }]));

  // 2. Hidden column pre-query cell masking: WHERE ft_match("secretNote", 'TOP') -> 0 rows; SELECT returns NULL!
  let r_hidden_where = run_sql(r#"SELECT "id" FROM "Article" WHERE ft_match("secretNote", 'TOP')"#).await;
  assert_eq!(r_hidden_where["rowCount"], json!(0));
  let r_hidden_sel = run_sql(r#"SELECT "id", ft_match("secretNote", 'TOP') AS m, ft_score("secretNote", 'TOP') AS s FROM "Article" WHERE "id" = 'a1'"#).await;
  assert_eq!(r_hidden_sel["rows"], json!([{ "id": "a1", "m": null, "s": null }]));

  // 3. Conditional cell policy masking (`tierNote` masked on EU row a2):
  let r_policy_where = run_sql(r#"SELECT "id" FROM "Article" WHERE ft_match("tierNote", 'classified')"#).await;
  assert_eq!(r_policy_where["rowCount"], json!(0), "masked cell on EU row must never leak through ft_match WHERE");
  let r_policy_sel = run_sql(r#"SELECT "id", ft_match("tierNote", 'briefing') AS m, ft_score("tierNote", 'briefing') AS s FROM "Article" WHERE "id" IN ('a1', 'a2') ORDER BY "id""#).await;
  assert_eq!(r_policy_sel["rows"][0]["id"], json!("a1"));
  assert_eq!(r_policy_sel["rows"][0]["m"], json!(true));
  assert!(r_policy_sel["rows"][0]["s"].as_f64().unwrap() > 0.0);
  assert_eq!(r_policy_sel["rows"][1]["id"], json!("a2"));
  assert_eq!(r_policy_sel["rows"][1]["m"], Value::Null);
  assert_eq!(r_policy_sel["rows"][1]["s"], Value::Null);

  // 4. Scalar NULL propagation (both bare SQL NULL and typed NULL) & empty query semantics
  let r_nulls = run_sql(
    r#"SELECT
         ft_match(NULL, 'foo') AS raw_a,
         ft_match('foo', NULL) AS raw_b,
         ft_score(NULL, 'foo') AS raw_c,
         ft_score('foo', NULL) AS raw_d,
         ft_match(CAST(NULL AS VARCHAR), 'foo') AS a,
         ft_match('foo', CAST(NULL AS VARCHAR)) AS b,
         ft_score(CAST(NULL AS VARCHAR), 'foo') AS c,
         ft_score('foo', CAST(NULL AS VARCHAR)) AS d,
         ft_score('foo', '') AS e,
         ft_match('foo', '') AS f,
         ft_score('foo', 'bar') AS g"#,
  ).await;
  assert_eq!(
    r_nulls["rows"],
    json!([{
      "raw_a": null, "raw_b": null, "raw_c": null, "raw_d": null,
      "a": null, "b": null, "c": null, "d": null,
      "e": 0.0, "f": false, "g": 0.0
    }])
  );
}
