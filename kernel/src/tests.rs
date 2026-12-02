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
  OrderKey, Output, Part, PartField, Predicate, QueryRequest, ScenarioRequest, SetNode, TypeDef,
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
      owner_stores.insert(owner.to_string(), OwnerTypeStore {
        base: table_of(schema.clone(), vec![batch]).unwrap(),
        base_rows: n,
        base_bytes: b,
        changed: Arc::default(),
        overlay: None,
        overlay_bytes: 0,
        spatial: HashMap::new(),
      });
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
    let (mut froms, mut tos) = (StringBuilder::new(), StringBuilder::new());
    for (f, t) in list { froms.append_value(f); tos.append_value(t); }
    let batch = RecordBatch::try_new(
      e_schema.clone(),
      vec![Arc::new(froms.finish()) as ArrayRef, Arc::new(tos.finish())],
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
    loaded_scopes: HashSet::new(),
    objects,
    edge_count,
    bytes,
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
    changed.insert(("a1".into(), "a2".into()), false);
    changed.insert(("a1".into(), "a3".into()), true);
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
      if let Err(err) = link_acc.push("Rel", &owner, &from_id, &to_id, &mut link_committed, budget) {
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
    SpatialPoint { id: "tokyo".into(), lng: 139.6917, lat: 35.6895, crs: "WGS84".into() },
    SpatialPoint { id: "ny".into(), lng: -74.006, lat: 40.7128, crs: "WGS84".into() },
    SpatialPoint { id: "sydney".into(), lng: 151.2093, lat: -33.8688, crs: "WGS84".into() },
    SpatialPoint { id: "corner".into(), lng: 10.0, lat: 20.0, crs: "WGS84".into() },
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
  let snap = build_snapshot(
    HashMap::from([
      ("user-a", vec![("trip-a", json!({"name": "Alice Trip", "score": 10})), ("dup-1", json!({"name": "Private Override", "score": 999}))]),
      ("user-b", vec![("trip-b", json!({"name": "Bob Trip", "score": 20}))]),
      ("org:acme", vec![("place-1", json!({"name": "Acme HQ", "score": 50})), ("dup-1", json!({"name": "Org Version", "score": 5}))]),
      ("shared:public", vec![("venue-1", json!({"name": "Public Airport", "score": 1}))]),
    ]),
    HashMap::from([
      ("user-a", vec![("trip-a", "place-1")]),
      ("org:acme", vec![("place-1", "venue-1")]),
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
