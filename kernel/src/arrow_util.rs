//! Arrow array/batch builders, direct typed extraction (without JSON round-tripping), and hashing/comparison helpers.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::sync::Arc;

use datafusion::arrow::array::{
  Array, ArrayRef, AsArray, BooleanBuilder, Float64Builder, Int64Builder, ListBuilder, RecordBatch, StringBuilder,
};
use datafusion::arrow::datatypes::{
  DataType, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, SchemaRef, UInt16Type, UInt32Type,
  UInt64Type, UInt8Type,
};
use datafusion::datasource::MemTable;
use serde_json::{Map, Number, Value};

pub use eigos_kernel_core::key::{cmp_f64, fnv1a, fnv1a_update, FNV1A_OFFSET_BASIS};

use crate::spatial::encode_geopoint_into;
use crate::types::{internal, partitions, write_ref_key_with_encoded_type, Failure, Kind, TypeDef};

/// Spreads batches over the given number of partitions so scans run in parallel without empty-partition overhead.
pub fn spread(batches: Vec<RecordBatch>, parts: usize) -> Vec<Vec<RecordBatch>> {
  let count = parts.max(1);
  let mut out = vec![Vec::new(); count];
  for (i, batch) in batches.into_iter().enumerate() { out[i % count].push(batch); }
  out
}

/// A table of string columns (single partition).
pub fn strings_table(schema: SchemaRef, columns: Vec<StringBuilder>) -> Result<(Arc<MemTable>, usize), Failure> {
  let arrays = columns.into_iter().map(|mut b| Arc::new(b.finish()) as ArrayRef).collect();
  let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(internal)?;
  let bytes = batch.get_array_memory_size();
  Ok((Arc::new(MemTable::try_new(schema, vec![vec![batch]]).map_err(internal)?), bytes))
}

/// An empty MemTable of a schema.
pub fn empty_table(schema: SchemaRef) -> Result<Arc<MemTable>, Failure> {
  let batch = RecordBatch::new_empty(schema.clone());
  Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]]).map_err(internal)?))
}

/// A table over batches, which may be empty. Uses at most `min(batches.len(), partitions())` partitions.
pub fn table_of(schema: SchemaRef, mut batches: Vec<RecordBatch>) -> Result<Arc<MemTable>, Failure> {
  if batches.is_empty() {
    batches.push(RecordBatch::new_empty(schema.clone()));
    return Ok(Arc::new(MemTable::try_new(schema, vec![batches]).map_err(internal)?));
  }
  let parts = batches.len().min(partitions()).max(1);
  Ok(Arc::new(MemTable::try_new(schema, spread(batches, parts)).map_err(internal)?))
}

/// Columnar builder for one owner's rows of an object type.
enum ValueBuilder {
  String(StringBuilder),
  Integer(Int64Builder),
  Number(Float64Builder),
  Boolean(BooleanBuilder),
  Strings(ListBuilder<StringBuilder>),
  Geopoint(StringBuilder),
}

impl ValueBuilder {
  #[inline]
  fn append_value_opt(&mut self, value: Option<&Value>, geo_buf: &mut String) -> usize {
    match self {
      ValueBuilder::String(b) => {
        let s = value.and_then(Value::as_str);
        b.append_option(s);
        4usize.saturating_add(s.map_or(0, str::len))
      }
      ValueBuilder::Integer(b) => {
        b.append_option(value.and_then(Value::as_i64));
        8
      }
      ValueBuilder::Number(b) => {
        b.append_option(value.and_then(Value::as_f64));
        8
      }
      ValueBuilder::Boolean(b) => {
        b.append_option(value.and_then(Value::as_bool));
        1
      }
      ValueBuilder::Strings(b) => {
        let mut bytes = 4usize;
        match value.and_then(Value::as_array) {
          Some(items) => {
            for item in items {
              let s = item.as_str();
              bytes = bytes.saturating_add(4).saturating_add(s.map_or(0, str::len));
              b.values().append_option(s);
            }
            b.append(true);
          }
          None => b.append(false),
        }
        bytes
      }
      ValueBuilder::Geopoint(b) => {
        if let Some(v) = value
          && encode_geopoint_into(v, geo_buf)
        {
          b.append_value(geo_buf.as_str());
          4usize.saturating_add(geo_buf.len())
        } else {
          b.append_null();
          4
        }
      }
    }
  }
}

/// Pre-sorted dispatch entry for single-pass sorted-merge over `serde_json::Map` (`BTreeMap`).
struct SortedTarget {
  name: String,
  col_idx: Option<usize>,
  is_classification: bool,
  classified_idx: Option<usize>,
}

/// Conservative lower-bound overhead (bytes) for an active per-owner builder before flushing to a RecordBatch.
/// Strictly smaller than Arrow's minimum 64-byte-aligned 2-column batch allocation (256 bytes), while
/// ensuring many small owners still count toward `EIGOS_KERNEL_MAX_BYTES` during streaming loads.
pub const BUILDER_BASE_OVERHEAD: usize = 128;

pub struct ObjectBuilder {
  id: StringBuilder,
  key: StringBuilder,
  values: Vec<ValueBuilder>,
  label: Option<(Int64Builder, ListBuilder<StringBuilder>)>,
  present_classified: Option<ListBuilder<StringBuilder>>,
  revision: Int64Builder,
  raw_json: StringBuilder,
  /// Pre-encoded JSON string for `def.name` (computed once per builder, not per row).
  encoded_type: String,
  /// Reusable scratch buffer for `ref_key` formatting.
  key_buf: String,
  /// Reusable scratch buffer for `"CRS|lat|lng"` geopoint formatting.
  geo_buf: String,
  /// Lexicographically sorted field targets for single-pass merge with `serde_json::Map`.
  sorted_targets: Vec<SortedTarget>,
  /// Reusable presence bitmap aligned with `def.classified_fields`.
  present_flags: Vec<bool>,
  pub len: usize,
  pub estimated_bytes: usize,
}

impl ObjectBuilder {
  pub fn new(def: &TypeDef) -> Self {
    let values = def.columns.iter().map(|c| match c.kind {
      Kind::String => ValueBuilder::String(StringBuilder::new()),
      Kind::Integer => ValueBuilder::Integer(Int64Builder::new()),
      Kind::Number => ValueBuilder::Number(Float64Builder::new()),
      Kind::Boolean => ValueBuilder::Boolean(BooleanBuilder::new()),
      Kind::Strings => ValueBuilder::Strings(ListBuilder::new(StringBuilder::new())),
      Kind::Geopoint => ValueBuilder::Geopoint(StringBuilder::new()),
    }).collect();

    let mut targets_map: BTreeMap<String, SortedTarget> = BTreeMap::new();
    for (idx, c) in def.columns.iter().enumerate() {
      targets_map
        .entry(c.name.clone())
        .or_insert_with(|| SortedTarget {
          name: c.name.clone(),
          col_idx: None,
          is_classification: false,
          classified_idx: None,
        })
        .col_idx = Some(idx);
    }
    if let Some(name) = &def.classification {
      targets_map
        .entry(name.clone())
        .or_insert_with(|| SortedTarget {
          name: name.clone(),
          col_idx: None,
          is_classification: false,
          classified_idx: None,
        })
        .is_classification = true;
    }
    for (idx, field) in def.classified_fields.iter().enumerate() {
      targets_map
        .entry(field.clone())
        .or_insert_with(|| SortedTarget {
          name: field.clone(),
          col_idx: None,
          is_classification: false,
          classified_idx: None,
        })
        .classified_idx = Some(idx);
    }
    let sorted_targets: Vec<SortedTarget> = targets_map.into_values().collect();
    let encoded_type = serde_json::to_string(&def.name).unwrap();

    Self {
      id: StringBuilder::new(),
      key: StringBuilder::new(),
      values,
      label: def.classification.is_some().then(|| (Int64Builder::new(), ListBuilder::new(StringBuilder::new()))),
      present_classified: (!def.classified_fields.is_empty()).then(|| ListBuilder::new(StringBuilder::new())),
      revision: Int64Builder::new(),
      raw_json: StringBuilder::new(),
      encoded_type,
      key_buf: String::with_capacity(64),
      geo_buf: String::with_capacity(48),
      sorted_targets,
      present_flags: vec![false; def.classified_fields.len()],
      len: 0,
      estimated_bytes: 0,
    }
  }

  /// Appends one row (defaulting revision=1 and serializing `properties` for `__raw_json`).
  #[allow(dead_code)]
  pub fn push(&mut self, def: &TypeDef, id: &str, properties: &Value, ranks: &HashMap<String, i64>) -> usize {
    self.push_with_raw(def, id, 1, properties, None, ranks)
  }

  /// Appends one row with explicit `revision` and optional pre-serialized `raw_json`, returning incremental Arrow bytes.
  pub fn push_with_raw(
    &mut self,
    def: &TypeDef,
    id: &str,
    revision: i64,
    properties: &Value,
    raw_json: Option<&str>,
    ranks: &HashMap<String, i64>,
  ) -> usize {
    write_ref_key_with_encoded_type(&mut self.key_buf, id, &self.encoded_type);
    let mut row_bytes = 8usize.saturating_add(id.len()).saturating_add(self.key_buf.len());
    self.id.append_value(id);
    self.key.append_value(self.key_buf.as_str());

    let mut label_val: Option<&Value> = None;
    if !self.present_flags.is_empty() {
      self.present_flags.fill(false);
    }

    if let Some(obj) = properties.as_object() {
      // Single linear sorted-merge over `serde_json::Map` (BTreeMap) and `sorted_targets`,
      // avoiding repeated O(log M) tree traversals per column.
      let mut obj_iter = obj.iter().peekable();
      for target in &self.sorted_targets {
        let mut matched: Option<&Value> = None;
        while let Some(&(k, v)) = obj_iter.peek() {
          match k.as_str().cmp(target.name.as_str()) {
            std::cmp::Ordering::Less => {
              obj_iter.next();
            }
            std::cmp::Ordering::Equal => {
              matched = Some(v);
              obj_iter.next();
              break;
            }
            std::cmp::Ordering::Greater => break,
          }
        }
        if let Some(col_idx) = target.col_idx {
          row_bytes = row_bytes.saturating_add(self.values[col_idx].append_value_opt(matched, &mut self.geo_buf));
        }
        if target.is_classification {
          label_val = matched.filter(|v| !v.is_null());
        }
        if let Some(cf_idx) = target.classified_idx
          && matched.is_some_and(|v| !v.is_null())
        {
          self.present_flags[cf_idx] = true;
        }
      }
    } else {
      for builder in &mut self.values {
        row_bytes = row_bytes.saturating_add(builder.append_value_opt(None, &mut self.geo_buf));
      }
    }

    if let Some((rank, compartments)) = self.label.as_mut() {
      // A row classification is `{sensitivity, compartments}`; a missing one adds nothing to the observed label.
      row_bytes = row_bytes.saturating_add(12);
      match label_val {
        Some(l) => {
          let mut sens_str: Option<&str> = None;
          let mut comps_arr: Option<&Vec<Value>> = None;
          if let Some(lobj) = l.as_object() {
            for (k, v) in lobj {
              match k.as_str() {
                "sensitivity" => sens_str = v.as_str(),
                "compartments" => comps_arr = v.as_array(),
                _ => {}
              }
            }
          }
          rank.append_option(sens_str.and_then(|s| ranks.get(s).copied()));
          if let Some(items) = comps_arr {
            for tag in items.iter().filter_map(Value::as_str) {
              row_bytes = row_bytes.saturating_add(4).saturating_add(tag.len());
              compartments.values().append_value(tag);
            }
          }
          compartments.append(true);
        }
        None => {
          rank.append_null();
          compartments.append(false);
        }
      }
    }
    if let Some(pc) = self.present_classified.as_mut() {
      row_bytes = row_bytes.saturating_add(4);
      for (idx, field) in def.classified_fields.iter().enumerate() {
        if self.present_flags[idx] {
          row_bytes = row_bytes.saturating_add(4).saturating_add(field.len());
          pc.values().append_value(field);
        }
      }
      pc.append(true);
    }
    self.revision.append_value(revision);
    let owned_raw;
    let raw_str = match raw_json {
      Some(s) => s,
      None => {
        owned_raw = serde_json::to_string(properties).unwrap_or_else(|_| "{}".to_string());
        owned_raw.as_str()
      }
    };
    self.raw_json.append_value(raw_str);
    row_bytes = row_bytes.saturating_add(12).saturating_add(raw_str.len());
    self.len += 1;
    self.estimated_bytes = self.estimated_bytes.saturating_add(row_bytes);
    row_bytes
  }

  pub fn finish(mut self, schema: SchemaRef) -> Result<RecordBatch, Failure> {
    let mut arrays: Vec<ArrayRef> = vec![Arc::new(self.id.finish()), Arc::new(self.key.finish())];
    for builder in self.values.iter_mut() {
      arrays.push(match builder {
        ValueBuilder::String(b) => Arc::new(b.finish()),
        ValueBuilder::Integer(b) => Arc::new(b.finish()),
        ValueBuilder::Number(b) => Arc::new(b.finish()),
        ValueBuilder::Boolean(b) => Arc::new(b.finish()),
        ValueBuilder::Strings(b) => Arc::new(b.finish()),
        ValueBuilder::Geopoint(b) => Arc::new(b.finish()),
      });
    }
    if let Some((rank, compartments)) = self.label.as_mut() {
      arrays.push(Arc::new(rank.finish()));
      arrays.push(Arc::new(compartments.finish()));
    }
    if let Some(pc) = self.present_classified.as_mut() {
      arrays.push(Arc::new(pc.finish()));
    }
    arrays.push(Arc::new(self.revision.finish()));
    arrays.push(Arc::new(self.raw_json.finish()));
    RecordBatch::try_new(schema, arrays).map_err(internal)
  }
}

/// Reads an optional `&str` from any Arrow string array (`Utf8`, `LargeUtf8`, `Utf8View`).
#[inline]
pub fn str_at(array: &dyn Array, row: usize) -> Result<Option<&str>, Failure> {
  if array.is_null(row) { return Ok(None); }
  match array.data_type() {
    DataType::Utf8 => Ok(Some(array.as_string::<i32>().value(row))),
    DataType::LargeUtf8 => Ok(Some(array.as_string::<i64>().value(row))),
    DataType::Utf8View => Ok(Some(array.as_string_view().value(row))),
    other => Err(internal(format!("Expected string array, got {other:?}"))),
  }
}

/// Reads a required `&str` from any Arrow string array (`Utf8`, `LargeUtf8`, `Utf8View`).
#[inline]
pub fn req_str_at(array: &dyn Array, row: usize) -> Result<&str, Failure> {
  str_at(array, row)?.ok_or_else(|| internal("Unexpected null in non-null string column"))
}

/// Reads an optional `i64` from any Arrow signed integer array.
#[inline]
pub fn i64_at(array: &dyn Array, row: usize) -> Result<Option<i64>, Failure> {
  if array.is_null(row) { return Ok(None); }
  match array.data_type() {
    DataType::Int64 => Ok(Some(array.as_primitive::<Int64Type>().value(row))),
    DataType::Int32 => Ok(Some(array.as_primitive::<Int32Type>().value(row) as i64)),
    DataType::Int16 => Ok(Some(array.as_primitive::<Int16Type>().value(row) as i64)),
    DataType::Int8 => Ok(Some(array.as_primitive::<Int8Type>().value(row) as i64)),
    DataType::UInt64 => Ok(Some(array.as_primitive::<UInt64Type>().value(row) as i64)),
    DataType::UInt32 => Ok(Some(array.as_primitive::<UInt32Type>().value(row) as i64)),
    other => Err(internal(format!("Expected integer array, got {other:?}"))),
  }
}

/// Reads an optional `f64` from an Arrow float or integer array.
#[inline]
pub fn f64_at(array: &dyn Array, row: usize) -> Result<Option<f64>, Failure> {
  if array.is_null(row) { return Ok(None); }
  match array.data_type() {
    DataType::Float64 => Ok(Some(array.as_primitive::<Float64Type>().value(row))),
    DataType::Float32 => Ok(Some(array.as_primitive::<Float32Type>().value(row) as f64)),
    DataType::Int64 => Ok(Some(array.as_primitive::<Int64Type>().value(row) as f64)),
    DataType::Int32 => Ok(Some(array.as_primitive::<Int32Type>().value(row) as f64)),
    other => Err(internal(format!("Expected numeric array, got {other:?}"))),
  }
}

/// Reads an optional `bool` from a `BooleanArray`.
#[inline]
pub fn bool_at(array: &dyn Array, row: usize) -> Result<Option<bool>, Failure> {
  if array.is_null(row) { return Ok(None); }
  match array.data_type() {
    DataType::Boolean => Ok(Some(array.as_boolean().value(row))),
    other => Err(internal(format!("Expected boolean array, got {other:?}"))),
  }
}

/// Collects all non-null strings from a `List<Utf8>` / `LargeList<Utf8>` cell into `out`.
pub fn collect_string_list_cell(array: &dyn Array, row: usize, out: &mut BTreeSet<String>) -> Result<(), Failure> {
  if array.is_null(row) { return Ok(()); }
  match array.data_type() {
    DataType::List(_) => {
      let list = array.as_list::<i32>();
      let offsets = list.value_offsets();
      let start = offsets[row] as usize;
      let end = offsets[row + 1] as usize;
      let values = list.values().as_ref();
      for i in start..end {
        if let Some(s) = str_at(values, i)? && !out.contains(s) {
          out.insert(s.to_owned());
        }
      }
      Ok(())
    }
    DataType::LargeList(_) => {
      let list = array.as_list::<i64>();
      let offsets = list.value_offsets();
      let start = offsets[row] as usize;
      let end = offsets[row + 1] as usize;
      let values = list.values().as_ref();
      for i in start..end {
        if let Some(s) = str_at(values, i)? && !out.contains(s) {
          out.insert(s.to_owned());
        }
      }
      Ok(())
    }
    other => Err(internal(format!("Expected string list array, got {other:?}"))),
  }
}

/// Collects all non-null strings across every row of a `List<Utf8>` / `LargeList<Utf8>` array into `out`
/// directly via value offsets without allocating per-row `ArrayRef` slices.
pub fn collect_string_list_column(array: &dyn Array, out: &mut BTreeSet<String>) -> Result<(), Failure> {
  match array.data_type() {
    DataType::List(_) => {
      let list = array.as_list::<i32>();
      let offsets = list.value_offsets();
      let values = list.values().as_ref();
      if let DataType::Utf8 = values.data_type() {
        let strs = values.as_string::<i32>();
        for row in 0..list.len() {
          if list.is_null(row) { continue; }
          let start = offsets[row] as usize;
          let end = offsets[row + 1] as usize;
          for i in start..end {
            if !strs.is_null(i) {
              let s = strs.value(i);
              if !out.contains(s) { out.insert(s.to_owned()); }
            }
          }
        }
        return Ok(());
      }
      for row in 0..list.len() {
        if list.is_null(row) { continue; }
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        for i in start..end {
          if let Some(s) = str_at(values, i)? && !out.contains(s) {
            out.insert(s.to_owned());
          }
        }
      }
      Ok(())
    }
    DataType::LargeList(_) => {
      let list = array.as_list::<i64>();
      let offsets = list.value_offsets();
      let values = list.values().as_ref();
      for row in 0..list.len() {
        if list.is_null(row) { continue; }
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        for i in start..end {
          if let Some(s) = str_at(values, i)? && !out.contains(s) {
            out.insert(s.to_owned());
          }
        }
      }
      Ok(())
    }
    other => Err(internal(format!("Expected string list array, got {other:?}"))),
  }
}

/// Fast stack decimal formatting for `i64`, writing directly into a streaming FNV-1a hash.
#[inline]
pub fn fnv1a_update_i64(hash: &mut u64, v: i64) {
  let mut buf = [0u8; 24];
  let mut pos = buf.len();
  let neg = v < 0;
  let mut mag = v.unsigned_abs();
  if mag == 0 {
    pos -= 1;
    buf[pos] = b'0';
  } else {
    while mag > 0 {
      pos -= 1;
      buf[pos] = b'0' + (mag % 10) as u8;
      mag /= 10;
    }
  }
  if neg {
    pos -= 1;
    buf[pos] = b'-';
  }
  fnv1a_update(hash, &buf[pos..]);
}

/// Streams a deterministic representation of an order-key cell directly into an FNV-1a hash,
/// byte-identical to hashing `append_order_digest`.
#[inline]
pub fn fnv1a_update_order_cell(
  hash: &mut u64,
  scratch: &mut String,
  array: &dyn Array,
  row: usize,
  kind: Kind,
) -> Result<(), Failure> {
  if array.is_null(row) {
    fnv1a_update(hash, &[1u8]);
    return Ok(());
  }
  match kind {
    Kind::String => {
      if let Some(s) = str_at(array, row)? { fnv1a_update(hash, s.as_bytes()); }
    }
    Kind::Integer => {
      if let Some(v) = i64_at(array, row)? { fnv1a_update_i64(hash, v); }
    }
    Kind::Number => {
      if let Some(v) = f64_at(array, row)? {
        let v = if v == 0.0 { 0.0 } else { v };
        scratch.clear();
        let _ = write!(scratch, "{v}");
        fnv1a_update(hash, scratch.as_bytes());
      }
    }
    Kind::Boolean => {
      if let Some(b) = bool_at(array, row)? {
        fnv1a_update(hash, if b { b"true" } else { b"false" });
      }
    }
    Kind::Strings => return Err(internal("Cannot digest string list as order key")),
    Kind::Geopoint => return Err(internal("Cannot digest geopoint as order key")),
  }
  Ok(())
}

/// Appends a deterministic string representation of an order-key cell to `buf` for membership digesting.
#[allow(dead_code)]
pub fn append_order_digest(buf: &mut String, array: &dyn Array, row: usize, kind: Kind) -> Result<(), Failure> {
  if array.is_null(row) {
    buf.push('\u{1}');
    return Ok(());
  }
  match kind {
    Kind::String => {
      if let Some(s) = str_at(array, row)? { buf.push_str(s); }
    }
    Kind::Integer => {
      if let Some(v) = i64_at(array, row)? { let _ = write!(buf, "{v}"); }
    }
    Kind::Number => {
      if let Some(v) = f64_at(array, row)? {
        let v = if v == 0.0 { 0.0 } else { v };
        let _ = write!(buf, "{v}");
      }
    }
    Kind::Boolean => {
      if let Some(b) = bool_at(array, row)? { buf.push_str(if b { "true" } else { "false" }); }
    }
    Kind::Strings => return Err(internal("Cannot digest string list as order key")),
    Kind::Geopoint => return Err(internal("Cannot digest geopoint as order key")),
  }
  Ok(())
}

/// Directly converts a single Arrow cell at `row` into a `serde_json::Value` without JSON text round-tripping.
pub fn array_value_to_json(array: &dyn Array, row: usize) -> Result<Value, Failure> {
  if array.is_null(row) { return Ok(Value::Null); }
  match array.data_type() {
    DataType::Null => Ok(Value::Null),
    DataType::Boolean => Ok(Value::Bool(array.as_boolean().value(row))),
    DataType::Int8 => Ok(Value::Number(Number::from(array.as_primitive::<Int8Type>().value(row)))),
    DataType::Int16 => Ok(Value::Number(Number::from(array.as_primitive::<Int16Type>().value(row)))),
    DataType::Int32 => Ok(Value::Number(Number::from(array.as_primitive::<Int32Type>().value(row)))),
    DataType::Int64 => Ok(Value::Number(Number::from(array.as_primitive::<Int64Type>().value(row)))),
    DataType::UInt8 => Ok(Value::Number(Number::from(array.as_primitive::<UInt8Type>().value(row)))),
    DataType::UInt16 => Ok(Value::Number(Number::from(array.as_primitive::<UInt16Type>().value(row)))),
    DataType::UInt32 => Ok(Value::Number(Number::from(array.as_primitive::<UInt32Type>().value(row)))),
    DataType::UInt64 => Ok(Value::Number(Number::from(array.as_primitive::<UInt64Type>().value(row)))),
    DataType::Float32 => {
      let v = array.as_primitive::<Float32Type>().value(row) as f64;
      let v = if v == 0.0 { 0.0 } else { v };
      Ok(Number::from_f64(v).map(Value::Number).unwrap_or(Value::Null))
    }
    DataType::Float64 => {
      let v = array.as_primitive::<Float64Type>().value(row);
      let v = if v == 0.0 { 0.0 } else { v };
      Ok(Number::from_f64(v).map(Value::Number).unwrap_or(Value::Null))
    }
    DataType::Utf8 => Ok(Value::String(array.as_string::<i32>().value(row).to_owned())),
    DataType::LargeUtf8 => Ok(Value::String(array.as_string::<i64>().value(row).to_owned())),
    DataType::Utf8View => Ok(Value::String(array.as_string_view().value(row).to_owned())),
    DataType::List(_) => {
      let values = array.as_list::<i32>().value(row);
      let mut items = Vec::with_capacity(values.len());
      for i in 0..values.len() { items.push(array_value_to_json(values.as_ref(), i)?); }
      Ok(Value::Array(items))
    }
    DataType::LargeList(_) => {
      let values = array.as_list::<i64>().value(row);
      let mut items = Vec::with_capacity(values.len());
      for i in 0..values.len() { items.push(array_value_to_json(values.as_ref(), i)?); }
      Ok(Value::Array(items))
    }
    other => Err(internal(format!("Unsupported Arrow data type for JSON conversion: {other:?}"))),
  }
}

/// Converts Arrow `RecordBatch` slices directly into JSON object rows without `ArrayWriter` + `serde_json::from_slice`.
#[allow(dead_code)]
pub fn batches_to_json_rows(batches: &[RecordBatch]) -> Result<Vec<Value>, Failure> {
  let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
  let mut out = Vec::with_capacity(total_rows);
  for batch in batches {
    let schema = batch.schema();
    let fields = schema.fields();
    let cols = batch.columns();
    for row in 0..batch.num_rows() {
      let mut map = Map::with_capacity(fields.len());
      for (field, col) in fields.iter().zip(cols.iter()) {
        map.insert(field.name().clone(), array_value_to_json(col.as_ref(), row)?);
      }
      out.push(Value::Object(map));
    }
  }
  Ok(out)
}
