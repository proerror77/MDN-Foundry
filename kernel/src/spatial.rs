//! P4B: Pure-Rust Spatial Engine (STR R-tree + Haversine + GeoJSON Polygon) for DataFusion Query Kernel.
//!
//! Zero external crate dependencies, bit-for-bit parity with `packages/ontology/geospatial.ts`.
//! Strictly enforces explicit CRS (`WGS84` | `GCJ-02`): cross-CRS comparisons return an error
//! rather than silently computing wrong distances or containment.

use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::DataFusionError;
use datafusion::logical_expr::{create_udf, ColumnarValue, ScalarUDF, Volatility};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const EARTH_RADIUS_METERS: f64 = 6_371_008.8;

#[derive(Deserialize, Serialize, Clone, Debug)]
#[serde(tag = "type")]
pub enum GeoPolygon {
  Polygon { coordinates: Vec<Vec<[f64; 2]>> },
  MultiPolygon { coordinates: Vec<Vec<Vec<[f64; 2]>>> },
}

#[derive(Clone, Debug)]
pub struct SpatialPoint {
  pub id: String,
  pub lat: f64,
  pub lng: f64,
  pub crs: String,
}

#[derive(Clone, Copy, Debug)]
struct Rect {
  min_lat: f64,
  min_lng: f64,
  max_lat: f64,
  max_lng: f64,
}

impl Rect {
  fn empty() -> Self {
    Self {
      min_lat: f64::INFINITY,
      min_lng: f64::INFINITY,
      max_lat: f64::NEG_INFINITY,
      max_lng: f64::NEG_INFINITY,
    }
  }
  fn include_point(&mut self, lat: f64, lng: f64) {
    if lat < self.min_lat { self.min_lat = lat; }
    if lat > self.max_lat { self.max_lat = lat; }
    if lng < self.min_lng { self.min_lng = lng; }
    if lng > self.max_lng { self.max_lng = lng; }
  }
  fn include_rect(&mut self, other: &Rect) {
    if other.min_lat < self.min_lat { self.min_lat = other.min_lat; }
    if other.max_lat > self.max_lat { self.max_lat = other.max_lat; }
    if other.min_lng < self.min_lng { self.min_lng = other.min_lng; }
    if other.max_lng > self.max_lng { self.max_lng = other.max_lng; }
  }
  fn intersects(&self, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64) -> bool {
    if self.max_lat < min_lat || self.min_lat > max_lat { return false; }
    if min_lng <= max_lng {
      !(self.max_lng < min_lng || self.min_lng > max_lng)
    } else {
      // Antimeridian crossing query box: [min_lng, 180] U [-180, max_lng]
      self.max_lng >= min_lng || self.min_lng <= max_lng
    }
  }
}

enum RNode {
  Leaf { bbox: Rect, items: Vec<SpatialPoint> },
  Branch { bbox: Rect, children: Vec<RNode> },
}

impl RNode {
  fn bbox(&self) -> Rect {
    match self {
      RNode::Leaf { bbox, .. } | RNode::Branch { bbox, .. } => *bbox,
    }
  }
  fn query_bbox(&self, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64, out: &mut Vec<String>) {
    if !self.bbox().intersects(min_lat, min_lng, max_lat, max_lng) { return; }
    match self {
      RNode::Leaf { items, .. } => {
        for p in items {
          let lng_ok = if min_lng <= max_lng {
            p.lng >= min_lng && p.lng <= max_lng
          } else {
            p.lng >= min_lng || p.lng <= max_lng
          };
          if p.lat >= min_lat && p.lat <= max_lat && lng_ok {
            out.push(p.id.clone());
          }
        }
      }
      RNode::Branch { children, .. } => {
        for child in children {
          child.query_bbox(min_lat, min_lng, max_lat, max_lng, out);
        }
      }
    }
  }
}

const NODE_CAPACITY: usize = 16;

/// Sort-Tile-Recursive (STR) pure-Rust R-tree spatial index.
pub struct SpatialTree {
  root: Option<RNode>,
  /// Distinct CRS values observed in this owner's column; allows O(1) cross-CRS safety check.
  crs_values: Vec<String>,
}

impl SpatialTree {
  pub fn build(mut points: Vec<SpatialPoint>) -> Self {
    let mut crs_values: Vec<String> = Vec::new();
    for p in &points {
      if !crs_values.iter().any(|c| c == &p.crs) {
        crs_values.push(p.crs.clone());
      }
    }
    if points.is_empty() {
      return Self { root: None, crs_values };
    }
    let leaf_count = points.len().div_ceil(NODE_CAPACITY);
    let slices = (leaf_count as f64).sqrt().ceil() as usize;
    let slice_size = (slices * NODE_CAPACITY).max(NODE_CAPACITY);
    points.sort_by(|a, b| a.lat.total_cmp(&b.lat));
    let mut nodes: Vec<RNode> = Vec::with_capacity(leaf_count);
    for chunk in points.chunks_mut(slice_size) {
      chunk.sort_by(|a, b| a.lng.total_cmp(&b.lng));
      for leaf_items in chunk.chunks(NODE_CAPACITY) {
        let mut bbox = Rect::empty();
        for p in leaf_items { bbox.include_point(p.lat, p.lng); }
        nodes.push(RNode::Leaf { bbox, items: leaf_items.to_vec() });
      }
    }
    while nodes.len() > 1 {
      let mut next = Vec::with_capacity(nodes.len().div_ceil(NODE_CAPACITY));
      let mut iter = nodes.into_iter();
      loop {
        let mut group = Vec::with_capacity(NODE_CAPACITY);
        for _ in 0..NODE_CAPACITY {
          match iter.next() {
            Some(n) => group.push(n),
            None => break,
          }
        }
        if group.is_empty() { break; }
        let mut bbox = Rect::empty();
        for child in &group { bbox.include_rect(&child.bbox()); }
        next.push(RNode::Branch { bbox, children: group });
      }
      nodes = next;
    }
    Self { root: nodes.into_iter().next(), crs_values }
  }

  /// True only if every indexed point in this owner/column matches `expected_crs`.
  pub fn all_match_crs(&self, expected_crs: &str) -> bool {
    self.crs_values.iter().all(|c| c == expected_crs)
  }

  pub fn candidate_ids_bbox(&self, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(root) = &self.root {
      root.query_bbox(min_lat, min_lng, max_lat, max_lng, &mut out);
    }
    out
  }

  pub fn candidate_ids_distance(&self, lat: f64, lng: f64, meters: f64) -> Vec<String> {
    let angular = meters / EARTH_RADIUS_METERS;
    let delta_lat = angular.to_degrees() + 1e-6;
    let min_lat = (lat - delta_lat).max(-90.0);
    let max_lat = (lat + delta_lat).min(90.0);
    let cos_lat = lat.to_radians().cos().abs();
    // For angular radii >= pi/2 (~10,007 km), near the poles, or when sin(angular) >= cos(lat),
    // the bounding circle spans all longitudes [-180, 180].
    let (min_lng, max_lng) = if angular >= std::f64::consts::FRAC_PI_2
      || min_lat <= -89.9
      || max_lat >= 89.9
      || cos_lat < 1e-6
      || angular.sin() >= cos_lat
    {
      (-180.0, 180.0)
    } else {
      let ratio = (angular.sin() / cos_lat).clamp(-1.0, 1.0);
      let delta_lng = ratio.asin().to_degrees() + 1e-6;
      if delta_lng >= 180.0 {
        (-180.0, 180.0)
      } else {
        let mut lo = lng - delta_lng;
        let mut hi = lng + delta_lng;
        if lo < -180.0 { lo += 360.0; }
        if hi > 180.0 { hi -= 360.0; }
        (lo, hi)
      }
    };
    self.candidate_ids_bbox(min_lat, min_lng, max_lat, max_lng)
  }

  pub fn candidate_ids_polygon(&self, polygon: &GeoPolygon) -> Vec<String> {
    let mut rect = Rect::empty();
    match polygon {
      GeoPolygon::Polygon { coordinates } => {
        if let Some(ext) = coordinates.first() {
          for &[lng, lat] in ext { rect.include_point(lat, lng); }
        }
      }
      GeoPolygon::MultiPolygon { coordinates } => {
        for poly in coordinates {
          if let Some(ext) = poly.first() {
            for &[lng, lat] in ext { rect.include_point(lat, lng); }
          }
        }
      }
    }
    if rect.min_lat > rect.max_lat { return Vec::new(); }
    // Pad by 1e-11 (> point_on_segment's 1e-12 eps) so boundary points are never pruned by R-tree.
    let pad = 1e-11;
    self.candidate_ids_bbox(
      (rect.min_lat - pad).max(-90.0),
      (rect.min_lng - pad).max(-180.0),
      (rect.max_lat + pad).min(90.0),
      (rect.max_lng + pad).min(180.0),
    )
  }
}

pub fn encode_geopoint(value: &Value) -> Option<String> {
  let obj = value.as_object()?;
  let lat = obj.get("lat")?.as_f64()?;
  let lng = obj.get("lng")?.as_f64()?;
  let crs = obj.get("crs")?.as_str()?;
  if !lat.is_finite() || !lng.is_finite() { return None; }
  Some(format!("{crs}|{lat}|{lng}"))
}

pub fn decode_geopoint(raw: &str) -> Option<(&str, f64, f64)> {
  let mut parts = raw.split('|');
  let crs = parts.next()?;
  let lat: f64 = parts.next()?.parse().ok()?;
  let lng: f64 = parts.next()?.parse().ok()?;
  if parts.next().is_some() || !lat.is_finite() || !lng.is_finite() { return None; }
  Some((crs, lat, lng))
}

pub fn haversine_meters(lat1: f64, lng1: f64, lat2: f64, lng2: f64) -> f64 {
  let d_lat = (lat2 - lat1).to_radians();
  let d_lng = (lng2 - lng1).to_radians();
  let r_lat1 = lat1.to_radians();
  let r_lat2 = lat2.to_radians();
  let sin_lat = (d_lat / 2.0).sin();
  let sin_lng = (d_lng / 2.0).sin();
  let a = sin_lat * sin_lat + r_lat1.cos() * r_lat2.cos() * sin_lng * sin_lng;
  2.0 * EARTH_RADIUS_METERS * a.max(0.0).sqrt().min(1.0).asin()
}

fn point_on_segment(px: f64, py: f64, ax: f64, ay: f64, bx: f64, by: f64) -> bool {
  let eps = 1e-12;
  let cross = (py - ay) * (bx - ax) - (px - ax) * (by - ay);
  if cross.abs() > eps { return false; }
  px >= ax.min(bx) - eps && px <= ax.max(bx) + eps && py >= ay.min(by) - eps && py <= ay.max(by) + eps
}

fn point_in_ring(lng: f64, lat: f64, ring: &[[f64; 2]]) -> bool {
  let mut inside = false;
  let n = ring.len();
  if n < 3 { return false; }
  let mut j = n - 1;
  for i in 0..n {
    let [xi, yi] = ring[i];
    let [xj, yj] = ring[j];
    if point_on_segment(lng, lat, xi, yi, xj, yj) { return true; }
    let intersects = (yi > lat) != (yj > lat) && lng < ((xj - xi) * (lat - yi)) / (yj - yi) + xi;
    if intersects { inside = !inside; }
    j = i;
  }
  inside
}

fn point_in_single_polygon(lng: f64, lat: f64, rings: &[Vec<[f64; 2]>]) -> bool {
  let Some(exterior) = rings.first() else { return false };
  if !point_in_ring(lng, lat, exterior) { return false; }
  for hole in rings.iter().skip(1) {
    if point_in_ring(lng, lat, hole) { return false; }
  }
  true
}

#[allow(clippy::too_many_arguments)]
pub fn check_bbox(crs: &str, lat: f64, lng: f64, q_crs: &str, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64) -> Result<bool, String> {
  if crs != q_crs { return Err(format!("CROSS_CRS: stored {crs} vs query {q_crs}")); }
  if lat < min_lat || lat > max_lat { return Ok(false); }
  if min_lng <= max_lng { Ok(lng >= min_lng && lng <= max_lng) } else { Ok(lng >= min_lng || lng <= max_lng) }
}

pub fn check_distance(crs: &str, lat: f64, lng: f64, q_crs: &str, q_lat: f64, q_lng: f64, meters: f64) -> Result<bool, String> {
  if crs != q_crs { return Err(format!("CROSS_CRS: stored {crs} vs query {q_crs}")); }
  Ok(haversine_meters(lat, lng, q_lat, q_lng) <= meters)
}

pub fn check_polygon(crs: &str, lat: f64, lng: f64, q_crs: &str, polygon: &GeoPolygon) -> Result<bool, String> {
  if crs != q_crs { return Err(format!("CROSS_CRS: stored {crs} vs query {q_crs}")); }
  Ok(match polygon {
    GeoPolygon::Polygon { coordinates } => point_in_single_polygon(lng, lat, coordinates),
    GeoPolygon::MultiPolygon { coordinates } => coordinates.iter().any(|p| point_in_single_polygon(lng, lat, p)),
  })
}

fn eval_geopoint_column<F>(args: &[ColumnarValue], f: F) -> Result<ColumnarValue, DataFusionError>
where
  F: Fn(&str, f64, f64) -> Result<bool, String>,
{
  let array = match &args[0] {
    ColumnarValue::Array(a) => a.clone(),
    ColumnarValue::Scalar(s) => s.to_array()?,
  };
  let strings = array
    .as_any()
    .downcast_ref::<StringArray>()
    .ok_or_else(|| DataFusionError::Execution("Geopoint UDF expects Utf8 column".to_string()))?;
  let mut out = Vec::with_capacity(strings.len());
  for i in 0..strings.len() {
    if strings.is_null(i) {
      out.push(false);
      continue;
    }
    let Some((crs, lat, lng)) = decode_geopoint(strings.value(i)) else {
      out.push(false);
      continue;
    };
    let matched = f(crs, lat, lng).map_err(DataFusionError::Execution)?;
    out.push(matched);
  }
  Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
}

pub fn within_bbox_udf(crs: String, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64) -> ScalarUDF {
  let fun = Arc::new(move |args: &[ColumnarValue]| {
    eval_geopoint_column(args, |p_crs, lat, lng| check_bbox(p_crs, lat, lng, &crs, min_lat, min_lng, max_lat, max_lng))
  });
  create_udf("spatial_within_bbox", vec![DataType::Utf8], DataType::Boolean, Volatility::Immutable, fun)
}

pub fn within_distance_udf(crs: String, lat: f64, lng: f64, meters: f64) -> ScalarUDF {
  let fun = Arc::new(move |args: &[ColumnarValue]| {
    eval_geopoint_column(args, |p_crs, p_lat, p_lng| check_distance(p_crs, p_lat, p_lng, &crs, lat, lng, meters))
  });
  create_udf("spatial_within_distance", vec![DataType::Utf8], DataType::Boolean, Volatility::Immutable, fun)
}

pub fn within_polygon_udf(crs: String, polygon: GeoPolygon) -> ScalarUDF {
  let fun = Arc::new(move |args: &[ColumnarValue]| {
    eval_geopoint_column(args, |p_crs, lat, lng| check_polygon(p_crs, lat, lng, &crs, &polygon))
  });
  create_udf("spatial_within_polygon", vec![DataType::Utf8], DataType::Boolean, Volatility::Immutable, fun)
}
