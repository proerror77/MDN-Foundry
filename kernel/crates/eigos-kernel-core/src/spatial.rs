//! Pure-Rust Spatial Engine (STR R-tree + Haversine + GeoJSON Polygon) for the EIGOS query kernel.
//!
//! Zero DataFusion dependencies, bit-for-bit parity with `packages/ontology/geospatial.ts`.
//! Strictly enforces explicit CRS (`WGS84` | `GCJ-02`): cross-CRS comparisons return an error
//! rather than silently computing wrong distances or containment.

use std::fmt::Write as _;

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
  /// Position in `OwnerTypeStore.base_batches`: `(batch_idx, row_idx)`.
  /// `u32::MAX` indicates a standalone point not backed by a base batch.
  pub batch_idx: u32,
  pub row_idx: u32,
}

impl SpatialPoint {
  pub fn new(id: String, lat: f64, lng: f64, crs: String) -> Self {
    Self { id, lat, lng, crs, batch_idx: u32::MAX, row_idx: u32::MAX }
  }

  pub fn with_location(id: String, lat: f64, lng: f64, crs: String, batch_idx: u32, row_idx: u32) -> Self {
    Self { id, lat, lng, crs, batch_idx, row_idx }
  }
}

/// Compact leaf point stored inside `SpatialTree` with interned `crs_idx` and direct `(batch_idx, row_idx)`.
#[derive(Clone, Debug)]
pub struct IndexedSpatialPoint {
  pub id: String,
  pub lat: f64,
  pub lng: f64,
  pub batch_idx: u32,
  pub row_idx: u32,
  pub crs_idx: u16,
}

/// Direct Arrow batch coordinates `(batch_idx, row_idx)` for O(K) `take_record_batch` materialization.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RowLoc {
  pub batch_idx: u32,
  pub row_idx: u32,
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
  #[inline]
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

#[inline]
fn lng_in_range(lng: f64, min_lng: f64, max_lng: f64) -> bool {
  if min_lng <= max_lng {
    lng >= min_lng && lng <= max_lng
  } else {
    lng >= min_lng || lng <= max_lng
  }
}

enum RNode {
  Leaf { bbox: Rect, items: Vec<IndexedSpatialPoint> },
  Branch { bbox: Rect, children: Vec<RNode> },
}

impl RNode {
  fn bbox(&self) -> Rect {
    match self {
      RNode::Leaf { bbox, .. } | RNode::Branch { bbox, .. } => *bbox,
    }
  }

  fn query_bbox_ids(&self, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64, out: &mut Vec<String>) {
    if !self.bbox().intersects(min_lat, min_lng, max_lat, max_lng) { return; }
    match self {
      RNode::Leaf { items, .. } => {
        for p in items {
          if p.lat >= min_lat && p.lat <= max_lat && lng_in_range(p.lng, min_lng, max_lng) {
            out.push(p.id.clone());
          }
        }
      }
      RNode::Branch { children, .. } => {
        for child in children {
          child.query_bbox_ids(min_lat, min_lng, max_lat, max_lng, out);
        }
      }
    }
  }

  #[allow(clippy::too_many_arguments)]
  fn visit_bbox<F>(
    &self,
    min_lat: f64,
    min_lng: f64,
    max_lat: f64,
    max_lng: f64,
    visitor: &mut F,
  ) -> Result<(), String>
  where
    F: FnMut(&IndexedSpatialPoint) -> Result<(), String>,
  {
    if !self.bbox().intersects(min_lat, min_lng, max_lat, max_lng) { return Ok(()); }
    match self {
      RNode::Leaf { items, .. } => {
        for p in items {
          if p.lat >= min_lat && p.lat <= max_lat && lng_in_range(p.lng, min_lng, max_lng) {
            visitor(p)?;
          }
        }
        Ok(())
      }
      RNode::Branch { children, .. } => {
        for child in children {
          child.visit_bbox(min_lat, min_lng, max_lat, max_lng, visitor)?;
        }
        Ok(())
      }
    }
  }
}

const NODE_CAPACITY: usize = 16;

fn distance_bbox(lat: f64, lng: f64, meters: f64) -> (f64, f64, f64, f64) {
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
  (min_lat, min_lng, max_lat, max_lng)
}

fn polygon_bbox(polygon: &GeoPolygon) -> Option<(f64, f64, f64, f64)> {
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
  if rect.min_lat > rect.max_lat { return None; }
  // Pad by 1e-11 (> point_on_segment's 1e-12 eps) so boundary points are never pruned by R-tree.
  let pad = 1e-11;
  Some((
    (rect.min_lat - pad).max(-90.0),
    (rect.min_lng - pad).max(-180.0),
    (rect.max_lat + pad).min(90.0),
    (rect.max_lng + pad).min(180.0),
  ))
}

/// Sort-Tile-Recursive (STR) pure-Rust R-tree spatial index.
pub struct SpatialTree {
  root: Option<RNode>,
  /// Distinct CRS values observed in this owner's column; allows O(1) cross-CRS safety check.
  crs_values: Vec<String>,
}

impl SpatialTree {
  pub fn build(points: Vec<SpatialPoint>) -> Self {
    let mut crs_values: Vec<String> = Vec::new();
    let mut indexed = Vec::with_capacity(points.len());
    for p in points {
      let crs_idx = match crs_values.iter().position(|c| c == &p.crs) {
        Some(idx) => idx as u16,
        None => {
          let idx = crs_values.len() as u16;
          crs_values.push(p.crs);
          idx
        }
      };
      indexed.push(IndexedSpatialPoint {
        id: p.id,
        lat: p.lat,
        lng: p.lng,
        batch_idx: p.batch_idx,
        row_idx: p.row_idx,
        crs_idx,
      });
    }
    Self::build_indexed(crs_values, indexed)
  }

  /// Bulk-loads an STR R-tree from already-interned points with `(batch_idx, row_idx)` locations.
  pub fn build_indexed(crs_values: Vec<String>, mut points: Vec<IndexedSpatialPoint>) -> Self {
    if points.is_empty() {
      return Self { root: None, crs_values };
    }
    let leaf_count = points.len().div_ceil(NODE_CAPACITY);
    let slices = (leaf_count as f64).sqrt().ceil() as usize;
    let slice_size = (slices * NODE_CAPACITY).max(NODE_CAPACITY);
    points.sort_unstable_by(|a, b| a.lat.total_cmp(&b.lat));
    let mut nodes: Vec<RNode> = Vec::with_capacity(leaf_count);
    for chunk in points.chunks_mut(slice_size) {
      chunk.sort_unstable_by(|a, b| a.lng.total_cmp(&b.lng));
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

  /// First stored CRS that differs from `expected_crs`, if any.
  pub fn mismatched_crs(&self, expected_crs: &str) -> Option<&str> {
    self.crs_values.iter().find(|c| c.as_str() != expected_crs).map(String::as_str)
  }

  pub fn candidate_ids_bbox(&self, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(root) = &self.root {
      root.query_bbox_ids(min_lat, min_lng, max_lat, max_lng, &mut out);
    }
    out
  }

  pub fn candidate_ids_distance(&self, lat: f64, lng: f64, meters: f64) -> Vec<String> {
    let (min_lat, min_lng, max_lat, max_lng) = distance_bbox(lat, lng, meters);
    self.candidate_ids_bbox(min_lat, min_lng, max_lat, max_lng)
  }

  pub fn candidate_ids_polygon(&self, polygon: &GeoPolygon) -> Vec<String> {
    let Some((min_lat, min_lng, max_lat, max_lng)) = polygon_bbox(polygon) else {
      return Vec::new();
    };
    self.candidate_ids_bbox(min_lat, min_lng, max_lat, max_lng)
  }

  /// Evaluates exact `WithinBBox` directly on R-tree native `(f64, f64)` leaves, returning matching `(batch_idx, row_idx)`
  /// locations while skipping any base row ID for which `skip_id(id)` returns `true`.
  #[allow(clippy::too_many_arguments)]
  pub fn query_bbox_locs<F>(
    &self,
    q_crs: &str,
    min_lat: f64,
    min_lng: f64,
    max_lat: f64,
    max_lng: f64,
    skip_id: F,
  ) -> Result<Vec<RowLoc>, String>
  where
    F: Fn(&str) -> bool,
  {
    let mut out = Vec::new();
    let Some(root) = &self.root else { return Ok(out) };
    let q_crs_idx = self.crs_values.iter().position(|c| c == q_crs).map(|i| i as u16);
    root.visit_bbox(min_lat, min_lng, max_lat, max_lng, &mut |p| {
      if skip_id(&p.id) { return Ok(()); }
      if q_crs_idx != Some(p.crs_idx) {
        return Err(format!("CROSS_CRS: stored {} vs query {q_crs}", self.crs_values[p.crs_idx as usize]));
      }
      out.push(RowLoc { batch_idx: p.batch_idx, row_idx: p.row_idx });
      Ok(())
    })?;
    Ok(out)
  }

  /// Evaluates exact `WithinDistanceMeters` (Haversine) directly on R-tree native `(f64, f64)` leaves,
  /// avoiding UTF-8 geopoint string parsing and DataFusion `PushDownFilter` defeat.
  pub fn query_distance_locs<F>(
    &self,
    q_crs: &str,
    lat: f64,
    lng: f64,
    meters: f64,
    skip_id: F,
  ) -> Result<Vec<RowLoc>, String>
  where
    F: Fn(&str) -> bool,
  {
    let mut out = Vec::new();
    let Some(root) = &self.root else { return Ok(out) };
    if meters < 0.0 || !meters.is_finite() {
      return Ok(out);
    }
    let (min_lat, min_lng, max_lat, max_lng) = distance_bbox(lat, lng, meters);
    let q_crs_idx = self.crs_values.iter().position(|c| c == q_crs).map(|i| i as u16);
    root.visit_bbox(min_lat, min_lng, max_lat, max_lng, &mut |p| {
      if skip_id(&p.id) { return Ok(()); }
      if q_crs_idx != Some(p.crs_idx) {
        return Err(format!("CROSS_CRS: stored {} vs query {q_crs}", self.crs_values[p.crs_idx as usize]));
      }
      if haversine_meters(p.lat, p.lng, lat, lng) <= meters {
        out.push(RowLoc { batch_idx: p.batch_idx, row_idx: p.row_idx });
      }
      Ok(())
    })?;
    Ok(out)
  }

  /// Evaluates exact `WithinPolygon` directly on R-tree native `(f64, f64)` leaves.
  pub fn query_polygon_locs<F>(
    &self,
    q_crs: &str,
    polygon: &GeoPolygon,
    skip_id: F,
  ) -> Result<Vec<RowLoc>, String>
  where
    F: Fn(&str) -> bool,
  {
    let mut out = Vec::new();
    let Some(root) = &self.root else { return Ok(out) };
    let Some((min_lat, min_lng, max_lat, max_lng)) = polygon_bbox(polygon) else {
      return Ok(out);
    };
    let q_crs_idx = self.crs_values.iter().position(|c| c == q_crs).map(|i| i as u16);
    root.visit_bbox(min_lat, min_lng, max_lat, max_lng, &mut |p| {
      if skip_id(&p.id) { return Ok(()); }
      if q_crs_idx != Some(p.crs_idx) {
        return Err(format!("CROSS_CRS: stored {} vs query {q_crs}", self.crs_values[p.crs_idx as usize]));
      }
      if point_in_polygon(p.lng, p.lat, polygon) {
        out.push(RowLoc { batch_idx: p.batch_idx, row_idx: p.row_idx });
      }
      Ok(())
    })?;
    Ok(out)
  }
}

/// Extracts `(crs, lat, lng)` directly from a JSON geopoint object in one scan over its entries.
#[inline]
pub fn extract_geopoint(value: &Value) -> Option<(&str, f64, f64)> {
  let obj = value.as_object()?;
  let mut crs: Option<&str> = None;
  let mut lat: Option<f64> = None;
  let mut lng: Option<f64> = None;
  for (k, v) in obj {
    match k.as_str() {
      "crs" => crs = v.as_str(),
      "lat" => lat = v.as_f64(),
      "lng" => lng = v.as_f64(),
      _ => {}
    }
  }
  let (Some(c), Some(la), Some(ln)) = (crs, lat, lng) else { return None };
  if !la.is_finite() || !ln.is_finite() { return None; }
  Some((c, la, ln))
}

/// Encodes a JSON geopoint into a reusable scratch `String` buffer without per-row allocation.
#[inline]
pub fn encode_geopoint_into(value: &Value, buf: &mut String) -> bool {
  let Some((crs, lat, lng)) = extract_geopoint(value) else { return false };
  buf.clear();
  let _ = write!(buf, "{crs}|{lat}|{lng}");
  true
}

pub fn encode_geopoint(value: &Value) -> Option<String> {
  let (crs, lat, lng) = extract_geopoint(value)?;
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

#[inline]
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

#[inline]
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

#[inline]
pub fn point_in_polygon(lng: f64, lat: f64, polygon: &GeoPolygon) -> bool {
  match polygon {
    GeoPolygon::Polygon { coordinates } => point_in_single_polygon(lng, lat, coordinates),
    GeoPolygon::MultiPolygon { coordinates } => coordinates.iter().any(|p| point_in_single_polygon(lng, lat, p)),
  }
}

#[allow(clippy::too_many_arguments)]
pub fn check_bbox(crs: &str, lat: f64, lng: f64, q_crs: &str, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64) -> Result<bool, String> {
  if crs != q_crs { return Err(format!("CROSS_CRS: stored {crs} vs query {q_crs}")); }
  if lat < min_lat || lat > max_lat { return Ok(false); }
  Ok(lng_in_range(lng, min_lng, max_lng))
}

pub fn check_distance(crs: &str, lat: f64, lng: f64, q_crs: &str, q_lat: f64, q_lng: f64, meters: f64) -> Result<bool, String> {
  if crs != q_crs { return Err(format!("CROSS_CRS: stored {crs} vs query {q_crs}")); }
  Ok(haversine_meters(lat, lng, q_lat, q_lng) <= meters)
}

pub fn check_polygon(crs: &str, lat: f64, lng: f64, q_crs: &str, polygon: &GeoPolygon) -> Result<bool, String> {
  if crs != q_crs { return Err(format!("CROSS_CRS: stored {crs} vs query {q_crs}")); }
  Ok(point_in_polygon(lng, lat, polygon))
}

#[cfg(test)]
mod tests {
  use super::*;
  use serde_json::json;

  #[test]
  fn rtree_exact_locs_match_brute_force_for_bbox_distance_polygon_and_skip() {
    let mut pts = Vec::new();
    for i in 0..2_000u32 {
      let lat = 30.0 + ((i / 45) as f64) * 0.2;
      let lng = 120.0 + ((i % 45) as f64) * 0.2;
      pts.push(SpatialPoint::with_location(
        format!("p-{i}"),
        lat,
        lng,
        "WGS84".into(),
        i / 256,
        i % 256,
      ));
    }
    let tree = SpatialTree::build(pts.clone());
    let skip = |id: &str| id == "p-500" || id == "p-600";

    // Distance parity
    let mut got_dist = tree.query_distance_locs("WGS84", 34.0, 124.0, 120_000.0, skip).unwrap();
    got_dist.sort_unstable();
    let mut exp_dist: Vec<RowLoc> = pts
      .iter()
      .filter(|p| !skip(&p.id) && check_distance(&p.crs, p.lat, p.lng, "WGS84", 34.0, 124.0, 120_000.0).unwrap())
      .map(|p| RowLoc { batch_idx: p.batch_idx, row_idx: p.row_idx })
      .collect();
    exp_dist.sort_unstable();
    assert_eq!(got_dist, exp_dist);
    assert!(!got_dist.is_empty());

    // BBox parity
    let mut got_bbox = tree.query_bbox_locs("WGS84", 32.0, 122.0, 35.0, 125.0, skip).unwrap();
    got_bbox.sort_unstable();
    let mut exp_bbox: Vec<RowLoc> = pts
      .iter()
      .filter(|p| !skip(&p.id) && check_bbox(&p.crs, p.lat, p.lng, "WGS84", 32.0, 122.0, 35.0, 125.0).unwrap())
      .map(|p| RowLoc { batch_idx: p.batch_idx, row_idx: p.row_idx })
      .collect();
    exp_bbox.sort_unstable();
    assert_eq!(got_bbox, exp_bbox);

    // Polygon parity (with interior hole)
    let poly = GeoPolygon::Polygon {
      coordinates: vec![
        vec![[122.0, 32.0], [126.0, 32.0], [126.0, 36.0], [122.0, 36.0], [122.0, 32.0]],
        vec![[123.5, 33.5], [124.5, 33.5], [124.5, 34.5], [123.5, 34.5], [123.5, 33.5]],
      ],
    };
    let mut got_poly = tree.query_polygon_locs("WGS84", &poly, skip).unwrap();
    got_poly.sort_unstable();
    let mut exp_poly: Vec<RowLoc> = pts
      .iter()
      .filter(|p| !skip(&p.id) && check_polygon(&p.crs, p.lat, p.lng, "WGS84", &poly).unwrap())
      .map(|p| RowLoc { batch_idx: p.batch_idx, row_idx: p.row_idx })
      .collect();
    exp_poly.sort_unstable();
    assert_eq!(got_poly, exp_poly);

    // Scratch geopoint encoder parity
    let v = json!({"lat": 35.6895, "lng": 139.6917, "crs": "WGS84"});
    let mut buf = String::new();
    assert!(encode_geopoint_into(&v, &mut buf));
    assert_eq!(Some(buf.as_str()), encode_geopoint(&v).as_deref());
  }
}
