//! P4A: Rust DataFusion Time-Series Sync & Geotemporal Series windowing/interpolation engine.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_postgres::Client;

use crate::spatial::{check_bbox, check_distance, check_polygon, GeoPolygon};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowSpec {
  #[serde(default = "default_tumbling")]
  pub kind: String,
  pub size_ms: i64,
  pub step_ms: Option<i64>,
  pub aggregate: String,
}
fn default_tumbling() -> String { "tumbling".to_string() }

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum SpatialFilter {
  #[serde(rename_all = "camelCase")]
  WithinBBox { crs: String, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64 },
  #[serde(rename_all = "camelCase")]
  WithinDistanceMeters { crs: String, lat: f64, lng: f64, meters: f64 },
  #[serde(rename_all = "camelCase")]
  WithinPolygon { crs: String, polygon: GeoPolygon },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimeSeriesQueryRequest {
  pub owner: String,
  pub projection: String,
  pub sync: String,
  pub series_id: String,
  pub from: Option<String>,
  pub to: Option<String>,
  pub limit: Option<i64>,
  pub window: Option<WindowSpec>,
  #[serde(default = "default_none")]
  pub interpolation: String,
  pub spatial_filter: Option<SpatialFilter>,
}
fn default_none() -> String { "none".to_string() }

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OutPoint {
  ts: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  value: Option<f64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  value_str: Option<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  lat: Option<f64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  lng: Option<f64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  altitude: Option<f64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  speed: Option<f64>,
  #[serde(skip_serializing_if = "Option::is_none")]
  crs: Option<String>,
  observed_at: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OutBucket {
  bucket_start: String,
  bucket_end: String,
  value: Option<f64>,
  count: usize,
  #[serde(skip_serializing_if = "std::ops::Not::not")]
  interpolated: bool,
}

fn aggregate(vals: &[f64], op: &str) -> Option<f64> {
  if op == "count" { return Some(vals.len() as f64); }
  if vals.is_empty() { return None; }
  match op {
    "first" => vals.first().copied(),
    "last" => vals.last().copied(),
    "min" => vals.iter().copied().reduce(f64::min),
    "max" => vals.iter().copied().reduce(f64::max),
    "sum" => Some(vals.iter().sum()),
    "avg" => Some(vals.iter().sum::<f64>() / vals.len() as f64),
    _ => None,
  }
}

fn format_epoch_ms(ms: i64) -> String {
  // Format milliseconds since Unix epoch as canonical UTC ISO-8601 (`YYYY-MM-DDTHH:MM:SS.mmmZ`).
  let secs = ms.div_euclid(1000);
  let millis = ms.rem_euclid(1000);
  let days = secs.div_euclid(86_400);
  let rem = secs.rem_euclid(86_400);
  let hour = rem / 3600;
  let min = (rem % 3600) / 60;
  let sec = rem % 60;
  // Howard Hinnant's civil_from_days algorithm (exact Gregorian calendar).
  let z = days + 719_468;
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let doe = (z - era * 146_097) as u64;
  let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
  let y = yoe as i64 + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let d = doy - (153 * mp + 2) / 5 + 1;
  let m = if mp < 10 { mp + 3 } else { mp - 9 };
  let year = if m <= 2 { y + 1 } else { y };
  format!("{year:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}.{millis:03}Z")
}

pub async fn execute_timeseries(
  client: &Client,
  schema: &str,
  req: TimeSeriesQueryRequest,
) -> Result<Value, (u16, String)> {
  let limit = req.limit.unwrap_or(10_000).clamp(1, 50_000);
  let from_opt = req.from.as_deref();
  let to_opt = req.to.as_deref();
  let sql = format!(
    "SELECT (EXTRACT(EPOCH FROM ts) * 1000)::bigint AS ts_ms,
            to_char(ts AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS ts_iso,
            value_num, value_str, lat, lng, altitude, speed, crs,
            to_char(observed_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS obs_iso
       FROM {schema}.time_series_points
      WHERE owner=$1 AND projection=$2 AND sync=$3 AND series_id=$4
        AND ($5::text IS NULL OR ts >= $5::text::timestamptz)
        AND ($6::text IS NULL OR ts < $6::text::timestamptz)
      ORDER BY ts ASC
      LIMIT $7"
  );
  let rows = client
    .query(&sql, &[&req.owner, &req.projection, &req.sync, &req.series_id, &from_opt, &to_opt, &limit])
    .await
    .map_err(|e| (500u16, e.to_string()))?;

  let mut points: Vec<(i64, OutPoint)> = Vec::with_capacity(rows.len());
  for row in rows {
    let ts_ms: i64 = row.get(0);
    let ts: String = row.get(1);
    let value: Option<f64> = row.get(2);
    let value_str: Option<String> = row.get(3);
    let lat: Option<f64> = row.get(4);
    let lng: Option<f64> = row.get(5);
    let altitude: Option<f64> = row.get(6);
    let speed: Option<f64> = row.get(7);
    let crs: Option<String> = row.get(8);
    let observed_at: String = row.get(9);
    if let Some(sf) = &req.spatial_filter {
      let (Some(p_lat), Some(p_lng), Some(p_crs)) = (lat, lng, crs.as_deref()) else { continue };
      let matched = match sf {
        SpatialFilter::WithinBBox { crs: q_crs, min_lat, min_lng, max_lat, max_lng } => {
          check_bbox(p_crs, p_lat, p_lng, q_crs, *min_lat, *min_lng, *max_lat, *max_lng)
        }
        SpatialFilter::WithinDistanceMeters { crs: q_crs, lat: q_lat, lng: q_lng, meters } => {
          check_distance(p_crs, p_lat, p_lng, q_crs, *q_lat, *q_lng, *meters)
        }
        SpatialFilter::WithinPolygon { crs: q_crs, polygon } => {
          check_polygon(p_crs, p_lat, p_lng, q_crs, polygon)
        }
      }
      .map_err(|msg| (409u16, msg))?;
      if !matched { continue; }
    }
    points.push((ts_ms, OutPoint { ts, value, value_str, lat, lng, altitude, speed, crs, observed_at }));
  }

  let Some(win) = req.window else {
    let out: Vec<OutPoint> = points.into_iter().map(|(_, p)| p).collect();
    return Ok(json!({ "points": out }));
  };

  let numeric: Vec<(i64, f64)> = points
    .iter()
    .filter_map(|(t, p)| p.value.filter(|v| v.is_finite()).map(|v| (*t, v)))
    .collect();
  if numeric.is_empty() {
    return Ok(json!({ "buckets": [] }));
  }
  let size_ms = win.size_ms.max(1_000);
  let step_ms = if win.kind == "tumbling" { size_ms } else { win.step_ms.unwrap_or(size_ms).max(1_000) };

  // Parse explicit from/to epoch ms via PG if provided to match ISO offset handling identically.
  let from_ms = match from_opt {
    Some(s) => {
      let r = client
        .query_one("SELECT (EXTRACT(EPOCH FROM $1::text::timestamptz) * 1000)::bigint", &[&s])
        .await
        .map_err(|e| (400u16, e.to_string()))?;
      Some(r.get::<_, i64>(0))
    }
    None => None,
  };
  let to_ms = match to_opt {
    Some(s) => {
      let r = client
        .query_one("SELECT (EXTRACT(EPOCH FROM $1::text::timestamptz) * 1000)::bigint", &[&s])
        .await
        .map_err(|e| (400u16, e.to_string()))?;
      Some(r.get::<_, i64>(0))
    }
    None => None,
  };

  let start = from_ms.unwrap_or_else(|| numeric[0].0.div_euclid(step_ms) * step_ms);
  let end = to_ms.unwrap_or_else(|| numeric.last().unwrap().0 + 1);
  let mut raw: Vec<(i64, i64, Option<f64>, usize, bool)> = Vec::new();
  let mut b_start = start;
  while b_start < end && raw.len() < 50_000 {
    let b_end = b_start + size_ms;
    let mut vals = Vec::new();
    for &(t, v) in &numeric {
      if t >= b_start && t < b_end { vals.push(v); }
    }
    if !vals.is_empty() || req.interpolation != "none" {
      raw.push((b_start, b_end, aggregate(&vals, &win.aggregate), vals.len(), false));
    }
    b_start += step_ms;
  }

  if req.interpolation == "previous" {
    let mut prev: Option<f64> = None;
    for b in &mut raw {
      if b.2.is_some() { prev = b.2; }
      else if let Some(v) = prev { b.2 = Some(v); b.4 = true; }
    }
  } else if req.interpolation == "linear" {
    for i in 0..raw.len() {
      if raw[i].2.is_some() { continue; }
      let left = (0..i).rev().find(|&j| raw[j].2.is_some());
      let right = ((i + 1)..raw.len()).find(|&j| raw[j].2.is_some());
      if let (Some(l), Some(r)) = (left, right) {
        let lv = raw[l].2.unwrap();
        let rv = raw[r].2.unwrap();
        let ratio = (i - l) as f64 / (r - l) as f64;
        raw[i].2 = Some(lv + ratio * (rv - lv));
        raw[i].4 = true;
      }
    }
  }

  let buckets: Vec<OutBucket> = raw
    .into_iter()
    .map(|(s, e, value, count, interpolated)| OutBucket {
      bucket_start: format_epoch_ms(s),
      bucket_end: format_epoch_ms(e),
      value,
      count,
      interpolated,
    })
    .collect();
  Ok(json!({ "buckets": buckets }))
}
