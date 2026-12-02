//! P4A: Rust DataFusion Time-Series Sync & Geotemporal Series windowing/interpolation engine.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_postgres::IsolationLevel;

use crate::pg::{PgOpError, PgPool};
use crate::spatial::{check_bbox, check_distance, check_polygon, GeoPolygon};
use crate::types::{failure, invalid, quote, stale, Failure};

const MAX_BUCKETS: usize = 50_000;

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct WindowSpec {
  #[serde(default = "default_tumbling")]
  pub kind: String,
  pub size_ms: i64,
  pub step_ms: Option<i64>,
  pub aggregate: String,
}
fn default_tumbling() -> String { "tumbling".to_string() }

#[allow(clippy::enum_variant_names)]
#[derive(Deserialize, Clone)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum SpatialFilter {
  #[serde(rename_all = "camelCase")]
  WithinBBox { crs: String, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64 },
  #[serde(rename_all = "camelCase")]
  WithinDistanceMeters { crs: String, lat: f64, lng: f64, meters: f64 },
  #[serde(rename_all = "camelCase")]
  WithinPolygon { crs: String, polygon: GeoPolygon },
}

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct TimeSeriesQueryRequest {
  pub owner: String,
  pub actor_owner: Option<String>,
  pub projection: String,
  pub projections: Option<Vec<String>>,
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

/// Pure-Rust RFC 3339 timestamp parser returning Unix epoch milliseconds (truncating sub-ms to match JS `Date.parse`).
pub fn parse_iso_ms(raw: &str) -> Option<i64> {
  let s = raw.trim();
  let (date_part, rest) = s.split_once('T').or_else(|| s.split_once('t'))?;
  let mut d_parts = date_part.split('-');
  let year: i64 = d_parts.next()?.parse().ok()?;
  let month: i64 = d_parts.next()?.parse().ok()?;
  let day: i64 = d_parts.next()?.parse().ok()?;
  if d_parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) { return None; }

  let (time_part, offset_secs) = if let Some(t) = rest.strip_suffix('Z').or_else(|| rest.strip_suffix('z')) {
    (t, 0i64)
  } else {
    let idx = rest.rfind(['+', '-'])?;
    let (t, off) = rest.split_at(idx);
    let sign = if off.starts_with('-') { -1i64 } else { 1i64 };
    let (oh, om) = off[1..].split_once(':')?;
    let h: i64 = oh.parse().ok()?;
    let m: i64 = om.parse().ok()?;
    if h > 23 || m > 59 { return None; }
    (t, sign * (h * 3600 + m * 60))
  };

  let (clock, frac) = time_part.split_once('.').unwrap_or((time_part, ""));
  let mut t_parts = clock.split(':');
  let hour: i64 = t_parts.next()?.parse().ok()?;
  let minute: i64 = t_parts.next()?.parse().ok()?;
  let second: i64 = t_parts.next()?.parse().ok()?;
  if t_parts.next().is_some() || hour > 23 || minute > 59 || second > 60 { return None; }
  if !frac.bytes().all(|b| b.is_ascii_digit()) { return None; }
  let millis: i64 = if frac.is_empty() {
    0
  } else {
    let padded = format!("{frac:0<3}");
    padded[..3].parse().ok()?
  };

  let y = if month <= 2 { year - 1 } else { year };
  let era = if y >= 0 { y } else { y - 399 } / 400;
  let yoe = y - era * 400;
  let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  let days = era * 146_097 + doe - 719_468;
  let secs = days.checked_mul(86_400)?
    .checked_add(hour * 3600 + minute * 60 + second)?
    .checked_sub(offset_secs)?;
  secs.checked_mul(1000)?.checked_add(millis)
}

fn format_epoch_ms(ms: i64) -> String {
  let secs = ms.div_euclid(1000);
  let millis = ms.rem_euclid(1000);
  let days = secs.div_euclid(86_400);
  let rem = secs.rem_euclid(86_400);
  let hour = rem / 3600;
  let min = (rem % 3600) / 60;
  let sec = rem % 60;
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
  pool: &std::sync::Arc<PgPool>,
  database: &str,
  schema_raw: &str,
  loaded_projection: &str,
  req: TimeSeriesQueryRequest,
) -> Result<Value, Failure> {
  if req.projection != loaded_projection {
    return Err(stale("the kernel holds another projection"));
  }
  let from_ms = match req.from.as_deref() {
    Some(s) => Some(parse_iso_ms(s).ok_or_else(|| invalid("Invalid RFC 3339 from timestamp"))?),
    None => None,
  };
  let to_ms = match req.to.as_deref() {
    Some(s) => Some(parse_iso_ms(s).ok_or_else(|| invalid("Invalid RFC 3339 to timestamp"))?),
    None => None,
  };
  let limit = req.limit.unwrap_or(10_000).clamp(1, 50_000);
  let schema = quote(schema_raw);
  let req_owned = req.clone();
  let rows = pool
    .run(database, move |client| {
      let schema = schema.clone();
      let r = req_owned.clone();
      Box::pin(async move {
        let tx = client
          .build_transaction()
          .isolation_level(IsolationLevel::RepeatableRead)
          .read_only(true)
          .start()
          .await?;
        let actor_ref = r.actor_owner.as_deref().unwrap_or(r.owner.as_str());
        tx.execute("SELECT set_config('eigos.owner', $1, true)", &[&actor_ref]).await?;
        let projections: Vec<String> = match &r.projections {
          Some(list) if !list.is_empty() => list.clone(),
          _ => vec![r.projection.clone()],
        };
        let windowed = r.window.is_some();
        let cols = if windowed && r.spatial_filter.is_none() {
          "floor(EXTRACT(EPOCH FROM ts) * 1000)::bigint AS ts_ms, value_num"
        } else if windowed {
          "floor(EXTRACT(EPOCH FROM ts) * 1000)::bigint AS ts_ms, value_num, lat, lng, crs"
        } else {
          "floor(EXTRACT(EPOCH FROM ts) * 1000)::bigint AS ts_ms, value_num, value_str, lat, lng, altitude, speed, crs, floor(EXTRACT(EPOCH FROM observed_at) * 1000)::bigint AS obs_ms"
        };
        let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = Vec::with_capacity(7);
        params.push(&r.owner);
        if projections.len() == 1 {
          params.push(&projections[0]);
        } else {
          params.push(&projections);
        }
        params.push(&r.sync);
        params.push(&r.series_id);
        let mut range_sql = String::new();
        if let Some(ref f) = r.from {
          params.push(f);
          range_sql.push_str(&format!(" AND ts >= ${}::text::timestamptz", params.len()));
        }
        if let Some(ref t) = r.to {
          params.push(t);
          range_sql.push_str(&format!(" AND ts < ${}::text::timestamptz", params.len()));
        }
        params.push(&limit);
        let limit_idx = params.len();
        let sql = if projections.len() == 1 {
          format!(
            "SELECT {cols}
               FROM {schema}.time_series_points
              WHERE owner=$1 AND projection=$2 AND sync=$3 AND series_id=$4{range_sql}
              ORDER BY ts ASC
              LIMIT ${limit_idx}"
          )
        } else {
          format!(
            "SELECT DISTINCT ON (ts) {cols}
               FROM {schema}.time_series_points
              WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4{range_sql}
              ORDER BY ts ASC, array_position($2::text[], projection) ASC
              LIMIT ${limit_idx}"
          )
        };
        let fetched = tx.query(&sql, &params).await?;
        tx.commit().await?;
        Ok::<_, PgOpError>(fetched)
      })
    })
    .await?;

  let check_spatial = |lat: Option<f64>, lng: Option<f64>, crs: Option<&str>| -> Result<bool, Failure> {
    let Some(sf) = &req.spatial_filter else { return Ok(true) };
    let (Some(p_lat), Some(p_lng), Some(p_crs)) = (lat, lng, crs) else { return Ok(false) };
    match sf {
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
    .map_err(|msg| failure(axum::http::StatusCode::CONFLICT, msg))
  };

  let Some(win) = req.window else {
    let mut out: Vec<OutPoint> = Vec::with_capacity(rows.len());
    for row in rows {
      let ts_ms: i64 = row.get(0);
      let value: Option<f64> = row.get(1);
      let value_str: Option<String> = row.get(2);
      let lat: Option<f64> = row.get(3);
      let lng: Option<f64> = row.get(4);
      let altitude: Option<f64> = row.get(5);
      let speed: Option<f64> = row.get(6);
      let crs: Option<String> = row.get(7);
      let obs_ms: i64 = row.get(8);
      if !check_spatial(lat, lng, crs.as_deref())? { continue; }
      out.push(OutPoint {
        ts: format_epoch_ms(ts_ms),
        value,
        value_str,
        lat,
        lng,
        altitude,
        speed,
        crs,
        observed_at: format_epoch_ms(obs_ms),
      });
    }
    return Ok(json!({ "points": out }));
  };

  let has_spatial = req.spatial_filter.is_some();
  let mut numeric: Vec<(i64, f64)> = Vec::with_capacity(rows.len());
  for row in rows {
    let ts_ms: i64 = row.get(0);
    let value: Option<f64> = row.get(1);
    if has_spatial {
      let lat: Option<f64> = row.get(2);
      let lng: Option<f64> = row.get(3);
      let crs: Option<String> = row.get(4);
      if !check_spatial(lat, lng, crs.as_deref())? { continue; }
    }
    if let Some(v) = value.filter(|v| v.is_finite()) {
      numeric.push((ts_ms, v));
    }
  }
  if numeric.is_empty() {
    return Ok(json!({ "buckets": [] }));
  }
  let size_ms = win.size_ms.max(1_000);
  let step_ms = if win.kind == "tumbling" { size_ms } else { win.step_ms.unwrap_or(size_ms).max(1_000) };

  let start = from_ms.unwrap_or_else(|| numeric[0].0.div_euclid(step_ms) * step_ms);
  let end = to_ms.unwrap_or_else(|| numeric.last().unwrap().0.saturating_add(1));
  if end <= start {
    return Ok(json!({ "buckets": [] }));
  }

  let mut raw: Vec<(i64, i64, Option<f64>, usize, bool)> = Vec::new();
  if req.interpolation != "none" {
    let span = end.saturating_sub(start);
    let expected = (span.saturating_add(step_ms - 1) / step_ms) as usize;
    if expected > MAX_BUCKETS {
      return Err(invalid(format!("Time-series window span exceeds maximum {MAX_BUCKETS} buckets")));
    }
    let mut b_start = start;
    let mut lo = 0usize;
    while b_start < end && raw.len() < MAX_BUCKETS {
      let Some(b_end) = b_start.checked_add(size_ms) else { break };
      while lo < numeric.len() && numeric[lo].0 < b_start { lo += 1; }
      let mut hi = lo;
      let mut vals = Vec::new();
      while hi < numeric.len() && numeric[hi].0 < b_end {
        vals.push(numeric[hi].1);
        hi += 1;
      }
      raw.push((b_start, b_end, aggregate(&vals, &win.aggregate), vals.len(), false));
      let Some(next) = b_start.checked_add(step_ms) else { break };
      b_start = next;
    }
  } else {
    // O(points + non-empty buckets): skip empty gaps directly so huge spans never spin CPU.
    let mut idx = 0usize;
    let mut b_start = start;
    while idx < numeric.len() && b_start < end && raw.len() < MAX_BUCKETS {
      while idx < numeric.len() && numeric[idx].0 < b_start { idx += 1; }
      if idx >= numeric.len() { break; }
      let pt_t = numeric[idx].0;
      if pt_t >= end { break; }
      if pt_t >= b_start.saturating_add(size_ms) {
        // Jump b_start to the earliest bucket covering pt_t: smallest k where start + k*step + size > pt_t.
        let min_b = pt_t.saturating_sub(size_ms).saturating_add(1);
        let steps_ahead = (min_b.saturating_sub(b_start) + step_ms - 1) / step_ms;
        if steps_ahead > 0 {
          let Some(jumped) = steps_ahead.checked_mul(step_ms).and_then(|d| b_start.checked_add(d)) else { break };
          b_start = jumped;
          if b_start >= end { break; }
        }
      }
      let Some(b_end) = b_start.checked_add(size_ms) else { break };
      let mut hi = idx;
      let mut vals = Vec::new();
      while hi < numeric.len() && numeric[hi].0 < b_end {
        vals.push(numeric[hi].1);
        hi += 1;
      }
      if !vals.is_empty() {
        raw.push((b_start, b_end, aggregate(&vals, &win.aggregate), vals.len(), false));
      }
      let Some(next) = b_start.checked_add(step_ms) else { break };
      b_start = next;
    }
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
