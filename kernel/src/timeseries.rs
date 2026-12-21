//! P4A: Rust DataFusion Time-Series Sync & Geotemporal Series windowing/interpolation engine.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_postgres::IsolationLevel;

pub use eigos_kernel_core::timeseries::{
  format_epoch_ms, parse_iso_ms, window_and_interpolate, SpatialFilter, WindowSpec,
};

use crate::pg::{PgOpError, PgPool};
use crate::spatial::{check_bbox, check_distance, check_polygon};
use crate::types::{failure, invalid, quote, stale, Failure};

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

#[derive(Clone, Debug)]
pub struct RawTimeSeriesRow {
  pub ts_ms: i64,
  pub value: Option<f64>,
  pub value_str: Option<String>,
  pub lat: Option<f64>,
  pub lng: Option<f64>,
  pub altitude: Option<f64>,
  pub speed: Option<f64>,
  pub crs: Option<String>,
  pub obs_ms: i64,
}

fn matches_spatial(
  spatial_filter: Option<&SpatialFilter>,
  lat: Option<f64>,
  lng: Option<f64>,
  crs: Option<&str>,
) -> Result<bool, Failure> {
  let Some(sf) = spatial_filter else { return Ok(true) };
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
}

/// Applies spatial filtering, optional windowing/interpolation, and finally `limit` (ALWAYS after filtering and windowing).
pub fn process_timeseries_rows(
  rows: Vec<RawTimeSeriesRow>,
  spatial_filter: Option<&SpatialFilter>,
  window: Option<&WindowSpec>,
  from_ms: Option<i64>,
  to_ms: Option<i64>,
  interpolation: &str,
  limit: usize,
) -> Result<Value, Failure> {
  let Some(win) = window else {
    let mut out: Vec<OutPoint> = Vec::with_capacity(rows.len().min(limit));
    for row in rows {
      if !matches_spatial(spatial_filter, row.lat, row.lng, row.crs.as_deref())? { continue; }
      if out.len() < limit {
        out.push(OutPoint {
          ts: format_epoch_ms(row.ts_ms),
          value: row.value,
          value_str: row.value_str,
          lat: row.lat,
          lng: row.lng,
          altitude: row.altitude,
          speed: row.speed,
          crs: row.crs,
          observed_at: format_epoch_ms(row.obs_ms),
        });
      }
    }
    return Ok(json!({ "points": out }));
  };

  let mut numeric: Vec<(i64, f64)> = Vec::with_capacity(rows.len());
  for row in rows {
    if !matches_spatial(spatial_filter, row.lat, row.lng, row.crs.as_deref())? { continue; }
    if let Some(v) = row.value.filter(|v| v.is_finite()) {
      numeric.push((row.ts_ms, v));
    }
  }
  let mut buckets = window_and_interpolate(&numeric, win, from_ms, to_ms, interpolation).map_err(invalid)?;
  buckets.truncate(limit);
  Ok(json!({ "buckets": buckets }))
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
  let limit_i64 = req.limit.unwrap_or(10_000).clamp(1, 50_000);
  let limit = limit_i64 as usize;
  // Only push SQL LIMIT when there is neither a spatial filter nor a window aggregation;
  // otherwise LIMIT MUST be applied AFTER spatial filtering and windowing!
  let push_sql_limit = req.window.is_none() && req.spatial_filter.is_none();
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
        let has_spatial = r.spatial_filter.is_some();
        let cols = if windowed && !has_spatial {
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
        let limit_clause = if push_sql_limit {
          params.push(&limit_i64);
          format!("\n              LIMIT ${}", params.len())
        } else {
          String::new()
        };
        let sql = if projections.len() == 1 {
          format!(
            "SELECT {cols}
               FROM {schema}.time_series_points
              WHERE owner=$1 AND projection=$2 AND sync=$3 AND series_id=$4{range_sql}
              ORDER BY ts ASC{limit_clause}"
          )
        } else {
          format!(
            "SELECT DISTINCT ON (ts) {cols}
               FROM {schema}.time_series_points
              WHERE owner=$1 AND projection=ANY($2::text[]) AND sync=$3 AND series_id=$4{range_sql}
              ORDER BY ts ASC, array_position($2::text[], projection) ASC{limit_clause}"
          )
        };
        let fetched = tx.query(&sql, &params).await?;
        tx.commit().await?;
        Ok::<_, PgOpError>(fetched)
      })
    })
    .await?;

  let windowed = req.window.is_some();
  let has_spatial = req.spatial_filter.is_some();
  let raw_rows: Vec<RawTimeSeriesRow> = rows
    .into_iter()
    .map(|row| {
      if windowed && !has_spatial {
        RawTimeSeriesRow {
          ts_ms: row.get(0),
          value: row.get(1),
          value_str: None,
          lat: None,
          lng: None,
          altitude: None,
          speed: None,
          crs: None,
          obs_ms: 0,
        }
      } else if windowed {
        RawTimeSeriesRow {
          ts_ms: row.get(0),
          value: row.get(1),
          value_str: None,
          lat: row.get(2),
          lng: row.get(3),
          altitude: None,
          speed: None,
          crs: row.get(4),
          obs_ms: 0,
        }
      } else {
        RawTimeSeriesRow {
          ts_ms: row.get(0),
          value: row.get(1),
          value_str: row.get(2),
          lat: row.get(3),
          lng: row.get(4),
          altitude: row.get(5),
          speed: row.get(6),
          crs: row.get(7),
          obs_ms: row.get(8),
        }
      }
    })
    .collect();

  process_timeseries_rows(
    raw_rows,
    req.spatial_filter.as_ref(),
    req.window.as_ref(),
    from_ms,
    to_ms,
    &req.interpolation,
    limit,
  )
}
