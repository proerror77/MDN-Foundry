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
  let buckets = window_and_interpolate(&numeric, &win, from_ms, to_ms, &req.interpolation).map_err(invalid)?;
  Ok(json!({ "buckets": buckets }))
}
