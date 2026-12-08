//! P4B: Spatial Engine DataFusion UDF bindings over `eigos-kernel-core::spatial`.

use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::DataFusionError;
use datafusion::logical_expr::{create_udf, ColumnarValue, ScalarUDF, Volatility};

pub use eigos_kernel_core::spatial::{
  check_bbox, check_distance, check_polygon, decode_geopoint, encode_geopoint_into, GeoPolygon, IndexedSpatialPoint,
  RowLoc, SpatialTree,
};
#[cfg(test)]
pub use eigos_kernel_core::spatial::SpatialPoint;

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
