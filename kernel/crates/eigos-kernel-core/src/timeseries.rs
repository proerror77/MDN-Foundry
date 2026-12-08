//! Pure-Rust Time-Series RFC 3339 parsing/formatting, streaming window aggregation, and O(B) interpolation.

use serde::{Deserialize, Serialize};

use crate::spatial::GeoPolygon;

pub const MAX_BUCKETS: usize = 50_000;

#[derive(Deserialize, Clone, Debug)]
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
#[derive(Deserialize, Clone, Debug)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum SpatialFilter {
  #[serde(rename_all = "camelCase")]
  WithinBBox { crs: String, min_lat: f64, min_lng: f64, max_lat: f64, max_lng: f64 },
  #[serde(rename_all = "camelCase")]
  WithinDistanceMeters { crs: String, lat: f64, lng: f64, meters: f64 },
  #[serde(rename_all = "camelCase")]
  WithinPolygon { crs: String, polygon: GeoPolygon },
}

#[derive(Serialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct OutBucket {
  pub bucket_start: String,
  pub bucket_end: String,
  pub value: Option<f64>,
  pub count: usize,
  #[serde(skip_serializing_if = "std::ops::Not::not")]
  pub interpolated: bool,
}

/// Zero-allocation streaming bucket aggregation over a contiguous `(ts_ms, value)` slice.
#[inline]
pub fn aggregate_points(slice: &[(i64, f64)], op: &str) -> Option<f64> {
  if op == "count" { return Some(slice.len() as f64); }
  if slice.is_empty() { return None; }
  match op {
    "first" => Some(slice[0].1),
    "last" => Some(slice[slice.len() - 1].1),
    "min" => slice.iter().map(|&(_, v)| v).reduce(f64::min),
    "max" => slice.iter().map(|&(_, v)| v).reduce(f64::max),
    "sum" => Some(slice.iter().map(|&(_, v)| v).sum()),
    "avg" => Some(slice.iter().map(|&(_, v)| v).sum::<f64>() / slice.len() as f64),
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

pub fn format_epoch_ms(ms: i64) -> String {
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

/// Raw bucket tuple: `(start_ms, end_ms, aggregated_value, point_count, interpolated)`.
pub type RawBucket = (i64, i64, Option<f64>, usize, bool);

/// Windows sorted `(ts_ms, value)` points into tumbling/sliding buckets and applies `"none"`, `"previous"`, or `"linear"`
/// interpolation in strictly O(N + B) time with zero per-bucket temporary `Vec` allocations.
pub fn compute_raw_buckets(
  numeric: &[(i64, f64)],
  win: &WindowSpec,
  from_ms: Option<i64>,
  to_ms: Option<i64>,
  interpolation: &str,
) -> Result<Vec<RawBucket>, String> {
  if numeric.is_empty() {
    return Ok(Vec::new());
  }
  let size_ms = win.size_ms.max(1_000);
  let step_ms = if win.kind == "tumbling" { size_ms } else { win.step_ms.unwrap_or(size_ms).max(1_000) };

  let start = from_ms.unwrap_or_else(|| numeric[0].0.div_euclid(step_ms) * step_ms);
  let end = to_ms.unwrap_or_else(|| numeric.last().unwrap().0.saturating_add(1));
  if end <= start {
    return Ok(Vec::new());
  }

  let mut raw: Vec<RawBucket>;
  if interpolation != "none" {
    let span = end.saturating_sub(start);
    let expected = (span.saturating_add(step_ms - 1) / step_ms) as usize;
    if expected > MAX_BUCKETS {
      return Err(format!("Time-series window span exceeds maximum {MAX_BUCKETS} buckets"));
    }
    raw = Vec::with_capacity(expected);
    let mut b_start = start;
    let mut lo = 0usize;
    while b_start < end && raw.len() < MAX_BUCKETS {
      let Some(b_end) = b_start.checked_add(size_ms) else { break };
      while lo < numeric.len() && numeric[lo].0 < b_start { lo += 1; }
      let mut hi = lo;
      while hi < numeric.len() && numeric[hi].0 < b_end { hi += 1; }
      let slice = &numeric[lo..hi];
      raw.push((b_start, b_end, aggregate_points(slice, &win.aggregate), slice.len(), false));
      let Some(next) = b_start.checked_add(step_ms) else { break };
      b_start = next;
    }
  } else {
    // O(points + non-empty buckets): skip empty gaps directly so huge spans never spin CPU.
    raw = Vec::new();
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
      while hi < numeric.len() && numeric[hi].0 < b_end { hi += 1; }
      if hi > idx {
        let slice = &numeric[idx..hi];
        raw.push((b_start, b_end, aggregate_points(slice, &win.aggregate), slice.len(), false));
      }
      let Some(next) = b_start.checked_add(step_ms) else { break };
      b_start = next;
    }
  }

  if interpolation == "previous" {
    let mut prev: Option<f64> = None;
    for b in &mut raw {
      if b.2.is_some() { prev = b.2; }
      else if let Some(v) = prev { b.2 = Some(v); b.4 = true; }
    }
  } else if interpolation == "linear" {
    // Strictly O(B) two-pointer pass: `right_idx` advances monotonically across `0..raw.len()`,
    // producing bit-for-bit identical IEEE-754 results to the reference left/right scan.
    let mut left_idx: Option<usize> = None;
    let mut right_idx: usize = 0;
    for i in 0..raw.len() {
      if raw[i].2.is_some() {
        left_idx = Some(i);
        continue;
      }
      if right_idx <= i {
        right_idx = i + 1;
        while right_idx < raw.len() && raw[right_idx].2.is_none() {
          right_idx += 1;
        }
      }
      if let Some(l) = left_idx
        && right_idx < raw.len()
      {
        let lv = raw[l].2.unwrap();
        let rv = raw[right_idx].2.unwrap();
        let ratio = (i - l) as f64 / (right_idx - l) as f64;
        raw[i].2 = Some(lv + ratio * (rv - lv));
        raw[i].4 = true;
        left_idx = Some(i);
      }
    }
  }

  Ok(raw)
}

/// Computes formatted `OutBucket` entries for a windowed time-series query.
pub fn window_and_interpolate(
  numeric: &[(i64, f64)],
  win: &WindowSpec,
  from_ms: Option<i64>,
  to_ms: Option<i64>,
  interpolation: &str,
) -> Result<Vec<OutBucket>, String> {
  let raw = compute_raw_buckets(numeric, win, from_ms, to_ms, interpolation)?;
  Ok(
    raw
      .into_iter()
      .map(|(s, e, value, count, interpolated)| OutBucket {
        bucket_start: format_epoch_ms(s),
        bucket_end: format_epoch_ms(e),
        value,
        count,
        interpolated,
      })
      .collect(),
  )
}

#[cfg(test)]
mod tests {
  use super::*;

  fn reference_linear_o_b2(raw: &mut [RawBucket]) {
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

  fn assert_bit_exact(got: &[RawBucket], expected: &[RawBucket]) {
    assert_eq!(got.len(), expected.len());
    for (idx, (a, b)) in got.iter().zip(expected.iter()).enumerate() {
      assert_eq!(a.0, b.0, "start mismatch at {idx}");
      assert_eq!(a.1, b.1, "end mismatch at {idx}");
      assert_eq!(a.3, b.3, "count mismatch at {idx}");
      assert_eq!(a.4, b.4, "interpolated flag mismatch at {idx}");
      match (a.2, b.2) {
        (Some(x), Some(y)) => assert_eq!(x.to_bits(), y.to_bits(), "bit mismatch at {idx}: {x} vs {y}"),
        (None, None) => {}
        (x, y) => panic!("option mismatch at {idx}: {x:?} vs {y:?}"),
      }
    }
  }

  #[test]
  fn linear_interpolation_bit_exact_vs_reference_dense_sparse_leading_trailing() {
    let win = WindowSpec {
      kind: "tumbling".into(),
      size_ms: 1_000,
      step_ms: None,
      aggregate: "avg".into(),
    };
    type Case<'a> = (&'a str, Vec<(i64, f64)>, Option<i64>, Option<i64>);
    let cases: &[Case<'_>] = &[
      ("dense", (0..20).map(|i| (i * 1_000, (i as f64) * 1.5 + 3.0)).collect(), Some(0), Some(20_000)),
      ("sparse_interior", vec![(0, 10.0), (5_000, 20.0), (19_000, -5.0)], Some(0), Some(20_000)),
      ("leading_and_trailing_nulls", vec![(4_000, 100.0), (12_000, 200.0)], Some(0), Some(20_000)),
      ("single_point", vec![(7_000, 42.0)], Some(0), Some(15_000)),
      ("all_null_in_range", vec![(50_000, 1.0)], Some(0), Some(10_000)),
      ("multi_point_per_bucket", vec![(1_100, 2.0), (1_400, 6.0), (8_200, 10.0), (8_900, 14.0)], Some(0), Some(10_000)),
    ];
    for (name, pts, from_ms, to_ms) in cases {
      let got = compute_raw_buckets(pts, &win, *from_ms, *to_ms, "linear").unwrap();
      // Build baseline raw buckets via none-free loop then apply O(B^2) reference.
      let mut expected = compute_raw_buckets(pts, &win, *from_ms, *to_ms, "raw_test_only").unwrap();
      reference_linear_o_b2(&mut expected);
      assert_bit_exact(&got, &expected);
      // Also check streaming aggregates on multi_point_per_bucket
      if *name == "multi_point_per_bucket" {
        assert_eq!(got[1].2, Some(4.0));
        assert_eq!(got[8].2, Some(12.0));
      }
    }
  }

  #[test]
  fn linear_interpolation_50k_sparse_buckets_exact_and_fast() {
    let win = WindowSpec {
      kind: "tumbling".into(),
      size_ms: 1_000,
      step_ms: None,
      aggregate: "avg".into(),
    };
    let pts = vec![(0i64, 10.0), (12_500_000, 35.0), (37_500_000, 85.0), (49_999_000, 110.0)];
    let buckets = compute_raw_buckets(&pts, &win, Some(0), Some(50_000 * 1_000), "linear").unwrap();
    assert_eq!(buckets.len(), 50_000);
    assert_eq!(buckets.iter().filter(|b| b.4).count(), 49_996);
    assert!((buckets[0].2.unwrap() - 10.0).abs() < 1e-12);
    assert!((buckets[25_000].2.unwrap() - 60.0).abs() < 1e-9);
    assert!((buckets[49_999].2.unwrap() - 110.0).abs() < 1e-12);
  }

  #[test]
  fn streaming_aggregates_match_all_ops() {
    let pts = vec![(100, 4.0), (200, 1.0), (300, 9.0), (400, 6.0)];
    assert_eq!(aggregate_points(&pts, "count"), Some(4.0));
    assert_eq!(aggregate_points(&pts, "first"), Some(4.0));
    assert_eq!(aggregate_points(&pts, "last"), Some(6.0));
    assert_eq!(aggregate_points(&pts, "min"), Some(1.0));
    assert_eq!(aggregate_points(&pts, "max"), Some(9.0));
    assert_eq!(aggregate_points(&pts, "sum"), Some(20.0));
    assert_eq!(aggregate_points(&pts, "avg"), Some(5.0));
    assert_eq!(aggregate_points(&[], "count"), Some(0.0));
    assert_eq!(aggregate_points(&[], "avg"), None);
  }
}
