//! Canonical reference key formatting, zero-allocation JSON string tie-break comparison,
//! SQL identifier quoting, float ordering, and streaming FNV-1a 64-bit hashing.

use std::cmp::Ordering;

pub const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
pub const FNV1A_PRIME: u64 = 0x0000_0100_0000_01b3;

#[inline]
pub fn needs_json_escape(s: &str) -> bool {
  s.bytes().any(|b| b < 0x20 || b == b'"' || b == b'\\')
}

/// Appends the exact `serde_json::to_string(s)` representation into `buf` without intermediate
/// allocation when `s` contains no JSON-escaped bytes (`< 0x20`, `"`, `\`).
#[inline]
pub fn write_json_str(buf: &mut String, s: &str) {
  if !needs_json_escape(s) {
    buf.push('"');
    buf.push_str(s);
    buf.push('"');
  } else {
    buf.push_str(&serde_json::to_string(s).unwrap());
  }
}

/// Writes the canonical reference key (`json(id) + pre_encoded_type`) into a reusable scratch buffer.
/// Exact byte-identical output to `ref_key(kind, id)`.
#[inline]
pub fn write_ref_key_with_encoded_type(buf: &mut String, id: &str, encoded_type: &str) {
  buf.clear();
  write_json_str(buf, id);
  buf.push_str(encoded_type);
}

/// The canonical reference key: `canonical({type,id})` orders by the JSON-encoded id, then the JSON-encoded type.
pub fn ref_key(kind: &str, id: &str) -> String {
  let mut out = String::with_capacity(id.len() + kind.len() + 4);
  write_json_str(&mut out, id);
  write_json_str(&mut out, kind);
  out
}

/// Exact byte-order comparison of `serde_json::to_string(a)` vs `serde_json::to_string(b)` with zero heap allocation
/// for strings containing no JSON-escaped bytes (`< 0x20`, `"`, `\`).
#[inline]
pub fn cmp_json_str(a: &str, b: &str) -> Ordering {
  if a == b {
    return Ordering::Equal;
  }
  if !needs_json_escape(a) && !needs_json_escape(b) {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    let min_len = ab.len().min(bb.len());
    let ord = ab[..min_len].cmp(&bb[..min_len]);
    if ord != Ordering::Equal {
      return ord;
    }
    // One string is a strict prefix of the other: the shorter string's closing `"` (0x22)
    // compares against the longer string's next byte (e.g., ' ' 0x20 < '"' 0x22 < '0' 0x30).
    return if ab.len() < bb.len() {
      b'"'.cmp(&bb[min_len])
    } else {
      ab[min_len].cmp(&b'"')
    };
  }
  serde_json::to_string(a).unwrap().cmp(&serde_json::to_string(b).unwrap())
}

pub fn quote(identifier: &str) -> String {
  format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// Streaming FNV-1a 64-bit hash update: stable across processes and builds.
#[inline]
pub fn fnv1a_update(hash: &mut u64, bytes: &[u8]) {
  let mut h = *hash;
  for &byte in bytes {
    h ^= byte as u64;
    h = h.wrapping_mul(FNV1A_PRIME);
  }
  *hash = h;
}

/// FNV-1a 64-bit hash: stable across processes and builds.
#[inline]
pub fn fnv1a(text: &str) -> u64 {
  let mut h = FNV1A_OFFSET_BASIS;
  fnv1a_update(&mut h, text.as_bytes());
  h
}

/// Compares two finite or non-finite floats identically to Arrow Float64 ordering, normalizing -0.0 to 0.0.
#[inline]
pub fn cmp_f64(a: f64, b: f64) -> Ordering {
  let a = if a == 0.0 { 0.0 } else { a };
  let b = if b == 0.0 { 0.0 } else { b };
  a.total_cmp(&b)
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn ref_key_and_cmp_json_str_match_serde_json_exactly() {
    let samples = [
      "",
      " ",
      "!",
      "\"",
      "#",
      "\\",
      "\n",
      "\t",
      "\u{0000}",
      "\u{001f}",
      "a",
      "a ",
      "a!",
      "a\"",
      "a#",
      "a0",
      "ord-000001",
      "ord-000010",
      "ord-000001 ",
      "ord-000001!",
      "日本語",
      "日本語 ",
      "quote\"inside",
      "slash\\inside",
      "Order",
    ];
    let mut buf = String::new();
    for &kind in &samples {
      let encoded_kind = serde_json::to_string(kind).unwrap();
      for &id in &samples {
        let expected = format!("{}{}", serde_json::to_string(id).unwrap(), encoded_kind);
        assert_eq!(ref_key(kind, id), expected);
        write_ref_key_with_encoded_type(&mut buf, id, &encoded_kind);
        assert_eq!(buf, expected);
      }
    }
    for &a in &samples {
      let ja = serde_json::to_string(a).unwrap();
      for &b in &samples {
        let jb = serde_json::to_string(b).unwrap();
        assert_eq!(
          cmp_json_str(a, b),
          ja.cmp(&jb),
          "mismatch comparing {a:?} vs {b:?} ({ja} vs {jb})"
        );
      }
    }
  }
}
