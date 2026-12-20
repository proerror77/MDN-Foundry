//! Pure-Rust in-memory inverted BM25 full-text index, tokenizer, scalar evaluators,
//! and Apache DataFusion scalar UDFs (`ft_match`, `ft_phrase`, `ft_prefix`, `ft_score`).
//!
//! Zero external crates beyond `std` and existing Arrow/DataFusion dependencies.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::Arc;

use datafusion::arrow::array::{
  Array, AsArray, BooleanBuilder, Float64Builder, RecordBatch,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
  ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};

use crate::arrow_util::str_at;
use crate::types::{internal, Failure, Kind, TypeDef};

/// Standard Okapi BM25 term-frequency saturation parameter.
pub const DEFAULT_BM25_K1: f64 = 1.2;
/// Standard Okapi BM25 document-length normalization parameter.
pub const DEFAULT_BM25_B: f64 = 0.75;
/// Nominal reference field length used by standalone single-document BM25 (`eval_bm25_single` / SQL `ft_score`).
const SINGLE_DOC_NOMINAL_AVGDL: f64 = 16.0;

#[inline]
fn fold_fullwidth_alnum(c: char) -> Option<char> {
  match c {
    '\u{FF10}'..='\u{FF19}' => char::from_u32((c as u32) - 0xFF10 + ('0' as u32)),
    '\u{FF21}'..='\u{FF3A}' => char::from_u32((c as u32) - 0xFF21 + ('a' as u32)),
    '\u{FF41}'..='\u{FF5A}' => char::from_u32((c as u32) - 0xFF41 + ('a' as u32)),
    _ => None,
  }
}

/// Tokenizes `text` into contiguous runs of Unicode alphanumeric characters (`char::is_alphanumeric()`),
/// lowercased via `to_lowercase()` (with fullwidth ASCII alphanumerics folded to ASCII lowercase/digits).
///
/// Matches `@foundry-ontology`'s JS `NFKC -> toLowerCase -> [\p{L}\p{N}]+` contract and PostgreSQL `'simple'` tsvector.
pub fn tokenize(text: &str) -> Vec<String> {
  let mut tokens = Vec::new();
  let mut current = String::new();
  for c in text.chars() {
    if c.is_ascii_alphanumeric() {
      current.push(c.to_ascii_lowercase());
    } else if let Some(ascii) = fold_fullwidth_alnum(c) {
      current.push(ascii);
    } else if c.is_alphanumeric() {
      for lc in c.to_lowercase() {
        if lc.is_alphanumeric() {
          current.push(lc);
        } else if !current.is_empty() {
          tokens.push(std::mem::take(&mut current));
        }
      }
    } else if !current.is_empty() {
      tokens.push(std::mem::take(&mut current));
    }
  }
  if !current.is_empty() {
    tokens.push(current);
  }
  tokens
}

fn dedup_tokens(tokens: Vec<String>) -> Vec<String> {
  let mut seen = HashSet::with_capacity(tokens.len());
  let mut out = Vec::with_capacity(tokens.len());
  for tok in tokens {
    if seen.insert(tok.clone()) {
      out.push(tok);
    }
  }
  out
}

/// One document occurrence in a term's postings list.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub struct Posting {
  pub doc_id: u32,
  pub batch_idx: u32,
  pub row_idx: u32,
  pub tf: u32,
  pub positions: Vec<u32>,
}

/// Per-column pure-Rust inverted full-text index with positional postings and Okapi BM25 statistics.
#[derive(Clone, Debug, Default)]
pub struct ColumnIndex {
  pub doc_count: u32,
  pub total_len: u64,
  /// Per-document token length, indexed by `doc_id as usize`.
  pub doc_lens: Vec<u32>,
  /// Per-document Arrow `(batch_idx, row_idx)` location, indexed by `doc_id as usize`.
  pub doc_locs: Vec<(u32, u32)>,
  /// Sorted postings map enabling O(log V + K) range scans for `prefix` queries.
  /// Every postings vector is strictly sorted by `doc_id` ascending.
  pub postings: BTreeMap<String, Vec<Posting>>,
}

impl ColumnIndex {
  pub fn new() -> Self {
    Self::default()
  }

  /// Indexes one non-null string value at `(batch_idx, row_idx)` and returns its assigned `doc_id`.
  pub fn index_doc(&mut self, batch_idx: u32, row_idx: u32, text: &str) -> u32 {
    let doc_id = self.doc_count;
    let tokens = tokenize(text);
    let doc_len = tokens.len() as u32;
    self.doc_count += 1;
    self.total_len += doc_len as u64;
    self.doc_lens.push(doc_len);
    self.doc_locs.push((batch_idx, row_idx));

    if tokens.is_empty() {
      return doc_id;
    }

    let mut per_term: HashMap<String, Vec<u32>> = HashMap::new();
    for (pos, tok) in tokens.into_iter().enumerate() {
      per_term.entry(tok).or_default().push(pos as u32);
    }
    for (term, positions) in per_term {
      let tf = positions.len() as u32;
      self.postings.entry(term).or_default().push(Posting {
        doc_id,
        batch_idx,
        row_idx,
        tf,
        positions,
      });
    }
    doc_id
  }

  /// Average document token length (`avgdl`), returning `0.0` when the column index is empty.
  #[inline]
  #[allow(dead_code)]
  pub fn avgdl(&self) -> f64 {
    if self.doc_count == 0 {
      0.0
    } else {
      (self.total_len as f64) / (self.doc_count as f64)
    }
  }

  /// Intersects sorted `doc_id`s across non-empty postings lists (ordered shortest-first).
  fn intersect_postings(lists: &mut [&[Posting]]) -> Vec<u32> {
    if lists.is_empty() {
      return Vec::new();
    }
    lists.sort_unstable_by_key(|list| list.len());
    let mut candidates: Vec<u32> = lists[0].iter().map(|p| p.doc_id).collect();
    for &list in &lists[1..] {
      if candidates.is_empty() {
        break;
      }
      if list.len() > candidates.len().saturating_mul(8) {
        // Gallop / binary-search when `list` is much larger than `candidates`.
        let mut start = 0usize;
        candidates.retain(|&doc_id| {
          match list[start..].binary_search_by_key(&doc_id, |p| p.doc_id) {
            Ok(rel) => {
              start += rel + 1;
              true
            }
            Err(rel) => {
              start += rel;
              false
            }
          }
        });
      } else {
        // Linear two-pointer sorted merge.
        let mut merged = Vec::with_capacity(candidates.len().min(list.len()));
        let (mut i, mut j) = (0usize, 0usize);
        while i < candidates.len() && j < list.len() {
          let a = candidates[i];
          let b = list[j].doc_id;
          match a.cmp(&b) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
              merged.push(a);
              i += 1;
              j += 1;
            }
          }
        }
        candidates = merged;
      }
    }
    candidates
  }

  /// Returns sorted matching `doc_id`s for a `fullText` query (`match_all = true` for `'all'`, `false` for `'any'`).
  pub fn match_full_text_doc_ids(&self, query: &str, match_all: bool) -> Vec<u32> {
    let q_tokens = dedup_tokens(tokenize(query));
    if q_tokens.is_empty() {
      return Vec::new();
    }
    if match_all {
      let mut lists: Vec<&[Posting]> = Vec::with_capacity(q_tokens.len());
      for tok in &q_tokens {
        let Some(list) = self.postings.get(tok) else {
          return Vec::new();
        };
        lists.push(list.as_slice());
      }
      Self::intersect_postings(&mut lists)
    } else {
      let mut seen = HashSet::new();
      for tok in &q_tokens {
        if let Some(list) = self.postings.get(tok) {
          for p in list {
            seen.insert(p.doc_id);
          }
        }
      }
      let mut docs: Vec<u32> = seen.into_iter().collect();
      docs.sort_unstable();
      docs
    }
  }

  /// Returns matching `(batch_idx, row_idx)` locations for a `fullText` query.
  pub fn match_full_text(&self, query: &str, match_all: bool) -> Vec<(u32, u32)> {
    self
      .match_full_text_doc_ids(query, match_all)
      .into_iter()
      .map(|doc_id| self.doc_locs[doc_id as usize])
      .collect()
  }

  /// Returns sorted matching `doc_id`s for an exact consecutive `phrase` query (`pos_k == pos_0 + k`).
  pub fn match_phrase_doc_ids(&self, query: &str) -> Vec<u32> {
    let q_tokens = tokenize(query);
    if q_tokens.is_empty() {
      return Vec::new();
    }
    let mut term_lists: Vec<&[Posting]> = Vec::with_capacity(q_tokens.len());
    for tok in &q_tokens {
      let Some(list) = self.postings.get(tok) else {
        return Vec::new();
      };
      term_lists.push(list.as_slice());
    }
    if q_tokens.len() == 1 {
      return term_lists[0].iter().map(|p| p.doc_id).collect();
    }

    // Intersect unique postings lists to find candidate documents containing every phrase term.
    let mut unique_lists: Vec<&[Posting]> = Vec::with_capacity(q_tokens.len());
    let mut seen_terms: HashSet<&str> = HashSet::with_capacity(q_tokens.len());
    for (tok, &list) in q_tokens.iter().zip(term_lists.iter()) {
      if seen_terms.insert(tok.as_str()) {
        unique_lists.push(list);
      }
    }
    let candidates = Self::intersect_postings(&mut unique_lists);
    if candidates.is_empty() {
      return Vec::new();
    }

    let mut matched = Vec::new();
    for doc_id in candidates {
      let Ok(first_idx) = term_lists[0].binary_search_by_key(&doc_id, |p| p.doc_id) else {
        continue;
      };
      let first_positions = &term_lists[0][first_idx].positions;
      // Resolve the positions slice for each subsequent phrase token in this document once.
      let mut other_positions: Vec<&[u32]> = Vec::with_capacity(term_lists.len() - 1);
      let mut all_found = true;
      for &list in &term_lists[1..] {
        match list.binary_search_by_key(&doc_id, |p| p.doc_id) {
          Ok(idx) => other_positions.push(list[idx].positions.as_slice()),
          Err(_) => {
            all_found = false;
            break;
          }
        }
      }
      if !all_found {
        continue;
      }
      let hit = first_positions.iter().any(|&p0| {
        other_positions
          .iter()
          .enumerate()
          .all(|(offset, pos_list)| pos_list.binary_search(&(p0 + (offset as u32) + 1)).is_ok())
      });
      if hit {
        matched.push(doc_id);
      }
    }
    matched
  }

  /// Returns matching `(batch_idx, row_idx)` locations for an exact consecutive `phrase` query.
  pub fn match_phrase(&self, query: &str) -> Vec<(u32, u32)> {
    self
      .match_phrase_doc_ids(query)
      .into_iter()
      .map(|doc_id| self.doc_locs[doc_id as usize])
      .collect()
  }

  /// Returns sorted matching `doc_id`s for a `prefix` query using O(log V + K) `BTreeMap::range` scans:
  /// every query token must match as a prefix of at least one token in the document.
  pub fn match_prefix_doc_ids(&self, query: &str) -> Vec<u32> {
    let q_tokens = dedup_tokens(tokenize(query));
    if q_tokens.is_empty() {
      return Vec::new();
    }
    let mut acc: Option<HashSet<u32>> = None;
    for pref in &q_tokens {
      let mut hits = HashSet::new();
      for (term, list) in self.postings.range::<str, _>((Bound::Included(pref.as_str()), Bound::Unbounded)) {
        if !term.starts_with(pref.as_str()) {
          break;
        }
        match &acc {
          None => {
            for p in list {
              hits.insert(p.doc_id);
            }
          }
          Some(prev) => {
            for p in list {
              if prev.contains(&p.doc_id) {
                hits.insert(p.doc_id);
              }
            }
          }
        }
      }
      if hits.is_empty() {
        return Vec::new();
      }
      acc = Some(hits);
    }
    let mut docs: Vec<u32> = acc.unwrap_or_default().into_iter().collect();
    docs.sort_unstable();
    docs
  }

  /// Returns matching `(batch_idx, row_idx)` locations for a `prefix` query.
  pub fn match_prefix(&self, query: &str) -> Vec<(u32, u32)> {
    self
      .match_prefix_doc_ids(query)
      .into_iter()
      .map(|doc_id| self.doc_locs[doc_id as usize])
      .collect()
  }

  /// Computes Okapi BM25 relevance score for `doc_id` with default `k1 = 1.2`, `b = 0.75`.
  #[allow(dead_code)]
  pub fn bm25_score(&self, doc_id: u32, query: &str) -> f64 {
    self.bm25_score_with_params(doc_id, query, DEFAULT_BM25_K1, DEFAULT_BM25_B)
  }

  /// Computes Okapi BM25 relevance score for `doc_id` using corpus IDF:
  /// `sum_t ln((N - df + 0.5) / (df + 0.5) + 1.0) * (tf * (k1 + 1)) / (tf + k1 * (1 - b + b * dl / avgdl))`.
  #[allow(dead_code)]
  pub fn bm25_score_with_params(&self, doc_id: u32, query: &str, k1: f64, b: f64) -> f64 {
    if self.doc_count == 0 || (doc_id as usize) >= self.doc_lens.len() {
      return 0.0;
    }
    let q_tokens = dedup_tokens(tokenize(query));
    if q_tokens.is_empty() {
      return 0.0;
    }
    let dl = self.doc_lens[doc_id as usize] as f64;
    if dl == 0.0 {
      return 0.0;
    }
    let n = self.doc_count as f64;
    let avgdl = self.avgdl().max(1.0);
    let len_norm = k1 * (1.0 - b + b * (dl / avgdl));
    let mut score = 0.0;
    for term in &q_tokens {
      let Some(list) = self.postings.get(term) else {
        continue;
      };
      let Ok(idx) = list.binary_search_by_key(&doc_id, |p| p.doc_id) else {
        continue;
      };
      let tf = list[idx].tf as f64;
      let df = list.len() as f64;
      let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();
      let denom = tf + len_norm;
      if denom > 0.0 {
        score += idf * (tf * (k1 + 1.0)) / denom;
      }
    }
    score
  }

  /// Scores all documents matching at least one query token using Okapi BM25,
  /// returning `(doc_id, (batch_idx, row_idx), score)` sorted by score descending, then `doc_id` ascending.
  #[allow(dead_code)]
  pub fn rank_bm25(&self, query: &str, k1: f64, b: f64) -> Vec<(u32, (u32, u32), f64)> {
    if self.doc_count == 0 {
      return Vec::new();
    }
    let q_tokens = dedup_tokens(tokenize(query));
    if q_tokens.is_empty() {
      return Vec::new();
    }
    let n = self.doc_count as f64;
    let avgdl = self.avgdl().max(1.0);
    let mut scores: HashMap<u32, f64> = HashMap::new();
    for term in &q_tokens {
      let Some(list) = self.postings.get(term) else {
        continue;
      };
      let df = list.len() as f64;
      let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();
      for p in list {
        let dl = self.doc_lens[p.doc_id as usize] as f64;
        let tf = p.tf as f64;
        let denom = tf + k1 * (1.0 - b + b * (dl / avgdl));
        if denom > 0.0 {
          *scores.entry(p.doc_id).or_insert(0.0) += idf * (tf * (k1 + 1.0)) / denom;
        }
      }
    }
    let mut ranked: Vec<(u32, (u32, u32), f64)> = scores
      .into_iter()
      .filter(|&(_, s)| s > 0.0)
      .map(|(doc_id, score)| (doc_id, self.doc_locs[doc_id as usize], score))
      .collect();
    ranked.sort_unstable_by(|a, b| b.2.total_cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    ranked
  }
}

/// Per-owner collection of per-column inverted full-text indexes for one object type.
#[derive(Clone, Debug, Default)]
pub struct FullTextIndex {
  pub columns: HashMap<String, ColumnIndex>,
}

impl FullTextIndex {
  #[allow(dead_code)]
  pub fn new() -> Self {
    Self::default()
  }

  #[allow(dead_code)]
  pub fn is_empty(&self) -> bool {
    self.columns.is_empty()
  }

  pub fn column(&self, name: &str) -> Option<&ColumnIndex> {
    self.columns.get(name)
  }

  /// Builds per-column inverted full-text indexes from one owner's Arrow batches for every `Kind::String` column.
  pub fn build_from_batches(def: &TypeDef, batches: &[RecordBatch]) -> Result<Self, Failure> {
    let str_cols: Vec<&str> = def
      .columns
      .iter()
      .filter(|c| c.kind == Kind::String)
      .map(|c| c.name.as_str())
      .collect();
    if str_cols.is_empty() {
      return Ok(Self::default());
    }
    let mut columns: HashMap<String, ColumnIndex> = str_cols
      .iter()
      .map(|&name| (name.to_owned(), ColumnIndex::new()))
      .collect();

    for (b_idx, batch) in batches.iter().enumerate() {
      let n = batch.num_rows();
      if n == 0 {
        continue;
      }
      let batch_idx = u32::try_from(b_idx).map_err(internal)?;
      let schema = batch.schema();
      for &col_name in &str_cols {
        let Ok(col_idx) = schema.index_of(col_name) else {
          continue;
        };
        let col = batch.column(col_idx).as_ref();
        let idx = columns.get_mut(col_name).unwrap();
        for row in 0..n {
          let Some(text) = str_at(col, row)? else {
            continue;
          };
          idx.index_doc(batch_idx, row as u32, text);
        }
      }
    }
    Ok(Self { columns })
  }

  #[allow(dead_code)]
  pub fn match_full_text(&self, column: &str, query: &str, match_all: bool) -> Vec<(u32, u32)> {
    self
      .columns
      .get(column)
      .map(|col| col.match_full_text(query, match_all))
      .unwrap_or_default()
  }

  #[allow(dead_code)]
  pub fn match_phrase(&self, column: &str, query: &str) -> Vec<(u32, u32)> {
    self
      .columns
      .get(column)
      .map(|col| col.match_phrase(query))
      .unwrap_or_default()
  }

  #[allow(dead_code)]
  pub fn match_prefix(&self, column: &str, query: &str) -> Vec<(u32, u32)> {
    self
      .columns
      .get(column)
      .map(|col| col.match_prefix(query))
      .unwrap_or_default()
  }

  #[allow(dead_code)]
  pub fn bm25_score(&self, column: &str, doc_id: u32, query: &str) -> f64 {
    self
      .columns
      .get(column)
      .map(|col| col.bm25_score(doc_id, query))
      .unwrap_or(0.0)
  }
}

// ---------------------------------------------------------------------------
// Standalone scalar evaluators (used for delta, Scenario overlay, multi-scope, and SQL UDFs)
// ---------------------------------------------------------------------------

fn eval_full_text_tokens(text: &str, q_tokens: &[String], match_all: bool) -> bool {
  if q_tokens.is_empty() {
    return false;
  }
  let doc_tokens = tokenize(text);
  if doc_tokens.is_empty() {
    return false;
  }
  let doc_set: HashSet<&str> = doc_tokens.iter().map(String::as_str).collect();
  if match_all {
    q_tokens.iter().all(|qt| doc_set.contains(qt.as_str()))
  } else {
    q_tokens.iter().any(|qt| doc_set.contains(qt.as_str()))
  }
}

fn eval_phrase_tokens(text: &str, q_tokens: &[String]) -> bool {
  if q_tokens.is_empty() {
    return false;
  }
  let doc_tokens = tokenize(text);
  if doc_tokens.len() < q_tokens.len() {
    return false;
  }
  doc_tokens.windows(q_tokens.len()).any(|w| w == q_tokens)
}

fn eval_prefix_tokens(text: &str, q_tokens: &[String]) -> bool {
  if q_tokens.is_empty() {
    return false;
  }
  let doc_tokens = tokenize(text);
  if doc_tokens.is_empty() {
    return false;
  }
  q_tokens
    .iter()
    .all(|qt| doc_tokens.iter().any(|dt| dt.starts_with(qt.as_str())))
}

fn eval_bm25_single_tokens(text: &str, unique_q: &[String]) -> f64 {
  if unique_q.is_empty() {
    return 0.0;
  }
  let doc_tokens = tokenize(text);
  if doc_tokens.is_empty() {
    return 0.0;
  }
  let dl = doc_tokens.len() as f64;
  let mut tf_map: HashMap<&str, u32> = HashMap::new();
  for tok in &doc_tokens {
    *tf_map.entry(tok.as_str()).or_insert(0) += 1;
  }
  let k1 = DEFAULT_BM25_K1;
  let b = DEFAULT_BM25_B;
  let len_norm = k1 * (1.0 - b + b * (dl / SINGLE_DOC_NOMINAL_AVGDL));
  let mut raw_score = 0.0;
  let mut matched_terms = 0usize;
  for qt in unique_q {
    if let Some(&tf_u32) = tf_map.get(qt.as_str()) {
      matched_terms += 1;
      let tf = tf_u32 as f64;
      raw_score += (tf * (k1 + 1.0)) / (tf + len_norm);
    }
  }
  if matched_terms == 0 {
    return 0.0;
  }
  let coverage = (matched_terms as f64) / (unique_q.len() as f64);
  raw_score * (0.5 + 0.5 * coverage)
}

/// Standalone `fullText` evaluation: `'all'` requires every query token present; `'any'` requires >=1 token present.
#[allow(dead_code)]
pub fn eval_full_text(text: &str, query: &str, match_all: bool) -> bool {
  let q_tokens = dedup_tokens(tokenize(query));
  eval_full_text_tokens(text, &q_tokens, match_all)
}

/// Standalone `phrase` evaluation: exact consecutive token sequence match.
#[allow(dead_code)]
pub fn eval_phrase(text: &str, query: &str) -> bool {
  let q_tokens = tokenize(query);
  eval_phrase_tokens(text, &q_tokens)
}

/// Standalone `prefix` evaluation: every query token matches as a prefix of >=1 token in `text`.
#[allow(dead_code)]
pub fn eval_prefix(text: &str, query: &str) -> bool {
  let q_tokens = dedup_tokens(tokenize(query));
  eval_prefix_tokens(text, &q_tokens)
}

/// Standalone Okapi BM25 / TF-coverage relevance score for a single `(text, query)` pair.
/// Returns `0.0` when `query` has no tokens or matches nothing, and a strictly positive `f64`
/// ranking multi-term, higher-TF, and shorter-field hits higher than weaker hits.
pub fn eval_bm25_single(text: &str, query: &str) -> f64 {
  let unique_q = dedup_tokens(tokenize(query));
  eval_bm25_single_tokens(text, &unique_q)
}

// ---------------------------------------------------------------------------
// DataFusion Scalar UDFs
// ---------------------------------------------------------------------------

fn scalar_str_opt(val: &ScalarValue) -> DfResult<Option<&str>> {
  match val {
    ScalarValue::Null => Ok(None),
    ScalarValue::Utf8(opt) | ScalarValue::LargeUtf8(opt) | ScalarValue::Utf8View(opt) => Ok(opt.as_deref()),
    other => Err(DataFusionError::Execution(format!(
      "Full-text UDF expected string scalar, got {}",
      other.data_type()
    ))),
  }
}

fn array_str_at(array: &dyn Array, i: usize) -> DfResult<Option<&str>> {
  if array.is_null(i) {
    return Ok(None);
  }
  match array.data_type() {
    DataType::Null => Ok(None),
    DataType::Utf8 => Ok(Some(array.as_string::<i32>().value(i))),
    DataType::LargeUtf8 => Ok(Some(array.as_string::<i64>().value(i))),
    DataType::Utf8View => Ok(Some(array.as_string_view().value(i))),
    other => Err(DataFusionError::Execution(format!(
      "Full-text UDF expected string array, got {other:?}"
    ))),
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum FtPredicateMode {
  All,
  Any,
  Phrase,
  Prefix,
}

impl FtPredicateMode {
  fn parse(s: &str) -> DfResult<Self> {
    match s {
      "all" => Ok(Self::All),
      "any" => Ok(Self::Any),
      "phrase" => Ok(Self::Phrase),
      "prefix" => Ok(Self::Prefix),
      other => Err(DataFusionError::Execution(format!(
        "Unsupported ft_match mode '{other}'; expected 'all', 'any', 'phrase', or 'prefix'"
      ))),
    }
  }

  fn eval_tokens(self, text: &str, q_tokens: &[String]) -> bool {
    match self {
      Self::All => eval_full_text_tokens(text, q_tokens, true),
      Self::Any => eval_full_text_tokens(text, q_tokens, false),
      Self::Phrase => eval_phrase_tokens(text, q_tokens),
      Self::Prefix => eval_prefix_tokens(text, q_tokens),
    }
  }
}

/// 1-argument predicate UDF bound to a pre-tokenized query (`PartialEq`/`Eq`/`Hash` include mode & tokens for CSE safety).
#[derive(Debug, PartialEq, Eq, Hash)]
struct FtPredicateUdf {
  name: &'static str,
  mode: FtPredicateMode,
  q_tokens: Vec<String>,
  signature: Signature,
}

impl FtPredicateUdf {
  fn new(name: &'static str, mode: FtPredicateMode, query: &str) -> Self {
    let q_tokens = match mode {
      FtPredicateMode::Phrase => tokenize(query),
      FtPredicateMode::All | FtPredicateMode::Any | FtPredicateMode::Prefix => dedup_tokens(tokenize(query)),
    };
    Self {
      name,
      mode,
      q_tokens,
      signature: Signature::string(1, Volatility::Immutable),
    }
  }
}

impl ScalarUDFImpl for FtPredicateUdf {
  fn name(&self) -> &str {
    self.name
  }

  fn signature(&self) -> &Signature {
    &self.signature
  }

  fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
    Ok(DataType::Boolean)
  }

  fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
    if args.args.len() != 1 {
      return Err(DataFusionError::Execution(format!(
        "{} expects 1 argument, got {}",
        self.name,
        args.args.len()
      )));
    }
    match &args.args[0] {
      ColumnarValue::Scalar(s) => {
        let out = scalar_str_opt(s)?.map(|text| self.mode.eval_tokens(text, &self.q_tokens));
        Ok(ColumnarValue::Scalar(ScalarValue::Boolean(out)))
      }
      ColumnarValue::Array(arr) => {
        let mut builder = BooleanBuilder::with_capacity(arr.len());
        for i in 0..arr.len() {
          match array_str_at(arr.as_ref(), i)? {
            Some(text) => builder.append_value(self.mode.eval_tokens(text, &self.q_tokens)),
            None => builder.append_null(),
          }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
      }
    }
  }
}

/// Predicate scalar UDF for `Predicate::FullText` (`match_all = true` for `'all'`, `false` for `'any'`).
pub fn ft_match_udf(query: String, match_all: bool) -> ScalarUDF {
  let mode = if match_all { FtPredicateMode::All } else { FtPredicateMode::Any };
  let name = if match_all { "ft_match_all" } else { "ft_match_any" };
  ScalarUDF::from(FtPredicateUdf::new(name, mode, &query))
}

/// Predicate scalar UDF for `Predicate::Phrase`.
pub fn ft_phrase_udf(query: String) -> ScalarUDF {
  ScalarUDF::from(FtPredicateUdf::new("ft_phrase", FtPredicateMode::Phrase, &query))
}

/// Predicate scalar UDF for `Predicate::Prefix`.
pub fn ft_prefix_udf(query: String) -> ScalarUDF {
  ScalarUDF::from(FtPredicateUdf::new("ft_prefix", FtPredicateMode::Prefix, &query))
}

/// SQL scalar UDF `ft_match(text, query [, mode]) -> Boolean`.
/// Propagates SQL `NULL` whenever any argument is `NULL` (so masked cells return `NULL` and fail `WHERE` cleanly).
#[derive(Debug, PartialEq, Eq, Hash)]
struct SqlFtMatchUdf {
  signature: Signature,
}

impl SqlFtMatchUdf {
  fn new() -> Self {
    Self {
      signature: Signature::one_of(
        vec![TypeSignature::String(2), TypeSignature::String(3)],
        Volatility::Immutable,
      ),
    }
  }
}

impl ScalarUDFImpl for SqlFtMatchUdf {
  fn name(&self) -> &str {
    "ft_match"
  }

  fn signature(&self) -> &Signature {
    &self.signature
  }

  fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
    Ok(DataType::Boolean)
  }

  fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
    let n_args = args.args.len();
    if n_args != 2 && n_args != 3 {
      return Err(DataFusionError::Execution(format!(
        "ft_match expects 2 or 3 arguments, got {n_args}"
      )));
    }

    // Fast path: all scalar inputs.
    let all_scalar = args.args.iter().all(|v| matches!(v, ColumnarValue::Scalar(_)));
    if all_scalar {
      let text = match &args.args[0] {
        ColumnarValue::Scalar(s) => scalar_str_opt(s)?,
        _ => unreachable!(),
      };
      let query = match &args.args[1] {
        ColumnarValue::Scalar(s) => scalar_str_opt(s)?,
        _ => unreachable!(),
      };
      let mode_opt = if n_args == 3 {
        match &args.args[2] {
          ColumnarValue::Scalar(s) => match scalar_str_opt(s)? {
            Some(m) => Some(FtPredicateMode::parse(m)?),
            None => return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None))),
          },
          _ => unreachable!(),
        }
      } else {
        Some(FtPredicateMode::All)
      };
      let res = match (text, query, mode_opt) {
        (Some(t), Some(q), Some(mode)) => {
          let tokens = match mode {
            FtPredicateMode::Phrase => tokenize(q),
            _ => dedup_tokens(tokenize(q)),
          };
          Some(mode.eval_tokens(t, &tokens))
        }
        _ => None,
      };
      return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(res)));
    }

    let n_rows = args.number_rows;

    // Fast path: constant query + constant mode (common SQL `WHERE ft_match(col, 'foo bar')` case).
    let const_mode: Option<Option<FtPredicateMode>> = if n_args == 2 {
      Some(Some(FtPredicateMode::All))
    } else if let ColumnarValue::Scalar(s) = &args.args[2] {
      match scalar_str_opt(s)? {
        Some(m) => Some(Some(FtPredicateMode::parse(m)?)),
        None => Some(None),
      }
    } else {
      None
    };

    if let (ColumnarValue::Array(text_arr), ColumnarValue::Scalar(q_scalar), Some(mode_opt)) =
      (&args.args[0], &args.args[1], const_mode)
    {
      let Some(mode) = mode_opt else {
        return Ok(ColumnarValue::Array(Arc::new(
          datafusion::arrow::array::BooleanArray::new_null(n_rows),
        )));
      };
      let Some(q_str) = scalar_str_opt(q_scalar)? else {
        return Ok(ColumnarValue::Array(Arc::new(
          datafusion::arrow::array::BooleanArray::new_null(n_rows),
        )));
      };
      let q_tokens = match mode {
        FtPredicateMode::Phrase => tokenize(q_str),
        _ => dedup_tokens(tokenize(q_str)),
      };
      let mut builder = BooleanBuilder::with_capacity(text_arr.len());
      for i in 0..text_arr.len() {
        match array_str_at(text_arr.as_ref(), i)? {
          Some(t) => builder.append_value(mode.eval_tokens(t, &q_tokens)),
          None => builder.append_null(),
        }
      }
      return Ok(ColumnarValue::Array(Arc::new(builder.finish())));
    }

    // General path: expand arguments to arrays of length `n_rows`.
    let text_arr = args.args[0].clone().into_array(n_rows)?;
    let query_arr = args.args[1].clone().into_array(n_rows)?;
    let mode_arr = if n_args == 3 {
      Some(args.args[2].clone().into_array(n_rows)?)
    } else {
      None
    };

    let mut builder = BooleanBuilder::with_capacity(n_rows);
    for i in 0..n_rows {
      let t_opt = array_str_at(text_arr.as_ref(), i)?;
      let q_opt = array_str_at(query_arr.as_ref(), i)?;
      let m_opt = match &mode_arr {
        Some(arr) => match array_str_at(arr.as_ref(), i)? {
          Some(m) => Some(FtPredicateMode::parse(m)?),
          None => None,
        },
        None => Some(FtPredicateMode::All),
      };
      match (t_opt, q_opt, m_opt) {
        (Some(t), Some(q), Some(mode)) => {
          let tokens = match mode {
            FtPredicateMode::Phrase => tokenize(q),
            _ => dedup_tokens(tokenize(q)),
          };
          builder.append_value(mode.eval_tokens(t, &tokens));
        }
        _ => builder.append_null(),
      }
    }
    Ok(ColumnarValue::Array(Arc::new(builder.finish())))
  }
}

/// SQL scalar UDF `ft_score(text, query) -> Float64`.
/// Returns `NULL` if either argument is `NULL`, `0.0` if query has no tokens or no matches,
/// and a positive Okapi BM25 / TF-coverage score otherwise.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SqlFtScoreUdf {
  signature: Signature,
}

impl SqlFtScoreUdf {
  fn new() -> Self {
    Self {
      signature: Signature::string(2, Volatility::Immutable),
    }
  }
}

impl ScalarUDFImpl for SqlFtScoreUdf {
  fn name(&self) -> &str {
    "ft_score"
  }

  fn signature(&self) -> &Signature {
    &self.signature
  }

  fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
    Ok(DataType::Float64)
  }

  fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
    if args.args.len() != 2 {
      return Err(DataFusionError::Execution(format!(
        "ft_score expects 2 arguments, got {}",
        args.args.len()
      )));
    }
    match (&args.args[0], &args.args[1]) {
      (ColumnarValue::Scalar(ts), ColumnarValue::Scalar(qs)) => {
        let out = match (scalar_str_opt(ts)?, scalar_str_opt(qs)?) {
          (Some(t), Some(q)) => Some(eval_bm25_single(t, q)),
          _ => None,
        };
        Ok(ColumnarValue::Scalar(ScalarValue::Float64(out)))
      }
      (ColumnarValue::Array(text_arr), ColumnarValue::Scalar(qs)) => {
        let Some(q_str) = scalar_str_opt(qs)? else {
          return Ok(ColumnarValue::Array(Arc::new(
            datafusion::arrow::array::Float64Array::new_null(text_arr.len()),
          )));
        };
        let unique_q = dedup_tokens(tokenize(q_str));
        let mut builder = Float64Builder::with_capacity(text_arr.len());
        for i in 0..text_arr.len() {
          match array_str_at(text_arr.as_ref(), i)? {
            Some(t) => builder.append_value(eval_bm25_single_tokens(t, &unique_q)),
            None => builder.append_null(),
          }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
      }
      _ => {
        let n_rows = args.number_rows;
        let text_arr = args.args[0].clone().into_array(n_rows)?;
        let query_arr = args.args[1].clone().into_array(n_rows)?;
        let mut builder = Float64Builder::with_capacity(n_rows);
        for i in 0..n_rows {
          match (array_str_at(text_arr.as_ref(), i)?, array_str_at(query_arr.as_ref(), i)?) {
            (Some(t), Some(q)) => builder.append_value(eval_bm25_single(t, q)),
            _ => builder.append_null(),
          }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
      }
    }
  }
}

/// Returns the DataFusion SQL scalar UDF `ft_match(text, query [, mode]) -> Boolean`.
pub fn sql_ft_match_udf() -> ScalarUDF {
  ScalarUDF::from(SqlFtMatchUdf::new())
}

/// Returns the DataFusion SQL scalar UDF `ft_score(text, query) -> Float64`.
pub fn sql_ft_score_udf() -> ScalarUDF {
  ScalarUDF::from(SqlFtScoreUdf::new())
}
