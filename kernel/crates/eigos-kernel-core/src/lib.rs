//! Pure-Rust, DataFusion-free core algorithms for the EIGOS query kernel:
//! - STR R-tree geospatial indexing and exact Haversine / BBox / GeoJSON polygon evaluation (`spatial`)
//! - O(B) time-series windowing, streaming aggregation, and linear/previous interpolation (`timeseries`)
//! - Zero-allocation canonical reference key encoding, JSON string ordering, and FNV-1a hashing (`key`)

pub mod key;
pub mod spatial;
pub mod timeseries;
