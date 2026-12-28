//! EIGOS Ontology query kernel.
//!
//! Loads a snapshot of one publication projection from PostgreSQL (or restores it from a Parquet checkpoint) into
//! owner-partitioned per-type object tables and per-link edge tables, follows the commit log incrementally per owner,
//! and executes Object Set, Geospatial (STR R-tree + Haversine/Polygon UDFs), and Time-Series plans on Apache DataFusion.

mod arrow_util;
mod checkpoint;
mod derived;
mod fulltext;
mod funnel;
mod overlay;
mod pg;
mod predicate;
mod query;
mod server;
mod sql;
mod spatial;
mod store;
mod timeseries;
mod types;
mod vector;

#[cfg(test)]
mod tests;

use std::net::SocketAddr;
use std::time::Duration;

use serde_json::json;

use crate::checkpoint::{checkpoints, data_dir};
use crate::funnel::follow;
use crate::server::{router, shutdown, AppState};
use crate::types::kernel_env;

#[tokio::main]
async fn main() {
  // Loopback only: the kernel holds every owner's data of the projection and has no authentication of its own.
  let port: u16 = kernel_env("PORT").and_then(|p| p.parse().ok()).unwrap_or(0);
  let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], port))).await.expect("bind loopback");
  println!("{}", json!({ "event": "kernel_listening", "port": listener.local_addr().unwrap().port() }));

  let state = AppState::new();
  let explicit_poll_ms = kernel_env("POLL_MS").and_then(|v| v.parse::<u64>().ok());
  let poll_ms = explicit_poll_ms.unwrap_or(1000);
  let listener_sweep_ms = kernel_env("LISTENER_SWEEP_MS")
    .and_then(|v| v.parse::<u64>().ok())
    .unwrap_or_else(|| explicit_poll_ms.unwrap_or(15_000));
  if poll_ms > 0 {
    tokio::spawn(follow(
      state.clone(),
      Duration::from_millis(poll_ms),
      Duration::from_millis(listener_sweep_ms.max(poll_ms)),
    ));
  }

  let ckpt_s = kernel_env("CHECKPOINT_S").and_then(|v| v.parse::<u64>().ok()).unwrap_or(300);
  if ckpt_s > 0 && data_dir().is_some() { tokio::spawn(checkpoints(state.clone(), Duration::from_secs(ckpt_s))); }

  let app = router(state.clone());
  axum::serve(listener, app).with_graceful_shutdown(shutdown(state)).await.expect("serve");
}
