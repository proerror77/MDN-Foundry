//! The EIGOS function host (F1). It runs user Functions compiled to WebAssembly components of the world
//! `eigos:function/handler@0.2.0` in `wit/handler.wit`, whose one export is
//! `invoke: func(input: string) -> result<string, failure>`.
//!
//! - **Calls:** each call runs asynchronously in a fresh store within the limits the caller gives, capped by the
//!   host's maxima:
//!   - fuel for compute;
//!   - memory, summed over all of the component's memories;
//!   - a deadline, enforced by cooperative epoch interruption and async timeouts across callbacks;
//!   - the input and output sizes.
//! - **Concurrency:** CPU-bound WASM execution is bounded by `compute_slots` (`EIGOS_FUNCTION_HOST_SLOTS`), while
//!   awaiting runtime callbacks releases the compute slot and re-acquires it before resuming WASM, allowing many
//!   I/O-bound calls to progress concurrently up to `call_slots` (`EIGOS_FUNCTION_HOST_MAX_CALLS`).
//! - **Components:** uploaded once, checked, precompiled and kept by SHA-256 in a bounded LRU cache (default 64)
//!   protected by per-SHA-256 singleflight locks, and persisted on disk when a data directory is set.
//! - **Imports:** a component may import only command-line I/O, clocks, randomness, streams, a filesystem with
//!   nothing opened, and the declared EIGOS interfaces. One that imports sockets, HTTP or anything else is refused.
//!
//! The host listens on the loopback interface only. It holds no credentials and no Ontology data: the runtime sends
//! it inputs that it has validated for the caller, and validates every output against the Function's contract.

mod cache;
mod callback_pool;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use cache::{KeyLocks, LruCache};
use callback_pool::{CallbackError, CallbackPool};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio::task::JoinSet;
use wasmtime::component::{Component, Linker, ResourceTable};
use wasmtime::{
    Config, Engine, InstanceAllocationStrategy, PoolingAllocationConfig, ResourceLimiter, Store, Trap, UpdateDeadline,
};
use wasmtime_wasi::p2::pipe::MemoryOutputPipe;
use wasmtime_wasi::{WasiCtx, WasiCtxBuilder, WasiCtxView, WasiView};

mod world {
    wasmtime::component::bindgen!({
        world: "handler",
        path: "wit",
        imports: { default: async | trappable },
        exports: { default: async },
    });
}
use world::HandlerPre;
use world::eigos::function::types::Failure;

/// Protocol 1 runs components, 2 adds Ontology callbacks, 3 adds declared HTTP Sources, 4 adds models and streamed output,
/// and 5 adds Ontology time-series reads (`read-time-series`).
const PROTOCOL: u32 = 5;
const WORLD: &str = "eigos:function/handler@0.2.0";
/// Default capacity of the in-memory precompiled component LRU cache.
const DEFAULT_COMPONENTS: usize = 64;
/// Default maximum concurrent Cranelift WASM compilations.
const DEFAULT_COMPILE_SLOTS: usize = 2;
/// Default maximum total `.cwasm` bytes persisted in the disk cache directory (2 GiB).
const DEFAULT_MAX_DISK_BYTES: u64 = 2 << 30;
/// The most a callback answer may hold.
const MAX_CALLBACK: usize = 16 << 20;
/// The host's maxima for the limits a call may ask for.
const MAX_FUEL: u64 = 200_000_000_000;
const MAX_MEMORY_MB: u64 = 512;
const MAX_DEADLINE_MS: u64 = 30_000;
const MAX_INPUT: usize = 1 << 20;
const MAX_OUTPUT: usize = 1 << 20;
const MAX_COMPONENT: usize = 16 << 20;
const MAX_BATCH_INPUTS: usize = 512;
const MAX_BATCH_BYTES: usize = 16 << 20;
/// Table elements a call may create, over all of its tables.
const MAX_TABLE_ELEMENTS: usize = 1 << 20;
/// Standard error a call may write; the stream is closed beyond it.
const STDERR_BYTES: usize = 64 << 10;
/// How often the epoch advances, which is the granularity of cooperative yields and deadlines.
const EPOCH_MS: u64 = 10;
/// The WASI interfaces a component may import, by package prefix.
const ALLOWED_IMPORTS: &[&str] = &[
    "wasi:cli/",
    "wasi:clocks/",
    "wasi:random/",
    "wasi:io/",
    "wasi:filesystem/",
    "eigos:function/",
    "eigos:http/outgoing@0.1.0",
    "eigos:models/language-model@0.1.0",
];

type Refusal = (StatusCode, Json<Value>);
fn refuse(status: StatusCode, message: impl ToString) -> Refusal {
    (status, Json(json!({ "error": message.to_string() })))
}

#[derive(Default)]
struct Metrics {
    active_calls: AtomicU64,
    in_flight_callbacks: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    slot_wait_us_total: AtomicU64,
}

impl Metrics {
    fn add_slot_wait(&self, elapsed: Duration) {
        let micros = elapsed.as_micros().min(u64::MAX as u128) as u64;
        if micros > 0 {
            self.slot_wait_us_total.fetch_add(micros, Ordering::Relaxed);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AllocatorKind {
    Pooling,
    OnDemand,
}

impl AllocatorKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pooling => "pooling",
            Self::OnDemand => "ondemand",
        }
    }
}

#[derive(Default)]
struct EpochState {
    active: u64,
    shutdown: bool,
}

#[derive(Default)]
struct EpochTicker {
    state: Mutex<EpochState>,
    wake: Condvar,
    ticks: AtomicU64,
}

impl EpochTicker {
    fn enter(&self, active_calls: &AtomicU64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.active += 1;
        active_calls.store(state.active, Ordering::Relaxed);
        if state.active == 1 {
            self.wake.notify_one();
        }
    }

    fn exit(&self, active_calls: &AtomicU64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.active = state.active.saturating_sub(1);
        active_calls.store(state.active, Ordering::Relaxed);
    }

    fn shutdown(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.shutdown = true;
        self.wake.notify_all();
    }
}

struct ActiveCallGuard<'a> {
    ticker: &'a EpochTicker,
    active_calls: &'a AtomicU64,
}

impl<'a> ActiveCallGuard<'a> {
    fn new(ticker: &'a EpochTicker, active_calls: &'a AtomicU64) -> Self {
        ticker.enter(active_calls);
        Self { ticker, active_calls }
    }
}

impl Drop for ActiveCallGuard<'_> {
    fn drop(&mut self) {
        self.ticker.exit(self.active_calls);
    }
}

struct CounterGuard<'a>(&'a AtomicU64);
impl<'a> CounterGuard<'a> {
    fn new(counter: &'a AtomicU64) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}
impl Drop for CounterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One call's store data: WASI with no network, no environment and nothing opened, the call's limits,
/// its compute permit (released while awaiting callbacks), and the runtime's loopback callback.
struct Call {
    wasi: WasiCtx,
    table: ResourceTable,
    limiter: Limiter,
    callback: Option<Callback>,
    deadline: Instant,
    callbacks: Arc<CallbackPool>,
    compute_slots: Arc<Semaphore>,
    compute_permit: Option<OwnedSemaphorePermit>,
    metrics: Arc<Metrics>,
}

/// The runtime's endpoint for one call: on the loopback interface, with a token that names the call.
#[derive(Clone)]
struct Callback {
    port: u16,
    path: String,
    token: String,
}

#[derive(Serialize)]
struct CallbackRequest<'a, A: Serialize + ?Sized> {
    token: &'a str,
    operation: &'a str,
    arguments: &'a A,
}

#[derive(Deserialize)]
struct CallbackEnvelope<'a> {
    #[serde(borrow, default)]
    result: Option<&'a RawValue>,
    #[serde(borrow, default)]
    error: Option<&'a RawValue>,
}

/// Parses a runtime callback HTTP JSON response without materializing a `serde_json::Value` tree for `result`.
fn parse_callback_envelope(response: &str) -> Result<Option<String>, Failure> {
    let failure = |code: &str, message: String| Failure { code: code.into(), message };
    let envelope: CallbackEnvelope<'_> = match serde_json::from_str(response) {
        Ok(env) => env,
        Err(_) => return Err(failure("unavailable", "The runtime answered malformed JSON".into())),
    };
    if let Some(err_raw) = envelope.error {
        let error = serde_json::from_str::<Value>(err_raw.get()).unwrap_or(Value::Null);
        return Err(failure(
            error["code"].as_str().unwrap_or("failed"),
            error["message"].as_str().unwrap_or_default().to_string(),
        ));
    }
    Ok(match envelope.result {
        None => None,
        Some(raw) => {
            let text = raw.get();
            if text.trim() == "null" { None } else { Some(text.to_owned()) }
        }
    })
}

impl Call {
    /// Asks the runtime to run an Ontology operation for this call. Releases the CPU compute slot while
    /// awaiting the callback and re-acquires it before returning to WASM, strictly respecting `deadline`.
    async fn ontology<A: Serialize + Sync + ?Sized>(
        &mut self,
        operation: &str,
        arguments: &A,
    ) -> wasmtime::Result<Result<Option<String>, Failure>> {
        if Instant::now() >= self.deadline {
            return Err(Trap::Interrupt.into());
        }
        let failure = |code: &str, message: String| Failure { code: code.into(), message };
        let Some(callback) = &self.callback else {
            return Ok(Err(failure("unavailable", "This call has no Ontology to read".into())));
        };
        let port = callback.port;
        let path = callback.path.clone();
        let body = serde_json::to_string(&CallbackRequest {
            token: &callback.token,
            operation,
            arguments,
        })
        .expect("serialize callback request");

        // Release CPU compute slot during external I/O so other WASM calls can execute concurrently.
        self.compute_permit.take();

        let post_result = {
            let _in_flight = CounterGuard::new(&self.metrics.in_flight_callbacks);
            self.callbacks.post(port, &path, body, self.deadline).await
        };

        if matches!(post_result, Err(CallbackError::Deadline)) || Instant::now() >= self.deadline {
            return Err(Trap::Interrupt.into());
        }

        // Re-acquire a CPU compute slot before resuming WASM execution, strictly bounded by deadline.
        let permit = match self.compute_slots.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => {
                let wait_started = Instant::now();
                let wait_outcome = tokio::time::timeout_at(
                    tokio::time::Instant::from_std(self.deadline),
                    self.compute_slots.clone().acquire_owned(),
                )
                .await;
                self.metrics.add_slot_wait(wait_started.elapsed());
                wait_outcome
                    .map_err(|_| wasmtime::Error::from(Trap::Interrupt))?
                    .map_err(|e| wasmtime::Error::msg(format!("compute slot closed: {e}")))?
            }
            Err(TryAcquireError::Closed) => {
                return Err(wasmtime::Error::msg("compute slot closed"));
            }
        };
        self.compute_permit = Some(permit);

        if Instant::now() >= self.deadline {
            return Err(Trap::Interrupt.into());
        }

        let response = match post_result {
            Ok(response) => response,
            Err(CallbackError::Deadline) => return Err(Trap::Interrupt.into()),
            Err(CallbackError::Transport(e)) => {
                return Ok(Err(failure("unavailable", format!("The runtime did not answer: {e}"))));
            }
        };

        Ok(parse_callback_envelope(&response))
    }

    async fn required<A: Serialize + Sync + ?Sized>(
        &mut self,
        operation: &str,
        arguments: &A,
    ) -> wasmtime::Result<Result<String, Failure>> {
        match self.ontology(operation, arguments).await? {
            Ok(Some(value)) => Ok(Ok(value)),
            Ok(None) => Ok(Err(Failure {
                code: "unavailable".into(),
                message: format!("{operation} returned nothing"),
            })),
            Err(failure) => Ok(Err(failure)),
        }
    }
}

/// Validates a UTF-8 JSON argument in-place without building a `serde_json::Value` tree.
fn raw_argument<'a>(name: &str, text: &'a str) -> Result<&'a RawValue, Failure> {
    serde_json::from_str::<&'a RawValue>(text)
        .map_err(|e| Failure { code: "invalid".into(), message: format!("{name} is not JSON: {e}") })
}

#[derive(Serialize)]
struct GetArgs<'a> {
    #[serde(rename = "type")]
    object_type: &'a str,
    id: &'a str,
}

#[derive(Serialize)]
struct FollowArgs<'a> {
    object: &'a RawValue,
    link: &'a str,
}

#[derive(Serialize)]
struct QueryArgs<'a> {
    query: &'a RawValue,
}

#[derive(Serialize)]
struct CreateArgs<'a> {
    #[serde(rename = "type")]
    object_type: &'a str,
    id: &'a str,
    properties: &'a RawValue,
}

#[derive(Serialize)]
struct UpdateArgs<'a> {
    object: &'a RawValue,
    properties: &'a RawValue,
}

#[derive(Serialize)]
struct ObjectArgs<'a> {
    object: &'a RawValue,
}

#[derive(Serialize)]
struct LinkArgs<'a> {
    #[serde(rename = "type")]
    link_type: &'a str,
    from: &'a RawValue,
    to: &'a RawValue,
}

#[derive(Serialize)]
struct EmitArgs<'a> {
    chunk: &'a str,
}

#[derive(Serialize)]
struct GenerateArgs<'a> {
    alias: &'a str,
    messages: &'a RawValue,
}

#[derive(Serialize)]
struct EmptyArgs {}

#[derive(Serialize)]
struct OutgoingArgs<'a> {
    request: &'a RawValue,
}

impl world::eigos::function::types::Host for Call {}

impl world::eigos::function::ontology::Host for Call {
    async fn get(&mut self, object_type: String, id: String) -> wasmtime::Result<Result<Option<String>, Failure>> {
        self.ontology("get", &GetArgs { object_type: &object_type, id: &id }).await
    }
    async fn follow(&mut self, object: String, link: String) -> wasmtime::Result<Result<String, Failure>> {
        let object = match raw_argument("object", &object) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        self.required("follow", &FollowArgs { object, link: &link }).await
    }
    async fn query(&mut self, query: String) -> wasmtime::Result<Result<String, Failure>> {
        let query = match raw_argument("query", &query) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        self.required("query", &QueryArgs { query }).await
    }
    async fn evaluate(&mut self, request: String) -> wasmtime::Result<Result<String, Failure>> {
        let request = match raw_argument("request", &request) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        self.required("evaluate", request).await
    }
    async fn aggregate(&mut self, request: String) -> wasmtime::Result<Result<String, Failure>> {
        let request = match raw_argument("request", &request) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        self.required("aggregate", request).await
    }
    async fn read_time_series(&mut self, request: String) -> wasmtime::Result<Result<String, Failure>> {
        let request = match raw_argument("request", &request) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        self.required("readTimeSeries", request).await
    }
    async fn create(&mut self, object_type: String, id: String, properties: String) -> wasmtime::Result<Result<(), Failure>> {
        let properties = match raw_argument("properties", &properties) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        Ok(self.ontology("create", &CreateArgs { object_type: &object_type, id: &id, properties }).await?.map(|_| ()))
    }
    async fn update(&mut self, object: String, properties: String) -> wasmtime::Result<Result<(), Failure>> {
        let object = match raw_argument("object", &object) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        let properties = match raw_argument("properties", &properties) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        Ok(self.ontology("update", &UpdateArgs { object, properties }).await?.map(|_| ()))
    }
    async fn delete(&mut self, object: String) -> wasmtime::Result<Result<(), Failure>> {
        let object = match raw_argument("object", &object) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        Ok(self.ontology("delete", &ObjectArgs { object }).await?.map(|_| ()))
    }
    async fn link(&mut self, link_type: String, from: String, to: String) -> wasmtime::Result<Result<(), Failure>> {
        let from = match raw_argument("from", &from) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        let to = match raw_argument("to", &to) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        Ok(self.ontology("link", &LinkArgs { link_type: &link_type, from, to }).await?.map(|_| ()))
    }
    async fn unlink(&mut self, link_type: String, from: String, to: String) -> wasmtime::Result<Result<(), Failure>> {
        let from = match raw_argument("from", &from) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        let to = match raw_argument("to", &to) { Ok(v) => v, Err(f) => return Ok(Err(f)) };
        Ok(self.ontology("unlink", &LinkArgs { link_type: &link_type, from, to }).await?.map(|_| ()))
    }
}

impl world::eigos::function::streaming::Host for Call {
    async fn emit(&mut self, chunk: String) -> wasmtime::Result<Result<(), Failure>> {
        Ok(self.ontology("emit", &EmitArgs { chunk: &chunk }).await?.map(|_| ()))
    }
}

type ModelFailure = world::eigos::models::language_model::Failure;
fn model_failure(failure: Failure) -> ModelFailure {
    ModelFailure { code: failure.code, message: failure.message }
}

impl world::eigos::models::language_model::Host for Call {
    async fn generate(&mut self, alias: String, messages: String) -> wasmtime::Result<Result<(), ModelFailure>> {
        let messages = match raw_argument("messages", &messages) {
            Ok(v) => v,
            Err(f) => return Ok(Err(model_failure(f))),
        };
        Ok(self
            .ontology("generate", &GenerateArgs { alias: &alias, messages })
            .await?
            .map(|_| ())
            .map_err(model_failure))
    }
    async fn next(&mut self) -> wasmtime::Result<Result<Option<String>, ModelFailure>> {
        match self.ontology("modelNext", &EmptyArgs {}).await? {
            Err(f) => Ok(Err(model_failure(f))),
            Ok(opt) => Ok(opt
                .map(|json| {
                    serde_json::from_str::<String>(&json).map_err(|_| ModelFailure {
                        code: "invalid".into(),
                        message: "Invalid model chunk".into(),
                    })
                })
                .transpose()),
        }
    }
}

impl world::eigos::http::outgoing::Host for Call {
    async fn send(&mut self, request: String) -> wasmtime::Result<Result<String, world::eigos::http::outgoing::Failure>> {
        let request = match raw_argument("request", &request) {
            Ok(v) => v,
            Err(failure) => {
                return Ok(Err(world::eigos::http::outgoing::Failure {
                    code: failure.code,
                    message: failure.message,
                }));
            }
        };
        Ok(self.required("outgoing", &OutgoingArgs { request }).await?.map_err(|failure| {
            world::eigos::http::outgoing::Failure {
                code: failure.code,
                message: failure.message,
            }
        }))
    }
}

impl WasiView for Call {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView { ctx: &mut self.wasi, table: &mut self.table }
    }
}

/// Memory and table limits over everything one call creates. It remembers whether it refused to grow, so that the
/// trap that usually follows reads as running out of memory.
struct Limiter {
    memory: usize,
    memory_used: usize,
    table_elements: usize,
    refused: bool,
}
impl ResourceLimiter for Limiter {
    fn memory_growing(&mut self, current: usize, desired: usize, maximum: Option<usize>) -> wasmtime::Result<bool> {
        // Beyond the memory's own maximum, wasmtime refuses the growth anyway; it is not a limit of the call.
        if maximum.is_some_and(|maximum| desired > maximum) {
            return Ok(false);
        }
        let used = self.memory_used.saturating_sub(current) + desired;
        if used > self.memory {
            self.refused = true;
            return Ok(false);
        }
        self.memory_used = used;
        Ok(true)
    }
    fn table_growing(&mut self, current: usize, desired: usize, maximum: Option<usize>) -> wasmtime::Result<bool> {
        if maximum.is_some_and(|maximum| desired > maximum) {
            return Ok(false);
        }
        let used = self.table_elements.saturating_sub(current) + desired;
        if used > MAX_TABLE_ELEMENTS {
            self.refused = true;
            return Ok(false);
        }
        self.table_elements = used;
        Ok(true)
    }
    fn instances(&self) -> usize { 64 }
    fn tables(&self) -> usize { 64 }
    fn memories(&self) -> usize { 64 }
}

struct Host {
    engine: Engine,
    allocator: AllocatorKind,
    linker: Linker<Call>,
    cache: Mutex<LruCache<Arc<HandlerPre<Call>>>>,
    singleflight: Arc<KeyLocks>,
    callbacks: Arc<CallbackPool>,
    /// Where precompiled components are kept across restarts. Only this host writes it.
    data: Option<PathBuf>,
    max_disk_bytes: u64,
    disk_lock: Mutex<()>,
    /// Bounds concurrent Cranelift WASM component compilations.
    compile_slots: Arc<Semaphore>,
    /// CPU-bound WASM execution slots, released while awaiting external callbacks.
    compute_slots: Arc<Semaphore>,
    /// Total concurrent in-flight calls (CPU + I/O wait), bounding store & fiber memory.
    call_slots: Arc<Semaphore>,
    slot_count: usize,
    ticker: Arc<EpochTicker>,
    metrics: Arc<Metrics>,
}

impl Drop for Host {
    fn drop(&mut self) {
        self.ticker.shutdown();
    }
}
type Shared = Arc<Host>;

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}
fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}
fn is_digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn milliseconds(elapsed: Duration) -> f64 {
    (elapsed.as_secs_f64() * 10_000.0).round() / 10.0
}
fn clip(text: &str, chars: usize) -> String {
    text.chars().take(chars).collect()
}
fn tail(text: &str, chars: usize) -> String {
    text.chars().skip(text.chars().count().saturating_sub(chars)).collect()
}
fn precompiled(dir: &Path, sha256: &str) -> PathBuf {
    dir.join(format!("{sha256}.cwasm"))
}

/// Checks a compiled component: it imports only allowed interfaces and exports `invoke` with the world's type.
fn check(host: &Host, component: &Component) -> Result<(HandlerPre<Call>, Vec<String>), String> {
    let imports: Vec<String> = component
        .component_type()
        .imports(&host.engine)
        .map(|(name, _)| name.to_string())
        .collect();
    if let Some(refused) = imports
        .iter()
        .find(|name| !ALLOWED_IMPORTS.iter().any(|prefix| name.starts_with(prefix)))
    {
        return Err(format!("The component imports {refused}, which Functions may not use"));
    }
    let pre = host
        .linker
        .instantiate_pre(component)
        .map_err(|e| format!("The component cannot be linked: {e:#}"))?;
    let pre = HandlerPre::new(pre).map_err(|e| {
        format!("The component does not export invoke: func(input: string) -> result<string, failure>: {e:#}")
    })?;
    Ok((pre, imports))
}

/// Loads a precompiled component from the data directory. Caller must hold the per-`sha256` singleflight lock.
fn load_from_disk_locked(host: &Host, sha256: &str) -> Option<Arc<HandlerPre<Call>>> {
    let file = precompiled(host.data.as_deref()?, sha256);
    if !file.exists() {
        return None;
    }
    // SAFETY: only this host writes its data directory, and wasmtime refuses files of another build or configuration.
    let loaded = unsafe { Component::deserialize_file(&host.engine, &file) }
        .map_err(|e| e.to_string())
        .and_then(|component| check(host, &component));
    match loaded {
        Ok((pre, _)) => {
            if let Ok(handle) = std::fs::OpenOptions::new().write(true).open(&file) {
                let _ = handle.set_modified(std::time::SystemTime::now());
            }
            let pre = Arc::new(pre);
            host.cache.lock().unwrap().insert(sha256.to_string(), pre.clone());
            Some(pre)
        }
        Err(_) => {
            let _ = std::fs::remove_file(&file);
            None
        }
    }
}

/// Evicts oldest/least-recently-used `.cwasm` artifacts so total disk usage stays within `max_bytes`.
fn enforce_disk_cache_budget(dir: &Path, max_bytes: u64, keep_sha256: Option<&str>) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    let mut files: Vec<(PathBuf, String, u64, std::time::SystemTime)> = Vec::new();
    let mut total: u64 = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("cwasm") {
            continue;
        }
        let Ok(meta) = entry.metadata() else { continue };
        let len = meta.len();
        total = total.saturating_add(len);
        let modified = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
        files.push((path, stem, len, modified));
    }
    if total <= max_bytes {
        return;
    }
    files.sort_by(|a, b| a.3.cmp(&b.3).then_with(|| a.1.cmp(&b.1)));
    for (path, stem, len, _) in &files {
        if total <= max_bytes {
            break;
        }
        if keep_sha256.is_some_and(|keep| keep == stem) {
            continue;
        }
        if std::fs::remove_file(path).is_ok() {
            total = total.saturating_sub(*len);
        }
    }
    if total > max_bytes {
        for (path, stem, len, _) in &files {
            if total <= max_bytes {
                break;
            }
            if keep_sha256.is_some_and(|keep| keep == stem) && std::fs::remove_file(path).is_ok() {
                total = total.saturating_sub(*len);
            }
        }
    }
}

/// A checked component, from memory or else from the data directory via per-SHA-256 singleflight.
async fn find_or_load(host: &Shared, sha256: &str) -> Result<Option<Arc<HandlerPre<Call>>>, Refusal> {
    if let Some(pre) = host.cache.lock().unwrap().get(sha256) {
        host.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
        return Ok(Some(pre));
    }
    let guard = host.singleflight.lock(sha256).await;
    if let Some(pre) = host.cache.lock().unwrap().get(sha256) {
        host.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
        return Ok(Some(pre));
    }
    host.metrics.cache_misses.fetch_add(1, Ordering::Relaxed);
    if host.data.is_none() {
        return Ok(None);
    }
    let host = host.clone();
    let sha256 = sha256.to_string();
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        load_from_disk_locked(&host, &sha256)
    })
    .await
    .map_err(|e| refuse(StatusCode::INTERNAL_SERVER_ERROR, e))
}

static PARTIAL: AtomicU64 = AtomicU64::new(0);

async fn upload(State(host): State<Shared>, headers: HeaderMap, body: Bytes) -> Result<Json<Value>, Refusal> {
    let sha256 = headers
        .get("x-eigos-sha256")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    if !is_digest(&sha256) {
        return Err(refuse(StatusCode::BAD_REQUEST, "Give the component's SHA-256 in x-eigos-sha256"));
    }
    if body.len() > MAX_COMPONENT {
        return Err(refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("A component is at most {MAX_COMPONENT} bytes"),
        ));
    }
    if sha256_hex(&body) != sha256 {
        return Err(refuse(StatusCode::BAD_REQUEST, "The component does not match its SHA-256"));
    }
    if host.cache.lock().unwrap().get(&sha256).is_some() {
        host.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
        return Ok(Json(json!({ "sha256": sha256, "cached": true })));
    }
    let guard = host.singleflight.lock(&sha256).await;
    if host.cache.lock().unwrap().get(&sha256).is_some() {
        host.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
        return Ok(Json(json!({ "sha256": sha256, "cached": true })));
    }
    if host.data.is_some() {
        let host_for_disk = host.clone();
        let sha_for_disk = sha256.clone();
        let from_disk = tokio::task::spawn_blocking(move || load_from_disk_locked(&host_for_disk, &sha_for_disk))
            .await
            .map_err(|e| refuse(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        if from_disk.is_some() {
            host.metrics.cache_misses.fetch_add(1, Ordering::Relaxed);
            return Ok(Json(json!({ "sha256": sha256, "cached": true })));
        }
    }
    host.metrics.cache_misses.fetch_add(1, Ordering::Relaxed);
    let compile_permit = host
        .compile_slots
        .clone()
        .acquire_owned()
        .await
        .map_err(|e| refuse(StatusCode::SERVICE_UNAVAILABLE, e))?;
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        let _compile_permit = compile_permit;
        let started = Instant::now();
        let component = Component::new(&host.engine, &body)
            .map_err(|e| refuse(StatusCode::BAD_REQUEST, format!("Not a WebAssembly component: {e:#}")))?;
        let compile_ms = milliseconds(started.elapsed());
        let (pre, imports) = check(&host, &component).map_err(|message| refuse(StatusCode::UNPROCESSABLE_ENTITY, message))?;
        let bytes = component
            .serialize()
            .map_err(|e| refuse(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        if let Some(dir) = &host.data {
            let _disk_guard = host.disk_lock.lock().unwrap_or_else(|e| e.into_inner());
            if (bytes.len() as u64) <= host.max_disk_bytes {
                let partial = dir.join(format!(
                    "{sha256}.{}.{}.partial",
                    std::process::id(),
                    PARTIAL.fetch_add(1, Ordering::Relaxed)
                ));
                std::fs::write(&partial, &bytes)
                    .and_then(|()| std::fs::rename(&partial, precompiled(dir, &sha256)))
                    .map_err(|e| refuse(StatusCode::INTERNAL_SERVER_ERROR, e))?;
                enforce_disk_cache_budget(dir, host.max_disk_bytes, Some(&sha256));
            } else {
                enforce_disk_cache_budget(dir, host.max_disk_bytes, None);
            }
        }
        host.cache.lock().unwrap().insert(sha256.clone(), Arc::new(pre));
        Ok(Json(json!({
            "sha256": sha256,
            "cached": false,
            "bytes": body.len(),
            "precompiledBytes": bytes.len(),
            "compileMs": compile_ms,
            "imports": imports
        })))
    })
    .await
    .map_err(|e| refuse(StatusCode::INTERNAL_SERVER_ERROR, e))?
}

fn max_input() -> usize { MAX_INPUT }
fn max_output() -> usize { MAX_OUTPUT }

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Limits {
    fuel: u64,
    memory_mb: u64,
    deadline_ms: u64,
    #[serde(default = "max_input")]
    input_bytes: usize,
    #[serde(default = "max_output")]
    output_bytes: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CallbackSpec {
    url: String,
    token: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Invoke {
    sha256: String,
    input: String,
    limits: Limits,
    #[serde(default)]
    callback: Option<CallbackSpec>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InvokeBatch {
    sha256: String,
    inputs: Vec<String>,
    limits: Limits,
    #[serde(default)]
    callback: Option<CallbackSpec>,
    #[serde(default)]
    callbacks: Option<Vec<Option<CallbackSpec>>>,
}

#[derive(Clone)]
enum BatchCallbacks {
    None,
    Shared(Callback),
    PerItem(Arc<Vec<Option<Callback>>>),
}

impl BatchCallbacks {
    fn has_any(&self) -> bool {
        match self {
            Self::None => false,
            Self::Shared(_) => true,
            Self::PerItem(list) => list.iter().any(Option::is_some),
        }
    }

    fn for_index(&self, idx: usize) -> Option<Callback> {
        match self {
            Self::None => None,
            Self::Shared(cb) => Some(cb.clone()),
            Self::PerItem(list) => list.get(idx).cloned().flatten(),
        }
    }
}

fn validate_limits(limits: &Limits) -> Result<(), Refusal> {
    if !(1..=MAX_FUEL).contains(&limits.fuel)
        || !(1..=MAX_MEMORY_MB).contains(&limits.memory_mb)
        || !(1..=MAX_DEADLINE_MS).contains(&limits.deadline_ms)
        || limits.input_bytes > MAX_INPUT
        || limits.output_bytes > MAX_OUTPUT
    {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            format!(
                "Limits are positive and at most fuel {MAX_FUEL}, memoryMb {MAX_MEMORY_MB}, \
                 deadlineMs {MAX_DEADLINE_MS}, inputBytes {MAX_INPUT} and outputBytes {MAX_OUTPUT}"
            ),
        ));
    }
    Ok(())
}

/// The callback of a call, which must be on the loopback interface: the host reaches nothing else.
fn callback(spec: &CallbackSpec) -> Result<Callback, String> {
    let rest = spec
        .url
        .strip_prefix("http://127.0.0.1:")
        .ok_or("The callback must be http://127.0.0.1:<port>/<path>")?;
    let (port, path) = rest.split_once('/').ok_or("The callback needs a path")?;
    let port: u16 = port.parse().map_err(|_| "The callback port is not a number")?;
    if spec.token.len() < 32 || !spec.token.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
        return Err("The callback token is malformed".into());
    }
    if !path.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_/".contains(&b)) {
        return Err("The callback path is malformed".into());
    }
    Ok(Callback { port, path: format!("/{path}"), token: spec.token.clone() })
}

fn deadline_outcome(elapsed: Duration) -> Value {
    json!({
        "error": { "kind": "deadline", "message": Trap::Interrupt.to_string() },
        "fuelUsed": 0,
        "ms": milliseconds(elapsed),
    })
}

#[derive(Clone, Copy)]
struct CallWindow {
    started: Instant,
    deadline: Instant,
}

/// Runs one call asynchronously in a fresh store and describes how it ended.
async fn run(
    host: &Host,
    pre: &HandlerPre<Call>,
    input: &str,
    limits: &Limits,
    callback: Option<Callback>,
    compute_permit: OwnedSemaphorePermit,
    window: CallWindow,
) -> Value {
    let CallWindow { started, deadline } = window;
    let stderr = MemoryOutputPipe::new(STDERR_BYTES);
    let wasi = WasiCtxBuilder::new()
        .stderr(stderr.clone())
        .allow_tcp(false)
        .allow_udp(false)
        .allow_ip_name_lookup(false)
        .build();
    let limiter = Limiter {
        memory: (limits.memory_mb as usize) << 20,
        memory_used: 0,
        table_elements: 0,
        refused: false,
    };
    let mut store = Store::new(
        &host.engine,
        Call {
            wasi,
            table: ResourceTable::new(),
            limiter,
            callback,
            deadline,
            callbacks: host.callbacks.clone(),
            compute_slots: host.compute_slots.clone(),
            compute_permit: Some(compute_permit),
            metrics: host.metrics.clone(),
        },
    );
    store.limiter(|call| &mut call.limiter);
    store.set_fuel(limits.fuel).expect("fuel is enabled");
    // Yield cooperatively on each epoch tick so CPU-bound WASM never starves async I/O,
    // and trap immediately once the wall-clock deadline has been reached.
    store.set_epoch_deadline(1);
    store.epoch_deadline_callback(move |_| {
        if Instant::now() >= deadline {
            Ok(UpdateDeadline::Interrupt)
        } else {
            Ok(UpdateDeadline::YieldCustom(1, Box::pin(tokio::task::yield_now())))
        }
    });

    let execution = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), async {
        let handler = pre.instantiate_async(&mut store).await?;
        handler.call_invoke(&mut store, input).await
    })
    .await;
    let elapsed = started.elapsed();

    let mut outcome = match execution {
        Err(_elapsed) => json!({ "error": { "kind": "deadline", "message": Trap::Interrupt.to_string() } }),
        Ok(Ok(Ok(output))) if output.len() > limits.output_bytes => json!({
            "error": { "kind": "output", "message": format!("The output exceeds {} bytes", limits.output_bytes) }
        }),
        Ok(Ok(Ok(output))) => json!({ "output": output }),
        Ok(Ok(Err(Failure { code, message }))) => json!({
            "error": { "kind": "failure", "code": clip(&code, 100), "message": clip(&message, 2000) }
        }),
        Ok(Err(error)) => {
            let trap = error.downcast_ref::<Trap>();
            let kind = match trap {
                Some(Trap::OutOfFuel) => "fuel",
                Some(Trap::Interrupt) => "deadline",
                _ if store.data().limiter.refused => "memory",
                _ => "trap",
            };
            // A trap says what stopped the call; otherwise the innermost cause does.
            let message = trap.map(Trap::to_string).unwrap_or_else(|| error.root_cause().to_string());
            json!({ "error": { "kind": kind, "message": clip(&message, 500) } })
        }
    };
    outcome["fuelUsed"] = json!(limits.fuel - store.get_fuel().unwrap_or(0));
    outcome["ms"] = json!(milliseconds(elapsed));
    let stderr = String::from_utf8_lossy(&stderr.contents()).into_owned();
    if !stderr.is_empty() {
        outcome["stderr"] = json!(tail(&stderr, 2000));
    }
    outcome
}

async fn execute_loaded(
    host: &Host,
    pre: &HandlerPre<Call>,
    input: &str,
    limits: &Limits,
    reach: Option<Callback>,
    started: Instant,
    deadline: Instant,
) -> Result<Value, Refusal> {
    let _call_permit = match host.call_slots.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(TryAcquireError::NoPermits) => {
            if Instant::now() >= deadline {
                return Ok(deadline_outcome(started.elapsed()));
            }
            let wait_started = Instant::now();
            let waited = tokio::time::timeout_at(
                tokio::time::Instant::from_std(deadline),
                host.call_slots.clone().acquire_owned(),
            )
            .await;
            host.metrics.add_slot_wait(wait_started.elapsed());
            match waited {
                Ok(Ok(permit)) => permit,
                Ok(Err(e)) => return Err(refuse(StatusCode::SERVICE_UNAVAILABLE, e)),
                Err(_) => return Ok(deadline_outcome(started.elapsed())),
            }
        }
        Err(TryAcquireError::Closed) => {
            return Err(refuse(StatusCode::SERVICE_UNAVAILABLE, "call slots closed"));
        }
    };
    let _active = ActiveCallGuard::new(&host.ticker, &host.metrics.active_calls);

    let compute_permit = match host.compute_slots.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(TryAcquireError::NoPermits) => {
            if Instant::now() >= deadline {
                return Ok(deadline_outcome(started.elapsed()));
            }
            let wait_started = Instant::now();
            let waited = tokio::time::timeout_at(
                tokio::time::Instant::from_std(deadline),
                host.compute_slots.clone().acquire_owned(),
            )
            .await;
            host.metrics.add_slot_wait(wait_started.elapsed());
            match waited {
                Ok(Ok(permit)) => permit,
                Ok(Err(e)) => return Err(refuse(StatusCode::SERVICE_UNAVAILABLE, e)),
                Err(_) => return Ok(deadline_outcome(started.elapsed())),
            }
        }
        Err(TryAcquireError::Closed) => {
            return Err(refuse(StatusCode::SERVICE_UNAVAILABLE, "compute slots closed"));
        }
    };

    if Instant::now() >= deadline {
        return Ok(deadline_outcome(started.elapsed()));
    }

    Ok(run(host, pre, input, limits, reach, compute_permit, CallWindow { started, deadline }).await)
}

async fn invoke(State(host): State<Shared>, Json(call): Json<Invoke>) -> Result<Json<Value>, Refusal> {
    let limits = &call.limits;
    validate_limits(limits)?;
    if !is_digest(&call.sha256) {
        return Err(refuse(StatusCode::BAD_REQUEST, "sha256 is 64 lowercase hexadecimal characters"));
    }
    let reach = match &call.callback {
        Some(spec) => Some(callback(spec).map_err(|message| refuse(StatusCode::BAD_REQUEST, message))?),
        None => None,
    };
    if call.input.len() > limits.input_bytes {
        return Err(refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("The input exceeds {} bytes", limits.input_bytes),
        ));
    }
    let started = Instant::now();
    let deadline = started + Duration::from_millis(limits.deadline_ms);

    let pre = match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), find_or_load(&host, &call.sha256)).await {
        Ok(res) => res?.ok_or_else(|| refuse(StatusCode::NOT_FOUND, "Unknown component; upload it first"))?,
        Err(_) => return Ok(Json(deadline_outcome(started.elapsed()))),
    };

    Ok(Json(execute_loaded(&host, &pre, &call.input, limits, reach, started, deadline).await?))
}

async fn invoke_batch(State(host): State<Shared>, Json(batch): Json<InvokeBatch>) -> Result<Json<Value>, Refusal> {
    let limits = &batch.limits;
    validate_limits(limits)?;
    if !is_digest(&batch.sha256) {
        return Err(refuse(StatusCode::BAD_REQUEST, "sha256 is 64 lowercase hexadecimal characters"));
    }
    if batch.inputs.len() > MAX_BATCH_INPUTS {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            format!("A batch may contain at most {MAX_BATCH_INPUTS} inputs"),
        ));
    }
    if batch.callback.is_some() && batch.callbacks.is_some() {
        return Err(refuse(StatusCode::BAD_REQUEST, "Specify either callback or callbacks, not both"));
    }
    let reach = if let Some(specs) = &batch.callbacks {
        if specs.len() != batch.inputs.len() {
            return Err(refuse(StatusCode::BAD_REQUEST, "callbacks length must match inputs length"));
        }
        let mut parsed = Vec::with_capacity(specs.len());
        for spec in specs {
            parsed.push(match spec {
                Some(s) => Some(callback(s).map_err(|message| refuse(StatusCode::BAD_REQUEST, message))?),
                None => None,
            });
        }
        BatchCallbacks::PerItem(Arc::new(parsed))
    } else if let Some(spec) = &batch.callback {
        BatchCallbacks::Shared(callback(spec).map_err(|message| refuse(StatusCode::BAD_REQUEST, message))?)
    } else {
        BatchCallbacks::None
    };
    let mut total_bytes: usize = 0;
    for input in &batch.inputs {
        if input.len() > limits.input_bytes {
            return Err(refuse(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("An input exceeds {} bytes", limits.input_bytes),
            ));
        }
        total_bytes = total_bytes.saturating_add(input.len());
        if total_bytes > MAX_BATCH_BYTES {
            return Err(refuse(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("The batch exceeds {MAX_BATCH_BYTES} bytes"),
            ));
        }
    }

    let load_started = Instant::now();
    let load_deadline = load_started + Duration::from_millis(limits.deadline_ms);
    let pre = match tokio::time::timeout_at(
        tokio::time::Instant::from_std(load_deadline),
        find_or_load(&host, &batch.sha256),
    )
    .await
    {
        Ok(res) => res?.ok_or_else(|| refuse(StatusCode::NOT_FOUND, "Unknown component; upload it first"))?,
        Err(_) => {
            let elapsed = load_started.elapsed();
            let outcomes: Vec<Value> = (0..batch.inputs.len()).map(|_| deadline_outcome(elapsed)).collect();
            return Ok(Json(json!({ "outcomes": outcomes })));
        }
    };

    if batch.inputs.is_empty() {
        return Ok(Json(json!({ "outcomes": [] })));
    }

    let count = batch.inputs.len();
    let inputs = Arc::new(batch.inputs);
    let results: Arc<Mutex<Vec<Option<Value>>>> = Arc::new(Mutex::new(vec![None; count]));
    let cursor = Arc::new(AtomicUsize::new(0));
    let concurrency = count.min(if reach.has_any() {
        host.slot_count.saturating_mul(2).max(1)
    } else {
        host.slot_count.max(1)
    });

    let mut workers: JoinSet<Result<(), Refusal>> = JoinSet::new();
    for _ in 0..concurrency {
        let host = host.clone();
        let pre = pre.clone();
        let inputs = inputs.clone();
        let results = results.clone();
        let cursor = cursor.clone();
        let limits = limits.clone();
        let reach = reach.clone();
        workers.spawn(async move {
            loop {
                let idx = cursor.fetch_add(1, Ordering::Relaxed);
                if idx >= inputs.len() {
                    return Ok::<(), Refusal>(());
                }
                let item_started = Instant::now();
                let item_deadline = item_started + Duration::from_millis(limits.deadline_ms);
                let outcome = execute_loaded(
                    &host,
                    &pre,
                    &inputs[idx],
                    &limits,
                    reach.for_index(idx),
                    item_started,
                    item_deadline,
                )
                .await?;
                results.lock().unwrap_or_else(|e| e.into_inner())[idx] = Some(outcome);
            }
        });
    }

    while let Some(joined) = workers.join_next().await {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(refusal)) => {
                workers.abort_all();
                return Err(refusal);
            }
            Err(error) => {
                workers.abort_all();
                return Err(refuse(StatusCode::INTERNAL_SERVER_ERROR, error));
            }
        }
    }

    let outcomes: Vec<Value> = results
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter_mut()
        .map(|slot| slot.take().unwrap_or_else(|| deadline_outcome(Duration::ZERO)))
        .collect();
    Ok(Json(json!({ "outcomes": outcomes })))
}

async fn health(State(host): State<Shared>) -> Json<Value> {
    let (components, capacity) = {
        let cache = host.cache.lock().unwrap();
        (cache.len(), cache.capacity())
    };
    let slot_wait_us = host.metrics.slot_wait_us_total.load(Ordering::Relaxed);
    Json(json!({
        "status": "ok",
        "protocol": PROTOCOL,
        "world": WORLD,
        "allocator": host.allocator.as_str(),
        "batch": true,
        "batchCallbacks": true,
        "components": components,
        "capacity": capacity,
        "slots": host.slot_count,
        "persistent": host.data.is_some(),
        "maxima": {
            "fuel": MAX_FUEL,
            "memoryMb": MAX_MEMORY_MB,
            "deadlineMs": MAX_DEADLINE_MS,
            "inputBytes": MAX_INPUT,
            "outputBytes": MAX_OUTPUT,
            "componentBytes": MAX_COMPONENT
        },
        "activeCalls": host.metrics.active_calls.load(Ordering::Relaxed),
        "inFlightCallbacks": host.metrics.in_flight_callbacks.load(Ordering::Relaxed),
        "cacheHits": host.metrics.cache_hits.load(Ordering::Relaxed),
        "cacheMisses": host.metrics.cache_misses.load(Ordering::Relaxed),
        "slotWaitMsTotal": milliseconds(Duration::from_micros(slot_wait_us))
    }))
}

async fn shutdown() {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
    tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
}

fn base_wasm_config() -> Config {
    let mut config = Config::new();
    // Wasmtime 50 enables async execution by default; async host/guest entrypoints are wired via
    // `add_to_linker_async`, async `bindgen!`, `instantiate_async`, and `epoch_deadline_callback`.
    config.wasm_component_model(true).consume_fuel(true).epoch_interruption(true);
    config
}

fn configure_pooling(max_calls: usize, compact: bool) -> PoolingAllocationConfig {
    let conc = (max_calls as u32).clamp(4, 4096);
    let mut pool = PoolingAllocationConfig::new();
    pool.total_component_instances(conc)
        .total_core_instances(conc.saturating_mul(if compact { 8 } else { 16 }))
        .total_memories(conc.saturating_mul(if compact { 2 } else { 4 }))
        .total_tables(conc.saturating_mul(if compact { 4 } else { 8 }))
        .total_stacks(conc.saturating_mul(2))
        .max_memories_per_module(4)
        .max_tables_per_module(8)
        .table_elements(65_536)
        .max_memory_size(((MAX_MEMORY_MB as usize) + 16) << 20)
        .linear_memory_keep_resident(2 << 20)
        .table_keep_resident(64 << 10)
        .max_unused_warm_slots(conc.min(128));
    pool
}

fn build_engine(max_calls: usize, allocator_override: Option<&str>) -> (Engine, AllocatorKind) {
    let force_ondemand = allocator_override.is_some_and(|raw| {
        let v = raw.trim();
        v.eq_ignore_ascii_case("ondemand")
            || v.eq_ignore_ascii_case("on-demand")
            || v == "0"
            || v.eq_ignore_ascii_case("false")
    });
    if !force_ondemand {
        let mut standard = base_wasm_config();
        standard.allocation_strategy(InstanceAllocationStrategy::Pooling(configure_pooling(max_calls, false)));
        if let Ok(engine) = Engine::new(&standard) {
            return (engine, AllocatorKind::Pooling);
        }

        let mut compact = base_wasm_config();
        compact.memory_reservation((MAX_MEMORY_MB + 16) << 20);
        compact.allocation_strategy(InstanceAllocationStrategy::Pooling(configure_pooling(max_calls, true)));
        match Engine::new(&compact) {
            Ok(engine) => return (engine, AllocatorKind::Pooling),
            Err(err) => {
                eprintln!("function-host: pooling allocator unavailable ({err:#}), falling back to on-demand");
            }
        }
    }

    let mut ondemand = base_wasm_config();
    ondemand.allocation_strategy(InstanceAllocationStrategy::OnDemand);
    (Engine::new(&ondemand).expect("engine"), AllocatorKind::OnDemand)
}

fn build_host_with_options(
    data: Option<PathBuf>,
    slot_count: usize,
    max_calls: usize,
    capacity: usize,
    compile_slots: usize,
    max_disk_bytes: u64,
    allocator_override: Option<&str>,
) -> Shared {
    let (engine, allocator) = build_engine(max_calls, allocator_override);
    let ticker = Arc::new(EpochTicker::default());
    let ticker_for_thread = ticker.clone();
    let engine_for_ticker = engine.clone();
    std::thread::Builder::new()
        .name("eigos-epoch-ticker".into())
        .spawn(move || loop {
            {
                let mut guard = ticker_for_thread.state.lock().unwrap_or_else(|e| e.into_inner());
                while !guard.shutdown && guard.active == 0 {
                    guard = ticker_for_thread.wake.wait(guard).unwrap_or_else(|e| e.into_inner());
                }
                if guard.shutdown {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(EPOCH_MS));
            let active = {
                let guard = ticker_for_thread.state.lock().unwrap_or_else(|e| e.into_inner());
                if guard.shutdown {
                    break;
                }
                guard.active
            };
            if active > 0 {
                engine_for_ticker.increment_epoch();
                ticker_for_thread.ticks.fetch_add(1, Ordering::Relaxed);
            }
        })
        .expect("epoch ticker thread");
    let mut linker = Linker::<Call>::new(&engine);
    wasmtime_wasi::p2::add_to_linker_async(&mut linker).expect("WASI");
    world::Handler::add_to_linker::<Call, wasmtime::component::HasSelf<Call>>(&mut linker, |call| call)
        .expect("Ontology imports");
    if let Some(dir) = &data {
        enforce_disk_cache_budget(dir, max_disk_bytes, None);
    }
    Arc::new(Host {
        engine,
        allocator,
        linker,
        cache: Mutex::new(LruCache::new(capacity)),
        singleflight: Arc::new(KeyLocks::new()),
        callbacks: Arc::new(CallbackPool::new(MAX_CALLBACK)),
        data,
        max_disk_bytes,
        disk_lock: Mutex::new(()),
        compile_slots: Arc::new(Semaphore::new(compile_slots.max(1))),
        compute_slots: Arc::new(Semaphore::new(slot_count)),
        call_slots: Arc::new(Semaphore::new(max_calls)),
        slot_count,
        ticker,
        metrics: Arc::new(Metrics::default()),
    })
}

fn build_host_with_limits(
    data: Option<PathBuf>,
    slot_count: usize,
    max_calls: usize,
    capacity: usize,
    compile_slots: usize,
    max_disk_bytes: u64,
) -> Shared {
    let override_env = env("EIGOS_FUNCTION_HOST_ALLOCATOR").or_else(|| env("EIGOS_FUNCTION_HOST_POOLING"));
    build_host_with_options(
        data,
        slot_count,
        max_calls,
        capacity,
        compile_slots,
        max_disk_bytes,
        override_env.as_deref(),
    )
}

#[cfg(test)]
fn build_host(data: Option<PathBuf>, slot_count: usize, max_calls: usize, capacity: usize) -> Shared {
    build_host_with_limits(
        data,
        slot_count,
        max_calls,
        capacity,
        DEFAULT_COMPILE_SLOTS,
        DEFAULT_MAX_DISK_BYTES,
    )
}

fn router(host: Shared) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/components", post(upload))
        .route("/invoke", post(invoke))
        .route("/invoke-batch", post(invoke_batch))
        .layer(DefaultBodyLimit::max(MAX_COMPONENT.max(MAX_BATCH_BYTES) + (1 << 20)))
        .with_state(host)
}

#[tokio::main]
async fn main() {
    let data = env("EIGOS_FUNCTION_HOST_DATA").map(PathBuf::from);
    if let Some(dir) = &data {
        std::fs::create_dir_all(dir).expect("data directory");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
        }
        // Writes that an earlier run did not finish.
        for entry in std::fs::read_dir(dir).expect("data directory").flatten() {
            if entry.file_name().to_string_lossy().ends_with(".partial") {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
    let slot_count = env("EIGOS_FUNCTION_HOST_SLOTS")
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or_else(|| std::thread::available_parallelism().map(|n| n.get()).unwrap_or(2));
    let max_calls = env("EIGOS_FUNCTION_HOST_MAX_CALLS")
        .and_then(|v| v.parse().ok())
        .filter(|n: &usize| *n >= slot_count)
        .unwrap_or_else(|| slot_count.saturating_mul(16).max(64));
    let capacity = env("EIGOS_FUNCTION_HOST_COMPONENTS")
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_COMPONENTS);
    let compile_slots = env("EIGOS_FUNCTION_HOST_COMPILE_SLOTS")
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_COMPILE_SLOTS);
    let max_disk_bytes = env("EIGOS_FUNCTION_HOST_MAX_DISK_BYTES")
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_MAX_DISK_BYTES);
    let host = build_host_with_limits(data, slot_count, max_calls, capacity, compile_slots, max_disk_bytes);
    let port: u16 = env("EIGOS_FUNCTION_HOST_PORT").and_then(|p| p.parse().ok()).unwrap_or(0);
    // Loopback only: the host runs code that definition editors publish, and it has no authentication of its own.
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .expect("bind loopback");
    println!(
        "{}",
        json!({ "event": "function_host_listening", "port": listener.local_addr().expect("address").port(), "protocol": PROTOCOL })
    );
    axum::serve(listener, router(host))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("serve");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn callback_validation_enforces_loopback_and_token() {
        let token = "a".repeat(32);
        let ok = callback(&CallbackSpec {
            url: "http://127.0.0.1:4321/ontology".into(),
            token: token.clone(),
        })
        .unwrap();
        assert_eq!(ok.port, 4321);
        assert_eq!(ok.path, "/ontology");

        assert!(callback(&CallbackSpec { url: "http://localhost:4321/ontology".into(), token: token.clone() }).is_err());
        assert!(callback(&CallbackSpec { url: "http://169.254.169.254:80/latest".into(), token: token.clone() }).is_err());
        assert!(callback(&CallbackSpec { url: "https://127.0.0.1:4321/ontology".into(), token: token.clone() }).is_err());
        assert!(callback(&CallbackSpec { url: "http://127.0.0.1:4321/bad?q=1".into(), token: token.clone() }).is_err());
        assert!(callback(&CallbackSpec { url: "http://127.0.0.1:4321/ontology".into(), token: "short".into() }).is_err());
    }

    #[tokio::test]
    async fn health_exposes_backward_compatible_and_new_metrics() {
        let host = build_host(None, 2, 32, DEFAULT_COMPONENTS);
        let Json(body) = health(State(host)).await;
        assert_eq!(body["status"], "ok");
        assert_eq!(body["protocol"], PROTOCOL);
        assert_eq!(body["world"], WORLD);
        assert_eq!(body["capacity"], 64);
        assert_eq!(body["slots"], 2);
        assert_eq!(body["activeCalls"], 0);
        assert_eq!(body["inFlightCallbacks"], 0);
        assert_eq!(body["cacheHits"], 0);
        assert_eq!(body["cacheMisses"], 0);
        assert_eq!(body["slotWaitMsTotal"], 0.0);
    }

    #[test]
    fn disk_cache_evicts_oldest_cwasm_to_stay_within_budget() {
        let dir = std::env::temp_dir().join(format!(
            "eigos-fh-disk-test-{}-{}",
            std::process::id(),
            PARTIAL.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let a = dir.join(format!("{}.cwasm", "a".repeat(64)));
        let b = dir.join(format!("{}.cwasm", "b".repeat(64)));
        let c = dir.join(format!("{}.cwasm", "c".repeat(64)));
        std::fs::write(&a, vec![1u8; 100]).unwrap();
        std::fs::write(&b, vec![2u8; 100]).unwrap();
        std::fs::write(&c, vec![3u8; 100]).unwrap();

        let base = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        std::fs::OpenOptions::new().write(true).open(&a).unwrap().set_modified(base + Duration::from_secs(10)).unwrap();
        std::fs::OpenOptions::new().write(true).open(&b).unwrap().set_modified(base + Duration::from_secs(20)).unwrap();
        std::fs::OpenOptions::new().write(true).open(&c).unwrap().set_modified(base + Duration::from_secs(30)).unwrap();

        // Touch `a` as more recent than `b` so `b` becomes LRU.
        std::fs::OpenOptions::new().write(true).open(&a).unwrap().set_modified(base + Duration::from_secs(40)).unwrap();

        enforce_disk_cache_budget(&dir, 220, Some(&"c".repeat(64)));
        assert!(a.exists(), "recently accessed artifact should remain");
        assert!(!b.exists(), "least-recently-used artifact should be evicted");
        assert!(c.exists(), "newly written artifact should remain");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn invoke_enforces_deadline_before_slot_acquisition() {
        let host = build_host_with_limits(None, 1, 1, DEFAULT_COMPONENTS, 1, DEFAULT_MAX_DISK_BYTES);
        assert_eq!(host.compile_slots.available_permits(), 1);
        let sha = "d".repeat(64);
        // Hold the component singleflight lock to simulate an in-flight disk load, and verify pre-slot deadline fires promptly.
        let _held_load = host.singleflight.lock(&sha).await;
        let started = Instant::now();
        let Json(outcome) = invoke(
            State(host.clone()),
            Json(Invoke {
                sha256: sha.clone(),
                input: "{}".into(),
                limits: Limits {
                    fuel: 1_000_000,
                    memory_mb: 16,
                    deadline_ms: 40,
                    input_bytes: MAX_INPUT,
                    output_bytes: MAX_OUTPUT,
                },
                callback: None,
            }),
        )
        .await
        .expect("deadline outcome JSON");
        assert_eq!(outcome["error"]["kind"], "deadline");
        assert_eq!(outcome["fuelUsed"], 0);
        assert!(started.elapsed() < Duration::from_millis(500));
        drop(_held_load);

        // If the fixture component is built, also verify call_slots and compute_slots queue wait respect deadline_ms.
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/fixtures/echo_rust.wasm");
        if let Ok(bytes) = std::fs::read(&fixture) {
            let real_sha = sha256_hex(&bytes);
            let mut headers = HeaderMap::new();
            headers.insert("x-eigos-sha256", real_sha.parse().unwrap());
            let _ = upload(State(host.clone()), headers, axum::body::Bytes::from(bytes))
                .await
                .expect("upload echo_rust");

            // Saturate call_slots (1 permit) and verify invoke times out at ~deadline_ms instead of hanging.
            let held_call = host.call_slots.clone().acquire_owned().await.unwrap();
            let t0 = Instant::now();
            let Json(call_wait_outcome) = invoke(
                State(host.clone()),
                Json(Invoke {
                    sha256: real_sha.clone(),
                    input: "{}".into(),
                    limits: Limits {
                        fuel: 1_000_000,
                        memory_mb: 16,
                        deadline_ms: 40,
                        input_bytes: MAX_INPUT,
                        output_bytes: MAX_OUTPUT,
                    },
                    callback: None,
                }),
            )
            .await
            .expect("call slot deadline outcome");
            assert_eq!(call_wait_outcome["error"]["kind"], "deadline");
            assert!(t0.elapsed() < Duration::from_millis(500));
            drop(held_call);

            // Saturate compute_slots (1 permit) and verify invoke times out at ~deadline_ms instead of hanging.
            let held_compute = host.compute_slots.clone().acquire_owned().await.unwrap();
            let t1 = Instant::now();
            let Json(compute_wait_outcome) = invoke(
                State(host.clone()),
                Json(Invoke {
                    sha256: real_sha,
                    input: "{}".into(),
                    limits: Limits {
                        fuel: 1_000_000,
                        memory_mb: 16,
                        deadline_ms: 40,
                        input_bytes: MAX_INPUT,
                        output_bytes: MAX_OUTPUT,
                    },
                    callback: None,
                }),
            )
            .await
            .expect("compute slot deadline outcome");
            assert_eq!(compute_wait_outcome["error"]["kind"], "deadline");
            assert!(t1.elapsed() < Duration::from_millis(500));
            drop(held_compute);
        }
    }

    #[tokio::test]
    async fn pooling_allocator_and_idle_parked_epoch_ticker() {
        let host = build_host_with_options(None, 2, 16, DEFAULT_COMPONENTS, 1, DEFAULT_MAX_DISK_BYTES, None);
        assert_eq!(host.allocator, AllocatorKind::Pooling);
        let Json(body) = health(State(host.clone())).await;
        assert_eq!(body["allocator"], "pooling");
        assert_eq!(body["batch"], true);

        // When active_calls == 0, epoch ticker must remain parked on Condvar with zero ticks.
        tokio::time::sleep(Duration::from_millis(25)).await;
        let ticks_before = host.ticker.ticks.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(55)).await;
        let ticks_idle = host.ticker.ticks.load(Ordering::Relaxed);
        assert_eq!(ticks_before, ticks_idle, "epoch ticker should not tick while idle");

        // Entering an active call wakes the ticker; exiting parks it again.
        {
            let _guard = ActiveCallGuard::new(&host.ticker, &host.metrics.active_calls);
            assert_eq!(host.metrics.active_calls.load(Ordering::Relaxed), 1);
            tokio::time::sleep(Duration::from_millis(45)).await;
            assert!(host.ticker.ticks.load(Ordering::Relaxed) > ticks_idle, "epoch ticker should advance while active");
        }
        assert_eq!(host.metrics.active_calls.load(Ordering::Relaxed), 0);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let parked_ticks = host.ticker.ticks.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(45)).await;
        assert_eq!(host.ticker.ticks.load(Ordering::Relaxed), parked_ticks, "epoch ticker should re-park when idle");

        // Env override fallback to OnDemand works cleanly.
        let ondemand_host = build_host_with_options(None, 2, 8, DEFAULT_COMPONENTS, 1, DEFAULT_MAX_DISK_BYTES, Some("ondemand"));
        assert_eq!(ondemand_host.allocator, AllocatorKind::OnDemand);
    }

    #[test]
    fn raw_callback_json_passthrough_preserves_values_and_errors() {
        let raw_obj = raw_argument("query", r#"{"type":"Order","limit":10}"#).expect("valid JSON");
        let serialized = serde_json::to_string(&CallbackRequest {
            token: "tok",
            operation: "query",
            arguments: &QueryArgs { query: raw_obj },
        })
        .unwrap();
        assert_eq!(
            serialized,
            r#"{"token":"tok","operation":"query","arguments":{"query":{"type":"Order","limit":10}}}"#
        );
        assert!(raw_argument("query", "{unclosed").is_err());

        assert_eq!(
            parse_callback_envelope(r#"{"result":{"items":[{"id":"1"}],"total":1}}"#).unwrap(),
            Some(r#"{"items":[{"id":"1"}],"total":1}"#.to_string())
        );
        assert_eq!(parse_callback_envelope(r#"{"result":null}"#).unwrap(), None);
        assert_eq!(parse_callback_envelope(r#"{}"#).unwrap(), None);
        let err = parse_callback_envelope(r#"{"error":{"code":"permission-denied","message":"denied"}}"#).unwrap_err();
        assert_eq!(err.code, "permission-denied");
        assert_eq!(err.message, "denied");
        assert!(parse_callback_envelope("not-json").is_err());
    }

    #[tokio::test]
    async fn invoke_batch_validates_and_isolates_item_outcomes() {
        let host = build_host_with_options(None, 2, 16, DEFAULT_COMPONENTS, 1, DEFAULT_MAX_DISK_BYTES, None);
        // Unknown component returns 404 so caller can upload and retry.
        let missing = invoke_batch(
            State(host.clone()),
            Json(InvokeBatch {
                sha256: "e".repeat(64),
                inputs: vec!["{}".into()],
                limits: Limits {
                    fuel: 1_000_000,
                    memory_mb: 16,
                    deadline_ms: 1_000,
                    input_bytes: MAX_INPUT,
                    output_bytes: MAX_OUTPUT,
                },
                callback: None,
                callbacks: None,
            }),
        )
        .await;
        assert_eq!(missing.unwrap_err().0, StatusCode::NOT_FOUND);

        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/fixtures/echo_rust.wasm");
        if let Ok(bytes) = std::fs::read(&fixture) {
            let sha = sha256_hex(&bytes);
            let mut headers = HeaderMap::new();
            headers.insert("x-eigos-sha256", sha.parse().unwrap());
            let _ = upload(State(host.clone()), headers, Bytes::from(bytes)).await.unwrap();

            let Json(batch_res) = invoke_batch(
                State(host.clone()),
                Json(InvokeBatch {
                    sha256: sha,
                    inputs: vec![
                        r#"{"row":1}"#.into(),
                        r#"{"panic":true}"#.into(),
                        r#"{"fail":true}"#.into(),
                        r#"{"row":4}"#.into(),
                    ],
                    limits: Limits {
                        fuel: 50_000_000,
                        memory_mb: 32,
                        deadline_ms: 2_000,
                        input_bytes: MAX_INPUT,
                        output_bytes: MAX_OUTPUT,
                    },
                    callback: None,
                    callbacks: None,
                }),
            )
            .await
            .expect("batch execution");

            let outcomes = batch_res["outcomes"].as_array().unwrap();
            assert_eq!(outcomes.len(), 4);
            assert_eq!(outcomes[0]["output"], r#"{"echo":{"row":1}}"#);
            assert_eq!(outcomes[1]["error"]["kind"], "trap");
            assert_eq!(outcomes[2]["error"]["kind"], "failure");
            assert_eq!(outcomes[3]["output"], r#"{"echo":{"row":4}}"#);
            assert_eq!(host.metrics.active_calls.load(Ordering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn invoke_batch_joinset_preserves_order_and_cancels_workers_on_drop() {
        let host = build_host_with_options(None, 1, 4, DEFAULT_COMPONENTS, 1, DEFAULT_MAX_DISK_BYTES, Some("ondemand"));
        // Minimal valid eigos:function/handler@0.2.0 component that echoes its input verbatim.
        let wat = r#"
            (component
              (import "eigos:function/types@0.2.0"
                (instance $types
                  (type $f (record (field "code" string) (field "message" string)))
                  (export "failure" (type (eq $f)))))
              (alias export $types "failure" (type $failure))
              (core module $m
                (memory (export "memory") 1)
                (global $bump (mut i32) (i32.const 1024))
                (func (export "cabi_realloc") (param i32 i32 i32 i32) (result i32)
                  (local $p i32)
                  (local.set $p (global.get $bump))
                  (global.set $bump (i32.add (local.get $p) (local.get 3)))
                  (local.get $p))
                (func (export "invoke") (param $ptr i32) (param $len i32) (result i32)
                  (i32.store8 (i32.const 0) (i32.const 0))
                  (i32.store (i32.const 4) (local.get $ptr))
                  (i32.store (i32.const 8) (local.get $len))
                  (i32.const 0))
              )
              (core instance $i (instantiate $m))
              (alias core export $i "memory" (core memory $mem))
              (alias core export $i "cabi_realloc" (core func $realloc))
              (alias core export $i "invoke" (core func $invoke_core))
              (type $res (result string (error $failure)))
              (func $invoke (param "input" string) (result $res)
                (canon lift (core func $invoke_core)
                  (memory $mem)
                  (realloc $realloc)
                  string-encoding=utf8))
              (export "invoke" (func $invoke))
            )
        "#;
        let component = Component::new(&host.engine, wat).expect("compile echo wat component");
        let (pre, _) = check(&host, &component).expect("check echo wat component");
        let sha = "a".repeat(64);
        host.cache.lock().unwrap().insert(sha.clone(), Arc::new(pre));

        // 1. Batch execution preserves exact input ordering across all items.
        let inputs: Vec<String> = (0..8).map(|i| format!(r#"{{"idx":{i}}}"#)).collect();
        let Json(batch_res) = invoke_batch(
            State(host.clone()),
            Json(InvokeBatch {
                sha256: sha.clone(),
                inputs: inputs.clone(),
                limits: Limits {
                    fuel: 5_000_000,
                    memory_mb: 16,
                    deadline_ms: 2_000,
                    input_bytes: MAX_INPUT,
                    output_bytes: MAX_OUTPUT,
                },
                callback: None,
                callbacks: None,
            }),
        )
        .await
        .expect("ordered batch execution");
        let outcomes = batch_res["outcomes"].as_array().unwrap();
        assert_eq!(outcomes.len(), inputs.len());
        for (i, expected) in inputs.iter().enumerate() {
            assert_eq!(outcomes[i]["output"], expected.as_str(), "batch item {i} out of order");
        }
        assert_eq!(host.metrics.active_calls.load(Ordering::Relaxed), 0);

        // 2. Validation rejects mismatched per-item callbacks or setting both callback and callbacks.
        let tok = "t".repeat(32);
        let mismatch = invoke_batch(
            State(host.clone()),
            Json(InvokeBatch {
                sha256: sha.clone(),
                inputs: vec!["{}".into(), "{}".into()],
                limits: Limits {
                    fuel: 5_000_000,
                    memory_mb: 16,
                    deadline_ms: 2_000,
                    input_bytes: MAX_INPUT,
                    output_bytes: MAX_OUTPUT,
                },
                callback: None,
                callbacks: Some(vec![Some(CallbackSpec {
                    url: "http://127.0.0.1:4321/ontology".into(),
                    token: tok.clone(),
                })]),
            }),
        )
        .await;
        assert_eq!(mismatch.unwrap_err().0, StatusCode::BAD_REQUEST);

        let both = invoke_batch(
            State(host.clone()),
            Json(InvokeBatch {
                sha256: sha.clone(),
                inputs: vec!["{}".into()],
                limits: Limits {
                    fuel: 5_000_000,
                    memory_mb: 16,
                    deadline_ms: 2_000,
                    input_bytes: MAX_INPUT,
                    output_bytes: MAX_OUTPUT,
                },
                callback: Some(CallbackSpec {
                    url: "http://127.0.0.1:4321/ontology".into(),
                    token: tok.clone(),
                }),
                callbacks: Some(vec![Some(CallbackSpec {
                    url: "http://127.0.0.1:4321/ontology".into(),
                    token: tok,
                })]),
            }),
        )
        .await;
        assert_eq!(both.unwrap_err().0, StatusCode::BAD_REQUEST);

        // 3. Dropping the invoke_batch future (simulating HTTP client disconnect) aborts all JoinSet workers promptly.
        let held_compute = host.compute_slots.clone().acquire_owned().await.unwrap();
        let mut batch_fut = Box::pin(invoke_batch(
            State(host.clone()),
            Json(InvokeBatch {
                sha256: sha,
                inputs: vec!["{}".into(), "{}".into(), "{}".into(), "{}".into()],
                limits: Limits {
                    fuel: 5_000_000,
                    memory_mb: 16,
                    deadline_ms: 5_000,
                    input_bytes: MAX_INPUT,
                    output_bytes: MAX_OUTPUT,
                },
                callback: None,
                callbacks: None,
            }),
        ));
        // Poll until at least one JoinSet worker has entered execute_loaded and blocked on compute_slots.
        let entered = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut batch_fut => panic!("batch should remain blocked while compute_slots is held"),
                    _ = tokio::time::sleep(Duration::from_millis(5)) => {
                        if host.metrics.active_calls.load(Ordering::Relaxed) > 0 {
                            break;
                        }
                    }
                }
            }
        })
        .await;
        assert!(entered.is_ok(), "worker should acquire call_slots and block on compute_slots");

        // Simulate client disconnect: drop invoke_batch future while compute_slots is still held.
        // JoinSet::drop must abort all in-flight worker tasks immediately instead of waiting 5000ms.
        let cancel_started = Instant::now();
        drop(batch_fut);
        let drained = tokio::time::timeout(Duration::from_millis(500), async {
            while host.metrics.active_calls.load(Ordering::Relaxed) > 0
                || host.call_slots.available_permits() < 4
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(
            drained.is_ok(),
            "JoinSet drop must cancel workers promptly (active_calls={}, available_call_slots={})",
            host.metrics.active_calls.load(Ordering::Relaxed),
            host.call_slots.available_permits()
        );
        assert!(cancel_started.elapsed() < Duration::from_millis(500));
        drop(held_compute);
    }
}
