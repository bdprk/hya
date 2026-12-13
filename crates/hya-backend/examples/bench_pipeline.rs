//! Tier 1 stress benchmark: in-process backend store, projection cache, EventBus,
//! and SessionEngine pipeline under:
//!   - S1: SQLite WAL store append + concurrent projection reads (5,000 TPS + 100 tool/s + 200 subagents)
//!   - S2: Single-stream SessionEngine at 5,000 TPS + 100+ parallel tool calls/s
//!   - S3: 200+ concurrent ultrafast subagents + root streaming + parallel tool calls
//!
//! Run:
//!   CARGO_PROFILE_RELEASE_OPT_LEVEL=2 CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=4 \
//!     cargo run --release -p hya-backend --example bench_pipeline -- --json

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use async_trait::async_trait;
use futures::future::BoxFuture;
use hya_backend::bundle::BundleCatalog;
use hya_backend::engine::{
    AgentCatalog, AgentSpec, CreateSession, EventBus, RuntimeRegistry, SessionEngine,
};
use hya_backend::provider::{
    Capabilities, CompletionRequest, EventStream, Provider, ProviderError, ProviderRouter,
};
use hya_backend::store::SessionStore;
use hya_backend::tool::{
    PermissionModel, PermissionPlane, PermissionPolicy, Tool, ToolCtx, ToolError, ToolPermission,
    ToolRegistry,
};
use hya_native_v3_wire::domain::{
    AgentName, Event, FinishReason, MessageId, ModelRef, PartId, Role, SessionId, SessionKind,
    ToolCallId, ToolName, ToolSchema,
};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
struct Config {
    duration_secs: u64,
    warmup_secs: u64,
    tps: u64,
    tools_per_sec: u64,
    subagents: usize,
    subagent_tps: u64,
    timeout_secs: u64,
    json_out: bool,
    tokens_per_frame: Option<usize>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            duration_secs: 5,
            warmup_secs: 1,
            tps: 5_000,
            tools_per_sec: 100,
            subagents: 200,
            subagent_tps: 1_000,
            timeout_secs: 45,
            json_out: false,
            tokens_per_frame: None,
        }
    }
}

fn parse_args() -> Result<Config> {
    let mut cfg = Config::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        let next_u64 = |idx: &mut usize, name: &str| -> Result<u64> {
            *idx += 1;
            args.get(*idx)
                .with_context(|| format!("missing value for {name}"))?
                .parse::<u64>()
                .with_context(|| format!("invalid integer for {name}"))
        };
        match flag {
            "--duration-secs" => cfg.duration_secs = next_u64(&mut i, flag)?,
            "--warmup-secs" => cfg.warmup_secs = next_u64(&mut i, flag)?,
            "--tps" => cfg.tps = next_u64(&mut i, flag)?,
            "--tools-per-sec" => cfg.tools_per_sec = next_u64(&mut i, flag)?,
            "--subagents" => cfg.subagents = usize::try_from(next_u64(&mut i, flag)?)?,
            "--subagent-tps" => cfg.subagent_tps = next_u64(&mut i, flag)?,
            "--timeout-secs" => cfg.timeout_secs = next_u64(&mut i, flag)?,
            "--tokens-per-frame" => {
                cfg.tokens_per_frame = Some(usize::try_from(next_u64(&mut i, flag)?)?)
            }
            "--json" => cfg.json_out = true,
            other => anyhow::bail!("unknown flag: {other}"),
        }
        i += 1;
    }
    anyhow::ensure!(
        cfg.tokens_per_frame != Some(0),
        "--tokens-per-frame must be positive"
    );
    Ok(cfg)
}

#[derive(Clone, Debug, Default)]
struct LatencyStats {
    samples: usize,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    over_10ms: usize,
}

impl LatencyStats {
    fn from_micros(mut samples: Vec<u64>) -> Self {
        if samples.is_empty() {
            return Self::default();
        }
        samples.sort_unstable();
        let n = samples.len();
        let at = |pct: f64| -> f64 {
            let idx = ((n - 1) as f64 * pct).ceil() as usize;
            samples[idx.min(n - 1)] as f64 / 1_000.0
        };
        let over_10ms = samples.iter().filter(|&&us| us >= 10_000).count();
        Self {
            samples: n,
            p50_ms: at(0.50),
            p95_ms: at(0.95),
            p99_ms: at(0.99),
            max_ms: samples[n - 1] as f64 / 1_000.0,
            over_10ms,
        }
    }

    fn to_json(&self) -> Value {
        json!({
            "samples": self.samples,
            "p50_ms": round3(self.p50_ms),
            "p95_ms": round3(self.p95_ms),
            "p99_ms": round3(self.p99_ms),
            "max_ms": round3(self.max_ms),
            "over_10ms": self.over_10ms,
        })
    }
}

fn round3(v: f64) -> f64 {
    (v * 1_000.0).round() / 1_000.0
}

fn read_rss_mib() -> f64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage initializes the entire structure on success.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return 0.0;
    }
    // Darwin reports bytes, Linux reports KiB.
    let units = if cfg!(target_os = "macos") {
        1048576.0
    } else {
        1024.0
    };
    unsafe { usage.assume_init().ru_maxrss as f64 / units }
}

fn wal_bytes(db_path: &std::path::Path) -> u64 {
    let wal = PathBuf::from(format!("{}-wal", db_path.display()));
    std::fs::metadata(wal).map_or(0, |m| m.len())
}

fn parse_marker_ns(delta: &str) -> Vec<u64> {
    let mut out = Vec::new();
    let mut rest = delta;
    while let Some(pos) = rest.find("~ts:") {
        let after = &rest[pos + 4..];
        if let Some(end) = after.find('~') {
            if let Ok(ns) = after[..end].parse::<u64>() {
                out.push(ns);
            }
            rest = &after[end + 1..];
        } else {
            break;
        }
    }
    out
}

/// Fast in-process tool for measuring parallel dispatch overhead without subprocess noise.
struct FastNoopTool {
    calls: Arc<AtomicU64>,
}

impl Tool for FastNoopTool {
    fn name(&self) -> &str {
        "fast_noop"
    }
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new("fast_noop"),
            description: "Fast in-memory benchmark tool".into(),
            input_schema: json!({
                "type": "object",
                "properties": { "i": { "type": "integer" } },
                "additionalProperties": true
            }),
            output_schema: None,
        }
    }
    fn execute<'a>(
        &'a self,
        _ctx: &'a ToolCtx,
        input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>> {
        let calls = Arc::clone(&self.calls);
        Box::pin(async move {
            let n = calls.fetch_add(1, Ordering::Relaxed) + 1;
            Ok(json!({ "ok": true, "seq": n, "i": input.get("i").cloned().unwrap_or(Value::Null) }))
        })
    }
}

#[derive(Clone)]
struct StreamProfile {
    tokens_per_round: usize,
    tokens_per_sec: u64,
    tool_calls_per_round: usize,
    tokens_per_frame: Option<usize>,
}

/// Paced ultrafast in-process Provider embedding monotonic timestamps in every delta.
struct UltrafastProvider {
    epoch: Instant,
    root_session: SessionId,
    root_profile: StreamProfile,
    child_profile: StreamProfile,
    emitted_tokens: Arc<AtomicU64>,
    emitted_text_frames: Arc<AtomicU64>,
    emitted_tool_calls: Arc<AtomicU64>,
}

#[async_trait]
impl Provider for UltrafastProvider {
    fn id(&self) -> &str {
        "fake"
    }
    fn capabilities(&self, _: &ModelRef) -> Option<Capabilities> {
        Some(Capabilities {
            streaming_tool_calls: true,
            usage_reporting: true,
            max_context: 2_000_000,
            ..Capabilities::default()
        })
    }
    async fn stream(
        &self,
        req: CompletionRequest,
        session: SessionId,
        message: MessageId,
    ) -> Result<EventStream, ProviderError> {
        let is_followup = matches!(
            req.messages.last(),
            Some(hya_native_v3_wire::domain::Message::Assistant { .. })
        );
        let profile = if session == self.root_session {
            self.root_profile.clone()
        } else {
            self.child_profile.clone()
        };
        let epoch = self.epoch;
        let emitted_tokens = Arc::clone(&self.emitted_tokens);
        let emitted_tool_calls = Arc::clone(&self.emitted_tool_calls);
        let emitted_text_frames = Arc::clone(&self.emitted_text_frames);

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, ProviderError>>(256);
        tokio::spawn(async move {
            let part = PartId::new();
            if is_followup {
                let ts = epoch.elapsed().as_nanos() as u64;
                let events = [
                    Event::TextStart {
                        session,
                        message,
                        part,
                    },
                    Event::TextDelta {
                        session,
                        message,
                        part,
                        delta: format!("done ~ts:{ts}~"),
                    },
                    Event::TextEnd {
                        session,
                        message,
                        part,
                    },
                    Event::MessageFinished {
                        session,
                        message,
                        role: Role::Assistant,
                        finish: FinishReason::Stop,
                        tokens: None,
                        cause: None,
                    },
                ];
                for ev in events {
                    let text = matches!(ev, Event::TextDelta { .. });
                    if tx.send(Ok(ev)).await.is_err() {
                        return;
                    }
                    if text {
                        emitted_tokens.fetch_add(1, Ordering::Relaxed);
                        emitted_text_frames.fetch_add(1, Ordering::Relaxed);
                    }
                }
                return;
            }

            if tx
                .send(Ok(Event::TextStart {
                    session,
                    message,
                    part,
                }))
                .await
                .is_err()
            {
                return;
            }

            // Absolute frame deadlines avoid accumulating timer wakeup jitter.
            let tps = profile.tokens_per_sec.max(1);
            let chunk_tokens = profile
                .tokens_per_frame
                .unwrap_or((tps / 500).max(1) as usize);
            let tick_ns = (chunk_tokens as u128 * 1_000_000_000u128) / (tps as u128);
            let start = Instant::now();
            let mut sent = 0usize;
            let mut tick_idx = 0u64;
            while sent < profile.tokens_per_round {
                let n = (profile.tokens_per_round - sent).min(chunk_tokens);
                let target = start + Duration::from_nanos((tick_idx as u128 * tick_ns) as u64);
                let now = Instant::now();
                if target > now {
                    tokio::time::sleep(target - now).await;
                }
                let ts = epoch.elapsed().as_nanos() as u64;
                let mut delta = String::with_capacity(n * 4 + 24);
                for _ in 0..n {
                    delta.push_str(" tok");
                }
                delta.push_str(&format!(" ~ts:{ts}~"));
                if tx
                    .send(Ok(Event::TextDelta {
                        session,
                        message,
                        part,
                        delta,
                    }))
                    .await
                    .is_err()
                {
                    return;
                }
                emitted_tokens.fetch_add(n as u64, Ordering::Relaxed);
                emitted_text_frames.fetch_add(1, Ordering::Relaxed);
                sent += n;
                tick_idx += 1;
            }

            if tx
                .send(Ok(Event::TextEnd {
                    session,
                    message,
                    part,
                }))
                .await
                .is_err()
            {
                return;
            }

            if profile.tool_calls_per_round > 0 {
                for i in 0..profile.tool_calls_per_round {
                    let ev = Event::ToolCallRequested {
                        session,
                        message,
                        part: PartId::new(),
                        call: ToolCallId::new(),
                        name: ToolName::new("fast_noop"),
                        input: json!({ "i": i }),
                        provider_data: None,
                    };
                    if tx.send(Ok(ev)).await.is_err() {
                        return;
                    }
                    emitted_tool_calls.fetch_add(1, Ordering::Relaxed);
                }
                let _ = tx
                    .send(Ok(Event::MessageFinished {
                        session,
                        message,
                        role: Role::Assistant,
                        finish: FinishReason::ToolCalls,
                        tokens: None,
                        cause: None,
                    }))
                    .await;
            } else {
                let _ = tx
                    .send(Ok(Event::MessageFinished {
                        session,
                        message,
                        role: Role::Assistant,
                        finish: FinishReason::Stop,
                        tokens: None,
                        cause: None,
                    }))
                    .await;
            }
        });

        Ok(Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx)))
    }
}

fn build_engine(
    store: SessionStore,
    provider: Arc<dyn Provider>,
    bus: EventBus,
    tool_calls: Arc<AtomicU64>,
) -> Result<Arc<SessionEngine>> {
    let registry = ToolRegistry::default();
    let fast_tool: Arc<dyn Tool> = Arc::new(FastNoopTool { calls: tool_calls });
    registry.register_builtin(fast_tool, ToolPermission::ReadOnly, [], "hya/bench", None);
    let bundles = Arc::new(BundleCatalog::from_verified_catalogs(&[])?);
    let catalog = Arc::new(AgentCatalog::new(bundles)?);
    let runtime = Arc::new(RuntimeRegistry::new(registry, catalog).with_pure_skills(true));
    let (perm, _asks) = PermissionPlane::new(PermissionPolicy::with_mode(PermissionModel::Bypass));
    let engine = SessionEngine::new(
        store,
        Arc::new(ProviderRouter::new().with(provider)),
        runtime,
        perm,
        bus,
    )
    .with_pure_context(true);

    Ok(Arc::new(engine))
}

/// S1: Store append + Projection read contention under 5000 TPS + 100 tool/s + 200 subagents.
async fn run_s1_store_projection(cfg: &Config) -> Result<Value> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("s1_store.db");
    let store = SessionStore::connect(db_path.to_str().context("non-utf8 temp db path")?).await?;

    let root = SessionId::new();
    let workdir = tmp.path().display().to_string();
    let make_created = |session: SessionId, parent: Option<SessionId>| Event::SessionCreated {
        session,
        parent,
        agent: AgentName::new("hya-bare"),
        model: ModelRef::new("fake/model"),
        workdir: workdir.clone(),
        project: None,
        kind: SessionKind::Project,
    };
    store.append_event(root, &make_created(root, None)).await?;

    let mut children = Vec::with_capacity(cfg.subagents);
    for _ in 0..cfg.subagents {
        let child = SessionId::new();
        store
            .append_event(child, &make_created(child, Some(root)))
            .await?;
        children.push(child);
    }

    let root_msg = MessageId::new();
    let root_part = PartId::new();
    store
        .append_events(
            root,
            vec![
                Event::MessageStarted {
                    session: root,
                    message: root_msg,
                    role: Role::Assistant,
                    agent: Some(AgentName::new("hya-bare")),
                    model: Some(ModelRef::new("fake/model")),
                },
                Event::TextStart {
                    session: root,
                    message: root_msg,
                    part: root_part,
                },
            ],
        )
        .await?;

    let stop = Arc::new(AtomicBool::new(false));
    let measuring = Arc::new(AtomicBool::new(false));
    let append_lat_us = Arc::new(Mutex::new(Vec::<u64>::with_capacity(32_768)));
    let proj_lat_us = Arc::new(Mutex::new(Vec::<u64>::with_capacity(8_192)));
    let events_appended = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));

    // Root text + tool event producer (5,000 TPS + 100 tool calls/s).
    let root_handle = {
        let store = store.clone();
        let stop = Arc::clone(&stop);
        let measuring = Arc::clone(&measuring);
        let append_lat_us = Arc::clone(&append_lat_us);
        let events_appended = Arc::clone(&events_appended);
        let errors = Arc::clone(&errors);
        let tps = cfg.tps.max(1);
        let tools_ps = cfg.tools_per_sec.max(1);
        tokio::spawn(async move {
            let mut local_lat = Vec::with_capacity(8192);
            let mut interval = tokio::time::interval(Duration::from_millis(2)); // 500 Hz
            let tokens_per_tick = (tps / 500).max(1) as usize;
            let mut tool_acc = 0u64;
            while !stop.load(Ordering::Relaxed) {
                interval.tick().await;
                let mut batch = Vec::with_capacity(4);
                let delta = " tok".repeat(tokens_per_tick);
                batch.push(Event::TextDelta {
                    session: root,
                    message: root_msg,
                    part: root_part,
                    delta,
                });
                tool_acc += tools_ps;
                while tool_acc >= 500 {
                    tool_acc -= 500;
                    let tp = PartId::new();
                    let call = ToolCallId::new();
                    batch.push(Event::ToolCallRequested {
                        session: root,
                        message: root_msg,
                        part: tp,
                        call,
                        name: ToolName::new("fast_noop"),
                        input: json!({ "i": 1 }),
                        provider_data: None,
                    });
                    batch.push(Event::ToolResult {
                        session: root,
                        message: root_msg,
                        part: tp,
                        call,
                        output: json!({ "ok": true }),
                        time_ms: 0,
                        authorization: None,
                    });
                }
                let batch_len = batch.len() as u64;
                let t0 = Instant::now();
                match store.append_events(root, batch).await {
                    Ok(_) => {
                        if measuring.load(Ordering::Relaxed) {
                            local_lat.push(t0.elapsed().as_micros() as u64);
                            events_appended.fetch_add(batch_len, Ordering::Relaxed);
                        }
                    }
                    Err(_) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            append_lat_us.lock().await.extend(local_lat);
        })
    };

    // 200 subagent event producers (each emitting deltas + extension state events @ 10 Hz, matching BEFORE baseline).
    let mut child_handles = Vec::with_capacity(children.len());
    let child_tick_ms = 100u64;
    for (idx, &child) in children.iter().enumerate() {
        let store = store.clone();
        let stop = Arc::clone(&stop);
        let measuring = Arc::clone(&measuring);
        let append_lat_us = Arc::clone(&append_lat_us);
        let events_appended = Arc::clone(&events_appended);
        let errors = Arc::clone(&errors);
        child_handles.push(tokio::spawn(async move {
            let msg = MessageId::new();
            let part = PartId::new();
            let _ = store
                .append_events(
                    child,
                    vec![
                        Event::MessageStarted {
                            session: child,
                            message: msg,
                            role: Role::Assistant,
                            agent: Some(AgentName::new("hya-bare")),
                            model: Some(ModelRef::new("fake/model")),
                        },
                        Event::TextStart {
                            session: child,
                            message: msg,
                            part,
                        },
                    ],
                )
                .await;
            let mut local_lat = Vec::with_capacity(256);
            let mut interval = tokio::time::interval(Duration::from_millis(child_tick_ms));
            let mut step = 0u64;
            while !stop.load(Ordering::Relaxed) {
                interval.tick().await;
                step += 1;
                let mut batch = vec![Event::TextDelta {
                    session: child,
                    message: msg,
                    part,
                    delta: " tok tok tok tok tok tok tok tok tok tok".into(),
                }];
                if step.is_multiple_of(5) {
                    batch.push(Event::Extension {
                        session: child,
                        bundle: "hya/multi-agent".into(),
                        kind: "member_progress".into(),
                        payload: json!({ "idx": idx, "step": step, "status": "running" }),
                    });
                }
                let batch_len = batch.len() as u64;
                let t0 = Instant::now();
                match store.append_events(child, batch).await {
                    Ok(_) => {
                        if measuring.load(Ordering::Relaxed) {
                            local_lat.push(t0.elapsed().as_micros() as u64);
                            events_appended.fetch_add(batch_len, Ordering::Relaxed);
                        }
                    }
                    Err(_) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            append_lat_us.lock().await.extend(local_lat);
        }));
    }

    // 4 concurrent projection readers hitting root & rotating children.
    let mut reader_handles = Vec::new();
    let children_arc = Arc::new(children);
    for r in 0..4usize {
        let store = store.clone();
        let stop = Arc::clone(&stop);
        let measuring = Arc::clone(&measuring);
        let proj_lat_us = Arc::clone(&proj_lat_us);
        let errors = Arc::clone(&errors);
        let children_arc = Arc::clone(&children_arc);
        reader_handles.push(tokio::spawn(async move {
            let mut local_lat = Vec::with_capacity(2048);
            let mut i = r;
            let mut interval = tokio::time::interval(Duration::from_millis(5));
            while !stop.load(Ordering::Relaxed) {
                interval.tick().await;
                let target = if i.is_multiple_of(2) || children_arc.is_empty() {
                    root
                } else {
                    children_arc[i % children_arc.len()]
                };
                i = i.wrapping_add(1);
                let t0 = Instant::now();
                match store.read_projection(target).await {
                    Ok(_) => {
                        if measuring.load(Ordering::Relaxed) {
                            local_lat.push(t0.elapsed().as_micros() as u64);
                        }
                    }
                    Err(_) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            proj_lat_us.lock().await.extend(local_lat);
        }));
    }

    // Write-queue metrics sampler every 50ms.
    let max_depth = Arc::new(AtomicU64::new(0));
    let max_queued_bytes = Arc::new(AtomicU64::new(0));
    let max_last_wait_us = Arc::new(AtomicU64::new(0));
    let saw_degraded = Arc::new(AtomicBool::new(false));
    let sampler_handle = {
        let store = store.clone();
        let stop = Arc::clone(&stop);
        let measuring = Arc::clone(&measuring);
        let max_depth = Arc::clone(&max_depth);
        let max_queued_bytes = Arc::clone(&max_queued_bytes);
        let max_last_wait_us = Arc::clone(&max_last_wait_us);
        let saw_degraded = Arc::clone(&saw_degraded);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(50));
            while !stop.load(Ordering::Relaxed) {
                interval.tick().await;
                if !measuring.load(Ordering::Relaxed) {
                    continue;
                }
                if let Some(m) = store.write_queue_metrics() {
                    max_depth.fetch_max(m.depth as u64, Ordering::Relaxed);
                    max_queued_bytes.fetch_max(m.queued_bytes as u64, Ordering::Relaxed);
                    max_last_wait_us.fetch_max(m.last_wait.as_micros() as u64, Ordering::Relaxed);
                    if m.degraded {
                        saw_degraded.store(true, Ordering::Relaxed);
                    }
                }
            }
        })
    };

    tokio::time::sleep(Duration::from_secs(cfg.warmup_secs)).await;
    measuring.store(true, Ordering::Relaxed);
    let measure_start = Instant::now();
    tokio::time::sleep(Duration::from_secs(cfg.duration_secs)).await;
    let measured_secs = measure_start.elapsed().as_secs_f64();
    measuring.store(false, Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);

    let drain_start = Instant::now();
    let _ = timeout(Duration::from_secs(10), root_handle).await;
    for h in child_handles {
        let _ = timeout(Duration::from_secs(5), h).await;
    }
    for h in reader_handles {
        let _ = timeout(Duration::from_secs(5), h).await;
    }
    let _ = timeout(Duration::from_secs(5), sampler_handle).await;
    let drain_ms = drain_start.elapsed().as_secs_f64() * 1_000.0;

    let end_metrics = store.write_queue_metrics().unwrap_or_default();
    let append_stats = LatencyStats::from_micros(std::mem::take(&mut *append_lat_us.lock().await));
    let proj_stats = LatencyStats::from_micros(std::mem::take(&mut *proj_lat_us.lock().await));
    let total_events = events_appended.load(Ordering::Relaxed);

    Ok(json!({
        "scenario": "s1_store_projection",
        "status": "completed",
        "measured_secs": round3(measured_secs),
        "subagents": cfg.subagents,
        "events_appended": total_events,
        "events_per_sec": round3(total_events as f64 / measured_secs.max(0.001)),
        "errors": errors.load(Ordering::Relaxed),
        "append_latency": append_stats.to_json(),
        "projection_read_latency": proj_stats.to_json(),
        "write_queue": {
            "max_depth": max_depth.load(Ordering::Relaxed),
            "end_depth": end_metrics.depth,
            "max_queued_bytes": max_queued_bytes.load(Ordering::Relaxed),
            "max_last_wait_ms": round3(max_last_wait_us.load(Ordering::Relaxed) as f64 / 1_000.0),
            "writer_groups": end_metrics.writer_groups,
            "degraded": saw_degraded.load(Ordering::Relaxed) || end_metrics.degraded,
        },
        "drain_ms": round3(drain_ms),
        "wal_bytes": wal_bytes(&db_path),
        "peak_rss_mib": round3(read_rss_mib()),
    }))
}

/// S2 & S3: Full SessionEngine turn loop (single-stream 5000 TPS + 100 tools/s, or 200+ subagent storm).
async fn run_engine_scenario(
    name: &str,
    cfg: &Config,
    num_subagents: usize,
    root_tokens_per_round: usize,
    root_tools_per_round: usize,
    child_tokens_per_round: usize,
    child_tools_per_round: usize,
) -> Result<Value> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join(format!("{name}.db"));
    let store = SessionStore::connect(db_path.to_str().context("non-utf8 db path")?).await?;
    let bus = EventBus::default();
    let epoch = Instant::now();

    let tool_calls_executed = Arc::new(AtomicU64::new(0));
    let emitted_tokens = Arc::new(AtomicU64::new(0));
    let emitted_text_frames = Arc::new(AtomicU64::new(0));
    let emitted_tool_calls = Arc::new(AtomicU64::new(0));

    let root = SessionId::new();
    let workdir = tmp.path().to_path_buf();
    store
        .append_event(
            root,
            &Event::SessionCreated {
                session: root,
                parent: None,
                agent: AgentName::new("hya-bare"),
                model: ModelRef::new("fake/model"),
                workdir: workdir.display().to_string(),
                project: None,
                kind: SessionKind::Project,
            },
        )
        .await?;

    let provider = Arc::new(UltrafastProvider {
        epoch,
        root_session: root,
        root_profile: StreamProfile {
            tokens_per_round: root_tokens_per_round,
            tokens_per_sec: cfg.tps,
            tool_calls_per_round: root_tools_per_round,
            tokens_per_frame: cfg.tokens_per_frame,
        },
        child_profile: StreamProfile {
            tokens_per_round: child_tokens_per_round,
            tokens_per_sec: cfg.subagent_tps,
            tool_calls_per_round: child_tools_per_round,
            tokens_per_frame: cfg.tokens_per_frame,
        },
        emitted_tokens: Arc::clone(&emitted_tokens),
        emitted_text_frames: Arc::clone(&emitted_text_frames),
        emitted_tool_calls: Arc::clone(&emitted_tool_calls),
    });

    let engine = build_engine(
        store.clone(),
        provider,
        bus.clone(),
        Arc::clone(&tool_calls_executed),
    )?;

    let agent = Arc::new(AgentSpec {
        name: AgentName::new("hya-bare"),
        model: ModelRef::new("fake/model"),
        system_prompt: "benchmark".into(),
        workdir: workdir.clone(),
        reasoning: None,
    });

    // Subscribe to EventBus stream before starting turns to measure emit -> bus latency and Lagged drops.
    let mut bus_rx = bus.subscribe_stream();
    let stop_bus = Arc::new(AtomicBool::new(false));
    let bus_lagged = Arc::new(AtomicU64::new(0));
    let delivered_tokens = Arc::new(AtomicU64::new(0));
    let bus_events_seen = Arc::new(AtomicU64::new(0));
    let bus_lat_us = Arc::new(Mutex::new(Vec::<u64>::with_capacity(16_384)));

    let bus_task = {
        let stop_bus = Arc::clone(&stop_bus);
        let bus_lagged = Arc::clone(&bus_lagged);
        let bus_events_seen = Arc::clone(&bus_events_seen);
        let delivered_tokens = Arc::clone(&delivered_tokens);
        let bus_lat_us = Arc::clone(&bus_lat_us);
        tokio::spawn(async move {
            let mut local = Vec::with_capacity(16_384);
            loop {
                match tokio::time::timeout(Duration::from_millis(50), bus_rx.recv()).await {
                    Ok(Ok(env)) => {
                        bus_events_seen.fetch_add(1, Ordering::Relaxed);
                        if let Event::TextDelta { ref delta, .. } = env.event {
                            let tokens =
                                delta.matches(" tok").count() + delta.matches("done ~ts:").count();
                            delivered_tokens.fetch_add(tokens as u64, Ordering::Relaxed);
                            let now_ns = epoch.elapsed().as_nanos() as u64;
                            for emit_ns in parse_marker_ns(delta) {
                                let lat_us = now_ns.saturating_sub(emit_ns) / 1_000;
                                local.push(lat_us);
                            }
                        }
                    }
                    Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped))) => {
                        bus_lagged.fetch_add(skipped, Ordering::Relaxed);
                    }
                    Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) => break,
                    Err(_) => {
                        if stop_bus.load(Ordering::Relaxed) {
                            break;
                        }
                    }
                }
            }
            bus_lat_us.lock().await.extend(local);
        })
    };

    // Write queue sampler.
    let stop_sampler = Arc::new(AtomicBool::new(false));
    let max_depth = Arc::new(AtomicU64::new(0));
    let max_last_wait_us = Arc::new(AtomicU64::new(0));
    let saw_degraded = Arc::new(AtomicBool::new(false));
    let sampler_task = {
        let store = store.clone();
        let stop_sampler = Arc::clone(&stop_sampler);
        let max_depth = Arc::clone(&max_depth);
        let max_last_wait_us = Arc::clone(&max_last_wait_us);
        let saw_degraded = Arc::clone(&saw_degraded);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(50));
            while !stop_sampler.load(Ordering::Relaxed) {
                interval.tick().await;
                if let Some(m) = store.write_queue_metrics() {
                    max_depth.fetch_max(m.depth as u64, Ordering::Relaxed);
                    max_last_wait_us.fetch_max(m.last_wait.as_micros() as u64, Ordering::Relaxed);
                    if m.degraded {
                        saw_degraded.store(true, Ordering::Relaxed);
                    }
                }
            }
        })
    };

    let cancel = CancellationToken::new();
    let started = Instant::now();
    let deadline = Duration::from_secs(cfg.timeout_secs);

    let root_turns_completed = Arc::new(AtomicU64::new(0));
    let child_turns_completed = Arc::new(AtomicU64::new(0));
    let turn_errors = Arc::new(AtomicU64::new(0));
    let child_lat_us = Arc::new(Mutex::new(Vec::<u64>::with_capacity(num_subagents.max(1))));

    // Root turn loop for duration_secs.
    let root_stop = Arc::new(AtomicBool::new(false));
    let root_task = {
        let engine = Arc::clone(&engine);
        let agent = Arc::clone(&agent);
        let cancel = cancel.clone();
        let root_stop = Arc::clone(&root_stop);
        let root_turns_completed = Arc::clone(&root_turns_completed);
        let turn_errors = Arc::clone(&turn_errors);
        tokio::spawn(async move {
            let mut round = 0u64;
            while !root_stop.load(Ordering::Relaxed) {
                round += 1;
                if engine
                    .admit_user_prompt(root, format!("root round {round}"))
                    .await
                    .is_err()
                {
                    turn_errors.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                match engine.run_turn(root, &agent, cancel.clone()).await {
                    Ok(_) => {
                        root_turns_completed.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        turn_errors.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                }
            }
        })
    };

    // Spawn N concurrent subagents (all running turns concurrently + parent extension events).
    let mut child_tasks = Vec::with_capacity(num_subagents);
    for idx in 0..num_subagents {
        let engine = Arc::clone(&engine);
        let store = store.clone();
        let agent = Arc::clone(&agent);
        let workdir = workdir.clone();
        let cancel = cancel.clone();
        let child_turns_completed = Arc::clone(&child_turns_completed);
        let turn_errors = Arc::clone(&turn_errors);
        let child_lat_us = Arc::clone(&child_lat_us);
        child_tasks.push(tokio::spawn(async move {
            let t0 = Instant::now();
            let child = match engine
                .create(CreateSession {
                    parent: Some(root),
                    agent: AgentName::new("hya-bare"),
                    model: ModelRef::new("fake/model"),
                    workdir: workdir.display().to_string(),
                    project: None,
                    kind: SessionKind::Project,
                    additional_roots: Vec::new(),
                })
                .await
            {
                Ok(id) => id,
                Err(_) => {
                    turn_errors.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            };
            let _ = store
                .append_event(
                    root,
                    &Event::Extension {
                        session: root,
                        bundle: "hya/multi-agent".into(),
                        kind: "member_spawned".into(),
                        payload: json!({ "idx": idx, "child": child.to_string(), "status": "running" }),
                    },
                )
                .await;
            if engine
                .admit_user_prompt(child, format!("subagent task {idx}"))
                .await
                .is_err()
            {
                turn_errors.fetch_add(1, Ordering::Relaxed);
                return;
            }
            match engine.run_turn(child, &agent, cancel).await {
                Ok(_) => {
                    let _ = store
                        .append_event(
                            root,
                            &Event::Extension {
                                session: root,
                                bundle: "hya/multi-agent".into(),
                                kind: "member_completed".into(),
                                payload: json!({ "idx": idx, "child": child.to_string(), "status": "completed" }),
                            },
                        )
                        .await;
                    child_turns_completed.fetch_add(1, Ordering::Relaxed);
                    child_lat_us
                        .lock()
                        .await
                        .push(t0.elapsed().as_micros() as u64);
                }
                Err(_) => {
                    turn_errors.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }

    // Wait for either duration_secs (for S2) or all subagents + duration_secs (for S3), bounded by timeout_secs.
    let timed_out = timeout(deadline, async {
        tokio::time::sleep(Duration::from_secs(cfg.duration_secs)).await;
        root_stop.store(true, Ordering::Relaxed);
        for h in child_tasks {
            let _ = h.await;
        }
        let _ = root_task.await;
    })
    .await
    .is_err();

    if timed_out {
        root_stop.store(true, Ordering::Relaxed);
        cancel.cancel();
    }

    let elapsed_secs = started.elapsed().as_secs_f64();
    let drain_start = Instant::now();
    stop_bus.store(true, Ordering::Relaxed);
    stop_sampler.store(true, Ordering::Relaxed);
    let _ = timeout(Duration::from_secs(5), bus_task).await;
    let _ = timeout(Duration::from_secs(5), sampler_task).await;
    let drain_ms = drain_start.elapsed().as_secs_f64() * 1_000.0;

    let end_metrics = store.write_queue_metrics().unwrap_or_default();
    let bus_stats = LatencyStats::from_micros(std::mem::take(&mut *bus_lat_us.lock().await));
    let child_stats = LatencyStats::from_micros(std::mem::take(&mut *child_lat_us.lock().await));
    let tokens = emitted_tokens.load(Ordering::Relaxed);
    let tools_exec = tool_calls_executed.load(Ordering::Relaxed);

    Ok(json!({
        "scenario": name,
        "status": if timed_out { "timeout" } else { "completed" },
        "elapsed_secs": round3(elapsed_secs),
        "subagents_requested": num_subagents,
        "subagents_completed": child_turns_completed.load(Ordering::Relaxed),
        "root_turns_completed": root_turns_completed.load(Ordering::Relaxed),
        "turn_errors": turn_errors.load(Ordering::Relaxed),
        "emitted_tokens": tokens,
        "emitted_text_frames": emitted_text_frames.load(Ordering::Relaxed),
        "delivered_tokens": delivered_tokens.load(Ordering::Relaxed),
        "achieved_tps": round3(tokens as f64 / elapsed_secs.max(0.001)),
        "emitted_tool_calls": emitted_tool_calls.load(Ordering::Relaxed),
        "executed_tool_calls": tools_exec,
        "achieved_tools_per_sec": round3(tools_exec as f64 / elapsed_secs.max(0.001)),
        "event_bus": {
            "events_seen": bus_events_seen.load(Ordering::Relaxed),
            "lagged_dropped": bus_lagged.load(Ordering::Relaxed),
            "emit_to_bus_latency": bus_stats.to_json(),
        },
        "subagent_turn_latency": child_stats.to_json(),
        "write_queue": {
            "max_depth": max_depth.load(Ordering::Relaxed),
            "end_depth": end_metrics.depth,
            "max_last_wait_ms": round3(max_last_wait_us.load(Ordering::Relaxed) as f64 / 1_000.0),
            "writer_groups": end_metrics.writer_groups,
            "degraded": saw_degraded.load(Ordering::Relaxed) || end_metrics.degraded,
        },
        "drain_ms": round3(drain_ms),
        "wal_bytes": wal_bytes(&db_path),
        "peak_rss_mib": round3(read_rss_mib()),
    }))
}

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = parse_args()?;
    let s1 = run_s1_store_projection(&cfg).await?;
    // S2: single root stream at 5,000 TPS + 100+ parallel tool calls/s (50 tools per ~0.25s round).
    let s2 = run_engine_scenario("s2_engine_single_stream_tools", &cfg, 0, 1_250, 50, 0, 0).await?;
    // S3: 200 concurrent subagents (each streaming + 4 parallel tools) + root at 5,000 TPS + 50 tools/round.
    let s3 = run_engine_scenario(
        "s3_engine_subagent_storm",
        &cfg,
        cfg.subagents,
        1_250,
        50,
        200,
        4,
    )
    .await?;

    let mut scenarios = HashMap::new();
    scenarios.insert("s1_store_projection", s1);
    scenarios.insert("s2_engine_single_stream_tools", s2);
    scenarios.insert("s3_engine_subagent_storm", s3);

    let report = json!({
        "tier": "tier1_backend_pipeline",
        "config": {
            "duration_secs": cfg.duration_secs,
            "warmup_secs": cfg.warmup_secs,
            "tps": cfg.tps,
            "tokens_per_frame": cfg.tokens_per_frame,
            "tools_per_sec": cfg.tools_per_sec,
            "subagents": cfg.subagents,
            "subagent_tps": cfg.subagent_tps,
            "timeout_secs": cfg.timeout_secs,
        },
        "scenarios": scenarios,
    });

    let _ = cfg.json_out;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
