//! Tier 2 stress benchmark: whole-process `hya server run` E2E HTTP/SSE/projection stress
//! against a TCP_NODELAY, paced loopback OpenAI SSE server.
//!
//! Measures:
//!   - Root ultrafast stream (5,000 tok/s) + parallel builtin `read` tool bursts (100+ calls/s)
//!   - 200+ concurrent child sessions (subagent storm) streaming + tool calls
//!   - Foreground session SSE + global SSE latency & lag/resyncs
//!   - Concurrent HTTP projection serving (`GET /v2/sessions/{id}/messages`, `GET /v2/sessions`)
//!   - Interactive action latency (`PATCH /v2/sessions/{id}`) under full load
//!   - Peak backend RSS, WAL bytes, and backlog drain
//!
//! Run (with `ulimit -n 4096`):
//!   CARGO_PROFILE_RELEASE_OPT_LEVEL=2 CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=4 \
//!     cargo run --release -p hya-e2e --example bench_e2e_server -- --hya-bin target/release/hya --json

use std::collections::HashMap;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt as _;
use hya_e2e::{BackendProcess, BackendSpec, default_backend_bin};
use serde_json::{Value, json};
use sqlx::{Connection as _, SqliteConnection, sqlite::SqliteConnectOptions};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinSet;
use tokio::time::timeout;

type BoxResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone, Debug)]
struct Config {
    hya_bin: PathBuf,
    duration_secs: u64,
    tps: u64,
    subagents: usize,
    subagent_tps: u64,
    root_tools_per_round: usize,
    child_tools_per_round: usize,
    timeout_secs: u64,
    json_out: bool,
    profile: Profile,
    tokens_per_frame: Option<usize>,
    child_stream_secs: Option<usize>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            hya_bin: default_backend_bin(),
            duration_secs: 6,
            tps: 5_000,
            subagents: 200,
            subagent_tps: 200,
            root_tools_per_round: 40,
            child_tools_per_round: 2,
            timeout_secs: 55,
            json_out: false,
            profile: Profile::Storm,
            tokens_per_frame: None,
            child_stream_secs: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Profile {
    Storm,
    Frames,
    Read,
    Bash,
    Mcp,
}

impl Profile {
    fn name(self) -> &'static str {
        match self {
            Self::Storm => "storm",
            Self::Frames => "frames",
            Self::Read => "read",
            Self::Bash => "bash",
            Self::Mcp => "mcp",
        }
    }

    fn tool(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::Frames => None,
            Self::Storm | Self::Read => Some(("read", r#"{"path":"fixture.txt"}"#)),
            Self::Bash => Some(("bash", r#"{"command":"echo ok"}"#)),
            Self::Mcp => Some(("mcp__bench__ping", "{}")),
        }
    }

    fn tool_only(self) -> bool {
        matches!(self, Self::Read | Self::Bash | Self::Mcp)
    }
}

const TOOL_SESSIONS: usize = 16;
const MCP_FIXTURE: &str = r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    if "id" not in req:
        continue
    match req["method"]:
        case "initialize":
            result = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                      "serverInfo": {"name": "bench", "version": "1"}}
        case "tools/list":
            result = {"tools": [{"name": "ping", "description": "Benchmark ping",
                                 "inputSchema": {"type": "object"}}]}
        case "tools/call":
            result = {"content": [{"type": "text", "text": "ok"}], "isError": False}
        case _:
            result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": result}), flush=True)
"#;

fn parse_args() -> BoxResult<Config> {
    let mut cfg = Config::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        let next_str = |idx: &mut usize, name: &str| -> BoxResult<String> {
            *idx += 1;
            args.get(*idx)
                .cloned()
                .ok_or_else(|| format!("missing value for {name}").into())
        };
        match flag {
            "--hya-bin" => cfg.hya_bin = PathBuf::from(next_str(&mut i, flag)?),
            "--duration-secs" => cfg.duration_secs = next_str(&mut i, flag)?.parse()?,
            "--tps" => cfg.tps = next_str(&mut i, flag)?.parse()?,
            "--subagents" => cfg.subagents = next_str(&mut i, flag)?.parse()?,
            "--subagent-tps" => cfg.subagent_tps = next_str(&mut i, flag)?.parse()?,
            "--root-tools" => cfg.root_tools_per_round = next_str(&mut i, flag)?.parse()?,
            "--child-tools" => cfg.child_tools_per_round = next_str(&mut i, flag)?.parse()?,
            "--timeout-secs" => cfg.timeout_secs = next_str(&mut i, flag)?.parse()?,
            "--tokens-per-frame" => cfg.tokens_per_frame = Some(next_str(&mut i, flag)?.parse()?),
            "--child-stream-secs" => cfg.child_stream_secs = Some(next_str(&mut i, flag)?.parse()?),
            "--profile" => {
                let name = next_str(&mut i, flag)?;
                cfg.profile = [
                    Profile::Storm,
                    Profile::Frames,
                    Profile::Read,
                    Profile::Bash,
                    Profile::Mcp,
                ]
                .into_iter()
                .find(|p| p.name() == name)
                .ok_or_else(|| {
                    format!("unknown profile: {name} (use storm, frames, read, bash, or mcp)")
                })?;
            }
            "--json" => cfg.json_out = true,
            other => return Err(format!("unknown flag: {other}").into()),
        }
        i += 1;
    }
    if cfg.tokens_per_frame == Some(0) || cfg.child_stream_secs == Some(0) || cfg.duration_secs == 0
    {
        return Err("frame size, child stream duration, and run duration must be positive".into());
    }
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

#[cfg(target_os = "macos")]
fn read_pid_rss_mib(pid: u32) -> (f64, f64) {
    let mut task = std::mem::MaybeUninit::<libc::proc_taskinfo>::uninit();
    let len = size_of::<libc::proc_taskinfo>() as i32;
    // SAFETY: read only a complete taskinfo result for the monitored child.
    let n = unsafe {
        libc::proc_pidinfo(
            pid as i32,
            libc::PROC_PIDTASKINFO,
            0,
            task.as_mut_ptr().cast(),
            len,
        )
    };
    if n != len {
        return (0.0, 0.0);
    }
    // Darwin exposes current resident bytes. Keep the maximum across the 50 ms samples.
    let rss = unsafe { task.assume_init() }.pti_resident_size as f64 / 1048576.0;
    (rss, rss)
}

#[cfg(target_os = "macos")]
fn open_fds(pid: u32) -> Option<usize> {
    // The size-only query reports allocated slots, including unused ones.
    // Count returned entries instead, retrying if the buffer filled.
    let mut fds = Vec::<libc::proc_fdinfo>::with_capacity(256);
    loop {
        let size = i32::try_from(fds.capacity() * size_of::<libc::proc_fdinfo>()).ok()?;
        // SAFETY: the output buffer has `size` writable bytes. We only inspect the byte count.
        let n = unsafe {
            libc::proc_pidinfo(
                pid as i32,
                libc::PROC_PIDLISTFDS,
                0,
                fds.as_mut_ptr().cast(),
                size,
            )
        };
        if n <= 0 {
            return None;
        }
        if n < size {
            return Some(n as usize / size_of::<libc::proc_fdinfo>());
        }
        fds.try_reserve_exact(fds.capacity() * 2).ok()?;
    }
}

#[cfg(not(target_os = "macos"))]
fn open_fds(pid: u32) -> Option<usize> {
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .ok()
        .map(Iterator::count)
}

#[cfg(not(target_os = "macos"))]
fn read_pid_rss_mib(pid: u32) -> (f64, f64) {
    let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status")) else {
        return (0.0, 0.0);
    };
    let mut rss = 0.0;
    let mut hwm = 0.0;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:")
            && let Some(kb) = rest.split_whitespace().next()
            && let Ok(v) = kb.parse::<f64>()
        {
            rss = v / 1024.0;
        } else if let Some(rest) = line.strip_prefix("VmHWM:")
            && let Some(kb) = rest.split_whitespace().next()
            && let Ok(v) = kb.parse::<f64>()
        {
            hwm = v / 1024.0;
        }
    }
    (rss, hwm)
}

fn wal_bytes(db_path: &std::path::Path) -> u64 {
    let wal = PathBuf::from(format!("{}-wal", db_path.display()));
    std::fs::metadata(wal).map_or(0, |m| m.len())
}

fn parse_markers(text: &str) -> Vec<u64> {
    let mut out = Vec::new();
    let mut rest = text;
    while let Some(pos) = rest.find("~ht:") {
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

/// TCP_NODELAY, paced OpenAI `/v1/chat/completions` SSE mock server.
struct FastMockLlm {
    base_url: String,
    emitted_tokens: Arc<AtomicU64>,
    emitted_tool_calls: Arc<AtomicU64>,
    observed_tool_results: Arc<AtomicU64>,
    requests_served: Arc<AtomicU64>,
    load: Arc<MockLoad>,
    join: tokio::task::JoinHandle<()>,
}

impl Drop for FastMockLlm {
    fn drop(&mut self) {
        self.join.abort();
    }
}

#[derive(Default)]
struct MockLoad {
    emitted_text_frames: AtomicU64,
    active_descendant_streams: std::sync::Mutex<HashMap<String, usize>>,
    peak_active_descendant_streams: AtomicU64,
    text_stream_ns: AtomicU64,
}

struct ActiveDescendant<'a> {
    load: &'a MockLoad,
    prompt: &'a str,
}

#[allow(clippy::expect_used)] // A live guard owns a count for its prompt.
impl Drop for ActiveDescendant<'_> {
    fn drop(&mut self) {
        let mut streams = self
            .load
            .active_descendant_streams
            .lock()
            .expect("descendant stream tracker poisoned");
        let count = streams
            .get_mut(self.prompt)
            .expect("active descendant missing");
        *count -= 1;
        if *count == 0 {
            streams.remove(self.prompt);
        }
    }
}

#[derive(Clone)]
struct MockLlmConfig {
    epoch: Instant,
    profile: Profile,
    tokens_per_frame: Option<usize>,
    root_tps: u64,
    root_tokens_per_round: usize,
    root_tools_per_round: usize,
    child_tps: u64,
    child_tokens_per_round: usize,
    child_tools_per_round: usize,
}

impl FastMockLlm {
    async fn start(cfg: MockLlmConfig) -> BoxResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base_url = format!("http://{}/v1", listener.local_addr()?);
        let emitted_tokens = Arc::new(AtomicU64::new(0));
        let emitted_tool_calls = Arc::new(AtomicU64::new(0));
        let observed_tool_results = Arc::new(AtomicU64::new(0));
        let requests_served = Arc::new(AtomicU64::new(0));

        let load = Arc::new(MockLoad::default());
        let mock_load = Arc::clone(&load);
        let et = Arc::clone(&emitted_tokens);
        let etc = Arc::clone(&emitted_tool_calls);
        let otr = Arc::clone(&observed_tool_results);
        let rs = Arc::clone(&requests_served);

        let join = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let _ = socket.set_nodelay(true);
                let cfg = cfg.clone();
                let et = Arc::clone(&et);
                let etc = Arc::clone(&etc);
                let otr = Arc::clone(&otr);
                let rs = Arc::clone(&rs);
                let load = Arc::clone(&mock_load);
                tokio::spawn(async move {
                    let _ = handle_conn(socket, cfg, et, etc, otr, rs, load).await;
                });
            }
        });

        Ok(Self {
            base_url,
            emitted_tokens,
            emitted_tool_calls,
            observed_tool_results,
            requests_served,
            load,
            join,
        })
    }
}

async fn write_chunk(socket: &mut tokio::net::TcpStream, payload: &[u8]) -> std::io::Result<()> {
    let header = format!("{:x}\r\n", payload.len());
    socket.write_all(header.as_bytes()).await?;
    socket.write_all(payload).await?;
    socket.write_all(b"\r\n").await?;
    Ok(())
}

#[allow(clippy::expect_used)] // A poisoned tracker invalidates the benchmark.
async fn handle_conn(
    socket: tokio::net::TcpStream,
    cfg: MockLlmConfig,
    emitted_tokens: Arc<AtomicU64>,
    emitted_tool_calls: Arc<AtomicU64>,
    observed_tool_results: Arc<AtomicU64>,
    requests_served: Arc<AtomicU64>,
    load: Arc<MockLoad>,
) -> BoxResult<()> {
    let mut reader = BufReader::new(socket);
    loop {
        let mut req_line = String::new();
        let n = reader.read_line(&mut req_line).await?;
        if n == 0 {
            return Ok(());
        }
        let mut content_length = 0usize;
        let mut keep_alive = true;
        loop {
            let mut line = String::new();
            let read = reader.read_line(&mut line).await?;
            if read == 0 || line == "\r\n" || line == "\n" {
                break;
            }
            let lower = line.to_ascii_lowercase();
            if let Some(v) = lower.strip_prefix("content-length:") {
                content_length = v.trim().parse().unwrap_or(0);
            } else if let Some(v) = lower.strip_prefix("connection:")
                && v.trim().contains("close")
            {
                keep_alive = false;
            }
        }
        let mut body_bytes = vec![0u8; content_length];
        if content_length > 0 {
            reader.read_exact(&mut body_bytes).await?;
        }

        let body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
        let messages = body["messages"].as_array();
        let is_title = messages.is_some_and(|ms| {
            ms.iter().any(|m| {
                m["role"] == "system"
                    && m["content"]
                        .as_str()
                        .is_some_and(|s| s.contains("You are a title generator."))
            })
        });
        let last_is_tool = messages
            .and_then(|ms| ms.last())
            .is_some_and(|m| m["role"] == "tool");
        let tool_results_in_req = messages.map_or(0u64, |ms| {
            ms.iter().rev().take_while(|m| m["role"] == "tool").count() as u64
        });
        let prompt = messages
            .into_iter()
            .flatten()
            .filter(|m| m["role"] == "user")
            .filter_map(|m| m["content"].as_str())
            .find(|text| text.starts_with("BENCH_ROOT ") || text.starts_with("BENCH_CHILD "));

        let stream = reader.get_mut();
        let conn_hdr = if keep_alive { "keep-alive" } else { "close" };
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nTransfer-Encoding: chunked\r\nConnection: {conn_hdr}\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await?;

        let Some(prompt) = prompt.filter(|_| !is_title) else {
            let chunk = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"Bench\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            write_chunk(stream, chunk.as_bytes()).await?;
            stream.write_all(b"0\r\n\r\n").await?;
            stream.flush().await?;
            if !keep_alive {
                return Ok(());
            }
            continue;
        };
        let is_root = prompt.starts_with("BENCH_ROOT ");

        requests_served.fetch_add(1, Ordering::Relaxed);

        if last_is_tool {
            observed_tool_results.fetch_add(tool_results_in_req, Ordering::Relaxed);
            let ts = cfg.epoch.elapsed().as_nanos() as u64;
            let payload = format!(
                "data: {{\"choices\":[{{\"delta\":{{\"role\":\"assistant\",\"content\":\"done ~ht:{ts}~\"}},\"finish_reason\":null}}]}}\n\ndata: {{\"choices\":[{{\"delta\":{{}},\"finish_reason\":\"stop\"}}]}}\n\ndata: [DONE]\n\n"
            );
            write_chunk(stream, payload.as_bytes()).await?;
            emitted_tokens.fetch_add(1, Ordering::Relaxed);
            stream.write_all(b"0\r\n\r\n").await?;
            stream.flush().await?;
            if !keep_alive {
                return Ok(());
            }
            continue;
        }

        let _descendant = (!is_root).then(|| {
            let mut streams = load
                .active_descendant_streams
                .lock()
                .expect("descendant stream tracker poisoned");
            *streams.entry(prompt.to_owned()).or_default() += 1;
            load.peak_active_descendant_streams
                .fetch_max(streams.len() as u64, Ordering::Relaxed);
            ActiveDescendant {
                load: &load,
                prompt,
            }
        });

        let (tps, total_tokens, tool_count) = if is_root || cfg.profile.tool_only() {
            (
                cfg.root_tps.max(1),
                cfg.root_tokens_per_round,
                cfg.root_tools_per_round,
            )
        } else {
            (
                cfg.child_tps.max(1),
                cfg.child_tokens_per_round,
                cfg.child_tools_per_round,
            )
        };

        let role_chunk = b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n";
        write_chunk(stream, role_chunk).await?;

        // Absolute deadlines keep timer wakeup jitter from accumulating at 200 µs per frame.
        let chunk_tokens = cfg.tokens_per_frame.unwrap_or((tps / 500).max(1) as usize);
        let tick_ns = (chunk_tokens as u128 * 1_000_000_000u128) / (tps as u128);
        let start = Instant::now();
        let mut sent = 0usize;
        let mut tick_idx = 0u64;
        while sent < total_tokens {
            let n_tok = (total_tokens - sent).min(chunk_tokens);
            let target = start + Duration::from_nanos((tick_idx as u128 * tick_ns) as u64);
            let now = Instant::now();
            if target > now {
                tokio::time::sleep(target - now).await;
            }
            let ts = cfg.epoch.elapsed().as_nanos() as u64;
            let body_text = format!("{} ~ht:{ts}~", " tok".repeat(n_tok));
            let line = format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{body_text}\"}},\"finish_reason\":null}}]}}\n\n"
            );
            write_chunk(stream, line.as_bytes()).await?;
            emitted_tokens.fetch_add(n_tok as u64, Ordering::Relaxed);
            load.emitted_text_frames.fetch_add(1, Ordering::Relaxed);
            sent += n_tok;
            tick_idx += 1;
        }

        if cfg.profile == Profile::Frames {
            // Include the last frame's scheduled slot in the producer interval.
            let nominal_ns = (total_tokens as u128 * 1_000_000_000 / u128::from(tps)) as u64;
            load.text_stream_ns.store(
                (start.elapsed().as_nanos() as u64).max(nominal_ns),
                Ordering::Relaxed,
            );
        }

        if tool_count > 0
            && let Some((tool_name, arguments)) = cfg.profile.tool()
        {
            let mut tc_buf = String::with_capacity(tool_count * 260);
            for idx in 0..tool_count {
                let d1 = json!({
                    "choices": [{
                        "delta": {
                            "tool_calls": [{
                                "index": idx,
                                "id": format!("call_{idx}"),
                                "type": "function",
                                "function": { "name": tool_name, "arguments": "" }
                            }]
                        },
                        "finish_reason": Value::Null
                    }]
                });
                let d2 = json!({
                    "choices": [{
                        "delta": {
                            "tool_calls": [{
                                "index": idx,
                                "function": { "arguments": arguments }
                            }]
                        },
                        "finish_reason": Value::Null
                    }]
                });
                tc_buf.push_str(&format!("data: {d1}\n\ndata: {d2}\n\n"));
            }
            tc_buf.push_str("data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n");
            write_chunk(stream, tc_buf.as_bytes()).await?;
            emitted_tool_calls.fetch_add(tool_count as u64, Ordering::Relaxed);
        } else {
            let end = b"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            write_chunk(stream, end).await?;
        }
        stream.write_all(b"0\r\n\r\n").await?;
        stream.flush().await?;

        if !keep_alive {
            return Ok(());
        }
    }
}

async fn create_session(
    http: &reqwest::Client,
    base_url: &str,
    workdir: &str,
    parent: Option<&str>,
) -> BoxResult<String> {
    let mut body = json!({
        "agent": "hya-bare",
        "model": "fake/model",
        "workdir": workdir,
    });
    if let Some(p) = parent {
        body["parent"] = json!(p);
    }
    let resp = http
        .post(format!("{base_url}/v2/sessions"))
        .json(&body)
        .send()
        .await?;
    let status = resp.status();
    let v: Value = resp.json().await?;
    if !status.is_success() {
        return Err(format!("create_session {status}: {v}").into());
    }
    v["session"]["id"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("missing session.id in {v}").into())
}

#[derive(Debug)]
enum TurnOutcome {
    Finished,
    Failed,
    Overloaded,
    Rejected,
    Cancelled,
    Error,
}

async fn submit_and_wait_turn(
    http: &reqwest::Client,
    base_url: &str,
    session_id: &str,
    text: &str,
    http_429: &AtomicU64,
    http_5xx: &AtomicU64,
) -> TurnOutcome {
    let Ok(resp) = http
        .post(format!("{base_url}/v2/sessions/{session_id}/turns"))
        .json(&json!({ "prompt": { "text": text } }))
        .send()
        .await
    else {
        return TurnOutcome::Error;
    };
    let status = resp.status();
    if status.as_u16() == 429 {
        http_429.fetch_add(1, Ordering::Relaxed);
        return TurnOutcome::Rejected;
    }
    if status.is_server_error() {
        http_5xx.fetch_add(1, Ordering::Relaxed);
        return TurnOutcome::Error;
    }
    if !status.is_success() {
        return TurnOutcome::Error;
    }
    let Ok(v) = resp.json::<Value>().await else {
        return TurnOutcome::Error;
    };
    let Some(turn_id) = v["turn"]["id"].as_str() else {
        return TurnOutcome::Error;
    };
    let Ok(wait_resp) = http
        .post(format!(
            "{base_url}/v2/sessions/{session_id}/turns/{turn_id}/wait"
        ))
        .json(&json!({}))
        .send()
        .await
    else {
        return TurnOutcome::Error;
    };
    let wstatus = wait_resp.status();
    if wstatus.is_server_error() {
        http_5xx.fetch_add(1, Ordering::Relaxed);
        return TurnOutcome::Error;
    }
    if !wstatus.is_success() {
        return TurnOutcome::Error;
    }
    let Ok(wait_body) = wait_resp.json::<Value>().await else {
        return TurnOutcome::Error;
    };
    match wait_body["state"].as_str() {
        Some("TURN_STATE_FINISHED") => TurnOutcome::Finished,
        Some("TURN_STATE_FAILED") if wait_body["errorCode"] == "overloaded" => {
            TurnOutcome::Overloaded
        }
        Some("TURN_STATE_FAILED") => TurnOutcome::Failed,
        Some("TURN_STATE_CANCELLED") => TurnOutcome::Cancelled,
        _ => TurnOutcome::Error,
    }
}

fn count_received_tokens(delta: &str) -> u64 {
    (delta.matches(" tok").count() + delta.matches("done ~ht:").count()) as u64
}

#[allow(clippy::too_many_arguments)]
async fn run_sse_subscriber(
    http: reqwest::Client,
    url: String,
    root_id: String,
    epoch: Instant,
    stop: Arc<AtomicBool>,
    latencies: Arc<Mutex<Vec<u64>>>,
    frames_seen: Arc<AtomicU64>,
    resyncs: Arc<AtomicU64>,
    received_tokens: Arc<AtomicU64>,
    root_received_tokens: Arc<AtomicU64>,
    ready: oneshot::Sender<()>,
) -> BoxResult<()> {
    let resp = http.get(&url).send().await?.error_for_status()?;
    let _ = ready.send(());
    let mut stream = resp.bytes_stream();
    let mut buf = String::new();
    let mut stopping_since = None;
    let mut local = Vec::with_capacity(8192);
    loop {
        if stop.load(Ordering::Relaxed)
            && stopping_since.get_or_insert_with(Instant::now).elapsed() >= Duration::from_secs(1)
        {
            break;
        }
        let next = tokio::time::timeout(Duration::from_millis(100), stream.next()).await;
        let chunk = match next {
            Ok(Some(Ok(bytes))) => bytes,
            Ok(Some(Err(err))) => return Err(err.into()),
            Ok(None) => return Err("SSE stream closed during the run".into()),
            Err(_) if stop.load(Ordering::Relaxed) => break,
            Err(_) => continue,
        };
        buf.push_str(&String::from_utf8_lossy(&chunk));
        while let Some(sep) = buf.find("\n\n") {
            let block = buf[..sep].to_owned();
            buf.drain(..sep + 2);
            for line in block.lines() {
                let Some(data) = line.strip_prefix("data:") else {
                    continue;
                };
                let data = data.trim();
                if data.is_empty() {
                    continue;
                }
                frames_seen.fetch_add(1, Ordering::Relaxed);
                let Ok(v) = serde_json::from_str::<Value>(data) else {
                    continue;
                };
                if v.get("resync").is_some()
                    || v.get("lagged").is_some()
                    || v.pointer("/event/resync").is_some()
                {
                    resyncs.fetch_add(1, Ordering::Relaxed);
                }
                if let Some(delta) = v
                    .pointer("/event/partAppended/textDelta")
                    .and_then(Value::as_str)
                {
                    let toks = count_received_tokens(delta);
                    if toks > 0 {
                        received_tokens.fetch_add(toks, Ordering::Relaxed);
                        if v.pointer("/event/session").and_then(Value::as_str)
                            == Some(root_id.as_str())
                        {
                            root_received_tokens.fetch_add(toks, Ordering::Relaxed);
                        }
                    }
                    let now_ns = epoch.elapsed().as_nanos() as u64;
                    for emit_ns in parse_markers(delta) {
                        local.push(now_ns.saturating_sub(emit_ns) / 1_000);
                    }
                }
            }
        }
    }
    latencies.lock().await.extend(local);
    Ok(())
}

#[derive(Default)]
struct TurnCounts {
    finished: u64,
    descendants_finished: u64,
    failed: u64,
    cancelled: u64,
    errors: u64,
    overloaded: u64,
    descendants_overloaded: u64,
}

impl TurnCounts {
    fn record(&mut self, outcome: &TurnOutcome, descendant: bool) {
        match outcome {
            TurnOutcome::Finished if descendant => self.descendants_finished += 1,
            TurnOutcome::Finished => self.finished += 1,
            TurnOutcome::Cancelled => self.cancelled += 1,
            TurnOutcome::Failed | TurnOutcome::Overloaded => self.failed += 1,
            TurnOutcome::Rejected | TurnOutcome::Error => {}
        }
        if !matches!(outcome, TurnOutcome::Finished) {
            self.errors += 1;
        }
        if matches!(outcome, TurnOutcome::Overloaded | TurnOutcome::Rejected) {
            self.overloaded += 1;
            self.descendants_overloaded += u64::from(descendant);
        }
    }
}

struct ToolCompletions {
    requests: HashMap<String, i64>,
    latencies: Vec<u64>,
    per_second: Vec<u64>,
    errors: u64,
    overloaded: u64,
    first_error: Option<String>,
}

impl ToolCompletions {
    fn new(seconds: usize) -> Self {
        Self {
            requests: HashMap::new(),
            latencies: Vec::new(),
            per_second: vec![0; seconds],
            errors: 0,
            overloaded: 0,
            first_error: None,
        }
    }

    fn record(
        &mut self,
        payload: &str,
        ts: i64,
        observed: Duration,
        start_ms: i64,
    ) -> BoxResult<()> {
        let event: Value = serde_json::from_str(payload)?;
        match event["type"].as_str() {
            Some("tool_call_requested") => {
                let part = event["part"]
                    .as_str()
                    .ok_or("tool request without a part")?;
                self.requests.insert(part.to_owned(), ts);
            }
            Some("tool_result") => {
                let part = event["part"].as_str().ok_or("tool result without a part")?;
                let requested = self
                    .requests
                    .remove(part)
                    .ok_or("tool result without a request")?;
                let observed_us = observed.as_micros() as i64;
                self.latencies
                    .push((observed_us + (start_ms - requested) * 1_000).max(0) as u64);
                if let Some(count) = self.per_second.get_mut(observed.as_secs() as usize) {
                    *count += 1;
                }
            }
            Some("tool_error") => {
                let part = event["part"].as_str().ok_or("tool error without a part")?;
                self.requests.remove(part);
                self.errors += 1;
                if self.first_error.is_none() {
                    self.first_error = event["message_text"].as_str().map(str::to_owned);
                }
                self.overloaded += u64::from(
                    event.pointer("/value/error/type").and_then(Value::as_str)
                        == Some("overloaded"),
                );
            }
            _ => {}
        }
        Ok(())
    }

    fn into_json(self, elapsed_secs: f64) -> Value {
        let completed = self.latencies.len();
        json!({
            "durable_completions": completed,
            "elapsed_secs_including_drain": round3(elapsed_secs),
            "durable_completions_per_sec": round3(completed as f64 / elapsed_secs.max(0.001)),
            "durable_completions_by_load_second": self.per_second,
            "min_durable_completions_per_load_second": self.per_second.iter().min(),
            "durable_tool_errors": self.errors,
            "first_tool_error": self.first_error,
            "overloaded_tool_errors": self.overloaded,
            "requests_without_terminal_result": self.requests.len(),
            "request_to_durable_observation_latency": LatencyStats::from_micros(self.latencies).to_json(),
        })
    }
}

#[tokio::main]
async fn main() -> BoxResult<()> {
    let cfg = parse_args()?;
    let epoch = Instant::now();
    let duration = Duration::from_secs(cfg.duration_secs);
    let root_tokens = match cfg.profile {
        Profile::Frames => usize::try_from(
            cfg.tps
                .max(1)
                .checked_mul(cfg.duration_secs)
                .ok_or("frame workload token count overflow")?,
        )?,
        Profile::Storm => 1_250,
        _ => 0,
    };
    let child_tokens = match cfg.child_stream_secs {
        Some(secs) => usize::try_from(cfg.subagent_tps.max(1))?
            .checked_mul(secs)
            .ok_or("child workload token count overflow")?,
        None => 120,
    };
    let mock = FastMockLlm::start(MockLlmConfig {
        epoch,
        root_tps: cfg.tps,
        profile: cfg.profile,
        tokens_per_frame: cfg.tokens_per_frame,
        root_tokens_per_round: root_tokens,
        root_tools_per_round: cfg.root_tools_per_round,
        child_tps: cfg.subagent_tps,
        child_tokens_per_round: child_tokens,
        child_tools_per_round: cfg.child_tools_per_round,
    })
    .await?;

    let mut backend = BackendProcess::headless(&BackendSpec {
        binary: cfg.hya_bin.canonicalize()?,
        fake_base_url: mock.base_url.clone(),
        global_args: vec!["--bare".into(), "--yolo".into()],
        serve_args: Vec::new(),
        env: if cfg.profile == Profile::Mcp {
            vec![("HYA_DEFER_SIDEPLANES".into(), "0".into())]
        } else {
            Vec::new()
        },
    })?;

    // Write fixture file for builtin `read` tool; use production CPU-scaled StreamGovernorPolicy defaults.
    std::fs::write(
        backend.root.join("project/fixture.txt"),
        "benchmark fixture line 1\nbenchmark fixture line 2\n",
    )?;

    if cfg.profile == Profile::Mcp {
        let fixture = backend.root.join("project/bench_mcp.py");
        std::fs::write(&fixture, MCP_FIXTURE)?;
        let fixture = serde_json::to_string(&fixture.display().to_string())?;
        let config = backend.root.join("config/hya/config.toml");
        let contents = std::fs::read_to_string(&config)?;
        std::fs::write(
            config,
            format!(
                "{contents}\n[mcp.bench]\ncommand = [\"python3\", {fixture}]\nenabled = true\n"
            ),
        )?;
    }
    backend.reopen()?;
    let base_url = backend.url.clone();
    let workdir = backend.root.join("project").display().to_string();
    let db_path = backend.root.join("sessions.db");
    let backend_pid = backend.pid();

    let http = reqwest::Client::builder()
        .pool_max_idle_per_host(512)
        .tcp_nodelay(true)
        .timeout(Duration::from_secs(cfg.timeout_secs))
        .build()?;

    // Session setup is outside the measured window.
    let root_id = create_session(&http, &base_url, &workdir, None).await?;
    let descendant_count = if cfg.profile == Profile::Storm {
        cfg.subagents
    } else {
        0
    };
    let mut sessions = vec![(root_id.clone(), false)];
    for _ in 0..descendant_count {
        sessions.push((
            create_session(&http, &base_url, &workdir, Some(&root_id)).await?,
            true,
        ));
    }
    if cfg.profile.tool_only() {
        for idx in 1..TOOL_SESSIONS {
            let dir = if cfg.profile == Profile::Mcp {
                let dir = backend.root.join(format!("mcp-workspace-{idx}"));
                std::fs::create_dir(&dir)?;
                dir.display().to_string()
            } else {
                workdir.clone()
            };
            sessions.push((create_session(&http, &base_url, &dir, None).await?, false));
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let fg_sse_lat = Arc::new(Mutex::new(Vec::<u64>::with_capacity(16_384)));
    let fg_sse_frames = Arc::new(AtomicU64::new(0));
    let fg_sse_resyncs = Arc::new(AtomicU64::new(0));
    let fg_received_tokens = Arc::new(AtomicU64::new(0));
    let fg_root_received_tokens = Arc::new(AtomicU64::new(0));
    let gl_sse_lat = Arc::new(Mutex::new(Vec::<u64>::with_capacity(16_384)));
    let gl_sse_frames = Arc::new(AtomicU64::new(0));
    let gl_sse_resyncs = Arc::new(AtomicU64::new(0));
    let gl_received_tokens = Arc::new(AtomicU64::new(0));
    let gl_root_received_tokens = Arc::new(AtomicU64::new(0));

    let sse_client = reqwest::Client::builder().tcp_nodelay(true).build()?;
    let (fg_ready, fg_started) = oneshot::channel();
    let (gl_ready, gl_started) = oneshot::channel();
    let fg_sse_task = tokio::spawn(run_sse_subscriber(
        sse_client.clone(),
        format!("{base_url}/v2/sessions/{root_id}/events/stream?includeDescendants=true"),
        root_id.clone(),
        epoch,
        Arc::clone(&stop),
        Arc::clone(&fg_sse_lat),
        Arc::clone(&fg_sse_frames),
        Arc::clone(&fg_sse_resyncs),
        Arc::clone(&fg_received_tokens),
        Arc::clone(&fg_root_received_tokens),
        fg_ready,
    ));
    let gl_sse_task = tokio::spawn(run_sse_subscriber(
        sse_client,
        format!("{base_url}/v2/events/stream"),
        root_id.clone(),
        epoch,
        Arc::clone(&stop),
        Arc::clone(&gl_sse_lat),
        Arc::clone(&gl_sse_frames),
        Arc::clone(&gl_sse_resyncs),
        Arc::clone(&gl_received_tokens),
        Arc::clone(&gl_root_received_tokens),
        gl_ready,
    ));

    timeout(Duration::from_secs(5), fg_started).await??;
    timeout(Duration::from_secs(5), gl_started).await??;

    let http_429 = Arc::new(AtomicU64::new(0));
    let http_5xx = Arc::new(AtomicU64::new(0));
    let counts = Arc::new(Mutex::new(TurnCounts::default()));

    // Concurrent projection & interactive HTTP probes (simulating TUI refreshes + user edits under storm).
    let proj_messages_lat = Arc::new(Mutex::new(Vec::<u64>::with_capacity(2048)));
    let proj_sessions_lat = Arc::new(Mutex::new(Vec::<u64>::with_capacity(2048)));
    let interactive_lat = Arc::new(Mutex::new(Vec::<u64>::with_capacity(1024)));
    let max_messages_bytes = Arc::new(AtomicU64::new(0));

    let probe_task = {
        let http = http.clone();
        let base_url = base_url.clone();
        let root_id = root_id.clone();
        let stop = Arc::clone(&stop);
        let proj_messages_lat = Arc::clone(&proj_messages_lat);
        let proj_sessions_lat = Arc::clone(&proj_sessions_lat);
        let interactive_lat = Arc::clone(&interactive_lat);
        let max_messages_bytes = Arc::clone(&max_messages_bytes);
        let http_5xx = Arc::clone(&http_5xx);
        tokio::spawn(async move {
            let mut m_lat = Vec::with_capacity(512);
            let mut s_lat = Vec::with_capacity(512);
            let mut i_lat = Vec::with_capacity(256);
            let mut interval = tokio::time::interval(Duration::from_millis(50));
            let mut tick = 0u64;
            while !cfg.profile.tool_only() && !stop.load(Ordering::Relaxed) {
                interval.tick().await;
                tick += 1;
                let t0 = Instant::now();
                if let Ok(r) = http
                    .get(format!("{base_url}/v2/sessions/{root_id}/messages"))
                    .timeout(Duration::from_secs(2))
                    .send()
                    .await
                {
                    if r.status().is_server_error() {
                        http_5xx.fetch_add(1, Ordering::Relaxed);
                    }
                    if let Ok(b) = r.bytes().await {
                        max_messages_bytes.fetch_max(b.len() as u64, Ordering::Relaxed);
                        m_lat.push(t0.elapsed().as_micros() as u64);
                    }
                }
                if tick.is_multiple_of(2) {
                    let t1 = Instant::now();
                    if let Ok(r) = http
                        .get(format!("{base_url}/v2/sessions"))
                        .timeout(Duration::from_secs(2))
                        .send()
                        .await
                    {
                        if r.status().is_server_error() {
                            http_5xx.fetch_add(1, Ordering::Relaxed);
                        }
                        if r.bytes().await.is_ok() {
                            s_lat.push(t1.elapsed().as_micros() as u64);
                        }
                    }
                }
                if tick.is_multiple_of(4) {
                    let t2 = Instant::now();
                    if let Ok(r) = http
                        .patch(format!("{base_url}/v2/sessions/{root_id}"))
                        .json(&json!({ "title": format!("bench-{tick}") }))
                        .timeout(Duration::from_secs(2))
                        .send()
                        .await
                    {
                        if r.status().is_server_error() {
                            http_5xx.fetch_add(1, Ordering::Relaxed);
                        }
                        if r.bytes().await.is_ok() {
                            i_lat.push(t2.elapsed().as_micros() as u64);
                        }
                    }
                }
            }
            proj_messages_lat.lock().await.extend(m_lat);
            proj_sessions_lat.lock().await.extend(s_lat);
            interactive_lat.lock().await.extend(i_lat);
        })
    };

    let db_options = SqliteConnectOptions::new()
        .filename(&db_path)
        .read_only(true);
    let mut db = SqliteConnection::connect_with(&db_options).await?;
    let start_seq: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM event_log")
        .fetch_one(&mut db)
        .await?;
    db.close().await?;
    let load_start = Instant::now();
    let load_start_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
    let (end_load, mut end_at) = oneshot::channel();
    let peak_wal_path = db_path.clone();
    let res_task = tokio::spawn(async move {
        let mut db = SqliteConnection::connect_with(&db_options).await?;
        let mut interval = tokio::time::interval(Duration::from_millis(50));
        let mut seq = start_seq;
        let mut tools = cfg
            .profile
            .tool_only()
            .then(|| ToolCompletions::new(cfg.duration_secs as usize));
        let mut last_progress = load_start;
        let mut max_gap = Duration::ZERO;
        let mut peak_wal = 0;
        let mut peak_open_fds = None;
        let mut sampled_rss = 0.0_f64;
        loop {
            let end = tokio::select! {
                biased;
                end = &mut end_at => Some(end?),
                _ = interval.tick() => None,
            };
            let next = if let Some(tools) = &mut tools {
                let rows: Vec<(i64, String, i64)> = sqlx::query_as(
                    "SELECT seq, CAST(payload AS TEXT), ts FROM event_log WHERE seq > ? ORDER BY seq",
                )
                .bind(seq)
                .fetch_all(&mut db)
                .await?;
                let observed = load_start.elapsed();
                let next = rows.last().map_or(seq, |row| row.0);
                for (_, payload, ts) in rows {
                    tools.record(&payload, ts, observed, load_start_ms)?;
                }
                next
            } else {
                sqlx::query_scalar(
                    "SELECT COALESCE(MAX(seq), ?) FROM event_log WHERE seq > ?
                     AND json_extract(CAST(payload AS TEXT), '$.type') != 'session_titled'",
                )
                .bind(seq)
                .bind(seq)
                .fetch_one(&mut db)
                .await?
            };
            let sampled_at = end.unwrap_or_else(Instant::now);
            if next > seq || end.is_some() {
                max_gap = max_gap.max(sampled_at.saturating_duration_since(last_progress));
                last_progress = sampled_at;
                seq = next;
            }
            peak_wal = peak_wal.max(wal_bytes(&peak_wal_path));
            peak_open_fds = peak_open_fds.max(open_fds(backend_pid));
            if cfg!(target_os = "macos") {
                sampled_rss = sampled_rss.max(read_pid_rss_mib(backend_pid).0);
            }
            if end.is_some() {
                return Ok::<_, Box<dyn Error + Send + Sync>>((
                    peak_wal,
                    peak_open_fds,
                    sampled_rss,
                    max_gap,
                    tools,
                ));
            }
        }
    });

    let mut turns = JoinSet::new();
    for (session, descendant) in sessions {
        let http = http.clone();
        let base_url = base_url.clone();
        let http_429 = Arc::clone(&http_429);
        let http_5xx = Arc::clone(&http_5xx);
        let counts = Arc::clone(&counts);
        turns.spawn(async move {
            let mut round = 0;
            loop {
                round += 1;
                let marker = if descendant {
                    "BENCH_CHILD"
                } else {
                    "BENCH_ROOT"
                };
                let outcome = submit_and_wait_turn(
                    &http,
                    &base_url,
                    &session,
                    &format!("{marker} {session} round {round}"),
                    &http_429,
                    &http_5xx,
                )
                .await;
                counts.lock().await.record(&outcome, descendant);
                if descendant || cfg.profile == Profile::Frames || load_start.elapsed() >= duration
                {
                    break;
                }
                if !matches!(outcome, TurnOutcome::Finished) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        });
    }

    let timed_out = timeout(Duration::from_secs(cfg.timeout_secs), async {
        while let Some(joined) = turns.join_next().await {
            joined?;
        }
        Ok::<_, tokio::task::JoinError>(())
    })
    .await;
    let timed_out = match timed_out {
        Ok(joined) => {
            joined?;
            false
        }
        Err(_) => {
            turns.shutdown().await;
            true
        }
    };
    let finished_at = Instant::now();
    let elapsed_secs = finished_at.duration_since(load_start).as_secs_f64();
    let _ = end_load.send(finished_at);
    stop.store(true, Ordering::Relaxed);
    probe_task.await?;
    fg_sse_task.await??;
    gl_sse_task.await??;
    let drain_ms = finished_at.elapsed().as_secs_f64() * 1_000.0;
    let (peak_wal, peak_open_fds, sampled_rss, max_commit_progress_gap, tools) = res_task.await??;

    let (final_rss_mib, peak_rss_mib) = read_pid_rss_mib(backend_pid);
    let tool_report = tools.map(|tools| tools.into_json(elapsed_secs));
    let counts = std::mem::take(&mut *counts.lock().await);

    let _ = backend.shutdown();

    let fg_stats = LatencyStats::from_micros(std::mem::take(&mut *fg_sse_lat.lock().await));
    let gl_stats = LatencyStats::from_micros(std::mem::take(&mut *gl_sse_lat.lock().await));
    let msg_stats = LatencyStats::from_micros(std::mem::take(&mut *proj_messages_lat.lock().await));
    let sess_stats =
        LatencyStats::from_micros(std::mem::take(&mut *proj_sessions_lat.lock().await));
    let int_stats = LatencyStats::from_micros(std::mem::take(&mut *interactive_lat.lock().await));

    let emitted_toks = mock.emitted_tokens.load(Ordering::Relaxed);
    let received_toks = fg_received_tokens.load(Ordering::Relaxed);
    let root_received_toks = fg_root_received_tokens.load(Ordering::Relaxed);
    let global_received_toks = gl_received_tokens.load(Ordering::Relaxed);
    let emitted_tools = mock.emitted_tool_calls.load(Ordering::Relaxed);
    let obs_tool_res = mock.observed_tool_results.load(Ordering::Relaxed);
    let denom = elapsed_secs.max(0.001);

    let stream_secs = mock.load.text_stream_ns.load(Ordering::Relaxed) as f64 / 1e9;
    let emitted_frames = mock.load.emitted_text_frames.load(Ordering::Relaxed);
    let frame_stream = (cfg.profile == Profile::Frames).then(|| json!({
        "tokens_per_frame": cfg.tokens_per_frame.unwrap_or((cfg.tps / 500).max(1) as usize),
        "offered_tokens": root_tokens,
        "emitted_tokens": emitted_toks,
        "emitted_text_frames": emitted_frames,
        "delivered_foreground_tokens": root_received_toks,
        "delivered_global_tokens": global_received_toks,
        "producer_stream_secs": stream_secs,
        "emitted_frames_per_producer_sec": (stream_secs > 0.0).then(|| emitted_frames as f64 / stream_secs),
        "delivered_tokens_per_producer_sec": (stream_secs > 0.0).then(|| root_received_toks as f64 / stream_secs),
    }));

    let report = json!({
        "tier": "tier2_e2e_server",
        "status": if timed_out { "timeout" } else { "completed" },
        "config": {
            "hya_bin": cfg.hya_bin.display().to_string(),
            "profile": cfg.profile.name(),
            "duration_secs": cfg.duration_secs,
            "tokens_per_frame": cfg.tokens_per_frame,
            "child_tokens_per_round": child_tokens,
            "independent_tool_sessions": if cfg.profile.tool_only() { TOOL_SESSIONS } else { 0 },
            "available_parallelism": std::thread::available_parallelism().ok().map(usize::from),
            "tps": cfg.tps,
            "subagents": cfg.subagents,
            "subagent_tps": cfg.subagent_tps,
            "root_tools_per_round": cfg.root_tools_per_round,
            "child_tools_per_round": cfg.child_tools_per_round,
            "timeout_secs": cfg.timeout_secs,
        },
        "elapsed_secs": round3(elapsed_secs),
        "frame_stream": frame_stream,
        "tools": tool_report,
        "throughput": {
            "requests_served": mock.requests_served.load(Ordering::Relaxed),
            "root_turns_completed": counts.finished,
            "subagents_completed": counts.descendants_finished,
            "turns_failed": counts.failed,
            "turns_cancelled": counts.cancelled,
            "turn_errors": counts.errors,
            "descendant_sessions_requested": descendant_count,
            "peak_simultaneously_active_descendant_sessions": mock.load.peak_active_descendant_streams.load(Ordering::Relaxed),
            "completed_descendant_turns": counts.descendants_finished,
            "overloaded_turn_failures": counts.overloaded,
            "overloaded_descendant_turn_failures": counts.descendants_overloaded,
            "http_429": http_429.load(Ordering::Relaxed),
            "http_5xx": http_5xx.load(Ordering::Relaxed),
            "emitted_tokens": emitted_toks,
            "emitted_tps": round3(emitted_toks as f64 / denom),
            "received_tokens": received_toks,
            "root_received_tokens": root_received_toks,
            "global_received_tokens": global_received_toks,
            "achieved_tps": round3(received_toks as f64 / denom),
            "root_achieved_tps": round3(root_received_toks as f64 / denom),
            "emitted_tool_calls": emitted_tools,
            "observed_tool_results": obs_tool_res,
            "achieved_tools_per_sec": round3(obs_tool_res as f64 / denom),
        },
        "sse": {
            "foreground_frames": fg_sse_frames.load(Ordering::Relaxed),
            "foreground_resyncs": fg_sse_resyncs.load(Ordering::Relaxed),
            "foreground_latency": fg_stats.to_json(),
            "global_frames": gl_sse_frames.load(Ordering::Relaxed),
            "global_resyncs": gl_sse_resyncs.load(Ordering::Relaxed),
            "global_latency": gl_stats.to_json(),
        },
        "http_projections": {
            "get_messages_latency": msg_stats.to_json(),
            "max_messages_bytes": max_messages_bytes.load(Ordering::Relaxed),
            "get_sessions_latency": sess_stats.to_json(),
            "interactive_patch_latency": int_stats.to_json(),
        },
        "resources": {
            "drain_ms": round3(drain_ms),
            "peak_rss_mib": round3(peak_rss_mib.max(sampled_rss)),
            "final_rss_mib": round3(final_rss_mib),
            "peak_wal_bytes": peak_wal,
            "peak_open_fds": peak_open_fds,
            "max_commit_progress_gap_ms": round3(max_commit_progress_gap.as_secs_f64() * 1_000.0),
        },
    });

    let _ = cfg.json_out;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
