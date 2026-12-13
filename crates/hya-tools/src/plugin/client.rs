use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use hya_native_v3_wire::domain::{Event, MessageId, Role, SessionId, ToolCallId};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

use crate::plugin::child_io::codec::{FrameError, MAX_LINE_BYTES};
use crate::plugin::child_io::rpc::scope_reverse_rpc;
use crate::plugin::child_io::{ChildReaper, StdioTransport, lock, spawn_child};
use crate::plugin::error::PluginError;
use crate::plugin::messages::{
    ActivationMetadata, ApiRequestParams, ApiRequestResult, FULL_HISTORY_FRAME_BYTES,
    HostCapabilityParams, HostInfo, InitializeParams, InitializeResult, METHOD_API_REQUEST,
    METHOD_HOST_CAPABILITY, METHOD_INITIALIZE, METHOD_PROVIDER_MODELS,
    METHOD_PROVIDER_OAUTH_EXCHANGE, METHOD_PROVIDER_OAUTH_REFRESH, METHOD_PROVIDER_OAUTH_REVOKE,
    METHOD_PROVIDER_OAUTH_START, METHOD_PROVIDER_STREAM_CANCEL, METHOD_PROVIDER_STREAM_END,
    METHOD_PROVIDER_STREAM_EVENT, METHOD_PROVIDER_STREAM_START, METHOD_SHUTDOWN, METHOD_TOOL_CALL,
    PROTOCOL_VERSION, PROVIDER_NOTIFICATION_FRAME_BYTES, PROVIDER_REQUEST_FRAME_BYTES,
    ProviderModelsParams, ProviderModelsResult, ProviderOAuthExchangeParams,
    ProviderOAuthRefreshParams, ProviderOAuthResult, ProviderOAuthRevokeParams,
    ProviderOAuthRevokeResult, ProviderOAuthStartParams, ProviderOAuthStartResult,
    ProviderStreamCancelParams, ProviderStreamEndParams, ProviderStreamEventParams,
    ProviderStreamStartParams, ProviderStreamStartResult, ProviderWireError, ToolCallParams,
    ToolCallReply,
};
use crate::plugin::protocol::{
    Frame, JsonRpcError, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, codes,
};

pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(30);
pub const INITIALIZE_TIMEOUT: Duration = Duration::from_secs(5);
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

type Capabilities = Arc<StdMutex<HashMap<String, RegisteredCapability>>>;
// Bound both bursts of small deltas and queued wire bytes. One extra channel
// slot is reserved for termination so the transport reader never waits on a stream.
const STREAM_BATCH_LIMIT: usize = 256;
const STREAM_BYTE_LIMIT: usize = 32 * 1024 * 1024;
type QueuedFrame = (ProviderStreamFrame, Option<OwnedSemaphorePermit>);
struct ActiveStream {
    session: SessionId,
    message: MessageId,
    tx: mpsc::Sender<QueuedFrame>,
    bytes: Arc<Semaphore>,
}

impl ActiveStream {
    fn enqueue(&self, events: Vec<Event>, size: u32) -> Result<(), &'static str> {
        for event in &events {
            let (session, message) = match event {
                Event::TextStart {
                    session, message, ..
                }
                | Event::TextDelta {
                    session, message, ..
                }
                | Event::TextEnd {
                    session, message, ..
                }
                | Event::ReasoningStart {
                    session, message, ..
                }
                | Event::ReasoningDelta {
                    session, message, ..
                }
                | Event::ReasoningEnd {
                    session, message, ..
                }
                | Event::ToolInputStart {
                    session, message, ..
                }
                | Event::ToolInputDelta {
                    session, message, ..
                }
                | Event::ToolCallRequested {
                    session, message, ..
                }
                | Event::MessageFinished {
                    session,
                    message,
                    role: Role::Assistant,
                    ..
                } => (session, message),
                _ => return Err("invalid provider output event"),
            };
            if (*session, *message) != (self.session, self.message) {
                return Err("provider output session or message mismatch");
            }
        }
        let overflow = "provider stream buffer overflow";
        if self.tx.capacity() <= 1 {
            return Err(overflow);
        }
        let permit = self
            .bytes
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| overflow)?;
        self.tx
            .try_send((ProviderStreamFrame::Events(events), Some(permit)))
            .map_err(|_| overflow)
    }

    fn finish(self, frame: ProviderStreamFrame) {
        let _ = self.tx.try_send((frame, None));
    }
}

type ProviderStreams = Arc<StdMutex<Option<HashMap<String, ActiveStream>>>>;

#[derive(Debug, Clone)]
pub enum ProviderStreamFrame {
    Events(Vec<Event>),
    End(Option<ProviderWireError>),
    Closed(String),
}

pub struct ProviderStreamHandle {
    stream_id: String,
    client: PluginClient,
    rx: mpsc::Receiver<QueuedFrame>,
}

impl ProviderStreamHandle {
    #[must_use]
    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }

    pub async fn recv(&mut self) -> Option<ProviderStreamFrame> {
        self.rx.recv().await.map(|(frame, _)| frame)
    }
}

impl Drop for ProviderStreamHandle {
    fn drop(&mut self) {
        let active = lock(&self.client.provider_streams)
            .as_mut()
            .and_then(|streams| {
                if self.rx.is_closed() {
                    None
                } else {
                    streams.remove(&self.stream_id)
                }
            });
        if active.is_some() && !self.client.is_closed() {
            let params = json!({ "stream_id": self.stream_id });
            match self
                .client
                .io
                .try_notify(METHOD_PROVIDER_STREAM_CANCEL, params.clone())
            {
                Ok(()) | Err(FrameError::Closed) => {}
                Err(FrameError::ReplyQueueFull) => {
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        let client = self.client.clone();
                        handle.spawn(async move {
                            let _ = client.notify(METHOD_PROVIDER_STREAM_CANCEL, params).await;
                        });
                    }
                }
                Err(_) => {}
            }
        }
    }
}

#[async_trait]
pub trait HostCapabilityHandler: Send + Sync {
    async fn handle(&self, method: &str, params: Value) -> Result<Value, JsonRpcError>;
}

#[derive(Clone)]
struct RegisteredCapability {
    session: Option<SessionId>,
    call: ToolCallId,
    handler: Arc<dyn HostCapabilityHandler>,
    cancelled: CancellationToken,
}

struct CapabilityLease(Capabilities, String);
impl Drop for CapabilityLease {
    fn drop(&mut self) {
        if let Some(e) = lock(&self.0).remove(&self.1) {
            e.cancelled.cancel();
        }
    }
}

#[derive(Clone)]
pub struct PluginClient {
    io: Arc<StdioTransport<PluginError>>,
    capabilities: Capabilities,
    provider_streams: ProviderStreams,
}

pub struct ChildGuard {
    reaper: ChildReaper,
    client: PluginClient,
}

impl ChildGuard {
    #[must_use]
    pub fn pid(&self) -> Option<u32> {
        self.reaper.pid()
    }
    pub async fn shutdown(&mut self) -> Result<ExitStatus, PluginError> {
        self.stop(0).await
    }
    pub async fn terminate(&mut self) -> Result<ExitStatus, PluginError> {
        self.stop(1).await
    }
    pub async fn wait_for_exit(&mut self) -> Result<ExitStatus, PluginError> {
        self.stop(2).await
    }

    async fn stop(&mut self, mode: u8) -> Result<ExitStatus, PluginError> {
        let Some(mut child) = self.reaper.take() else {
            self.client.shutdown().await;
            return Err(PluginError::Closed);
        };
        let io = |e: std::io::Error| PluginError::Io(e.to_string());
        let (status, rpc) = match mode {
            0 => {
                let rpc = self
                    .client
                    .call(METHOD_SHUTDOWN, json!({}), SHUTDOWN_TIMEOUT)
                    .await;
                let st = match tokio::time::timeout(SHUTDOWN_TIMEOUT, child.wait()).await {
                    Ok(Ok(s)) => Ok(s),
                    _ => {
                        let _ = child.kill_group();
                        child.wait().await.map_err(io)
                    }
                };
                (st, rpc.map(drop))
            }
            1 => {
                let kill = child.kill_group().map_err(io);
                (child.wait().await.map_err(io), kill)
            }
            _ => (child.wait().await.map_err(io), Ok(())),
        };
        self.client.shutdown().await;
        let status = status?;
        rpc?;
        Ok(status)
    }

    pub(crate) fn stop_now(&mut self) {
        self.client.io.closer.close(PluginError::Closed);
        self.reaper.kill_now();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.client.io.closer.close(PluginError::Closed);
        let client = self.client.clone();
        self.reaper.drop_reap(|mut c| async move {
            let _ = c.wait().await;
            client.shutdown().await;
        });
    }
}

impl PluginClient {
    pub fn new<R: AsyncRead + Send + Unpin + 'static, W: AsyncWrite + Send + Unpin + 'static>(
        r: R,
        w: W,
    ) -> Self {
        Self::new_with_protocol(r, w, false)
    }

    fn new_with_protocol<
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    >(
        r: R,
        w: W,
        strict: bool,
    ) -> Self {
        let capabilities: Capabilities = Arc::default();
        let caps = capabilities.clone();
        let provider_streams: ProviderStreams = Arc::new(StdMutex::new(Some(HashMap::new())));
        let streams = provider_streams.clone();
        let close_streams = provider_streams.clone();
        let io = StdioTransport::new_with_on_close(
            r,
            w,
            move |bytes, pri, closer| {
                let line =
                    std::str::from_utf8(bytes).map_err(|e| PluginError::Json(e.to_string()))?;
                if line.is_empty() {
                    return if strict {
                        Err(PluginError::Json("blank child stdout".into()))
                    } else {
                        Ok(None)
                    };
                }
                let req = match Frame::parse(line).map_err(PluginError::Json)? {
                    Frame::Response(r) => {
                        closer.complete(r, true);
                        return Ok(None);
                    }
                    Frame::Notification(n) if n.method == METHOD_PROVIDER_STREAM_EVENT => {
                        let stream_id = n.params["stream_id"]
                            .as_str()
                            .ok_or_else(|| PluginError::Json("missing provider stream_id".into()))?
                            .to_owned();
                        let params = serde_json::from_value::<ProviderStreamEventParams>(n.params);
                        let mut guard = lock(&streams);
                        if let Some(map) = guard.as_mut()
                            && let Some(stream) = map.get(&stream_id)
                            && let Err(reason) = params
                                .map_err(|_| "invalid provider output event batch")
                                .and_then(|p| stream.enqueue(p.events, bytes.len() as u32))
                            && let Some(stream) = map.remove(&stream_id)
                        {
                            stream.finish(ProviderStreamFrame::End(Some(ProviderWireError {
                                kind: crate::plugin::messages::ProviderWireErrorKind::Decode,
                                message: reason.into(),
                                status: None,
                                retry_after_ms: None,
                            })));
                            let cancel = JsonRpcNotification::new(
                                METHOD_PROVIDER_STREAM_CANCEL,
                                json!({"stream_id": stream_id}),
                            );
                            let writer = pri.clone();
                            return Ok(Some(Box::pin(async move {
                                let _ = writer.reply(&cancel).await;
                            })));
                        }
                        return Ok(None);
                    }
                    Frame::Notification(n) if n.method == METHOD_PROVIDER_STREAM_END => {
                        let params: ProviderStreamEndParams = serde_json::from_value(n.params)
                            .map_err(|e| PluginError::Json(e.to_string()))?;
                        let tx = lock(&streams)
                            .as_mut()
                            .and_then(|m| m.remove(&params.stream_id));
                        if let Some(tx) = tx {
                            tx.finish(ProviderStreamFrame::End(params.error));
                        }
                        return Ok(None);
                    }
                    Frame::Notification(_) => {
                        return Err(PluginError::Json("unexpected child notification".into()));
                    }
                    Frame::Request(r) if r.method == METHOD_HOST_CAPABILITY => r,
                    Frame::Request(_) => {
                        return Err(PluginError::Json("unexpected child request".into()));
                    }
                };
                let (pri, caps, closer) = (pri.clone(), caps.clone(), closer.clone());
                Ok(Some(Box::pin(async move {
                    let resp = dispatch_host_capability(req, &caps, &closer.token).await;
                    if let Err(e) = pri.reply(&resp).await {
                        closer.close(e.into());
                    }
                })))
            },
            move |err| {
                let reason = err.to_string();
                for (_, tx) in lock(&close_streams).take().into_iter().flatten() {
                    tx.finish(ProviderStreamFrame::Closed(reason.clone()));
                }
            },
        );
        Self {
            io,
            capabilities,
            provider_streams,
        }
    }

    pub async fn shutdown(&self) {
        self.io.shutdown().await;
    }

    pub fn spawn(
        command: &[String],
        cwd: Option<&Path>,
        env: Option<&BTreeMap<String, String>>,
        bundle: bool,
    ) -> Result<(Self, ChildGuard), PluginError> {
        let (reaper, stdout, stdin) =
            spawn_child::<PluginError>(command, cwd, env, bundle, !bundle)?;
        let client = Self::new_with_protocol(stdout, stdin, bundle);
        Ok((client.clone(), ChildGuard { reaper, client }))
    }

    pub async fn initialize(
        &self,
        host: HostInfo,
        activation: Option<ActivationMetadata>,
    ) -> Result<InitializeResult, PluginError> {
        #[derive(Serialize)]
        struct ActInit {
            #[serde(flatten)]
            init: InitializeParams,
            #[serde(flatten)]
            act: ActivationMetadata,
        }
        let init = InitializeParams {
            protocol_version: PROTOCOL_VERSION,
            host,
        };
        let params = match activation {
            Some(act) => to_json(ActInit { init, act })?,
            None => to_json(init)?,
        };
        let res: InitializeResult = from_json(
            self.call(METHOD_INITIALIZE, params, INITIALIZE_TIMEOUT)
                .await?,
        )?;
        res.contributions.validate(&res.plugin.id)?;
        Ok(res)
    }

    pub async fn call(&self, m: &str, p: Value, t: Duration) -> Result<Value, PluginError> {
        self.io
            .call_with_limit(m, p, t, MAX_LINE_BYTES, false)
            .await
    }
    pub(crate) async fn call_with_limit(
        &self,
        m: &str,
        p: Value,
        t: Duration,
        l: usize,
    ) -> Result<Value, PluginError> {
        self.io.call_with_limit(m, p, t, l, false).await
    }
    pub(crate) async fn call_observation(
        &self,
        m: &str,
        p: Value,
        t: Duration,
    ) -> Result<Value, PluginError> {
        self.io.call_with_limit(m, p, t, MAX_LINE_BYTES, true).await
    }

    pub async fn call_tool(
        &self,
        tool: &str,
        session: SessionId,
        call: ToolCallId,
        input: Value,
        capability: Option<Arc<dyn HostCapabilityHandler>>,
        timeout: Duration,
    ) -> Result<ToolCallReply, PluginError> {
        let lease = capability
            .map(|h| self.register_capability(Some(session), call, h))
            .transpose()?;
        let params = to_json(ToolCallParams {
            tool: tool.into(),
            session,
            call,
            input,
            host_capability: lease.as_ref().map(|l| l.1.clone()),
        })?;
        let val = self.call(METHOD_TOOL_CALL, params, timeout).await;
        drop(lease);
        from_json(val?)
    }

    pub async fn request_api(
        &self,
        mut params: ApiRequestParams,
        handler: Arc<dyn HostCapabilityHandler>,
        timeout: Duration,
    ) -> Result<ApiRequestResult, PluginError> {
        let lease = self.register_capability(params.session, params.call, handler)?;
        params.host_capability = lease.1.clone();
        let res = self
            .call(METHOD_API_REQUEST, to_json(params)?, timeout)
            .await;
        drop(lease);
        from_json(res?)
    }

    fn register_capability(
        &self,
        session: Option<SessionId>,
        call: ToolCallId,
        handler: Arc<dyn HostCapabilityHandler>,
    ) -> Result<CapabilityLease, PluginError> {
        if self.is_closed() {
            return Err(PluginError::Closed);
        }
        let mut caps = lock(&self.capabilities);
        let token = loop {
            let c = ToolCallId::new().to_string();
            if !caps.contains_key(&c) {
                break c;
            }
        };
        caps.insert(
            token.clone(),
            RegisteredCapability {
                session,
                call,
                handler,
                cancelled: CancellationToken::new(),
            },
        );
        Ok(CapabilityLease(self.capabilities.clone(), token))
    }

    pub async fn notify(&self, m: &str, p: Value) -> Result<(), PluginError> {
        self.io.notify(m, p).await
    }

    pub async fn call_provider_models(
        &self,
        params: ProviderModelsParams,
        timeout: Duration,
    ) -> Result<ProviderModelsResult, PluginError> {
        let val = self
            .io
            .call_with_limits(
                METHOD_PROVIDER_MODELS,
                to_json(params)?,
                timeout,
                MAX_LINE_BYTES,
                FULL_HISTORY_FRAME_BYTES,
                false,
            )
            .await?;
        from_json(val)
    }

    pub async fn call_provider_oauth_start(
        &self,
        params: ProviderOAuthStartParams,
        timeout: Duration,
    ) -> Result<ProviderOAuthStartResult, PluginError> {
        let val = self
            .io
            .call_with_limits(
                METHOD_PROVIDER_OAUTH_START,
                to_json(params)?,
                timeout,
                MAX_LINE_BYTES,
                MAX_LINE_BYTES,
                false,
            )
            .await?;
        from_json(val)
    }

    pub async fn call_provider_oauth_exchange(
        &self,
        params: ProviderOAuthExchangeParams,
        timeout: Duration,
    ) -> Result<ProviderOAuthResult, PluginError> {
        let val = self
            .io
            .call_with_limits(
                METHOD_PROVIDER_OAUTH_EXCHANGE,
                to_json(params)?,
                timeout,
                MAX_LINE_BYTES,
                MAX_LINE_BYTES,
                false,
            )
            .await?;
        from_json(val)
    }

    pub async fn call_provider_oauth_refresh(
        &self,
        params: ProviderOAuthRefreshParams,
        timeout: Duration,
    ) -> Result<ProviderOAuthResult, PluginError> {
        let val = self
            .io
            .call_with_limits(
                METHOD_PROVIDER_OAUTH_REFRESH,
                to_json(params)?,
                timeout,
                MAX_LINE_BYTES,
                MAX_LINE_BYTES,
                false,
            )
            .await?;
        from_json(val)
    }

    pub async fn call_provider_oauth_revoke(
        &self,
        params: ProviderOAuthRevokeParams,
        timeout: Duration,
    ) -> Result<ProviderOAuthRevokeResult, PluginError> {
        let val = self
            .io
            .call_with_limits(
                METHOD_PROVIDER_OAUTH_REVOKE,
                to_json(params)?,
                timeout,
                MAX_LINE_BYTES,
                MAX_LINE_BYTES,
                false,
            )
            .await?;
        from_json(val)
    }

    pub async fn start_provider_stream(
        &self,
        params: ProviderStreamStartParams,
        timeout: Duration,
    ) -> Result<ProviderStreamHandle, PluginError> {
        self.io
            .raise_notification_limit(PROVIDER_NOTIFICATION_FRAME_BYTES);
        let stream_id = params.stream_id.clone();
        let body = to_json(&params)?;
        let (tx, rx) = mpsc::channel(STREAM_BATCH_LIMIT + 1);
        {
            let mut guard = lock(&self.provider_streams);
            let Some(streams) = guard.as_mut() else {
                return Err(PluginError::Closed);
            };
            if streams.contains_key(&stream_id) {
                return Err(PluginError::Json(format!(
                    "duplicate provider stream id `{stream_id}`"
                )));
            }
            streams.insert(
                stream_id.clone(),
                ActiveStream {
                    session: params.session,
                    message: params.message,
                    tx,
                    bytes: Arc::new(Semaphore::new(STREAM_BYTE_LIMIT)),
                },
            );
        }
        let handle = ProviderStreamHandle {
            stream_id,
            client: self.clone(),
            rx,
        };
        let reply = self
            .io
            .call_with_limits(
                METHOD_PROVIDER_STREAM_START,
                body,
                timeout,
                PROVIDER_REQUEST_FRAME_BYTES,
                MAX_LINE_BYTES,
                false,
            )
            .await
            .and_then(from_json::<ProviderStreamStartResult>);
        if reply?.ok {
            Ok(handle)
        } else {
            Err(PluginError::Json(
                "provider/stream_start returned ok=false".into(),
            ))
        }
    }

    pub async fn cancel_provider_stream(&self, stream_id: &str) -> Result<(), PluginError> {
        if let Some(streams) = lock(&self.provider_streams).as_mut() {
            streams.remove(stream_id);
        }
        self.notify(
            METHOD_PROVIDER_STREAM_CANCEL,
            to_json(ProviderStreamCancelParams {
                stream_id: stream_id.to_owned(),
            })?,
        )
        .await
    }
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.io.is_closed()
    }
    pub(crate) fn same_connection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.io, &other.io)
    }
    #[must_use]
    pub fn closed_token(&self) -> CancellationToken {
        self.io.closer.token.clone()
    }
}

fn to_json(v: impl Serialize) -> Result<Value, PluginError> {
    serde_json::to_value(v).map_err(|e| PluginError::Json(e.to_string()))
}
fn from_json<T: serde::de::DeserializeOwned>(v: Value) -> Result<T, PluginError> {
    serde_json::from_value(v).map_err(|e| PluginError::Json(e.to_string()))
}

async fn dispatch_host_capability(
    req: JsonRpcRequest,
    capabilities: &Capabilities,
    closed: &CancellationToken,
) -> JsonRpcResponse {
    let params: HostCapabilityParams = match serde_json::from_value(req.params) {
        Ok(p) => p,
        Err(e) => return JsonRpcResponse::err(req.id, codes::INVALID_PARAMS, e.to_string()),
    };
    let Some(entry) = lock(capabilities)
        .get(&params.capability)
        .cloned()
        .filter(|e| e.session == params.session && e.call == params.call)
    else {
        return JsonRpcResponse::err(
            req.id,
            codes::CAPABILITY_DENIED,
            "capability is not active for this call",
        );
    };
    let denied = |m: &str| JsonRpcError {
        code: codes::CAPABILITY_DENIED,
        message: m.into(),
        data: None,
    };
    match tokio::select! {
        biased;
        () = entry.cancelled.cancelled() => Err(denied("capability expired")),
        () = closed.cancelled() => Err(denied("plugin connection closed")),
        r = scope_reverse_rpc(entry.handler.handle(&params.method, params.params)) => r,
    } {
        Ok(v) => JsonRpcResponse::ok(req.id, v),
        Err(e) => JsonRpcResponse {
            error: Some(e),
            ..JsonRpcResponse::err(req.id, 0, "")
        },
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use crate::plugin::error::PluginError;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, duplex};

    use super::PluginClient;

    async fn oversized_tail_id_fails_only_its_pipelined_plugin_call() {
        use std::time::{Duration, Instant};

        use crate::plugin::child_io::codec::{MAX_LINE_BYTES, write_frame};
        use crate::plugin::messages::FULL_HISTORY_FRAME_BYTES;
        use crate::plugin::protocol::JsonRpcRequest;

        for large_peer in [false, true] {
            let (client_io, server_io) = duplex(8192);
            let (read, write) = tokio::io::split(client_io);
            let client = PluginClient::new(read, write);
            let (peer_read, mut peer_write) = tokio::io::split(server_io);
            let server = tokio::spawn(async move {
                let mut lines = BufReader::new(peer_read).lines();
                let first: JsonRpcRequest =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                let second: JsonRpcRequest =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                let (big, peer) = if first.method == "big" {
                    (first, second)
                } else {
                    (second, first)
                };
                peer_write
                    .write_all(br#"{"jsonrpc":"2.0","result":{"id":9999,"text":""#)
                    .await
                    .unwrap();
                peer_write.write_all(&vec![b'x'; 2_410_000]).await.unwrap();
                peer_write
                    .write_all(format!("\"}},\"id\":{}}}\n", big.id).as_bytes())
                    .await
                    .unwrap();

                let result = if large_peer {
                    json!("x".repeat(2_410_000))
                } else {
                    json!(true)
                };
                write_frame(
                    &mut peer_write,
                    &json!({"jsonrpc":"2.0","id":peer.id,"result":result}),
                )
                .await
                .unwrap();

                let next: JsonRpcRequest =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                write_frame(
                    &mut peer_write,
                    &json!({"jsonrpc":"2.0","id":next.id,"result":true}),
                )
                .await
                .unwrap();
            });
            let start = Instant::now();
            let deadline = Duration::from_secs(30);
            let big = async {
                let result = client.call("big", json!({}), deadline).await;
                println!(
                    "plugin oversized tail-ID recovery (full-history peer={large_peer}): {:.2?}",
                    start.elapsed()
                );
                result
            };
            let limit = if large_peer {
                FULL_HISTORY_FRAME_BYTES
            } else {
                MAX_LINE_BYTES
            };
            let (big, peer) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(
                    big,
                    client.call_with_limit("peer", json!({}), deadline, limit)
                )
            })
            .await
            .unwrap();
            assert!(
                matches!(big, Err(PluginError::OversizedLine(MAX_LINE_BYTES))),
                "{big:?}"
            );
            let peer = peer.unwrap();
            if large_peer {
                assert_eq!(peer.as_str().unwrap().len(), 2_410_000);
            } else {
                assert_eq!(peer, json!(true));
            }
            assert_eq!(
                client
                    .call("next", json!({}), Duration::from_secs(3))
                    .await
                    .unwrap(),
                json!(true)
            );
            server.await.unwrap();
            client.shutdown().await;
        }
    }

    struct PendingReader(Option<tokio::sync::oneshot::Sender<()>>);

    impl tokio::io::AsyncRead for PendingReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    impl Drop for PendingReader {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    struct BlockingCapability {
        entered: tokio::sync::Notify,
        dropped: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    }

    #[async_trait::async_trait]
    impl super::HostCapabilityHandler for BlockingCapability {
        async fn handle(
            &self,
            _method: &str,
            _params: serde_json::Value,
        ) -> Result<serde_json::Value, super::JsonRpcError> {
            let _probe = PendingReader(self.dropped.lock().unwrap().take());
            self.entered.notify_one();
            std::future::pending().await
        }
    }

    #[cfg(unix)]
    async fn completion_tracker_joins_dropped_unpublished_connection() {
        let tasks = tokio_util::task::TaskTracker::new();
        let (client, guard) =
            crate::plugin::child_io::io_tasks::scope(Some(tasks.clone()), async {
                PluginClient::spawn(
                    &["sh".into(), "-c".into(), "exec sleep 60".into()],
                    None,
                    None,
                    false,
                )
                .unwrap()
            })
            .await;
        assert!(!tasks.is_empty());
        let reader = client.io.tasks.lock().await[0].abort_handle();
        // Drop outside the scoped future: cleanup must use the captured tracker.
        drop(guard);
        tasks.close();
        tokio::time::timeout(std::time::Duration::from_secs(1), tasks.wait())
            .await
            .unwrap();
        assert!(reader.is_finished());
        assert!(client.is_closed());
    }

    async fn shutdown_joins_child_host_capability_requests() {
        let (reader, mut server) = duplex(4096);
        let client = PluginClient::new(reader, tokio::io::sink());
        let (dropped, mut observed) = tokio::sync::oneshot::channel();
        let capability = std::sync::Arc::new(BlockingCapability {
            entered: tokio::sync::Notify::new(),
            dropped: std::sync::Mutex::new(Some(dropped)),
        });
        let session = hya_native_v3_wire::domain::SessionId::new();
        let call = hya_native_v3_wire::domain::ToolCallId::new();
        let _lease = client
            .register_capability(Some(session), call, capability.clone())
            .unwrap();
        let request = json!({
            "jsonrpc":"2.0", "id":7, "method":"host/capability",
            "params": {"capability":_lease.1,"session":session,"call":call,"method":"context.describe","params":{}}
        });
        server
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            capability.entered.notified(),
        )
        .await
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), client.shutdown())
            .await
            .unwrap();
        assert!(
            observed.try_recv().is_ok(),
            "host request task must be destroyed before shutdown returns"
        );
    }

    async fn shutdown_joins_idle_reader_while_client_clones_survive() {
        let (dropped, mut observed) = tokio::sync::oneshot::channel();
        let client = PluginClient::new(PendingReader(Some(dropped)), tokio::io::sink());
        let retained = client.clone();
        tokio::time::timeout(std::time::Duration::from_secs(2), client.shutdown())
            .await
            .unwrap();
        assert!(
            observed.try_recv().is_ok(),
            "reader must be destroyed before shutdown returns"
        );
        assert!(matches!(
            retained
                .call("after-stop", json!({}), std::time::Duration::from_secs(1))
                .await,
            Err(PluginError::Closed)
        ));
        tokio::time::timeout(std::time::Duration::from_secs(2), client.shutdown())
            .await
            .unwrap();
    }

    async fn saturated_client_admits_controls_and_validated_reverse_rpc() {
        use crate::plugin::child_io::rpc::REQUEST_CAPACITY;
        use crate::plugin::messages::{METHOD_INITIALIZE, METHOD_SHUTDOWN};
        use serde_json::Value;
        use std::sync::Arc;
        use std::time::Duration;

        struct NestedCall(PluginClient);

        #[async_trait::async_trait]
        impl super::HostCapabilityHandler for NestedCall {
            async fn handle(
                &self,
                _method: &str,
                _params: Value,
            ) -> Result<Value, crate::plugin::protocol::JsonRpcError> {
                self.0
                    .call("nested", json!({}), Duration::from_secs(2))
                    .await
                    .map_err(|error| crate::plugin::protocol::JsonRpcError {
                        code: crate::plugin::protocol::codes::INTERNAL_ERROR,
                        message: error.to_string(),
                        data: None,
                    })
            }
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            let (mut server_writer, client_reader) = duplex(4096);
            let (client_writer, server_reader) = duplex(4096);
            let client = PluginClient::new(client_reader, client_writer);
            let mut lines = BufReader::new(server_reader).lines();

            let session = hya_native_v3_wire::domain::SessionId::new();
            let call = hya_native_v3_wire::domain::ToolCallId::new();
            let outer = tokio::spawn({
                let client = client.clone();
                async move {
                    client.call_tool(
                        "outer", session, call, json!({}), Some(Arc::new(NestedCall(client.clone()))), super::DEFAULT_CALL_TIMEOUT
                    ).await
                }
            });
            let outer_request: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            let mut ordinary = Vec::new();
            for _ in 1..REQUEST_CAPACITY {
                ordinary.push(tokio::spawn({
                    let client = client.clone();
                    async move { client.call("regular", json!({}), Duration::from_secs(60)).await }
                }));
                let request: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                assert_eq!(request["method"], "regular");
            }
            assert_eq!(client.io.closer.pending.pending_count(), REQUEST_CAPACITY);
            assert!(matches!(
                client.call("excess", json!({}), Duration::from_secs(60)).await,
                Err(PluginError::Overloaded)
            ));

            for method in [METHOD_INITIALIZE, METHOD_SHUTDOWN] {
                let control = client.call(method, json!({}), Duration::from_secs(2));
                let peer = async {
                    let req: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                    assert_eq!(req["method"], method);
                    let reply = json!({"jsonrpc":"2.0","id":req["id"],"result":true});
                    server_writer.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
                };
                assert_eq!(tokio::join!(control, peer).0.unwrap(), json!(true));
            }

            let reverse_request = json!({
                "jsonrpc":"2.0", "id":9000, "method":"host/capability",
                "params":{
                    "capability":outer_request["params"]["host_capability"],"session":session,
                    "call":call,"method":"tools.call","params":{}
                }
            });
            server_writer.write_all(format!("{reverse_request}\n").as_bytes()).await.unwrap();
            let nested: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(nested["method"], "nested");
            let reply = json!({"jsonrpc":"2.0","id":nested["id"],"result":42});
            server_writer.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
            let host_reply: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(host_reply["id"], 9000);
            assert_eq!(host_reply["result"], 42);
            assert_eq!(client.io.closer.pending.pending_count(), REQUEST_CAPACITY);

            for task in ordinary {
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
            }
            assert_eq!(client.io.closer.pending.pending_count(), 1);
            let reply = json!({"jsonrpc":"2.0","id":outer_request["id"],"result":{"ok":true,"output":null}});
            server_writer.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
            assert!(outer.await.unwrap().unwrap().ok);
            assert_eq!(client.io.closer.pending.pending_count(), 0);

            let call = client.call("reused slot", json!({}), Duration::from_millis(1));
            assert!(matches!(call.await, Err(PluginError::Timeout { .. })));
            assert_eq!(client.io.closer.pending.pending_count(), 0);
            assert!(client.io.admission.try_acquire("regular").unwrap().is_some());
        }).await.unwrap();
    }

    async fn response_wins_over_a_stalled_batch_flush() {
        use std::time::Duration;

        let (writer, peer_read) = duplex(256);
        let (mut peer_write, reader) = duplex(256);
        let client = PluginClient::new(reader, writer);
        let call = client.call("first", json!({}), Duration::from_secs(1));
        let later = client.notify("later", json!("x".repeat(4096)));
        let mut later = std::pin::pin!(later);
        let mut call = std::pin::pin!(call);

        // Poll both producers before the writer can form its batch.
        tokio::select! {
            biased;
            result = &mut call => panic!("request completed early: {result:?}"),
            () = std::future::ready(()) => {}
        }
        tokio::select! {
            biased;
            result = &mut later => panic!("notification completed early: {result:?}"),
            () = std::future::ready(()) => {}
        }

        let peer = async {
            let mut lines = BufReader::new(peer_read).lines();
            let request: serde_json::Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(request["method"], "first");
            let reply = json!({"jsonrpc":"2.0", "id":request["id"], "result":true});
            peer_write
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
            // Keep the peer alive without reading the rest of the larger frame.
            lines
        };
        let (result, _unread) = tokio::join!(call, peer);
        assert_eq!(result.unwrap(), json!(true));
        tokio::select! {
            biased;
            result = &mut later => panic!("later frame should still be blocked: {result:?}"),
            () = std::future::ready(()) => {}
        }
    }

    async fn notifications_preserve_broken_pipe_errors() {
        let (writer, peer_read) = duplex(256);
        let (_peer_write, reader) = duplex(256);
        drop(peer_read);
        let client = PluginClient::new(reader, writer);
        let (first, second) = tokio::join!(
            client.notify("first", json!({})),
            client.notify("second", json!("x".repeat(8192))),
        );
        for result in [first, second] {
            assert!(
                matches!(result, Err(PluginError::Io(message)) if message.contains("broken pipe"))
            );
        }
    }

    async fn close_signal_fires_after_successful_reply_followed_by_eof() {
        let (mut server_writer, client_reader) = duplex(1024);
        let (client_writer, server_reader) = duplex(1024);
        let client = PluginClient::new(client_reader, client_writer);
        let call_client = client.clone();
        let call_task = tokio::spawn(async move {
            call_client
                .call("test/method", json!({}), std::time::Duration::from_secs(60))
                .await
        });

        let mut lines = BufReader::new(server_reader).lines();
        let line = lines.next_line().await.unwrap().unwrap();
        let request: serde_json::Value = serde_json::from_str(&line).unwrap();
        let response = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": request["id"],
            "result": {"ok": true},
        }))
        .unwrap();
        server_writer.write_all(&response).await.unwrap();
        server_writer.write_all(b"\n").await.unwrap();
        server_writer.shutdown().await.unwrap();

        let result = call_task.await.unwrap().unwrap();
        assert_eq!(result, json!({"ok": true}));

        let closed = client.closed_token();
        tokio::time::timeout(std::time::Duration::from_millis(250), closed.cancelled())
            .await
            .unwrap();
    }

    async fn lifecycle_timeout_closes_bundle_during_blocked_write() {
        let (_reader_peer, client_reader) = duplex(1);
        let (client_writer, _writer_peer) = duplex(1);
        let client = PluginClient::new_with_protocol(client_reader, client_writer, true);
        let method = super::METHOD_INITIALIZE;
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            client.call(
                method,
                json!({"payload": "x".repeat(4096)}),
                std::time::Duration::from_millis(20),
            ),
        )
        .await
        .unwrap();

        assert!(matches!(
            result,
            Err(PluginError::Timeout { method: timed_out_method })
                if timed_out_method == method
        ));
        assert!(client.is_closed());
    }

    async fn bundle_timeout_revokes_capability_and_preserves_in_flight_sibling() {
        use std::{sync::Arc, time::Duration};

        let command = [
            "python3",
            "-u",
            "-c",
            r#"
import json, sys

def send(**frame):
    print(json.dumps(dict(jsonrpc="2.0", **frame)))

slow = sibling = None
for line in sys.stdin:
    req = json.loads(line)
    method = req.get("method")
    if method == "initialize":
        send(id=req["id"], result={
            "protocol_version": 1,
            "plugin": {"id": "timeout-fixture", "version": "0.1.0", "kind": "rust"},
            "hooks": [], "tools": []
        })
    elif method == "tool/call":
        slow = req["id"]
        p = req["params"]
        send(id=9000, method="host/capability", params={
            "capability": p["host_capability"], "session": p["session"],
            "call": p["call"], "method": "context.describe", "params": {}
        })
    elif method == "sibling":
        sibling = req["id"]
    elif req.get("id") == 9000:
        assert req["error"]["code"] == -32001 and slow is not None and sibling is not None
        send(id=slow, result={"ok": True, "output": "late"})
        send(id=sibling, result={"done": True})
    elif method == "shutdown":
        send(id=req["id"], result={})
        break
"#,
        ]
        .map(str::to_owned);
        let cwd = std::env::current_dir().unwrap();
        let (client, mut guard) = PluginClient::spawn(&command, Some(&cwd), None, true).unwrap();
        client
            .initialize(
                super::HostInfo {
                    name: "hya".into(),
                    version: "test".into(),
                },
                None,
            )
            .await
            .unwrap();

        let (dropped, mut observed) = tokio::sync::oneshot::channel();
        let capability = Arc::new(BlockingCapability {
            entered: tokio::sync::Notify::new(),
            dropped: std::sync::Mutex::new(Some(dropped)),
        });
        let slow = client.call_tool(
            "slow",
            hya_native_v3_wire::domain::SessionId::new(),
            hya_native_v3_wire::domain::ToolCallId::new(),
            json!({}),
            Some(capability.clone()),
            Duration::from_millis(500),
        );
        let sibling = client.call("sibling", json!({}), Duration::from_secs(3));
        let inspect = async {
            tokio::time::timeout(Duration::from_secs(2), capability.entered.notified())
                .await
                .unwrap();
            assert_eq!(client.io.closer.pending.pending_count(), 2);
            assert_eq!(super::lock(&client.capabilities).len(), 1);
        };
        let (slow, sibling, ()) = tokio::join!(slow, sibling, inspect);
        assert!(matches!(slow, Err(PluginError::Timeout { .. })));
        assert_eq!(sibling.unwrap(), json!({"done": true}));
        assert!(!client.is_closed());
        assert_eq!(client.io.closer.pending.pending_count(), 0);
        assert!(super::lock(&client.capabilities).is_empty());
        assert!(
            observed.try_recv().is_ok(),
            "expired host operation must be dropped"
        );
        guard.shutdown().await.unwrap();
    }

    async fn tool_waves_receive_priority_replies_with_a_full_request_lane() {
        use crate::plugin::child_io::rpc::REQUEST_CAPACITY;
        use serde_json::Value;
        use std::{sync::Arc, time::Duration};

        struct Echo(tokio::sync::mpsc::UnboundedSender<()>);

        #[async_trait::async_trait]
        impl super::HostCapabilityHandler for Echo {
            async fn handle(
                &self,
                _method: &str,
                params: Value,
            ) -> Result<Value, super::JsonRpcError> {
                self.0.send(()).unwrap();
                Ok(params)
            }
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            let (client_write, child_read) = duplex(1024);
            let (mut child_write, client_read) = duplex(4096);
            let client = PluginClient::new_with_protocol(client_read, client_write, true);
            let mut lines = BufReader::new(child_read);
            let (handled, mut observed) = tokio::sync::mpsc::unbounded_channel();
            let handler = Arc::new(Echo(handled));
            for _ in 0..2 {
                let calls = (0..4)
                    .map(|_| {
                        tokio::spawn({
                            let client = client.clone();
                            let handler = handler.clone();
                            async move {
                                client
                                    .call_tool(
                                        "outer",
                                        hya_native_v3_wire::domain::SessionId::new(),
                                        hya_native_v3_wire::domain::ToolCallId::new(),
                                        json!({}),
                                        Some(handler),
                                        super::DEFAULT_CALL_TIMEOUT,
                                    )
                                    .await
                            }
                        })
                    })
                    .collect::<Vec<_>>();

                let mut tool_ids = Vec::new();
                let mut reverses = String::new();
                let mut line = String::new();
                for reverse_id in 9000..9004 {
                    line.clear();
                    lines.read_line(&mut line).await.unwrap();
                    let tool: Value = serde_json::from_str(&line).unwrap();
                    assert_eq!(tool["method"], "tool/call");
                    tool_ids.push(tool["id"].clone());
                    let p = &tool["params"];
                    let reverse = json!({
                        "jsonrpc": "2.0", "id": reverse_id, "method": "host/capability",
                        "params": {"capability": p["host_capability"], "call": p["call"],
                            "session": p["session"], "method": "echo", "params": reverse_id}
                    });
                    reverses.push_str(&format!("{reverse}\n"));
                }

                let blocking = tokio::spawn({
                    let client = client.clone();
                    async move { client.notify("block", json!("x".repeat(16384))).await }
                });
                // Wait until the writer is stuck in the large frame on the 1 KiB pipe.
                assert_eq!(
                    tokio::io::AsyncReadExt::read_u8(&mut lines).await.unwrap(),
                    b'{'
                );
                let params = json!({});
                let mut queued = (0..REQUEST_CAPACITY)
                    .map(|_| Box::pin(client.notify("queued", params.clone())))
                    .collect::<Vec<_>>();
                // Poll each producer once while the writer is blocked. Each queues a
                // frame and waits for its flush, occupying every request-lane slot.
                for call in &mut queued {
                    tokio::select! {
                        biased;
                        result = call => panic!("queued frame completed early: {result:?}"),
                        () = std::future::ready(()) => {}
                    }
                }
                child_write.write_all(reverses.as_bytes()).await.unwrap();
                for _ in 0..4 {
                    observed.recv().await.unwrap();
                }

                line.clear();
                lines.read_line(&mut line).await.unwrap(); // finish the active large frame
                blocking.await.unwrap().unwrap();
                let mut ids = Vec::new();
                for _ in 0..4 {
                    line.clear();
                    lines.read_line(&mut line).await.unwrap();
                    let reply: Value = serde_json::from_str(&line).unwrap();
                    assert_eq!(reply["id"], reply["result"]);
                    ids.push(reply["id"].as_u64().unwrap());
                }
                ids.sort_unstable();
                assert_eq!(ids, [9000, 9001, 9002, 9003]);

                for id in tool_ids {
                    let reply =
                        json!({"jsonrpc": "2.0", "id": id, "result": {"ok": true, "output": null}});
                    child_write
                        .write_all(format!("{reply}\n").as_bytes())
                        .await
                        .unwrap();
                }
                for call in calls {
                    assert!(call.await.unwrap().unwrap().ok);
                }
                for _ in 0..REQUEST_CAPACITY {
                    line.clear();
                    lines.read_line(&mut line).await.unwrap();
                    let request: Value = serde_json::from_str(&line).unwrap();
                    assert_eq!(request["method"], "queued");
                }
                for call in queued {
                    call.await.unwrap();
                }
            }
        })
        .await
        .unwrap();
    }

    async fn bundle_transport_rejects_child_originated_request() {
        let (mut server_writer, client_reader) = duplex(1024);
        let (client_writer, _server_reader) = duplex(1024);
        let client = PluginClient::new_with_protocol(client_reader, client_writer, true);
        let request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "child/request",
            "params": {"value": true},
        }))
        .unwrap();

        server_writer.write_all(&request).await.unwrap();
        server_writer.write_all(b"\n").await.unwrap();

        let closed = client.closed_token();
        tokio::time::timeout(std::time::Duration::from_millis(250), closed.cancelled())
            .await
            .unwrap();
        assert!(client.is_closed());
    }

    async fn bundle_transport_rejects_child_originated_notification() {
        let (mut server_writer, client_reader) = duplex(1024);
        let (client_writer, _server_reader) = duplex(1024);
        let client = PluginClient::new_with_protocol(client_reader, client_writer, true);
        let notification = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "method": "child/notification",
            "params": {"value": true},
        }))
        .unwrap();

        server_writer.write_all(&notification).await.unwrap();
        server_writer.write_all(b"\n").await.unwrap();

        let closed = client.closed_token();
        tokio::time::timeout(std::time::Duration::from_millis(250), closed.cancelled())
            .await
            .unwrap();
        assert!(client.is_closed());
    }

    async fn bundle_transport_rejects_blank_stdout_frame() {
        let (mut server_writer, client_reader) = duplex(1024);
        let (client_writer, _server_reader) = duplex(1024);
        let client = PluginClient::new_with_protocol(client_reader, client_writer, true);

        server_writer.write_all(b"\n").await.unwrap();

        let closed = client.closed_token();
        tokio::time::timeout(std::time::Duration::from_millis(250), closed.cancelled())
            .await
            .unwrap();
        assert!(client.is_closed());
    }

    #[tokio::test]
    async fn plugin_stdio_oversized_stalled_and_close_semantics() {
        oversized_tail_id_fails_only_its_pipelined_plugin_call().await;
        response_wins_over_a_stalled_batch_flush().await;
        notifications_preserve_broken_pipe_errors().await;
        close_signal_fires_after_successful_reply_followed_by_eof().await;
    }

    #[tokio::test]
    async fn plugin_stdio_strict_protocol_and_lifecycle_timeout() {
        bundle_transport_rejects_child_originated_request().await;
        bundle_transport_rejects_child_originated_notification().await;
        bundle_transport_rejects_blank_stdout_frame().await;
        lifecycle_timeout_closes_bundle_during_blocked_write().await;
    }

    #[tokio::test]
    async fn plugin_stdio_shutdown_and_completion_tracker() {
        completion_tracker_joins_dropped_unpublished_connection().await;
        shutdown_joins_child_host_capability_requests().await;
        shutdown_joins_idle_reader_while_client_clones_survive().await;
    }

    #[tokio::test]
    async fn plugin_stdio_backpressure_reverse_rpc_and_capability_timeout() {
        saturated_client_admits_controls_and_validated_reverse_rpc().await;
        bundle_timeout_revokes_capability_and_preserves_in_flight_sibling().await;
        tool_waves_receive_priority_replies_with_a_full_request_lane().await;
    }

    use super::ProviderStreamFrame;
    use crate::plugin::messages::ProviderStreamStartParams;
    use hya_native_v3_wire::domain::{Event, MessageId, PartId, SessionId};
    use std::collections::BTreeMap;
    use std::time::Duration;

    fn make_start(stream_id: &str) -> ProviderStreamStartParams {
        ProviderStreamStartParams {
            stream_id: stream_id.into(),
            kind: "mock".into(),
            provider_id: "mock".into(),
            base_url: "https://example.invalid/v1".into(),
            credential: None,
            session: SessionId::new(),
            message: MessageId::new(),
            model: "mock-1".into(),
            system: None,
            messages: Vec::new(),
            tools: Vec::new(),
            temperature: None,
            max_output_tokens: None,
            output_limit: None,
            reasoning_effort: None,
            images: true,
            prompt_cache: false,
            headers: BTreeMap::new(),
            compat: json!({}),
            proxy: None,
        }
    }

    #[tokio::test]
    async fn provider_cancels_start_before_ack() {
        for abort in [true, false] {
            let (reader, mut peer) = duplex(8192);
            let (writer, peer_reader) = duplex(8192);
            let client = PluginClient::new(reader, writer);
            let mut lines = BufReader::new(peer_reader).lines();
            let task = tokio::spawn({
                let client = client.clone();
                async move {
                    client
                        .start_provider_stream(
                            make_start("pending"),
                            if abort {
                                Duration::from_secs(5)
                            } else {
                                Duration::from_millis(50)
                            },
                        )
                        .await
                }
            });
            let start: serde_json::Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(start["method"], "provider/stream_start");
            if abort {
                task.abort();
                assert!(task.await.err().unwrap().is_cancelled());
            } else {
                assert!(matches!(
                    task.await.unwrap(),
                    Err(PluginError::Timeout { .. })
                ));
            }
            let cancel: serde_json::Value = serde_json::from_str(
                &tokio::time::timeout(Duration::from_secs(2), lines.next_line())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(cancel["method"], "provider/stream_cancel");
            assert_eq!(cancel["params"]["stream_id"], "pending");
            assert!(
                super::lock(&client.provider_streams)
                    .as_ref()
                    .unwrap()
                    .is_empty()
            );
            peer.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn provider_rejects_entire_batch_and_isolates_failed_stream() {
        for mode in ["variant", "session", "message", "overflow"] {
            let (reader, mut peer) = duplex(65536);
            let (writer, peer_reader) = duplex(65536);
            let client = PluginClient::new(reader, writer);
            let mut lines = BufReader::new(peer_reader).lines();
            let start = make_start("failed");
            let event = json!({"type":"text_end", "part":PartId::new(), "session":start.session, "message":start.message});
            let requests = async {
                tokio::join!(
                    client.start_provider_stream(start, Duration::from_secs(2)),
                    client.start_provider_stream(make_start("sibling"), Duration::from_secs(2))
                )
            };
            let ack = async {
                for _ in 0..2 {
                    let req: serde_json::Value =
                        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                    let ack = json!({"jsonrpc":"2.0","id":req["id"],"result":{"ok":true}});
                    peer.write_all(format!("{ack}\n").as_bytes()).await.unwrap();
                }
            };
            let ((failed, sibling), ()) = tokio::join!(requests, ack);
            let (mut failed, mut sibling) = (failed.unwrap(), sibling.unwrap());
            let mut bad = event.clone();
            match mode {
                "variant" => bad = json!({"type":"session_unarchived", "session":event["session"]}),
                "session" => bad["session"] = json!(SessionId::new()),
                "message" => bad["message"] = json!(MessageId::new()),
                _ => {}
            }
            let count = if mode == "overflow" {
                super::STREAM_BATCH_LIMIT + 1
            } else {
                1
            };
            let batch = json!({"jsonrpc":"2.0","method":"provider/stream_event","params":{"stream_id":"failed","events":[event, bad]}});
            for _ in 0..count {
                peer.write_all(format!("{batch}\n").as_bytes())
                    .await
                    .unwrap();
            }
            let end = json!({"jsonrpc":"2.0","method":"provider/stream_end","params":{"stream_id":"sibling","error":null}});
            peer.write_all(format!("{end}\n").as_bytes()).await.unwrap();
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(2), sibling.recv())
                    .await
                    .unwrap(),
                Some(ProviderStreamFrame::End(None))
            ));
            let cancel: serde_json::Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(cancel["method"], "provider/stream_cancel");
            assert_eq!(cancel["params"]["stream_id"], "failed");
            for _ in 1..count {
                assert!(matches!(
                    failed.recv().await,
                    Some(ProviderStreamFrame::Events(_))
                ));
            }
            assert!(
                matches!(failed.recv().await, Some(ProviderStreamFrame::End(Some(e))) if e.message.contains(match mode {"overflow" => "overflow", "variant" => "invalid", _ => "mismatch"}))
            );
            assert!(failed.recv().await.is_none());
        }
    }

    #[tokio::test]
    async fn provider_stream_multiplexing_cancel_large_frame_and_close() {
        use crate::plugin::messages::{
            METHOD_PROVIDER_STREAM_CANCEL, METHOD_PROVIDER_STREAM_END,
            METHOD_PROVIDER_STREAM_EVENT, METHOD_PROVIDER_STREAM_START, ProviderWireError,
            ProviderWireErrorKind,
        };

        // 1. Concurrent multiplexing + >1 MiB notification frame + structured RPC error data.
        let (client_write, server_read) = duplex(64 * 1024);
        let (mut server_write, client_read) = duplex(64 * 1024);
        let client = PluginClient::new_with_protocol(client_read, client_write, true);
        let mut lines = BufReader::new(server_read).lines();

        let s1_params = make_start("s1");
        let s2_params = make_start("s2");
        let (s1_sess, s1_msg, s1_part) = (s1_params.session, s1_params.message, PartId::new());
        let (s2_sess, s2_msg, s2_part) = (s2_params.session, s2_params.message, PartId::new());

        let big_delta = "x".repeat(1_300_000);
        let big_delta_clone = big_delta.clone();
        let server = tokio::spawn(async move {
            let mut started = Vec::new();
            for _ in 0..2 {
                let req: serde_json::Value =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                assert_eq!(req["method"], METHOD_PROVIDER_STREAM_START);
                started.push((
                    req["id"].as_u64().unwrap(),
                    req["params"]["stream_id"].as_str().unwrap().to_owned(),
                ));
            }
            for (id, _) in &started {
                let rep = json!({"jsonrpc":"2.0","id":id,"result":{"ok":true}});
                server_write
                    .write_all(format!("{rep}\n").as_bytes())
                    .await
                    .unwrap();
            }
            let ev_s1_a = Event::TextDelta {
                session: s1_sess,
                message: s1_msg,
                part: s1_part,
                delta: big_delta_clone,
            };
            let ev_s2 = Event::TextDelta {
                session: s2_sess,
                message: s2_msg,
                part: s2_part,
                delta: "second".into(),
            };
            for notif in [
                json!({"jsonrpc":"2.0","method":METHOD_PROVIDER_STREAM_EVENT,"params":{"stream_id":"s2","events":[ev_s2]}}),
                json!({"jsonrpc":"2.0","method":METHOD_PROVIDER_STREAM_EVENT,"params":{"stream_id":"s1","events":[ev_s1_a]}}),
                json!({"jsonrpc":"2.0","method":METHOD_PROVIDER_STREAM_END,"params":{"stream_id":"s1","error":null}}),
                json!({"jsonrpc":"2.0","method":METHOD_PROVIDER_STREAM_END,"params":{"stream_id":"s2","error":{"kind":"http_status","status":429,"message":"slow down","retry_after_ms":250}}}),
            ] {
                server_write
                    .write_all(format!("{notif}\n").as_bytes())
                    .await
                    .unwrap();
            }
            // 2. Test start_provider_stream RPC error with structured data.
            let err_req: serde_json::Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            let err_rep = json!({
                "jsonrpc": "2.0",
                "id": err_req["id"],
                "error": {
                    "code": -32000,
                    "message": "bad auth",
                    "data": {"kind": "auth_expired", "message": "sign in again"}
                }
            });
            server_write
                .write_all(format!("{err_rep}\n").as_bytes())
                .await
                .unwrap();

            let cancelled: serde_json::Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(cancelled["params"]["stream_id"], "s-err");
            // 3. Test drop-cancel notification.
            let c_req: serde_json::Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(c_req["params"]["stream_id"], "s-cancel");
            server_write
                .write_all(
                    format!(
                        "{}\n",
                        json!({"jsonrpc":"2.0","id":c_req["id"],"result":{"ok":true}})
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            let cancel_notif: serde_json::Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(cancel_notif["method"], METHOD_PROVIDER_STREAM_CANCEL);
            assert_eq!(cancel_notif["params"]["stream_id"], "s-cancel");
            assert!(cancel_notif.get("id").is_none());

            // 4. Test transport close fails all active streams.
            for _ in 0..2 {
                let req: serde_json::Value =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                server_write
                    .write_all(
                        format!(
                            "{}\n",
                            json!({"jsonrpc":"2.0","id":req["id"],"result":{"ok":true}})
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
            drop(server_write);
        });

        let (h1, h2) = tokio::join!(
            client.start_provider_stream(s1_params, Duration::from_secs(5)),
            client.start_provider_stream(s2_params, Duration::from_secs(5)),
        );
        let (mut h1, mut h2) = (h1.unwrap(), h2.unwrap());
        match h1.recv().await.unwrap() {
            ProviderStreamFrame::Events(evs) => {
                assert_eq!(evs.len(), 1);
                match &evs[0] {
                    Event::TextDelta { delta, .. } => assert_eq!(delta.len(), big_delta.len()),
                    other => panic!("unexpected event: {other:?}"),
                }
            }
            other => panic!("unexpected frame: {other:?}"),
        }
        assert!(matches!(
            h1.recv().await,
            Some(ProviderStreamFrame::End(None))
        ));

        match h2.recv().await.unwrap() {
            ProviderStreamFrame::Events(evs) => {
                assert!(matches!(&evs[0], Event::TextDelta { delta, .. } if delta == "second"));
            }
            other => panic!("unexpected frame: {other:?}"),
        }
        match h2.recv().await.unwrap() {
            ProviderStreamFrame::End(Some(ProviderWireError {
                kind: ProviderWireErrorKind::HttpStatus,
                status: Some(429),
                retry_after_ms: Some(250),
                ..
            })) => {}
            other => panic!("unexpected end frame: {other:?}"),
        }

        let err = client
            .start_provider_stream(make_start("s-err"), Duration::from_secs(5))
            .await
            .err()
            .unwrap();
        match err {
            PluginError::Rpc {
                data: Some(data), ..
            } => {
                let wire: ProviderWireError = serde_json::from_value(data).unwrap();
                assert_eq!(wire.kind, ProviderWireErrorKind::AuthExpired);
                assert_eq!(wire.message, "sign in again");
            }
            other => panic!("expected Rpc with data, got {other:?}"),
        }

        let cancel_handle = client
            .start_provider_stream(make_start("s-cancel"), Duration::from_secs(5))
            .await
            .unwrap();
        drop(cancel_handle);

        let mut close_a = client
            .start_provider_stream(make_start("s-close-a"), Duration::from_secs(5))
            .await
            .unwrap();
        let mut close_b = client
            .start_provider_stream(make_start("s-close-b"), Duration::from_secs(5))
            .await
            .unwrap();
        server.await.unwrap();
        assert!(matches!(
            close_a.recv().await,
            Some(ProviderStreamFrame::Closed(_))
        ));
        assert!(matches!(
            close_b.recv().await,
            Some(ProviderStreamFrame::Closed(_))
        ));
        client.shutdown().await;
    }

    #[tokio::test]
    async fn oversized_provider_notification_closes_transport_and_fails_active_stream() {
        use crate::plugin::messages::{
            METHOD_PROVIDER_STREAM_END, METHOD_PROVIDER_STREAM_EVENT, METHOD_PROVIDER_STREAM_START,
            PROVIDER_NOTIFICATION_FRAME_BYTES,
        };
        let (client_side, server_side) = duplex(128 * 1024);
        let (cr, cw) = tokio::io::split(client_side);
        let (sr, mut sw) = tokio::io::split(server_side);
        let client = PluginClient::new(cr, cw);
        let session = SessionId::new();
        let message = MessageId::new();

        let server = tokio::spawn(async move {
            let mut lines = BufReader::new(sr).lines();
            let req: serde_json::Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(req["method"], METHOD_PROVIDER_STREAM_START);
            sw.write_all(
                format!(
                    "{}\n",
                    json!({"jsonrpc":"2.0","id":req["id"],"result":{"ok":true}})
                )
                .as_bytes(),
            )
            .await
            .unwrap();

            // Emit an oversized `provider/stream_event` notification (> PROVIDER_NOTIFICATION_FRAME_BYTES)
            // followed by a normal `provider/stream_end` (error: null).
            // The host MUST fail the active stream explicitly rather than silently dropping the
            // oversized delta and treating stream_end as a successful completion.
            let huge_delta = "x".repeat(PROVIDER_NOTIFICATION_FRAME_BYTES + 1024);
            let oversized = json!({
                "jsonrpc": "2.0",
                "method": METHOD_PROVIDER_STREAM_EVENT,
                "params": {
                    "stream_id": "s-oversize",
                    "events": [Event::TextDelta { session, message, part: PartId::new(), delta: huge_delta }]
                }
            });
            let _ = sw.write_all(format!("{oversized}\n").as_bytes()).await;
            let end = json!({
                "jsonrpc": "2.0",
                "method": METHOD_PROVIDER_STREAM_END,
                "params": { "stream_id": "s-oversize", "error": null }
            });
            let _ = sw.write_all(format!("{end}\n").as_bytes()).await;
            let _ = sw.flush().await;
        });

        let mut handle = client
            .start_provider_stream(
                ProviderStreamStartParams {
                    stream_id: "s-oversize".into(),
                    kind: "anthropic".into(),
                    provider_id: "anthropic".into(),
                    base_url: "https://api.example.invalid/v1".into(),
                    credential: None,
                    session,
                    message,
                    model: "claude-sonnet-4-6".into(),
                    system: None,
                    messages: Vec::new(),
                    tools: Vec::new(),
                    temperature: None,
                    max_output_tokens: None,
                    output_limit: None,
                    reasoning_effort: None,
                    images: false,
                    prompt_cache: false,
                    headers: BTreeMap::new(),
                    compat: json!({}),
                    proxy: None,
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap();

        match handle.recv().await {
            Some(ProviderStreamFrame::Closed(reason)) => {
                assert!(
                    reason.contains("exceeded"),
                    "expected oversized-line close reason, got: {reason}"
                );
            }
            other => panic!(
                "expected ProviderStreamFrame::Closed on oversized notification, got: {other:?}"
            ),
        }
        assert!(
            client.is_closed(),
            "transport must close on unroutable oversized notification"
        );
        server.await.unwrap();
        client.shutdown().await;
    }
}
