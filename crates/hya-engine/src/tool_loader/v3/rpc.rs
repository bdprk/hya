use std::collections::{HashMap, HashSet};
use std::ffi::c_void;
use std::future::Future;
#[cfg(test)]
use std::num::NonZeroU64;
use std::pin::Pin;
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use hya_native_v3_wire::domain::SessionId;
#[cfg(test)]
use hya_native_v3_wire::rpc::FrameBatch;
use hya_native_v3_wire::{
    handles::{HandleIdentity, HandleTable},
    panic::{contain, contain_future},
    rpc::{CallError, Method, Packet, WireMessage},
};
use tokio::sync::{Notify, mpsc, oneshot};

use super::conduit::Conduits;
use super::control::{self, Controls, Scope};
use super::ffi;
use super::payload::{BorrowedPayload, EncodedPayload, Payload, Slabs, bytes, discard, slice};

pub(super) type HostObject = Arc<dyn std::any::Any + Send + Sync>;

/// Host-owned authority for staging an extension event and its commit receipt.
pub type EventStager = dyn Fn(
        hya_native_v3_wire::domain::Event,
        Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<(), crate::tool::host_runtime::HostError>
    + Send
    + Sync;

/// The application fields in a v3 call header.
#[derive(Clone, Copy, Debug, Default)]
pub struct CallOptions {
    /// Numeric interface ID.
    pub interface_id: u32,
    /// Numeric method ID within the interface.
    pub method_id: u32,
    /// Protobuf or protojson.
    pub encoding: u32,
    /// Absolute monotonic deadline, or zero.
    pub deadline_mono_ns: u64,
    /// Total run budget in nanoseconds, or zero.
    pub budget_ns: u64,
    /// Authority minted by the host for the call, or zero.
    pub context_token: ffi::Handle,
}

pub(super) fn call_opts(interface_id: u32, method_id: u32, encoding: u32) -> CallOptions {
    CallOptions {
        interface_id,
        method_id,
        encoding,
        ..Default::default()
    }
}

/// A terminal reply. Status detail uses the original call's encoding.
#[derive(Debug)]
pub struct Reply {
    /// C ABI status code.
    pub code: ffi::StatusCode,
    /// UTF-8 diagnostic.
    pub message: String,
    /// Encoded error detail, if any.
    pub detail: Vec<u8>,
    /// Encoded response and attachments.
    pub payload: Payload,
}

impl Reply {
    /// Build a reply with no diagnostic, detail, or attachments.
    pub fn new(code: ffi::StatusCode, message: Vec<u8>) -> Self {
        Self {
            code,
            message: String::new(),
            detail: Vec::new(),
            payload: Payload {
                message,
                attachments: Vec::new(),
            },
        }
    }
    pub(super) fn internal(message: String) -> Self {
        Self {
            message,
            ..Self::status(ffi::STATUS_INTERNAL)
        }
    }
    pub(super) fn status(code: ffi::StatusCode) -> Self {
        Self::new(code, Vec::new())
    }
}

impl From<Result<Payload, CallError>> for Reply {
    fn from(res: Result<Payload, CallError>) -> Self {
        match res {
            Ok(payload) => Self {
                payload,
                ..Self::status(ffi::STATUS_OK)
            },
            Err(e) => Self {
                code: e.code,
                message: e.message,
                detail: e.detail,
                payload: Payload::default(),
            },
        }
    }
}

impl From<Reply> for Result<Payload, CallError> {
    fn from(r: Reply) -> Self {
        if r.code == ffi::STATUS_OK {
            Ok(r.payload)
        } else {
            Err(CallError {
                code: r.code,
                message: r.message,
                detail: r.detail,
            })
        }
    }
}

/// A stream delivery with its charge in item credits.
#[derive(Debug)]
pub struct Frame {
    /// ID of the originating call.
    #[cfg(test)]
    pub call_id: u64,
    /// Number of credits consumed.
    #[cfg(test)]
    pub item_count: u64,
    /// Encoded batch and attachments.
    #[cfg(test)]
    pub payload: Payload,
}

#[cfg(test)]
impl Frame {
    pub(crate) fn decode<M: WireMessage>(
        self,
        enc: u32,
    ) -> Result<FrameBatch<M, super::Attachment>, CallError> {
        let items = NonZeroU64::new(self.item_count).ok_or(ffi::STATUS_INVALID_ARGUMENT)?;
        FrameBatch {
            items,
            packet: self.payload,
        }
        .decode(enc)
    }
}

pub(crate) type HostDispatch =
    dyn Fn(Incoming, Payload) -> Pin<Box<dyn Future<Output = Reply> + Send>> + Send + Sync;

/// Host interfaces available for negotiation and their application dispatcher.
#[derive(Clone, Default)]
pub struct HostRpc {
    /// Fully qualified interface name, wire ID, and offered revision.
    pub interfaces: Vec<(&'static str, u32, u32)>,
    /// Handler for granted interfaces.
    pub dispatch: Option<Arc<HostDispatch>>,
}

#[derive(Clone, Copy)]
pub(super) enum FrameCallback {
    Legacy(ffi::FrameFn),
    Counted(ffi::FrameBatchFn),
}

#[derive(Clone, Copy)]
struct Callback {
    complete: ffi::CompleteFn,
    user: *mut c_void,
    frame: Option<FrameCallback>,
}

// SAFETY: v3 lenders keep user live through terminal completion; Incoming serializes uses per call.
unsafe impl Send for Callback {}
unsafe impl Sync for Callback {}

impl Callback {
    fn complete(self, id: u64, reply: Reply, slabs: &Slabs) {
        let encoded = EncodedPayload::new(reply.payload, slabs);
        let status = ffi::Status {
            code: encoded.as_ref().err().copied().unwrap_or(reply.code),
            message: bytes(reply.message.as_bytes()),
            detail: bytes(&reply.detail),
        };
        let (msg, att) = match &encoded {
            Ok(p) => (p.message(), p.attachments()),
            Err(_) => (
                super::payload::EMPTY,
                ffi::Attachments {
                    ptr: ptr::null(),
                    len: 0,
                },
            ),
        };
        // SAFETY: terminal ownership of user is transferred exactly once.
        unsafe { (self.complete)(self.user, id, &status, msg, &att) };
    }
}

#[derive(Default)]
struct Credit {
    remaining: u64,
    cancelled: bool,
    terminal: bool,
    provisional: Vec<ffi::Handle>,
    provisional_conduits: Vec<ffi::ConduitHandle>,
}

struct InboundCall {
    id: u64,
    callback: Callback,
    state: Mutex<Credit>,
    changed: Notify,
    delivery: tokio::sync::Mutex<()>,
    slabs: Arc<Slabs>,
    handles: Arc<HandleTable<HostObject>>,
}

/// Application view of a reverse call. Clones may share a stream producer.
#[derive(Clone)]
pub struct Incoming {
    /// Call header options.
    pub options: CallOptions,
    inner: Arc<InboundCall>,
    endpoint: Arc<Inbound>,
}

impl InboundCall {
    fn cancel(&self) {
        let mut st = lock(&self.state);
        if !st.terminal && !st.cancelled {
            st.cancelled = true;
            self.changed.notify_waiters();
        }
    }
    fn grant(&self, credits: u64) -> ffi::StatusCode {
        let mut st = lock(&self.state);
        if st.terminal {
            return ffi::STATUS_NOT_FOUND;
        }
        if st.cancelled {
            return ffi::STATUS_CANCELLED;
        }
        if !matches!(self.callback.frame, Some(FrameCallback::Counted(_))) {
            return ffi::STATUS_FAILED_PRECONDITION;
        }
        let Some(total) = st.remaining.checked_add(credits) else {
            return ffi::STATUS_OUT_OF_RANGE;
        };
        st.remaining = total;
        self.changed.notify_waiters();
        ffi::STATUS_OK
    }
}

impl Incoming {
    #[cfg(test)]
    pub(super) fn for_test(options: CallOptions) -> Self {
        unsafe extern "C" fn noop_complete(
            _: *mut c_void,
            _: u64,
            _: *const ffi::Status,
            _: ffi::Bytes,
            _: *const ffi::Attachments,
        ) {
        }
        let slabs = Arc::new(Slabs::new(1));
        let handles = Arc::new(HandleTable::new(1));
        let conduits = Arc::new(Conduits::default());
        let endpoint = Arc::new(Inbound::new(
            Arc::from("test/bundle"),
            tokio::runtime::Handle::current(),
            Arc::clone(&slabs),
            Arc::clone(&handles),
            conduits,
        ));
        let inner = Arc::new(InboundCall {
            id: 1,
            callback: Callback {
                complete: noop_complete,
                frame: None,
                user: ptr::null_mut(),
            },
            state: Mutex::default(),
            changed: Notify::new(),
            delivery: tokio::sync::Mutex::new(()),
            slabs,
            handles,
        });
        Self {
            options,
            inner,
            endpoint,
        }
    }

    pub(crate) fn call_id(&self) -> u64 {
        self.inner.id
    }

    pub(super) fn start_event_conduit<F, Fut>(
        &self,
        cfg: ffi::ConduitConfig,
        produce: F,
    ) -> Result<ffi::ConduitHandle, ffi::StatusCode>
    where
        F: FnOnce(super::Conduit) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut st = lock(&self.inner.state);
        if st.cancelled || st.terminal {
            return Err(ffi::STATUS_CANCELLED);
        }
        let id = self
            .endpoint
            .conduits
            .spawn_host(cfg, &self.endpoint.runtime, produce)?;
        st.provisional_conduits.push(id);
        Ok(id)
    }

    pub(super) fn require_counted(&self) -> Result<(), CallError> {
        matches!(self.inner.callback.frame, Some(FrameCallback::Counted(_)))
            .then_some(())
            .ok_or_else(|| ffi::STATUS_FAILED_PRECONDITION.into())
    }

    pub(super) async fn wait_for_frame_credit(&self) -> Result<(), CallError> {
        self.require_counted()?;
        wait_notify(&self.inner.changed, || {
            let st = lock(&self.inner.state);
            if st.cancelled || st.terminal {
                Some(Err(ffi::STATUS_CANCELLED.into()))
            } else if st.remaining != 0 {
                Some(Ok(()))
            } else {
                None
            }
        })
        .await
    }

    pub(super) fn event_stager(
        &self,
        token: u64,
    ) -> Result<
        (
            Arc<EventStager>,
            Option<tokio_util::task::task_tracker::TaskTrackerToken>,
        ),
        CallError,
    > {
        if token == 0 || token != self.options.context_token {
            return Err(ffi::STATUS_PERMISSION_DENIED.into());
        }
        let scopes = lock(&self.endpoint.controls.scopes);
        let scope = scopes.get(&token).ok_or(ffi::STATUS_PERMISSION_DENIED)?;
        let stage = scope.stage.clone().ok_or(ffi::STATUS_PERMISSION_DENIED)?;
        let active = scope.tool.as_ref().map(|t| t.active()).transpose()?;
        Ok((stage, active))
    }

    #[cfg(test)]
    pub(super) fn set_test_scope(&self, scope: super::control::Scope) {
        lock(&self.endpoint.controls.scopes).insert(self.options.context_token, scope);
    }

    pub(super) fn tool_scope(&self) -> Result<Arc<super::exports::ToolScope>, CallError> {
        lock(&self.endpoint.controls.scopes)
            .get(&self.options.context_token)
            .and_then(|s| s.tool.clone())
            .ok_or_else(|| ffi::STATUS_PERMISSION_DENIED.into())
    }

    pub(super) fn peer(&self, interface: u32, handle: u64) -> Result<&ReversePeer, CallError> {
        self.endpoint
            .peer
            .get()
            .filter(|p| p.exports.contains(&(interface, handle)))
            .ok_or_else(|| ffi::STATUS_NOT_FOUND.into())
    }

    pub(super) fn remove_host_handle(&self, id: u64) {
        self.inner.handles.remove(id);
    }

    pub(crate) fn export_handle(&self, object: HostObject) -> Option<HandleIdentity> {
        let mut st = lock(&self.inner.state);
        if st.cancelled || st.terminal {
            return None;
        }
        let id = self.inner.handles.insert(object)?;
        st.provisional.push(id.handle_id);
        Some(id)
    }

    pub(crate) fn host_handle(&self, id: ffi::Handle) -> Option<HostObject> {
        self.inner.handles.get(id)
    }

    /// Wait for advisory cancellation.
    pub async fn cancelled(&self) {
        wait_notify(&self.inner.changed, || {
            let st = lock(&self.inner.state);
            (st.cancelled || st.terminal).then_some(())
        })
        .await;
    }

    #[cfg(test)]
    pub(crate) async fn send_typed_frame<M: WireMessage>(
        &self,
        batch: FrameBatch<M, super::Attachment>,
    ) -> Result<(), CallError> {
        let b = batch.encode(self.options.encoding)?;
        self.send_frame(b.items.get(), b.packet).await?;
        Ok(())
    }

    pub(crate) async fn send_frame(
        &self,
        item_count: u64,
        payload: Payload,
    ) -> Result<(), ffi::StatusCode> {
        let Some(frame) = self.inner.callback.frame else {
            return Err(ffi::STATUS_FAILED_PRECONDITION);
        };
        if item_count == 0 {
            return Err(ffi::STATUS_INVALID_ARGUMENT);
        }
        loop {
            let changed = self.inner.changed.notified();
            let delivery = self.inner.delivery.lock().await;
            {
                let mut st = lock(&self.inner.state);
                if st.cancelled || st.terminal {
                    return Err(ffi::STATUS_CANCELLED);
                }
                let left = match frame {
                    FrameCallback::Legacy(_) => Some(st.remaining),
                    FrameCallback::Counted(_) => st.remaining.checked_sub(item_count),
                };
                if let Some(left) = left {
                    let encoded = EncodedPayload::new(payload, &self.inner.slabs)?;
                    st.remaining = left;
                    drop(st);
                    let (user, id) = (self.inner.callback.user, self.call_id());
                    let (msg, att) = (encoded.message(), encoded.attachments());
                    // SAFETY: delivery excludes other frames and completion.
                    unsafe {
                        match frame {
                            FrameCallback::Legacy(cb) => cb(user, id, msg, &att),
                            FrameCallback::Counted(cb) => cb(user, id, msg, &att, item_count),
                        }
                    }
                    return Ok(());
                }
            }
            drop(delivery);
            changed.await;
        }
    }

    async fn complete(&self, mut reply: Reply, ep: &Inbound) {
        let _delivery = self.inner.delivery.lock().await;
        let (provisional, conduits) = {
            let mut st = lock(&self.inner.state);
            st.terminal = true;
            if st.cancelled && reply.code != ffi::STATUS_INTERNAL {
                reply = Reply::status(ffi::STATUS_CANCELLED);
            }
            (
                std::mem::take(&mut st.provisional),
                std::mem::take(&mut st.provisional_conduits),
            )
        };
        if reply.code != ffi::STATUS_OK {
            for id in conduits {
                let _ = ep.conduits.close(id);
            }
            if !provisional.is_empty() {
                let (handles, bundle_id) =
                    (Arc::clone(&self.inner.handles), Arc::clone(&ep.bundle_id));
                let err = ep
                    .runtime
                    .spawn_blocking(move || {
                        provisional.into_iter().fold(None, |acc, id| {
                            contain(&bundle_id, || drop(handles.remove(id)))
                                .err()
                                .or(acc)
                        })
                    })
                    .await
                    .unwrap_or_else(|_| unreachable!("the host executor stays live"));
                if let Some(msg) = err {
                    reply = Reply::internal(msg);
                }
            }
        }
        self.inner.changed.notify_waiters();
        self.inner
            .callback
            .complete(self.call_id(), reply, &self.inner.slabs);
    }
}

#[derive(Default)]
struct InboundState {
    grants: HashSet<u32>,
    encodings: Vec<i32>,
    dispatch: Option<Arc<HostDispatch>>,
    accepting: bool,
    active: HashMap<u64, Arc<InboundCall>>,
}

pub(super) struct Inbound {
    conduits: Arc<Conduits>,
    state: Mutex<InboundState>,
    changed: Notify,
    pub(super) slabs: Arc<Slabs>,
    handles: Arc<HandleTable<HostObject>>,
    pub(super) runtime: tokio::runtime::Handle,
    pub(super) controls: Arc<Controls>,
    bundle_id: Arc<str>,
    peer: OnceLock<ReversePeer>,
}

impl Inbound {
    pub(super) fn new(
        bundle_id: Arc<str>,
        runtime: tokio::runtime::Handle,
        slabs: Arc<Slabs>,
        handles: Arc<HandleTable<HostObject>>,
        conduits: Arc<Conduits>,
    ) -> Self {
        Self {
            conduits,
            state: Mutex::default(),
            changed: Notify::new(),
            slabs,
            runtime,
            handles,
            bundle_id,
            controls: Arc::default(),
            peer: OnceLock::new(),
        }
    }
    pub(super) fn attach_peer(&self, peer: ReversePeer) {
        assert!(self.peer.set(peer).is_ok(), "inbound peer attaches once");
    }
    pub(super) fn activate(
        &self,
        dispatch: Option<Arc<HostDispatch>>,
        grants: HashSet<u32>,
        encodings: Vec<i32>,
    ) {
        let mut st = lock(&self.state);
        (st.accepting, st.dispatch, st.grants, st.encodings) = (true, dispatch, grants, encodings);
    }
    pub(super) fn clear_dispatch(&self) {
        drop(lock(&self.state).dispatch.take());
    }
    fn admit(
        &self,
        id: u64,
        opts: CallOptions,
        call: Arc<InboundCall>,
    ) -> Result<Arc<HostDispatch>, ffi::StatusCode> {
        let mut st = lock(&self.state);
        if !st.accepting {
            return Err(ffi::STATUS_UNAVAILABLE);
        }
        if !st.encodings.contains(&(opts.encoding as i32)) {
            return Err(ffi::STATUS_INVALID_ARGUMENT);
        }
        let d = st
            .dispatch
            .as_ref()
            .filter(|_| st.grants.contains(&opts.interface_id))
            .cloned()
            .ok_or(ffi::STATUS_UNIMPLEMENTED)?;
        if st.active.contains_key(&id) {
            return Err(ffi::STATUS_ALREADY_EXISTS);
        }
        st.active.insert(id, call);
        Ok(d)
    }
    pub(super) fn cancel(&self, id: u64) {
        if let Some(c) = lock(&self.state).active.get(&id) {
            c.cancel();
        }
    }
    pub(super) fn grant(&self, id: u64, credits: u64) -> ffi::StatusCode {
        lock(&self.state)
            .active
            .get(&id)
            .map_or(ffi::STATUS_NOT_FOUND, |c| c.grant(credits))
    }
    pub(super) fn close(&self) {
        let mut st = lock(&self.state);
        st.accepting = false;
        st.active.values().for_each(|c| c.cancel());
    }
    pub(super) async fn drained(&self) {
        wait_notify(&self.changed, || {
            lock(&self.state).active.is_empty().then_some(())
        })
        .await;
    }

    pub(super) unsafe fn invoke(
        self: &Arc<Self>,
        header: *const ffi::CallHeader,
        complete: ffi::CompleteFn,
        user: *mut c_void,
        frame: Option<FrameCallback>,
        out_cancel: *mut ffi::Cancel,
    ) {
        let cb = Callback {
            complete,
            user,
            frame,
        };
        if !out_cancel.is_null() {
            unsafe { out_cancel.write(0) };
        }
        if header.is_null()
            || (unsafe { (*header).struct_size } as usize) < ffi::CALL_HEADER_V3_0_SIZE
        {
            cb.complete(0, Reply::status(ffi::STATUS_INVALID_ARGUMENT), &self.slabs);
            return;
        }
        let h = unsafe { header.read() };
        let opts = CallOptions {
            interface_id: h.interface_id,
            method_id: h.method_id,
            encoding: h.encoding,
            deadline_mono_ns: h.deadline_mono_ns,
            budget_ns: h.budget_ns,
            context_token: h.context_token,
        };
        let id = h.call_id;
        if id == 0 || !matches!(h.encoding, ffi::ENCODING_PROTOBUF | ffi::ENCODING_PROTOJSON) {
            unsafe { discard(h.attachments, &self.slabs) };
            cb.complete(id, Reply::status(ffi::STATUS_INVALID_ARGUMENT), &self.slabs);
            return;
        }
        let req = BorrowedPayload(h.request, h.attachments);
        let inner = Arc::new(InboundCall {
            id,
            callback: cb,
            state: Mutex::default(),
            changed: Notify::new(),
            delivery: tokio::sync::Mutex::new(()),
            slabs: Arc::clone(&self.slabs),
            handles: Arc::clone(&self.handles),
        });
        let dispatch = match self.admit(id, opts, Arc::clone(&inner)) {
            Ok(d) => d,
            Err(code) => {
                unsafe { discard(h.attachments, &self.slabs) };
                cb.complete(id, Reply::status(code), &self.slabs);
                return;
            }
        };
        if !out_cancel.is_null() {
            unsafe { out_cancel.write(id) };
        }
        let ep = Arc::clone(self);
        self.runtime.spawn(async move {
            let call = Incoming {
                options: opts,
                inner,
                endpoint: Arc::clone(&ep),
            };
            let run = lock(&ep.controls.scopes)
                .get(&opts.context_token)
                .map(|s| s.run)
                .unwrap_or_else(crate::tool::deadline::current);
            let reply = control::RUN
                .scope(
                    run,
                    contain_future(&ep.bundle_id, async {
                        let Some(p) = (unsafe { req.receive(&ep.slabs) }) else {
                            return Reply::status(ffi::STATUS_INVALID_ARGUMENT);
                        };
                        dispatch(call.clone(), p).await
                    }),
                )
                .await
                .unwrap_or_else(|msg| {
                    ep.conduits.close_all();
                    Reply::internal(msg)
                });
            call.complete(reply, &ep).await;
            lock(&ep.state).active.remove(&id);
            ep.changed.notify_waiters();
        });
    }
}

#[derive(Clone)]
pub(super) struct ReversePeer {
    pub(super) outbound: Weak<Outbound>,
    pub(super) exports: Arc<[(u32, u64)]>,
    pub(super) runtime: tokio::runtime::Handle,
}

impl ReversePeer {
    pub(super) fn invoke<I: WireMessage, O: WireMessage>(
        &self,
        m: Method<I, O>,
        mut opts: CallOptions,
        pkt: Packet<I, super::Attachment>,
        session: Option<SessionId>,
    ) -> Result<(Arc<Outbound>, Call), CallError> {
        (opts.interface_id, opts.method_id) = (m.id.interface, m.id.method);
        let out = self.outbound.upgrade().ok_or(ffi::STATUS_UNAVAILABLE)?;
        let call = out.invoke(opts, pkt.encode(opts.encoding)?, None, session, false)?;
        Ok((out, call))
    }
}

#[derive(Default)]
struct Pending {
    returned: bool,
    cancel_token: ffi::Cancel,
    completed: bool,
    cancelled: bool,
}

struct OutboundState {
    accepting: bool,
    callable: bool,
    active: HashMap<u64, Pending>,
    /// `cancel_calls` running outside the lock; `drained` waits for them.
    cancelling: usize,
}

pub(super) struct Outbound {
    pub(super) tool_metrics: super::exports::Metrics,
    pub(super) tool_completions: super::exports::CompletionHub,
    pub(super) conduits: Arc<Conduits>,
    table: ffi::BundleTable,
    call: ffi::CallFn,
    state: Mutex<OutboundState>,
    changed: Notify,
    slabs: Arc<Slabs>,
    bundle_id: Arc<str>,
    pub(super) runtime: tokio::runtime::Handle,
    pub(super) controls: Arc<Controls>,
}

// SAFETY: bundle table is immutable and valid until generation shutdown finishes.
unsafe impl Send for Outbound {}
unsafe impl Sync for Outbound {}

/// A started invocation. Dropping the waiter leaves request storage with the terminal callback.
pub struct Call {
    id: u64,
    result: oneshot::Receiver<Reply>,
    owner: Arc<Outbound>,
}

impl Call {
    /// ID used by grant and cancel.
    pub fn id(&self) -> u64 {
        self.id
    }
    /// Await the terminal reply.
    pub async fn wait(mut self) -> Reply {
        self.wait_ref().await
    }
    /// Wait without consuming the handle.
    pub async fn wait_ref(&mut self) -> Reply {
        (&mut self.result)
            .await
            .unwrap_or_else(|_| Reply::status(ffi::STATUS_INTERNAL))
    }
    /// Signal cancellation and wait for the peer to release call-local work.
    pub async fn wait_cancellable(self, cancel: &tokio_util::sync::CancellationToken) -> Reply {
        let (owner, id) = (self.owner.clone(), self.id);
        let wait = self.wait();
        tokio::pin!(wait);
        tokio::select! {
            biased;
            reply = &mut wait => reply,
            () = cancel.cancelled() => { owner.cancel(id); wait.await }
        }
    }
}

struct OutboundCall {
    id: u64,
    request: EncodedPayload,
    result: CompletionSink,
    owner: Arc<Outbound>,
    scope: Option<u64>,
    failure: Mutex<Option<String>>,
}

enum CompletionSink {
    Unary(Mutex<Option<oneshot::Sender<Reply>>>),
    Stream(mpsc::UnboundedSender<Delivery>),
}

enum Delivery {
    Frame(Frame),
    Terminal(Reply),
}

static NEXT_CALL: AtomicU64 = AtomicU64::new(1);

#[allow(deprecated)]
pub(super) fn next_call_id() -> Option<u64> {
    NEXT_CALL
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .ok()
}

/// Reserve a unique context token from the same allocator used by RPC calls.
pub fn reserve_v3_scope_token() -> Option<u64> {
    next_call_id()
}

impl Outbound {
    pub(super) fn new(table: ffi::BundleTable, call: ffi::CallFn, inbound: &Inbound) -> Self {
        Self {
            tool_metrics: Default::default(),
            tool_completions: Default::default(),
            conduits: Arc::clone(&inbound.conduits),
            table,
            call,
            slabs: Arc::clone(&inbound.slabs),
            controls: Arc::clone(&inbound.controls),
            bundle_id: Arc::clone(&inbound.bundle_id),
            runtime: inbound.runtime.clone(),
            changed: Notify::new(),
            state: Mutex::new(OutboundState {
                accepting: true,
                callable: true,
                active: HashMap::new(),
                cancelling: 0,
            }),
        }
    }

    pub(super) fn invoke(
        self: &Arc<Self>,
        opts: CallOptions,
        payload: Payload,
        frame: Option<Box<dyn Fn(Frame) + Send + Sync>>,
        session: Option<SessionId>,
        teardown: bool,
    ) -> Result<Call, ffi::StatusCode> {
        let id = next_call_id().ok_or(ffi::STATUS_RESOURCE_EXHAUSTED)?;
        let scope = session.map(|s| Scope {
            session: Some(s),
            ..Default::default()
        });
        self.invoke_scoped(id, opts, payload, frame, scope, teardown)
    }

    pub(super) fn invoke_scoped(
        self: &Arc<Self>,
        id: u64,
        mut opts: CallOptions,
        payload: Payload,
        frame: Option<Box<dyn Fn(Frame) + Send + Sync>>,
        scope: Option<Scope>,
        teardown: bool,
    ) -> Result<Call, ffi::StatusCode> {
        let request = {
            let mut st = lock(&self.state);
            if !st.callable || (!st.accepting && !teardown) {
                return Err(ffi::STATUS_UNAVAILABLE);
            }
            if frame.is_some()
                && (self.table.invoke.is_none()
                    || self.table.cancel_call.is_none()
                    || self.table.grant.is_none())
            {
                return Err(ffi::STATUS_UNIMPLEMENTED);
            }
            let req = EncodedPayload::new(payload, &self.slabs)?;
            st.active.insert(id, Pending::default());
            req
        };
        let run = control::current_run();
        control::apply_run(&mut opts, run);
        let scope = scope.map(|mut s| {
            opts.context_token = id;
            (s.run, s.deadline_mono_ns) = (run, opts.deadline_mono_ns);
            lock(&self.controls.scopes).insert(id, s);
            id
        });
        let (reply, result) = oneshot::channel();
        let frame_cb = frame.as_ref().map(|_| outbound_frame as ffi::FrameBatchFn);
        let sink = if let Some(mut handler) = frame {
            let (send, mut recv) = mpsc::unbounded_channel();
            let owner = Arc::clone(self);
            self.runtime.spawn(async move {
                let mut failure = None;
                while let Some(ev) = recv.recv().await {
                    match ev {
                        Delivery::Frame(f) if failure.is_none() => {
                            let bid = Arc::clone(&owner.bundle_id);
                            let (h, res) = owner
                                .runtime
                                .spawn_blocking(move || {
                                    let r = contain(&bid, || handler(f));
                                    (handler, r)
                                })
                                .await
                                .unwrap_or_else(|_| unreachable!("the host executor stays live"));
                            handler = h;
                            failure = res.err();
                            if failure.is_some() {
                                owner.conduits.close_all();
                                owner.cancel(id);
                            }
                        }
                        Delivery::Frame(_) => {}
                        Delivery::Terminal(term) => {
                            let bid = Arc::clone(&owner.bundle_id);
                            let clean = owner
                                .runtime
                                .spawn_blocking(move || contain(&bid, || drop(handler)))
                                .await
                                .unwrap_or_else(|_| unreachable!("the host executor stays live"));
                            let term = failure.or_else(|| clean.err()).map_or(term, |m| {
                                owner.conduits.close_all();
                                Reply::internal(m)
                            });
                            owner.completed(id);
                            let _ = reply.send(term);
                            break;
                        }
                    }
                }
            });
            CompletionSink::Stream(send)
        } else {
            CompletionSink::Unary(Mutex::new(Some(reply)))
        };
        let call = Arc::new(OutboundCall {
            id,
            request,
            result: sink,
            owner: Arc::clone(self),
            scope,
            failure: Mutex::new(None),
        });
        let header = ffi::CallHeader {
            struct_size: size_of::<ffi::CallHeader>() as u32,
            call_id: id,
            interface_id: opts.interface_id,
            method_id: opts.method_id,
            encoding: opts.encoding,
            deadline_mono_ns: opts.deadline_mono_ns,
            budget_ns: opts.budget_ns,
            context_token: opts.context_token,
            request: call.request.message(),
            attachments: call.request.attachments(),
        };
        let user = Arc::into_raw(Arc::clone(&call)).cast_mut().cast();
        let mut cancel = 0;
        // SAFETY: negotiated table stays live through completion; request buffers live on Arc.
        unsafe {
            if let Some(inv) = self
                .table
                .invoke
                .filter(|_| self.table.cancel_call.is_some())
            {
                inv(self.table.ctx, &header, outbound_complete, user, frame_cb);
            } else {
                (self.call)(
                    self.table.ctx,
                    &header,
                    outbound_complete,
                    user,
                    None,
                    &mut cancel,
                );
            }
        }
        let mut st = lock(&self.state);
        let mut deferred = None;
        if let Some(p) = st.active.get_mut(&id) {
            (p.returned, p.cancel_token) = (true, cancel);
            if p.completed {
                st.active.remove(&id);
                self.changed.notify_waiters();
            } else if p.cancelled {
                deferred = self.signal_cancel(id, p.cancel_token);
            }
        }
        self.cancel_calls(st, deferred.into_iter().collect());
        Ok(Call {
            id,
            result,
            owner: self.clone(),
        })
    }

    fn completed(&self, id: u64) {
        let mut st = lock(&self.state);
        if let Some(p) = st.active.get_mut(&id) {
            p.completed = true;
            if p.returned {
                st.active.remove(&id);
                self.changed.notify_waiters();
            }
        }
    }

    /// Called under `state`. A legacy token is valid only through completion,
    /// so it is signalled here. A `cancel_call` id is returned for
    /// `cancel_calls` after `state` is released: that callback may wait on a
    /// bundle lock held across `complete`, which takes `state`.
    fn signal_cancel(&self, id: u64, token: ffi::Cancel) -> Option<u64> {
        if self.table.cancel_call.is_some() && self.table.invoke.is_some() {
            return Some(id);
        }
        if let Some(c) = self.table.cancel.filter(|_| token != 0) {
            unsafe { c(self.table.ctx, token) };
        }
        None
    }

    /// Release `state`, then signal `ids`. `drained` waits for this, so
    /// `finish` never races a `cancel_call`.
    fn cancel_calls(&self, mut st: std::sync::MutexGuard<'_, OutboundState>, ids: Vec<u64>) {
        let Some(c) = self.table.cancel_call.filter(|_| !ids.is_empty()) else {
            return;
        };
        st.cancelling += 1;
        drop(st);
        for id in ids {
            unsafe { c(self.table.ctx, id) };
        }
        lock(&self.state).cancelling -= 1;
        self.changed.notify_waiters();
    }

    fn cancel_entry(&self, id: u64, p: &mut Pending) -> Option<u64> {
        if p.completed || p.cancelled {
            return None;
        }
        p.cancelled = true;
        p.returned
            .then(|| self.signal_cancel(id, p.cancel_token))
            .flatten()
    }

    pub(super) fn cancel(&self, id: u64) {
        let mut st = lock(&self.state);
        let deferred = st
            .active
            .get_mut(&id)
            .and_then(|p| self.cancel_entry(id, p));
        self.cancel_calls(st, deferred.into_iter().collect());
    }

    pub(super) fn close(&self) {
        let mut st = lock(&self.state);
        st.accepting = false;
        let deferred = st
            .active
            .iter_mut()
            .filter_map(|(&id, p)| self.cancel_entry(id, p))
            .collect();
        self.cancel_calls(st, deferred);
    }

    pub(super) async fn drained(&self) {
        wait_notify(&self.changed, || {
            let st = lock(&self.state);
            (st.active.is_empty() && st.cancelling == 0).then_some(())
        })
        .await;
    }

    #[cfg(test)]
    pub(super) fn grant(&self, id: u64, credits: u64) -> ffi::StatusCode {
        let st = lock(&self.state);
        if st
            .active
            .get(&id)
            .is_none_or(|p| p.completed || !p.returned)
        {
            return ffi::STATUS_NOT_FOUND;
        }
        self.table
            .grant
            .map_or(ffi::STATUS_UNIMPLEMENTED, |g| unsafe {
                g(self.table.ctx, id, credits)
            })
    }

    #[cfg(test)]
    pub(super) fn release(&self, handles: &[ffi::Handle]) -> ffi::StatusCode {
        self.release_inner(handles, false)
    }

    pub(super) fn release_for_teardown(&self, handles: &[ffi::Handle]) -> ffi::StatusCode {
        self.release_inner(handles, true)
    }

    fn release_inner(&self, handles: &[ffi::Handle], teardown: bool) -> ffi::StatusCode {
        let st = lock(&self.state);
        if !st.callable || (!st.accepting && !teardown) {
            return ffi::STATUS_UNAVAILABLE;
        }
        self.table
            .release_handles
            .map_or(ffi::STATUS_UNIMPLEMENTED, |rel| {
                unsafe { rel(self.table.ctx, handles.as_ptr(), handles.len()) };
                ffi::STATUS_OK
            })
    }

    pub(super) async fn finish(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
    ) -> Option<ffi::StatusCode> {
        self.disable();
        let finish = self.table.finish?;
        let out = Arc::clone(self);
        Some(
            rt.spawn_blocking(move || unsafe { finish(out.table.ctx) })
                .await
                .unwrap_or(ffi::STATUS_INTERNAL),
        )
    }

    pub(super) fn disable(&self) {
        lock(&self.state).callable = false;
    }
}

unsafe extern "C" fn outbound_frame(
    user: *mut c_void,
    id: u64,
    message: ffi::Bytes,
    attachments: *const ffi::Attachments,
    item_count: u64,
) {
    let call = unsafe { &*user.cast::<OutboundCall>() };
    if let Err(msg) = contain(&call.owner.bundle_id, || {
        if let Some(_payload) = unsafe { receive(message, attachments, &call.owner.slabs) }
            && let CompletionSink::Stream(send) = &call.result
            && id == call.id
            && item_count != 0
        {
            let _ = send.send(Delivery::Frame(Frame {
                #[cfg(test)]
                call_id: id,
                #[cfg(test)]
                item_count,
                #[cfg(test)]
                payload: _payload,
            }));
        }
    }) {
        call.owner.conduits.close_all();
        *lock(&call.failure) = Some(msg);
    }
}

unsafe extern "C" fn outbound_complete(
    user: *mut c_void,
    id: u64,
    status: *const ffi::Status,
    message: ffi::Bytes,
    attachments: *const ffi::Attachments,
) {
    let call = unsafe { Arc::from_raw(user.cast::<OutboundCall>()) };
    let reply = contain(&call.owner.bundle_id, || {
        let payload = unsafe { receive(message, attachments, &call.owner.slabs) };
        if let Some(failure) = lock(&call.failure).take() {
            return Reply::internal(failure);
        }
        (|| {
            let s = unsafe { status.as_ref() }?;
            let text = unsafe { slice(s.message.ptr, s.message.len) }?;
            let detail = unsafe { slice(s.detail.ptr, s.detail.len) }?;
            (id == call.id).then_some(Reply {
                code: s.code,
                message: String::from_utf8_lossy(text).into_owned(),
                detail: detail.to_vec(),
                payload: payload?,
            })
        })()
        .unwrap_or_else(|| Reply::status(ffi::STATUS_DATA_LOSS))
    })
    .unwrap_or_else(|msg| {
        call.owner.conduits.close_all();
        Reply::internal(msg)
    });
    if let Err(msg) = contain(&call.owner.bundle_id, || {
        if let Some(tok) = call.scope
            && let Some(scope) = lock(&call.owner.controls.scopes).remove(&tok)
            && let Some(tool) = scope.tool
        {
            tool.expired.cancel();
        }
        match &call.result {
            CompletionSink::Stream(send) => {
                let _ = send.send(Delivery::Terminal(reply));
            }
            CompletionSink::Unary(waiter) => {
                call.owner.completed(call.id);
                if let Some(w) = lock(waiter).take() {
                    let _ = w.send(reply);
                }
            }
        }
    }) {
        call.owner.conduits.close_all();
        super::generation::report_panic(&call.owner.bundle_id, &msg);
    }
}

unsafe fn receive(msg: ffi::Bytes, att: *const ffi::Attachments, slabs: &Slabs) -> Option<Payload> {
    let descs = unsafe { att.as_ref().copied() }.unwrap_or(ffi::Attachments {
        ptr: ptr::null(),
        len: 0,
    });
    unsafe { super::payload::receive(msg, descs, slabs) }
}

pub(super) async fn wait_notify<T>(notify: &Notify, mut ready: impl FnMut() -> Option<T>) -> T {
    loop {
        let n = notify.notified();
        if let Some(v) = ready() {
            return v;
        }
        n.await;
    }
}

pub(super) fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
