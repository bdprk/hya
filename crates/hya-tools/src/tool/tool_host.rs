use std::{
    any::Any,
    collections::BTreeMap,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, Mutex, OnceLock, PoisonError},
};

use hya_native_v3_wire::domain::{Event, MessageId};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub type OnCommit = Option<Box<dyn FnOnce() + Send>>;
pub type Stage = dyn Fn(Event, OnCommit) -> Result<(), String> + Send + Sync;
pub type Reserve = dyn Fn(&Path) -> Option<Arc<dyn Send + Sync>> + Send + Sync;
pub type Extend = dyn Fn(
        Vec<String>,
        bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), crate::tool::ToolError>> + Send>>
    + Send
    + Sync;
type BatchEntry = (Box<dyn Any + Send>, fn(Box<dyn Any + Send>));

/// Evidence from the tool body, independent of file reservations.
pub enum FileWrite {
    Opened,
    Overwritten(String),
    NormalizedDuringJob,
}
pub type WrittenFiles = BTreeMap<PathBuf, FileWrite>;

pub struct Metadata {
    pub raw_input: Option<Arc<str>>,
    pub notices: Arc<OnceLock<crate::tool::Notices>>,
    pub message: MessageId,
    pub depth: u32,
    pub stager: Option<Arc<Stage>>,
    pub reserve: Arc<Reserve>,
    pub extend: Arc<Extend>,
    pub written: Arc<Mutex<WrittenFiles>>,
    pub bundle_slot: Mutex<Option<OwnedSemaphorePermit>>,
    pub tasks: TaskTracker,
}

tokio::task_local! {
    pub static CONTEXT: Metadata;
    pub static BATCH: Arc<Batch>;
    static POST_WRITE_CANCEL: CancellationToken;
}

#[derive(Default)]
pub struct Batch(Mutex<BTreeMap<usize, BatchEntry>>);

impl Batch {
    pub fn push<T: Send + 'static>(&self, key: usize, item: T, flush: fn(Vec<T>)) {
        let mut q = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (items, _) = q.entry(key).or_insert_with(|| {
            (Box::new((Vec::<T>::new(), flush)), |b| {
                if let Ok(p) = b.downcast::<(Vec<T>, fn(Vec<T>))>() {
                    (p.1)(p.0);
                }
            })
        });
        if let Some((v, _)) = items.downcast_mut::<(Vec<T>, fn(Vec<T>))>() {
            v.push(item);
        }
    }
    pub fn poll<T>(self: &Arc<Self>, poll: impl FnOnce() -> T) -> T {
        let res = BATCH.sync_scope(self.clone(), poll);
        let q = std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
        for (b, f) in q.into_values() {
            f(b);
        }
        res
    }
}

pub async fn acquire_bundle_slot(
    slots: Option<&Arc<Semaphore>>,
    cancel: &CancellationToken,
) -> Result<Option<OwnedSemaphorePermit>, crate::tool::ToolError> {
    let Some(slots) = slots else { return Ok(None) };
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(crate::tool::ToolError::Cancelled),
        p = slots.clone().acquire_owned() => p.map(Some).map_err(|_| crate::tool::ToolError::Cancelled),
    }
}

pub async fn with_post_write_cancel<T>(c: &CancellationToken, fut: impl Future<Output = T>) -> T {
    POST_WRITE_CANCEL.scope(c.clone(), fut).await
}

pub fn post_write_cancel() -> Option<CancellationToken> {
    POST_WRITE_CANCEL.try_with(Clone::clone).ok()
}
