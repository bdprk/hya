//! Provider kinds the runtime routes: core OpenAI-compatible plus enabled native and JS process bundles.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::app::bundle_config::BundleConfigResolver;
use crate::app::bundle_runtime::{
    BundleRuntimeConfig, ProcessProviderHost, start_process_provider_host,
};
use crate::app::installed_bundle_refresh::{ActiveBundles, resolve_active_bundles};
#[cfg(unix)]
use crate::app::native_v3::{Negotiated, descriptor_cache};
use crate::bundle::{
    BuiltinBundleSelection, Bundle, PreparedJsRuntimeMode, PreparedNativeCapability,
    PreparedRuntimeKind,
};
use crate::provider::http::host_codec::HostProtocol;
use crate::provider::process::ProcessProviderKind;
use crate::provider::{
    KindConflict, Protocol, ProviderKindEntry, ProviderKinds as AbiProviderKinds,
};

#[derive(Clone)]
pub struct ProviderKinds {
    kinds: AbiProviderKinds,
    aliases: BTreeMap<String, String>,
    codecs: BTreeMap<String, Arc<dyn HostProtocol>>,
    process_kinds: BTreeMap<String, Arc<ProcessProviderKind>>,
    bundles: BTreeMap<String, Arc<BundleKinds>>,
}
#[cfg(unix)]
pub(crate) struct NativeKind {
    pub(crate) entry: ProviderKindEntry,
    pub(crate) codec: Arc<dyn HostProtocol>,
    pub(crate) aliases: Vec<String>,
}
enum BundleKindsInner {
    #[cfg(unix)]
    Native {
        digest: String,
        generation: Arc<Negotiated>,
        official: bool,
    },
    #[cfg(not(unix))]
    NativeStub,
    Process {
        digest: String,
        host: Arc<ProcessProviderHost>,
        kinds: Vec<Arc<ProcessProviderKind>>,
    },
}
pub(crate) struct BundleKinds {
    inner: BundleKindsInner,
}

impl std::fmt::Debug for ProviderKinds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.labels()).finish()
    }
}

impl std::ops::Deref for ProviderKinds {
    type Target = AbiProviderKinds;
    fn deref(&self) -> &Self::Target {
        &self.kinds
    }
}

fn conflict(src: &str, name: &str, existing: &str) -> KindConflict {
    KindConflict {
        what: "kind",
        name: name.into(),
        bundle: src.into(),
        existing: existing.into(),
    }
}

impl ProviderKinds {
    #[must_use]
    pub fn core() -> Self {
        Self {
            kinds: AbiProviderKinds::core(),
            aliases: BTreeMap::new(),
            codecs: BTreeMap::new(),
            process_kinds: BTreeMap::new(),
            bundles: BTreeMap::new(),
        }
    }

    pub fn register(&mut self, src: &str, entry: ProviderKindEntry) -> Result<(), KindConflict> {
        for l in
            std::iter::once(entry.protocol.kind()).chain(entry.protocol.aliases().iter().copied())
        {
            if let Some(ex) = self.aliases.get(l) {
                return Err(conflict(src, l, ex));
            }
        }
        self.kinds.register(src, entry)
    }

    #[cfg(unix)]
    fn register_host(&mut self, src: &str, k: &NativeKind) -> Result<(), KindConflict> {
        let kind = k.entry.protocol.kind().to_owned();
        let mut seen = std::collections::HashSet::from([kind.as_str()]);
        for l in &k.aliases {
            if !seen.insert(l.as_str()) {
                return Err(conflict(src, l, src));
            }
            if let Some(ex) = self.protocol(l) {
                return Err(conflict(src, l, ex.kind()));
            }
        }
        self.register(src, k.entry.clone())?;
        self.aliases
            .extend(k.aliases.iter().map(|l| (l.clone(), kind.clone())));
        self.codecs.insert(kind, k.codec.clone());
        Ok(())
    }

    pub(crate) fn register_process(
        &mut self,
        src: &str,
        k: &Arc<ProcessProviderKind>,
    ) -> Result<(), KindConflict> {
        let kind = k.kind().to_owned();
        let mut seen = std::collections::HashSet::from([kind.as_str()]);
        for l in k.aliases() {
            if !seen.insert(l.as_str()) {
                return Err(conflict(src, l, src));
            }
            if let Some(ex) = self.protocol(l) {
                return Err(conflict(src, l, ex.kind()));
            }
        }
        let entry = ProviderKindEntry {
            protocol: k.protocol_facts(),
            auth_flow: k.auth_flow(),
        };
        self.register(src, entry)?;
        self.aliases
            .extend(k.aliases().iter().map(|l| (l.clone(), kind.clone())));
        self.process_kinds.insert(kind, Arc::clone(k));
        Ok(())
    }

    fn canon<'a>(&'a self, label: &'a str) -> &'a str {
        self.aliases.get(label).map_or(label, String::as_str)
    }

    pub(crate) fn protocol(&self, l: &str) -> Option<&Arc<dyn Protocol>> {
        self.kinds.protocol(self.canon(l))
    }

    pub(crate) fn host_codec(&self, l: &str) -> Option<&Arc<dyn HostProtocol>> {
        self.codecs.get(self.canon(l))
    }

    pub(crate) fn process_provider(&self, l: &str) -> Option<&Arc<ProcessProviderKind>> {
        self.process_kinds.get(self.canon(l))
    }

    /// Returns whether a provider of kind `l` may omit `base_url`: a process
    /// provider that declared `endpoint: none` because it reaches its service
    /// on its own (such as one driving a local CLI).
    pub(crate) fn endpoint_optional(&self, l: &str) -> bool {
        self.process_provider(l).is_some_and(|p| {
            p.info().endpoint == crate::plugin::messages::ProviderEndpointWire::None
        })
    }

    pub(crate) fn supports_oauth(&self, l: &str) -> bool {
        self.kinds.supports_oauth(self.canon(l))
    }

    pub(crate) fn labels(&self) -> impl Iterator<Item = &str> {
        let mut v: Vec<_> = self
            .kinds
            .labels()
            .chain(self.aliases.keys().map(String::as_str))
            .collect();
        v.sort_unstable();
        v.into_iter()
    }

    #[cfg(unix)]
    pub(crate) fn preloaded(&self, b: &Bundle, official: bool) -> Option<Arc<Negotiated>> {
        let l = self.bundles.get(&b.identity().id)?;
        match &l.inner {
            BundleKindsInner::Native {
                digest,
                generation,
                official: off,
            } if *digest == b.digest() && *off == official => Some(Arc::clone(generation)),
            _ => None,
        }
    }

    pub(crate) fn preloaded_process(
        &self,
        b: &Bundle,
        config_digest: Option<[u8; 32]>,
        official: bool,
    ) -> Option<Arc<ProcessProviderHost>> {
        let l = self.bundles.get(&b.identity().id)?;
        match &l.inner {
            BundleKindsInner::Process { digest, host, .. }
                if *digest == b.digest()
                    && host.config_digest == config_digest
                    && host.official == official =>
            {
                Some(Arc::clone(host))
            }
            _ => None,
        }
    }

    pub(crate) fn replacement(
        &self,
        bundles: BTreeMap<String, Arc<BundleKinds>>,
    ) -> Result<Option<Self>, KindConflict> {
        let same = bundles.len() == self.bundles.len()
            && bundles.iter().all(|(id, n)| {
                self.bundles
                    .get(id)
                    .is_some_and(|o| BundleKinds::same_gen(o, n))
            });
        if same {
            return Ok(None);
        }
        Self::from_bundles(bundles).map(Some)
    }

    pub(crate) fn from_bundles(
        bundles: BTreeMap<String, Arc<BundleKinds>>,
    ) -> Result<Self, KindConflict> {
        let mut kinds = Self::core();
        for (id, b) in &bundles {
            b.mount(&mut kinds, id)?;
        }
        kinds.bundles = bundles;
        Ok(kinds)
    }
}

impl BundleKinds {
    fn same_gen(a: &Arc<Self>, b: &Arc<Self>) -> bool {
        match (&a.inner, &b.inner) {
            #[cfg(unix)]
            (
                BundleKindsInner::Native { generation: ag, .. },
                BundleKindsInner::Native { generation: bg, .. },
            ) => Arc::ptr_eq(ag, bg),
            (
                BundleKindsInner::Process { host: ah, .. },
                BundleKindsInner::Process { host: bh, .. },
            ) => Arc::ptr_eq(ah, bh),
            _ => Arc::ptr_eq(a, b),
        }
    }

    #[cfg(any(test, not(unix)))]
    pub(crate) fn load(b: &Bundle, official: bool) -> anyhow::Result<Self> {
        #[cfg(unix)]
        return Ok(Self::negotiated(
            b,
            official,
            Arc::new(Negotiated::load(b, official)?),
        ));
        #[cfg(not(unix))]
        {
            let _ = official;
            crate::tool_loader::load_bundle_v3(b)?;
            Ok(Self {
                inner: BundleKindsInner::NativeStub,
            })
        }
    }

    #[cfg(unix)]
    pub(crate) fn negotiated(b: &Bundle, official: bool, generation: Arc<Negotiated>) -> Self {
        Self {
            inner: BundleKindsInner::Native {
                digest: b.digest().to_owned(),
                generation,
                official,
            },
        }
    }

    pub(crate) fn process(b: &Bundle, host: Arc<ProcessProviderHost>) -> Self {
        let kinds = host.kinds();
        Self {
            inner: BundleKindsInner::Process {
                digest: b.digest().to_owned(),
                host,
                kinds,
            },
        }
    }

    fn mount(&self, kinds: &mut ProviderKinds, id: &str) -> Result<(), KindConflict> {
        match &self.inner {
            #[cfg(unix)]
            BundleKindsInner::Native { generation, .. } => {
                for k in &generation.kinds {
                    kinds.register_host(id, k)?;
                }
            }
            #[cfg(not(unix))]
            BundleKindsInner::NativeStub => {}
            BundleKindsInner::Process { kinds: pk, .. } => {
                for k in pk {
                    kinds.register_process(id, k)?;
                }
            }
        }
        Ok(())
    }
}

pub(crate) async fn load(
    sel: &BuiltinBundleSelection,
    pure: bool,
) -> anyhow::Result<Arc<ProviderKinds>> {
    load_from_active(&resolve_active_bundles(sel, pure).await?).await
}

pub(crate) async fn load_from_active(active: &ActiveBundles) -> anyhow::Result<Arc<ProviderKinds>> {
    let mut native_specs = Vec::new();
    let mut process_specs = Vec::new();
    // A bundle that fails to load is skipped and reported as unavailable.
    let mut failed: Vec<(String, anyhow::Error)> = Vec::new();
    let resolver =
        BundleConfigResolver::new(crate::app::config::active_config_path(), BTreeMap::new());
    for cat in &active.installed {
        for b in cat.bundles() {
            let Some(rt) = b.runtime() else {
                continue;
            };
            if !rt
                .capabilities
                .contains(&PreparedNativeCapability::Providers)
            {
                continue;
            }
            let id = b.identity().id.clone();
            match rt.kind {
                PreparedRuntimeKind::Native => {
                    let off = crate::bundle::require_native_abi(&id, rt.abi_version)
                        .and_then(|()| crate::bundle::BundleCatalog::from_verified_catalogs(&[cat]))
                        .map(|c| c.is_official(&id));
                    match off {
                        Ok(off) => native_specs.push((id, b.clone(), off)),
                        Err(e) => failed.push((id, e.into())),
                    }
                }
                PreparedRuntimeKind::Js if rt.mode == Some(PreparedJsRuntimeMode::Process) => {
                    let Some(proc) = cat.bundle_process(&id).cloned() else {
                        let e = anyhow::anyhow!(
                            "JS process provider bundle is missing process command"
                        );
                        failed.push((id, e));
                        continue;
                    };
                    match resolver.location(&id) {
                        Ok(loc) => {
                            let cfg = BundleRuntimeConfig::capture(b, Some(&proc), loc);
                            let official = cat.trust_tier == crate::bundle::TrustTier::Official;
                            process_specs.push((id, b.clone(), proc, cfg, official));
                        }
                        Err(e) => failed.push((id, e)),
                    }
                }
                _ => {}
            }
        }
    }
    let mut bundles = BTreeMap::new();
    #[cfg(unix)]
    {
        let mut misses = Vec::new();
        for (id, b, off) in native_specs {
            match Negotiated::try_load_cached(&b, off) {
                Ok(Some(neg)) => {
                    bundles.insert(
                        id,
                        Arc::new(BundleKinds::negotiated(&b, off, Arc::new(neg))),
                    );
                }
                Ok(None) => misses.push((id, b, off)),
                Err(e) => failed.push((id, e)),
            }
        }
        if !misses.is_empty() {
            let tasks = misses.into_iter().map(|(id, b, off)| {
                tokio::task::spawn_blocking(move || {
                    let res = Negotiated::load_eager_with_pending(&b, off);
                    (id, b, off, res)
                })
            });
            let mut pending = Vec::new();
            for j in futures::future::join_all(tasks).await {
                let (id, b, off, res) =
                    j.map_err(|e| anyhow::anyhow!("join provider bundle load task: {e}"))?;
                let (neg, ent) = match res {
                    Ok(r) => r,
                    Err(e) => {
                        failed.push((id, e));
                        continue;
                    }
                };
                if let Some(ent) = ent {
                    pending.push(ent);
                }
                bundles.insert(
                    id,
                    Arc::new(BundleKinds::negotiated(&b, off, Arc::new(neg))),
                );
            }
            descriptor_cache::store_batch(pending);
        }
    }
    #[cfg(not(unix))]
    for (id, b, off) in native_specs {
        match BundleKinds::load(&b, off) {
            Ok(k) => {
                bundles.insert(id, Arc::new(k));
            }
            Err(e) => failed.push((id, anyhow::anyhow!("{e:#}"))),
        }
    }
    if !process_specs.is_empty() {
        let tasks = process_specs
            .into_iter()
            .map(|(id, b, proc, cfg, official)| async move {
                let host = start_process_provider_host(&b, &proc, &cfg, official, None).await;
                (id, b, host)
            });
        for (id, b, host) in futures::future::join_all(tasks).await {
            match host {
                Ok(host) => {
                    bundles.insert(id, Arc::new(BundleKinds::process(&b, host)));
                }
                Err(e) => failed.push((id, anyhow::anyhow!("{e}"))),
            }
        }
    }
    let mut kinds = ProviderKinds::from_bundles(bundles)?;
    for (id, e) in failed {
        eprintln!("hya: provider bundle {id} not loaded: {e:#}");
        kinds.kinds.mark_unavailable(&id, format!("{e:#}"));
    }
    Ok(Arc::new(kinds))
}

pub async fn configured() -> anyhow::Result<Arc<ProviderKinds>> {
    load_for_selection(false, None, false).await
}

pub(crate) async fn load_for_selection(
    bare: bool,
    bundles: Option<&str>,
    pure: bool,
) -> anyhow::Result<Arc<ProviderKinds>> {
    load(&crate::app::builtin_selection_for(bare, bundles)?, pure).await
}

#[cfg(test)]
#[path = "provider_kinds_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "process_provider_tests.rs"]
mod process_provider_tests;
