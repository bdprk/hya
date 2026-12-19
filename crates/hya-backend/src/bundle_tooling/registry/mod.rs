//! Static Registry v2 client, config, dependency resolver, mirrors, ABI replacements, and source builds.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use crate::app::bundle_registry::{BundleInstallProvenance, cached_bundle_verifier};
use crate::bundle::{Bundle, NativeV3Metadata, PreparedRuntimeKind, TrustTier};
use crate::bundle_trust::{AdvisoryList, OfficialPolicy};
use anyhow::{Context as _, bail, ensure};
use chrono::{DateTime, FixedOffset, TimeDelta, Utc};
use futures::future::BoxFuture;
use futures::stream::{self, StreamExt as _};
use reqwest::{StatusCode, Url, header};
use semver::{Version, VersionReq};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};
use tokio::sync::{OnceCell, Semaphore};

macro_rules! reg_doc {
    ($($(#[$sm:meta])* $vis:vis struct $name:ident { $($(#[$a:meta])* $fvis:vis $f:ident : $t:ty),* $(,)? })*) => {
        $( #[derive(Debug, Deserialize, Serialize)] $(#[$sm])* $vis struct $name { $($(#[$a])* $fvis $f: $t,)* } )*
    };
}

mod snapshot;
const OFFICIAL_CATALOG: &str =
    "https://raw.githubusercontent.com/chrono-foundry/hya/main/bundle/registry.json";
pub(crate) const OFFICIAL_REGISTRY_URL: &str =
    "https://raw.githubusercontent.com/chrono-foundry/hya-registry/main";
const METADATA_LIMIT: usize = 8 * 1024 * 1024;
const MANIFEST_CONCURRENCY: usize = 12;
type Extra = Map<String, Value>;
#[derive(Clone, Debug)]
pub(crate) struct RegistryClient {
    root: Url,
    name: String,
    http: reqwest::Client,
    discovery: Arc<OnceCell<RegistryDiscovery>>,
    snapshot: Arc<OnceCell<Catalog>>,
    advisories: Arc<OnceCell<Option<Advisories>>>,
}
#[derive(Debug, Deserialize)]
struct Catalog {
    schema_version: u32,
    revision: u64,
    release: Option<CatalogRelease>,
    index: RegistryIndex,
    profiles: BTreeMap<String, RegistryProfile>,
    bundles: BTreeMap<String, RegistryBundleManifest>,
    advisories_url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CatalogRelease {
    tag: String,
}

#[derive(Debug)]
struct Advisories {
    bytes: Vec<u8>,
    signature: Option<String>,
    list: AdvisoryList,
}
pub(crate) struct VerifiedArchive {
    pub bytes: Vec<u8>,
    pub sigstore: Option<String>,
    pub provenance: Option<BundleInstallProvenance>,
}
enum Fetch {
    Missing,
    Unchanged,
    Data(Vec<u8>, Option<String>),
}
#[derive(Clone, Debug)]
pub(crate) struct BundleSpec {
    pub id: String,
    pub version: Option<Version>,
}
#[derive(Clone, Debug)]
pub(crate) struct ArtifactTarget {
    pub target: String,
    pub allow_v3: bool,
    pub hya_version: Version,
}
#[derive(Debug, thiserror::Error)]
pub(crate) enum RegistryError {
    #[error("bundle {0} was not found in the selected registries")]
    BundleNotFound(String),
    #[error("{0}")]
    RetiredNativeArtifact(crate::bundle::BundleError),
    #[error(
        "no native artifact for {bundle_id}@{version} on {target} with ABI v3 (source recipe: {has_source_recipe})"
    )]
    NoMatchingNativeArtifact {
        bundle_id: String,
        version: String,
        target: String,
        has_source_recipe: bool,
    },
}
#[derive(Clone, Debug)]
pub(crate) struct SelectedBundle {
    pub registry: RegistryClient,
    pub manifest: RegistryBundleManifest,
    pub version: RegistryBundleVersion,
    pub artifact: Option<RegistryArtifact>,
}
impl SelectedBundle {
    pub(crate) fn same_release(&self, other: &Self) -> bool {
        self.registry.name() == other.registry.name()
            && self.registry.root_url() == other.registry.root_url()
            && self.manifest.schema_version == other.manifest.schema_version
            && self.manifest.id == other.manifest.id
            && self.manifest.publisher == other.manifest.publisher
            && self.manifest.trust_tier == other.manifest.trust_tier
            && self.version == other.version
            && self.artifact == other.artifact
    }
}

pub(crate) struct PrerequisiteProvider {
    pub(crate) id: String,
    pub(crate) version: Version,
    pub(crate) requires: Vec<String>,
    pub(crate) source: ProviderSource,
}

pub(crate) enum ProviderSource {
    Installed,
    Local,
    Registry,
}

#[derive(Debug)]
pub(crate) struct ResolvedInstall {
    pub(crate) bundles: Vec<SelectedBundle>,
    pub(crate) installed_prerequisites: BTreeSet<String>,
}

#[derive(Default)]
pub(crate) struct ResolveOptions {
    pub(crate) provided: BTreeMap<String, Vec<PrerequisiteProvider>>,
    pub(crate) requires: Vec<(String, BundleSpec)>,
    pub(crate) no_deps: bool,
}

struct ResolveState<'a> {
    clients: &'a [RegistryClient],
    roots: BTreeSet<&'a str>,
    options: &'a ResolveOptions,
    target: &'a ArtifactTarget,
    from_source: bool,
    pins: BTreeMap<String, Version>,
    observed: BTreeMap<String, Version>,
    manifests: BTreeMap<String, (RegistryClient, RegistryBundleManifest)>,
    prefetch_errors: BTreeMap<String, anyhow::Error>,
    nodes: BTreeMap<String, bool>,
    out: Vec<SelectedBundle>,
    installed_prerequisites: BTreeSet<String>,
    visited_providers: BTreeSet<String>,
}

reg_doc! {
    #[derive(Clone)] #[serde(deny_unknown_fields)] pub(crate) struct RegistryEntry { pub name: String, pub url: String }
    #[derive(Default)] #[serde(deny_unknown_fields)] pub(crate) struct RegistryConfig { #[serde(default)] official_disabled: bool, #[serde(default)] registries: Vec<RegistryEntry> }
    struct CachedIndex { url: String, etag: String, index: RegistryIndex }
    struct AdvisoryState { generated_at: DateTime<FixedOffset>, #[serde(default, skip_serializing_if = "std::ops::Not::not")] catalog: bool }
    #[derive(Clone)] pub(crate) struct RegistryDiscovery { pub protocol_version: u32, pub name: String, pub index_url: String, pub bundle_url_template: String, #[serde(default, skip_serializing_if = "Option::is_none")] pub profile_url_template: Option<String>, #[serde(default, skip_serializing_if = "Option::is_none")] pub advisories_url: Option<String>, #[serde(default, skip_serializing_if = "std::ops::Not::not")] pub catalog_advisories: bool, #[serde(flatten)] pub extra: Extra }
    #[derive(Clone)] pub(crate) struct RegistryIndex { pub schema_version: u32, pub profiles: Vec<String>, pub bundles: Vec<RegistryIndexEntry>, #[serde(flatten)] pub extra: Extra }
    #[derive(Clone)] pub(crate) struct RegistryIndexEntry { pub id: String, pub summary: String, pub runtime_kind: String, pub trust_tier: String, pub capabilities: Vec<String>, pub latest_version: String, pub tags: Vec<String>, pub supported_targets: Vec<String>, #[serde(flatten)] pub extra: Extra }
    #[derive(Clone)] pub(crate) struct RegistryBundleManifest { pub schema_version: u32, pub id: String, pub publisher: String, pub trust_tier: String, pub versions: Vec<RegistryBundleVersion>, #[serde(flatten)] pub extra: Extra }
    #[derive(Clone, PartialEq)] pub(crate) struct RegistryBundleVersion { pub version: String, #[serde(default, skip_serializing_if = "Option::is_none")] pub hya_version_req: Option<String>, pub requires: Vec<String>, pub runtime_kind: String, pub artifacts: Vec<RegistryArtifact>, #[serde(default, skip_serializing_if = "Option::is_none")] pub source: Option<RegistrySourceRecipe>, #[serde(flatten)] pub extra: Extra }
    #[derive(Clone, PartialEq)] pub(crate) struct RegistryArtifact { #[serde(default, skip_serializing_if = "Option::is_none")] pub abi_major: Option<u32>, #[serde(default, flatten)] pub native_v3: NativeV3Metadata, pub target: String, #[serde(default, skip_serializing_if = "Option::is_none")] pub abi_digest: Option<String>, pub filename: String, pub download_url: String, pub sha256: String, pub size_bytes: u64, #[serde(default, skip_serializing_if = "Option::is_none")] pub sigstore_bundle_url: Option<String> }
    #[derive(Clone, PartialEq)] pub(crate) struct RegistrySourceRecipe { #[serde(default, flatten)] pub native_v3: NativeV3Metadata, pub git_url: String, pub commit: String, #[serde(default, skip_serializing_if = "Option::is_none")] pub subdir: Option<String>, pub crate_dir: String, pub abi_version: u32, #[serde(default, skip_serializing_if = "Option::is_none")] pub compatible_abi_sdk: Option<String>, #[serde(default, skip_serializing_if = "Option::is_none")] pub sdk_version: Option<String>, #[serde(default, skip_serializing_if = "Option::is_none")] pub abi_sdk_url_template: Option<String> }
    #[derive(Clone)] pub(crate) struct RegistryProfile { pub schema_version: u32, pub name: String, pub bundles: Vec<String>, #[serde(flatten)] pub extra: Extra }
}

impl RegistryEntry {
    pub(crate) fn validate(&self) -> anyhow::Result<Url> {
        segment(&self.name)?;
        let mut url = Url::parse(&self.url)?;
        validate_url(&url)?;
        ensure!(url.query().is_none(), "registry root URL cannot have query");
        if url.path().ends_with("/registry.json") {
            return Ok(url);
        }
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("invalid URL"))?
            .pop_if_empty()
            .push("");
        Ok(url)
    }
}

impl RegistryConfig {
    pub(crate) fn load() -> anyhow::Result<Self> {
        let p = cfg_path();
        let cfg: Self = match std::fs::read(&p) {
            Ok(b) => {
                serde_json::from_slice(&b).with_context(|| format!("decode {}", p.display()))?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Self::default(),
            Err(e) => return Err(e.into()),
        };
        let mut seen = BTreeSet::new();
        for e in &cfg.registries {
            e.validate()?;
            ensure!(seen.insert(&e.name), "duplicate registry {}", e.name);
        }
        Ok(cfg)
    }
    pub(crate) fn entries(&self) -> Vec<RegistryEntry> {
        let mut out = self.registries.clone();
        if let Some(i) = out.iter().position(|r| r.name == "official") {
            let off = out.remove(i);
            out.insert(0, off);
        } else if !self.official_disabled {
            let url = std::env::var("HYA_REGISTRY_URL")
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| OFFICIAL_REGISTRY_URL.into());
            out.insert(
                0,
                RegistryEntry {
                    name: "official".into(),
                    url,
                },
            );
        }
        out
    }
    pub(crate) fn upsert(e: RegistryEntry) -> anyhow::Result<()> {
        e.validate()?;
        let path = cfg_path();
        let _lock = crate::app::files::lock_for(&path)?;
        let mut cfg = Self::load()?;
        match cfg.registries.iter_mut().find(|r| r.name == e.name) {
            Some(s) => *s = e,
            None => cfg.registries.push(e),
        }
        atomic_json(&path, &cfg)
    }
    pub(crate) fn remove(name: &str) -> anyhow::Result<Option<Vec<RegistryEntry>>> {
        let path = cfg_path();
        let _lock = crate::app::files::lock_for(&path)?;
        let mut cfg = Self::load()?;
        if !cfg.entries().iter().any(|r| r.name == name) {
            return Ok(None);
        }
        cfg.registries.retain(|r| r.name != name);
        cfg.official_disabled |= name == "official";
        atomic_json(&path, &cfg)?;
        Ok(Some(cfg.entries()))
    }
    pub(crate) fn clients(&self, sel: Option<&str>) -> anyhow::Result<Vec<RegistryClient>> {
        if let Some(u) = sel.filter(|s| s.contains("://")) {
            let name = if u.trim_end_matches('/') == OFFICIAL_REGISTRY_URL {
                "official".into()
            } else {
                format!(
                    "direct-{}",
                    hex::encode(Sha256::digest(Url::parse(u)?.as_str()))
                )
            };
            return Ok(vec![RegistryClient::new(RegistryEntry {
                name,
                url: u.into(),
            })?]);
        }
        let entries = self.entries();
        if let Some(name) = sel {
            return Ok(vec![RegistryClient::new(
                entries
                    .into_iter()
                    .find(|r| r.name == name)
                    .context("unknown registry")?,
            )?]);
        }
        entries.into_iter().map(RegistryClient::new).collect()
    }
}

impl RegistryClient {
    pub(crate) fn new(entry: RegistryEntry) -> anyhow::Result<Self> {
        let root = entry.validate()?;
        let policy = reqwest::redirect::Policy::custom(|a| {
            let https = a.previous().last().is_some_and(|u| u.scheme() == "https");
            if a.previous().len() >= 10
                || validate_url(a.url()).is_err()
                || a.url().scheme() == "file"
                || (https && a.url().scheme() != "https")
            {
                a.error("unsafe registry redirect")
            } else {
                a.follow()
            }
        });
        Ok(Self {
            root,
            name: entry.name,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .tcp_nodelay(true)
                .pool_max_idle_per_host(16)
                .http2_adaptive_window(true)
                .redirect(policy)
                .build()?,
            discovery: Arc::default(),
            snapshot: Arc::default(),
            advisories: Arc::default(),
        })
    }
    pub(crate) fn name(&self) -> &str {
        &self.name
    }
    pub(crate) fn root_url(&self) -> &str {
        self.root.as_str()
    }
    pub(crate) fn is_official(&self) -> bool {
        self.name == "official" || self.root.as_str() == OFFICIAL_CATALOG
    }
    pub(crate) async fn prefetch_advisories(&self, req_signed: bool) -> anyhow::Result<()> {
        let _ = self.advisories(req_signed).await?;
        Ok(())
    }
    fn root(&self) -> &Url {
        &self.root
    }
    fn is_https(&self) -> bool {
        self.root.scheme() == "https"
    }
    /// A mirror of a catalog keeps the catalog's feed and says so in its unsigned
    /// discovery. Only a local root may say it: an HTTPS feed must be fresh, and
    /// `official` shares its rollback state with the Registry v2 feed.
    fn catalog_advisories(&self, disc: &RegistryDiscovery) -> bool {
        self.is_snapshot() || (disc.catalog_advisories && !self.is_https() && !self.is_official())
    }
    fn cache_dir(&self) -> anyhow::Result<PathBuf> {
        // A catalog's advisory feed is signed apart from the v2 registry's, so an
        // official catalog keeps its own cache and rollback state at any URL. The
        // key holds a byte segment() rejects, so no registry name can share it.
        let key = if self.is_official() && self.is_snapshot() {
            "official@catalog"
        } else {
            &self.name
        };
        Ok(hya_cache_dir()?.join("registry").join(key))
    }
    fn url(&self, path: &str) -> anyhow::Result<Url> {
        let url = self.root.join(path.trim_start_matches('/'))?;
        validate_url(&url)?;
        ensure!(
            url.scheme() != "file" || self.root.scheme() == "file",
            "network registry forbids file://"
        );
        ensure!(
            !self.is_https() || url.scheme() == "https",
            "HTTPS registry forbids non-HTTPS: {url}"
        );
        Ok(url)
    }
    /// Rollback state is bound to the signer that set it: a state file without
    /// `catalog`, as released Hya writes it, belongs to the Registry v2 signer.
    fn record_advisory_ts(&self, ts: DateTime<FixedOffset>, catalog: bool) -> anyhow::Result<()> {
        let dir = self.cache_dir()?;
        std::fs::create_dir_all(&dir)?;
        let lock = std::fs::File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("advisories.lock"))?;
        lock.lock()?;
        let path = dir.join("advisories-state.json");
        match std::fs::read(&path) {
            Ok(b) => {
                let st: AdvisoryState = serde_json::from_slice(&b)?;
                let signer = |c| if c { "catalog" } else { "Registry v2" };
                ensure!(
                    st.catalog == catalog,
                    "registry {} was first used with the {} advisory signer, but this feed \
                     is signed by the {} signer; to trust the new feed, add the registry \
                     under a new name or delete {}",
                    self.name,
                    signer(st.catalog),
                    signer(catalog),
                    path.display()
                );
                ensure!(
                    ts >= st.generated_at,
                    "advisory rollback for {}: {ts} < {}",
                    self.name,
                    st.generated_at
                );
                if ts == st.generated_at {
                    return Ok(());
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        atomic_json(
            &path,
            &AdvisoryState {
                generated_at: ts,
                catalog,
            },
        )
    }
    async fn fetch(&self, url: &Url, etag: Option<&str>, limit: usize) -> anyhow::Result<Fetch> {
        if url.scheme() == "file" {
            let path = url
                .to_file_path()
                .map_err(|()| anyhow::anyhow!("bad file URL {url}"))?;
            let canon = match path.canonicalize() {
                Ok(p) => p,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Fetch::Missing),
                Err(e) => return Err(e.into()),
            };
            let root = self
                .root
                .join(".")?
                .to_file_path()
                .map_err(|()| anyhow::anyhow!("bad root"))?
                .canonicalize()?;
            ensure!(canon.starts_with(root), "registry file escapes root: {url}");
            let file = std::fs::File::open(canon)?;
            let cap = file
                .metadata()
                .ok()
                .and_then(|m| usize::try_from(m.len()).ok())
                .map_or(0, |n| n.min(limit));
            let mut b = Vec::with_capacity(cap);
            file.take(limit as u64 + 1).read_to_end(&mut b)?;
            ensure!(b.len() <= limit, "response exceeds {limit} bytes: {url}");
            return Ok(Fetch::Data(b, None));
        }
        let mut req = self.http.get(url.clone());
        if let Some(e) = etag {
            req = req.header(header::IF_NONE_MATCH, e);
        }
        let mut resp = req.send().await.with_context(|| format!("GET {url}"))?;
        match resp.status() {
            StatusCode::NOT_FOUND => return Ok(Fetch::Missing),
            StatusCode::NOT_MODIFIED if etag.is_some() => return Ok(Fetch::Unchanged),
            st => {
                resp.error_for_status_ref()?;
                ensure!(st.is_success(), "GET {url}: HTTP {st}");
            }
        }
        if let Some(len) = resp.content_length() {
            ensure!(len <= limit as u64, "response exceeds {limit} bytes: {url}");
        }
        let tag = resp
            .headers()
            .get(header::ETAG)
            .map(|v| v.to_str().map(str::to_owned))
            .transpose()?;
        let cap = resp
            .content_length()
            .and_then(|n| usize::try_from(n).ok())
            .map_or(0, |n| n.min(limit));
        let mut b = Vec::with_capacity(cap);
        while let Some(c) = resp.chunk().await? {
            ensure!(
                c.len() <= limit - b.len(),
                "response exceeds {limit} bytes: {url}"
            );
            b.extend_from_slice(&c);
        }
        Ok(Fetch::Data(b, tag))
    }
    async fn bytes(&self, url: &Url, limit: usize) -> anyhow::Result<Option<Vec<u8>>> {
        match self.fetch(url, None, limit).await? {
            Fetch::Data(b, _) => Ok(Some(b)),
            Fetch::Missing => Ok(None),
            Fetch::Unchanged => bail!("unexpected 304 for {url}"),
        }
    }
    async fn json<T: DeserializeOwned>(&self, path: &str) -> anyhow::Result<Option<T>> {
        let url = self.url(path)?;
        self.bytes(&url, METADATA_LIMIT)
            .await?
            .map(|b| decode(&url, &b))
            .transpose()
    }
    pub(crate) async fn discovery(&self) -> anyhow::Result<&RegistryDiscovery> {
        self.discovery
            .get_or_try_init(|| async {
                if self.is_snapshot() {
                    let mut disc = default_discovery(self.name.clone());
                    disc.advisories_url = self.catalog().await?.advisories_url.clone();
                    return Ok(disc);
                }
                if let Some(d) = self
                    .json::<RegistryDiscovery>(".well-known/hya-registry-v2.json")
                    .await?
                {
                    check_ver(d.protocol_version, 2)?;
                    return Ok(d);
                }
                ensure!(
                    self.root.as_str().trim_end_matches('/') != OFFICIAL_REGISTRY_URL,
                    "official registry requires /.well-known/hya-registry-v2.json"
                );
                Ok(default_discovery(self.name.clone()))
            })
            .await
    }
    pub(crate) async fn index(&self) -> anyhow::Result<RegistryIndex> {
        if self.is_snapshot() {
            return Ok(self.catalog().await?.index.clone());
        }
        let url = self.url(&self.discovery().await?.index_url)?;
        let cache = (url.scheme() != "file")
            .then(|| self.cache_dir().map(|d| d.join("index.json")))
            .transpose()?;
        let cached = match &cache {
            Some(p) => match std::fs::read(p) {
                Ok(b) => Some(serde_json::from_slice::<CachedIndex>(&b)?)
                    .filter(|e| e.url == url.as_str()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => return Err(e.into()),
            },
            None => None,
        };
        match self
            .fetch(
                &url,
                cached.as_ref().map(|c| c.etag.as_str()),
                METADATA_LIMIT,
            )
            .await?
        {
            Fetch::Unchanged => {
                let i = cached.context("304 without cache")?.index;
                check_ver(i.schema_version, 2)?;
                Ok(i)
            }
            Fetch::Missing => bail!("registry index not found: {url}"),
            Fetch::Data(b, tag) => {
                let index: RegistryIndex = decode(&url, &b)?;
                check_ver(index.schema_version, 2)?;
                if let (Some(p), Some(etag)) = (cache, tag) {
                    let e = CachedIndex {
                        url: url.into(),
                        etag,
                        index,
                    };
                    atomic_json(&p, &e)?;
                    return Ok(e.index);
                }
                Ok(index)
            }
        }
    }
    pub(crate) async fn bundle(&self, id: &str) -> anyhow::Result<Option<RegistryBundleManifest>> {
        let (pub_, name) = qualified_id(id)?;
        if self.is_snapshot() {
            return Ok(self.catalog().await?.bundles.get(id).cloned());
        }
        let path = self
            .discovery()
            .await?
            .bundle_url_template
            .replace("{id}", id)
            .replace("{publisher}", pub_)
            .replace("{name}", name);
        let man = self.json::<RegistryBundleManifest>(&path).await?;
        if let Some(m) = &man {
            check_ver(m.schema_version, 2)?;
            ensure!(
                m.id == id && m.publisher == pub_,
                "manifest identity mismatch for {id}"
            );
        }
        Ok(man)
    }
    pub(crate) async fn profile(&self, name: &str) -> anyhow::Result<Option<RegistryProfile>> {
        segment(name)?;
        if self.is_snapshot() {
            return Ok(self.catalog().await?.profiles.get(name).cloned());
        }
        let Some(t) = &self.discovery().await?.profile_url_template else {
            return Ok(None);
        };
        let prof = self
            .json::<RegistryProfile>(&t.replace("{name}", name))
            .await?;
        if let Some(p) = &prof {
            check_ver(p.schema_version, 2)?;
            ensure!(p.name == name, "profile identity mismatch for {name}");
        }
        Ok(prof)
    }
    async fn advisories(&self, req_signed: bool) -> anyhow::Result<Option<&Advisories>> {
        let (req, disc) = (req_signed || self.is_official(), self.discovery().await?);
        ensure!(
            !req || disc.advisories_url.is_some(),
            "registry {} must declare advisories_url",
            self.name
        );
        let adv = self
            .advisories
            .get_or_try_init(|| async {
                let url = self.url(
                    disc.advisories_url
                        .as_deref()
                        .unwrap_or("v2/advisories.json"),
                )?;
                let (bytes_opt, sig_raw) = if disc.advisories_url.is_some() {
                    let sig_url = sigstore_sidecar(&url);
                    tokio::try_join!(
                        self.bytes(&url, METADATA_LIMIT),
                        self.bytes(&sig_url, METADATA_LIMIT)
                    )?
                } else {
                    let bytes_opt = self.bytes(&url, METADATA_LIMIT).await?;
                    let sig_raw = if bytes_opt.is_some() {
                        self.bytes(&sigstore_sidecar(&url), METADATA_LIMIT).await?
                    } else {
                        None
                    };
                    (bytes_opt, sig_raw)
                };
                let Some(bytes) = bytes_opt else {
                    ensure!(
                        disc.advisories_url.is_none(),
                        "declared advisories are missing: {url}"
                    );
                    return Ok(None);
                };
                let sig = sig_raw.map(String::from_utf8).transpose()?;
                let list = if let Some(s) = &sig {
                    let (verifier, _) = cached_bundle_verifier()?;
                    let catalog = self.catalog_advisories(disc);
                    let policy = if catalog {
                        OfficialPolicy::hya_catalog_advisories()
                    } else {
                        OfficialPolicy::hya_official_advisories()
                    };
                    let list = verifier.verify_advisories(&bytes, s, &policy)?;
                    let ts = list.generated_at()?;
                    if self.is_https() {
                        check_freshness(ts, Utc::now(), max_age()?)?;
                    }
                    self.record_advisory_ts(ts, catalog)?;
                    list
                } else {
                    ensure!(!req, "advisories at {url} require a Sigstore bundle");
                    let list: AdvisoryList = decode(&url, &bytes)?;
                    check_ver(list.schema_version, 1)?;
                    list.generated_at()?;
                    for e in &list.advisories {
                        digest(&e.sha256)?;
                    }
                    list
                };
                Ok(Some(Advisories {
                    bytes,
                    signature: sig,
                    list,
                }))
            })
            .await?;
        ensure!(
            !req || adv.as_ref().is_some_and(|a| a.signature.is_some()),
            "registry {} requires signed advisories",
            self.name
        );
        Ok(adv.as_ref())
    }
    pub(crate) async fn check_artifact(
        &self,
        id: &str,
        art: &RegistryArtifact,
        req_off: bool,
    ) -> anyhow::Result<()> {
        digest(&art.sha256)?;
        if let Some(a) = self
            .advisories(req_off || art.sigstore_bundle_url.is_some())
            .await?
        {
            a.list.check_artifact(id, &art.sha256)?;
        }
        Ok(())
    }
    pub(crate) async fn download(
        &self,
        id: &str,
        tier: &str,
        art: &RegistryArtifact,
        req_off: bool,
    ) -> anyhow::Result<VerifiedArchive> {
        self.download_with_verify(
            id,
            tier,
            art,
            req_off,
            true,
            None,
            |bytes, _sha, sigstore, provenance| {
                let bytes = match bytes {
                    Some(b) => b,
                    None => provenance
                        .as_ref()
                        .and_then(BundleInstallProvenance::archive_bytes)
                        .map(<[u8]>::to_vec)
                        .unwrap_or_default(),
                };
                Ok(VerifiedArchive {
                    bytes,
                    sigstore,
                    provenance,
                })
            },
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn download_with_verify<T, F>(
        &self,
        id: &str,
        tier: &str,
        art: &RegistryArtifact,
        req_off: bool,
        keep_provenance: bool,
        verify_sem: Option<Arc<Semaphore>>,
        transform: F,
    ) -> anyhow::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(
                Option<Vec<u8>>,
                [u8; 32],
                Option<String>,
                Option<BundleInstallProvenance>,
            ) -> anyhow::Result<T>
            + Send
            + 'static,
    {
        let req_off = req_off || self.is_official() || tier == "official";
        self.check_artifact(id, art, req_off).await?;
        ensure!(
            !req_off || art.sigstore_bundle_url.is_some(),
            "official artifact {id} requires a Sigstore bundle"
        );
        let (url, size) = (
            self.url(&art.download_url)?,
            usize::try_from(art.size_bytes)?,
        );
        ensure!(
            size <= crate::bundle::PUBLIC_PACKAGE_MAX_BYTES,
            "archive exceeds limit: {url}"
        );
        let sig_url = art
            .sigstore_bundle_url
            .as_deref()
            .map(|p| self.url(p))
            .transpose()?;
        let expected_sha = digest(&art.sha256)?;
        let sha_hex = hex::encode(expected_sha);
        let cache_dir = (url.scheme() != "file" && self.root.scheme() != "file")
            .then(artifact_cache_dir)
            .flatten();

        // Try content-addressed verified artifact cache first (non-file:// only).
        // Cached bytes are never trusted without exact size, SHA-256, and Sigstore verification.
        if let Some(dir) = &cache_dir {
            let need_sig = sig_url.is_some();
            let (arch_path, sig_path) = artifact_cache_paths(dir, &sha_hex);
            if arch_path.is_file() && (!need_sig || sig_path.is_file()) {
                let permit = match &verify_sem {
                    Some(sem) => Some(Arc::clone(sem).acquire_owned().await?),
                    None => None,
                };
                let dir_c = dir.clone();
                let sha_hex_c = sha_hex.clone();
                let id_c = id.to_owned();
                let cached_verified = tokio::task::spawn_blocking(move || {
                    let (bytes, sigstore) =
                        read_cached_artifact(&dir_c, &sha_hex_c, size, need_sig)?;
                    verify_artifact_bytes(
                        &id_c,
                        bytes,
                        sigstore,
                        size,
                        expected_sha,
                        req_off,
                        keep_provenance,
                    )
                    .ok()
                })
                .await?;
                if let Some((bytes, sigstore, provenance)) = cached_verified {
                    let res = tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        transform(bytes, expected_sha, sigstore, provenance)
                    })
                    .await??;
                    return Ok(res);
                }
                drop(permit);
            }
        }

        // Cache miss or disabled: fetch archive and Sigstore sidecar concurrently.
        let archive_fut = async {
            self.bytes(&url, size)
                .await?
                .with_context(|| format!("archive not found: {url}"))
        };
        let sig_fut = async {
            match &sig_url {
                Some(su) => {
                    let raw = self
                        .bytes(su, METADATA_LIMIT)
                        .await?
                        .context("Sigstore not found")?;
                    Ok(Some(String::from_utf8(raw)?))
                }
                None => Ok(None),
            }
        };
        let (bytes, sigstore) = tokio::try_join!(archive_fut, sig_fut)?;

        let permit = match verify_sem {
            Some(sem) => Some(sem.acquire_owned().await?),
            None => None,
        };
        let id_c = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let (bytes, sigstore, provenance) = verify_artifact_bytes(
                &id_c,
                bytes,
                sigstore,
                size,
                expected_sha,
                req_off,
                keep_provenance,
            )?;
            if let Some(dir) = &cache_dir {
                let slice = bytes
                    .as_deref()
                    .or_else(|| {
                        provenance
                            .as_ref()
                            .and_then(BundleInstallProvenance::archive_bytes)
                    })
                    .unwrap_or_default();
                persist_cached_artifact(dir, &sha_hex, slice, sigstore.as_deref());
            }
            transform(bytes, expected_sha, sigstore, provenance)
        })
        .await?
    }
}

impl FromStr for BundleSpec {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> anyhow::Result<Self> {
        let (id, version) = match s.split_once('@') {
            Some((i, v)) => (i, Some(v.parse()?)),
            None => (s, None),
        };
        qualified_id(id)?;
        Ok(Self {
            id: id.into(),
            version,
        })
    }
}

impl ArtifactTarget {
    pub(crate) fn current() -> anyhow::Result<Self> {
        Ok(Self {
            target: crate::version::TARGET.into(),
            allow_v3: cfg!(unix),
            hya_version: crate::version::VERSION.parse()?,
        })
    }
}

impl SelectedBundle {
    pub(crate) fn prebuilt(&self) -> anyhow::Result<&RegistryArtifact> {
        self.artifact.as_ref().context("expected prebuilt artifact")
    }
    pub(crate) fn check_identity(&self, bytes: &[u8]) -> anyhow::Result<()> {
        let (cat, files) = crate::bundle::read_public_package(bytes)?;
        let b = cat.bundle();
        crate::bundle_tooling::package::validate_packaged_native(b, &files)?;
        self.check_bundle_identity(b)
    }
    pub(crate) fn check_bundle_identity(&self, b: &Bundle) -> anyhow::Result<()> {
        let (art, id) = (self.prebuilt()?, b.identity());
        ensure!(
            id.id == self.manifest.id
                && id.publisher == self.manifest.publisher
                && id.version == self.version.version,
            "archive identity mismatch for {}@{}",
            self.manifest.id,
            self.version.version
        );
        for req in b.requires() {
            ensure!(
                self.version
                    .requires
                    .iter()
                    .any(|s| s.split_once('@').map_or(s.as_str(), |(i, _)| i) == req),
                "registry release for {} omits archive prerequisite {req}",
                id.id
            );
        }
        let native = b
            .runtime()
            .filter(|r| r.kind == PreparedRuntimeKind::Native);
        if let Some(rt) = native {
            crate::bundle::require_native_abi(&id.id, rt.abi_version)?;
        }
        if self.version.runtime_kind == "native" {
            let na = native
                .and_then(|r| r.native_artifact.as_ref())
                .context("missing native artifact metadata")?;
            let dig_ok = match art.abi_digest.as_deref() {
                Some(d) => na.abi_digest.eq_ignore_ascii_case(d),
                None => {
                    na.abi_version == crate::tool_loader::ABI_VERSION_V3 && na.abi_digest.is_empty()
                }
            };
            ensure!(
                na.target == art.target && Some(na.abi_version) == art.abi_major && dig_ok,
                "native artifact mismatch"
            );
            if na.abi_version == crate::tool_loader::ABI_VERSION_V3 {
                ensure!(
                    crate::bundle::native_v3_metadata(b)?.unwrap_or_default() == art.native_v3,
                    "ABI v3 metadata mismatch"
                );
            }
        } else {
            ensure!(native.is_none(), "native archive listed as portable");
        }
        Ok(())
    }
}

impl ResolveState<'_> {
    fn provider(&self, id: &str, pin: Option<&Version>) -> Option<&PrerequisiteProvider> {
        if self.roots.contains(id) {
            return None;
        }
        self.options
            .provided
            .get(id)?
            .iter()
            .find(|p| pin.is_none_or(|pin| *pin == p.version) && self.replacement(p).is_none())
    }

    /// The release this install selects instead of provider `p`, when a pin
    /// on `p`'s own ID replaces it. A replaced provider no longer satisfies
    /// its aliases: the new release's claims are unknown until it is acquired.
    fn replacement(&self, p: &PrerequisiteProvider) -> Option<&Version> {
        self.pins.get(&p.id).filter(|v| **v != p.version)
    }

    async fn prefetch(&mut self, roots: &[&BundleSpec]) {
        let mut visited = BTreeSet::new();
        let mut frontier = Vec::new();
        for r in roots {
            if visited.insert(r.id.clone()) {
                frontier.push(r.id.clone());
            }
        }
        for (_, dep) in &self.options.requires {
            if visited.insert(dep.id.clone()) {
                frontier.push(dep.id.clone());
            }
        }
        while !frontier.is_empty() {
            let to_fetch: Vec<String> = frontier
                .iter()
                .filter(|id| {
                    self.provider(id, self.pins.get(id.as_str())).is_none()
                        && !self.manifests.contains_key(id.as_str())
                        && !self.prefetch_errors.contains_key(id.as_str())
                })
                .cloned()
                .collect();
            if !to_fetch.is_empty() {
                let clients = self.clients;
                let pins = &self.pins;
                let fetched: Vec<(
                    String,
                    anyhow::Result<(RegistryClient, RegistryBundleManifest)>,
                )> = stream::iter(to_fetch)
                    .map(|id| async move {
                        let res = find_bundle_version(clients, &id, pins.get(&id)).await;
                        (id, res)
                    })
                    .buffer_unordered(MANIFEST_CONCURRENCY)
                    .collect()
                    .await;
                for (id, res) in fetched {
                    match res {
                        Ok(pair) => {
                            self.manifests.insert(id, pair);
                        }
                        Err(err) => {
                            self.prefetch_errors.insert(id, err);
                        }
                    }
                }
            }
            if self.options.no_deps {
                break;
            }
            let mut next_frontier = Vec::new();
            for id in frontier {
                let requires = if let Some(provider) = self.provider(&id, self.pins.get(&id)) {
                    if matches!(provider.source, ProviderSource::Registry)
                        && visited.insert(provider.id.clone())
                    {
                        next_frontier.push(provider.id.clone());
                    }
                    provider.requires.clone()
                } else {
                    let Some((_, man)) = self.manifests.get(&id) else {
                        continue;
                    };
                    let Ok((ver, _)) =
                        select_for_install(man, self.pins.get(&id), self.target, self.from_source)
                    else {
                        continue;
                    };
                    ver.requires
                };
                for raw in requires {
                    let Ok(dep) = raw.parse::<BundleSpec>() else {
                        continue;
                    };
                    if visited.insert(dep.id.clone()) {
                        next_frontier.push(dep.id);
                    }
                }
            }
            frontier = next_frontier;
        }
    }
    fn visit<'a>(&'a mut self, id: &'a str) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            if let Some(provider) = self.provider(id, self.pins.get(id)) {
                let owner = provider.id.clone();
                let requires = provider.requires.clone();
                match provider.source {
                    ProviderSource::Registry => return self.visit_registry(&owner).await,
                    ProviderSource::Installed => {
                        self.installed_prerequisites.insert(owner.clone());
                    }
                    ProviderSource::Local => {}
                }
                if self.visited_providers.insert(owner.clone()) {
                    return self.visit_requirements(&owner, &requires).await;
                }
                return Ok(());
            }
            let result = self.visit_registry(id).await;
            if let Err(error) = &result
                && is_bundle_not_found(error)
                && let Some((p, v)) = self.options.provided.get(id).and_then(|ps| {
                    ps.iter()
                        .filter(|p| p.id != id)
                        .find_map(|p| self.replacement(p).map(|v| (p, v)))
                })
            {
                bail!(
                    "{id} is provided by {} {}, which this install replaces with {v}; install {}@{v} first, then retry",
                    p.id,
                    p.version,
                    p.id
                );
            }
            result
        })
    }

    async fn visit_registry(&mut self, id: &str) -> anyhow::Result<()> {
        if let Some(&done) = self.nodes.get(id) {
            ensure!(done, "cyclic registry dependency at {id}");
            return Ok(());
        }
        if !self.manifests.contains_key(id) {
            if let Some(err) = self.prefetch_errors.remove(id) {
                return Err(err);
            }
            self.manifests.insert(
                id.into(),
                find_bundle_version(self.clients, id, self.pins.get(id)).await?,
            );
        }
        let (reg, man) = self.manifests[id].clone();
        let (ver, art) =
            select_for_install(&man, self.pins.get(id), self.target, self.from_source)?;
        self.nodes.insert(id.into(), false);
        let result = if self.options.no_deps {
            Ok(())
        } else {
            self.visit_requirements(id, &ver.requires).await
        };
        self.nodes.insert(id.into(), true);
        self.out.push(SelectedBundle {
            registry: reg,
            manifest: man,
            version: ver,
            artifact: art,
        });
        result
    }

    async fn visit_requirements(&mut self, owner: &str, requires: &[String]) -> anyhow::Result<()> {
        let deps = requires
            .iter()
            .map(|s| s.parse::<BundleSpec>())
            .collect::<anyhow::Result<Vec<_>>>()?;
        let mut result = Ok(());
        for dep in &deps {
            result = result.and(add_pin(&mut self.observed, dep));
        }
        for dep in deps {
            let visit = self
                .visit(&dep.id)
                .await
                .map_err(|error| requirement_error(error, owner, &dep));
            result = result.and(visit);
        }
        result
    }
}

pub(crate) fn validate_url(url: &Url) -> anyhow::Result<()> {
    let lp = |h: &str| {
        h == "localhost"
            || h.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|a| a.is_loopback())
    };
    let ok = match url.scheme() {
        "https" => url.has_host(),
        "http" => url.host_str().is_some_and(lp),
        "file" => url.to_file_path().is_ok(),
        _ => false,
    };
    ensure!(
        ok && url.username().is_empty() && url.password().is_none() && url.fragment().is_none(),
        "registry URL must use HTTPS, loopback HTTP, or file://: {url}"
    );
    Ok(())
}
fn cfg_path() -> PathBuf {
    crate::app::config::active_config_path().with_file_name("bundle-registries.json")
}
pub(crate) fn segment(v: &str) -> anyhow::Result<()> {
    ensure!(
        !v.is_empty()
            && !matches!(v, "." | "..")
            && v.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')),
        "invalid registry path component {v:?}"
    );
    Ok(())
}
pub(crate) fn qualified_id(id: &str) -> anyhow::Result<(&str, &str)> {
    let (p, n) = id
        .split_once('/')
        .with_context(|| format!("expected publisher/name: {id:?}"))?;
    segment(p)?;
    segment(n)?;
    Ok((p, n))
}
fn digest(v: &str) -> anyhow::Result<[u8; 32]> {
    let mut out = [0; 32];
    hex::decode_to_slice(v, &mut out)?;
    Ok(out)
}
pub(crate) fn parse_sha256(v: &str) -> anyhow::Result<[u8; 32]> {
    digest(v)
}
fn artifact_cache_enabled() -> bool {
    match std::env::var("HYA_REGISTRY_NO_CACHE") {
        Ok(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "" | "0" | "false" | "no"
        ),
        Err(_) => true,
    }
}
fn artifact_cache_dir() -> Option<PathBuf> {
    artifact_cache_enabled()
        .then(|| hya_cache_dir().ok().map(|d| d.join("registry/artifacts")))
        .flatten()
}
fn artifact_cache_paths(dir: &Path, sha_hex: &str) -> (PathBuf, PathBuf) {
    (
        dir.join(format!("{sha_hex}.hyabundle")),
        dir.join(format!("{sha_hex}.sigstore.json")),
    )
}
fn atomic_bytes(path: &Path, data: &[u8]) -> anyhow::Result<()> {
    let par = path.parent().context("missing parent")?;
    std::fs::create_dir_all(par)?;
    let mut f = tempfile::NamedTempFile::new_in(par)?;
    f.as_file_mut().write_all(data)?;
    f.persist(path)?;
    Ok(())
}
fn read_cached_artifact(
    dir: &Path,
    sha_hex: &str,
    size: usize,
    need_sig: bool,
) -> Option<(Vec<u8>, Option<String>)> {
    let (arch_path, sig_path) = artifact_cache_paths(dir, sha_hex);
    let file = std::fs::File::open(&arch_path).ok()?;
    let meta = file.metadata().ok()?;
    if meta.len() != u64::try_from(size).ok()? {
        return None;
    }
    let mut bytes = Vec::with_capacity(size);
    file.take(size as u64 + 1).read_to_end(&mut bytes).ok()?;
    if bytes.len() != size {
        return None;
    }
    let sigstore = if need_sig {
        let sf = std::fs::File::open(&sig_path).ok()?;
        let mut sbuf = Vec::new();
        sf.take(METADATA_LIMIT as u64 + 1)
            .read_to_end(&mut sbuf)
            .ok()?;
        if sbuf.len() > METADATA_LIMIT {
            return None;
        }
        Some(String::from_utf8(sbuf).ok()?)
    } else {
        None
    };
    Some((bytes, sigstore))
}
fn persist_cached_artifact(dir: &Path, sha_hex: &str, bytes: &[u8], sigstore: Option<&str>) {
    let (arch_path, sig_path) = artifact_cache_paths(dir, sha_hex);
    if atomic_bytes(&arch_path, bytes).is_ok()
        && let Some(sig) = sigstore
    {
        let _ = atomic_bytes(&sig_path, sig.as_bytes());
    }
}
type VerifiedArtifactParts = (
    Option<Vec<u8>>,
    Option<String>,
    Option<BundleInstallProvenance>,
);

fn verify_artifact_bytes(
    id: &str,
    bytes: Vec<u8>,
    sigstore: Option<String>,
    size: usize,
    expected_sha: [u8; 32],
    req_off: bool,
    keep_provenance: bool,
) -> anyhow::Result<VerifiedArtifactParts> {
    ensure!(bytes.len() == size, "archive size mismatch for {id}");
    let (archive_opt, verified_official, provenance) = if let Some(sig) = &sigstore {
        if keep_provenance {
            let proof =
                BundleInstallProvenance::verify_expected_sha256(bytes, expected_sha, sig.clone())?;
            let is_off = proof.trust_tier() == TrustTier::Official;
            (None, is_off, Some(proof))
        } else {
            ensure!(
                Sha256::digest(&bytes)[..] == expected_sha,
                "archive SHA-256 mismatch for {id}"
            );
            let (verifier, _) = cached_bundle_verifier()?;
            verifier.verify_artifact_bundle(
                expected_sha,
                sig,
                &OfficialPolicy::hya_official_bundles(),
            )?;
            (Some(bytes), true, None)
        }
    } else {
        ensure!(
            Sha256::digest(&bytes)[..] == expected_sha,
            "archive SHA-256 mismatch for {id}"
        );
        (Some(bytes), false, None)
    };
    ensure!(
        !req_off || verified_official,
        "official artifact {id} requires verified official provenance"
    );
    Ok((archive_opt, sigstore, provenance))
}
fn atomic_json(path: &Path, data: &impl Serialize) -> anyhow::Result<()> {
    let par = path.parent().context("missing parent")?;
    std::fs::create_dir_all(par)?;
    let mut f = tempfile::NamedTempFile::new_in(par)?;
    serde_json::to_writer_pretty(f.as_file_mut(), data)?;
    f.persist(path)?;
    Ok(())
}
fn hya_cache_dir() -> anyhow::Result<PathBuf> {
    let (h, x, home) = (
        std::env::var_os("HYA_HOME"),
        std::env::var_os("XDG_CACHE_HOME"),
        std::env::var_os("HOME"),
    );
    crate::version::paths::cache_dir_from(h.as_deref(), x.as_deref(), home.as_deref())
        .context("set HYA_HOME, XDG_CACHE_HOME, or HOME")
}
fn sigstore_sidecar(url: &Url) -> Url {
    let mut s = url.clone();
    s.set_path(&format!("{}.sigstore.json", url.path()));
    s
}
fn default_discovery(name: String) -> RegistryDiscovery {
    RegistryDiscovery {
        protocol_version: 2,
        name,
        index_url: "v2/index.json".into(),
        bundle_url_template: "v2/bundles/{publisher}/{name}.json".into(),
        profile_url_template: Some("v2/profiles/{name}.json".into()),
        advisories_url: None,
        catalog_advisories: false,
        extra: Map::new(),
    }
}
fn check_ver(v: u32, expected: u32) -> anyhow::Result<()> {
    ensure!(v == expected, "unsupported registry schema version {v}");
    Ok(())
}
fn decode<T: DeserializeOwned>(url: &Url, b: &[u8]) -> anyhow::Result<T> {
    serde_json::from_slice(b).with_context(|| format!("decode {url}"))
}
fn max_age() -> anyhow::Result<TimeDelta> {
    let days = match std::env::var("HYA_ADVISORY_MAX_AGE_DAYS") {
        Ok(v) => v.parse().context("parse HYA_ADVISORY_MAX_AGE_DAYS")?,
        Err(std::env::VarError::NotPresent) => 30,
        Err(e) => return Err(e.into()),
    };
    TimeDelta::try_days(days)
        .filter(|a| *a >= TimeDelta::zero())
        .context("negative advisory max age")
}
fn check_freshness(
    ts: DateTime<FixedOffset>,
    now: DateTime<Utc>,
    max: TimeDelta,
) -> anyhow::Result<()> {
    let age = now.signed_duration_since(ts);
    ensure!(age <= max, "signed advisories are stale: {ts}");
    ensure!(
        age >= -TimeDelta::minutes(10),
        "signed advisories are in the future: {ts}"
    );
    Ok(())
}
fn select_artifact<'a>(
    man: &RegistryBundleManifest,
    rel: &'a RegistryBundleVersion,
    target: &ArtifactTarget,
) -> anyhow::Result<Option<&'a RegistryArtifact>> {
    let (mut matched, mut incompat) = (BTreeMap::new(), None);
    for art in &rel.artifacts {
        if art.abi_major == Some(crate::tool_loader::ABI_VERSION_V3) {
            ensure!(
                man.schema_version == 2 && rel.runtime_kind == "native" && art.abi_digest.is_none(),
                "invalid ABI v3 artifact"
            );
            art.native_v3.validate().map_err(anyhow::Error::msg)?;
        } else {
            ensure!(
                art.native_v3.is_empty(),
                "interface metadata requires ABI v3"
            );
        }
        let pref = match rel.runtime_kind.as_str() {
            "native" if art.target != target.target => None,
            "native"
                if target.allow_v3 && art.abi_major == Some(crate::tool_loader::ABI_VERSION_V3) =>
            {
                match art
                    .native_v3
                    .check_host(crate::tool_loader::ABI_V3_REVISIONS)
                {
                    Ok(()) => Some(crate::tool_loader::ABI_VERSION_V3),
                    Err(e) => {
                        incompat = Some(e);
                        None
                    }
                }
            }
            "native" => None,
            "static" | "js" | "process" | "tui" | "bun" => (art.target == "any").then_some(0),
            k => bail!("unsupported runtime kind {k:?}"),
        };
        if let Some(p) = pref {
            ensure!(matched.insert(p, art).is_none(), "duplicate artifacts");
        }
    }
    match (matched.last_key_value(), incompat) {
        (None, Some(e)) => Err(e.into()),
        (m, _) => Ok(m.map(|(_, a)| *a)),
    }
}
pub(crate) fn select(
    man: &RegistryBundleManifest,
    pin: Option<&Version>,
    target: &ArtifactTarget,
) -> anyhow::Result<(RegistryBundleVersion, RegistryArtifact)> {
    let mut compat = BTreeMap::new();
    for rel in &man.versions {
        let (v, req) = (
            rel.version.parse::<Version>()?,
            rel.hya_version_req
                .as_deref()
                .map(VersionReq::parse)
                .transpose()?,
        );
        if pin.is_none_or(|p| *p == v) && req.is_none_or(|r| r.matches(&target.hya_version)) {
            ensure!(
                compat.insert(v, rel).is_none(),
                "duplicate release {}@{}",
                man.id,
                rel.version
            );
        }
    }
    let newest = compat
        .last_key_value()
        .with_context(|| format!("no compatible release of {}", man.id))?
        .1;
    let mut missing = None;
    for rel in compat.values().rev() {
        match select_artifact(man, rel, target) {
            Ok(Some(a)) => {
                if let Some((sk, e)) = missing {
                    eprintln!(
                        "warning: skipping {}@{sk} ({e}); using {}",
                        man.id, rel.version
                    );
                }
                return Ok(((*rel).clone(), a.clone()));
            }
            Ok(None) => {}
            Err(e) if e.is::<crate::bundle::MissingNativeV3Interface>() => {
                missing.get_or_insert((&rel.version, e));
            }
            Err(e) => return Err(e),
        }
    }
    if let Some((_, e)) = missing {
        return Err(e);
    }
    if newest.runtime_kind == "native" {
        if let Some(maj) = newest
            .artifacts
            .iter()
            .find_map(|a| a.abi_major)
            .filter(|m| matches!(m, 1 | 2))
            && newest
                .artifacts
                .iter()
                .all(|a| matches!(a.abi_major, Some(1 | 2)))
            && newest.source.is_none()
        {
            crate::bundle::require_native_abi(&man.id, Some(maj))
                .map_err(RegistryError::RetiredNativeArtifact)?;
        }
        return Err(RegistryError::NoMatchingNativeArtifact {
            bundle_id: man.id.clone(),
            version: newest.version.clone(),
            target: target.target.clone(),
            has_source_recipe: newest.source.is_some(),
        }
        .into());
    }
    bail!("no portable artifact for {}@{}", man.id, newest.version)
}
fn check_source_abi(major: u32, meta: &NativeV3Metadata, t: &ArtifactTarget) -> anyhow::Result<()> {
    if major == crate::tool_loader::ABI_VERSION_V3 {
        ensure!(t.allow_v3, "host does not support ABI v3 source builds");
        meta.validate().map_err(anyhow::Error::msg)?;
        meta.check_host(crate::tool_loader::ABI_V3_REVISIONS)?;
    } else {
        if major != 0 {
            crate::bundle::require_native_abi("source recipe", Some(major))?;
        }
        ensure!(meta.is_empty(), "interface metadata requires ABI v3");
    }
    Ok(())
}
fn select_for_install(
    man: &RegistryBundleManifest,
    pin: Option<&Version>,
    target: &ArtifactTarget,
    from_src: bool,
) -> anyhow::Result<(RegistryBundleVersion, Option<RegistryArtifact>)> {
    match select(man, pin, target) {
        Ok((v, a)) => Ok((v, Some(a))),
        Err(e) => {
            if from_src
                && let Some(RegistryError::NoMatchingNativeArtifact {
                    version,
                    has_source_recipe: true,
                    ..
                }) = e.downcast_ref()
                && let Some(rel) = man.versions.iter().find(|r| &r.version == version)
            {
                let rec = rel.source.as_ref().context("missing source recipe")?;
                check_source_abi(rec.abi_version, &rec.native_v3, target)?;
                return Ok((rel.clone(), None));
            }
            Err(e)
        }
    }
}
fn add_pin(pins: &mut BTreeMap<String, Version>, s: &BundleSpec) -> anyhow::Result<()> {
    if let Some(v) = &s.version {
        let p = pins.entry(s.id.clone()).or_insert_with(|| v.clone());
        ensure!(p == v, "conflicting version pins for {}: {p} vs {v}", s.id);
    }
    Ok(())
}
fn check_prereqs(
    id: &str,
    ver: &str,
    reqs: &[String],
    inst: Option<&BTreeMap<String, Version>>,
    inst_b: &[u8],
) -> anyhow::Result<()> {
    if reqs.is_empty() {
        return Ok(());
    }
    let existing: BTreeSet<String> = if inst.is_none() && !inst_b.is_empty() {
        crate::bundle::PreparedCatalog::decode(
            inst_b,
            &crate::bundle::validation::digest_bytes(inst_b),
        )
        .ok()
        .map(|c| c.bundle().requires().to_vec())
        .unwrap_or_default()
        .into_iter()
        .collect()
    } else {
        BTreeSet::new()
    };
    for raw in reqs {
        let spec: BundleSpec = raw.parse()?;
        ensure!(
            spec.id != id,
            "replacement {id}@{ver} cannot require itself"
        );
        if let Some(vers) = inst {
            let act = vers
                .get(&spec.id)
                .with_context(|| format!("missing prerequisite {}", spec.id))?;
            if let Some(req) = &spec.version {
                ensure!(act == req, "requires {}@{req}, installed at {act}", spec.id);
            }
        } else {
            ensure!(
                spec.version.is_none() && existing.contains(&spec.id),
                "introduces prerequisite {raw}"
            );
        }
    }
    Ok(())
}

pub(crate) async fn find_bundle(
    cs: &[RegistryClient],
    id: &str,
) -> anyhow::Result<(RegistryClient, RegistryBundleManifest)> {
    find_bundle_version(cs, id, None).await
}

async fn find_bundle_version(
    cs: &[RegistryClient],
    id: &str,
    pin: Option<&Version>,
) -> anyhow::Result<(RegistryClient, RegistryBundleManifest)> {
    let mut unavailable = None;
    for c in cs {
        match c.bundle(id).await {
            Ok(Some(m)) => {
                if let Some(v) = pin {
                    let mut found = false;
                    for release in &m.versions {
                        found |= release.version.parse::<Version>()? == *v;
                    }
                    if !found {
                        continue;
                    }
                }
                return Ok((c.clone(), m));
            }
            Ok(None) => {}
            // Keep the registry order and surface malformed manifests immediately.
            Err(e)
                if e.downcast_ref::<reqwest::Error>().is_some_and(|err| {
                    err.is_connect()
                        || err.is_timeout()
                        || err.is_body()
                        || err.status().is_some_and(|status| status.is_server_error())
                }) =>
            {
                unavailable.get_or_insert(e);
            }
            Err(e) => return Err(e),
        }
    }
    Err(unavailable.unwrap_or_else(|| {
        let spec = pin.map_or_else(|| id.to_owned(), |v| format!("{id}@{v}"));
        RegistryError::BundleNotFound(spec).into()
    }))
}
pub(crate) async fn find_profile(
    cs: &[RegistryClient],
    name: &str,
) -> anyhow::Result<(usize, RegistryProfile)> {
    for (i, c) in cs.iter().enumerate() {
        if let Some(p) = c.profile(name).await? {
            return Ok((i, p));
        }
    }
    bail!("profile {name:?} not found")
}
fn is_bundle_not_found(error: &anyhow::Error) -> bool {
    error.chain().count() == 1
        && matches!(error.downcast_ref(), Some(RegistryError::BundleNotFound(_)))
}
fn requirement_error(error: anyhow::Error, owner: &str, dependency: &BundleSpec) -> anyhow::Error {
    if is_bundle_not_found(&error) {
        let mut requirement = dependency.id.clone();
        if let Some(version) = &dependency.version {
            requirement.push_str(&format!("@{version}"));
        }
        error.context(format!("{owner} requires {requirement}"))
    } else {
        error
    }
}
pub(crate) async fn resolve_selected(
    clients: &[RegistryClient],
    roots: &[BundleSpec],
    target: &ArtifactTarget,
    from_source: bool,
    options: &ResolveOptions,
) -> anyhow::Result<ResolvedInstall> {
    let (resolved, _, result) = converge(clients, roots, target, from_source, options).await?;
    result?;
    Ok(resolved)
}

/// `roots` pinned to the versions a registry-only resolution selects for
/// them. A failed edge only means the real plan decides; it reports errors.
pub(crate) async fn pin_roots(
    clients: &[RegistryClient],
    roots: &[BundleSpec],
    target: &ArtifactTarget,
    from_source: bool,
) -> anyhow::Result<Vec<BundleSpec>> {
    let (_, pins, _) = converge(
        clients,
        roots,
        target,
        from_source,
        &ResolveOptions::default(),
    )
    .await?;
    Ok(roots
        .iter()
        .map(|r| BundleSpec {
            id: r.id.clone(),
            version: pins.get(&r.id).cloned(),
        })
        .collect())
}

async fn converge(
    clients: &[RegistryClient],
    roots: &[BundleSpec],
    target: &ArtifactTarget,
    from_source: bool,
    options: &ResolveOptions,
) -> anyhow::Result<(
    ResolvedInstall,
    BTreeMap<String, Version>,
    anyhow::Result<()>,
)> {
    let mut roots: Vec<_> = roots.iter().collect();
    roots.sort_by(|l, r| l.id.cmp(&r.id));
    let mut root_pins = BTreeMap::new();
    for r in &roots {
        add_pin(&mut root_pins, r)?;
    }
    let mut st = ResolveState {
        clients,
        roots: roots.iter().map(|r| r.id.as_str()).collect(),
        options,
        target,
        from_source,
        pins: root_pins.clone(),
        observed: BTreeMap::new(),
        manifests: BTreeMap::new(),
        prefetch_errors: BTreeMap::new(),
        nodes: BTreeMap::new(),
        out: Vec::new(),
        installed_prerequisites: BTreeSet::new(),
        visited_providers: BTreeSet::new(),
    };
    let mut seen = BTreeSet::new();
    loop {
        ensure!(
            seen.insert(st.pins.clone()),
            "registry dependency pins do not converge"
        );
        st.nodes.clear();
        st.out.clear();
        st.installed_prerequisites.clear();
        st.visited_providers.clear();
        st.observed.clone_from(&root_pins);
        st.prefetch(&roots).await;
        // Resolve every reachable edge against one pin snapshot. An error
        // belongs to that snapshot and can disappear when all pins are known.
        let mut result = Ok(());
        for r in &roots {
            result = result.and(st.visit(&r.id).await);
        }
        for (owner, dep) in &options.requires {
            result = result.and(add_pin(&mut st.observed, dep));
            let visit = st
                .visit(&dep.id)
                .await
                .map_err(|error| requirement_error(error, owner, dep));
            result = result.and(visit);
        }
        if st.pins == st.observed {
            let resolved = ResolvedInstall {
                bundles: st.out,
                installed_prerequisites: st.installed_prerequisites,
            };
            return Ok((resolved, st.pins, result));
        }
        // A changed pin can move the request to a different registry.
        st.manifests
            .retain(|id, _| st.pins.get(id) == st.observed.get(id));
        st.prefetch_errors
            .retain(|id, _| st.pins.get(id) == st.observed.get(id));
        std::mem::swap(&mut st.pins, &mut st.observed);
    }
}
pub(crate) async fn mirror_profile(
    clients: &[RegistryClient],
    pname: Option<&str>,
    bundles: Vec<String>,
    target: &ArtifactTarget,
    out: &Path,
) -> anyhow::Result<()> {
    let (client, mut prof) = if let Some(name) = pname {
        let (pos, profile) = find_profile(clients, name).await?;
        (&clients[pos], profile)
    } else {
        ensure!(
            !bundles.is_empty() && clients.len() == 1,
            "specify --profile or --bundle with --registry"
        );
        (
            &clients[0],
            RegistryProfile {
                schema_version: 2,
                name: "selected".into(),
                bundles,
                extra: Map::new(),
            },
        )
    };
    let source = client.discovery().await?;
    let roots: Vec<BundleSpec> = prof
        .bundles
        .iter()
        .map(|s| s.parse())
        .collect::<anyhow::Result<_>>()?;
    let resolved = resolve_selected(
        std::slice::from_ref(client),
        &roots,
        target,
        false,
        &ResolveOptions::default(),
    )
    .await?;
    let mut index = client.index().await?;
    let par = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(par)?;
    let staged = tempfile::tempdir_in(par)?;
    let root = staged.path();
    std::fs::create_dir_all(root.join("v2/artifacts"))?;
    let mut versions = BTreeMap::new();
    for mut b in resolved.bundles {
        let mut art = b.prebuilt()?.clone();
        let dl = client
            .download(&b.manifest.id, &b.manifest.trust_tier, &art, false)
            .await?;
        b.check_identity(&dl.bytes)?;
        let fname = format!("{}.hyabundle", hex::encode(digest(&art.sha256)?));
        let apath = format!("v2/artifacts/{fname}");
        std::fs::write(root.join(&apath), dl.bytes)?;
        art.filename = fname;
        art.download_url = apath.clone();
        art.sigstore_bundle_url = dl
            .sigstore
            .map(|s| -> anyhow::Result<String> {
                let p = format!("{apath}.sigstore.json");
                std::fs::write(root.join(&p), s)?;
                Ok(p)
            })
            .transpose()?;
        versions.insert(
            b.manifest.id.clone(),
            (b.version.version.clone(), art.target.clone()),
        );
        b.version.artifacts = vec![art];
        b.manifest.versions = vec![b.version];
        atomic_json(
            &root.join(format!("v2/bundles/{}.json", b.manifest.id)),
            &b.manifest,
        )?;
    }
    for (spec, req) in prof.bundles.iter_mut().zip(roots) {
        *spec = format!("{}@{}", req.id, versions[&req.id].0);
    }
    index.profiles = vec![prof.name.clone()];
    index.bundles.retain_mut(|e| {
        let Some((v, t)) = versions.get(&e.id) else {
            return false;
        };
        e.latest_version.clone_from(v);
        e.supported_targets = vec![t.clone()];
        true
    });
    atomic_json(&root.join("v2/index.json"), &index)?;
    atomic_json(&root.join(format!("v2/profiles/{}.json", prof.name)), &prof)?;
    let mut disc = default_discovery("mirror".into());
    if let Some(adv) = client.advisories(false).await? {
        disc.advisories_url = Some("v2/advisories.json".into());
        disc.catalog_advisories = client.catalog_advisories(source);
        std::fs::write(root.join("v2/advisories.json"), &adv.bytes)?;
        if let Some(s) = &adv.signature {
            std::fs::write(root.join("v2/advisories.json.sigstore.json"), s)?;
        }
    }
    atomic_json(&root.join(".well-known/hya-registry-v2.json"), &disc)?;
    std::fs::rename(root, out).with_context(|| format!("publish mirror to {}", out.display()))
}
pub(crate) mod install;
pub(crate) mod source_build;

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    #[test]
    fn registry_v3_selection_security_freshness_and_prereqs() {
        let mut target = ArtifactTarget::current().unwrap();
        target.allow_v3 = true;
        let v2 = RegistryArtifact {
            target: target.target.clone(),
            abi_major: Some(2),
            native_v3: Default::default(),
            abi_digest: Some("0".repeat(64)),
            filename: "v2.hyabundle".into(),
            download_url: "v2.hyabundle".into(),
            sha256: "0".repeat(64),
            size_bytes: 1,
            sigstore_bundle_url: None,
        };
        let v3 = RegistryArtifact {
            abi_major: Some(3),
            abi_digest: None,
            filename: "v3.hyabundle".into(),
            ..v2.clone()
        };
        let mut man = RegistryBundleManifest {
            schema_version: 2,
            id: "acme/native".into(),
            publisher: "acme".into(),
            trust_tier: "local".into(),
            versions: vec![RegistryBundleVersion {
                version: "1.0.0".into(),
                hya_version_req: None,
                requires: Vec::new(),
                runtime_kind: "native".into(),
                artifacts: vec![v2, v3],
                source: None,
                extra: Map::new(),
            }],
            extra: Map::new(),
        };
        assert_eq!(select(&man, None, &target).unwrap().1.abi_major, Some(3));
        man.versions[0].artifacts.reverse();
        assert_eq!(select(&man, None, &target).unwrap().1.abi_major, Some(3));
        target.allow_v3 = false;
        assert!(select(&man, None, &target).is_err());
        target.allow_v3 = true;
        let mut newer = man.versions[0].clone();
        newer.version = "2.0.0".into();
        newer.artifacts.truncate(1);
        newer.artifacts[0].native_v3.required_interfaces = vec![crate::bundle::NativeV3Interface {
            interface_id: u32::MAX,
            min_revision: 1,
        }];
        man.versions.push(newer);
        assert_eq!(select(&man, None, &target).unwrap().0.version, "1.0.0");
        assert!(decode::<RegistryIndex>(&Url::parse("file:///registry/index.json").unwrap(), br#"{"schema_version":2,"generated_at":"","profiles":[],"bundles":[],"extra":true}"#).is_ok());
        let now = DateTime::parse_from_rfc3339("2026-11-30T01:00:00Z")
            .unwrap()
            .to_utc();
        assert!(
            check_freshness(
                DateTime::parse_from_rfc3339("2026-10-31T00:59:59Z").unwrap(),
                now,
                TimeDelta::days(30)
            )
            .is_err()
        );
        assert!(
            check_freshness(
                DateTime::parse_from_rfc3339("2026-11-30T02:10:00+01:00").unwrap(),
                now,
                TimeDelta::days(30)
            )
            .is_ok()
        );
        let c = RegistryClient::new(RegistryEntry {
            name: "community".into(),
            url: "https://registry.example.com".into(),
        })
        .unwrap();
        assert!(c.url("http://127.0.0.1:8080/x").is_err() && c.url("file:///etc/passwd").is_err());
        let inst = BTreeMap::from([("acme/dep".into(), Version::new(1, 0, 0))]);
        check_prereqs(
            "acme/app",
            "1.1.0",
            &["acme/dep@1.0.0".into()],
            Some(&inst),
            &[],
        )
        .unwrap();
        assert!(
            check_prereqs("acme/app", "1.1.0", &["acme/new".into()], Some(&inst), &[]).is_err()
        );
    }

    #[test]
    fn official_catalog_and_v2_registry_keep_separate_advisory_state() {
        let cfg = RegistryConfig::default();
        let catalog = cfg.clients(Some(OFFICIAL_CATALOG)).unwrap().remove(0);
        let v2 = cfg.clients(Some(OFFICIAL_REGISTRY_URL)).unwrap().remove(0);
        assert!(catalog.is_official() && v2.is_official());
        // Their advisory feeds are signed apart, so neither may roll the other back.
        assert_ne!(catalog.cache_dir().unwrap(), v2.cache_dir().unwrap());
        // A catalog configured as the official entry, as HYA_REGISTRY_URL does, at
        // any URL spelling. Its label stays the configured name, so it selects it.
        for url in [
            OFFICIAL_CATALOG,
            "https://raw.githubusercontent.com/chrono-foundry/hya/refs/heads/main/bundle/registry.json",
        ] {
            let cfg = RegistryConfig {
                official_disabled: false,
                registries: vec![RegistryEntry {
                    name: "official".into(),
                    url: url.into(),
                }],
            };
            let configured = cfg.clients(None).unwrap().remove(0);
            assert!(configured.is_official());
            assert_eq!(configured.name(), "official");
            assert_eq!(cfg.clients(Some(configured.name())).unwrap().len(), 1);
            assert_eq!(
                configured.cache_dir().unwrap(),
                catalog.cache_dir().unwrap()
            );
        }
    }

    #[test]
    fn no_registry_name_shares_the_official_catalog_state() {
        let cfg = RegistryConfig {
            official_disabled: false,
            registries: vec![RegistryEntry {
                name: "official-catalog".into(),
                url: "https://example.org/v2".into(),
            }],
        };
        let user = cfg.clients(Some("official-catalog")).unwrap().remove(0);
        let catalog = cfg.clients(Some(OFFICIAL_CATALOG)).unwrap().remove(0);
        assert!(!user.is_official() && catalog.is_official());
        let key = catalog.cache_dir().unwrap();
        assert!(segment(key.file_name().unwrap().to_str().unwrap()).is_err());
        assert_ne!(user.cache_dir().unwrap(), key);
    }

    #[tokio::test]
    async fn concurrent_resolve_selected_preserves_topological_order_and_pins() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let write_man = |name: &str, versions: serde_json::Value| {
            let p = root.join(format!("v2/bundles/acme/{name}.json"));
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(
                p,
                serde_json::to_vec(&serde_json::json!({
                    "schema_version": 2,
                    "id": format!("acme/{name}"),
                    "publisher": "acme",
                    "trust_tier": "local",
                    "versions": versions,
                }))
                .unwrap(),
            )
            .unwrap();
        };
        let ver = |v: &str, reqs: &[&str]| {
            serde_json::json!({
                "version": v,
                "requires": reqs,
                "runtime_kind": "static",
                "artifacts": [{
                    "target": "any",
                    "filename": "pkg.hyabundle",
                    "download_url": "v2/artifacts/pkg.hyabundle",
                    "sha256": "0".repeat(64),
                    "size_bytes": 1,
                }]
            })
        };
        write_man(
            "d",
            serde_json::json!([ver("1.0.0", &[]), ver("2.0.0", &[])]),
        );
        write_man("b", serde_json::json!([ver("1.0.0", &["acme/d"])]));
        write_man("c", serde_json::json!([ver("1.0.0", &["acme/d@1.0.0"])]));
        write_man(
            "a",
            serde_json::json!([ver("1.0.0", &["acme/b", "acme/c"])]),
        );
        write_man("cyc1", serde_json::json!([ver("1.0.0", &["acme/cyc2"])]));
        write_man("cyc2", serde_json::json!([ver("1.0.0", &["acme/cyc1"])]));

        let url = Url::from_directory_path(root).unwrap();
        let client = RegistryClient::new(RegistryEntry {
            name: "local".into(),
            url: url.into(),
        })
        .unwrap();
        let target = ArtifactTarget::current().unwrap();
        let roots: Vec<BundleSpec> = vec!["acme/a".parse().unwrap()];
        let resolved = resolve_selected(
            std::slice::from_ref(&client),
            &roots,
            &target,
            false,
            &ResolveOptions::default(),
        )
        .await
        .unwrap();
        let summary: Vec<(&str, &str)> = resolved
            .bundles
            .iter()
            .map(|b| (b.manifest.id.as_str(), b.version.version.as_str()))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("acme/d", "1.0.0"),
                ("acme/b", "1.0.0"),
                ("acme/c", "1.0.0"),
                ("acme/a", "1.0.0"),
            ]
        );
        let cyc_roots: Vec<BundleSpec> = vec!["acme/cyc1".parse().unwrap()];
        let err = resolve_selected(
            &[client],
            &cyc_roots,
            &target,
            false,
            &ResolveOptions::default(),
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("cyclic registry dependency"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn artifact_cache_hit_corruption_recovery_and_no_cache_flag() {
        const CHILD: &str = "HYA_TEST_ARTIFACT_CACHE_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let temp = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "bundle_tooling::registry::tests::artifact_cache_hit_corruption_recovery_and_no_cache_flag",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .env_remove("HYA_HOME")
                .env_remove("HYA_REGISTRY_NO_CACHE")
                .env("XDG_CACHE_HOME", temp.path().join("cache"))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        use std::sync::atomic::{AtomicUsize, Ordering};
        let payload = b"cached-hyabundle-fixture-bytes".to_vec();
        let sha_hex = hex::encode(Sha256::digest(&payload));
        let hits = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new().fallback({
            let payload = payload.clone();
            let hits = Arc::clone(&hits);
            move |uri: axum::http::Uri| {
                let payload = payload.clone();
                let hits = Arc::clone(&hits);
                async move {
                    if uri.path() == "/v2/artifacts/demo.hyabundle" {
                        hits.fetch_add(1, Ordering::Relaxed);
                        (axum::http::StatusCode::OK, payload)
                    } else {
                        (axum::http::StatusCode::NOT_FOUND, Vec::new())
                    }
                }
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = RegistryClient::new(RegistryEntry {
            name: "test-cache".into(),
            url: format!("http://{addr}"),
        })
        .unwrap();
        let art = RegistryArtifact {
            abi_major: None,
            native_v3: Default::default(),
            target: "any".into(),
            abi_digest: None,
            filename: "demo.hyabundle".into(),
            download_url: "v2/artifacts/demo.hyabundle".into(),
            sha256: sha_hex.clone(),
            size_bytes: payload.len() as u64,
            sigstore_bundle_url: None,
        };

        // 1. Cold download populates cache (1 HTTP hit).
        let first = client
            .download("acme/demo", "local", &art, false)
            .await
            .unwrap();
        assert_eq!(first.bytes, payload);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        // 2. Warm download serves from verified cache (still 1 HTTP hit).
        let second = client
            .download("acme/demo", "local", &art, false)
            .await
            .unwrap();
        assert_eq!(second.bytes, payload);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        // 3. Corrupt cached file is detected via SHA-256 mismatch, discarded, and re-fetched (2 HTTP hits).
        let cache_file = artifact_cache_dir()
            .unwrap()
            .join(format!("{sha_hex}.hyabundle"));
        let mut corrupt = payload.clone();
        corrupt[0] ^= 0xff;
        std::fs::write(&cache_file, &corrupt).unwrap();
        let third = client
            .download("acme/demo", "local", &art, false)
            .await
            .unwrap();
        assert_eq!(third.bytes, payload);
        assert_eq!(hits.load(Ordering::Relaxed), 2);
        assert_eq!(std::fs::read(&cache_file).unwrap(), payload);

        // 4. HYA_REGISTRY_NO_CACHE=1 bypasses cache (3 HTTP hits).
        unsafe {
            std::env::set_var("HYA_REGISTRY_NO_CACHE", "1");
        }
        let fourth = client
            .download("acme/demo", "local", &art, false)
            .await
            .unwrap();
        assert_eq!(fourth.bytes, payload);
        assert_eq!(hits.load(Ordering::Relaxed), 3);

        // 5. file:// registry never uses artifact cache.
        unsafe {
            std::env::remove_var("HYA_REGISTRY_NO_CACHE");
        }
        let file_dir = tempfile::tempdir().unwrap();
        let file_payload = b"file-registry-only-payload".to_vec();
        let file_sha = hex::encode(Sha256::digest(&file_payload));
        let art_path = file_dir.path().join("v2/artifacts/local.hyabundle");
        std::fs::create_dir_all(art_path.parent().unwrap()).unwrap();
        std::fs::write(&art_path, &file_payload).unwrap();
        let file_client = RegistryClient::new(RegistryEntry {
            name: "file-mirror".into(),
            url: Url::from_directory_path(file_dir.path()).unwrap().into(),
        })
        .unwrap();
        let file_art = RegistryArtifact {
            download_url: "v2/artifacts/local.hyabundle".into(),
            sha256: file_sha.clone(),
            size_bytes: file_payload.len() as u64,
            ..art
        };
        let downloaded = file_client
            .download("acme/local", "local", &file_art, false)
            .await
            .unwrap();
        assert_eq!(downloaded.bytes, file_payload);
        assert!(
            !artifact_cache_dir()
                .unwrap()
                .join(format!("{file_sha}.hyabundle"))
                .exists()
        );

        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn stage_native_replacement_allows_native_to_js_upgrade() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();

        let src_dir = root.join("src-js-provider");
        std::fs::create_dir_all(src_dir.join("dist")).unwrap();
        std::fs::write(
            src_dir.join("bundle.yaml"),
            br#"kind: Bundle
schema_version: 2
identity:
  id: acme/provider-demo
  version: "0.3.0"
  publisher: acme
runtime:
  kind: js
  mode: process
  entry: dist/main.mjs
  command: [bun, run, '${BUNDLE_ROOT}/dist/main.mjs']
  capabilities: [providers]
"#,
        )
        .unwrap();
        std::fs::write(src_dir.join("dist/main.mjs"), b"export {};\n").unwrap();

        let archive_path = root.join("v2/artifacts/acme--provider-demo-any.hyabundle");
        std::fs::create_dir_all(archive_path.parent().unwrap()).unwrap();
        let archive_bytes = crate::bundle_tooling::write_public_package(
            &crate::bundle::BundleSource::read_directory(&src_dir).unwrap(),
        )
        .unwrap();
        std::fs::write(&archive_path, &archive_bytes).unwrap();
        let archive_sha = hex::encode(Sha256::digest(&archive_bytes));

        std::fs::create_dir_all(root.join(".well-known")).unwrap();
        std::fs::write(
            root.join(".well-known/hya-registry-v2.json"),
            serde_json::to_vec(&serde_json::json!({
                "protocol_version": 2,
                "name": "local-test",
                "index_url": "v2/index.json",
                "bundle_url_template": "v2/bundles/{publisher}/{name}.json"
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::create_dir_all(root.join("v2/bundles/acme")).unwrap();
        std::fs::write(
            root.join("v2/index.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema_version": 2,
                "profiles": [],
                "bundles": [{
                    "id": "acme/provider-demo",
                    "summary": "Demo provider",
                    "runtime_kind": "js",
                    "trust_tier": "local",
                    "capabilities": ["providers"],
                    "latest_version": "0.3.0",
                    "tags": [],
                    "supported_targets": ["any"]
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            root.join("v2/bundles/acme/provider-demo.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema_version": 2,
                "id": "acme/provider-demo",
                "publisher": "acme",
                "trust_tier": "local",
                "versions": [
                    {
                        "version": "0.2.0",
                        "requires": [],
                        "runtime_kind": "native",
                        "artifacts": [{
                            "abi_major": 2,
                            "target": crate::version::TARGET,
                            "filename": "old.hyabundle",
                            "download_url": "v2/artifacts/old.hyabundle",
                            "sha256": "0000000000000000000000000000000000000000000000000000000000000000",
                            "size_bytes": 1
                        }]
                    },
                    {
                        "version": "0.3.0",
                        "requires": [],
                        "runtime_kind": "js",
                        "artifacts": [{
                            "target": "any",
                            "filename": "acme--provider-demo-any.hyabundle",
                            "download_url": "v2/artifacts/acme--provider-demo-any.hyabundle",
                            "sha256": archive_sha,
                            "size_bytes": archive_bytes.len()
                        }]
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();

        let client = RegistryClient::new(RegistryEntry {
            name: "local-test".into(),
            url: Url::from_directory_path(root).unwrap().into(),
        })
        .unwrap();
        let installed = install::ReplacementSource {
            bundle_id: "acme/provider-demo",
            version: "0.2.0",
            publisher: "acme",
            prepared_bytes: &[],
            trust_tier: TrustTier::Local,
        };
        let target = ArtifactTarget::current().unwrap();
        let opts = source_build::BuildOptions {
            target: &target,
            rustc: crate::version::RUSTC,
            yes: true,
            auto_toolchain: false,
            abi_sdk_override: None,
        };
        let staged_archive = root.join("staged.hyabundle");
        let (candidate, _) =
            install::stage_native_replacement(&[client], installed, &opts, false, &staged_archive)
                .await
                .unwrap();
        assert!(staged_archive.is_file());
        let decoded = crate::bundle::PreparedCatalog::decode(
            &candidate.prepared_bytes,
            &candidate.prepared_digest,
        )
        .unwrap();
        assert_eq!(decoded.bundles()[0].identity().id, "acme/provider-demo");
        assert_eq!(decoded.bundles()[0].identity().version, "0.3.0");
        let rt = decoded.bundles()[0].runtime().unwrap();
        assert_eq!(rt.kind, PreparedRuntimeKind::Js);
        assert_eq!(
            rt.capabilities,
            vec![crate::bundle::PreparedNativeCapability::Providers]
        );
    }
}
