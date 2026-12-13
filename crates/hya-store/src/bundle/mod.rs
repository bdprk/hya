//! Prepared installable-bundle catalog model, archive verification, and runtime decoding.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use hya_native_v3_wire::domain::{AgentName, Message, ToolSchema};
use serde::{Deserialize, Serialize};
use sevenz_rust2::{
    ArchiveReader, ArchiveReaderOptions, EncoderMethod, Error as ArchiveError, Password,
};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub mod prepare;
pub use hya_native_v3_wire::domain::bundle::*;

macro_rules! bail_manifest {
    ($src:expr, $($arg:tt)*) => { return Err(crate::bundle::invalid_manifest($src, format!($($arg)*))) };
}
pub(crate) use bail_manifest;

macro_rules! ensure_manifest {
    ($cond:expr, $src:expr, $($arg:tt)*) => {
        if !$cond { bail_manifest!($src, $($arg)*); }
    };
}
pub(crate) use ensure_manifest;

macro_rules! err_pair_ctors {
    ($($fn:ident => $var:ident { $f1:ident, $f2:ident };)*) => {
        $(pub(crate) fn $fn(a: &str, b: impl Into<String>) -> Self {
            Self::$var { $f1: a.into(), $f2: b.into() }
        })*
    };
}

macro_rules! slice_accessors {
    ($($name:ident -> $ty:ty => $field:ident;)*) => {
        $(pub fn $name(&self) -> &[$ty] { &self.$field })*
    };
}
macro_rules! bundle_lookup {
    ($($name:ident -> $ty:ty => $vec:ident . $field:ident;)*) => {
        $(pub fn $name(&self, id: &str) -> &[$ty] {
            self.$vec.iter().find(|r| r.bundle_id == id).map_or(&[], |r| &r.$field)
        })*
    };
}

#[doc(hidden)]
pub mod validation {
    pub use super::{
        PREPARED_FORMAT_VERSION, RESERVED_OVERRIDE_TOOLS, digest_bytes, is_bundle_identity,
        is_strictly_sorted, native_v3_hooks, normalize_js_entry, normalize_source_path,
        resource_order, set_bundle_digest, validate_apis, validate_cli, validate_hook_local_id,
        validate_identity, validate_override_target, validate_overrides, validate_permission_modes,
        validate_process, validate_relations, validate_resource_views, validate_schemas,
        validate_tui,
    };
}

pub(crate) type Res<T> = Result<T, BundleError>;
const SEMANTIC_IDENTITY_DOMAIN_V1: &[u8] = b"hya.bundle-catalog.semantic-identity/v1";
pub(crate) const ALL_KINDS: [ExportKind; 6] = [
    ExportKind::Tool,
    ExportKind::Skill,
    ExportKind::Command,
    ExportKind::Mcp,
    ExportKind::Hook,
    ExportKind::Extension,
];
const PUBLIC_MAGIC: &[u8; 6] = &[0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c];
pub const PUBLIC_PACKAGE_MAX_BYTES: usize = 128 * 1024 * 1024;
pub const PREPARED_ARCHIVE_ENTRY: &str = ".hya-prepared.json";
const MAX_ENTRY_BYTES: usize = 64 * 1024 * 1024;
const MAX_EXPANDED_BYTES: usize = 256 * 1024 * 1024;
const MAX_EXPANSION_RATIO: u128 = 1_000;
const V3_META_ID: &str = ".hya-native-v3";
const V3_META_PATH: &str = ".hya-native-v3.json";
pub const PREPARED_FORMAT_VERSION: u32 = 5;
pub const RESERVED_OVERRIDE_TOOLS: [&str; 2] = ["todo", "rewrite"];
pub const RESERVED_LONG_FLAGS: &[&str] = &[
    "help", "version", "config", "profile", "trust", "model", "effort", "yolo", "bare", "bundles",
    "pure", "db",
];
pub const RESERVED_SHORT_FLAGS: &[char] = &['h', 'V', 'm'];
pub const BUILTIN_BUNDLES_ENV: &str = "HYA_BUILTIN_BUNDLES";
pub const BUILTIN_BUNDLE_PRESETS: &[(&str, &[&str])] = &[
    (
        "static",
        &["hya/core-agents", "hya/core-skills", "hya/core-commands"],
    ),
    (
        "presets",
        &["hya/core-agents", "hya/core-skills", "hya/core-commands"],
    ),
    (
        "tui",
        &[
            "hya/basic-tui-components",
            "hya/core-agents",
            "hya/core-skills",
            "hya/core-commands",
        ],
    ),
    (
        "providers",
        &[
            "hya/provider-anthropic",
            "hya/provider-google",
            "hya/provider-openai",
            "hya/provider-grok",
        ],
    ),
];
const TUI_PERMS: &[&str] = &[
    "fs.read",
    "tui.panel",
    "tui.render",
    "tui.status_item",
    "tui.session.read",
    "tui.transcript.read",
    "tui.transcript.embed",
    "tui.workspace.read",
    "workspace.git.read",
    "tui.action",
    "tui.sessions.read",
    "tui.interactions.read",
    "tui.projects.read",
    "tui.todos.read",
    "tui.status.read",
    "tui.keys",
    "tui.session.control",
    "tui.project.control",
    "tui.bundle_api",
    "tui.extension_state.read",
];
const HOOK_EVENTS: &[&str] = &[
    "event",
    "tool.execute.before",
    "tool.execute.after",
    "tool.visibility",
    "command.execute.before",
    "experimental.text.complete",
    "message.user.before",
    "chat.params",
    "permission.ask",
    "permission.approve",
    "interaction.requested",
    "interaction.resolved",
    "compaction.before",
    "compaction.after",
    "session.start",
    "session.end",
    "session.idle",
    "session.error",
    "session.restore",
    "session.close.before",
    "turn.admit",
    "turn.stop",
    "run.headless",
    "runtime.restored",
    "model.fallback",
    "provider.select_account",
    "provider.attempt",
];

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum BundleError {
    #[error("bundle source I/O failed at `{path}`: {detail}")]
    Io { path: String, detail: String },
    #[error("bundle source `{source_name}` contains duplicate path `{path}`")]
    DuplicateSourcePath { source_name: String, path: String },
    #[error("bundle source `{source_name}` contains invalid path `{path}`")]
    InvalidSourcePath { source_name: String, path: String },
    #[error("bundle source `{source_name}` has no supported manifest")]
    UnsupportedSource { source_name: String },
    #[error("invalid bundle manifest in `{source_name}`: {detail}")]
    InvalidManifest { source_name: String, detail: String },
    #[error("`{key}` was removed from the bundle manifest in `{source_name}`: {guidance}")]
    RemovedManifestKey {
        source_name: String,
        key: String,
        guidance: String,
    },
    #[error("invalid bundle namespace `{namespace}` in `{source_name}`: {guidance}")]
    InvalidNamespace {
        source_name: String,
        namespace: String,
        guidance: String,
    },
    #[error(
        "bundle `{bundle_id}` cannot override reserved tool `{tool}` (`todo` and `rewrite` are reserved)"
    )]
    ReservedToolOverride { bundle_id: String, tool: String },
    #[error("bundle `{bundle_id}` has invalid overrides `{target}`: {detail}")]
    InvalidOverride {
        bundle_id: String,
        target: String,
        detail: String,
    },
    #[error(
        "unsupported bundle kind `{found}` in `{source_name}`; the bundle format changed: use `kind: Bundle` with `agents: []` instead of `agent:`"
    )]
    WrongKind { source_name: String, found: String },
    #[error("bundle `{bundle_id}` references missing source path `{path}`")]
    MissingReference { bundle_id: String, path: String },
    #[error("bundle `{bundle_id}` contains unsupported executable feature `{feature}`")]
    UnsupportedBundleFeature { bundle_id: String, feature: String },
    #[error("duplicate bundle id `{bundle_id}`")]
    DuplicateBundleId { bundle_id: String },
    #[error("duplicate stable agent id `{stable_id}`")]
    DuplicateStableAgentId { stable_id: String },
    #[error("UNKNOWN_AGENT_ID: `{agent_id}`")]
    UnknownAgentId { agent_id: String },
    #[error("AGENT_SPAWN_NOT_ALLOWED: `{caller}` cannot spawn `{agent_id}`")]
    AgentSpawnNotAllowed { caller: String, agent_id: String },
    #[error(
        "bundle `{bundle_id}` references `{reference}`, which is outside its `{plane}` tool plane"
    )]
    ResourceNotInPlane {
        bundle_id: String,
        reference: String,
        plane: String,
    },
    #[error(
        "bundle `{bundle_id}` declares agent `{agent_id}`, which is a reserved built-in agent id"
    )]
    BuiltinAgentIdShadowed { bundle_id: String, agent_id: String },
    #[error(
        "agent `{agent_id}` in bundle `{bundle_id}` references unknown spawn target `{reference}`"
    )]
    UnknownAgentReference {
        bundle_id: String,
        agent_id: String,
        reference: String,
    },
    #[error("namespace collision for `{name}` in bundle `{bundle_id}`")]
    NamespaceCollision { bundle_id: String, name: String },
    #[error("alias collision for `{name}` in bundle `{bundle_id}`")]
    AliasCollision { bundle_id: String, name: String },
    #[error("unknown {kind} resource `{reference}` from bundle `{bundle_id}`")]
    UnknownResourceReference {
        bundle_id: String,
        kind: String,
        reference: String,
    },
    #[error("bundle `{bundle_id}` has invalid identity `{value}`")]
    InvalidIdentity { bundle_id: String, value: String },
    #[error("prepared catalog encoding failed: {detail}")]
    PreparedEncode { detail: String },
    #[error("unsupported prepared bundle format {found}; please reinstall the bundle")]
    UnsupportedPreparedFormat { found: u32 },
    #[error("prepared catalog decoding failed: {detail}")]
    PreparedDecode { detail: String },
    #[error("prepared catalog digest mismatch: expected `{expected}`, got `{actual}`")]
    PreparedDigestMismatch { expected: String, actual: String },
    #[error("prepared bundle `{bundle_id}` digest does not cover its canonical content")]
    PreparedBundleDigestMismatch { bundle_id: String },
    #[error("prepared bundle `{bundle_id}` content digest mismatch at `{source_path}`")]
    PreparedContentDigestMismatch {
        bundle_id: String,
        source_path: String,
    },
    #[error("prepared catalog is not canonically ordered")]
    NonCanonicalPreparedCatalog,
    #[error("invalid bundle package format")]
    InvalidPackageFormat,
    #[error("PACKAGE_CORRUPT")]
    CorruptPackage,
    #[error("PACKAGE_UNSAFE")]
    UnsafePackage,
    #[error("PACKAGE_LIMIT_EXCEEDED: {limit}")]
    PackageLimitExceeded { limit: &'static str },
    #[error(
        "bundles `{first}` and `{second}` both declare `default_agent`; enable only one of them"
    )]
    DuplicateDefaultAgent { first: String, second: String },
    #[error("invalid built-in bundle selection `{spec}`: {detail}")]
    InvalidBuiltinSelection { spec: String, detail: String },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TrustTier {
    Official,
    Verified,
    Local,
}
impl TrustTier {
    pub const fn allows_full_tool_plane(self) -> bool {
        matches!(self, Self::Official)
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatParamsScope {
    #[default]
    ParamsOnly,
    LastMessage,
    FullHistory,
}
#[derive(Clone, Debug)]
pub struct SourceFile {
    path: String,
    bytes: Vec<u8>,
}
#[derive(Clone, Debug)]
pub struct BundleSource {
    name: String,
    files: Vec<SourceFile>,
}
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum NativeV3Encoding {
    Protobuf,
    Protojson,
}
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NativeV3Interface {
    pub interface_id: u32,
    pub min_revision: u32,
}
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct NativeV3Metadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoding: Option<NativeV3Encoding>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub required_interfaces: Vec<NativeV3Interface>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub optional_interfaces: Vec<NativeV3Interface>,
}
#[derive(Debug, Error)]
pub struct MissingNativeV3Interface {
    pub requirement: NativeV3Interface,
    pub interface_name: Option<String>,
    pub available_revision: Option<u32>,
}
impl std::fmt::Display for MissingNativeV3Interface {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let NativeV3Interface {
            interface_id: id,
            min_revision: min,
        } = self.requirement;
        match (&self.interface_name, self.available_revision) {
            (Some(n), Some(a)) => write!(
                f,
                "ABI v3 requires interface {n} revision {min} (ID {id}, host revision: {a})"
            ),
            _ => write!(
                f,
                "ABI v3 requires interface ID {id} revision {min} (unknown to this host)"
            ),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedBundleIndex {
    pub bundle_id: String,
    pub version: String,
    pub digest: String,
    pub agent_ids: Vec<AgentName>,
}
#[derive(Clone, Debug)]
pub struct PreparedCatalog {
    pub trust_tier: TrustTier,
    pub(crate) bundle: Arc<Bundle>,
    pub(crate) index: Vec<PreparedBundleIndex>,
    pub(crate) schemas: Vec<PreparedBundleSchemas>,
    pub(crate) process_extensions: Vec<PreparedBundleProcess>,
    pub(crate) apis: Vec<PreparedBundleApis>,
    pub(crate) permission_modes: Vec<PreparedBundlePermissionModes>,
    pub(crate) bytes: Vec<u8>,
    pub(crate) digest: String,
}
#[derive(Clone)]
pub struct BundleCatalogEntry {
    bundle: Arc<Bundle>,
    verified: Option<(String, TrustTier)>,
}
#[derive(Debug, Default)]
pub struct BundleCatalog {
    bundles: Vec<Arc<Bundle>>,
    verified: BTreeMap<String, (String, TrustTier)>,
    official: BTreeSet<String>,
    full_tool_plane: BTreeSet<String>,
    agents: BTreeMap<String, (usize, usize)>,
    resources: BTreeMap<(ExportKind, String), (usize, usize)>,
    local_resources: BTreeMap<(String, ExportKind, String), String>,
    semantic_identity_v1: Option<Vec<u8>>,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinBundleProfile {
    #[default]
    Full,
    Bare,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BuiltinBundleSelection {
    pub profile: BuiltinBundleProfile,
    pub enable: Vec<String>,
    pub disable: Vec<String>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PackageFormat {
    PublicV1,
}

impl BundleError {
    pub fn io(p: impl Into<String>, e: impl std::fmt::Display) -> Self {
        Self::Io {
            path: p.into(),
            detail: e.to_string(),
        }
    }
    err_pair_ctors! {
        dup_path => DuplicateSourcePath { source_name, path };
        bad_path => InvalidSourcePath { source_name, path };
        missing => MissingReference { bundle_id, path };
        feat => UnsupportedBundleFeature { bundle_id, feature };
        ns => NamespaceCollision { bundle_id, name };
        alias => AliasCollision { bundle_id, name };
        content => PreparedContentDigestMismatch { bundle_id, source_path };
    }
    pub(crate) fn unk(bid: &str, k: &str, r: impl Into<String>) -> Self {
        Self::UnknownResourceReference {
            bundle_id: bid.into(),
            kind: k.into(),
            reference: r.into(),
        }
    }
    pub(crate) fn enc(e: impl std::fmt::Display) -> Self {
        Self::PreparedEncode {
            detail: e.to_string(),
        }
    }
}

impl ChatParamsScope {
    pub fn messages(self, m: &[Message]) -> Option<&[Message]> {
        match self {
            Self::ParamsOnly => None,
            Self::LastMessage => Some(m.last().map_or(&[], std::slice::from_ref)),
            Self::FullHistory => Some(m),
        }
    }
    pub fn tools(self, t: &[ToolSchema]) -> Option<&[ToolSchema]> {
        (self == Self::FullHistory).then_some(t)
    }
    pub fn replace_messages(self, m: &mut Vec<Message>, rep: Vec<Message>) {
        match self {
            Self::ParamsOnly => {}
            Self::LastMessage => {
                let s = m.len().saturating_sub(1);
                m.splice(s.., rep);
            }
            Self::FullHistory => *m = rep,
        }
    }
}

impl SourceFile {
    pub fn new(p: impl Into<String>, b: impl Into<Vec<u8>>) -> Self {
        Self {
            path: p.into(),
            bytes: b.into(),
        }
    }
    pub fn path(&self) -> &str {
        &self.path
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn into_parts(self) -> (String, Vec<u8>) {
        (self.path, self.bytes)
    }
}

impl BundleSource {
    pub fn new(n: impl Into<String>, files: Vec<SourceFile>) -> Self {
        Self {
            name: n.into(),
            files,
        }
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn files(&self) -> &[SourceFile] {
        &self.files
    }
    pub fn read_directory(root: impl AsRef<Path>) -> Res<Self> {
        let (root, rs) = (root.as_ref(), root.as_ref().display().to_string());
        fn walk(rs: &str, dir: &Path, out: &mut Vec<PathBuf>) -> Res<()> {
            for e in
                std::fs::read_dir(dir).map_err(|e| BundleError::io(dir.display().to_string(), e))?
            {
                let p = e
                    .map_err(|e| BundleError::io(dir.display().to_string(), e))?
                    .path();
                let m = std::fs::symlink_metadata(&p)
                    .map_err(|e| BundleError::io(p.display().to_string(), e))?;
                if m.file_type().is_symlink() {
                    return Err(BundleError::bad_path(rs, p.display().to_string()));
                }
                if m.is_dir() {
                    if p.file_name().is_some_and(|name| name == "node_modules") {
                        continue;
                    }
                    walk(rs, &p, out)?;
                } else if m.is_file() {
                    out.push(p);
                }
            }
            Ok(())
        }
        let mut paths = Vec::new();
        walk(&rs, root, &mut paths)?;
        let mut files = Vec::with_capacity(paths.len());
        for p in paths {
            let ps = p.display().to_string();
            let rel = p.strip_prefix(root).map_err(|e| BundleError::io(&ps, e))?;
            let logical = rel
                .iter()
                .map(|c| c.to_str())
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| BundleError::bad_path(&rs, rel.display().to_string()))?
                .join("/");
            files.push(SourceFile::new(
                logical,
                std::fs::read(&p).map_err(|e| BundleError::io(&ps, e))?,
            ));
        }
        Ok(Self::new(rs, files))
    }
    pub fn with_file(mut self, p: impl Into<String>, b: impl Into<Vec<u8>>) -> Self {
        let p = p.into();
        self.files.retain(|f| f.path != p);
        self.files.push(SourceFile::new(p, b));
        self
    }
    pub fn into_parts(self) -> (String, Vec<SourceFile>) {
        (self.name, self.files)
    }
}

impl NativeV3Metadata {
    pub fn is_empty(&self) -> bool {
        self.encoding.is_none()
            && self.required_interfaces.is_empty()
            && self.optional_interfaces.is_empty()
    }
    pub fn validate(&self) -> Result<(), &'static str> {
        let mut seen = BTreeSet::new();
        for r in self
            .required_interfaces
            .iter()
            .chain(&self.optional_interfaces)
        {
            if r.interface_id == 0 || r.min_revision == 0 {
                return Err("interface IDs and minimum revisions must be positive");
            }
            if !seen.insert(r.interface_id) {
                return Err("an interface may only be declared once");
            }
        }
        Ok(())
    }
    pub fn check_host(&self, revs: &[(&str, u32, u32)]) -> Result<(), MissingNativeV3Interface> {
        for &req in &self.required_interfaces {
            let adv = revs.iter().find(|(_, id, _)| *id == req.interface_id);
            if adv.is_none_or(|(_, _, rev)| *rev < req.min_revision) {
                return Err(MissingNativeV3Interface {
                    requirement: req,
                    available_revision: adv.map(|(_, _, r)| *r),
                    interface_name: adv.map(|(n, _, _)| (*n).to_owned()),
                });
            }
        }
        Ok(())
    }
}

impl PreparedCatalog {
    pub fn set_verified_trust(&mut self, tier: TrustTier) {
        self.trust_tier = tier
    }
    pub fn bundles(&self) -> &[Bundle] {
        std::slice::from_ref(self.bundle.as_ref())
    }
    slice_accessors! {
        index -> PreparedBundleIndex => index;
        schemas -> PreparedBundleSchemas => schemas;
        process_extensions -> PreparedBundleProcess => process_extensions;
        apis -> PreparedBundleApis => apis;
        permission_modes -> PreparedBundlePermissionModes => permission_modes;
        bytes -> u8 => bytes;
    }
    bundle_lookup! {
        bundle_schemas -> PreparedSchema => schemas.schemas;
        bundle_apis -> PreparedApi => apis.apis;
        bundle_permission_modes -> PreparedPermissionMode => permission_modes.modes;
    }
    pub fn bundle_process(&self, id: &str) -> Option<&PreparedProcessExtension> {
        self.process_extensions
            .iter()
            .find(|r| r.bundle_id == id)
            .map(|r| &r.process)
    }
    pub fn discard_bytes(&mut self) {
        self.bytes = Vec::new()
    }
    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn with_native_artifact(&self, art: PreparedNativeArtifact) -> Res<Self> {
        let mut b = self.bundle.as_ref().clone();
        b.runtime
            .as_mut()
            .ok_or(BundleError::NonCanonicalPreparedCatalog)?
            .native_artifact = Some(art);
        set_bundle_digest(&mut b)?;
        let bytes = serde_json::to_vec(&b).map_err(BundleError::enc)?;
        decode_prepared_catalog_owned(bytes)
    }
    pub fn decode(bytes: &[u8], expected_digest: &str) -> Res<Self> {
        decode_prepared_catalog(bytes, expected_digest)
    }
    pub fn from_verified_manifest_bundle(
        bundle: Bundle,
        prepared_digest: String,
        trust_tier: TrustTier,
    ) -> Res<Self> {
        if bundle.format_version != PREPARED_FORMAT_VERSION {
            return Err(BundleError::UnsupportedPreparedFormat {
                found: bundle.format_version,
            });
        }
        let mut doc = catalog_from_bundle(bundle, Vec::new(), prepared_digest);
        doc.trust_tier = trust_tier;
        Ok(doc)
    }
    #[must_use]
    pub fn without_native_library_payload(mut self) -> Self {
        // The indexes describe the manifest. Only the serialized catalog and
        // the library resource hold the binary.
        self.bytes = Vec::new();
        strip_native_library_payload(Arc::make_mut(&mut self.bundle));
        self
    }
}

impl BundleCatalogEntry {
    pub fn restrict_trust(mut self, cur: &Self) -> Self {
        if let Some((_, t)) = &mut self.verified
            && *t == TrustTier::Official
            && cur
                .verified
                .as_ref()
                .is_none_or(|(_, ct)| *ct != TrustTier::Official)
        {
            *t = TrustTier::Local;
        }
        self
    }
    pub fn bundle(&self) -> &Bundle {
        &self.bundle
    }
}

impl BundleCatalog {
    pub fn from_prepared(bundles: &[Bundle]) -> Res<Self> {
        Self::from_shared(bundles.iter().cloned().map(Arc::new).collect())
    }
    pub fn from_verified_catalogs(catalogs: &[&PreparedCatalog]) -> Res<Self> {
        Self::from_entries(catalogs.iter().map(|c| BundleCatalogEntry {
            bundle: Arc::clone(&c.bundle),
            verified: Some((c.digest.clone(), c.trust_tier)),
        }))
    }
    pub fn entries(&self) -> impl Iterator<Item = BundleCatalogEntry> + '_ {
        self.bundles.iter().map(|b| BundleCatalogEntry {
            bundle: Arc::clone(b),
            verified: self.verified.get(&b.identity().id).cloned(),
        })
    }
    pub fn is_official(&self, id: &str) -> bool {
        self.official.contains(id)
    }
    pub fn grants_full_tool_plane(&self, id: &str) -> bool {
        self.full_tool_plane.contains(id)
    }
    pub fn semantic_identity_v1(&self) -> Option<&[u8]> {
        self.semantic_identity_v1.as_deref()
    }
    pub fn bundles(&self) -> &[Arc<Bundle>] {
        &self.bundles
    }
    pub fn resolve_agent(&self, r: &str) -> Option<&PreparedAgent> {
        self.resolve_agent_entry(r).map(|(_, a)| a)
    }
    pub fn resolve_agent_entry(&self, r: &str) -> Option<(&str, &PreparedAgent)> {
        let &(bi, ai) = self.agents.get(r)?;
        let b = self.bundles.get(bi)?;
        Some((b.identity().id.as_str(), b.agents().get(ai)?))
    }
    pub fn bundle_resources(&self, id: &str, k: ExportKind) -> Option<&[PreparedResource]> {
        self.bundles
            .iter()
            .find(|b| b.identity().id == id)
            .map(|b| b.resources(k))
    }
    pub fn resolve_resource(&self, id: &str, k: ExportKind, r: &str) -> Res<&PreparedResource> {
        self.resolve_resource_entry(id, k, r).map(|(_, res)| res)
    }
    pub fn resolve_resource_entry(
        &self,
        id: &str,
        k: ExportKind,
        r: &str,
    ) -> Res<(&str, &PreparedResource)> {
        let err = || BundleError::unk(id, k.as_str(), r);
        let q = if r.starts_with("bundle:") {
            r
        } else {
            self.local_resources
                .get(&(id.into(), k, r.into()))
                .ok_or_else(err)?
        };
        let &(bi, ri) = self.resources.get(&(k, q.into())).ok_or_else(err)?;
        let o = self.bundles.get(bi).ok_or_else(err)?;
        Ok((
            o.identity().id.as_str(),
            o.resources(k).get(ri).ok_or_else(err)?,
        ))
    }
    fn from_shared(bundles: Vec<Arc<Bundle>>) -> Res<Self> {
        let (mut c, mut bids, mut aids, mut def_b) = (
            Self {
                bundles,
                ..Default::default()
            },
            BTreeSet::new(),
            BTreeSet::new(),
            None::<&str>,
        );
        for (bi, b) in c.bundles.iter().enumerate() {
            let bid = b.identity().id.as_str();
            if !bids.insert(bid) {
                return Err(BundleError::DuplicateBundleId {
                    bundle_id: bid.into(),
                });
            }
            if b.default_agent().is_some() {
                if let Some(first) = def_b {
                    return Err(BundleError::DuplicateDefaultAgent {
                        first: first.into(),
                        second: bid.into(),
                    });
                }
                def_b = Some(bid);
            }
            for (ai, a) in b.agents().iter().enumerate() {
                if !aids.insert(a.id.as_str()) {
                    return Err(BundleError::DuplicateStableAgentId {
                        stable_id: a.id.as_str().into(),
                    });
                }
                for r in [a.id.as_str().into(), format!("bundle:{bid}/agent/{}", a.id)] {
                    if c.agents.insert(r.clone(), (bi, ai)).is_some() {
                        return Err(BundleError::ns(bid, r));
                    }
                }
            }
            for k in ALL_KINDS {
                for (ri, r) in b.resources(k).iter().enumerate() {
                    if c.resources
                        .insert((k, r.stable_id.clone()), (bi, ri))
                        .is_some()
                    {
                        return Err(BundleError::ns(bid, &r.stable_id));
                    }
                    for n in std::iter::once(&r.local_id).chain(&r.aliases) {
                        if c.local_resources
                            .insert((bid.into(), k, n.clone()), r.stable_id.clone())
                            .is_some()
                        {
                            return Err(BundleError::alias(bid, n));
                        }
                    }
                }
            }
            for h in b.hooks() {
                validate_hook_local_id(bid, &h.local_id)?;
            }
        }
        Ok(c)
    }
    pub fn from_entries(entries: impl IntoIterator<Item = BundleCatalogEntry>) -> Res<Self> {
        let entries: Vec<_> = entries.into_iter().collect();
        let mut c = Self::from_shared(entries.iter().map(|e| Arc::clone(&e.bundle)).collect())?;
        let put_u64 = |buf: &mut Vec<u8>, n: usize| -> Res<()> {
            buf.extend_from_slice(
                &u64::try_from(n)
                    .map_err(|_| BundleError::enc("semantic identity length exceeds u64"))?
                    .to_be_bytes(),
            );
            Ok(())
        };
        let put_b = |buf: &mut Vec<u8>, v: &[u8]| -> Res<()> {
            put_u64(buf, v.len())?;
            buf.extend_from_slice(v);
            Ok(())
        };
        let mut recs = Vec::new();
        for e in &entries {
            let Some((dig, tier)) = &e.verified else {
                continue;
            };
            let (b, id) = (e.bundle(), &e.bundle().identity().id);
            c.verified.insert(id.clone(), (dig.clone(), *tier));
            if *tier == TrustTier::Official {
                c.official.insert(id.clone());
            }
            if grants_full_tool_plane_for_tier(b, *tier) {
                c.full_tool_plane.insert(id.clone());
            }
            let mut rec = Vec::new();
            put_b(&mut rec, dig.as_bytes())?;
            put_u64(&mut rec, 1)?;
            for s in [
                b.kind().as_str(),
                id,
                &b.identity().version,
                &b.identity().publisher,
                b.digest(),
            ] {
                put_b(&mut rec, s.as_bytes())?;
            }
            rec.push(u8::from(*tier == TrustTier::Official));
            recs.push(rec);
        }
        if recs.len() == entries.len() {
            recs.sort_unstable();
            let mut out = Vec::new();
            put_b(&mut out, SEMANTIC_IDENTITY_DOMAIN_V1)?;
            put_u64(&mut out, recs.len())?;
            for r in &recs {
                put_b(&mut out, r)?;
            }
            c.semantic_identity_v1 = Some(out);
        }
        Ok(c)
    }
}

impl BuiltinBundleSelection {
    pub fn full() -> Self {
        Self {
            profile: BuiltinBundleProfile::Full,
            ..Default::default()
        }
    }
    pub fn bare() -> Self {
        Self {
            profile: BuiltinBundleProfile::Bare,
            ..Default::default()
        }
    }
    pub fn is_enabled(&self, id: &str) -> bool {
        !self.disable.iter().any(|e| e == id)
            && (self.profile == BuiltinBundleProfile::Full || self.enable.iter().any(|e| e == id))
    }
    pub fn is_bare(&self) -> bool {
        self.profile == BuiltinBundleProfile::Bare && self.enable.is_empty()
    }
    pub fn parse_spec(spec: &str) -> Res<Self> {
        let help = || {
            format!(
                "valid profiles: bare, full; presets: {}; or a bundle ID",
                BUILTIN_BUNDLE_PRESETS
                    .iter()
                    .map(|(n, _)| *n)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let inv = |detail: String| BundleError::InvalidBuiltinSelection {
            spec: spec.into(),
            detail,
        };
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return Err(inv(format!("specification cannot be empty ({})", help())));
        }
        let mut sel = Self::bare();
        for (i, raw) in trimmed.split(',').enumerate() {
            let tok = raw.trim();
            if tok.is_empty() {
                return Err(inv("empty entry in comma-separated bundle list".into()));
            }
            if matches!(tok, "bare" | "full") {
                if i != 0 {
                    return Err(inv(format!("`{tok}` profile must be the first token")));
                }
                sel.profile = if tok == "full" {
                    BuiltinBundleProfile::Full
                } else {
                    BuiltinBundleProfile::Bare
                };
                continue;
            }
            let (neg, target) = tok
                .strip_prefix('-')
                .map_or((false, tok), |r| (true, r.trim()));
            if target.is_empty() {
                return Err(inv(format!(
                    "expected a bundle or preset name after `-` ({})",
                    help()
                )));
            }
            if neg && matches!(target, "bare" | "full") {
                return Err(inv(format!(
                    "cannot negate profile `{target}`; pass `bare` or `full` directly"
                )));
            }
            let ids: Vec<String> =
                if let Some((_, ms)) = BUILTIN_BUNDLE_PRESETS.iter().find(|(a, _)| *a == target) {
                    ms.iter().map(|s| (*s).into()).collect()
                } else {
                    let id = if target.contains('/') {
                        target.into()
                    } else {
                        format!("hya/{target}")
                    };
                    if !is_bundle_identity(&id) {
                        return Err(inv(format!("unknown bundle or preset `{tok}`; {}", help())));
                    }
                    vec![id]
                };
            for id in ids {
                if neg {
                    if !sel.disable.contains(&id) {
                        sel.disable.push(id);
                    }
                } else {
                    sel.disable.retain(|e| e != &id);
                    if sel.profile == BuiltinBundleProfile::Bare && !sel.enable.contains(&id) {
                        sel.enable.push(id);
                    }
                }
            }
        }
        Ok(sel)
    }
}

pub(crate) fn invalid_manifest(src: &str, detail: impl Into<String>) -> BundleError {
    BundleError::InvalidManifest {
        source_name: src.into(),
        detail: detail.into(),
    }
}
pub(crate) fn check_all(src: &str, checks: &[(bool, &str)]) -> Res<()> {
    for &(ok, msg) in checks {
        if !ok {
            return Err(invalid_manifest(src, msg));
        }
    }
    Ok(())
}
pub fn all_resources(b: &Bundle) -> impl Iterator<Item = &PreparedResource> {
    ALL_KINDS.into_iter().flat_map(|k| b.resources(k))
}
pub fn grants_full_tool_plane_for_tier(b: &Bundle, t: TrustTier) -> bool {
    b.tool_plane() == BundleToolPlane::Full && t.allows_full_tool_plane()
}
pub fn without_binary_payloads(b: &Bundle) -> Bundle {
    let mut b = b.clone();
    for rs in [
        &mut b.tools,
        &mut b.skills,
        &mut b.commands,
        &mut b.mcp,
        &mut b.hooks,
        &mut b.extensions,
    ] {
        rs.iter_mut().for_each(|r| r.binary_base64 = None);
    }
    b
}
pub fn without_native_library_payload(b: &Bundle) -> Bundle {
    let mut b = b.clone();
    strip_native_library_payload(&mut b);
    b
}

fn strip_native_library_payload(b: &mut Bundle) {
    if let Some(lib) = b
        .runtime
        .as_ref()
        .filter(|r| r.kind == PreparedRuntimeKind::Native)
        .and_then(|r| r.library.as_deref())
    {
        b.extensions
            .iter_mut()
            .filter(|r| r.source_path == lib)
            .for_each(|r| r.binary_base64 = None);
    }
}
pub fn default_native_cache_dir() -> PathBuf {
    crate::version::paths::data_dir()
        .unwrap_or_else(|| PathBuf::from(".local/share/hya"))
        .join("bundles/native")
}
pub fn native_library_path_in(dir: &Path, sha: &str) -> Option<PathBuf> {
    (sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit())).then(|| {
        dir.join(format!(
            "{}.{}",
            sha.to_ascii_lowercase(),
            std::env::consts::DLL_EXTENSION
        ))
    })
}
pub fn default_native_library_path(sha: &str) -> Option<PathBuf> {
    native_library_path_in(&default_native_cache_dir(), sha)
}
pub fn native_library_identity(b: &Bundle) -> Option<(&str, &str)> {
    let rt = b
        .runtime()
        .filter(|r| r.kind == PreparedRuntimeKind::Native)?;
    let lib = rt.library.as_deref()?;
    let sha = rt
        .native_artifact
        .as_ref()
        .map(|a| a.library_sha256.as_str())
        .or_else(|| {
            b.extensions()
                .iter()
                .find(|r| r.source_path == lib)
                .map(|r| r.digest.as_str())
        })?;
    Some((lib, sha))
}
pub fn require_native_abi(bid: &str, major: Option<u32>) -> Res<()> {
    match major {
        Some(3) => Ok(()),
        Some(m @ (1 | 2)) => bail_manifest!(
            bid,
            "native ABI {m} is retired; run `hya bundle upgrade --all -y` or port the bundle using docs/developers/native-abi.md"
        ),
        Some(m) => bail_manifest!(bid, "unsupported runtime.abi_version {m}; expected 3"),
        None => bail_manifest!(
            bid,
            "native runtime requires explicit runtime.abi_version: 3; see docs/developers/native-abi.md"
        ),
    }
}
pub(crate) fn is_native_v3_metadata(r: &PreparedResource) -> bool {
    r.local_id == V3_META_ID
}
#[doc(hidden)]
pub fn prepare_native_v3_metadata(bid: &str, meta: &NativeV3Metadata) -> Res<PreparedResource> {
    let content = serde_json::to_string(meta).map_err(BundleError::enc)?;
    Ok(PreparedResource {
        local_id: V3_META_ID.into(),
        stable_id: format!("bundle:{bid}/extension/{V3_META_ID}"),
        source_path: V3_META_PATH.into(),
        digest: digest_bytes(content.as_bytes()),
        content,
        binary_base64: None,
        aliases: vec![],
        overrides: None,
    })
}
pub fn native_v3_metadata(b: &Bundle) -> Res<Option<NativeV3Metadata>> {
    let Some(r) = b.extensions().iter().find(|r| is_native_v3_metadata(r)) else {
        return Ok(None);
    };
    let nv3 = b
        .runtime()
        .is_some_and(|rt| rt.kind == PreparedRuntimeKind::Native && rt.abi_version == Some(3));
    if r.source_path != V3_META_PATH || r.binary_base64.is_some() || !r.aliases.is_empty() || !nv3 {
        return Err(BundleError::NonCanonicalPreparedCatalog);
    }
    let meta: NativeV3Metadata =
        serde_json::from_slice(r.content.as_bytes()).map_err(|e| BundleError::PreparedDecode {
            detail: e.to_string(),
        })?;
    meta.validate()
        .map_err(|d| BundleError::PreparedDecode { detail: d.into() })?;
    Ok(Some(meta))
}
pub fn missing_prerequisites<'a>(
    bundles: &[&'a Bundle],
    present: &BTreeSet<&str>,
) -> Vec<(&'a str, &'a str)> {
    let prov: BTreeSet<_> = bundles
        .iter()
        .flat_map(|b| [Some(b.identity().id.as_str()), b.overrides()])
        .flatten()
        .collect();
    bundles
        .iter()
        .flat_map(|b| {
            b.requires()
                .iter()
                .filter(|r| !present.contains(r.as_str()) && !prov.contains(r.as_str()))
                .map(|r| (b.identity().id.as_str(), r.as_str()))
        })
        .collect()
}
#[must_use]
pub fn is_reserved_long_flag(l: &str) -> bool {
    RESERVED_LONG_FLAGS.contains(&l)
}
#[must_use]
pub fn is_reserved_short_flag(s: char) -> bool {
    RESERVED_SHORT_FLAGS.contains(&s)
}
pub fn detect_package_format(bytes: &[u8]) -> Res<PackageFormat> {
    if bytes.starts_with(PUBLIC_MAGIC) {
        Ok(PackageFormat::PublicV1)
    } else {
        Err(BundleError::InvalidPackageFormat)
    }
}
#[must_use]
pub fn closure_paths(p: &PreparedCatalog, manifest: &str) -> BTreeSet<String> {
    let mut paths = BTreeSet::from([manifest.to_string()]);
    for b in p.bundles() {
        paths.extend(b.agents().iter().filter_map(|a| a.prompt_source.clone()));
        paths.extend(
            all_resources(b)
                .filter(|r| !is_native_v3_metadata(r))
                .map(|r| r.source_path.clone()),
        );
    }
    paths
}
pub fn inspect_public_package(b: &[u8]) -> Res<PreparedCatalog> {
    read_public_package(b).map(|(p, _)| p)
}
pub fn inspect_public_package_prepared_only(b: &[u8]) -> Res<PreparedCatalog> {
    read_public_package_inner(b, false).map(|(p, _)| p)
}
pub fn read_public_package(b: &[u8]) -> Res<(PreparedCatalog, Vec<SourceFile>)> {
    read_public_package_inner(b, true)
}
pub fn is_safe_rel_path(path: &str, max_len: usize, max_segs: usize) -> bool {
    let b = path.as_bytes();
    if b.is_empty()
        || b.len() > max_len
        || b[0] == b'/'
        || (b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':')
        || b.iter().any(|&c| c == b'\\' || c == 0)
    {
        return false;
    }
    let mut segs = path.split('/');
    segs.clone().count() <= max_segs && segs.all(|s| !s.is_empty() && s != "." && s != "..")
}
#[must_use]
pub fn resource_order(l: &PreparedResource, r: &PreparedResource) -> std::cmp::Ordering {
    l.local_id.cmp(&r.local_id)
}
pub fn set_bundle_digest(b: &mut Bundle) -> Res<()> {
    b.digest = prepared_bundle_digest(b)?;
    Ok(())
}
#[must_use]
pub fn digest_bytes(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
pub fn is_strictly_sorted<'a>(vals: impl Iterator<Item = &'a str>) -> bool {
    let mut prev = None;
    for v in vals {
        if prev.is_some_and(|p| p >= v) {
            return false;
        }
        prev = Some(v);
    }
    true
}
pub fn normalize_source_path(src: &str, path: &str) -> Res<String> {
    let err = || BundleError::bad_path(src, path);
    if path.is_empty() || path.starts_with('/') || path.contains('\\') {
        return Err(err());
    }
    let mut out = Vec::new();
    for seg in path.split('/') {
        match seg {
            "" | "." => {}
            ".." => return Err(err()),
            v => out.push(v),
        }
    }
    if out.is_empty() {
        Err(err())
    } else {
        Ok(out.join("/"))
    }
}
pub fn validate_identity(id: &str, ver: &str) -> Res<()> {
    if !(id.contains('/')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.')))
    {
        return Err(BundleError::InvalidIdentity {
            bundle_id: id.into(),
            value: id.into(),
        });
    }
    if ver.trim().is_empty() {
        return Err(BundleError::InvalidIdentity {
            bundle_id: id.into(),
            value: ver.into(),
        });
    }
    Ok(())
}
#[must_use]
pub fn is_bundle_identity(id: &str) -> bool {
    let seg = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    id.split_once('/').is_some_and(|(p, n)| seg(p) && seg(n))
}
pub fn validate_override_target(bid: &str, target: &str) -> Res<()> {
    let err = |d: &str| BundleError::InvalidOverride {
        bundle_id: bid.into(),
        target: target.into(),
        detail: d.into(),
    };
    if !target.contains('/') {
        return Err(err("target must have `<publisher>/<name>` identity form"));
    }
    if !is_bundle_identity(target) {
        return Err(err(
            "target must be `<publisher>/<name>` using ASCII alphanumeric, `-`, `_`, or `.`",
        ));
    }
    if target == bid {
        return Err(err("a bundle cannot override itself"));
    }
    Ok(())
}
pub fn validate_overrides(bid: &str, ov: Option<&str>, tools: &[PreparedResource]) -> Res<()> {
    if let Some(t) = ov {
        validate_override_target(bid, t)?;
    }
    for t in tools {
        if let Some(target) = t.overrides.as_deref() {
            validate_override_target(bid, target)?;
        }
        if t.overrides.is_some() || ov.is_some() {
            for c in
                std::iter::once(t.local_id.as_str()).chain(t.aliases.iter().map(String::as_str))
            {
                if RESERVED_OVERRIDE_TOOLS.contains(&c) {
                    return Err(BundleError::ReservedToolOverride {
                        bundle_id: bid.into(),
                        tool: c.into(),
                    });
                }
            }
        }
    }
    Ok(())
}
pub fn validate_relations(
    bid: &str,
    reqs: &[String],
    def_a: Option<&AgentName>,
    agents: &[PreparedAgent],
) -> Res<()> {
    if let Some(r) = reqs
        .iter()
        .find(|r| !is_bundle_identity(r) || r.as_str() == bid)
    {
        bail_manifest!(
            bid,
            "requires entry `{r}` must be the `<publisher>/<name>` id of another bundle"
        );
    }
    validate_default_agent(bid, def_a, agents)?;
    for a in agents {
        if a.can_spawn.iter().any(|t| t.as_str() == SPAWN_ANY_AGENT) && a.can_spawn.len() > 1 {
            bail_manifest!(
                bid,
                "agent `{}`: can_spawn `*` cannot be combined with agent ids",
                a.id
            );
        }
    }
    Ok(())
}

fn validate_default_agent(
    bid: &str,
    def_a: Option<&AgentName>,
    agents: &[PreparedAgent],
) -> Res<()> {
    if let Some(n) = def_a
        && !agents
            .iter()
            .any(|a| a.id == *n && a.role == AgentRole::Main && !a.private)
    {
        bail_manifest!(
            bid,
            "default_agent `{n}` must name a non-private `role: main` Agent of this bundle"
        );
    }
    Ok(())
}

/// Whether a name can be used as a configuration profile's filename stem.
#[must_use]
pub fn valid_profile_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && !name.contains("..")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

fn validate_bundle_profile(
    bid: &str,
    p: &PreparedBundleProfile,
    agents: &[PreparedAgent],
) -> Res<()> {
    if p.name == "default" || !valid_profile_name(&p.name) {
        bail_manifest!(bid, "invalid bundle profile name {:?}", p.name);
    }
    validate_default_agent(bid, p.default_agent.as_ref(), agents)?;
    fn toml_value(v: &serde_json::Value) -> bool {
        match v {
            serde_json::Value::Null => false,
            serde_json::Value::Number(n) => n.is_i64() || n.is_f64(),
            serde_json::Value::Array(a) => a.iter().all(toml_value),
            serde_json::Value::Object(o) => o.values().all(toml_value),
            _ => true,
        }
    }
    if !p.config.values().all(toml_value) {
        bail_manifest!(bid, "profile.config must contain TOML-compatible values");
    }
    Ok(())
}

fn validate_services(bid: &str, runtime: Option<&PreparedRuntime>) -> Res<()> {
    if !runtime.is_some_and(|r| {
        r.kind == PreparedRuntimeKind::Native
            && r.capabilities.contains(&PreparedNativeCapability::Services)
    }) {
        bail_manifest!(
            bid,
            "services requires a native runtime with the services capability"
        );
    }
    Ok(())
}

pub fn validate_tui(tui: &PreparedTuiExtension, exts: &[PreparedResource]) -> Result<(), String> {
    if tui.api_version != 2 {
        return Err("tui.api_version must be 2".into());
    }
    let parts: Vec<_> = tui.sdk.split('.').collect();
    if !(2..=3).contains(&parts.len())
        || parts[0] != "2"
        || parts.iter().any(|p| {
            p.is_empty()
                || !p.bytes().all(|b| b.is_ascii_digit())
                || (p.len() > 1 && p.starts_with('0'))
        })
    {
        return Err("tui.sdk must be major.minor[.patch] with major 2".into());
    }
    if !(normalize_source_path("tui", &tui.entry).as_deref() == Ok(tui.entry.as_str())
        && !tui.entry.contains(':')
        && [".ts", ".js", ".mjs"]
            .iter()
            .any(|s| tui.entry.ends_with(s))
        && exts
            .iter()
            .any(|r| r.source_path == tui.entry && r.binary_base64.is_none()))
    {
        return Err("tui.entry must name a canonical TS/JS extension resource".into());
    }
    let mut seen = BTreeSet::new();
    for p in &tui.permissions {
        if p.len() > 64 || !TUI_PERMS.contains(&p.as_str()) || !seen.insert(p) {
            return Err(format!(
                "tui.permissions: unknown or duplicate permission `{p}`"
            ));
        }
    }
    Ok(())
}
pub fn validate_resource_views(
    bid: &str,
    a: &PreparedAgent,
    tools: &[PreparedResource],
    skills: &[PreparedResource],
) -> Res<()> {
    let occ: BTreeSet<_> = tools
        .iter()
        .chain(skills)
        .flat_map(|r| {
            std::iter::once(r.local_id.as_str()).chain(r.aliases.iter().map(String::as_str))
        })
        .collect();
    if let Some(al) = a
        .resource_view
        .aliases
        .keys()
        .find(|al| occ.contains(al.as_str()))
    {
        return Err(BundleError::alias(bid, al));
    }
    Ok(())
}
pub fn validate_schemas(
    bid: &str,
    schemas: &[PreparedSchema],
    tools: &[PreparedResource],
) -> Res<Vec<PreparedSchema>> {
    let (tids, mut seen) = (
        tools
            .iter()
            .map(|t| t.local_id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::new(),
    );
    for s in schemas {
        let tok = s.scheme.len() >= 2
            && !s.scheme.contains("__")
            && s.scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
        ensure_manifest!(
            !["artifact", "skill", "local"].contains(&s.scheme.as_str()),
            bid,
            "schemas: scheme `{}` is reserved for internal handles and cannot be declared",
            s.scheme
        );
        ensure_manifest!(
            tok,
            bid,
            "schemas: scheme `{}` must be a `[a-zA-Z0-9_-]` token of at least two characters without `__`",
            s.scheme
        );
        ensure_manifest!(
            seen.insert(s.scheme.as_str()),
            bid,
            "schemas: scheme `{}` is declared more than once",
            s.scheme
        );
        ensure_manifest!(
            tids.contains(s.tool.as_str()),
            bid,
            "schemas: scheme `{}` references tool `{}` which the bundle does not declare",
            s.scheme,
            s.tool
        );
    }
    let mut out = schemas.to_vec();
    out.sort_unstable_by(|a, b| a.scheme.cmp(&b.scheme));
    Ok(out)
}
pub fn validate_apis(
    bid: &str,
    apis: &[PreparedApi],
    proc: Option<&PreparedProcessExtension>,
    exts: &[PreparedResource],
) -> Res<Vec<PreparedApi>> {
    if apis.is_empty() {
        return Ok(Vec::new());
    }
    ensure_manifest!(
        proc.is_some(),
        bid,
        "apis: a bundle may declare API endpoints only with an explicit `runtime` (`mode: process`) that serves them"
    );
    ensure_manifest!(
        apis.len() <= 64,
        bid,
        "apis: at most 64 endpoints may be declared"
    );
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(apis.len());
    let mut tpls: Vec<(&PreparedApi, ApiPathTemplate)> = Vec::with_capacity(apis.len());
    for a in apis {
        ensure_manifest!(
            is_valid_id(&a.id, 64),
            bid,
            "apis: `{}`: id must be a `[A-Za-z0-9._-]` token of at most 64 bytes starting with a letter or digit",
            a.id
        );
        ensure_manifest!(
            seen.insert(a.id.as_str()),
            bid,
            "apis: `{}`: id is declared more than once",
            a.id
        );
        ensure_manifest!(
            a.description.len() <= 1024 && !a.description.chars().any(char::is_control),
            bid,
            "apis: `{}`: description must be at most 1024 bytes without control characters",
            a.id
        );
        let tpl = ApiPathTemplate::parse(&a.path).map_err(|r| {
            invalid_manifest(bid, format!("apis: path `{}` of `{}` {r}", a.path, a.id))
        })?;
        if let Some((o, _)) = tpls
            .iter()
            .find(|(o, ot)| o.method == a.method && o.scope == a.scope && ot.overlaps(&tpl))
        {
            bail_manifest!(
                bid,
                "apis: `{}` ({} {} {}) overlaps `{}` ({} {} {})",
                a.id,
                a.method,
                a.scope,
                a.path,
                o.id,
                o.method,
                o.scope,
                o.path
            );
        }
        let mut copy = a.clone();
        for (field, slot) in [
            ("request_schema", &mut copy.request_schema),
            ("response_schema", &mut copy.response_schema),
        ] {
            let Some(p) = slot.as_deref() else { continue };
            let norm = normalize_source_path(bid, p).map_err(|_| {
                invalid_manifest(
                    bid,
                    format!("apis: {field} `{p}` of `{}` is not a valid path", a.id),
                )
            })?;
            let res = exts
                .iter()
                .find(|r| r.source_path == norm && r.binary_base64.is_none())
                .ok_or_else(|| {
                    invalid_manifest(
                        bid,
                        format!(
                            "apis: {field} `{p}` of `{}` must name a file under `extensions`",
                            a.id
                        ),
                    )
                })?;
            if !matches!(
                serde_json::from_slice::<serde_json::Value>(res.content.as_bytes()),
                Ok(serde_json::Value::Object(_) | serde_json::Value::Bool(_))
            ) {
                bail_manifest!(
                    bid,
                    "apis: {field} `{p}` of `{}` must be a JSON Schema document",
                    a.id
                );
            }
            *slot = Some(norm);
        }
        tpls.push((a, tpl));
        out.push(copy);
    }
    out.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    Ok(out)
}
pub fn validate_permission_modes(
    bid: &str,
    modes: &[PreparedPermissionMode],
    has_rt: bool,
    hooks: &[PreparedResource],
) -> Res<Vec<PreparedPermissionMode>> {
    if modes.is_empty() {
        return Ok(Vec::new());
    }
    ensure_manifest!(
        has_rt,
        bid,
        "permission_modes: requires an explicit `runtime` (`mode: process` or native ABI v3 with hooks)"
    );
    ensure_manifest!(
        hooks.iter().any(|h| h.local_id == "permission.approve"),
        bid,
        "permission_modes: requires the `permission.approve` hook"
    );
    ensure_manifest!(
        modes.len() <= 16,
        bid,
        "permission_modes: at most 16 modes may be declared"
    );
    let mut seen = BTreeSet::new();
    for m in modes {
        ensure_manifest!(
            is_valid_id(&m.id, 64),
            bid,
            "permission_modes: id `{}` must be a `[A-Za-z0-9._-]` token of at most 64 bytes",
            m.id
        );
        ensure_manifest!(
            !["manual", "yolo"].contains(&m.id.as_str()),
            bid,
            "permission_modes: id `{}` is reserved for a built-in mode",
            m.id
        );
        ensure_manifest!(
            seen.insert(m.id.as_str()),
            bid,
            "permission_modes: id `{}` is declared more than once",
            m.id
        );
        ensure_manifest!(
            !m.title.trim().is_empty()
                && m.title.len() <= 128
                && !m.title.chars().any(char::is_control),
            bid,
            "permission_modes: id `{}` title must be 1..=128 bytes without control characters",
            m.id
        );
        ensure_manifest!(
            m.description.len() <= 1024 && !m.description.chars().any(char::is_control),
            bid,
            "permission_modes: id `{}` description must be <=1024 bytes without control characters",
            m.id
        );
    }
    let mut out = modes.to_vec();
    out.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    Ok(out)
}
pub fn native_v3_hooks(rt: Option<&PreparedRuntime>) -> bool {
    rt.is_some_and(|r| {
        r.kind == PreparedRuntimeKind::Native
            && r.abi_version == Some(3)
            && r.capabilities.contains(&PreparedNativeCapability::Hooks)
    })
}
pub fn validate_process(cmd: &[String], t: Option<u64>) -> Result<(), String> {
    if cmd.is_empty() {
        return Err("extensions.process: command must not be empty".into());
    }
    if let Some(a) = cmd.iter().find(|a| a.trim().is_empty()) {
        return Err(format!(
            "extensions.process: command arguments must not be blank (got {a:?})"
        ));
    }
    if let Some(ms) = t
        && !(1000..=3_600_000).contains(&ms)
    {
        return Err(format!(
            "extensions.process.timeout_ms must be 1000..=3600000 (got {ms})"
        ));
    }
    Ok(())
}
pub fn normalize_js_entry(bid: &str, p: &str) -> Res<String> {
    let norm = normalize_source_path(bid, p)?;
    if ![".ts", ".js", ".mjs", ".cjs"]
        .iter()
        .any(|e| norm.ends_with(e))
    {
        bail_manifest!(
            bid,
            "runtime.entry `{p}` must end with .ts, .js, .mjs, or .cjs"
        );
    }
    Ok(norm)
}
pub fn validate_hook_local_id(bid: &str, id: &str) -> Res<()> {
    if HOOK_EVENTS.contains(&id)
        || id
            .split_once(':')
            .is_some_and(|(b, pt)| b.contains('/') && !pt.is_empty())
    {
        Ok(())
    } else {
        Err(BundleError::feat(bid, format!("hook:{id}")))
    }
}
pub fn validate_cli(
    bid: &str,
    cmds: &[CliCommand],
    apis: &BTreeSet<&str>,
    native: bool,
) -> Res<()> {
    let mut paths: BTreeSet<Vec<&str>> = BTreeSet::new();
    for c in cmds {
        let mut full: Vec<&str> = c.parent.iter().map(String::as_str).collect();
        full.push(&c.name);
        if !paths.insert(full.clone()) {
            bail_manifest!(bid, "duplicate cli command `{}`", full.join(" "));
        }
        validate_cli_cmd(bid, c, apis, native, true)?;
    }
    Ok(())
}
fn is_valid_id(id: &str, max: usize) -> bool {
    id.len() <= max
        && id.bytes().next().is_some_and(|b| b.is_ascii_alphanumeric())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}
fn valid_cli_name(n: &str) -> bool {
    let mut cs = n.chars();
    cs.next().is_some_and(|c| c.is_ascii_lowercase())
        && cs.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        && n.len() <= 64
}
fn validate_cli_cmd(
    bid: &str,
    cmd: &CliCommand,
    apis: &BTreeSet<&str>,
    native: bool,
    top: bool,
) -> Res<()> {
    let lbl = cmd.name.as_str();
    let ok_cmd = |n: &str| valid_cli_name(n) && n != "help";
    let routes = usize::from(cmd.driver.is_some()) + usize::from(cmd.api.is_some());
    let sess = cmd
        .args
        .iter()
        .filter(|a| a.value == CliValue::Session)
        .count();
    ensure_manifest!(
        ok_cmd(lbl),
        bid,
        "cli command `{lbl}`: name must match `[a-z][a-z0-9-]*` and not be `help`"
    );
    ensure_manifest!(
        top || cmd.parent.is_empty(),
        bid,
        "cli command `{lbl}`: `parent` is only valid on top-level `cli:` entries"
    );
    ensure_manifest!(
        cmd.parent.iter().all(|s| ok_cmd(s)),
        bid,
        "cli command `{lbl}`: invalid `parent` segment"
    );
    ensure_manifest!(
        (cmd.subcommands.is_empty() && routes == 1) || (!cmd.subcommands.is_empty() && routes == 0),
        bid,
        "cli command `{lbl}`: invalid `driver`/`api`/`subcommands` combination"
    );
    ensure_manifest!(
        cmd.subcommands.is_empty() || cmd.args.is_empty(),
        bid,
        "cli command `{lbl}`: command with subcommands cannot declare `args`"
    );
    ensure_manifest!(
        cmd.driver.is_none() || native,
        bid,
        "cli command `{lbl}`: driver route requires `runtime.kind: native`"
    );
    ensure_manifest!(
        cmd.api
            .as_deref()
            .is_none_or(|a| native || apis.contains(a)),
        bid,
        "cli command `{lbl}`: routes to undeclared `api`"
    );
    ensure_manifest!(
        cmd.database == CliDatabase::Write || (sess == 0 && cmd.routed_refuse.is_empty()),
        bid,
        "cli command `{lbl}`: `value: session` and `routed_refuse` need `database: true`"
    );
    ensure_manifest!(
        cmd.database == CliDatabase::None || (cmd.api.is_some() && sess <= 1),
        bid,
        "cli command `{lbl}`: `database` needs an `api` route and at most one `value: session`"
    );
    let (mut ids, mut longs, mut shorts) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for a in &cmd.args {
        ensure_manifest!(
            valid_cli_name(&a.id.replace('_', "-")) && ids.insert(a.id.as_str()),
            bid,
            "cli command `{lbl}`: invalid or duplicate argument id `{}`",
            a.id
        );
        for l in a.long.iter().chain(&a.aliases) {
            ensure_manifest!(
                !is_reserved_long_flag(l),
                bid,
                "cli command `{lbl}`: flag `--{l}` is reserved by hya core"
            );
            ensure_manifest!(
                valid_cli_name(l) && longs.insert(l.as_str()),
                bid,
                "cli command `{lbl}`: invalid or duplicate flag `--{l}`"
            );
        }
        if let Some(s) = a.short {
            ensure_manifest!(
                !is_reserved_short_flag(s),
                bid,
                "cli command `{lbl}`: short flag `-{s}` is reserved by hya core"
            );
            ensure_manifest!(
                s.is_ascii_alphanumeric() && shorts.insert(s),
                bid,
                "cli command `{lbl}`: invalid or duplicate short flag `-{s}`"
            );
        }
        ensure_manifest!(
            a.value != CliValue::Flag || (a.default.is_none() && !a.required),
            bid,
            "cli command `{lbl}`: flag `{}` takes no default and is never required",
            a.id
        );
    }
    for a in &cmd.args {
        if let Some(o) = a.conflicts_with.iter().find(|o| !ids.contains(o.as_str())) {
            bail_manifest!(
                bid,
                "cli command `{lbl}`: `{}` conflicts with unknown argument `{o}`",
                a.id
            );
        }
    }
    for r in &cmd.routed_refuse {
        if !(matches!((&r.arg, r.flag), (Some(a), None) if ids.contains(a.as_str()))
            || matches!((&r.arg, r.flag), (None, Some(_))))
            || r.reason.is_empty()
        {
            bail_manifest!(bid, "cli command `{lbl}`: invalid `routed_refuse` entry");
        }
    }
    let mut subs = BTreeSet::new();
    for s in &cmd.subcommands {
        if !subs.insert(s.name.as_str()) {
            bail_manifest!(bid, "cli command `{lbl}` has duplicate subcommands");
        }
        validate_cli_cmd(bid, s, apis, native, false)?;
    }
    Ok(())
}
struct Sha256Writer {
    hasher: Sha256,
    buf: [u8; 4096],
    len: usize,
}
impl Sha256Writer {
    fn new() -> Self {
        Self {
            hasher: Sha256::new(),
            buf: [0u8; 4096],
            len: 0,
        }
    }
    fn finish(mut self) -> String {
        if self.len > 0 {
            self.hasher.update(&self.buf[..self.len]);
        }
        hex::encode(self.hasher.finalize())
    }
}
impl std::io::Write for Sha256Writer {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if data.len() > self.buf.len() - self.len {
            if self.len > 0 {
                self.hasher.update(&self.buf[..self.len]);
                self.len = 0;
            }
            if data.len() >= self.buf.len() {
                self.hasher.update(data);
                return Ok(data.len());
            }
        }
        self.buf[self.len..self.len + data.len()].copy_from_slice(data);
        self.len += data.len();
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        if self.len > 0 {
            self.hasher.update(&self.buf[..self.len]);
            self.len = 0;
        }
        Ok(())
    }
}
struct BundleWithoutDigest<'a>(&'a Bundle);
impl Serialize for BundleWithoutDigest<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;
        let Bundle {
            format_version,
            identity,
            check,
            namespace,
            overrides,
            requires,
            default_agent,
            tool_plane,
            profile,
            services,
            digest: _,
            agents,
            tools,
            skills,
            commands,
            mcp,
            hooks,
            extensions,
            tui,
            schemas,
            process,
            runtime,
            apis,
            permission_modes,
            cli,
        } = self.0;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("format_version", format_version)?;
        map.serialize_entry("identity", identity)?;
        if let Some(v) = check {
            map.serialize_entry("check", v)?;
        }
        if let Some(v) = namespace {
            map.serialize_entry("namespace", v)?;
        }
        if let Some(v) = overrides {
            map.serialize_entry("overrides", v)?;
        }
        if !requires.is_empty() {
            map.serialize_entry("requires", requires)?;
        }
        if let Some(v) = default_agent {
            map.serialize_entry("default_agent", v)?;
        }
        if !tool_plane.is_internal_public() {
            map.serialize_entry("tool_plane", tool_plane)?;
        }
        if let Some(v) = profile {
            map.serialize_entry("profile", v)?;
        }
        if let Some(v) = services {
            map.serialize_entry("services", v)?;
        }
        // `serde_json` uses `preserve_order` (`IndexMap`), where `Map::remove("digest")`
        // performs `swap_remove`, moving the last serialized top-level field (`cli` if
        // non-empty, otherwise `permission_modes`) into `"digest"`'s slot.
        let has_cli = !cli.is_empty();
        if has_cli {
            map.serialize_entry("cli", cli)?;
        } else {
            map.serialize_entry("permission_modes", permission_modes)?;
        }
        map.serialize_entry("agents", agents)?;
        map.serialize_entry("tools", tools)?;
        map.serialize_entry("skills", skills)?;
        if !commands.is_empty() {
            map.serialize_entry("commands", commands)?;
        }
        map.serialize_entry("mcp", mcp)?;
        map.serialize_entry("hooks", hooks)?;
        map.serialize_entry("extensions", extensions)?;
        if let Some(v) = tui {
            map.serialize_entry("tui", v)?;
        }
        map.serialize_entry("schemas", schemas)?;
        map.serialize_entry("process", process)?;
        if let Some(v) = runtime {
            map.serialize_entry("runtime", v)?;
        }
        map.serialize_entry("apis", apis)?;
        if has_cli {
            map.serialize_entry("permission_modes", permission_modes)?;
        }
        map.end()
    }
}
fn prepared_bundle_digest(b: &Bundle) -> Res<String> {
    let mut writer = Sha256Writer::new();
    serde_json::to_writer(&mut writer, &BundleWithoutDigest(b)).map_err(BundleError::enc)?;
    Ok(writer.finish())
}
fn catalog_from_bundle(bundle: Bundle, bytes: Vec<u8>, digest: String) -> PreparedCatalog {
    let id = bundle.identity.id.clone();
    fn one<T>(b: bool, v: T) -> Vec<T> {
        if b { vec![v] } else { vec![] }
    }
    PreparedCatalog {
        trust_tier: TrustTier::Local,
        schemas: one(
            !bundle.schemas.is_empty(),
            PreparedBundleSchemas {
                bundle_id: id.clone(),
                schemas: bundle.schemas.clone(),
            },
        ),
        process_extensions: bundle
            .process
            .clone()
            .map(|process| PreparedBundleProcess {
                bundle_id: id.clone(),
                process,
            })
            .into_iter()
            .collect(),
        apis: one(
            !bundle.apis.is_empty(),
            PreparedBundleApis {
                bundle_id: id.clone(),
                apis: bundle.apis.clone(),
            },
        ),
        permission_modes: one(
            !bundle.permission_modes.is_empty(),
            PreparedBundlePermissionModes {
                bundle_id: id.clone(),
                modes: bundle.permission_modes.clone(),
            },
        ),
        index: vec![PreparedBundleIndex {
            bundle_id: id,
            version: bundle.identity.version.clone(),
            digest: bundle.digest.clone(),
            agent_ids: bundle.agents.iter().map(|a| a.id.clone()).collect(),
        }],
        bundle: Arc::new(bundle),
        bytes,
        digest,
    }
}
fn parse_prepared_bundle(bytes: &[u8]) -> Res<Bundle> {
    match serde_json::from_slice::<Bundle>(bytes) {
        Ok(b) if b.format_version == PREPARED_FORMAT_VERSION => Ok(b),
        Ok(b) => Err(BundleError::UnsupportedPreparedFormat {
            found: b.format_version,
        }),
        Err(err) => {
            #[derive(Deserialize)]
            struct Named {
                id: String,
            }
            #[derive(Deserialize)]
            struct Env {
                format_version: u32,
                #[serde(default)]
                identity: Option<Named>,
                #[serde(default, rename = "channels")]
                removed: Option<serde::de::IgnoredAny>,
            }
            if let Ok(e) = serde_json::from_slice::<Env>(bytes) {
                if e.format_version != PREPARED_FORMAT_VERSION {
                    return Err(BundleError::UnsupportedPreparedFormat {
                        found: e.format_version,
                    });
                }
                if let (Some(_), Some(id)) = (e.removed, e.identity) {
                    return Err(BundleError::RemovedManifestKey { source_name: id.id, key: "channels".into(), guidance: "reinstall the bundle from a source that lists each template as an asset `channels/<id>.yaml` under `assets:`".into() });
                }
            }
            Err(BundleError::PreparedDecode {
                detail: err.to_string(),
            })
        }
    }
}
fn decode_prepared_catalog(bytes: &[u8], expected_digest: &str) -> Res<PreparedCatalog> {
    let actual = digest_bytes(bytes);
    if actual != expected_digest {
        return Err(BundleError::PreparedDigestMismatch {
            expected: expected_digest.into(),
            actual,
        });
    }
    let bundle = parse_prepared_bundle(bytes)?;
    validate_decoded_catalog(bundle, bytes.to_vec(), actual)
}
fn decode_prepared_catalog_owned(bytes: Vec<u8>) -> Res<PreparedCatalog> {
    let actual = digest_bytes(&bytes);
    let bundle = parse_prepared_bundle(&bytes)?;
    validate_decoded_catalog(bundle, bytes, actual)
}
fn validate_decoded_catalog(
    bundle: Bundle,
    bytes: Vec<u8>,
    digest: String,
) -> Res<PreparedCatalog> {
    let doc = catalog_from_bundle(bundle, bytes, digest);
    let (b, id) = (doc.bundle.as_ref(), doc.bundle.identity.id.as_str());
    if !prepared_bundle_is_canonical(b) {
        return Err(BundleError::NonCanonicalPreparedCatalog);
    }
    validate_prepared_content_digests(b)?;
    native_v3_metadata(b)?;
    validate_relations(id, b.requires(), b.default_agent(), b.agents())?;
    if let Some(p) = b.profile() {
        validate_bundle_profile(id, p, b.agents())?;
    }
    if let Some(s) = &b.services {
        validate_services(id, b.runtime())?;
        if s.run_in == PreparedServiceRunIn::All {
            return Err(BundleError::NonCanonicalPreparedCatalog);
        }
    }
    if prepared_bundle_digest(b)? != b.digest {
        return Err(BundleError::PreparedBundleDigestMismatch {
            bundle_id: id.into(),
        });
    }
    validate_prepared_references(b)?;
    let nc = |_| BundleError::NonCanonicalPreparedCatalog;
    if !b.schemas.is_empty()
        && (!is_strictly_sorted(b.schemas.iter().map(|s| s.scheme.as_str()))
            || validate_schemas(id, &b.schemas, &b.tools)? != b.schemas)
    {
        return Err(BundleError::NonCanonicalPreparedCatalog);
    }
    if b.process
        .as_ref()
        .is_some_and(|p| validate_process(&p.command, p.timeout_ms).is_err())
    {
        return Err(BundleError::NonCanonicalPreparedCatalog);
    }
    let bins: Vec<_> = b
        .extensions
        .iter()
        .filter(|r| r.binary_base64.is_some() && !r.stable_id.contains("/library/"))
        .collect();
    if !bins.is_empty() {
        let Some(p) = b
            .process
            .as_ref()
            .filter(|p| p.kind == PreparedProcessKind::Rust)
        else {
            return Err(BundleError::NonCanonicalPreparedCatalog);
        };
        let first = p.command.first().map_or("", String::as_str);
        if !bins.iter().any(|r| {
            first == r.source_path || first == format!("${{BUNDLE_ROOT}}/{}", r.source_path)
        }) {
            return Err(BundleError::NonCanonicalPreparedCatalog);
        }
    }
    if !b.apis.is_empty()
        && (!is_strictly_sorted(b.apis.iter().map(|a| a.id.as_str()))
            || validate_apis(id, &b.apis, b.process.as_ref(), &b.extensions).map_err(nc)? != b.apis)
    {
        return Err(BundleError::NonCanonicalPreparedCatalog);
    }
    if !b.permission_modes.is_empty()
        && (!is_strictly_sorted(b.permission_modes.iter().map(|m| m.id.as_str()))
            || validate_permission_modes(
                id,
                &b.permission_modes,
                b.process.is_some() || native_v3_hooks(b.runtime()),
                &b.hooks,
            )
            .map_err(nc)?
                != b.permission_modes)
    {
        return Err(BundleError::NonCanonicalPreparedCatalog);
    }
    Ok(doc)
}
fn prepared_bundle_is_canonical(b: &Bundle) -> bool {
    let rc = |kind: &str, rs: &[PreparedResource]| {
        let mut names = BTreeSet::new();
        rs.windows(2).all(|p| resource_order(&p[0], &p[1]).is_lt())
            && rs.iter().all(|r| {
                (r.stable_id == format!("bundle:{}/{kind}/{}", b.identity.id, r.local_id)
                    || (kind == "extension"
                        && r.binary_base64.is_some()
                        && r.stable_id
                            == format!("bundle:{}/library/{}", b.identity.id, r.local_id)))
                    && (kind == "tool" || r.overrides.is_none())
                    && is_strictly_sorted(r.aliases.iter().map(String::as_str))
                    && names.insert(r.local_id.as_str())
                    && r.aliases.iter().all(|a| names.insert(a.as_str()))
            })
    };
    validate_identity(&b.identity.id, &b.identity.version).is_ok()
        && b.format_version == PREPARED_FORMAT_VERSION
        && ALL_KINDS
            .into_iter()
            .all(|k| rc(k.as_str(), b.resources(k)))
        && validate_prepared_runtime(b)
        && b.agents.iter().all(|a| {
            is_strictly_sorted(a.can_spawn.iter().map(AgentName::as_str))
                && is_strictly_sorted(a.advertise.iter().map(String::as_str))
                && is_strictly_sorted(a.hook_refs.iter().map(String::as_str))
                && is_strictly_sorted(a.resource_view.allow.iter().map(String::as_str))
                && is_strictly_sorted(a.resource_view.deny.iter().map(String::as_str))
        })
        && b.tui.as_ref().is_none_or(|t| {
            validate_tui(t, &b.extensions).is_ok()
                && is_strictly_sorted(t.permissions.iter().map(String::as_str))
        })
        && is_strictly_sorted(b.agents.iter().map(|a| a.id.as_str()))
        && is_strictly_sorted(b.requires.iter().map(String::as_str))
}
fn validate_prepared_runtime(b: &Bundle) -> bool {
    let Some(rt) = b.runtime() else { return true };
    if let Some(art) = &rt.native_artifact
        && !(rt.kind == PreparedRuntimeKind::Native
            && rt.library.as_ref().is_some_and(|l| {
                b.extensions
                    .iter()
                    .any(|r| r.source_path == *l && r.digest == art.library_sha256)
            }))
    {
        return false;
    }
    let bid = &b.identity.id;
    match rt.kind {
        PreparedRuntimeKind::Static => {
            rt.mode.is_none()
                && rt.entry.is_none()
                && rt.abi_version.is_none()
                && rt.crate_dir.is_none()
                && rt.library.is_none()
                && rt.capabilities.is_empty()
                && b.process.is_none()
        }
        PreparedRuntimeKind::Js => {
            rt.abi_version.is_none()
                && rt.crate_dir.is_none()
                && rt.library.is_none()
                && rt.entry.as_deref().is_none_or(|e| {
                    normalize_js_entry(bid, e).as_deref() == Ok(e)
                        && b.extensions
                            .iter()
                            .any(|r| r.source_path == e && r.binary_base64.is_none())
                })
                && match rt.mode {
                    Some(PreparedJsRuntimeMode::Managed) => {
                        rt.capabilities.is_empty() && rt.entry.is_some() && b.process.is_none()
                    }
                    Some(PreparedJsRuntimeMode::Process) => {
                        (rt.capabilities.is_empty()
                            || rt.capabilities == [PreparedNativeCapability::Providers])
                            && b.process
                                .as_ref()
                                .is_some_and(|p| p.kind == PreparedProcessKind::Bun)
                    }
                    Some(PreparedJsRuntimeMode::Claude) => {
                        rt.capabilities.is_empty()
                            && rt.entry.is_none()
                            && b.process
                                .as_ref()
                                .is_some_and(|p| p.kind == PreparedProcessKind::Claude)
                    }
                    None => false,
                }
        }
        PreparedRuntimeKind::Native => {
            rt.mode.is_none()
                && rt.entry.is_none()
                && b.process.is_none()
                && rt.abi_version == Some(3)
                && rt.capabilities.windows(2).all(|p| p[0] < p[1])
                && rt
                    .crate_dir
                    .as_deref()
                    .is_none_or(|d| normalize_source_path(bid, d).as_deref() == Ok(d))
                && rt.library.as_deref().is_none_or(|l| {
                    normalize_source_path(bid, l).as_deref() == Ok(l)
                        && b.extensions.iter().any(|r| {
                            r.source_path == l
                                && r.binary_base64.is_some()
                                && r.stable_id.contains("/library/")
                        })
                })
        }
    }
}
fn validate_prepared_references(b: &Bundle) -> Res<()> {
    let bid = b.identity.id.as_str();
    validate_overrides(bid, b.overrides(), &b.tools)?;
    let (mut aids, mut arefs, mut rrefs) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for a in &b.agents {
        if !aids.insert(a.id.as_str()) {
            return Err(BundleError::DuplicateStableAgentId {
                stable_id: a.id.as_str().into(),
            });
        }
        for r in [a.id.as_str().into(), format!("bundle:{bid}/agent/{}", a.id)] {
            if !arefs.insert(r.clone()) {
                return Err(BundleError::ns(bid, r));
            }
        }
    }
    for r in all_resources(b) {
        if !rrefs.insert(r.stable_id.as_str()) {
            return Err(BundleError::ns(bid, &r.stable_id));
        }
    }
    for h in &b.hooks {
        validate_hook_local_id(bid, &h.local_id)?;
    }
    let chk = |r: &str| {
        if ["tool", "skill", "mcp"]
            .iter()
            .any(|k| r.starts_with(&format!("harness:{k}/")))
            || rrefs.contains(r)
        {
            Ok(())
        } else {
            Err(BundleError::unk(bid, "resource", r))
        }
    };
    for a in &b.agents {
        for r in a
            .resource_view
            .aliases
            .values()
            .chain(&a.resource_view.allow)
            .chain(&a.resource_view.deny)
        {
            chk(r)?;
        }
        for r in &a.hook_refs {
            chk(r)?;
            if !r.contains("/hook/") {
                return Err(BundleError::unk(bid, "hook", r));
            }
        }
        validate_resource_views(bid, a, &b.tools, &b.skills)?;
    }
    Ok(())
}
fn digest_base64_standard(b64: &str) -> Res<String> {
    use base64::Engine as _;
    const IN_CHUNK: usize = 32 * 1024;
    const OUT_CHUNK: usize = (IN_CHUNK / 4) * 3;

    let bytes = b64.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err(BundleError::NonCanonicalPreparedCatalog);
    }
    let mut hasher = Sha256::new();
    let mut out = [0u8; OUT_CHUNK];
    let mut chunks = bytes.chunks(IN_CHUNK).peekable();
    while let Some(chunk) = chunks.next() {
        let n = base64::engine::general_purpose::STANDARD
            .decode_slice(chunk, &mut out)
            .map_err(|_| BundleError::NonCanonicalPreparedCatalog)?;
        if chunks.peek().is_some() && n != OUT_CHUNK {
            return Err(BundleError::NonCanonicalPreparedCatalog);
        }
        hasher.update(&out[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}
fn validate_prepared_content_digests(b: &Bundle) -> Res<()> {
    let bid = b.identity.id.as_str();
    for a in &b.agents {
        match (
            a.prompt.as_deref(),
            a.prompt_source.as_deref(),
            a.prompt_digest.as_deref(),
        ) {
            (Some(p), Some(src), Some(dig)) => {
                if normalize_source_path(bid, src).as_deref() != Ok(src) {
                    return Err(BundleError::NonCanonicalPreparedCatalog);
                }
                if dig != digest_bytes(p.as_bytes()) {
                    return Err(BundleError::content(bid, src));
                }
            }
            (None, None, None) => {}
            _ => return Err(BundleError::NonCanonicalPreparedCatalog),
        }
    }
    for k in ALL_KINDS {
        for r in b.resources(k) {
            if normalize_source_path(bid, &r.source_path).as_deref() != Ok(r.source_path.as_str())
                || (r.binary_base64.is_some()
                    && (k != ExportKind::Extension || !r.content.is_empty()))
            {
                return Err(BundleError::NonCanonicalPreparedCatalog);
            }
            let actual = match r.binary_base64.as_deref() {
                Some(b64) => digest_base64_standard(b64)?,
                None => digest_bytes(r.content.as_bytes()),
            };
            if r.digest != actual {
                return Err(BundleError::content(bid, &r.source_path));
            }
        }
    }
    Ok(())
}
fn map_archive_error(e: ArchiveError) -> BundleError {
    match e {
        ArchiveError::StructuralLimitExceeded { field, .. } => {
            BundleError::PackageLimitExceeded { limit: field }
        }
        ArchiveError::MaxMemLimited { .. } => BundleError::PackageLimitExceeded {
            limit: "decoder memory bytes",
        },
        _ => BundleError::CorruptPackage,
    }
}
fn within_expansion_ratio(exp: u64, packed: u64) -> bool {
    if packed == 0 {
        exp == 0
    } else {
        u128::from(exp) <= u128::from(packed) * MAX_EXPANSION_RATIO
    }
}
fn retain_public_chunk(
    buf: &mut Vec<u8>,
    actual: &mut usize,
    chunk: &[u8],
    packed: u64,
) -> Res<()> {
    let (nl, na) = (
        buf.len()
            .checked_add(chunk.len())
            .ok_or(BundleError::InvalidPackageFormat)?,
        actual
            .checked_add(chunk.len())
            .ok_or(BundleError::InvalidPackageFormat)?,
    );
    if nl > MAX_ENTRY_BYTES || na > MAX_EXPANDED_BYTES {
        return Err(BundleError::InvalidPackageFormat);
    }
    if !within_expansion_ratio(
        u64::try_from(na).map_err(|_| BundleError::InvalidPackageFormat)?,
        packed,
    ) {
        return Err(BundleError::PackageLimitExceeded {
            limit: "expansion ratio",
        });
    }
    buf.extend_from_slice(chunk);
    *actual = na;
    Ok(())
}
fn read_public_package_inner(
    bytes: &[u8],
    reprepare: bool,
) -> Res<(PreparedCatalog, Vec<SourceFile>)> {
    if bytes.len() > PUBLIC_PACKAGE_MAX_BYTES {
        return Err(BundleError::PackageLimitExceeded {
            limit: "archive bytes",
        });
    }
    detect_package_format(bytes)?;
    let mut reader = ArchiveReader::new_with_options(
        Cursor::new(bytes),
        Password::empty(),
        ArchiveReaderOptions::strict(),
    )
    .map_err(map_archive_error)?;
    let (expected, dec_exp, mut apaths) = preflight_archive(reader.archive())?;
    let (mut cnt, mut exp, mut bad, mut cerr, mut pbytes, mut files) = (
        0usize,
        0usize,
        false,
        None,
        None,
        Vec::with_capacity(expected.len()),
    );
    reader
        .for_each_entries(|entry, stream| {
            cnt = cnt
                .checked_add(1)
                .ok_or_else(|| std::io::Error::other("overflow"))?;
            let Some((en, es, ec, pk)) = expected.get(cnt - 1) else {
                bad = true;
                return Ok(false);
            };
            if entry.name != *en
                || !entry.has_stream
                || entry.is_directory
                || entry.is_anti_item
                || !entry.has_crc
                || entry.size != *es
                || entry.crc != *ec
            {
                bad = true;
                return Ok(false);
            }
            let dec = usize::try_from(*es).map_err(|_| std::io::Error::other("size"))?;
            let prealloc_cap = bytes.len().max(4 * 1024 * 1024);
            let (mut act, mut buf, mut chunk) = (
                0usize,
                Vec::with_capacity(dec.min(prealloc_cap)),
                [0u8; 64 * 1024],
            );
            loop {
                let n = stream.read(&mut chunk)?;
                if n == 0 {
                    break;
                }
                let sl = chunk
                    .get(..n)
                    .ok_or_else(|| std::io::Error::other("read"))?;
                match exp.checked_add(n) {
                    Some(nx) if nx <= MAX_EXPANDED_BYTES => {
                        if let Err(e) = retain_public_chunk(&mut buf, &mut act, sl, *pk) {
                            cerr = Some(e);
                            return Ok(false);
                        }
                        exp = nx;
                    }
                    _ => {
                        cerr = Some(BundleError::InvalidPackageFormat);
                        return Ok(false);
                    }
                }
            }
            if act != dec || buf.len() != dec {
                bad = true;
                return Ok(false);
            }
            if entry.name == PREPARED_ARCHIVE_ENTRY {
                pbytes = Some(buf);
            } else {
                files.push(SourceFile::new(entry.name.clone(), buf));
            }
            Ok(true)
        })
        .map_err(map_archive_error)?;
    if let Some(e) = cerr {
        return Err(e);
    }
    if bad
        || cnt != expected.len()
        || files.len() + usize::from(pbytes.is_some()) != expected.len()
        || exp != dec_exp
    {
        return Err(BundleError::InvalidPackageFormat);
    }
    files.sort_unstable_by(|a, b| a.path().cmp(b.path()));
    apaths.remove(PREPARED_ARCHIVE_ENTRY);
    let manifest = if apaths.contains("bundle.yaml") {
        "bundle.yaml"
    } else {
        "bundle.hya.md"
    };
    let prepared = if let Some(pb) = pbytes {
        let prepared = decode_prepared_catalog_owned(pb)?;
        verify_archive_against_prepared(&prepared, manifest, &apaths, &files)?;
        if reprepare {
            let mut reprepared =
                prepare::prepare_package(BundleSource::new("public-package", files.clone()))?;
            let expected = if let Some(artifact) = prepared.bundles()[0]
                .runtime()
                .and_then(|r| r.native_artifact.clone())
            {
                let bundle = Arc::make_mut(&mut reprepared.bundle);
                bundle
                    .runtime
                    .as_mut()
                    .ok_or(BundleError::NonCanonicalPreparedCatalog)?
                    .native_artifact = Some(artifact);
                set_bundle_digest(bundle)?;
                // Hash the complete canonical JSON without allocating another library payload.
                let mut writer = Sha256Writer::new();
                serde_json::to_writer(&mut writer, bundle).map_err(BundleError::enc)?;
                writer.finish()
            } else {
                reprepared.digest
            };
            if expected != prepared.digest() {
                return Err(BundleError::PreparedDigestMismatch {
                    expected,
                    actual: prepared.digest().into(),
                });
            }
        }
        prepared
    } else {
        let prepared =
            prepare::prepare_package(BundleSource::new("public-package", files.clone()))?;
        if closure_paths(&prepared, manifest) != apaths {
            return Err(BundleError::UnsafePackage);
        }
        prepared
    };
    Ok((prepared, files))
}
type PreflightArchive = (Vec<(String, u64, u64, u64)>, usize, BTreeSet<String>);
fn preflight_archive(a: &sevenz_rust2::Archive) -> Res<PreflightArchive> {
    if a.files.is_empty()
        || a.files
            .iter()
            .filter(|e| e.name == "bundle.hya.md" || e.name == "bundle.yaml")
            .count()
            != 1
    {
        return Err(BundleError::UnsafePackage);
    }
    let (starts, ps) = (a.stream_map.block_first_pack_stream_index(), a.pack_sizes());
    if a.is_solid
        || a.blocks.len() != a.files.len()
        || a.stream_map.file_block_index.len() != a.files.len()
        || a.stream_map.block_first_file_index.len() != a.blocks.len()
        || starts.len() != a.blocks.len()
        || starts.first().copied() != Some(0)
        || a.blocks.is_empty()
        || ps.is_empty()
    {
        return Err(BundleError::InvalidPackageFormat);
    }
    let (mut names, mut lower, mut used, mut out, mut exp) = (
        BTreeSet::new(),
        BTreeSet::new(),
        vec![false; a.blocks.len()],
        Vec::with_capacity(a.files.len()),
        0usize,
    );
    for (fi, e) in a.files.iter().enumerate() {
        if !is_safe_rel_path(&e.name, 1024, 32) || !names.insert(e.name.clone()) {
            return Err(BundleError::InvalidPackageFormat);
        }
        if !lower.insert(e.name.to_ascii_lowercase()) {
            return Err(BundleError::UnsafePackage);
        }
        let bad_attr = e.has_windows_attributes && {
            let u = (e.windows_attributes >> 16) & 0o170000;
            (e.windows_attributes & (0x10 | 0x40 | 0x400) != 0) || (u != 0 && u != 0o100000)
        };
        if !e.has_stream
            || e.is_directory
            || e.is_anti_item
            || !e.has_crc
            || e.size > MAX_ENTRY_BYTES as u64
            || bad_attr
        {
            return Err(BundleError::InvalidPackageFormat);
        }
        let bi = a
            .stream_map
            .file_block_index
            .get(fi)
            .copied()
            .flatten()
            .ok_or(BundleError::InvalidPackageFormat)?;
        if bi >= a.blocks.len() || used[bi] || a.stream_map.block_first_file_index[bi] != fi {
            return Err(BundleError::InvalidPackageFormat);
        }
        used[bi] = true;
        let blk = &a.blocks[bi];
        let bad_c = blk.coders.is_empty()
            || blk.coders.len() > 2
            || blk.coders.iter().any(|c| {
                !matches!(
                    c.encoder_method_id(),
                    EncoderMethod::ID_COPY | EncoderMethod::ID_LZMA | EncoderMethod::ID_LZMA2
                )
            });
        let (s0, s1) = (starts[bi], starts.get(bi + 1).copied().unwrap_or(ps.len()));
        if bad_c || s0 >= s1 || s1 > ps.len() {
            return Err(BundleError::InvalidPackageFormat);
        }
        let pk = ps[s0..s1]
            .iter()
            .try_fold(0u64, |acc, &sz| acc.checked_add(sz))
            .ok_or(BundleError::InvalidPackageFormat)?;
        if !within_expansion_ratio(e.size, pk) {
            return Err(BundleError::PackageLimitExceeded {
                limit: "expansion ratio",
            });
        }
        exp = exp
            .checked_add(usize::try_from(e.size).map_err(|_| BundleError::InvalidPackageFormat)?)
            .ok_or(BundleError::InvalidPackageFormat)?;
        if exp > MAX_EXPANDED_BYTES {
            return Err(BundleError::InvalidPackageFormat);
        }
        out.push((e.name.clone(), e.size, e.crc, pk));
    }
    if used.iter().any(|u| !u)
        || starts.windows(2).any(|w| w[0] >= w[1])
        || *starts.last().ok_or(BundleError::InvalidPackageFormat)? >= ps.len()
    {
        return Err(BundleError::InvalidPackageFormat);
    }
    Ok((out, exp, names))
}
fn verify_archive_against_prepared(
    prep: &PreparedCatalog,
    manifest: &str,
    apaths: &BTreeSet<String>,
    files: &[SourceFile],
) -> Res<()> {
    if closure_paths(prep, manifest) != *apaths {
        return Err(BundleError::UnsafePackage);
    }
    let by_path: BTreeMap<&str, &[u8]> = files.iter().map(|f| (f.path(), f.bytes())).collect();
    for b in prep.bundles() {
        for r in all_resources(b) {
            if is_native_v3_metadata(r) && b.extensions().contains(r) {
                continue;
            }
            let &raw = by_path
                .get(r.source_path.as_str())
                .ok_or(BundleError::UnsafePackage)?;
            if digest_bytes(raw) != r.digest {
                return Err(BundleError::content(&b.identity().id, &r.source_path));
            }
        }
        for a in b.agents() {
            let Some(src) = a.prompt_source.as_deref() else {
                continue;
            };
            let (&raw, exp) = (
                by_path.get(src).ok_or(BundleError::UnsafePackage)?,
                a.prompt_digest
                    .as_deref()
                    .ok_or(BundleError::NonCanonicalPreparedCatalog)?,
            );
            if !str::from_utf8(raw).is_ok_and(|t| {
                digest_bytes(t.trim_end().as_bytes()) == exp
                    || digest_bytes(raw) == exp
                    || prepare::split_markdown(t)
                        .is_some_and(|(_, body)| digest_bytes(body.trim().as_bytes()) == exp)
            }) {
                return Err(BundleError::content(&b.identity().id, src));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    #[test]
    fn expansion_ratio_and_streaming_chunk_limits() {
        assert!(
            within_expansion_ratio(1_024_000, 1_024)
                && !within_expansion_ratio(1_024_001, 1_024)
                && within_expansion_ratio(0, 0)
                && !within_expansion_ratio(1, 0)
                && within_expansion_ratio(0, 1_024)
        );
        let (mut retained, mut actual) = (vec![0x61; 999], 999_usize);
        let unchanged = retained.clone();
        assert!(matches!(
            retain_public_chunk(&mut retained, &mut actual, &[0x62; 2], 1),
            Err(BundleError::PackageLimitExceeded {
                limit: "expansion ratio"
            })
        ));
        assert_eq!((retained, actual), (unchanged, 999));
    }
    #[test]
    fn cli_validation_and_native_library_paths() {
        let (dir, upper) = (Path::new("/tmp/native-cache"), "ABCDEF0123456789".repeat(4));
        assert_eq!(
            native_library_path_in(dir, &upper).expect("sha"),
            dir.join(format!(
                "{}.{}",
                upper.to_ascii_lowercase(),
                std::env::consts::DLL_EXTENSION
            ))
        );
        assert!(
            native_library_path_in(dir, "short").is_none()
                && native_library_path_in(dir, &format!("../{}", "a".repeat(61))).is_none()
                && native_library_path_in(dir, &"g".repeat(64)).is_none()
        );
        let parse_cli = |y: &str| serde_norway::from_str::<Vec<CliCommand>>(y).unwrap();
        let commands = parse_cli(
            "- name: loop\n  about: Loop mode\n  driver: loop\n  args: [{ id: target, required: true }, { id: while, long: while, conflicts_with: [until] }, { id: until, long: until }, { id: max_iterations, long: max-iterations, value: integer }]\n- name: goal\n  about: Goal mode\n  driver: goal\n  args: [{ id: prompt, required: true, value_name: GOAL }, { id: max_iterations, long: max-iterations, value: integer, default: \"6\" }]\n- name: summarize\n  parent: [session]\n  about: Summarize a session\n  api: summarize\n  database: true\n  args: [{ id: session, long: session, value: session, required: true }]\n- name: workflow\n  subcommands:\n    - { name: list, api: list, database: read, args: [{ id: json, long: json, value: flag }] }\n    - { name: run, api: run, database: true, args: [{ id: session, long: session, value: session }, { id: revision, long: revision }], routed_refuse: [{ arg: revision, reason: \"`--revision` cannot be sent to it\" }, { flag: yolo, reason: \"--yolo cannot apply to it\" }] }\n",
        );
        validate_cli("acme/demo", &commands, &BTreeSet::new(), true).unwrap();
        assert_eq!(
            [
                commands[3].subcommands[0].database,
                commands[3].subcommands[1].database,
                commands[0].database
            ],
            [CliDatabase::Read, CliDatabase::Write, CliDatabase::None]
        );
        assert_eq!(commands[2].parent, vec!["session"]);
        assert_eq!(
            serde_norway::from_str::<Vec<CliCommand>>(&serde_norway::to_string(&commands).unwrap())
                .unwrap(),
            commands
        );
        assert!(
            serde_norway::from_str::<Vec<CliCommand>>("- { name: a, api: a, database: write }")
                .is_err()
        );
        for (yaml, native) in [
            ("- { name: Loop, driver: loop }", true),
            ("- { name: help, driver: loop }", true),
            ("- { name: loop }", true),
            ("- { name: loop, driver: a, api: b }", true),
            ("- { name: loop, driver: loop }", false),
            ("- { name: loop, api: missing }", false),
            ("- { name: a, driver: d }\n- { name: a, driver: d }", true),
            (
                "- { name: a, parent: [session], driver: d }\n- { name: a, parent: [session], driver: d }",
                true,
            ),
            ("- { name: a, parent: [Bad], driver: d }", true),
            ("- { name: a, parent: [help], driver: d }", true),
            (
                "- { name: g, subcommands: [{ name: a, parent: [session], driver: d }] }",
                true,
            ),
            (
                "- { name: g, args: [{ id: x, long: x }], subcommands: [{ name: a, driver: d }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, long: config }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, long: profile }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, long: trust }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, long: model }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, long: bare }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, long: db }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, short: m }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, long: ok, aliases: [yolo] }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, short: q }, { id: y, short: q }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: x, long: x, conflicts_with: [y] }] }",
                true,
            ),
            (
                "- { name: a, driver: d, args: [{ id: f, long: f, value: flag, required: true }] }",
                true,
            ),
            ("- { name: a, driver: d, database: true }", true),
            ("- { name: a, driver: d, database: read }", true),
            (
                "- { name: a, api: a, database: read, args: [{ id: s, long: s, value: session }] }",
                true,
            ),
            (
                "- { name: a, api: a, database: read, routed_refuse: [{ flag: yolo, reason: r }] }",
                true,
            ),
            (
                "- { name: a, api: a, args: [{ id: s, long: s, value: session }] }",
                true,
            ),
            (
                "- { name: a, api: a, database: true, args: [{ id: s, long: s, value: session }, { id: t, long: t, value: session }] }",
                true,
            ),
            (
                "- { name: a, api: a, routed_refuse: [{ flag: yolo, reason: r }] }",
                true,
            ),
            (
                "- { name: a, api: a, database: true, routed_refuse: [{ arg: missing, reason: r }] }",
                true,
            ),
            (
                "- { name: a, api: a, database: true, args: [{ id: x, long: x }], routed_refuse: [{ arg: x, flag: yolo, reason: r }] }",
                true,
            ),
            (
                "- { name: a, api: a, database: true, routed_refuse: [{ flag: yolo, reason: \"\" }] }",
                true,
            ),
        ] {
            assert!(
                validate_cli("acme/demo", &parse_cli(yaml), &BTreeSet::new(), native).is_err(),
                "{yaml}"
            );
        }
    }

    #[test]
    fn streaming_prepared_bundle_digest_matches_reference_across_variants() {
        use base64::Engine as _;

        fn reference_digest(b: &Bundle) -> String {
            let mut val = serde_json::to_value(b).unwrap();
            val.as_object_mut().unwrap().remove("digest");
            digest_bytes(&serde_json::to_vec(&val).unwrap())
        }

        let make_res =
            |bid: &str, kind: &str, id: &str, path: &str, content: &str| PreparedResource {
                local_id: id.into(),
                stable_id: format!("bundle:{bid}/{kind}/{id}"),
                source_path: path.into(),
                digest: digest_bytes(content.as_bytes()),
                content: content.into(),
                binary_base64: None,
                aliases: vec![format!("{id}-alias")],
                overrides: None,
            };

        // 1. Minimal bundle (no optional fields, no cli)
        let minimal = Bundle {
            profile: None,
            services: None,
            format_version: PREPARED_FORMAT_VERSION,
            identity: BundleIdentity {
                id: "acme/minimal".into(),
                version: "0.1.0".into(),
                publisher: "acme".into(),
            },
            check: None,
            namespace: None,
            overrides: None,
            requires: vec![],
            default_agent: None,
            tool_plane: BundleToolPlane::InternalPublic,
            digest: "ignored-digest-value".into(),
            agents: vec![],
            tools: vec![],
            skills: vec![],
            commands: vec![],
            mcp: vec![],
            hooks: vec![],
            extensions: vec![],
            tui: None,
            schemas: vec![],
            process: None,
            runtime: None,
            apis: vec![],
            permission_modes: vec![],
            cli: vec![],
        };
        assert_eq!(
            prepared_bundle_digest(&minimal).unwrap(),
            reference_digest(&minimal)
        );

        // 2. Fully populated complex bundle WITH cli and multi-chunk binary_base64 (> 80 KiB)
        let raw_bin: Vec<u8> = (0..80_000u32).map(|i| (i % 251) as u8).collect();
        let bin_b64 = base64::engine::general_purpose::STANDARD.encode(&raw_bin);
        let bin_sha = digest_bytes(&raw_bin);
        let mut tool = make_res("acme/full", "tool", "query", "tools/query.js", "export {}");
        tool.overrides = Some("other/pkg".into());
        let mut aliases = BTreeMap::new();
        aliases.insert("q".into(), "bundle:acme/full/tool/query".into());
        aliases.insert("a".into(), "harness:tool/read".into());

        let mut full = Bundle {
            profile: None,
            services: None,
            format_version: PREPARED_FORMAT_VERSION,
            identity: BundleIdentity {
                id: "acme/full".into(),
                version: "2.3.4".into(),
                publisher: "acme".into(),
            },
            check: Some(PreparedCheck {
                command: vec!["cargo".into(), "test".into()],
                timeout_secs: 30,
            }),
            namespace: Some("full-ns".into()),
            overrides: Some("other/base".into()),
            requires: vec!["hya/core-agents".into(), "hya/core-skills".into()],
            default_agent: Some(AgentName::from("lead")),
            tool_plane: BundleToolPlane::Full,
            digest: "stale-digest-1".into(),
            agents: vec![PreparedAgent {
                id: AgentName::from("lead"),
                description: Some("Lead agent with \"quotes\" & \n escapes".into()),
                role: AgentRole::Main,
                color: Some("#ff00aa".into()),
                prompt: Some("You are lead.".into()),
                prompt_source: Some("prompts/lead.md".into()),
                prompt_digest: Some(digest_bytes(b"You are lead.")),
                model_policy: ModelPolicy {
                    model: Some("opus".into()),
                    category: Some("reasoning".into()),
                    reasoning: Some("high".into()),
                },
                workdir: Some("sub".into()),
                resource_view: ResourceView {
                    allow: vec!["bundle:acme/full/tool/query".into()],
                    deny: vec!["harness:tool/bash".into()],
                    aliases,
                    namespace: Some("ns".into()),
                },
                can_spawn: vec![AgentName::from("worker")],
                private: true,
                advertise: vec!["planning".into()],
                handoff: HandoffPolicy::Deterministic,
                hook_refs: vec!["bundle:acme/full/hook/permission.approve".into()],
            }],
            tools: vec![tool],
            skills: vec![make_res(
                "acme/full",
                "skill",
                "guide",
                "skills/guide.md",
                "# Guide",
            )],
            commands: vec![make_res(
                "acme/full",
                "command",
                "run",
                "commands/run.md",
                "Run it",
            )],
            mcp: vec![make_res(
                "acme/full",
                "mcp",
                "db",
                "mcp/db.json",
                r#"{"command":["db"]}"#,
            )],
            hooks: vec![make_res(
                "acme/full",
                "hook",
                "permission.approve",
                "hooks/perm.js",
                "export default {}",
            )],
            extensions: vec![
                PreparedResource {
                    local_id: "libdemo".into(),
                    stable_id: "bundle:acme/full/library/libdemo".into(),
                    source_path: "native/libdemo.so".into(),
                    digest: bin_sha.clone(),
                    content: String::new(),
                    binary_base64: Some(bin_b64),
                    aliases: vec![],
                    overrides: None,
                },
                make_res(
                    "acme/full",
                    "extension",
                    "ui",
                    "tui/index.ts",
                    "export default {}",
                ),
            ],
            tui: Some(PreparedTuiExtension {
                api_version: 2,
                entry: "tui/index.ts".into(),
                sdk: "2.1.0".into(),
                permissions: vec!["tui.panel".into(), "tui.render".into()],
            }),
            schemas: vec![PreparedSchema {
                scheme: "db".into(),
                tool: "query".into(),
                writable: true,
            }],
            process: Some(PreparedProcessExtension {
                kind: PreparedProcessKind::Rust,
                command: vec!["${BUNDLE_ROOT}/native/libdemo.so".into()],
                timeout_ms: Some(5000),
            }),
            runtime: Some(PreparedRuntime {
                kind: PreparedRuntimeKind::Native,
                mode: None,
                entry: None,
                abi_version: Some(3),
                crate_dir: Some("native".into()),
                library: Some("native/libdemo.so".into()),
                native_artifact: Some(PreparedNativeArtifact {
                    target: "x86_64-unknown-linux-gnu".into(),
                    abi_version: 3,
                    abi_digest: String::new(),
                    rustc: "rustc 1.91.0".into(),
                    library_sha256: bin_sha,
                }),
                capabilities: vec![
                    PreparedNativeCapability::Tools,
                    PreparedNativeCapability::Hooks,
                    PreparedNativeCapability::Apis,
                ],
            }),
            apis: vec![PreparedApi {
                id: "status".into(),
                method: ApiMethod::Get,
                scope: ApiScope::Session,
                path: "/status/{id}".into(),
                description: "Get status".into(),
                request_schema: None,
                response_schema: None,
            }],
            permission_modes: vec![PreparedPermissionMode {
                id: "strict".into(),
                title: "Strict".into(),
                description: "Strict mode".into(),
            }],
            cli: vec![CliCommand {
                name: "demo".into(),
                parent: vec!["session".into()],
                about: "Demo command".into(),
                driver: None,
                api: Some("status".into()),
                args: vec![CliArg {
                    id: "count".into(),
                    long: Some("count".into()),
                    short: Some('c'),
                    value: CliValue::Integer,
                    required: true,
                    default: Some("3".into()),
                    help: "Count".into(),
                    value_name: Some("N".into()),
                    aliases: vec!["num".into()],
                    conflicts_with: vec![],
                }],
                database: CliDatabase::Read,
                routed_refuse: vec![CliRoutedRefusal {
                    arg: None,
                    flag: Some(CliGlobalFlag::Yolo),
                    reason: "nope".into(),
                }],
                subcommands: vec![],
            }],
        };

        // With non-empty cli (swaps `cli` into `digest`'s slot)
        let d_with_cli = prepared_bundle_digest(&full).unwrap();
        assert_eq!(d_with_cli, reference_digest(&full));

        // Changing `digest` field itself must not affect the computed digest
        full.digest = "completely-different-digest".into();
        assert_eq!(prepared_bundle_digest(&full).unwrap(), d_with_cli);

        // With empty cli (swaps `permission_modes` into `digest`'s slot)
        full.cli.clear();
        assert_eq!(
            prepared_bundle_digest(&full).unwrap(),
            reference_digest(&full)
        );

        // With empty permission_modes and empty cli
        full.permission_modes.clear();
        assert_eq!(
            prepared_bundle_digest(&full).unwrap(),
            reference_digest(&full)
        );

        // With optional fields selectively toggled
        full.commands.clear();
        full.tui = None;
        full.runtime = None;
        full.tool_plane = BundleToolPlane::InternalPublic;
        assert_eq!(
            prepared_bundle_digest(&full).unwrap(),
            reference_digest(&full)
        );
    }

    #[test]
    fn streaming_base64_digest_matches_standard_decoder_and_rejects_invalid() {
        use base64::Engine as _;

        // Test sizes across empty, remainder 0/1/2, exact chunk boundary (24 KiB raw -> 32 KiB b64),
        // boundary +/- 1/2/3, and multi-chunk payloads.
        for size in [
            0usize, 1, 2, 3, 4, 24_575, 24_576, 24_577, 24_578, 24_579, 49_152, 70_000,
        ] {
            let raw: Vec<u8> = (0..size).map(|i| ((i * 31 + 7) % 256) as u8).collect();
            let b64 = base64::engine::general_purpose::STANDARD.encode(&raw);
            assert_eq!(
                digest_base64_standard(&b64).unwrap(),
                digest_bytes(&raw),
                "size={size}"
            );
        }

        // Padding spliced at exact chunk boundary followed by another chunk must be rejected!
        let boundary_raw = vec![0xABu8; 24_575]; // encodes to 32768 bytes ending in '='
        let boundary_b64 = base64::engine::general_purpose::STANDARD.encode(&boundary_raw);
        assert_eq!(boundary_b64.len(), 32 * 1024);
        assert!(boundary_b64.ends_with('='));
        let spliced = format!("{boundary_b64}AAAA");
        assert!(
            base64::engine::general_purpose::STANDARD
                .decode(&spliced)
                .is_err()
        );
        assert!(matches!(
            digest_base64_standard(&spliced),
            Err(BundleError::NonCanonicalPreparedCatalog)
        ));

        // Other malformed base64 inputs that STANDARD.decode rejects
        for bad in [
            "A", "AA", "AAA", "====", "AA=A", "AB==", // non-zero trailing bits
            "YWJj\n", "YWJj!", "YQ==YQ==",
        ] {
            assert!(
                base64::engine::general_purpose::STANDARD
                    .decode(bad)
                    .is_err(),
                "expected STANDARD.decode to reject {bad:?}"
            );
            assert!(
                matches!(
                    digest_base64_standard(bad),
                    Err(BundleError::NonCanonicalPreparedCatalog)
                ),
                "expected digest_base64_standard to reject {bad:?}"
            );
        }
    }
}
