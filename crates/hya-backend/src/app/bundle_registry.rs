//! Durable installed-bundle registry (separate SQLite DB from the session store).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::bundle::{
    Bundle, BundleCatalog, CliCommand, PreparedCatalog, PreparedRuntimeKind, TrustTier,
    inspect_public_package_prepared_only,
};
use crate::bundle_trust::{BundleVerifier, OfficialPolicy};
use sha2::{Digest, Sha256};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, Sqlite, Transaction};

const SCHEMA_VERSION: i64 = 5;
/// Per-profile disables and queued notices. Added outside the sqlx migrator: 0.59.2 and
/// earlier refuse a registry whose `_sqlx_migrations` lists a migration they do not know, so
/// these tables keep the registry readable for an older release (an update rollback, or a
/// server that still runs one), which ignores them.
const PROFILE_TABLES: [&str; 2] = [
    "CREATE TABLE IF NOT EXISTS bundle_profile_disabled (
        profile TEXT NOT NULL,
        bundle_id TEXT NOT NULL,
        PRIMARY KEY (profile, bundle_id)
    ) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS bundle_notice (id INTEGER PRIMARY KEY, text TEXT NOT NULL)",
];
const PROFILE_ENABLED_TABLE: &str = "CREATE TABLE IF NOT EXISTS bundle_profile_enabled (
    profile TEXT NOT NULL,
    bundle_id TEXT NOT NULL,
    PRIMARY KEY (profile, bundle_id)
) WITHOUT ROWID";
const REGISTRY_IDENTITY_TABLE: &str = "CREATE TABLE IF NOT EXISTS bundle_registry_identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    registry_id TEXT NOT NULL,
    commit_id TEXT NOT NULL DEFAULT ''
)";
const REGISTRY_COMMIT_HISTORY_TABLE: &str =
    "CREATE TABLE IF NOT EXISTS bundle_registry_commit_history (
    generation INTEGER PRIMARY KEY,
    commit_id TEXT NOT NULL
)";
const MIGRATION_STATE: &str = "SELECT (SELECT user_version FROM pragma_user_version), \
     EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'bundle_profile_disabled'), \
     EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'bundle_profile_enabled')";
static SHOW_NOTICES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Registries this process opens print and remove the notices left for the user (the
/// `hya bundle` commands call it; servers do not, so their logs never swallow a notice).
pub(crate) fn show_notices_here() {
    SHOW_NOTICES.store(true, Ordering::Relaxed);
}
const NATIVE_ABI_MAJOR: i64 = 3;
const BUNDLE_MIGRATIONS: crate::store::EmbeddedMigrations = &[
    (
        1,
        "init",
        include_str!("../../bundle_migrations/0001_init.sql"),
    ),
    (
        2,
        "disabled",
        include_str!("../../bundle_migrations/0002_disabled.sql"),
    ),
    (
        3,
        "trust",
        include_str!("../../bundle_migrations/0003_trust.sql"),
    ),
    (
        4,
        "fastpath cache",
        include_str!("../../bundle_migrations/0004_fastpath_cache.sql"),
    ),
    (
        5,
        "listing cache",
        include_str!("../../bundle_migrations/0005_listing_cache.sql"),
    ),
];

const INSTALLED_ROWS: &str = "SELECT bundle_id, version, publisher, source_digest, prepared_digest, prepared_bytes, installed_at, trust_tier, archive_sha256, sigstore_bundle_json, signed_archive FROM installed_bundle ORDER BY bundle_id COLLATE BINARY";
// Reads only the columns stored before `prepared_bytes`, plus its length, so
// cache hits never traverse the multi-megabyte overflow pages of the row.
const LISTING_ROWS: &str = "SELECT ib.bundle_id, ib.version, ib.publisher, ib.prepared_digest, c.bundle_json FROM installed_bundle ib LEFT JOIN bundle_listing_cache c ON c.bundle_id = ib.bundle_id AND c.version = ib.version AND c.publisher = ib.publisher AND c.source_digest = ib.source_digest AND c.prepared_digest = ib.prepared_digest AND c.prepared_len = length(ib.prepared_bytes) AND c.host_version = ? AND typeof(c.bundle_json) = 'blob' ORDER BY ib.bundle_id COLLATE BINARY";
const LISTING_MISS_ROW: &str = "SELECT bundle_id, version, publisher, source_digest, prepared_digest, prepared_bytes, installed_at, trust_tier, archive_sha256, sigstore_bundle_json FROM installed_bundle WHERE bundle_id = ?";
// Unconditional upsert used inside `write_registry_record` right after writing
// `installed_bundle` in the same transaction, avoiding a redundant BLOB compare.
const UPSERT_LISTING: &str = "INSERT INTO bundle_listing_cache (bundle_id, version, publisher, source_digest, prepared_digest, prepared_len, host_version, bundle_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(bundle_id) DO UPDATE SET version = excluded.version, publisher = excluded.publisher, source_digest = excluded.source_digest, prepared_digest = excluded.prepared_digest, prepared_len = excluded.prepared_len, host_version = excluded.host_version, bundle_json = excluded.bundle_json";
// Writes only while the `installed_bundle` row still matches the snapshot the
// metadata was decoded from, so a stale reader cannot cache over a newer row.
const STORE_LISTING: &str = "INSERT INTO bundle_listing_cache (bundle_id, version, publisher, source_digest, prepared_digest, prepared_len, host_version, bundle_json) SELECT bundle_id, version, publisher, source_digest, prepared_digest, length(prepared_bytes), ?, ? FROM installed_bundle WHERE bundle_id = ? AND version = ? AND publisher = ? AND source_digest = ? AND prepared_digest = ? AND prepared_bytes = ? ON CONFLICT(bundle_id) DO UPDATE SET version = excluded.version, publisher = excluded.publisher, source_digest = excluded.source_digest, prepared_digest = excluded.prepared_digest, prepared_len = excluded.prepared_len, host_version = excluded.host_version, bundle_json = excluded.bundle_json";
const PLAN_STATE_ROWS: &str = "SELECT bundle_id, version, publisher, source_digest, prepared_digest, prepared_bytes, installed_at, trust_tier, archive_sha256, sigstore_bundle_json, signed_archive IS NOT NULL AS has_inline_archive FROM installed_bundle ORDER BY bundle_id COLLATE BINARY";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NamespaceInstallPolicy {
    DenyConflicts,
    UpgradeNativeAbi,
    OverwriteConflicts,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BundleInstallAction {
    Install,
    Replace { installed_version: String },
    Unchanged,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InstallScope {
    User,
    Project,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BundleInstallOutcome {
    Installed { generation: u64 },
    Replaced { generation: u64 },
    Unchanged { generation: u64 },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BundleUninstallOutcome {
    Removed {
        generation: u64,
        profile: Option<crate::bundle::PreparedBundleProfile>,
    },
}
#[derive(Clone, thiserror::Error, Debug)]
pub enum BundleRegistryError {
    #[error("sqlite: {0}")]
    Sqlite(#[source] Arc<sqlx::Error>),
    #[error("migrate: {0}")]
    Migrate(#[source] Arc<sqlx::migrate::MigrateError>),
    #[error("bundle: {0}")]
    Bundle(#[from] crate::bundle::BundleError),
    #[error("bundle registry data: {0}")]
    BundleRegistryData(String),
    #[error("BUNDLE_REGISTRY_CORRUPT: bundle {bundle_id} stored prepared catalog is corrupt")]
    BundleRegistryCorrupt { bundle_id: String },
    #[error("BUNDLE_REGISTRY_BUSY: bundle registry writer is busy")]
    BundleRegistryBusy,
    #[error("BUNDLE_NOT_FOUND: bundle {bundle_id} is not installed")]
    BundleNotFound { bundle_id: String },
    #[error("BUNDLE_CONTENT_CONFLICT: bundle {bundle_id} version {version} has different content")]
    BundleContentConflict { bundle_id: String, version: String },
    #[error(
        "NAMESPACE_CONFLICT: namespace {namespace} is owned by {existing_bundle_id}; incoming bundle {incoming_bundle_id} requires an explicit overwrite"
    )]
    NamespaceConflict {
        namespace: String,
        existing_bundle_id: String,
        incoming_bundle_id: String,
    },
    #[error(
        "BUNDLE_DOWNGRADE_REQUIRED: bundle {bundle_id} is installed at {installed_version}; installing {incoming_version} requires an explicit overwrite"
    )]
    BundleDowngradeRequired {
        bundle_id: String,
        installed_version: String,
        incoming_version: String,
    },
    #[error(
        "BUNDLE_AGENT_ID_RESERVED: bundle {bundle_id} declares agent {agent_id}, which is a reserved built-in agent id"
    )]
    BundleAgentIdReserved { bundle_id: String, agent_id: String },
}
impl From<sqlx::Error> for BundleRegistryError {
    fn from(e: sqlx::Error) -> Self {
        Self::Sqlite(Arc::new(e))
    }
}
impl From<sqlx::migrate::MigrateError> for BundleRegistryError {
    fn from(e: sqlx::migrate::MigrateError) -> Self {
        Self::Migrate(Arc::new(e))
    }
}

macro_rules! reg_structs {
    ($($(#[$m:meta])* $vis:vis struct $n:ident { $($fvis:vis $f:ident: $t:ty),* $(,)? })*) => {
        $( #[derive(Debug)] $(#[$m])* $vis struct $n { $($fvis $f: $t,)* } )*
    };
}

#[derive(Clone, Debug)]
enum ProvenanceArchive {
    Inline(Vec<u8>),
    Staged { file: Arc<tempfile::NamedTempFile> },
}

reg_structs! {
    #[derive(Clone, Eq, PartialEq)] pub struct BundleInstallPlan { pub action: BundleInstallAction, pub displaced: Vec<String> }
    #[derive(Clone, Eq, PartialEq)] pub struct BundleRegistrySnapshot { pub generation: u64, pub bundles: Vec<BundleRegistryRecord>, pub unreadable: Vec<UnreadableBundleRegistryRecord> }
    #[derive(Clone, Eq, PartialEq)] pub struct UnreadableBundleRegistryRecord { pub bundle_id: String, pub version: String, pub publisher: String, pub error: String }
    #[derive(Clone, Eq, PartialEq)] pub struct BundleRegistryRecord {
        pub bundle_id: String, pub version: String, pub publisher: String, pub source_digest: [u8; 32],
        pub trust_tier: TrustTier, pub archive_sha256: Option<[u8; 32]>, pub sigstore_bundle_json: Option<String>,
        signed_archive: Option<Vec<u8>>, pub prepared_digest: String, pub prepared_bytes: Vec<u8>, pub installed_at: i64,
    }
    #[derive(Clone)] pub struct BundleInstallProvenance {
        archive: ProvenanceArchive, archive_sha256: [u8; 32], sigstore_bundle_json: String,
        trust_tier: TrustTier, verified_prepared_digest: Option<String>,
    }
    pub struct LoadedBundleRegistrySnapshot { pub generation: u64, pub bundles: Vec<LoadedBundleRegistryRecord>, pub unreadable: Vec<UnreadableBundleRegistryRecord> }
    pub struct LoadedBundleRegistryRecord { pub record: BundleRegistryRecord, pub trust_tier: TrustTier, pub prepared: PreparedCatalog }
    #[derive(Clone, Eq, PartialEq)] pub struct BundleInstallCandidate { pub source_digest: [u8; 32], pub prepared_digest: String, pub prepared_bytes: Vec<u8>, pub installed_at: i64 }
    #[derive(Clone)] pub struct VerifiedInstallCandidate {
        pub(crate) candidate: BundleInstallCandidate,
        stripped_bundle: Bundle,
    }
    #[derive(Clone)] pub(crate) struct BundleCliCacheEntry { pub(crate) bundle_id: String, pub(crate) dedicated_profile: Option<String>, pub(crate) overrides: Option<String>, pub(crate) requires: Vec<String>, pub(crate) cli: Vec<CliCommand> }
    #[derive(Clone, Eq, PartialEq)] pub(crate) struct InstalledBundleSummary {
        pub(crate) bundle_id: String, pub(crate) version: String, pub(crate) publisher: String,
        pub(crate) source_digest: [u8; 32], pub(crate) prepared_digest: String,
        pub(crate) trust_tier: TrustTier, pub requires_official_replacement: bool, pub(crate) archive_sha256: Option<[u8; 32]>,
        pub(crate) native_abi_major: Option<u32>, pub(crate) bundle: Bundle,
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct BundleProfileOverrides {
    enabled: BTreeSet<String>,
    pub(crate) disabled: BTreeSet<String>,
}
impl BundleProfileOverrides {
    pub(crate) fn allows(&self, profile: &str, id: &str, dedicated: Option<&str>) -> bool {
        !self.disabled.contains(id)
            && (dedicated.is_none_or(|name| name == profile) || self.enabled.contains(id))
    }
    pub(crate) fn allows_bundle(&self, profile: &str, bundle: &Bundle) -> bool {
        self.allows(
            profile,
            &bundle.identity().id,
            bundle.profile().map(|p| p.name.as_str()),
        )
    }
}

#[derive(Clone, Debug)]
pub struct BundleRegistry {
    pool: sqlx::SqlitePool,
    native_cache_dir: PathBuf,
    archive_store: Option<ArchiveStore>,
    #[cfg(test)]
    trusted_root_dir: Option<PathBuf>,
}

#[derive(Clone, Debug)]
struct ArchiveStore {
    dir: PathBuf,
    lock_path: PathBuf,
}

pub(crate) struct StagedNativeAbi {
    pool: sqlx::SqlitePool,
    transaction: Transaction<'static, Sqlite>,
    rollback: NativeAbiRollback,
}
#[must_use]
pub(crate) struct NativeAbiRollback {
    generation: u64,
    previous: Vec<(BundleRegistryRecord, Bundle)>,
    _archive_lock: Option<File>,
}

/// Serializable snapshot of one previously installed bundle registry row for CAS rollback.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct SavedRegistryRecord {
    pub(crate) bundle_id: String,
    pub(crate) version: String,
    pub(crate) publisher: String,
    pub(crate) source_digest_hex: String,
    pub(crate) trust_tier: String,
    pub(crate) archive_sha256_hex: Option<String>,
    pub(crate) sigstore_bundle_json: Option<String>,
    pub(crate) signed_archive_b64: Option<String>,
    pub(crate) prepared_digest: String,
    pub(crate) prepared_bytes_b64: String,
    pub(crate) installed_at: i64,
}

/// Serializable CAS rollback snapshot emitted by `update-preflight --commit`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct UpdateRegistryRollback {
    pub(crate) committed_generation: u64,
    pub(crate) previous: Vec<SavedRegistryRecord>,
    #[serde(default)]
    pub(crate) inserted_ids: Vec<String>,
    /// Persistent unique identity of the `registry.sqlite3` database that created this snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) registry_id: Option<String>,
    /// Per-commit unique token recorded transactionally when this snapshot's state was committed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) commit_id: Option<String>,
    /// Commit token observed immediately before this transaction rotated `commit_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) previous_commit_id: Option<String>,
    /// Relative `current` symlink target (`releases/<id>`) that owns this rollback snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) active_release_target: Option<String>,
    /// Relative `previous` symlink target (`releases/<id>`) that this snapshot restores to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) previous_release_target: Option<String>,
}

/// Outcome of applying an [`UpdateRegistryRollback`] with strict CAS generation & identity checks.
#[derive(Clone, Debug)]
pub(crate) enum RollbackApplyOutcome {
    /// Snapshot matched the live registry identity, commit token, and generation and was restored,
    /// yielding its inverse.
    Restored(UpdateRegistryRollback),
    /// Snapshot belongs to a different `registry.sqlite3` database; no changes were applied.
    RegistryIdentityMismatch { expected: String, actual: String },
    /// Registry had the same `registry_id` but a divergent commit history (e.g. a copied data
    /// directory that independently mutated or predated this commit); no changes were applied.
    CommitIdentityMismatch {
        expected: String,
        actual: String,
        expected_generation: u64,
        actual_generation: u64,
        history_commit: Option<String>,
    },
    /// Registry generation advanced past `expected` due to an independent edit on the same
    /// registry; no changes were applied.
    GenerationMismatch { expected: u64, actual: u64 },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RegistryIdentitySnapshot {
    pub(crate) generation: u64,
    pub(crate) identity: Option<(String, String)>,
    pub(crate) history_commit: Option<String>,
}

struct ValidatedInstallItem {
    stripped: Bundle,
    cand: BundleInstallCandidate,
    prov: Option<BundleInstallProvenance>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RequiredUnchangedBundle {
    pub bundle_id: String,
    pub prepared_digest: String,
    pub source_digest: [u8; 32],
    pub require_official_archive_sha256: Option<[u8; 32]>,
}

enum PlanArchive {
    Inline,
    External,
    Pending,
}

struct PlanStateRow {
    source_digest: [u8; 32],
    prepared_digest: String,
    archive: PlanArchive,
    trust_tier: TrustTier,
    archive_sha256: Option<[u8; 32]>,
    sigstore_bundle_json: Option<String>,
    bundle: Bundle,
}

#[derive(Default)]
struct LightweightPlanState {
    generation: u64,
    bundles: BTreeMap<String, PlanStateRow>,
    unreadable: BTreeMap<String, UnreadableBundleRegistryRecord>,
    official_ids: BTreeSet<String>,
}

pub(crate) const fn trust_tier_label(t: TrustTier) -> &'static str {
    match t {
        TrustTier::Official => "official",
        TrustTier::Verified => "verified",
        TrustTier::Local => "local",
    }
}

impl BundleRegistryRecord {
    #[cfg(test)]
    pub(crate) fn test_record(
        bundle_id: &str,
        version: &str,
        publisher: &str,
        trust_tier: TrustTier,
    ) -> Self {
        Self {
            bundle_id: bundle_id.into(),
            version: version.into(),
            publisher: publisher.into(),
            source_digest: [0; 32],
            trust_tier,
            archive_sha256: None,
            sigstore_bundle_json: None,
            signed_archive: None,
            prepared_digest: "old-digest".into(),
            prepared_bytes: Vec::new(),
            installed_at: 0,
        }
    }

    #[allow(dead_code)]
    pub(crate) fn verify_stored_trust(&self, v: &BundleVerifier, p: &OfficialPolicy) -> TrustTier {
        self.verify_stored_trust_in(None, v, p)
    }

    #[allow(dead_code)]
    pub(crate) fn verify_stored_trust_in(
        &self,
        archive_cache_dir: Option<&Path>,
        v: &BundleVerifier,
        p: &OfficialPolicy,
    ) -> TrustTier {
        self.verify_archive_in(archive_cache_dir, |digest, sig| {
            v.verify_artifact_bundle(digest, sig, p).is_ok()
        })
        .0
    }

    fn verify_archive_in(
        &self,
        archive_cache_dir: Option<&Path>,
        verify_signature: impl FnOnce([u8; 32], &str) -> bool,
    ) -> (TrustTier, Option<PreparedCatalog>) {
        if self.trust_tier != TrustTier::Official {
            return (self.trust_tier, None);
        }
        let (Some(dig), Some(sig)) = (self.archive_sha256, self.sigstore_bundle_json.as_deref())
        else {
            return (TrustTier::Local, None);
        };
        if dig != self.source_digest {
            return (TrustTier::Local, None);
        }
        let arch: Cow<'_, [u8]> = if let Some(inline) = self.signed_archive.as_deref() {
            if inline.len() > crate::bundle::PUBLIC_PACKAGE_MAX_BYTES
                || Sha256::digest(inline)[..] != dig
            {
                return (TrustTier::Local, None);
            }
            Cow::Borrowed(inline)
        } else if let Some(dir) = archive_cache_dir {
            match load_signed_archive(dir, &dig) {
                Ok(bytes) => Cow::Owned(bytes),
                Err(_) => return (TrustTier::Local, None),
            }
        } else {
            return (TrustTier::Local, None);
        };
        if verify_signature(dig, sig)
            && let Ok(prepared) = inspect_public_package_prepared_only(&arch)
            && prepared.bytes() == self.prepared_bytes
        {
            (TrustTier::Official, Some(prepared))
        } else {
            (TrustTier::Local, None)
        }
    }
}

impl BundleInstallProvenance {
    pub(crate) fn verify(archive: Vec<u8>, sig: String) -> anyhow::Result<Self> {
        Self::verify_inner(archive, None, sig)
    }

    pub(crate) fn verify_expected_sha256(
        archive: Vec<u8>,
        expected_sha256: [u8; 32],
        sig: String,
    ) -> anyhow::Result<Self> {
        Self::verify_inner(archive, Some(expected_sha256), sig)
    }

    fn verify_inner(
        archive: Vec<u8>,
        expected_sha256: Option<[u8; 32]>,
        sig: String,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            archive.len() <= crate::bundle::PUBLIC_PACKAGE_MAX_BYTES,
            "signed bundle exceeds the archive size limit"
        );
        let sha: [u8; 32] = Sha256::digest(&archive).into();
        if let Some(expected) = expected_sha256 {
            anyhow::ensure!(sha == expected, "archive SHA-256 mismatch");
        }
        let (verifier, _) = cached_bundle_verifier()?;
        verifier.verify_artifact_bundle(sha, &sig, &OfficialPolicy::hya_official_bundles())?;
        Ok(Self {
            archive: ProvenanceArchive::Inline(archive),
            archive_sha256: sha,
            sigstore_bundle_json: sig,
            trust_tier: TrustTier::Official,
            verified_prepared_digest: None,
        })
    }

    #[allow(dead_code)]
    pub(crate) fn verify_with_verified_prepared(
        archive: Vec<u8>,
        sig: String,
        prepared_digest: String,
    ) -> anyhow::Result<Self> {
        let mut proof = Self::verify(archive, sig)?;
        proof.verified_prepared_digest = Some(prepared_digest);
        Ok(proof)
    }

    pub(crate) fn with_verified_prepared_digest(mut self, prepared_digest: String) -> Self {
        self.verified_prepared_digest = Some(prepared_digest);
        self
    }

    pub(crate) fn archive_bytes(&self) -> Option<&[u8]> {
        match &self.archive {
            ProvenanceArchive::Inline(bytes) => Some(bytes),
            ProvenanceArchive::Staged { .. } => None,
        }
    }

    /// Stages verified bytes on disk to bound batch memory. Commit publishes the archive
    /// under its digest while holding the lock that excludes reclamation.
    pub(crate) fn externalize_into(&mut self, dir: &Path) -> bool {
        let bytes = match &self.archive {
            ProvenanceArchive::Inline(bytes) => bytes,
            ProvenanceArchive::Staged { file, .. } => return file.path().parent() == Some(dir),
        };
        match write_archive_temp(dir, bytes) {
            Ok(file) => {
                self.archive = ProvenanceArchive::Staged {
                    file: Arc::new(file),
                };
                true
            }
            Err(error) => {
                tracing::warn!(
                    dir = %dir.display(),
                    %error,
                    "failed to stage signed archive; keeping in memory until commit"
                );
                false
            }
        }
    }

    fn into_archive_for_storage(
        self,
        archive_cache_dir: Option<&Path>,
    ) -> Result<Option<Vec<u8>>, String> {
        let bytes = match self.archive {
            ProvenanceArchive::Inline(bytes) => bytes,
            ProvenanceArchive::Staged { file, .. } => {
                load_archive(file.path(), &self.archive_sha256)?
            }
        };
        Ok(externalize_or_keep_archive(
            archive_cache_dir,
            &self.archive_sha256,
            bytes,
        ))
    }

    pub(crate) fn archive_sha256(&self) -> [u8; 32] {
        self.archive_sha256
    }

    pub(crate) fn trust_tier(&self) -> TrustTier {
        self.trust_tier
    }

    pub(crate) fn sigstore_bundle_json(&self) -> &str {
        &self.sigstore_bundle_json
    }
}

impl VerifiedInstallCandidate {
    pub(crate) fn from_prepared(
        source_digest: [u8; 32],
        prepared: &PreparedCatalog,
        installed_at: i64,
    ) -> Result<Self, BundleRegistryError> {
        let [bundle] = prepared.bundles() else {
            return Err(data_err(
                "install candidate must contain exactly one mutable installed bundle",
            ));
        };
        let stripped_bundle = crate::bundle::without_native_library_payload(bundle);
        let candidate = BundleInstallCandidate {
            source_digest,
            prepared_digest: prepared.digest().to_owned(),
            prepared_bytes: prepared.bytes().to_vec(),
            installed_at,
        };
        Ok(Self {
            candidate,
            stripped_bundle,
        })
    }
}

impl StagedNativeAbi {
    pub(crate) async fn commit(self) -> Result<NativeAbiRollback, BundleRegistryError> {
        self.transaction.commit().await?;
        checkpoint_wal_truncate(&self.pool).await;
        Ok(self.rollback)
    }
}

impl NativeAbiRollback {
    pub(crate) async fn restore(self, reg: &BundleRegistry) -> Result<(), BundleRegistryError> {
        // A compensating write that is lost if it fails: wait out transient writers like `connect`.
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut tx = loop {
            match begin_immediate(&reg.pool).await {
                Err(BundleRegistryError::BundleRegistryBusy) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                res => break res?,
            }
        };
        if BundleRegistry::generation_in(&mut tx).await? != self.generation {
            return refuse(
                tx,
                data_err(
                    "installed bundles changed after ABI activation; refusing to overwrite concurrent changes",
                ),
            )
            .await;
        }
        for (r, bundle) in self.previous {
            write_registry_record(&mut tx, r, &bundle).await?;
        }
        advance_generation(&mut tx, self.generation).await?;
        tx.commit().await?;
        checkpoint_wal_truncate(&reg.pool).await;
        Ok(())
    }
}

impl BundleRegistry {
    pub fn native_cache_dir(&self) -> PathBuf {
        self.native_cache_dir.clone()
    }
    pub(crate) fn archive_cache_dir(&self) -> Option<&Path> {
        self.archive_store.as_ref().map(|store| store.dir.as_path())
    }
    pub fn native_library_path(&self, sha: &str) -> Option<PathBuf> {
        crate::bundle::native_library_path_in(&self.native_cache_dir, sha)
    }
    pub async fn connect(path: &str) -> Result<Self, BundleRegistryError> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match Self::connect_once(path).await {
                Err(e) if setup_busy(&e) && Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                res => return res,
            }
        }
    }
    async fn connect_once(path: &str) -> Result<Self, BundleRegistryError> {
        let opts = SqliteConnectOptions::from_str(&format!("sqlite://{path}"))?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .foreign_keys(true)
            .busy_timeout(Duration::ZERO);
        let pool = SqlitePoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(300))
            .max_lifetime(None)
            .idle_timeout(None)
            .connect_with(opts)
            .await?;
        let notices = match Self::migrate(&pool).await {
            Ok(()) if SHOW_NOTICES.load(Ordering::Relaxed) => Self::take_notices(&pool).await,
            Ok(()) => Ok(Vec::new()),
            Err(e) => Err(e),
        };
        match notices {
            Ok(n) => n.iter().for_each(|n| eprintln!("hya: {n}")),
            Err(e) => {
                pool.close().await;
                return Err(e);
            }
        }
        let native_cache_dir = resolve_native_cache_dir(path);
        let db_filename: String =
            sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name = 'main'")
                .fetch_one(&pool)
                .await?;
        let archive_store = resolve_archive_store(Path::new(&db_filename));
        #[cfg(unix)]
        crate::tool_loader::register_native_cache_dir(native_cache_dir.clone());
        Ok(Self {
            pool,
            native_cache_dir,
            archive_store,
            #[cfg(test)]
            trusted_root_dir: None,
        })
    }
    pub async fn cached_native_descriptors(
        &self,
    ) -> Result<BTreeMap<String, Vec<u8>>, BundleRegistryError> {
        let rows = sqlx::query("SELECT d.prepared_digest, d.describe_pb FROM bundle_native_descriptor d JOIN installed_bundle ib ON ib.bundle_id = d.bundle_id WHERE d.prepared_digest = ib.prepared_digest AND d.abi_major = ? AND d.host_version = ?").bind(NATIVE_ABI_MAJOR).bind(crate::version::VERSION).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|r| Ok((r.try_get("prepared_digest")?, r.try_get("describe_pb")?)))
            .collect()
    }
    pub async fn cached_native_descriptor(
        &self,
        id: &str,
        dig: &str,
    ) -> Result<Option<Vec<u8>>, BundleRegistryError> {
        let row = sqlx::query("SELECT d.describe_pb FROM bundle_native_descriptor d JOIN installed_bundle ib ON ib.bundle_id = d.bundle_id WHERE d.bundle_id = ? AND d.prepared_digest = ? AND ib.prepared_digest = ? AND d.abi_major = ? AND d.host_version = ?").bind(id).bind(dig).bind(dig).bind(NATIVE_ABI_MAJOR).bind(crate::version::VERSION).fetch_optional(&self.pool).await?;
        row.map(|r| r.try_get("describe_pb").map_err(Into::into))
            .transpose()
    }
    pub async fn store_native_descriptor(
        &self,
        id: &str,
        dig: &str,
        pb: &[u8],
    ) -> Result<(), BundleRegistryError> {
        self.store_native_descriptors(&[(id, dig, pb)]).await
    }
    pub async fn store_native_descriptors(
        &self,
        entries: &[(&str, &str, &[u8])],
    ) -> Result<(), BundleRegistryError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut tx = begin_immediate(&self.pool).await?;
        for &(id, dig, pb) in entries {
            sqlx::query("INSERT INTO bundle_native_descriptor (bundle_id, prepared_digest, abi_major, host_version, describe_pb) SELECT ib.bundle_id, ib.prepared_digest, ?, ?, ? FROM installed_bundle ib WHERE ib.bundle_id = ? AND ib.prepared_digest = ? ON CONFLICT(bundle_id) DO UPDATE SET prepared_digest = excluded.prepared_digest, abi_major = excluded.abi_major, host_version = excluded.host_version, describe_pb = excluded.describe_pb").bind(NATIVE_ABI_MAJOR).bind(crate::version::VERSION).bind(pb).bind(id).bind(dig).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        checkpoint_wal_truncate(&self.pool).await;
        Ok(())
    }
    pub async fn generation(&self) -> Result<u64, BundleRegistryError> {
        decode_generation(
            sqlx::query_scalar(
                "SELECT generation FROM bundle_registry_generation WHERE singleton = 1",
            )
            .fetch_one(&self.pool)
            .await?,
        )
    }
    pub(crate) async fn profile_overrides(
        &self,
        profile: &str,
    ) -> Result<BundleProfileOverrides, BundleRegistryError> {
        let mut overrides = BundleProfileOverrides::default();
        for (id, enabled) in sqlx::query_as::<_, (String, bool)>(
            "SELECT bundle_id, 0 FROM bundle_profile_disabled WHERE profile = ?1
             UNION ALL
             SELECT bundle_id, 1 FROM bundle_profile_enabled WHERE profile = ?1",
        )
        .bind(profile)
        .fetch_all(&self.pool)
        .await?
        {
            if enabled {
                overrides.enabled.insert(id);
            } else {
                overrides.disabled.insert(id);
            }
        }
        Ok(overrides)
    }

    /// The bundles explicitly disabled in configuration profile `profile`.
    pub async fn disabled_bundle_ids(
        &self,
        profile: &str,
    ) -> Result<BTreeSet<String>, BundleRegistryError> {
        sqlx::query("SELECT bundle_id FROM bundle_profile_disabled WHERE profile = ?")
            .bind(profile)
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .map(|r| r.try_get("bundle_id").map_err(Into::into))
            .collect()
    }
    pub async fn set_bundle_enabled(
        &self,
        profile: &str,
        id: &str,
        enabled: bool,
    ) -> Result<u64, BundleRegistryError> {
        let mut tx = begin_immediate(&self.pool).await?;
        let cur = Self::generation_in(&mut tx).await?;
        let record = sqlx::query(LISTING_MISS_ROW)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
            .as_ref()
            .map(record_from_row_without_archive)
            .transpose()?;
        let default = record
            .as_ref()
            .and_then(|record| decode_record(record).ok())
            .map(|prepared| {
                prepared.bundles()[0]
                    .profile()
                    .is_none_or(|p| p.name == profile)
            });
        let (opted_in, opted_out): (bool, bool) = sqlx::query_as(
            "SELECT EXISTS (SELECT 1 FROM bundle_profile_enabled WHERE profile = ?1 AND bundle_id = ?2),
                    EXISTS (SELECT 1 FROM bundle_profile_disabled WHERE profile = ?1 AND bundle_id = ?2)",
        )
        .bind(profile)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        // Project bundles and unreadable user bundles have no known registry default.
        // Keep an explicit choice for them, including disabling a corrupt bundle.
        let unchanged = if let Some(default) = default {
            enabled == (!opted_out && (default || opted_in))
        } else {
            (opted_in, opted_out) == (enabled, !enabled)
        };
        if unchanged {
            tx.commit().await?;
            return Ok(cur);
        }
        for sql in [
            "DELETE FROM bundle_profile_enabled WHERE profile = ?1 AND bundle_id = ?2",
            "DELETE FROM bundle_profile_disabled WHERE profile = ?1 AND bundle_id = ?2",
        ] {
            sqlx::query(sql)
                .bind(profile)
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        if default != Some(enabled) {
            let sql = if enabled {
                "INSERT INTO bundle_profile_enabled(profile, bundle_id) VALUES (?1, ?2)"
            } else {
                "INSERT INTO bundle_profile_disabled(profile, bundle_id) VALUES (?1, ?2)"
            };
            sqlx::query(sql)
                .bind(profile)
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        let g = advance_generation(&mut tx, cur).await?;
        tx.commit().await?;
        checkpoint_wal_truncate(&self.pool).await;
        Ok(g)
    }

    pub(crate) async fn installed_summaries(
        &self,
    ) -> Result<(u64, BTreeMap<String, InstalledBundleSummary>), BundleRegistryError> {
        let snap = self.snapshot_with_catalogs().await?;
        let summaries = snap
            .bundles
            .into_iter()
            .map(|loaded| {
                let record = loaded.record;
                let bundle =
                    crate::bundle::without_native_library_payload(&loaded.prepared.bundles()[0]);
                (
                    record.bundle_id.clone(),
                    InstalledBundleSummary {
                        bundle_id: record.bundle_id,
                        version: record.version,
                        publisher: record.publisher,
                        source_digest: record.source_digest,
                        prepared_digest: record.prepared_digest,
                        trust_tier: loaded.trust_tier,
                        requires_official_replacement: record.trust_tier == TrustTier::Official,
                        archive_sha256: record.archive_sha256,
                        native_abi_major: native_abi_major(&bundle),
                        bundle,
                    },
                )
            })
            .collect();
        Ok((snap.generation, summaries))
    }

    pub async fn snapshot(&self) -> Result<BundleRegistrySnapshot, BundleRegistryError> {
        let mut tx = self.pool.begin().await?;
        let generation = Self::generation_in(&mut tx).await?;
        let rows = sqlx::query(PLAN_STATE_ROWS).fetch_all(&mut *tx).await?;
        tx.commit().await?;
        let (mut bundles, mut unreadable) = (Vec::with_capacity(rows.len()), Vec::new());
        for row in rows {
            let record = record_from_row_without_archive(&row)?;
            match decode_record(&record) {
                Ok(_) => bundles.push(record),
                Err(error) => unreadable.push(unreadable_record_ref(&record, &error)),
            }
        }
        Ok(BundleRegistrySnapshot {
            generation,
            bundles,
            unreadable,
        })
    }

    pub async fn snapshot_with_catalogs(
        &self,
    ) -> Result<LoadedBundleRegistrySnapshot, BundleRegistryError> {
        let (generation, bundles, unreadable) = self
            .verified_snapshot(
                None,
                std::convert::identity,
                #[cfg(test)]
                None,
            )
            .await?;
        Ok(LoadedBundleRegistrySnapshot {
            generation,
            bundles,
            unreadable,
        })
    }

    async fn verified_snapshot<T: Send + 'static>(
        &self,
        native_cache_dir: Option<PathBuf>,
        keep: fn(LoadedBundleRegistryRecord) -> T,
        #[cfg(test)] after_capture: Option<&(tokio::sync::Notify, tokio::sync::Notify)>,
    ) -> Result<(u64, Vec<T>, Vec<UnreadableBundleRegistryRecord>), BundleRegistryError> {
        let archive_lock = self.lock_archives(false).await?;
        let mut tx = self.pool.begin().await?;
        let generation = Self::generation_in(&mut tx).await?;
        let records = sqlx::query(INSTALLED_ROWS)
            .fetch_all(&mut *tx)
            .await?
            // Drop each row's large blobs as the owned record replaces it.
            .into_iter()
            .map(|row| record_from_row(&row))
            .collect::<Result<Vec<_>, _>>()?;
        tx.commit().await?;

        #[cfg(test)]
        if let Some((captured, resume)) = after_capture {
            captured.notify_one();
            resume.notified().await;
        }

        let verified = verify_records_parallel(
            records,
            self.archive_cache_dir().map(Path::to_path_buf),
            native_cache_dir,
            archive_lock,
            keep,
            #[cfg(test)]
            self.trusted_root_dir.clone(),
        )
        .await?;
        let (mut bundles, mut unreadable) = (Vec::with_capacity(verified.len()), Vec::new());
        for item in verified {
            match item {
                Ok(loaded) => bundles.push(loaded),
                Err(row) => unreadable.push(row),
            }
        }
        Ok((generation, bundles, unreadable))
    }

    pub async fn install(
        &self,
        resv: &[&str],
        pol: NamespaceInstallPolicy,
        cand: BundleInstallCandidate,
    ) -> Result<BundleInstallOutcome, BundleRegistryError> {
        self.install_with_provenance(resv, pol, cand, None).await
    }

    pub(crate) async fn install_with_provenance(
        &self,
        resv: &[&str],
        pol: NamespaceInstallPolicy,
        cand: BundleInstallCandidate,
        prov: Option<BundleInstallProvenance>,
    ) -> Result<BundleInstallOutcome, BundleRegistryError> {
        let mut outcomes = self
            .install_batch_with_provenance(resv, pol, vec![(cand, prov)])
            .await?;
        outcomes
            .pop()
            .ok_or_else(|| data_err("install batch returned no outcome"))
    }

    pub(crate) async fn plan_install_batch(
        &self,
        resv: &[&str],
        pol: NamespaceInstallPolicy,
        cands: &[BundleInstallCandidate],
    ) -> Result<Vec<BundleInstallPlan>, BundleRegistryError> {
        if cands.is_empty() {
            return Ok(Vec::new());
        }
        let decoded = cands
            .iter()
            .map(|cand| decode_candidate(resv, cand))
            .collect::<Result<Vec<_>, _>>()?;
        plan_registry_batch(
            self.read_plan_state().await?,
            pol,
            decoded
                .iter()
                .zip(cands)
                .map(|(bundle, cand)| (bundle, cand, false)),
            &[],
            false,
        )
    }

    pub(crate) async fn plan_install_batch_verified(
        &self,
        resv: &[&str],
        pol: NamespaceInstallPolicy,
        items: &[VerifiedInstallCandidate],
    ) -> Result<Vec<BundleInstallPlan>, BundleRegistryError> {
        let refs: Vec<_> = items.iter().collect();
        self.plan_install_batch_refs(resv, pol, &refs).await
    }

    pub async fn plan_install_batch_refs(
        &self,
        reserved_agents: &[&str],
        policy: NamespaceInstallPolicy,
        candidates: &[&VerifiedInstallCandidate],
    ) -> Result<Vec<BundleInstallPlan>, BundleRegistryError> {
        let items: Vec<_> = candidates
            .iter()
            .map(|&candidate| (candidate, false))
            .collect();
        self.plan_install_batch_checked(reserved_agents, policy, &items, &[], false)
            .await
    }

    pub fn plan_install_batch_empty(
        reserved_agents: &[&str],
        policy: NamespaceInstallPolicy,
        candidates: &[&VerifiedInstallCandidate],
    ) -> Result<Vec<BundleInstallPlan>, BundleRegistryError> {
        let items: Vec<_> = candidates
            .iter()
            .map(|&candidate| (candidate, false))
            .collect();
        Self::plan_install_batch_empty_checked(reserved_agents, policy, &items, &[], false)
    }

    /// The item flag denotes verified official provenance. Skipped bundles must
    /// retain their requested content and provenance and receive no plan entries.
    pub async fn plan_install_batch_checked(
        &self,
        reserved_agents: &[&str],
        policy: NamespaceInstallPolicy,
        items: &[(&VerifiedInstallCandidate, bool)],
        required_unchanged: &[RequiredUnchangedBundle],
        enforce_official_replacement: bool,
    ) -> Result<Vec<BundleInstallPlan>, BundleRegistryError> {
        if items.is_empty() && required_unchanged.is_empty() {
            return Ok(Vec::new());
        }
        let archive_lock = if required_unchanged.is_empty() {
            None
        } else {
            self.lock_archives(false).await?.map(Arc::new)
        };
        let mut tx = self.pool.begin().await?;
        let plans = plan_verified_batch(
            Self::load_plan_state_in_tx(&mut tx).await?,
            reserved_agents,
            policy,
            items,
            required_unchanged,
            enforce_official_replacement,
        )?;
        self.verify_required_provenance(&mut tx, required_unchanged, &archive_lock)
            .await?;
        tx.commit().await?;
        Ok(plans)
    }

    /// Applies the checked preview rules to a registry with no installed bundles.
    pub fn plan_install_batch_empty_checked(
        reserved_agents: &[&str],
        policy: NamespaceInstallPolicy,
        items: &[(&VerifiedInstallCandidate, bool)],
        required_unchanged: &[RequiredUnchangedBundle],
        enforce_official_replacement: bool,
    ) -> Result<Vec<BundleInstallPlan>, BundleRegistryError> {
        plan_verified_batch(
            LightweightPlanState::default(),
            reserved_agents,
            policy,
            items,
            required_unchanged,
            enforce_official_replacement,
        )
    }

    async fn read_plan_state(&self) -> Result<LightweightPlanState, BundleRegistryError> {
        let mut tx = self.pool.begin().await?;
        let state = Self::load_plan_state_in_tx(&mut tx).await?;
        tx.commit().await?;
        Ok(state)
    }

    async fn verify_required_provenance(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        required_unchanged: &[RequiredUnchangedBundle],
        archive_lock: &Option<Arc<File>>,
    ) -> Result<(), BundleRegistryError> {
        for req in required_unchanged {
            let Some(expected_archive_sha) = req.require_official_archive_sha256 else {
                continue;
            };
            // The plan state already checked both digests and the recorded tier in this transaction.
            let row = sqlx::query("SELECT * FROM installed_bundle WHERE bundle_id = ?")
                .bind(&req.bundle_id)
                .fetch_one(&mut **tx)
                .await?;
            let record = record_from_row(&row)?;
            let archive_dir = self.archive_cache_dir().map(Path::to_path_buf);
            let archive_lock = archive_lock.clone();
            #[cfg(test)]
            let trusted_root_dir = self.trusted_root_dir.clone();
            let verified = tokio::task::spawn_blocking(move || {
                let _archive_lock = archive_lock;
                record.archive_sha256 == Some(expected_archive_sha)
                    && stored_bundle_verifier(
                        #[cfg(test)]
                        trusted_root_dir.as_deref(),
                    )
                    .is_some_and(|verifier| {
                        record.verify_stored_trust_in(
                            archive_dir.as_deref(),
                            &verifier,
                            &OfficialPolicy::hya_official_bundles(),
                        ) == TrustTier::Official
                    })
            })
            .await
            .map_err(|e| data_err(format!("bundle verification worker failed: {e}")))?;
            if !verified {
                return Err(required_provenance_error(&req.bundle_id));
            }
        }
        Ok(())
    }

    pub(crate) async fn install_batch_verified(
        &self,
        resv: &[&str],
        pol: NamespaceInstallPolicy,
        items: Vec<(VerifiedInstallCandidate, Option<BundleInstallProvenance>)>,
    ) -> Result<Vec<BundleInstallOutcome>, BundleRegistryError> {
        self.install_batch_with_provenance_checked(resv, pol, items, false)
            .await
    }

    pub async fn install_batch_with_provenance_checked(
        &self,
        reserved_agents: &[&str],
        policy: NamespaceInstallPolicy,
        items: Vec<(VerifiedInstallCandidate, Option<BundleInstallProvenance>)>,
        enforce_official_replacement: bool,
    ) -> Result<Vec<BundleInstallOutcome>, BundleRegistryError> {
        self.install_batch_with_provenance_and_unchanged(
            reserved_agents,
            policy,
            items,
            &[],
            enforce_official_replacement,
        )
        .await
    }

    /// Checks skipped bundles in the write transaction. Outcomes correspond to
    /// incoming items only.
    pub async fn install_batch_with_provenance_and_unchanged(
        &self,
        reserved_agents: &[&str],
        policy: NamespaceInstallPolicy,
        items: Vec<(VerifiedInstallCandidate, Option<BundleInstallProvenance>)>,
        required_unchanged: &[RequiredUnchangedBundle],
        enforce_official_replacement: bool,
    ) -> Result<Vec<BundleInstallOutcome>, BundleRegistryError> {
        if items.is_empty() && required_unchanged.is_empty() {
            return Ok(Vec::new());
        }
        let mut validated = Vec::with_capacity(items.len());
        for (verified, prov) in items {
            check_reserved_agents(&verified.stripped_bundle, reserved_agents)?;
            validate_provenance(&verified.candidate, prov.as_ref())?;
            validated.push(ValidatedInstallItem {
                stripped: verified.stripped_bundle,
                cand: verified.candidate,
                prov,
            });
        }
        self.commit_validated_install_batch(
            policy,
            validated,
            required_unchanged,
            enforce_official_replacement,
        )
        .await
    }

    pub(crate) async fn install_batch_with_provenance(
        &self,
        resv: &[&str],
        pol: NamespaceInstallPolicy,
        items: Vec<(BundleInstallCandidate, Option<BundleInstallProvenance>)>,
    ) -> Result<Vec<BundleInstallOutcome>, BundleRegistryError> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let resv_owned: Vec<String> = resv.iter().map(|s| (*s).to_owned()).collect();
        let verified =
            tokio::task::spawn_blocking(move || -> Result<Vec<_>, BundleRegistryError> {
                let resv_refs: Vec<&str> = resv_owned.iter().map(String::as_str).collect();
                let validate_one = |(cand, prov): (
                    BundleInstallCandidate,
                    Option<BundleInstallProvenance>,
                )|
                 -> Result<_, BundleRegistryError> {
                    let inc = decode_candidate(&resv_refs, &cand)?;
                    let stripped = crate::bundle::without_native_library_payload(&inc);
                    Ok((
                        VerifiedInstallCandidate {
                            stripped_bundle: stripped,
                            candidate: cand,
                        },
                        prov,
                    ))
                };
                let workers = items.len().min(parallel_verify_workers());
                if workers <= 1 {
                    return items.into_iter().map(validate_one).collect();
                }
                type InstallItem = (BundleInstallCandidate, Option<BundleInstallProvenance>);
                let inputs: Vec<std::sync::Mutex<Option<InstallItem>>> = items
                    .into_iter()
                    .map(|it| std::sync::Mutex::new(Some(it)))
                    .collect();
                let outputs: Vec<std::sync::Mutex<Option<Result<_, BundleRegistryError>>>> = (0
                    ..inputs.len())
                    .map(|_| std::sync::Mutex::new(None))
                    .collect();
                let next = AtomicUsize::new(0);
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        let next = &next;
                        let inputs = &inputs;
                        let outputs = &outputs;
                        let validate_one = &validate_one;
                        scope.spawn(move || {
                            loop {
                                let idx = next.fetch_add(1, Ordering::Relaxed);
                                let Some(slot) = inputs.get(idx) else {
                                    break;
                                };
                                let Some(item) = slot
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .take()
                                else {
                                    continue;
                                };
                                *outputs[idx]
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                                    Some(validate_one(item));
                            }
                        });
                    }
                });
                outputs
                    .into_iter()
                    .filter_map(|cell| {
                        cell.into_inner()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                    })
                    .collect()
            })
            .await
            .map_err(|e| data_err(format!("bundle validation worker failed: {e}")))??;

        self.install_batch_with_provenance_checked(resv, pol, verified, false)
            .await
    }

    async fn commit_validated_install_batch(
        &self,
        pol: NamespaceInstallPolicy,
        validated: Vec<ValidatedInstallItem>,
        required_unchanged: &[RequiredUnchangedBundle],
        enforce_official_replacement: bool,
    ) -> Result<Vec<BundleInstallOutcome>, BundleRegistryError> {
        let archive_lock = self.lock_archives(false).await?.map(Arc::new);
        let mut tx = begin_immediate(&self.pool).await?;
        let mut state = match Self::load_plan_state_in_tx(&mut tx).await {
            Ok(s) => s,
            Err(e) => return refuse(tx, e).await,
        };
        let initial_generation = state.generation;
        let mut requested = match required_batch_members(&state, required_unchanged) {
            Ok(requested) => requested,
            Err(e) => return refuse(tx, e).await,
        };

        struct PlannedItem {
            stripped: Bundle,
            cand: BundleInstallCandidate,
            prov: Option<BundleInstallProvenance>,
            plan: BundleInstallPlan,
            needs_write: bool,
        }

        let mut planned = Vec::with_capacity(validated.len());
        let mut write_count = 0usize;
        let mut removed_or_replaced = false;
        for item in validated {
            let plan =
                match plan_registry_step(&mut state, pol, &item.stripped, &item.cand.source_digest)
                {
                    Ok(p) => p,
                    Err(e) => return refuse(tx, e).await,
                };
            let bid = &item.stripped.identity().id;
            if let Err(e) =
                record_batch_member(&mut requested, bid, &item.cand.prepared_digest, &plan)
            {
                return refuse(tx, e).await;
            }
            let needs_write = plan.action != BundleInstallAction::Unchanged
                || !plan.displaced.is_empty()
                || match &item.prov {
                    Some(p) => {
                        !provenance_already_recorded(
                            &mut tx,
                            bid,
                            &state.bundles[bid],
                            &item.cand,
                            p,
                            self.archive_cache_dir(),
                        )
                        .await?
                    }
                    None => false,
                };
            if needs_write
                && let Err(e) = check_required_member_replacement(required_unchanged, bid)
            {
                return refuse(tx, e).await;
            }
            if enforce_official_replacement
                && needs_write
                && let Err(e) = check_official_replacement(
                    &state,
                    bid,
                    &plan,
                    item.prov
                        .as_ref()
                        .is_some_and(|p| p.trust_tier() == TrustTier::Official),
                )
            {
                return refuse(tx, e).await;
            }
            removed_or_replaced |= needs_write
                && (plan.action != BundleInstallAction::Install || !plan.displaced.is_empty());
            for loser in &plan.displaced {
                state.bundles.remove(loser);
            }
            if needs_write {
                if let Some(previous) = state.bundles.get(bid) {
                    let previous_profile = previous.bundle.profile().map(|p| p.name.as_str());
                    if previous_profile != item.stripped.profile().map(|p| p.name.as_str()) {
                        // Discard overrides that repeated the previous manifest default.
                        sqlx::query("DELETE FROM bundle_profile_enabled WHERE bundle_id = ?1 AND (?2 IS NULL OR profile = ?2)")
                            .bind(bid)
                            .bind(previous_profile)
                            .execute(&mut *tx)
                            .await?;
                        sqlx::query("DELETE FROM bundle_profile_disabled WHERE bundle_id = ?1 AND profile <> ?2")
                            .bind(bid)
                            .bind(previous_profile)
                            .execute(&mut *tx)
                            .await?;
                    }
                }
                write_count += 1;
                let id = item.stripped.identity();
                let (trust_tier, archive_sha256, sigstore_bundle_json) = match &item.prov {
                    Some(p) => (
                        p.trust_tier,
                        Some(p.archive_sha256),
                        Some(p.sigstore_bundle_json.clone()),
                    ),
                    None => (TrustTier::Local, None, None),
                };
                state.bundles.insert(
                    id.id.clone(),
                    PlanStateRow {
                        source_digest: item.cand.source_digest,
                        prepared_digest: item.cand.prepared_digest.clone(),
                        archive: PlanArchive::Pending,
                        trust_tier,
                        archive_sha256,
                        sigstore_bundle_json,
                        bundle: item.stripped.clone(),
                    },
                );
            }
            planned.push(PlannedItem {
                stripped: item.stripped,
                cand: item.cand,
                prov: item.prov,
                plan,
                needs_write,
            });
        }

        if let Err(e) = validate_batch_state(&state, &requested) {
            return refuse(tx, e).await;
        }

        if let Err(e) = self
            .verify_required_provenance(&mut tx, required_unchanged, &archive_lock)
            .await
        {
            return refuse(tx, e).await;
        }

        if write_count == 0 {
            tx.commit().await?;
            return Ok(vec![
                BundleInstallOutcome::Unchanged {
                    generation: initial_generation,
                };
                planned.len()
            ]);
        }

        let archive_cache_dir = self.archive_cache_dir().map(Path::to_path_buf);
        let disk_worker_lock = archive_lock.clone();
        let prepared_writes: Result<Vec<_>, BundleRegistryError> =
            tokio::task::spawn_blocking(move || {
                let _archive_lock = disk_worker_lock;
                let prepare_one = |item: PlannedItem| -> Result<_, BundleRegistryError> {
                    if !item.needs_write {
                        return Ok((item.plan, None));
                    }
                    let is_native =
                        crate::bundle::native_library_identity(&item.stripped).is_some();
                    let (archive_sha256, sigstore_bundle_json, signed_archive, trust_tier) =
                        match item.prov {
                            Some(p) => {
                                let sha = p.archive_sha256;
                                let sig = p.sigstore_bundle_json.clone();
                                let tier = p.trust_tier;
                                let inline = p
                                    .into_archive_for_storage(archive_cache_dir.as_deref())
                                    .map_err(data_err)?;
                                (Some(sha), Some(sig), inline, tier)
                            }
                            None => (None, None, None, TrustTier::Local),
                        };
                    let id = item.stripped.identity();
                    let record = BundleRegistryRecord {
                        bundle_id: id.id.clone(),
                        version: id.version.clone(),
                        publisher: id.publisher.clone(),
                        source_digest: item.cand.source_digest,
                        prepared_digest: item.cand.prepared_digest,
                        prepared_bytes: item.cand.prepared_bytes,
                        installed_at: item.cand.installed_at,
                        trust_tier,
                        archive_sha256,
                        sigstore_bundle_json,
                        signed_archive,
                    };
                    Ok((item.plan, Some((record, is_native, item.stripped))))
                };
                let workers = write_count.min(parallel_verify_workers());
                if workers <= 1 {
                    return planned.into_iter().map(prepare_one).collect();
                }
                let inputs: Vec<std::sync::Mutex<Option<PlannedItem>>> = planned
                    .into_iter()
                    .map(|it| std::sync::Mutex::new(Some(it)))
                    .collect();
                let outputs: Vec<std::sync::Mutex<Option<Result<_, BundleRegistryError>>>> = (0
                    ..inputs.len())
                    .map(|_| std::sync::Mutex::new(None))
                    .collect();
                let next = AtomicUsize::new(0);
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        let next = &next;
                        let inputs = &inputs;
                        let outputs = &outputs;
                        let prepare_one = &prepare_one;
                        scope.spawn(move || {
                            loop {
                                let idx = next.fetch_add(1, Ordering::Relaxed);
                                let Some(slot) = inputs.get(idx) else {
                                    break;
                                };
                                let Some(item) = slot
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .take()
                                else {
                                    continue;
                                };
                                *outputs[idx]
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                                    Some(prepare_one(item));
                            }
                        });
                    }
                });
                outputs
                    .into_iter()
                    .filter_map(|cell| {
                        cell.into_inner()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                    })
                    .collect()
            })
            .await
            .map_err(|e| data_err(format!("bundle install disk worker failed: {e}")))?;
        let prepared_writes = match prepared_writes {
            Ok(writes) => writes,
            Err(e) => return refuse(tx, e).await,
        };

        let mut actions = Vec::with_capacity(prepared_writes.len());
        let mut native_writes = Vec::new();
        for (plan, record) in prepared_writes {
            let needs_write = record.is_some();
            if let Some((record, is_native, stripped)) = record {
                if is_native {
                    native_writes.push((
                        record.bundle_id.clone(),
                        record.prepared_digest.clone(),
                        record.prepared_bytes.clone(),
                    ));
                }
                for loser in &plan.displaced {
                    delete_bundle_rows(&mut tx, loser).await?;
                }
                write_registry_record(&mut tx, record, &stripped).await?;
            }
            actions.push((plan.action, needs_write));
        }

        let generation = advance_generation(&mut tx, initial_generation).await?;
        tx.commit().await?;
        drop(archive_lock);
        let native_publication = if native_writes.is_empty() {
            Ok(())
        } else {
            let native_cache_dir = self.native_cache_dir.clone();
            tokio::task::spawn_blocking(move || {
                for (bundle_id, digest, bytes) in native_writes {
                    PreparedCatalog::decode(&bytes, &digest)
                        .map_err(|e| e.to_string())
                        .and_then(|prep| {
                            extract_native_library(&native_cache_dir, &prep.bundles()[0])
                        })
                        .map_err(|e| data_err(format!(
                            "bundle install committed but native extraction for {bundle_id} failed: {e}"
                        )))?;
                }
                Ok(())
            })
            .await
            .map_err(|e| data_err(format!("bundle install committed but native extraction worker failed: {e}")))
            .flatten()
        };
        checkpoint_wal_truncate(&self.pool).await;
        if removed_or_replaced {
            self.reclaim_after_commit().await;
        }
        native_publication?;
        Ok(actions
            .into_iter()
            .map(|(action, needs_write)| {
                if !needs_write {
                    BundleInstallOutcome::Unchanged { generation }
                } else if action == BundleInstallAction::Install {
                    BundleInstallOutcome::Installed { generation }
                } else {
                    BundleInstallOutcome::Replaced { generation }
                }
            })
            .collect())
    }

    pub(crate) async fn stage_native_for_abi(
        &self,
        exp_gen: u64,
        resv: &[&str],
        reps: Vec<(BundleInstallCandidate, Option<BundleInstallProvenance>)>,
    ) -> Result<StagedNativeAbi, BundleRegistryError> {
        let archive_lock = self.lock_archives(false).await?;
        let mut tx = begin_immediate(&self.pool).await?;
        let snap = Self::snapshot_from_transaction(&mut tx).await?;
        if snap.generation != exp_gen {
            return refuse(
                tx,
                data_err("installed bundles changed during update; retry hya update"),
            )
            .await;
        }
        let mut cat: BTreeMap<_, _> = snap
            .bundles
            .iter()
            .map(|l| (l.record.bundle_id.clone(), l.prepared.bundles()[0].clone()))
            .collect();
        let mut recs: BTreeMap<_, _> = snap
            .bundles
            .into_iter()
            .map(|l| (l.record.bundle_id.clone(), l.record))
            .collect();
        let (mut staged, mut previous) = (Vec::new(), Vec::new());
        for (cand, prov) in reps {
            validate_provenance(&cand, prov.as_ref())?;
            let inc = decode_candidate(resv, &cand)?;
            let id = inc.identity();
            let old = cat
                .get(&id.id)
                .filter(|old| {
                    inc.runtime().is_some_and(|rt| {
                        matches!(
                            rt.kind,
                            PreparedRuntimeKind::Native | PreparedRuntimeKind::Js
                        )
                    }) && is_native(old)
                        && old.identity().publisher == id.publisher
                        && !is_downgrade(&id.version, &old.identity().version)
                })
                .cloned();
            let rec = recs.remove(&id.id).filter(|r| {
                r.trust_tier != TrustTier::Official
                    || prov
                        .as_ref()
                        .is_some_and(|p| p.trust_tier() == TrustTier::Official)
            });
            let (Some(old), Some(rec)) = (old, rec) else {
                return refuse(
                    tx,
                    data_err(format!("invalid native ABI replacement for {}", id.id)),
                )
                .await;
            };
            previous.push((rec, old));
            cat.insert(id.id.clone(), inc.clone());
            staged.push((inc, cand, prov));
        }
        validate_install_catalog(cat.values(), None, &[], None)?;
        for (inc, cand, prov) in staged {
            let _ = extract_native_library(&self.native_cache_dir, &inc);
            let (archive_sha256, sigstore_bundle_json, signed_archive, trust_tier) = match prov {
                Some(p) => {
                    let sha = p.archive_sha256;
                    let sig = p.sigstore_bundle_json.clone();
                    let tier = p.trust_tier;
                    let inline = match p.into_archive_for_storage(self.archive_cache_dir()) {
                        Ok(inline) => inline,
                        Err(e) => return refuse(tx, data_err(e)).await,
                    };
                    (Some(sha), Some(sig), inline, tier)
                }
                None => (None, None, None, TrustTier::Local),
            };
            let id = inc.identity();
            let record = BundleRegistryRecord {
                bundle_id: id.id.clone(),
                version: id.version.clone(),
                publisher: id.publisher.clone(),
                source_digest: cand.source_digest,
                prepared_digest: cand.prepared_digest,
                prepared_bytes: cand.prepared_bytes,
                installed_at: cand.installed_at,
                trust_tier,
                archive_sha256,
                sigstore_bundle_json,
                signed_archive,
            };
            write_registry_record(&mut tx, record, &inc).await?;
        }
        let generation = advance_generation(&mut tx, snap.generation).await?;
        Ok(StagedNativeAbi {
            pool: self.pool.clone(),
            transaction: tx,
            rollback: NativeAbiRollback {
                generation,
                previous,
                _archive_lock: archive_lock,
            },
        })
    }

    /// Commits planned bundle replacements (ABI v3 native replacements and optional official
    /// profile/bundle co-upgrades) in a single short `BEGIN IMMEDIATE` transaction with CAS on
    /// `exp_gen`. Returns a serializable rollback snapshot for `update-preflight --rollback`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn commit_update_replacements(
        &self,
        exp_gen: u64,
        resv: &[&str],
        reps: Vec<(BundleInstallCandidate, Option<BundleInstallProvenance>)>,
        allow_non_native: bool,
        defer_archive_gc: bool,
    ) -> Result<UpdateRegistryRollback, BundleRegistryError> {
        match self
            .commit_update_replacements_with_hook(
                exp_gen,
                resv,
                reps,
                allow_non_native,
                defer_archive_gc,
                |_| Ok::<(), std::convert::Infallible>(()),
                || {},
            )
            .await?
        {
            Ok(rb) => Ok(rb),
            Err(never) => match never {},
        }
    }

    /// Variant of [`Self::commit_update_replacements`] that runs `before_commit` with the
    /// complete [`UpdateRegistryRollback`] snapshot while the `BEGIN IMMEDIATE` SQLite
    /// transaction is still open. If `before_commit` returns `Err(e)`, the transaction is rolled
    /// back without advancing generation and `Ok(Err(e))` is returned. If `tx.commit()` fails
    /// after `before_commit` succeeded, `on_commit_failed` is invoked before returning the error.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn commit_update_replacements_with_hook<E>(
        &self,
        exp_gen: u64,
        resv: &[&str],
        reps: Vec<(BundleInstallCandidate, Option<BundleInstallProvenance>)>,
        allow_non_native: bool,
        defer_archive_gc: bool,
        before_commit: impl FnOnce(&UpdateRegistryRollback) -> Result<(), E>,
        on_commit_failed: impl FnOnce(),
    ) -> Result<Result<UpdateRegistryRollback, E>, BundleRegistryError> {
        use base64::Engine as _;

        let _archive_lock = self.lock_archives(false).await?;
        let mut tx = begin_immediate(&self.pool).await?;
        let snap = Self::snapshot_from_transaction(&mut tx).await?;
        if snap.generation != exp_gen {
            return refuse(
                tx,
                data_err("installed bundles changed during update; retry hya update"),
            )
            .await;
        }
        let mut cat: BTreeMap<_, _> = snap
            .bundles
            .iter()
            .map(|l| (l.record.bundle_id.clone(), l.prepared.bundles()[0].clone()))
            .collect();
        let mut recs: BTreeMap<_, _> = snap
            .bundles
            .into_iter()
            .map(|l| (l.record.bundle_id.clone(), l.record))
            .collect();
        let (mut staged, mut previous, mut inserted_ids) = (Vec::new(), Vec::new(), Vec::new());
        for (cand, prov) in reps {
            validate_provenance(&cand, prov.as_ref())?;
            let inc = decode_candidate(resv, &cand)?;
            let id = inc.identity();
            if let Some(old) = cat.get(&id.id).cloned() {
                let kind_ok = if allow_non_native {
                    true
                } else {
                    inc.runtime().is_some_and(|rt| {
                        matches!(
                            rt.kind,
                            PreparedRuntimeKind::Native | PreparedRuntimeKind::Js
                        )
                    }) && is_native(&old)
                };
                let publisher_ok = old.identity().publisher == id.publisher
                    && !is_downgrade(&id.version, &old.identity().version);
                let rec = recs.remove(&id.id).filter(|r| {
                    r.trust_tier != TrustTier::Official
                        || prov
                            .as_ref()
                            .is_some_and(|p| p.trust_tier() == TrustTier::Official)
                });
                let Some(rec) = rec.filter(|_| kind_ok && publisher_ok) else {
                    return refuse(
                        tx,
                        data_err(format!("invalid bundle update replacement for {}", id.id)),
                    )
                    .await;
                };
                previous.push(SavedRegistryRecord {
                    bundle_id: rec.bundle_id,
                    version: rec.version,
                    publisher: rec.publisher,
                    source_digest_hex: hex::encode(rec.source_digest),
                    trust_tier: trust_tier_label(rec.trust_tier).to_owned(),
                    archive_sha256_hex: rec.archive_sha256.map(hex::encode),
                    sigstore_bundle_json: rec.sigstore_bundle_json,
                    signed_archive_b64: rec
                        .signed_archive
                        .as_ref()
                        .map(|b| base64::engine::general_purpose::STANDARD.encode(b)),
                    prepared_digest: rec.prepared_digest,
                    prepared_bytes_b64: base64::engine::general_purpose::STANDARD
                        .encode(&rec.prepared_bytes),
                    installed_at: rec.installed_at,
                });
            } else if allow_non_native {
                inserted_ids.push(id.id.clone());
            } else {
                return refuse(
                    tx,
                    data_err(format!("invalid native ABI replacement for {}", id.id)),
                )
                .await;
            }
            cat.insert(id.id.clone(), inc.clone());
            staged.push((inc, cand, prov));
        }
        validate_install_catalog(cat.values(), None, &[], None)?;
        for (inc, cand, prov) in staged {
            let _ = extract_native_library(&self.native_cache_dir, &inc);
            let (archive_sha256, sigstore_bundle_json, signed_archive, trust_tier) = match prov {
                Some(p) => {
                    let sha = p.archive_sha256;
                    let sig = p.sigstore_bundle_json.clone();
                    let tier = p.trust_tier;
                    let inline = match p.into_archive_for_storage(self.archive_cache_dir()) {
                        Ok(inline) => inline,
                        Err(e) => return refuse(tx, data_err(e)).await,
                    };
                    (Some(sha), Some(sig), inline, tier)
                }
                None => (None, None, None, TrustTier::Local),
            };
            let id = inc.identity();
            let record = BundleRegistryRecord {
                bundle_id: id.id.clone(),
                version: id.version.clone(),
                publisher: id.publisher.clone(),
                source_digest: cand.source_digest,
                prepared_digest: cand.prepared_digest,
                prepared_bytes: cand.prepared_bytes,
                installed_at: cand.installed_at,
                trust_tier,
                archive_sha256,
                sigstore_bundle_json,
                signed_archive,
            };
            write_registry_record(&mut tx, record, &inc).await?;
        }
        let previous_commit_id = read_registry_identity_in(&mut tx)
            .await?
            .map(|(_, c)| c)
            .filter(|c| !c.is_empty());
        let (committed_generation, registry_id, commit_id) =
            advance_generation_with_identity(&mut tx, snap.generation).await?;
        let rollback = UpdateRegistryRollback {
            committed_generation,
            previous,
            inserted_ids,
            registry_id: Some(registry_id),
            commit_id: Some(commit_id),
            previous_commit_id,
            active_release_target: None,
            previous_release_target: None,
        };
        if let Err(err) = before_commit(&rollback) {
            let _ = tx.rollback().await;
            return Ok(Err(err));
        }
        if let Err(err) = tx.commit().await {
            on_commit_failed();
            return Err(err.into());
        }
        checkpoint_wal_truncate(&self.pool).await;
        drop(_archive_lock);
        if !defer_archive_gc {
            self.reclaim_after_commit().await;
        }
        Ok(Ok(rollback))
    }

    /// Restores a serializable [`UpdateRegistryRollback`] snapshot using a short CAS transaction
    /// and returns the inverse snapshot needed to compensate if a subsequent step fails.
    pub(crate) async fn rollback_update_plan(
        &self,
        rollback: &UpdateRegistryRollback,
    ) -> Result<UpdateRegistryRollback, BundleRegistryError> {
        match self.rollback_update_plan_checked(rollback).await? {
            RollbackApplyOutcome::Restored(inv) => Ok(inv),
            RollbackApplyOutcome::RegistryIdentityMismatch { expected, actual } => {
                Err(data_err(format!(
                    "rollback snapshot belongs to bundle registry {expected}, not active registry {actual}"
                )))
            }
            RollbackApplyOutcome::CommitIdentityMismatch {
                expected,
                actual,
                expected_generation,
                actual_generation,
                history_commit,
            } => {
                if actual_generation > expected_generation {
                    Err(data_err(format!(
                        "rollback snapshot commit {expected} (gen {expected_generation}) is not an ancestor of active registry commit {actual} (gen {actual_generation}); history at gen {expected_generation}: {}",
                        history_commit.as_deref().unwrap_or("none")
                    )))
                } else {
                    Err(data_err(format!(
                        "rollback snapshot commit {expected} (gen {expected_generation}) does not match active registry commit {actual} (gen {actual_generation})"
                    )))
                }
            }
            RollbackApplyOutcome::GenerationMismatch { .. } => Err(data_err(
                "installed bundles changed after update commit; refusing to overwrite concurrent changes",
            )),
        }
    }

    /// Restores a serializable [`UpdateRegistryRollback`] snapshot using a short CAS transaction,
    /// explicitly distinguishing a CAS generation mismatch from decode/SQLite/I/O errors.
    pub(crate) async fn rollback_update_plan_checked(
        &self,
        rollback: &UpdateRegistryRollback,
    ) -> Result<RollbackApplyOutcome, BundleRegistryError> {
        use base64::Engine as _;

        let mut decoded = Vec::with_capacity(rollback.previous.len());
        for saved in &rollback.previous {
            let source_vec = hex::decode(&saved.source_digest_hex)
                .map_err(|e| data_err(format!("invalid source_digest in rollback: {e}")))?;
            let source_digest: [u8; 32] = source_vec
                .try_into()
                .map_err(|_| data_err("invalid source_digest length in rollback"))?;
            let archive_sha256 = match &saved.archive_sha256_hex {
                Some(h) => {
                    let v = hex::decode(h).map_err(|e| {
                        data_err(format!("invalid archive_sha256 in rollback: {e}"))
                    })?;
                    Some(
                        v.try_into()
                            .map_err(|_| data_err("invalid archive_sha256 length in rollback"))?,
                    )
                }
                None => None,
            };
            let signed_archive = match &saved.signed_archive_b64 {
                Some(b64) => Some(
                    base64::engine::general_purpose::STANDARD
                        .decode(b64)
                        .map_err(|e| {
                            data_err(format!("invalid signed_archive in rollback: {e}"))
                        })?,
                ),
                None => None,
            };
            let prepared_bytes = base64::engine::general_purpose::STANDARD
                .decode(&saved.prepared_bytes_b64)
                .map_err(|e| data_err(format!("invalid prepared_bytes in rollback: {e}")))?;
            let trust_tier = match saved.trust_tier.as_str() {
                "official" => TrustTier::Official,
                "verified" => TrustTier::Verified,
                _ => TrustTier::Local,
            };
            let prepared = PreparedCatalog::decode(&prepared_bytes, &saved.prepared_digest)
                .map_err(|e| {
                    data_err(format!("decode rollback bundle {}: {e}", saved.bundle_id))
                })?;
            let [bundle] = prepared.bundles() else {
                return Err(data_err(format!(
                    "rollback bundle {} did not contain one bundle",
                    saved.bundle_id
                )));
            };
            let bundle = bundle.clone();
            let rec = BundleRegistryRecord {
                bundle_id: saved.bundle_id.clone(),
                version: saved.version.clone(),
                publisher: saved.publisher.clone(),
                source_digest,
                trust_tier,
                archive_sha256,
                sigstore_bundle_json: saved.sigstore_bundle_json.clone(),
                signed_archive,
                prepared_digest: saved.prepared_digest.clone(),
                prepared_bytes,
                installed_at: saved.installed_at,
            };
            decoded.push((rec, bundle));
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut tx = loop {
            match begin_immediate(&self.pool).await {
                Err(BundleRegistryError::BundleRegistryBusy) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                res => break res?,
            }
        };
        let actual_identity = read_registry_identity_in(&mut tx).await?;
        if let Some(expected_id) = rollback.registry_id.as_deref() {
            let actual_id = actual_identity
                .as_ref()
                .map(|(id, _)| id.as_str())
                .unwrap_or("uninitialized");
            if actual_id != expected_id {
                let _ = tx.rollback().await;
                return Ok(RollbackApplyOutcome::RegistryIdentityMismatch {
                    expected: expected_id.to_owned(),
                    actual: actual_id.to_owned(),
                });
            }
        }
        let actual_generation = Self::generation_in(&mut tx).await?;
        if let Some(expected_commit) = rollback.commit_id.as_deref() {
            let actual_commit = actual_identity
                .as_ref()
                .map(|(_, c)| c.as_str())
                .unwrap_or("");
            if actual_generation > rollback.committed_generation {
                let hist_commit =
                    commit_id_at_generation_conn(&mut tx, rollback.committed_generation).await?;
                let _ = tx.rollback().await;
                if hist_commit.as_deref() == Some(expected_commit) {
                    return Ok(RollbackApplyOutcome::GenerationMismatch {
                        expected: rollback.committed_generation,
                        actual: actual_generation,
                    });
                }
                return Ok(RollbackApplyOutcome::CommitIdentityMismatch {
                    expected: expected_commit.to_owned(),
                    actual: if actual_commit.is_empty() {
                        "uninitialized".to_owned()
                    } else {
                        actual_commit.to_owned()
                    },
                    expected_generation: rollback.committed_generation,
                    actual_generation,
                    history_commit: hist_commit.filter(|c| !c.is_empty()),
                });
            }
            if actual_generation < rollback.committed_generation || actual_commit != expected_commit
            {
                let _ = tx.rollback().await;
                return Ok(RollbackApplyOutcome::CommitIdentityMismatch {
                    expected: expected_commit.to_owned(),
                    actual: if actual_commit.is_empty() {
                        "uninitialized".to_owned()
                    } else {
                        actual_commit.to_owned()
                    },
                    expected_generation: rollback.committed_generation,
                    actual_generation,
                    history_commit: None,
                });
            }
        } else if actual_generation != rollback.committed_generation {
            let _ = tx.rollback().await;
            return Ok(RollbackApplyOutcome::GenerationMismatch {
                expected: rollback.committed_generation,
                actual: actual_generation,
            });
        }
        let cur_snap = Self::snapshot_from_transaction(&mut tx).await?;
        let mut cur_recs: BTreeMap<_, _> = cur_snap
            .bundles
            .into_iter()
            .map(|l| (l.record.bundle_id.clone(), l.record))
            .collect();
        let save_record = |rec: BundleRegistryRecord| SavedRegistryRecord {
            bundle_id: rec.bundle_id,
            version: rec.version,
            publisher: rec.publisher,
            source_digest_hex: hex::encode(rec.source_digest),
            trust_tier: trust_tier_label(rec.trust_tier).to_owned(),
            archive_sha256_hex: rec.archive_sha256.map(hex::encode),
            sigstore_bundle_json: rec.sigstore_bundle_json,
            signed_archive_b64: rec
                .signed_archive
                .as_ref()
                .map(|b| base64::engine::general_purpose::STANDARD.encode(b)),
            prepared_digest: rec.prepared_digest,
            prepared_bytes_b64: base64::engine::general_purpose::STANDARD
                .encode(&rec.prepared_bytes),
            installed_at: rec.installed_at,
        };
        let mut inverse_previous = Vec::new();
        let mut inverse_inserted_ids = Vec::new();
        for id in &rollback.inserted_ids {
            if let Some(rec) = cur_recs.remove(id) {
                inverse_previous.push(save_record(rec));
            }
            let _ = delete_bundle_rows(&mut tx, id).await?;
        }
        for (rec, bundle) in decoded {
            if let Some(existing) = cur_recs.remove(&rec.bundle_id) {
                inverse_previous.push(save_record(existing));
            } else {
                inverse_inserted_ids.push(rec.bundle_id.clone());
            }
            write_registry_record(&mut tx, rec, &bundle).await?;
        }
        let previous_commit_id = actual_identity
            .as_ref()
            .map(|(_, c)| c.clone())
            .filter(|c| !c.is_empty());
        let (committed_generation, actual_registry_id, commit_id) =
            advance_generation_with_identity(&mut tx, rollback.committed_generation).await?;
        tx.commit().await?;
        checkpoint_wal_truncate(&self.pool).await;
        Ok(RollbackApplyOutcome::Restored(UpdateRegistryRollback {
            committed_generation,
            previous: inverse_previous,
            inserted_ids: inverse_inserted_ids,
            registry_id: Some(actual_registry_id),
            commit_id: Some(commit_id),
            previous_commit_id,
            active_release_target: None,
            previous_release_target: None,
        }))
    }

    pub async fn plan_install(
        &self,
        resv: &[&str],
        pol: NamespaceInstallPolicy,
        cand: &BundleInstallCandidate,
    ) -> Result<BundleInstallPlan, BundleRegistryError> {
        let mut plans = self
            .plan_install_batch(resv, pol, std::slice::from_ref(cand))
            .await?;
        plans
            .pop()
            .ok_or_else(|| data_err("plan install batch returned no plan"))
    }

    pub async fn uninstall(&self, id: &str) -> Result<BundleUninstallOutcome, BundleRegistryError> {
        let mut tx = begin_immediate(&self.pool).await?;
        let state = match Self::load_plan_state_in_tx(&mut tx).await {
            Ok(s) => s,
            Err(e) => return refuse(tx, e).await,
        };
        if !state.bundles.contains_key(id) && !state.unreadable.contains_key(id) {
            return refuse(
                tx,
                BundleRegistryError::BundleNotFound {
                    bundle_id: id.into(),
                },
            )
            .await;
        }
        let profile = state
            .bundles
            .get(id)
            .and_then(|r| r.bundle.profile())
            .cloned();
        let rem: Vec<_> = state
            .bundles
            .iter()
            .filter(|(bundle_id, _)| bundle_id.as_str() != id)
            .map(|(_, r)| r.bundle.clone())
            .collect();
        if !rem.is_empty()
            && let Err(e) = BundleCatalog::from_prepared(&rem)
        {
            return refuse(tx, e.into()).await;
        }
        if delete_bundle_rows(&mut tx, id).await? != 1 {
            return Err(data_err("bundle registry uninstall row is missing"));
        }
        let generation = advance_generation(&mut tx, state.generation).await?;
        tx.commit().await?;
        checkpoint_wal_truncate(&self.pool).await;
        self.reclaim_after_commit().await;
        Ok(BundleUninstallOutcome::Removed {
            generation,
            profile,
        })
    }

    async fn lock_archives(&self, exclusive: bool) -> Result<Option<File>, BundleRegistryError> {
        let Some(store) = &self.archive_store else {
            return Ok(None);
        };
        let path = store.lock_path.clone();
        tokio::task::spawn_blocking(move || {
            let mut options = File::options();
            options.read(true).write(true).create(true).truncate(false);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
            }
            let file = options
                .open(&path)
                .and_then(|file| {
                    if exclusive {
                        file.lock()?;
                    } else {
                        file.lock_shared()?;
                    }
                    Ok(file)
                })
                .map_err(|e| data_err(format!("lock archive store {}: {e}", path.display())))?;
            Ok(Some(file))
        })
        .await
        .map_err(|e| data_err(format!("archive lock worker failed: {e}")))?
    }

    pub(crate) async fn reclaim_unreferenced_archives(&self) -> Result<(), BundleRegistryError> {
        let active_prefix = std::env::current_exe()
            .and_then(|p| p.canonicalize())
            .ok()
            .and_then(|exe| crate::install_layout::resolve_install_prefix(&exe).ok());
        self.reclaim_unreferenced_archives_for_prefix(active_prefix.as_deref())
            .await
    }

    /// Reclaims unreferenced `<sha256>.hyabundle` cache files unless another release under
    /// `prefix` currently holds an active `.lease` (so draining `$G_old` daemons never lose
    /// signed archive verification files).
    pub(crate) async fn reclaim_unreferenced_archives_for_prefix(
        &self,
        prefix: Option<&Path>,
    ) -> Result<(), BundleRegistryError> {
        if let Some(p) = prefix
            && crate::install_layout::has_other_active_release_leases(p)
        {
            tracing::debug!(
                prefix = %p.display(),
                "deferring unreferenced bundle archive GC while another release lease is active"
            );
            return Ok(());
        }
        let Some(dir) = self.archive_cache_dir().map(Path::to_path_buf) else {
            return Ok(());
        };
        let lock = self.lock_archives(true).await?;
        let referenced: BTreeSet<_> = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT DISTINCT archive_sha256 FROM installed_bundle WHERE archive_sha256 IS NOT NULL AND signed_archive IS NULL"
        ).fetch_all(&self.pool).await?.into_iter()
            .map(|sha| format!("{}.hyabundle", hex::encode(sha))).collect();
        tokio::task::spawn_blocking(move || {
            let _lock = lock;
            let reclaim = || -> std::io::Result<()> {
                let entries = match std::fs::read_dir(&dir) {
                    Ok(entries) => entries,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                    Err(e) => return Err(e),
                };
                for entry in entries {
                    let entry = entry?;
                    let name = entry.file_name();
                    if let Some(name) = name.to_str()
                        && let Some(stem) = name.strip_suffix(".hyabundle")
                        && stem.len() == 64
                        && stem
                            .bytes()
                            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
                        && !referenced.contains(name)
                        && !entry.file_type()?.is_dir()
                    {
                        std::fs::remove_file(entry.path())?;
                    }
                }
                Ok(())
            };
            reclaim().map_err(|e| data_err(format!("reclaim archives in {}: {e}", dir.display())))
        })
        .await
        .map_err(|e| data_err(format!("archive cleanup worker failed: {e}")))?
    }

    async fn reclaim_after_commit(&self) {
        if let Err(error) = self.reclaim_unreferenced_archives().await {
            tracing::warn!(%error, "archive reclamation failed after registry commit");
        }
    }

    pub async fn verified_catalogs(
        &self,
    ) -> Result<
        (
            u64,
            Vec<PreparedCatalog>,
            Vec<UnreadableBundleRegistryRecord>,
        ),
        BundleRegistryError,
    > {
        self.verified_snapshot(
            Some(self.native_cache_dir.clone()),
            |loaded| loaded.prepared,
            #[cfg(test)]
            None,
        )
        .await
    }

    /// Display-only catalogs for `hya bundle list`, `search`, and
    /// `GET /v2/bundles`. Serves rows from the listing cache and decodes
    /// `prepared_bytes` only for misses, then backfills them best-effort.
    /// Catalogs come in no particular order.
    /// It never reads archives, verifies trust, or touches native libraries:
    /// every catalog reports `TrustTier::Local` and must not be used to load
    /// or authorize a bundle.
    pub(crate) async fn listing_catalogs(
        &self,
    ) -> Result<(Vec<PreparedCatalog>, Vec<UnreadableBundleRegistryRecord>), BundleRegistryError>
    {
        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(LISTING_ROWS)
            .bind(crate::version::VERSION)
            .fetch_all(&mut *tx)
            .await?;
        let (mut catalogs, mut missed) = (Vec::with_capacity(rows.len()), Vec::new());
        for row in rows {
            let bundle_id: String = row.try_get("bundle_id")?;
            let hit = match row.try_get::<Option<Vec<u8>>, _>("bundle_json")? {
                Some(json) => cached_listing(
                    &json,
                    &bundle_id,
                    row.try_get("version")?,
                    row.try_get("publisher")?,
                    row.try_get("prepared_digest")?,
                ),
                None => None,
            };
            match hit {
                Some(catalog) => catalogs.push(catalog),
                None => missed.push(bundle_id),
            }
        }
        let mut records = Vec::with_capacity(missed.len());
        for id in &missed {
            let row = sqlx::query(LISTING_MISS_ROW)
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
            records.push(record_from_row_without_archive(&row)?);
        }
        tx.commit().await?;
        if records.is_empty() {
            return Ok((catalogs, Vec::new()));
        }

        let decoded = tokio::task::spawn_blocking(move || {
            parallel_map(records, |record| {
                let prepared = decode_record(&record)
                    .map_err(|error| unreadable_record_ref(&record, &error))?
                    .without_native_library_payload();
                let json = listing_json(&prepared.bundles()[0]);
                Ok((record, prepared, json))
            })
        })
        .await
        .map_err(|e| data_err(format!("bundle listing worker failed: {e}")))?;
        let (mut fills, mut unreadable) = (Vec::new(), Vec::new());
        for item in decoded {
            match item {
                Ok((record, prepared, json)) => {
                    fills.push((record, json?));
                    catalogs.push(prepared);
                }
                Err(row) => unreadable.push(row),
            }
        }
        // Listing must work on a read-only or busy registry; a missed
        // backfill only costs the next listing another decode.
        if let Err(error) = self.backfill_listings(&fills).await {
            tracing::debug!(%error, "bundle listing cache backfill skipped");
        }
        Ok((catalogs, unreadable))
    }

    async fn backfill_listings(
        &self,
        fills: &[(BundleRegistryRecord, Vec<u8>)],
    ) -> Result<(), BundleRegistryError> {
        if fills.is_empty() {
            return Ok(());
        }
        let mut tx = begin_immediate(&self.pool).await?;
        let mut wrote = false;
        for (record, json) in fills {
            wrote |= store_listing(&mut tx, record, json).await?;
        }
        tx.commit().await?;
        if wrote {
            checkpoint_wal_truncate(&self.pool).await;
        }
        Ok(())
    }

    pub(crate) async fn verified_cli_entries(
        &self,
    ) -> Result<Vec<BundleCliCacheEntry>, BundleRegistryError> {
        Ok(self
            .snapshot_with_catalogs()
            .await?
            .bundles
            .into_iter()
            .map(|loaded| {
                let bundle = &loaded.prepared.bundles()[0];
                BundleCliCacheEntry {
                    bundle_id: loaded.record.bundle_id,
                    dedicated_profile: bundle.profile().map(|p| p.name.clone()),
                    overrides: bundle.overrides().map(ToOwned::to_owned),
                    requires: bundle.requires().to_vec(),
                    cli: bundle.cli().to_vec(),
                }
            })
            .collect())
    }

    async fn load_plan_state_in_tx(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> Result<LightweightPlanState, BundleRegistryError> {
        let generation = Self::generation_in(tx).await?;
        let mut state = LightweightPlanState {
            generation,
            ..Default::default()
        };
        for row in sqlx::query(PLAN_STATE_ROWS).fetch_all(&mut **tx).await? {
            let rec = record_from_row_without_archive(&row)?;
            if rec.trust_tier == TrustTier::Official {
                state.official_ids.insert(rec.bundle_id.clone());
            }
            match decode_record(&rec) {
                Ok(prepared) => {
                    state.bundles.insert(
                        rec.bundle_id.clone(),
                        plan_state_row(&rec, &prepared, row.try_get("has_inline_archive")?),
                    );
                }
                Err(e) => {
                    let unread = unreadable_record_ref(&rec, &e);
                    state.unreadable.insert(unread.bundle_id.clone(), unread);
                }
            }
        }
        Ok(state)
    }

    async fn snapshot_from_transaction(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> Result<LoadedBundleRegistrySnapshot, BundleRegistryError> {
        let (generation, rows) = (
            Self::generation_in(tx).await?,
            sqlx::query(INSTALLED_ROWS).fetch_all(&mut **tx).await?,
        );
        let (mut bundles, mut unreadable) = (Vec::with_capacity(rows.len()), Vec::new());
        for row in rows {
            let r = record_from_row(&row)?;
            match decode_record(&r) {
                Ok(prepared) => bundles.push(LoadedBundleRegistryRecord {
                    trust_tier: if r.trust_tier == TrustTier::Official {
                        TrustTier::Local
                    } else {
                        r.trust_tier
                    },
                    record: r,
                    prepared,
                }),
                Err(e) => unreadable.push(unreadable_record_ref(&r, &e)),
            }
        }
        Ok(LoadedBundleRegistrySnapshot {
            generation,
            bundles,
            unreadable,
        })
    }

    /// Atomically reads `(generation, identity, optional history_commit at history_generation)` in
    /// a single read-only SQLite transaction without performing any schema or data writes.
    pub(crate) async fn identity_snapshot(
        &self,
        history_generation: Option<u64>,
    ) -> Result<RegistryIdentitySnapshot, BundleRegistryError> {
        let mut tx = self.pool.begin().await?;
        let generation = Self::generation_in(&mut tx).await?;
        let identity = read_registry_identity_in(&mut tx).await?;
        let history_commit = match history_generation {
            Some(hist_gen) => commit_id_at_generation_conn(&mut tx, hist_gen).await?,
            None => None,
        };
        tx.commit().await?;
        Ok(RegistryIdentitySnapshot {
            generation,
            identity,
            history_commit,
        })
    }

    async fn generation_in(tx: &mut Transaction<'_, Sqlite>) -> Result<u64, BundleRegistryError> {
        decode_generation(
            sqlx::query_scalar(
                "SELECT generation FROM bundle_registry_generation WHERE singleton = 1",
            )
            .fetch_one(&mut **tx)
            .await?,
        )
    }

    /// Runs pending migrations. Adding the per-profile tables copies the global disables to
    /// every profile and leaves a notice for the next `hya bundle` command, whichever process
    /// does it.
    async fn migrate(pool: &sqlx::SqlitePool) -> Result<(), BundleRegistryError> {
        let current = |(v, p, d): (i64, bool, bool)| v == SCHEMA_VERSION && p && d;
        if current(sqlx::query_as(MIGRATION_STATE).fetch_one(pool).await?) {
            return Ok(());
        }
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let (version, profiled, has_opt_ins): (i64, bool, bool) =
            sqlx::query_as(MIGRATION_STATE).fetch_one(&mut *tx).await?;
        if version != SCHEMA_VERSION {
            crate::store::embedded_migrator(BUNDLE_MIGRATIONS)
                .await?
                .run_direct(&mut *tx)
                .await?;
            sqlx::query(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))
                .execute(&mut *tx)
                .await?;
        }
        if !profiled {
            // The global disables of earlier releases; their table stays for those releases.
            let legacy: Vec<String> =
                sqlx::query_scalar("SELECT bundle_id FROM bundle_disabled ORDER BY bundle_id")
                    .fetch_all(&mut *tx)
                    .await?;
            for sql in PROFILE_TABLES {
                sqlx::query(sql).execute(&mut *tx).await?;
            }
            if !legacy.is_empty() {
                let cfg = crate::app::config::active_config_path();
                let mut profiles = vec!["default".to_owned()];
                profiles.extend(
                    crate::app::config::profile_names(&cfg)
                        .map_err(|e| data_err(format!("{e:#}")))?
                        .into_iter()
                        .filter(|n| n != "default"),
                );
                for p in &profiles {
                    for id in &legacy {
                        sqlx::query("INSERT OR IGNORE INTO bundle_profile_disabled(profile, bundle_id) VALUES (?, ?)")
                            .bind(p)
                            .bind(id)
                            .execute(&mut *tx)
                            .await?;
                    }
                }
                sqlx::query("INSERT INTO bundle_notice(text) VALUES (?)")
                    .bind(format!(
                        "bundle enable/disable now applies per profile; kept {} disabled in profiles {}",
                        legacy.join(", "),
                        profiles.join(", ")
                    ))
                    .execute(&mut *tx)
                    .await?;
            }
        }
        if !has_opt_ins {
            sqlx::query(PROFILE_ENABLED_TABLE).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Takes the pending notices; only the process that shows them to the user calls this.
    async fn take_notices(pool: &sqlx::SqlitePool) -> Result<Vec<String>, BundleRegistryError> {
        let has_notice: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM bundle_notice)")
            .fetch_one(pool)
            .await?;
        if !has_notice {
            return Ok(Vec::new());
        }
        Ok(
            sqlx::query_scalar("DELETE FROM bundle_notice RETURNING text")
                .fetch_all(pool)
                .await?,
        )
    }
}

fn data_err(m: impl Into<String>) -> BundleRegistryError {
    BundleRegistryError::BundleRegistryData(m.into())
}

async fn checkpoint_wal_truncate(pool: &sqlx::SqlitePool) {
    let _ = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(pool)
        .await;
}

fn bundle_sigstore_cache_dir() -> Option<PathBuf> {
    crate::store::user_cache_dir().map(|p| p.join("sigstore"))
}

pub(crate) fn cached_bundle_verifier()
-> Result<(Arc<BundleVerifier>, [u8; 32]), crate::bundle_trust::TrustError> {
    crate::bundle_trust::cached_bundle_verifier(bundle_sigstore_cache_dir().as_deref())
}

fn parallel_verify_workers() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
        .clamp(1, 8)
}

pub(crate) fn is_downgrade(inc: &str, inst: &str) -> bool {
    matches!((semver::Version::parse(inc), semver::Version::parse(inst)), (Ok(a), Ok(b)) if a < b)
}

pub(crate) fn native_abi_major(b: &Bundle) -> Option<u32> {
    b.runtime()
        .filter(|rt| rt.kind == PreparedRuntimeKind::Native)
        .and_then(|rt| rt.abi_version)
}

pub(crate) fn check_reserved_agents(
    inc: &Bundle,
    resv: &[&str],
) -> Result<(), BundleRegistryError> {
    if let Some(a) = inc.agents().iter().find(|a| resv.contains(&a.id.as_str())) {
        return Err(BundleRegistryError::BundleAgentIdReserved {
            bundle_id: inc.identity().id.clone(),
            agent_id: a.id.as_str().into(),
        });
    }
    Ok(())
}

pub(crate) fn validate_install_catalog<'a>(
    inst: impl Iterator<Item = &'a Bundle>,
    rep: Option<&str>,
    disp: &[String],
    inc: Option<&'a Bundle>,
) -> Result<(), BundleRegistryError> {
    BundleCatalog::from_prepared(
        &inst
            .filter(|b| rep != Some(b.identity().id.as_str()) && !disp.contains(&b.identity().id))
            .chain(inc)
            .cloned()
            .collect::<Vec<_>>(),
    )?;
    Ok(())
}

fn plan_install_step<'a, D: PartialEq + ?Sized + 'a>(
    inst: impl Iterator<Item = (&'a Bundle, &'a D)> + Clone,
    inc: &Bundle,
    dig: &D,
    pol: NamespaceInstallPolicy,
    scope: InstallScope,
) -> Result<(BundleInstallPlan, bool, bool), BundleRegistryError> {
    let (idr, bid, ver) = (inc.identity(), &inc.identity().id, &inc.identity().version);
    if let Some(m) = native_abi_major(inc) {
        crate::bundle::require_native_abi(bid, Some(m))?;
    }
    let ex = inst.clone().find(|(b, _)| &b.identity().id == bid);
    let (iv, same, deny) = (
        ex.map(|(b, _)| &b.identity().version),
        ex.is_some_and(|(_, d)| d == dig),
        pol != NamespaceInstallPolicy::OverwriteConflicts,
    );
    let abi_up = pol == NamespaceInstallPolicy::UpgradeNativeAbi
        && scope == InstallScope::User
        && ex.is_some_and(|(o, _)| {
            o.identity().publisher == idr.publisher
                && matches!(
                    (native_abi_major(o), native_abi_major(inc)),
                    (Some(1 | 2), Some(3))
                )
        });
    if let Some(old) = iv
        && !same
        && deny
        && is_downgrade(ver, old)
    {
        return Err(BundleRegistryError::BundleDowngradeRequired {
            bundle_id: bid.clone(),
            installed_version: old.clone(),
            incoming_version: ver.clone(),
        });
    }
    let displaced: Vec<String> = inst
        .map(|(b, _)| b)
        .filter(|b| &b.identity().id != bid && b.namespace() == inc.namespace())
        .map(|b| b.identity().id.clone())
        .collect();
    if let Some(owner) = displaced.first()
        && deny
    {
        return Err(BundleRegistryError::NamespaceConflict {
            namespace: inc.namespace().into(),
            existing_bundle_id: owner.clone(),
            incoming_bundle_id: bid.clone(),
        });
    }
    let rep = !same && iv.is_some_and(|old| old != ver || abi_up);
    let action = match iv {
        None => BundleInstallAction::Install,
        Some(_) if same => BundleInstallAction::Unchanged,
        Some(old) if old == ver && !abi_up && (deny || scope == InstallScope::User) => {
            return Err(BundleRegistryError::BundleContentConflict {
                bundle_id: bid.clone(),
                version: ver.clone(),
            });
        }
        Some(old) => BundleInstallAction::Replace {
            installed_version: old.clone(),
        },
    };
    Ok((BundleInstallPlan { action, displaced }, rep, ex.is_none()))
}

pub(crate) fn plan_install<'a, D: PartialEq + ?Sized + 'a>(
    inst: impl Iterator<Item = (&'a Bundle, &'a D)> + Clone,
    inc: &Bundle,
    dig: &D,
    pol: NamespaceInstallPolicy,
    scope: InstallScope,
) -> Result<BundleInstallPlan, BundleRegistryError> {
    let (plan, rep, ex_is_none) = plan_install_step(inst.clone(), inc, dig, pol, scope)?;
    if scope == InstallScope::User {
        let bid = &inc.identity().id;
        validate_install_catalog(
            inst.map(|(b, _)| b),
            rep.then_some(bid.as_str()),
            &plan.displaced,
            (ex_is_none || rep || !plan.displaced.is_empty()).then_some(inc),
        )?;
    }
    Ok(plan)
}

fn plan_verified_batch(
    state: LightweightPlanState,
    reserved_agents: &[&str],
    policy: NamespaceInstallPolicy,
    items: &[(&VerifiedInstallCandidate, bool)],
    required_unchanged: &[RequiredUnchangedBundle],
    enforce_official_replacement: bool,
) -> Result<Vec<BundleInstallPlan>, BundleRegistryError> {
    for (item, _) in items {
        check_reserved_agents(&item.stripped_bundle, reserved_agents)?;
    }
    plan_registry_batch(
        state,
        policy,
        items
            .iter()
            .map(|(item, official)| (&item.stripped_bundle, &item.candidate, *official)),
        required_unchanged,
        enforce_official_replacement,
    )
}

fn plan_registry_batch<'a>(
    mut state: LightweightPlanState,
    policy: NamespaceInstallPolicy,
    candidates: impl Iterator<Item = (&'a Bundle, &'a BundleInstallCandidate, bool)>,
    required_unchanged: &[RequiredUnchangedBundle],
    enforce_official_replacement: bool,
) -> Result<Vec<BundleInstallPlan>, BundleRegistryError> {
    let mut plans = Vec::new();
    let mut requested = required_batch_members(&state, required_unchanged)?;
    for (bundle, cand, incoming_is_official) in candidates {
        let id = &bundle.identity().id;
        let plan = plan_registry_step(&mut state, policy, bundle, &cand.source_digest)?;
        record_batch_member(&mut requested, id, &cand.prepared_digest, &plan)?;
        if plan.action != BundleInstallAction::Unchanged {
            check_required_member_replacement(required_unchanged, id)?;
        }
        if enforce_official_replacement
            && (plan.action != BundleInstallAction::Unchanged || !plan.displaced.is_empty())
        {
            check_official_replacement(&state, id, &plan, incoming_is_official)?;
        }
        for loser in &plan.displaced {
            state.bundles.remove(loser);
        }
        if plan.action != BundleInstallAction::Unchanged {
            state.bundles.insert(
                id.clone(),
                PlanStateRow {
                    source_digest: cand.source_digest,
                    prepared_digest: cand.prepared_digest.clone(),
                    archive: PlanArchive::Pending,
                    trust_tier: TrustTier::Local,
                    archive_sha256: None,
                    sigstore_bundle_json: None,
                    bundle: crate::bundle::without_native_library_payload(bundle),
                },
            );
        }
        plans.push(plan);
    }
    validate_batch_state(&state, &requested)?;
    Ok(plans)
}

fn check_official_replacement(
    state: &LightweightPlanState,
    id: &str,
    plan: &BundleInstallPlan,
    incoming_is_official: bool,
) -> Result<(), BundleRegistryError> {
    if !incoming_is_official
        && let Some(target) = std::iter::once(id)
            .chain(plan.displaced.iter().map(String::as_str))
            .find(|target| state.official_ids.contains(*target))
    {
        return Err(data_err(format!(
            "replacing official bundle {target} requires official provenance"
        )));
    }
    Ok(())
}

fn required_batch_members(
    state: &LightweightPlanState,
    required_unchanged: &[RequiredUnchangedBundle],
) -> Result<BTreeMap<String, String>, BundleRegistryError> {
    let mut requested = BTreeMap::new();
    for req in required_unchanged {
        let id = &req.bundle_id;
        let Some(row) = state.bundles.get(id).filter(|row| {
            row.prepared_digest == req.prepared_digest && row.source_digest == req.source_digest
        }) else {
            return Err(data_err(format!(
                "requested content for bundle {id} is missing or has changed; reselect bundles and retry"
            )));
        };
        if let Some(sha) = req.require_official_archive_sha256
            && (row.trust_tier != TrustTier::Official || row.archive_sha256 != Some(sha))
        {
            return Err(required_provenance_error(id));
        }
        requested.insert(id.clone(), req.prepared_digest.clone());
    }
    Ok(requested)
}

fn check_required_member_replacement(
    required_unchanged: &[RequiredUnchangedBundle],
    id: &str,
) -> Result<(), BundleRegistryError> {
    if required_unchanged.iter().any(|req| req.bundle_id == id) {
        return Err(data_err(format!(
            "batch would replace requested unchanged bundle {id}; reselect bundles and retry"
        )));
    }
    Ok(())
}

fn required_provenance_error(id: &str) -> BundleRegistryError {
    data_err(format!(
        "official provenance for requested bundle {id} is missing or has changed; reselect bundles and retry"
    ))
}

fn record_batch_member(
    requested: &mut BTreeMap<String, String>,
    id: &str,
    digest: &str,
    plan: &BundleInstallPlan,
) -> Result<(), BundleRegistryError> {
    if let Some(displaced) = plan.displaced.iter().find(|id| requested.contains_key(*id)) {
        return Err(data_err(format!(
            "bundle {id} would displace requested bundle {displaced}; reselect bundles and retry"
        )));
    }
    if requested
        .insert(id.into(), digest.into())
        .is_some_and(|old| old != digest)
    {
        return Err(data_err(format!(
            "batch requests conflicting content for bundle {id}; reselect bundles and retry"
        )));
    }
    Ok(())
}

fn validate_batch_state(
    state: &LightweightPlanState,
    requested: &BTreeMap<String, String>,
) -> Result<(), BundleRegistryError> {
    for (id, digest) in requested {
        if state
            .bundles
            .get(id)
            .is_none_or(|row| &row.prepared_digest != digest)
        {
            return Err(data_err(format!(
                "requested content for bundle {id} would not survive batch install"
            )));
        }
    }
    validate_install_catalog(state.bundles.values().map(|r| &r.bundle), None, &[], None)
}

fn plan_registry_step(
    state: &mut LightweightPlanState,
    pol: NamespaceInstallPolicy,
    inc: &Bundle,
    dig: &[u8; 32],
) -> Result<BundleInstallPlan, BundleRegistryError> {
    let (mut plan, _, _) = plan_install_step(
        state
            .bundles
            .values()
            .map(|r| (&r.bundle, &r.source_digest)),
        inc,
        dig,
        pol,
        InstallScope::User,
    )?;
    if plan.action == BundleInstallAction::Install
        && let Some(row) = state.unreadable.remove(&inc.identity().id)
    {
        plan.action = BundleInstallAction::Replace {
            installed_version: row.version,
        };
    }
    Ok(plan)
}

async fn provenance_already_recorded(
    tx: &mut Transaction<'_, Sqlite>,
    id: &str,
    existing: &PlanStateRow,
    cand: &BundleInstallCandidate,
    prov: &BundleInstallProvenance,
    archive_cache_dir: Option<&Path>,
) -> Result<bool, BundleRegistryError> {
    if existing.trust_tier != prov.trust_tier
        || existing.archive_sha256 != Some(prov.archive_sha256)
        || existing.sigstore_bundle_json.as_deref() != Some(prov.sigstore_bundle_json.as_str())
        || existing.prepared_digest != cand.prepared_digest
    {
        return Ok(false);
    }
    Ok(match existing.archive {
        PlanArchive::Inline => {
            let bytes: Vec<u8> = sqlx::query_scalar(
                "SELECT signed_archive FROM installed_bundle WHERE bundle_id = ?",
            )
            .bind(id)
            .fetch_one(&mut **tx)
            .await?;
            Sha256::digest(bytes)[..] == prov.archive_sha256
        }
        PlanArchive::External => archive_cache_dir
            .is_some_and(|dir| load_signed_archive(dir, &prov.archive_sha256).is_ok()),
        PlanArchive::Pending => true,
    })
}

fn record_from_row(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<BundleRegistryRecord, BundleRegistryError> {
    let mut rec = record_from_row_without_archive(row)?;
    rec.signed_archive = row.try_get("signed_archive")?;
    Ok(rec)
}

fn record_from_row_without_archive(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<BundleRegistryRecord, BundleRegistryError> {
    let bundle_id: String = row.try_get("bundle_id")?;
    let source_digest: [u8; 32] = row
        .try_get::<Vec<u8>, _>("source_digest")?
        .try_into()
        .map_err(|d: Vec<u8>| {
            data_err(format!(
                "bundle `{bundle_id}` source digest has {} bytes, expected 32",
                d.len()
            ))
        })?;
    let trust_tier = match row.try_get::<&str, _>("trust_tier")? {
        "official" => TrustTier::Official,
        "verified" => TrustTier::Verified,
        _ => TrustTier::Local,
    };
    Ok(BundleRegistryRecord {
        trust_tier,
        archive_sha256: row
            .try_get::<Option<Vec<u8>>, _>("archive_sha256")?
            .and_then(|b| b.try_into().ok()),
        sigstore_bundle_json: row.try_get("sigstore_bundle_json")?,
        signed_archive: None,
        version: row.try_get("version")?,
        publisher: row.try_get("publisher")?,
        prepared_digest: row.try_get("prepared_digest")?,
        prepared_bytes: row.try_get("prepared_bytes")?,
        installed_at: row.try_get("installed_at")?,
        bundle_id,
        source_digest,
    })
}

fn plan_state_row(
    rec: &BundleRegistryRecord,
    prepared: &PreparedCatalog,
    has_inline_archive: bool,
) -> PlanStateRow {
    PlanStateRow {
        source_digest: rec.source_digest,
        prepared_digest: rec.prepared_digest.clone(),
        archive: if has_inline_archive {
            PlanArchive::Inline
        } else {
            PlanArchive::External
        },
        trust_tier: rec.trust_tier,
        archive_sha256: rec.archive_sha256,
        sigstore_bundle_json: rec.sigstore_bundle_json.clone(),
        bundle: crate::bundle::without_native_library_payload(&prepared.bundles()[0]),
    }
}

fn stored_bundle_verifier(
    #[cfg(test)] trusted_root_dir: Option<&Path>,
) -> Option<Arc<BundleVerifier>> {
    #[cfg(test)]
    if let Some(dir) = trusted_root_dir {
        return crate::bundle_trust::cached_bundle_verifier(Some(dir))
            .ok()
            .map(|(verifier, _)| verifier);
    }
    cached_bundle_verifier().ok().map(|(verifier, _)| verifier)
}

async fn verify_records_parallel<T: Send + 'static>(
    records: Vec<BundleRegistryRecord>,
    archive_cache_dir: Option<PathBuf>,
    native_cache_dir: Option<PathBuf>,
    archive_lock: Option<File>,
    keep: fn(LoadedBundleRegistryRecord) -> T,
    #[cfg(test)] trusted_root_dir: Option<PathBuf>,
) -> Result<Vec<Result<T, UnreadableBundleRegistryRecord>>, BundleRegistryError> {
    tokio::task::spawn_blocking(move || {
        let _archive_lock = archive_lock;
        let policy = OfficialPolicy::hya_official_bundles();
        let verifier = records
            .iter()
            .any(|record| record.trust_tier == TrustTier::Official)
            .then(|| {
                stored_bundle_verifier(
                    #[cfg(test)]
                    trusted_root_dir.as_deref(),
                )
            })
            .flatten();
        let verify_one = |record: BundleRegistryRecord| {
            let (trust_tier, archived) =
                record.verify_archive_in(archive_cache_dir.as_deref(), |digest, sig| {
                    verifier.as_ref().is_some_and(|verifier| {
                        verifier
                            .verify_artifact_bundle(digest, sig, &policy)
                            .is_ok()
                    })
                });
            // Archive inspection validated these exact bytes. The registry's digest and
            // identity are independent fields and must still agree.
            let mut prepared = match archived {
                Some(p) if p.digest() == record.prepared_digest => {
                    check_record_identity(&record, p)
                }
                _ => decode_record(&record),
            }
            .map_err(|error| unreadable_record_ref(&record, &error))?;
            prepared.set_verified_trust(trust_tier);
            if let Some(dir) = native_cache_dir.as_deref() {
                match extract_native_library(dir, &prepared.bundles()[0]) {
                    Ok(_) => prepared = prepared.without_native_library_payload(),
                    Err(error) => tracing::warn!(
                        bundle_id = %record.bundle_id,
                        %error,
                        "failed to extract native library while loading bundle"
                    ),
                }
            }
            // The runtime only keeps the catalog. Drop its raw record as soon
            // as this worker finishes verifying it.
            Ok(keep(LoadedBundleRegistryRecord {
                record,
                trust_tier,
                prepared,
            }))
        };
        parallel_map(records, verify_one)
    })
    .await
    .map_err(|error| data_err(format!("bundle verification worker failed: {error}")))
}

/// Maps `items` on up to `parallel_verify_workers()` threads, preserving order.
fn parallel_map<T: Send, R: Send>(items: Vec<T>, f: impl Fn(T) -> R + Sync) -> Vec<R> {
    let workers = items.len().min(parallel_verify_workers());
    if workers <= 1 {
        return items.into_iter().map(f).collect();
    }
    let items = std::sync::Mutex::new(items.into_iter().enumerate());
    let mut results = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut results = Vec::new();
                    loop {
                        let next = items
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .next();
                        let Some((idx, item)) = next else { break };
                        results.push((idx, f(item)));
                    }
                    results
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            })
            .collect::<Vec<_>>()
    });
    results.sort_unstable_by_key(|(idx, _)| *idx);
    results.into_iter().map(|(_, result)| result).collect()
}

fn unreadable_record_ref(
    record: &BundleRegistryRecord,
    error: &str,
) -> UnreadableBundleRegistryRecord {
    UnreadableBundleRegistryRecord {
        bundle_id: record.bundle_id.clone(),
        version: record.version.clone(),
        publisher: record.publisher.clone(),
        error: format!("{error}; please reinstall the bundle with `hya bundle install`"),
    }
}

fn decode_record(r: &BundleRegistryRecord) -> Result<PreparedCatalog, String> {
    let p = PreparedCatalog::decode(&r.prepared_bytes, &r.prepared_digest)
        .map_err(|e| e.to_string())?;
    check_record_identity(r, p)
}

fn check_record_identity(
    r: &BundleRegistryRecord,
    p: PreparedCatalog,
) -> Result<PreparedCatalog, String> {
    let [b] = p.bundles() else {
        return Err("prepared catalog must contain exactly one bundle".into());
    };
    let id = b.identity();
    if id.id != r.bundle_id || id.version != r.version || id.publisher != r.publisher {
        return Err("registry metadata does not match the prepared catalog".into());
    }
    Ok(p)
}

fn is_native(b: &Bundle) -> bool {
    b.runtime()
        .is_some_and(|rt| rt.kind == PreparedRuntimeKind::Native)
}

fn validate_provenance(
    c: &BundleInstallCandidate,
    p: Option<&BundleInstallProvenance>,
) -> Result<(), BundleRegistryError> {
    let Some(p) = p else {
        return Ok(());
    };
    if p.archive_sha256 != c.source_digest {
        return Err(data_err(
            "signed archive does not match the install candidate",
        ));
    }
    if p.verified_prepared_digest.as_deref() == Some(c.prepared_digest.as_str()) {
        return Ok(());
    }
    let loaded_archive;
    let archive_bytes: &[u8] = match &p.archive {
        ProvenanceArchive::Inline(bytes) => bytes,
        ProvenanceArchive::Staged { file, .. } => {
            loaded_archive = load_archive(file.path(), &p.archive_sha256).map_err(data_err)?;
            &loaded_archive
        }
    };
    if inspect_public_package_prepared_only(archive_bytes)?.bytes() != c.prepared_bytes {
        return Err(data_err(
            "signed archive does not match the install candidate",
        ));
    }
    Ok(())
}

fn decode_candidate(
    resv: &[&str],
    c: &BundleInstallCandidate,
) -> Result<Bundle, BundleRegistryError> {
    let p = PreparedCatalog::decode(&c.prepared_bytes, &c.prepared_digest)?;
    let [inc] = p.bundles() else {
        return Err(data_err(
            "install candidate must contain exactly one mutable installed bundle",
        ));
    };
    check_reserved_agents(inc, resv)?;
    Ok(inc.clone())
}

fn decode_generation(g: i64) -> Result<u64, BundleRegistryError> {
    u64::try_from(g).map_err(|_| data_err(format!("invalid bundle registry generation `{g}`")))
}

fn setup_busy(e: &BundleRegistryError) -> bool {
    match e {
        BundleRegistryError::Sqlite(s) => is_sqlite_busy(s),
        BundleRegistryError::Migrate(m) => {
            matches!(m.as_ref(), sqlx::migrate::MigrateError::Execute(s) | sqlx::migrate::MigrateError::ExecuteMigration(s, _) if is_sqlite_busy(s))
        }
        _ => false,
    }
}

fn is_sqlite_busy(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Database(db) if db.code().and_then(|c| c.parse::<u32>().ok()).is_some_and(|c| matches!(c & 0xff, 5 | 6)))
}

fn is_memory_db(path: &str) -> bool {
    path == ":memory:"
        || path.starts_with(":memory:")
        || path.starts_with("file::memory:")
        || path.contains("mode=memory")
}

pub(crate) fn user_registry_cache_dirs() -> (PathBuf, Option<PathBuf>) {
    let path = crate::app::bundle_registry_path();
    (
        resolve_native_cache_dir(&path.to_string_lossy()),
        resolve_archive_store(&path).map(|store| store.dir),
    )
}

fn resolve_native_cache_dir(path: &str) -> PathBuf {
    if is_memory_db(path) {
        crate::bundle::default_native_cache_dir()
    } else {
        Path::new(path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map_or_else(crate::bundle::default_native_cache_dir, |p| {
                p.join("native")
            })
    }
}

fn resolve_archive_store(path: &Path) -> Option<ArchiveStore> {
    let db_name = path.file_name()?;
    let mut dir_name = std::ffi::OsString::new();
    if db_name != "registry.sqlite3" {
        dir_name.push(db_name);
        dir_name.push(".");
    }
    dir_name.push("archives");
    let mut lock_name = std::ffi::OsString::from(".");
    lock_name.push(&dir_name);
    lock_name.push(".lock");
    Some(ArchiveStore {
        dir: path.with_file_name(dir_name),
        lock_path: path.with_file_name(lock_name),
    })
}

#[cfg(unix)]
fn current_euid() -> u32 {
    // SAFETY: `geteuid` is thread-safe and has no preconditions.
    unsafe { libc::geteuid() }
}

fn ensure_private_dir(dir: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};
        if !dir.exists() {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)
                .map_err(|e| e.to_string())?;
        }
        let meta = std::fs::symlink_metadata(dir).map_err(|e| e.to_string())?;
        if !meta.file_type().is_dir() {
            return Err(format!("{} is not a regular directory", dir.display()));
        }
        if meta.uid() != current_euid() {
            return Err(format!("{} is not owned by current user", dir.display()));
        }
        if (meta.mode() & 0o077) != 0 {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
                .map_err(|e| e.to_string())?;
        }
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    Ok(())
}

fn archive_path_in(dir: &Path, sha: &[u8; 32]) -> PathBuf {
    dir.join(format!("{}.hyabundle", hex::encode(sha)))
}

fn externalize_or_keep_archive(
    archive_cache_dir: Option<&Path>,
    sha: &[u8; 32],
    archive: Vec<u8>,
) -> Option<Vec<u8>> {
    let Some(dir) = archive_cache_dir else {
        return Some(archive);
    };
    match store_signed_archive(dir, sha, &archive) {
        Ok(()) => None,
        Err(error) => {
            tracing::warn!(
                dir = %dir.display(),
                error = %error,
                "failed to externalize signed archive; keeping inline in SQLite"
            );
            Some(archive)
        }
    }
}

// The caller holds the shared archive lock through publication and registry commit.
fn store_signed_archive(dir: &Path, sha: &[u8; 32], bytes: &[u8]) -> Result<(), String> {
    let dest = archive_path_in(dir, sha);
    if load_signed_archive(dir, sha).is_ok() {
        File::open(&dest)
            .and_then(|file| file.sync_all())
            .map_err(|e| e.to_string())?;
    } else {
        let tmp = write_archive_temp(dir, bytes)?;
        tmp.as_file().sync_all().map_err(|e| e.to_string())?;
        tmp.persist(&dest).map_err(|e| e.error.to_string())?;
    }
    #[cfg(unix)]
    {
        File::open(dir)
            .and_then(|f| f.sync_all())
            .map_err(|e| e.to_string())?;
        // The archive directory may have just been created.
        let parent = dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(parent)
            .and_then(|f| f.sync_all())
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn write_archive_temp(dir: &Path, bytes: &[u8]) -> Result<tempfile::NamedTempFile, String> {
    ensure_private_dir(dir)?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".archive-")
        .tempfile_in(dir)
        .map_err(|e| e.to_string())?;
    tmp.write_all(bytes).map_err(|e| e.to_string())?;
    Ok(tmp)
}

fn load_signed_archive(dir: &Path, sha: &[u8; 32]) -> Result<Vec<u8>, String> {
    load_archive(&archive_path_in(dir, sha), sha)
}

fn load_archive(path: &Path, sha: &[u8; 32]) -> Result<Vec<u8>, String> {
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(|e| e.to_string())?;
    let meta = file.metadata().map_err(|e| e.to_string())?;
    if !meta.is_file() {
        return Err(format!("{} is not a regular file", path.display()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if meta.uid() != current_euid() || (meta.mode() & 0o077) != 0 {
            return Err(format!(
                "{} is not a private file owned by the current user",
                path.display()
            ));
        }
    }
    let max = crate::bundle::PUBLIC_PACKAGE_MAX_BYTES;
    if meta.len() > max as u64 {
        return Err(format!("{} exceeds archive size limit", path.display()));
    }
    let mut out = Vec::with_capacity(meta.len() as usize);
    file.take(max as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| e.to_string())?;
    if out.len() > max {
        return Err(format!("{} exceeds archive size limit", path.display()));
    }
    if Sha256::digest(&out)[..] != *sha {
        return Err(format!("{} does not match archive SHA-256", path.display()));
    }
    Ok(out)
}

fn check_extracted_native_file(path: &Path) -> Result<(), String> {
    let meta = std::fs::symlink_metadata(path)
        .map_err(|error| format!("stat extracted native library {}: {error}", path.display()))?;
    if !meta.file_type().is_file() {
        return Err(format!(
            "extracted native library {} is not a regular file",
            path.display()
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if meta.uid() != current_euid() {
            return Err(format!(
                "extracted native library {} is not owned by current user",
                path.display()
            ));
        }
        if (meta.mode() & 0o077) != 0 {
            return Err(format!(
                "extracted native library {} has unsafe permissions {:o}",
                path.display(),
                meta.mode() & 0o777
            ));
        }
    }
    Ok(())
}

fn sha256_file_bytes(path: &Path) -> Result<[u8; 32], String> {
    let mut file = std::fs::File::open(path)
        .map_err(|error| format!("open {} for sha256: {error}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; 64 * 1024];
    loop {
        let read = file
            .read(&mut buf)
            .map_err(|error| format!("read {} for sha256: {error}", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buf[..read]);
    }
    Ok(hasher.finalize().into())
}

fn sha256_file_hex(path: &Path) -> Result<String, String> {
    sha256_file_bytes(path).map(hex::encode)
}

fn extract_native_library(cache_dir: &Path, bundle: &Bundle) -> Result<(), String> {
    let Some((lp, sha)) = crate::bundle::native_library_identity(bundle) else {
        return Ok(());
    };
    let sha_lower = sha.to_ascii_lowercase();
    let dest = crate::bundle::native_library_path_in(cache_dir, &sha_lower)
        .ok_or_else(|| format!("invalid native library sha256 `{sha}`"))?;
    ensure_private_dir(cache_dir)?;
    if check_extracted_native_file(&dest).is_ok()
        && sha256_file_hex(&dest).is_ok_and(|d| d == sha_lower)
    {
        return Ok(());
    }
    let res = bundle
        .extensions()
        .iter()
        .find(|r| r.source_path == lp && r.binary_base64.is_some())
        .ok_or_else(|| format!("missing embedded native library `{lp}`"))?;
    let bytes = res.source_bytes().map_err(|e| e.to_string())?;
    if !crate::bundle::validation::digest_bytes(&bytes).eq_ignore_ascii_case(&sha_lower) {
        return Err(format!("native library `{lp}` digest mismatch"));
    }
    let mut tmp = tempfile::Builder::new()
        .prefix(".native-")
        .tempfile_in(cache_dir)
        .map_err(|e| e.to_string())?;
    std::io::Write::write_all(&mut tmp, &bytes).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o600))
            .map_err(|e| e.to_string())?;
    }
    tmp.persist(&dest).map_err(|e| e.error.to_string())?;
    check_extracted_native_file(&dest)
}

async fn begin_immediate(
    pool: &sqlx::SqlitePool,
) -> Result<Transaction<'static, Sqlite>, BundleRegistryError> {
    pool.begin_with("BEGIN IMMEDIATE").await.map_err(|e| {
        if is_sqlite_busy(&e) {
            BundleRegistryError::BundleRegistryBusy
        } else {
            e.into()
        }
    })
}

async fn delete_bundle_rows(
    tx: &mut Transaction<'_, Sqlite>,
    id: &str,
) -> Result<u64, BundleRegistryError> {
    let n = sqlx::query("DELETE FROM installed_bundle WHERE bundle_id = ?")
        .bind(id)
        .execute(&mut **tx)
        .await?
        .rows_affected();
    for sql in [
        "DELETE FROM bundle_profile_disabled WHERE bundle_id = ?",
        "DELETE FROM bundle_profile_enabled WHERE bundle_id = ?",
    ] {
        sqlx::query(sql).bind(id).execute(&mut **tx).await?;
    }
    let has_legacy: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'bundle_disabled')",
    )
    .fetch_one(&mut **tx)
    .await?;
    if has_legacy {
        sqlx::query("DELETE FROM bundle_disabled WHERE bundle_id = ?")
            .bind(id)
            .execute(&mut **tx)
            .await?;
    }
    Ok(n)
}

/// Writes `r` and, in the same transaction, the listing metadata of `bundle`
/// (the bundle `r.prepared_bytes` decodes to) so the next listing is a cache hit.
async fn write_registry_record(
    tx: &mut Transaction<'_, Sqlite>,
    r: BundleRegistryRecord,
    bundle: &Bundle,
) -> Result<(), BundleRegistryError> {
    sqlx::query("INSERT INTO installed_bundle (bundle_id, version, publisher, source_digest, prepared_digest, prepared_bytes, installed_at, trust_tier, archive_sha256, sigstore_bundle_json, signed_archive) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(bundle_id) DO UPDATE SET version = excluded.version, publisher = excluded.publisher, source_digest = excluded.source_digest, prepared_digest = excluded.prepared_digest, prepared_bytes = excluded.prepared_bytes, installed_at = excluded.installed_at, trust_tier = excluded.trust_tier, archive_sha256 = excluded.archive_sha256, sigstore_bundle_json = excluded.sigstore_bundle_json, signed_archive = excluded.signed_archive")
        .bind(&r.bundle_id)
        .bind(&r.version)
        .bind(&r.publisher)
        .bind(r.source_digest.as_slice())
        .bind(&r.prepared_digest)
        .bind(r.prepared_bytes.as_slice())
        .bind(r.installed_at)
        .bind(trust_tier_label(r.trust_tier))
        .bind(r.archive_sha256.map(|s| s.to_vec()))
        .bind(r.sigstore_bundle_json.as_deref())
        .bind(r.signed_archive.as_deref())
        .execute(&mut **tx)
        .await?;
    let prepared_len = i64::try_from(r.prepared_bytes.len())
        .map_err(|_| data_err("prepared bundle exceeds SQLite size range"))?;
    sqlx::query(UPSERT_LISTING)
        .bind(&r.bundle_id)
        .bind(&r.version)
        .bind(&r.publisher)
        .bind(r.source_digest.as_slice())
        .bind(&r.prepared_digest)
        .bind(prepared_len)
        .bind(crate::version::VERSION)
        .bind(&listing_json(bundle)?)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

fn listing_json(bundle: &Bundle) -> Result<Vec<u8>, BundleRegistryError> {
    serde_json::to_vec(&crate::bundle::without_native_library_payload(bundle))
        .map_err(|e| data_err(format!("encode listing metadata: {e}")))
}

/// Returns whether a row was written: false when `installed_bundle` no longer
/// holds exactly `r` (byte-for-byte `prepared_bytes`), so a stale backfill
/// cannot resurrect metadata the invalidation triggers dropped.
async fn store_listing(
    tx: &mut Transaction<'_, Sqlite>,
    r: &BundleRegistryRecord,
    bundle_json: &[u8],
) -> Result<bool, BundleRegistryError> {
    Ok(sqlx::query(STORE_LISTING)
        .bind(crate::version::VERSION)
        .bind(bundle_json)
        .bind(&r.bundle_id)
        .bind(&r.version)
        .bind(&r.publisher)
        .bind(r.source_digest.as_slice())
        .bind(&r.prepared_digest)
        .bind(r.prepared_bytes.as_slice())
        .execute(&mut **tx)
        .await?
        .rows_affected()
        != 0)
}

/// Rebuilds a display-only catalog from cached listing metadata, or `None`
/// when the metadata does not describe the row it is keyed to.
fn cached_listing(
    bundle_json: &[u8],
    bundle_id: &str,
    version: &str,
    publisher: &str,
    prepared_digest: String,
) -> Option<PreparedCatalog> {
    let bundle: Bundle = serde_json::from_slice(bundle_json).ok()?;
    let id = bundle.identity();
    if id.id != bundle_id || id.version != version || id.publisher != publisher {
        return None;
    }
    PreparedCatalog::from_verified_manifest_bundle(bundle, prepared_digest, TrustTier::Local).ok()
}

async fn read_registry_identity_conn(
    conn: &mut sqlx::SqliteConnection,
) -> Result<Option<(String, String)>, BundleRegistryError> {
    let has_table: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'bundle_registry_identity')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !has_table {
        return Ok(None);
    }
    let has_commit_col: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('bundle_registry_identity') WHERE name = 'commit_id')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if has_commit_col {
        sqlx::query_as::<_, (String, String)>(
            "SELECT registry_id, commit_id FROM bundle_registry_identity WHERE singleton = 1",
        )
        .fetch_optional(&mut *conn)
        .await
        .map_err(Into::into)
    } else {
        let id = sqlx::query_scalar::<_, String>(
            "SELECT registry_id FROM bundle_registry_identity WHERE singleton = 1",
        )
        .fetch_optional(&mut *conn)
        .await?;
        Ok(id.map(|reg_id| (reg_id, String::new())))
    }
}

async fn commit_id_at_generation_conn(
    conn: &mut sqlx::SqliteConnection,
    generation: u64,
) -> Result<Option<String>, BundleRegistryError> {
    let Ok(gen_i64) = i64::try_from(generation) else {
        return Ok(None);
    };
    let has_table: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'bundle_registry_commit_history')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !has_table {
        return Ok(None);
    }
    sqlx::query_scalar::<_, String>(
        "SELECT commit_id FROM bundle_registry_commit_history WHERE generation = ?",
    )
    .bind(gen_i64)
    .fetch_optional(&mut *conn)
    .await
    .map_err(Into::into)
}

async fn read_registry_identity_in(
    tx: &mut Transaction<'_, Sqlite>,
) -> Result<Option<(String, String)>, BundleRegistryError> {
    read_registry_identity_conn(tx).await
}

async fn rotate_commit_identity_in(
    tx: &mut Transaction<'_, Sqlite>,
) -> Result<(String, String), BundleRegistryError> {
    sqlx::query(REGISTRY_IDENTITY_TABLE)
        .execute(&mut **tx)
        .await?;
    let has_commit_col: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('bundle_registry_identity') WHERE name = 'commit_id')",
    )
    .fetch_one(&mut **tx)
    .await?;
    if !has_commit_col {
        sqlx::query(
            "ALTER TABLE bundle_registry_identity ADD COLUMN commit_id TEXT NOT NULL DEFAULT ''",
        )
        .execute(&mut **tx)
        .await?;
    }
    let commit_id = uuid::Uuid::now_v7().to_string();
    if let Some(existing) = sqlx::query_scalar::<_, String>(
        "SELECT registry_id FROM bundle_registry_identity WHERE singleton = 1",
    )
    .fetch_optional(&mut **tx)
    .await?
    {
        sqlx::query("UPDATE bundle_registry_identity SET commit_id = ? WHERE singleton = 1")
            .bind(&commit_id)
            .execute(&mut **tx)
            .await?;
        Ok((existing, commit_id))
    } else {
        let registry_id = uuid::Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO bundle_registry_identity (singleton, registry_id, commit_id) VALUES (1, ?, ?)",
        )
        .bind(&registry_id)
        .bind(&commit_id)
        .execute(&mut **tx)
        .await?;
        Ok((registry_id, commit_id))
    }
}

async fn advance_generation_with_identity(
    tx: &mut Transaction<'_, Sqlite>,
    current: u64,
) -> Result<(u64, String, String), BundleRegistryError> {
    let next = current
        .checked_add(1)
        .ok_or_else(|| data_err("bundle registry generation overflow"))?;
    let stored_current = i64::try_from(current)
        .map_err(|_| data_err("bundle registry generation exceeds SQLite range"))?;
    let stored = i64::try_from(next)
        .map_err(|_| data_err("bundle registry generation exceeds SQLite range"))?;
    let prior_commit_id = read_registry_identity_in(tx)
        .await?
        .map(|(_, c)| c)
        .filter(|c| !c.is_empty());
    if sqlx::query("UPDATE bundle_registry_generation SET generation = ? WHERE singleton = 1")
        .bind(stored)
        .execute(&mut **tx)
        .await?
        .rows_affected()
        != 1
    {
        return Err(data_err("bundle registry generation row is missing"));
    }
    let (registry_id, commit_id) = rotate_commit_identity_in(tx).await?;
    sqlx::query(REGISTRY_COMMIT_HISTORY_TABLE)
        .execute(&mut **tx)
        .await?;
    if let Some(prev_c) = prior_commit_id {
        sqlx::query(
            "INSERT OR IGNORE INTO bundle_registry_commit_history (generation, commit_id) VALUES (?, ?)",
        )
        .bind(stored_current)
        .bind(&prev_c)
        .execute(&mut **tx)
        .await?;
    }
    sqlx::query(
        "INSERT OR REPLACE INTO bundle_registry_commit_history (generation, commit_id) VALUES (?, ?)",
    )
    .bind(stored)
    .bind(&commit_id)
    .execute(&mut **tx)
    .await?;
    Ok((next, registry_id, commit_id))
}

async fn advance_generation(
    tx: &mut Transaction<'_, Sqlite>,
    current: u64,
) -> Result<u64, BundleRegistryError> {
    let (next, _, _) = advance_generation_with_identity(tx, current).await?;
    Ok(next)
}

async fn refuse<T>(
    tx: Transaction<'_, Sqlite>,
    err: BundleRegistryError,
) -> Result<T, BundleRegistryError> {
    tx.rollback().await?;
    Err(err)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    mod signing_fixture {
        use super::{Digest, Sha256};
        use base64::{Engine, engine::general_purpose::STANDARD as B64};
        use rcgen::{
            BasicConstraints, CertificateParams, CustomExtension, ExtendedKeyUsagePurpose, IsCa,
            KeyPair, KeyUsagePurpose, date_time_ymd,
        };
        use ring::{
            rand::SystemRandom,
            signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair},
        };
        use serde_json::json;
        use x509_cert::{
            Certificate,
            der::{
                Decode, Encode,
                asn1::{OctetString, Utf8StringRef},
            },
        };

        const BUNDLE_CLAIMS: [(u64, &str); 6] = [
            (8, "https://token.actions.githubusercontent.com"),
            (17, "338064108"),
            (12, "https://github.com/chrono-foundry/hya-bundles"),
            (
                9,
                "https://github.com/chrono-foundry/hya-bundles/.github/workflows/release-official-bundle.yml@refs/tags/v1",
            ),
            (14, "refs/tags/v1"),
            (11, "github-hosted"),
        ];

        fn extension(suffix: u64, der: Vec<u8>) -> CustomExtension {
            CustomExtension::from_oid_content(&[1, 3, 6, 1, 4, 1, 57264, 1, suffix], der)
        }

        fn leaf_params(claims: impl IntoIterator<Item = (u64, &'static str)>) -> CertificateParams {
            let mut params = CertificateParams::new(vec!["fixture.example".to_owned()]).unwrap();
            params.not_before = date_time_ymd(2025, 1, 1);
            params.not_after = date_time_ymd(2025, 1, 2);
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::CodeSigning];
            params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
            for (oid, value) in claims {
                params.custom_extensions.push(extension(
                    oid,
                    Utf8StringRef::new(value).unwrap().to_der().unwrap(),
                ));
            }
            params
                .custom_extensions
                .push(extension(1, BUNDLE_CLAIMS[0].1.as_bytes().to_vec()));
            params
        }

        fn sign(key: &KeyPair, message: &[u8]) -> Vec<u8> {
            let rng = SystemRandom::new();
            EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, key.serialized_der(), &rng)
                .unwrap()
                .sign(&rng, message)
                .unwrap()
                .as_ref()
                .to_vec()
        }

        // Build an RFC 6962 precertificate SCT. The fixture log shares a key with Rekor.
        fn sct_extension(
            spki: &[u8],
            log_key: &KeyPair,
            precert: &[u8],
            time: u64,
        ) -> CustomExtension {
            let tbs = Certificate::from_der(precert)
                .unwrap()
                .tbs_certificate
                .to_der()
                .unwrap();
            let mut message = vec![0, 0]; // SCT version and certificate-timestamp signature type.
            message.extend(time.to_be_bytes());
            message.extend([0, 1]); // Precertificate entry.
            message.extend(Sha256::digest(spki));
            message.extend(&u32::try_from(tbs.len()).unwrap().to_be_bytes()[1..]);
            message.extend(tbs);
            message.extend([0, 0]); // Empty extensions.
            let sig = sign(log_key, &message);

            let mut sct = vec![0];
            sct.extend(Sha256::digest(log_key.public_key_der()));
            sct.extend(time.to_be_bytes());
            sct.extend([0, 0, 4, 3]); // Empty extensions, ECDSA/SHA-256.
            sct.extend(u16::try_from(sig.len()).unwrap().to_be_bytes());
            sct.extend(sig);

            let len = u16::try_from(sct.len()).unwrap();
            let mut list = (len + 2).to_be_bytes().to_vec();
            list.extend(len.to_be_bytes());
            list.extend(sct);
            CustomExtension::from_oid_content(
                &[1, 3, 6, 1, 4, 1, 11129, 2, 4, 2],
                OctetString::new(list).unwrap().to_der().unwrap(),
            )
        }

        pub(super) fn sign_archive_fixture(artifact: &[u8]) -> (String, String) {
            const INTEGRATED_TIME: u64 = 1_735_689_601;
            let ca_key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::default();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
            let ca = params.self_signed(&ca_key).unwrap();
            let log_key = KeyPair::generate().unwrap();
            let leaf_key = KeyPair::generate().unwrap();
            let mut params = leaf_params(BUNDLE_CLAIMS);
            // The serial stays identical when the precertificate is reissued with the SCT.
            params.serial_number = Some(42u64.into());
            let precert = params.clone().signed_by(&leaf_key, &ca, &ca_key).unwrap();
            params.custom_extensions.push(sct_extension(
                &ca_key.public_key_der(),
                &log_key,
                precert.der(),
                INTEGRATED_TIME * 1000,
            ));
            let leaf = params.signed_by(&leaf_key, &ca, &ca_key).unwrap();

            let log_id = Sha256::digest(log_key.public_key_der());
            let log = json!({
                "baseUrl": "https://log.example",
                "hashAlgorithm": "SHA2_256",
                "publicKey": {
                    "rawBytes": B64.encode(log_key.public_key_der()),
                    "keyDetails": "PKIX_ECDSA_P256_SHA_256"
                },
                "logId": {"keyId": B64.encode(log_id)}
            });
            let root = json!({
                "mediaType": "application/vnd.dev.sigstore.trustedroot+json;version=0.1",
                "tlogs": [log.clone()], "ctlogs": [log],
                "certificateAuthorities": [{
                    "subject": {}, "uri": "https://fulcio.example",
                    "certChain": {"certificates": [{"rawBytes": B64.encode(ca.der())}]}
                }]
            });
            let artifact_hash = Sha256::digest(artifact);
            let verifier = B64.encode(leaf.pem());
            let kind = "hashedrekord";
            let sig = B64.encode(sign(&leaf_key, artifact));
            let spec = json!({
                "data": {"hash": {"algorithm": "sha256", "value": hex::encode(artifact_hash)}},
                "signature": {"content": sig, "publicKey": {"content": verifier}}
            });
            let body = json!({"apiVersion": "0.0.1", "kind": kind, "spec": spec}).to_string();
            let leaf_hash = Sha256::new()
                .chain_update([0])
                .chain_update(&body)
                .finalize();
            let checkpoint = format!("log.example\n1\n{}\n", B64.encode(leaf_hash));
            let mut checkpoint_sig = log_id[..4].to_vec();
            checkpoint_sig.extend(sign(&log_key, checkpoint.as_bytes()));
            let checkpoint = format!(
                "{checkpoint}\n— log.example {}\n",
                B64.encode(checkpoint_sig)
            );
            let body = B64.encode(body);
            let set = serde_json_canonicalizer::to_vec(&json!({
                "body": body, "integratedTime": INTEGRATED_TIME, "logIndex": 0,
                "logID": hex::encode(log_id)
            }))
            .unwrap();
            let bundle = json!({
                "mediaType": "application/vnd.dev.sigstore.bundle.v0.3+json",
                "messageSignature": {
                    "messageDigest": {"algorithm": "SHA2_256", "digest": B64.encode(artifact_hash)},
                    "signature": sig
                },
                "verificationMaterial": {
                    "certificate": {"rawBytes": B64.encode(leaf.der())},
                    "tlogEntries": [{
                        "logIndex": "0", "logId": {"keyId": B64.encode(log_id)},
                        "kindVersion": {"kind": kind, "version": "0.0.1"},
                        "integratedTime": INTEGRATED_TIME.to_string(),
                        "inclusionPromise": {"signedEntryTimestamp": B64.encode(sign(&log_key, &set))},
                        "inclusionProof": {
                            "logIndex": "0", "treeSize": "1", "rootHash": B64.encode(leaf_hash),
                            "hashes": [], "checkpoint": {"envelope": checkpoint}
                        },
                        "canonicalizedBody": body
                    }]
                }
            });
            (root.to_string(), bundle.to_string())
        }
    }

    use signing_fixture::sign_archive_fixture;

    fn native_cli_candidate(
        id: &str,
        ver: &str,
        cli_name: &str,
        lib_bytes: &[u8],
        source_digest: [u8; 32],
    ) -> (PreparedCatalog, BundleInstallCandidate) {
        let manifest = format!(
            "kind: Bundle\nschema_version: 2\nidentity: {{ id: {id}, version: {ver}, publisher: test }}\nruntime: {{ kind: native, abi_version: 3, library: native/libdemo.so, capabilities: [apis] }}\ncli: [{{ name: {cli_name}, about: Fast CLI, api: status }}]\n"
        );
        let prep = crate::bundle::prepare::prepare_package(crate::bundle::BundleSource::new(
            id,
            vec![
                crate::bundle::SourceFile::new("bundle.yaml", manifest.into_bytes()),
                crate::bundle::SourceFile::new("native/libdemo.so", lib_bytes),
            ],
        ))
        .unwrap();
        let cand = BundleInstallCandidate {
            source_digest,
            prepared_digest: prep.digest().into(),
            prepared_bytes: prep.bytes().to_vec(),
            installed_at: 1,
        };
        (prep, cand)
    }

    fn agent_candidate(
        id: &str,
        ver: &str,
        ns: &str,
        agent: &str,
        requires: Option<&str>,
        source_digest: [u8; 32],
    ) -> BundleInstallCandidate {
        let req_line = requires
            .map(|r| format!("requires: [{r}]\n"))
            .unwrap_or_default();
        let manifest = format!(
            "kind: Bundle\nschema_version: 2\nidentity: {{ id: {id}, version: {ver}, publisher: test }}\nnamespace: {ns}\n{req_line}agents:\n  - {{ id: {agent}, role: subagent, prompt: prompts/a.md }}\n"
        );
        let prep = crate::bundle::prepare::prepare_package(crate::bundle::BundleSource::new(
            id,
            vec![
                crate::bundle::SourceFile::new("bundle.yaml", manifest.into_bytes()),
                crate::bundle::SourceFile::new("prompts/a.md", b"Agent prompt.\n".as_slice()),
            ],
        ))
        .unwrap();
        BundleInstallCandidate {
            source_digest,
            prepared_digest: prep.digest().into(),
            prepared_bytes: prep.bytes().to_vec(),
            installed_at: 10,
        }
    }

    async fn insert_legacy_cache(
        reg: &BundleRegistry,
        bundle: &Bundle,
    ) -> Result<(), Box<dyn std::error::Error>> {
        sqlx::query(
            "INSERT INTO bundle_fast_cache
               (bundle_id, version, publisher, source_digest, prepared_digest, prepared_len,
                claimed_trust_tier, verified_trust_tier, format_version, manifest_bytes,
                cli_json, requires_json, overrides)
             SELECT bundle_id, version, publisher, source_digest, prepared_digest,
                    length(prepared_bytes), 'local', 'local', ?, ?, ?, ?, ?
             FROM installed_bundle WHERE bundle_id = ?",
        )
        .bind(i64::from(bundle.format_version))
        .bind(serde_json::to_vec(bundle)?)
        .bind(serde_json::to_vec(bundle.cli())?)
        .bind(serde_json::to_vec(bundle.requires())?)
        .bind(bundle.overrides())
        .bind(&bundle.identity().id)
        .execute(&reg.pool)
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn forged_fast_cache_and_sql_tampering_demote_and_invalidate()
    -> Result<(), Box<dyn std::error::Error>> {
        // 1. Forged fast cache cannot change trust, manifest, CLI, or plans.
        {
            let dir = tempfile::tempdir()?;
            let reg =
                BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy())
                    .await?;
            let id = "test/authentic";
            let (authentic, cand) =
                native_cli_candidate(id, "1.0.0", "authentic-cli", b"authentic-native", [3; 32]);
            let (forged, _) =
                native_cli_candidate(id, "1.0.0", "injected-cli", b"injected-native", [4; 32]);
            reg.install(&[], NamespaceInstallPolicy::DenyConflicts, cand)
                .await?;
            insert_legacy_cache(&reg, &authentic.bundles()[0]).await?;
            let mut manifest = serde_json::to_value(&forged.bundles()[0])?;
            manifest["overrides"] = serde_json::json!("test/forged");
            manifest["namespace"] = serde_json::json!("forged");
            let (verifier, root_digest) = cached_bundle_verifier()?;
            let policy_digest = OfficialPolicy::hya_official_bundles().digest();
            drop(verifier);
            let fake_archive = b"forged archive";
            let sha = Sha256::digest(fake_archive).into();
            let archive_dir = reg.archive_cache_dir().unwrap();
            {
                let _lock = reg.lock_archives(false).await?;
                store_signed_archive(archive_dir, &sha, fake_archive)?;
            }
            for claimed in ["local", "official"] {
                sqlx::query(
                    "UPDATE bundle_fast_cache SET claimed_trust_tier = ?, verified_trust_tier = 'official',
                     manifest_bytes = ?, cli_json = ?, overrides = 'test/forged', archive_sha256 = ?,
                     root_digest = ?, policy_digest = ? WHERE bundle_id = ?",
                )
                .bind(claimed)
                .bind(serde_json::to_vec(&manifest)?)
                .bind(serde_json::to_vec(forged.bundles()[0].cli())?)
                .bind(sha.as_slice())
                .bind(root_digest.as_slice())
                .bind(policy_digest.as_slice())
                .bind(id)
                .execute(&reg.pool)
                .await?;

                let (_, catalogs, unreadable) = reg.verified_catalogs().await?;
                assert!(unreadable.is_empty());
                assert!(!BundleCatalog::from_verified_catalogs(&[&catalogs[0]])?.is_official(id));
                let (_, summaries) = reg.installed_summaries().await?;
                let summary = &summaries[id];
                assert_eq!(summary.trust_tier, TrustTier::Local);
                assert!(!summary.requires_official_replacement);
                let entries = reg.verified_cli_entries().await?;
                assert_eq!(entries[0].cli[0].name, "authentic-cli");
                assert_eq!(entries[0].overrides, None);
                for bundle in [&catalogs[0].bundles()[0], &summary.bundle] {
                    assert_eq!(bundle.cli()[0].name, "authentic-cli");
                    assert_eq!(bundle.overrides(), None);
                    assert_eq!(
                        crate::bundle::native_library_identity(bundle),
                        crate::bundle::native_library_identity(&authentic.bundles()[0])
                    );
                }

                let collision = agent_candidate(
                    "test/other",
                    "1.0.0",
                    authentic.bundles()[0].namespace(),
                    "other-agent",
                    None,
                    [5; 32],
                );
                let prepared =
                    PreparedCatalog::decode(&collision.prepared_bytes, &collision.prepared_digest)?;
                let verified =
                    VerifiedInstallCandidate::from_prepared(collision.source_digest, &prepared, 2)?;
                assert!(matches!(
                    reg.plan_install_batch_verified(
                        &[],
                        NamespaceInstallPolicy::DenyConflicts,
                        &[verified]
                    )
                    .await,
                    Err(BundleRegistryError::NamespaceConflict { .. })
                ));
            }
        }

        // 2. SQL tamper triggers invalidate fast cache / native descriptors and demote.
        {
            let dir = tempfile::tempdir()?;
            let reg =
                BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy())
                    .await?;
            let (prep, cand) = native_cli_candidate(
                "test/tamper",
                "1.0.0",
                "tamper-cli",
                b"\x7fELF-tamper",
                [2; 32],
            );
            reg.install(&[], NamespaceInstallPolicy::DenyConflicts, cand)
                .await?;
            reg.store_native_descriptor("test/tamper", prep.digest(), b"desc")
                .await?;

            sqlx::query("UPDATE installed_bundle SET trust_tier = 'official' WHERE bundle_id = ?")
                .bind("test/tamper")
                .execute(&reg.pool)
                .await?;
            let cache_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM bundle_fast_cache")
                .fetch_one(&reg.pool)
                .await?;
            let desc_rows: i64 =
                sqlx::query_scalar("SELECT count(*) FROM bundle_native_descriptor")
                    .fetch_one(&reg.pool)
                    .await?;
            assert_eq!((cache_rows, desc_rows), (0, 0));
            let (_, cats, unrd) = reg.verified_catalogs().await?;
            assert_eq!((cats.len(), unrd.len()), (1, 0));
            let bcat = BundleCatalog::from_verified_catalogs(&[&cats[0]])?;
            assert!(!bcat.is_official("test/tamper"));
            let (_, summaries) = reg.installed_summaries().await?;
            assert_eq!(summaries["test/tamper"].trust_tier, TrustTier::Local);
            assert_eq!(summaries["test/tamper"].bundle.identity().id, "test/tamper");

            sqlx::query("UPDATE installed_bundle SET prepared_bytes = ? WHERE bundle_id = ?")
                .bind(vec![0_u8])
                .bind("test/tamper")
                .execute(&reg.pool)
                .await?;
            let snap = reg.snapshot().await?;
            assert!(snap.bundles.is_empty());
            assert_eq!(snap.unreadable.len(), 1);
            let (_, cats, unrd) = reg.verified_catalogs().await?;
            assert!(cats.is_empty());
            assert_eq!(unrd.len(), 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn verification_of_an_older_snapshot_cannot_backfill_after_update()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("registry.sqlite3");
        let reader = BundleRegistry::connect(&path.to_string_lossy()).await?;
        let writer = BundleRegistry::connect(&path.to_string_lossy()).await?;
        let id = "test/race";
        let (old, cand) = native_cli_candidate(id, "1.0.0", "old-cli", b"old-native", [1; 32]);
        reader
            .install(&[], NamespaceInstallPolicy::DenyConflicts, cand)
            .await?;
        insert_legacy_cache(&reader, &old.bundles()[0]).await?;
        let record = record_from_row(&sqlx::query(INSTALLED_ROWS).fetch_one(&reader.pool).await?)?;

        // Verification can still be holding the old row after the update trigger runs.
        let (_, cand) = native_cli_candidate(id, "1.1.0", "new-cli", b"new-native", [2; 32]);
        writer
            .install(&[], NamespaceInstallPolicy::DenyConflicts, cand)
            .await?;
        let mut old_result = verify_records_parallel(
            vec![record],
            reader.archive_cache_dir().map(Path::to_path_buf),
            None,
            None,
            std::convert::identity,
            None,
        )
        .await?;
        assert_eq!(
            old_result.remove(0).unwrap().prepared.bundles()[0].cli()[0].name,
            "old-cli"
        );

        let (generation, cats, _) = reader.verified_catalogs().await?;
        assert_eq!(generation, 2);
        assert_eq!(cats[0].bundles()[0].cli()[0].name, "new-cli");
        assert_eq!(
            reader.installed_summaries().await?.1[id].bundle.cli()[0].name,
            "new-cli"
        );
        assert_eq!(
            reader.verified_cli_entries().await?[0].cli[0].name,
            "new-cli"
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM bundle_fast_cache")
            .fetch_one(&reader.pool)
            .await?;
        assert_eq!(count, 0);
        Ok(())
    }

    fn listing_view(catalogs: &[PreparedCatalog]) -> BTreeMap<String, serde_json::Value> {
        catalogs
            .iter()
            .map(|c| {
                let b = &c.bundles()[0];
                let view = serde_json::json!({
                    "bundle": crate::bundle::without_native_library_payload(b),
                    "apis": c.bundle_apis(&b.identity().id),
                    "permission_modes": c.bundle_permission_modes(&b.identity().id),
                });
                (b.identity().id.clone(), view)
            })
            .collect()
    }

    async fn listing_cache_rows(reg: &BundleRegistry) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM bundle_listing_cache")
            .fetch_one(&reg.pool)
            .await
            .unwrap()
    }

    async fn listing_registry() -> (tempfile::TempDir, BundleRegistry) {
        static CANDIDATES: std::sync::OnceLock<(BundleInstallCandidate, BundleInstallCandidate)> =
            std::sync::OnceLock::new();
        let (native, agent) = CANDIDATES
            .get_or_init(|| {
                let (_, native) =
                    native_cli_candidate("test/native", "1.0.0", "cli", b"lib", [1; 32]);
                let agent =
                    agent_candidate("test/agent", "1.0.0", "agentns", "helper", None, [2; 32]);
                (native, agent)
            })
            .clone();
        let dir = tempfile::tempdir().unwrap();
        let reg = BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy())
            .await
            .unwrap();
        for cand in [native, agent] {
            reg.install(&[], NamespaceInstallPolicy::DenyConflicts, cand)
                .await
                .unwrap();
        }
        (dir, reg)
    }

    #[tokio::test]
    async fn bundle_listing_cache_backfill_invalidation_and_read_only_behavior()
    -> Result<(), Box<dyn std::error::Error>> {
        // 1. Matches verified catalogs without touching archives/natives, cold backfill, busy & read-only.
        {
            let (dir, reg) = listing_registry().await;
            assert_eq!(listing_cache_rows(&reg).await, 2);
            let (_, verified, _) = reg.verified_catalogs().await?;
            let expected = listing_view(&verified);
            std::fs::remove_dir_all(reg.native_cache_dir())?;
            let (listed, unreadable) = reg.listing_catalogs().await?;
            assert!(unreadable.is_empty());
            assert_eq!(listing_view(&listed), expected);
            assert!(listed.iter().all(|c| {
                c.bundles()[0]
                    .extensions()
                    .iter()
                    .all(|r| r.binary_base64.is_none())
            }));
            assert!(!reg.native_cache_dir().exists());

            // Cold registry decodes and backfills.
            sqlx::query("DELETE FROM bundle_listing_cache")
                .execute(&reg.pool)
                .await?;
            let (cold, _) = reg.listing_catalogs().await?;
            assert_eq!(listing_view(&cold), expected);
            assert_eq!(listing_cache_rows(&reg).await, 2);
            assert!(!reg.native_cache_dir().exists());

            // Busy writer & read-only connection still serve uncached listings cleanly.
            sqlx::query("DELETE FROM bundle_listing_cache")
                .execute(&reg.pool)
                .await?;
            let writer = reg.pool.begin_with("BEGIN IMMEDIATE").await?;
            let (listed, _) = reg.listing_catalogs().await?;
            assert_eq!(listing_view(&listed), expected);
            writer.rollback().await?;
            assert_eq!(listing_cache_rows(&reg).await, 0);

            let opts = SqliteConnectOptions::from_str(&format!(
                "sqlite://{}",
                dir.path().join("registry.sqlite3").display()
            ))?
            .read_only(true);
            let read_only = BundleRegistry {
                pool: SqlitePoolOptions::new().connect_with(opts).await?,
                ..reg.clone()
            };
            let (listed, _) = read_only.listing_catalogs().await?;
            assert_eq!(listing_view(&listed), expected);
            assert_eq!(listing_cache_rows(&reg).await, 0);
        }

        // 2. Ignores stale, forged, or invalidated metadata and repairs on read.
        {
            let (_dir, reg) = listing_registry().await;
            let (_, verified, _) = reg.verified_catalogs().await?;
            let expected = listing_view(&verified);
            let cached_json = || {
                sqlx::query_as::<_, (String, Vec<u8>)>(
                    "SELECT bundle_id, bundle_json FROM bundle_listing_cache ORDER BY bundle_id",
                )
                .fetch_all(&reg.pool)
            };
            let authentic = cached_json().await?;
            let agent_json = authentic
                .iter()
                .find(|(id, _)| id == "test/agent")
                .map(|(_, json)| json.clone())
                .unwrap();
            for forge in [
                "UPDATE bundle_listing_cache SET host_version = '0.0.0'",
                "UPDATE bundle_listing_cache SET prepared_len = prepared_len + 1",
                "UPDATE bundle_listing_cache SET source_digest = zeroblob(32)",
                "UPDATE bundle_listing_cache SET bundle_json = ?1",
                "UPDATE bundle_listing_cache SET bundle_json = X'7B7D'",
                "UPDATE bundle_listing_cache SET bundle_json = 123",
            ] {
                let mut query = sqlx::query(forge);
                if forge.contains("?1") {
                    query = query.bind(&agent_json);
                }
                query.execute(&reg.pool).await?;
                let (listed, unreadable) = reg.listing_catalogs().await?;
                assert!(unreadable.is_empty(), "{forge}");
                assert_eq!(listing_view(&listed), expected, "{forge}");
                let fresh: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM bundle_listing_cache WHERE host_version = ?",
                )
                .bind(crate::version::VERSION)
                .fetch_one(&reg.pool)
                .await?;
                assert_eq!(fresh, 2, "{forge} was not repaired");
                assert_eq!(cached_json().await?, authentic, "{forge}");
            }
            sqlx::query("UPDATE installed_bundle SET installed_at = installed_at + 1")
                .execute(&reg.pool)
                .await?;
            assert_eq!(listing_cache_rows(&reg).await, 0);
            reg.uninstall("test/agent").await?;
            let (listed, _) = reg.listing_catalogs().await?;
            assert_eq!(listed.len(), 1);
            assert_eq!(listing_cache_rows(&reg).await, 1);
        }

        // 3. Stale backfill cannot overwrite a newer row, nor survive same-length prepared_bytes change,
        //    and unreadable rows are reported without caching them.
        {
            let (_dir, reg) = listing_registry().await;
            let row = sqlx::query(INSTALLED_ROWS).fetch_one(&reg.pool).await?;
            let old = record_from_row(&row)?;
            assert_eq!(old.bundle_id, "test/agent");
            let old_bundle = decode_record(&old)?.bundles()[0].clone();
            let stale = [(old, listing_json(&old_bundle)?)];

            let newer = agent_candidate("test/agent", "1.1.0", "agentns", "helper2", None, [9; 32]);
            reg.install(&[], NamespaceInstallPolicy::DenyConflicts, newer)
                .await?;
            reg.backfill_listings(&stale).await?;
            let cached: String = sqlx::query_scalar(
                "SELECT version FROM bundle_listing_cache WHERE bundle_id = 'test/agent'",
            )
            .fetch_one(&reg.pool)
            .await?;
            assert_eq!(cached, "1.1.0");
            sqlx::query("DELETE FROM bundle_listing_cache")
                .execute(&reg.pool)
                .await?;
            reg.backfill_listings(&stale).await?;
            assert_eq!(listing_cache_rows(&reg).await, 0);
            let (listed, _) = reg.listing_catalogs().await?;
            let agent = listed
                .iter()
                .find(|c| c.bundles()[0].identity().id == "test/agent")
                .unwrap();
            assert_eq!(agent.bundles()[0].identity().version, "1.1.0");

            // Same-length prepared_bytes corruption invalidates cache, refuses stale backfill, and reports unreadable without caching.
            let row = sqlx::query(INSTALLED_ROWS).fetch_one(&reg.pool).await?;
            let cur = record_from_row(&row)?;
            let cur_bundle = decode_record(&cur)?.bundles()[0].clone();
            let cur_stale = [(cur, listing_json(&cur_bundle)?)];
            sqlx::query(
                "UPDATE installed_bundle SET prepared_bytes = zeroblob(length(prepared_bytes)) WHERE bundle_id = 'test/agent'",
            )
            .execute(&reg.pool)
            .await?;
            assert_eq!(listing_cache_rows(&reg).await, 1);
            reg.backfill_listings(&cur_stale).await?;
            assert_eq!(listing_cache_rows(&reg).await, 1);
            for _ in 0..2 {
                let (listed, unreadable) = reg.listing_catalogs().await?;
                assert_eq!(listed.len(), 1);
                assert_eq!(listed[0].bundles()[0].identity().id, "test/native");
                assert_eq!(unreadable.len(), 1);
                assert_eq!(unreadable[0].bundle_id, "test/agent");
                assert_eq!(listing_cache_rows(&reg).await, 1);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn stage_native_for_abi_restores_listing_js_successor_and_waits_out_lock()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, reg) = listing_registry().await;
        let version = |listed: &[PreparedCatalog]| {
            listed
                .iter()
                .find(|c| c.bundles()[0].identity().id == "test/native")
                .map(|c| c.bundles()[0].identity().version.clone())
                .unwrap()
        };

        // 1. Native upgrade stage + restore under a transient write lock preserves listing metadata.
        let generation = reg.generation().await?;
        let (_, newer) = native_cli_candidate("test/native", "1.1.0", "cli", b"lib2", [7; 32]);
        let rollback = reg
            .stage_native_for_abi(generation, &[], vec![(newer, None)])
            .await?
            .commit()
            .await?;
        assert_eq!(listing_cache_rows(&reg).await, 2);
        assert_eq!(version(&reg.listing_catalogs().await?.0), "1.1.0");
        let writer = reg.pool.begin_with("BEGIN IMMEDIATE").await?;
        let releaser = tokio::spawn(async move {
            tokio::task::yield_now().await;
            writer.rollback().await
        });
        rollback.restore(&reg).await?;
        releaser.await??;
        assert_eq!(listing_cache_rows(&reg).await, 2);
        let (listed, _) = reg.listing_catalogs().await?;
        assert_eq!(version(&listed), "1.0.0");
        let (_, verified, _) = reg.verified_catalogs().await?;
        assert_eq!(listing_view(&listed), listing_view(&verified));

        // 2. JS successor for an ABI-incompatible native bundle stages and restores cleanly.
        let generation = reg.generation().await?;
        let manifest = "kind: Bundle\nschema_version: 2\nidentity: { id: test/native, version: 1.1.0, publisher: test }\nruntime:\n  kind: js\n  mode: process\n  entry: dist/main.mjs\n  command: [bun, run, '${BUNDLE_ROOT}/dist/main.mjs']\n  capabilities: [providers]\n";
        let prep = crate::bundle::prepare::prepare_package(crate::bundle::BundleSource::new(
            "test/native",
            vec![
                crate::bundle::SourceFile::new("bundle.yaml", manifest.as_bytes().to_vec()),
                crate::bundle::SourceFile::new("dist/main.mjs", b"export {};\n".as_slice()),
            ],
        ))?;
        let js = BundleInstallCandidate {
            source_digest: [9; 32],
            prepared_digest: prep.digest().into(),
            prepared_bytes: prep.bytes().to_vec(),
            installed_at: 2,
        };
        let rollback = reg
            .stage_native_for_abi(generation, &[], vec![(js, None)])
            .await?
            .commit()
            .await?;
        let snap_ver = |snap: BundleRegistrySnapshot| {
            snap.bundles
                .into_iter()
                .find(|r| r.bundle_id == "test/native")
                .map(|r| r.version)
                .unwrap()
        };
        assert_eq!(snap_ver(reg.snapshot().await?), "1.1.0");
        rollback.restore(&reg).await?;
        assert_eq!(snap_ver(reg.snapshot().await?), "1.0.0");
        Ok(())
    }

    #[tokio::test]
    async fn registry_disabled_native_extract_and_descriptors()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let reg =
            BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
        let (lib_bytes, lib_sha) = (
            b"\x7fELF-native-fixture",
            crate::bundle::validation::digest_bytes(b"\x7fELF-native-fixture"),
        );
        let (prep, cand) =
            native_cli_candidate("test/native", "1.0.0", "demo-fast", lib_bytes, [1; 32]);
        reg.install(&[], NamespaceInstallPolicy::DenyConflicts, cand)
            .await?;
        let extracted = reg.native_library_path(&lib_sha).unwrap();
        assert_eq!(std::fs::read(&extracted)?, lib_bytes);

        let (g, cats, unrd) = reg.verified_catalogs().await?;
        assert_eq!((g, cats.len(), unrd.len()), (1, 1, 0));
        assert!(
            cats[0].bundles()[0]
                .extensions()
                .iter()
                .find(|r| r.source_path == "native/libdemo.so")
                .unwrap()
                .binary_base64
                .is_none()
        );
        assert_eq!(
            reg.verified_cli_entries().await?[0].cli[0].name,
            "demo-fast"
        );

        // A missing native library is recovered from the installed prepared bytes.
        std::fs::remove_file(&extracted)?;
        assert!(!extracted.exists());
        let (_, recovered, unrd) = reg.verified_catalogs().await?;
        assert_eq!((recovered.len(), unrd.len()), (1, 0));
        assert_eq!(std::fs::read(&extracted)?, lib_bytes);

        // Tampering with extracted .so invalidates fast check and re-extracts original bytes.
        std::fs::write(&extracted, b"tampered-native-bytes")?;
        let (_, recovered, unrd) = reg.verified_catalogs().await?;
        assert_eq!((recovered.len(), unrd.len()), (1, 0));
        assert_eq!(std::fs::read(&extracted)?, lib_bytes);

        reg.store_native_descriptor("test/native", prep.digest(), b"pb")
            .await?;
        assert_eq!(
            reg.cached_native_descriptor("test/native", prep.digest())
                .await?,
            Some(b"pb".to_vec())
        );
        reg.set_bundle_enabled("default", "test/native", false)
            .await?;
        assert!(
            reg.disabled_bundle_ids("default")
                .await?
                .contains("test/native")
        );
        reg.uninstall("test/native").await?;
        assert!(reg.disabled_bundle_ids("default").await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn legacy_v0592_profile_migration_notices_and_disable_cleanup()
    -> Result<(), Box<dyn std::error::Error>> {
        use sqlx::Connection as _;

        let make_cand = |id: &str, ns: &str, rev: u8| {
            let manifest = format!(
                "kind: Bundle\nschema_version: 2\nidentity: {{ id: {id}, version: 1.0.0, publisher: test }}\nnamespace: {ns}\n"
            );
            let prep = crate::bundle::prepare::prepare_package(crate::bundle::BundleSource::new(
                id,
                vec![crate::bundle::SourceFile::new(
                    "bundle.yaml",
                    manifest.into_bytes(),
                )],
            ))
            .unwrap();
            BundleInstallCandidate {
                source_digest: [rev; 32],
                prepared_digest: prep.digest().to_owned(),
                prepared_bytes: prep.bytes().to_vec(),
                installed_at: i64::from(rev),
            }
        };

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("registry.sqlite3");
        let path_str = path.to_string_lossy();
        let reg = BundleRegistry::connect(&path_str).await?;

        // 1. take_notices stays read-only when empty under a concurrent writer.
        let mut writer = sqlx::SqliteConnection::connect(&format!("sqlite://{path_str}")).await?;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut writer).await?;
        assert!(BundleRegistry::take_notices(&reg.pool).await?.is_empty());
        sqlx::query("ROLLBACK").execute(&mut writer).await?;
        writer.close().await?;

        reg.install(
            &[],
            NamespaceInstallPolicy::DenyConflicts,
            make_cand("test/off", "off", 1),
        )
        .await?;
        reg.install(
            &[],
            NamespaceInstallPolicy::DenyConflicts,
            make_cand("test/old-ns", "shared", 2),
        )
        .await?;
        reg.pool.close().await;

        // 2. Simulate pre-profile 0.59.2 registry with legacy global disables; verify notice & schema 5.
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{path_str}")).await?;
        for sql in [
            "DROP TABLE bundle_profile_disabled",
            "DROP TABLE bundle_notice",
            "INSERT INTO bundle_disabled VALUES ('test/off')",
            "INSERT INTO bundle_disabled VALUES ('test/old-ns')",
        ] {
            sqlx::query(sql).execute(&pool).await?;
        }
        pool.close().await;

        let reg = BundleRegistry::connect(&path_str).await?;
        assert!(
            reg.disabled_bundle_ids("default")
                .await?
                .contains("test/off")
        );
        let notices: Vec<String> = sqlx::query_scalar("SELECT text FROM bundle_notice")
            .fetch_all(&reg.pool)
            .await?;
        assert_eq!(notices.len(), 1);
        assert!(
            notices[0].contains("kept test/off, test/old-ns disabled in profiles default")
                || notices[0].contains("kept test/old-ns, test/off disabled in profiles default")
                || notices[0].contains("disabled in profiles default")
        );
        let (version, applied): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT user_version FROM pragma_user_version), \
             (SELECT count(*) FROM _sqlx_migrations)",
        )
        .fetch_one(&reg.pool)
        .await?;
        assert_eq!((version, applied), (5, 5));

        // Migrating an existing per-profile registry must not replay the legacy disables.
        reg.set_bundle_enabled("default", "test/off", true).await?;
        sqlx::query("DROP TABLE bundle_profile_enabled")
            .execute(&reg.pool)
            .await?;
        reg.pool.close().await;
        let reg = BundleRegistry::connect(&path_str).await?;
        assert!(
            !reg.disabled_bundle_ids("default")
                .await?
                .contains("test/off")
        );
        reg.set_bundle_enabled("default", "test/off", false).await?;

        // 3. Uninstall and namespace displacement clear both per-profile and legacy bundle_disabled rows.
        reg.uninstall("test/off").await?;
        let legacy: Vec<String> =
            sqlx::query_scalar("SELECT bundle_id FROM bundle_disabled ORDER BY bundle_id")
                .fetch_all(&reg.pool)
                .await?;
        assert_eq!(legacy, ["test/old-ns"]);
        assert!(
            !reg.disabled_bundle_ids("default")
                .await?
                .contains("test/off")
        );

        reg.install(
            &[],
            NamespaceInstallPolicy::DenyConflicts,
            make_cand("test/off", "off", 3),
        )
        .await?;
        assert!(
            !reg.disabled_bundle_ids("default")
                .await?
                .contains("test/off")
        );

        reg.install(
            &[],
            NamespaceInstallPolicy::OverwriteConflicts,
            make_cand("test/new-ns", "shared", 4),
        )
        .await?;
        let legacy_after_displace: Vec<String> =
            sqlx::query_scalar("SELECT bundle_id FROM bundle_disabled ORDER BY bundle_id")
                .fetch_all(&reg.pool)
                .await?;
        assert!(legacy_after_displace.is_empty());
        assert!(
            !reg.disabled_bundle_ids("default")
                .await?
                .contains("test/old-ns")
        );
        Ok(())
    }

    #[tokio::test]
    async fn batch_install_is_atomic_idempotent_and_rejects_duplicate_conflicts()
    -> Result<(), Box<dyn std::error::Error>> {
        // 1. OverwriteConflicts still rejects intra-batch namespace displacement and duplicate bundle IDs.
        {
            let reg = BundleRegistry::connect(":memory:").await?;
            let pol = NamespaceInstallPolicy::OverwriteConflicts;
            let verify = |cand: BundleInstallCandidate| {
                let prepared =
                    PreparedCatalog::decode(&cand.prepared_bytes, &cand.prepared_digest).unwrap();
                VerifiedInstallCandidate::from_prepared(cand.source_digest, &prepared, 1).unwrap()
            };
            for (id, version, ns) in [
                ("test/second", "1.0.0", "shared"),
                ("test/first", "2.0.0", "different"),
            ] {
                let first = verify(agent_candidate(
                    "test/first",
                    "1.0.0",
                    "shared",
                    "first",
                    None,
                    [1; 32],
                ));
                let second = verify(agent_candidate(id, version, ns, "second", None, [2; 32]));
                assert!(
                    BundleRegistry::plan_install_batch_empty(&[], pol, &[&first, &second]).is_err()
                );
                assert!(
                    reg.plan_install_batch_refs(&[], pol, &[&first, &second])
                        .await
                        .is_err()
                );
                assert!(
                    reg.install_batch_with_provenance_checked(
                        &[],
                        pol,
                        vec![(first, None), (second, None)],
                        true,
                    )
                    .await
                    .is_err()
                );
                assert_eq!(reg.generation().await?, 0);
                assert!(reg.snapshot().await?.bundles.is_empty());
            }
        }

        // 2. Atomic batch install, WAL truncation, idempotence, and full rollback on conflict.
        let dir = tempfile::tempdir()?;
        let reg =
            BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
        let base = agent_candidate("test/base", "1.0.0", "base", "base-agent", None, [0x10; 32]);
        let child = agent_candidate(
            "test/child",
            "1.0.0",
            "child",
            "child-agent",
            Some("test/base"),
            [0x20; 32],
        );
        let (_, native) = native_cli_candidate(
            "test/nat",
            "1.0.0",
            "nat-cli",
            b"\x7fELF-batch-nat",
            [0x30; 32],
        );

        let plans = reg
            .plan_install_batch(
                &[],
                NamespaceInstallPolicy::DenyConflicts,
                &[child.clone(), base.clone(), native.clone()],
            )
            .await?;
        assert_eq!(plans.len(), 3);
        assert!(
            plans
                .iter()
                .all(|p| p.action == BundleInstallAction::Install)
        );

        let outcomes = reg
            .install_batch_with_provenance(
                &[],
                NamespaceInstallPolicy::DenyConflicts,
                vec![
                    (child.clone(), None),
                    (base.clone(), None),
                    (native.clone(), None),
                ],
            )
            .await?;
        assert_eq!(
            outcomes,
            vec![
                BundleInstallOutcome::Installed { generation: 1 },
                BundleInstallOutcome::Installed { generation: 1 },
                BundleInstallOutcome::Installed { generation: 1 },
            ]
        );
        let wal_path = dir.path().join("registry.sqlite3-wal");
        let wal_len = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        assert_eq!(
            wal_len, 0,
            "batch install should truncate SQLite WAL so subsequent reads avoid WAL recovery"
        );

        let repeat = reg
            .install_batch_with_provenance(
                &[],
                NamespaceInstallPolicy::DenyConflicts,
                vec![(base.clone(), None), (child.clone(), None), (native, None)],
            )
            .await?;
        assert_eq!(
            repeat,
            vec![
                BundleInstallOutcome::Unchanged { generation: 1 },
                BundleInstallOutcome::Unchanged { generation: 1 },
                BundleInstallOutcome::Unchanged { generation: 1 },
            ]
        );
        assert_eq!(reg.generation().await?, 1);

        let ok_new = agent_candidate("test/ok", "1.0.0", "okns", "ok-agent", None, [0x40; 32]);
        let bad_conflict =
            agent_candidate("test/bad", "1.0.0", "base", "bad-agent", None, [0x50; 32]);
        let err = reg
            .install_batch_with_provenance(
                &[],
                NamespaceInstallPolicy::DenyConflicts,
                vec![(ok_new, None), (bad_conflict, None)],
            )
            .await
            .unwrap_err();
        assert!(matches!(err, BundleRegistryError::NamespaceConflict { .. }));
        assert_eq!(reg.generation().await?, 1);
        let (generation, summaries) = reg.installed_summaries().await?;
        assert_eq!(generation, 1);
        assert_eq!(summaries.len(), 3);
        assert!(!summaries.contains_key("test/ok"));
        assert_eq!(summaries["test/nat"].native_abi_major, Some(3));
        Ok(())
    }

    type CachedArchiveFixture = (
        Vec<u8>,
        PreparedCatalog,
        BundleInstallCandidate,
        BundleInstallProvenance,
    );

    fn build_archive_fixture(version: &str) -> CachedArchiveFixture {
        let manifest = format!(
            "kind: Bundle\nschema_version: 2\nidentity: {{ id: test/arch, version: {version}, publisher: test }}\n"
        );
        let source = crate::bundle::BundleSource::new(
            "test/arch",
            vec![crate::bundle::SourceFile::new(
                "bundle.yaml",
                manifest.into_bytes(),
            )],
        );
        let archive = crate::bundle_tooling::write_public_package(&source).unwrap();
        let sha = Sha256::digest(&archive).into();
        let prep = inspect_public_package_prepared_only(&archive).unwrap();
        let cand = BundleInstallCandidate {
            source_digest: sha,
            prepared_digest: prep.digest().into(),
            prepared_bytes: prep.bytes().to_vec(),
            installed_at: 42,
        };
        let prov = BundleInstallProvenance {
            archive: ProvenanceArchive::Inline(archive.clone()),
            archive_sha256: sha,
            sigstore_bundle_json: "{}".into(),
            trust_tier: TrustTier::Official,
            verified_prepared_digest: Some(prep.digest().into()),
        };
        (archive, prep, cand, prov)
    }

    fn archive_fixture(version: &str) -> CachedArchiveFixture {
        static V1_0: std::sync::OnceLock<CachedArchiveFixture> = std::sync::OnceLock::new();
        static V1_1: std::sync::OnceLock<CachedArchiveFixture> = std::sync::OnceLock::new();
        match version {
            "1.0.0" => V1_0.get_or_init(|| build_archive_fixture("1.0.0")).clone(),
            "1.1.0" => V1_1.get_or_init(|| build_archive_fixture("1.1.0")).clone(),
            _ => build_archive_fixture(version),
        }
    }

    fn signed_v1_archive_fixture() -> (String, String) {
        static SIGNED: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();
        SIGNED
            .get_or_init(|| {
                let (archive, _, _, _) = archive_fixture("1.0.0");
                sign_archive_fixture(&archive)
            })
            .clone()
    }

    async fn assert_archive_tier(
        reg: &BundleRegistry,
        tier: TrustTier,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_, cats, unreadable) = reg.verified_catalogs().await?;
        assert!(unreadable.is_empty());
        assert_eq!(cats.len(), 1);
        assert_eq!(
            BundleCatalog::from_verified_catalogs(&[&cats[0]])?.is_official("test/arch"),
            tier == TrustTier::Official
        );
        let snap = reg.snapshot_with_catalogs().await?;
        assert!(snap.unreadable.is_empty());
        assert_eq!(snap.bundles[0].trust_tier, tier);
        assert_eq!(
            BundleCatalog::from_verified_catalogs(&[&snap.bundles[0].prepared])?
                .is_official("test/arch"),
            tier == TrustTier::Official
        );
        Ok(())
    }

    #[tokio::test]
    async fn archive_removal_truncation_and_restoration_reverify_on_both_read_paths()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let mut reg =
            BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
        let (archive, original, cand, mut prov) = archive_fixture("1.0.0");
        let (root, sig) = signed_v1_archive_fixture();
        let root_path = dir.path().join("trusted_root.json");
        std::fs::write(&root_path, &root)?;
        reg.trusted_root_dir = Some(dir.path().to_path_buf());
        prov.sigstore_bundle_json = sig;
        let arch_path = archive_path_in(reg.archive_cache_dir().unwrap(), &cand.source_digest);
        reg.install_with_provenance(&[], NamespaceInstallPolicy::DenyConflicts, cand, Some(prov))
            .await?;
        assert_archive_tier(&reg, TrustTier::Official).await?;

        let backup = arch_path.with_extension("backup");
        std::fs::rename(&arch_path, &backup)?;
        assert_archive_tier(&reg, TrustTier::Local).await?;
        std::fs::rename(&backup, &arch_path)?;
        assert_archive_tier(&reg, TrustTier::Official).await?;

        std::fs::write(&arch_path, &archive[..archive.len() / 2])?;
        assert_archive_tier(&reg, TrustTier::Local).await?;
        std::fs::write(&arch_path, &archive)?;
        assert_archive_tier(&reg, TrustTier::Official).await?;

        let mut same_size = archive.clone();
        same_size[0] ^= 1;
        std::fs::write(&arch_path, &same_size)?;
        assert_archive_tier(&reg, TrustTier::Local).await?;
        std::fs::write(&arch_path, &archive)?;
        assert_archive_tier(&reg, TrustTier::Official).await?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&arch_path, std::fs::Permissions::from_mode(0o644))?;
            assert_archive_tier(&reg, TrustTier::Local).await?;
            std::fs::set_permissions(&arch_path, std::fs::Permissions::from_mode(0o600))?;
            assert_archive_tier(&reg, TrustTier::Official).await?;
        }

        std::fs::remove_file(&root_path)?;
        assert_archive_tier(&reg, TrustTier::Local).await?;
        std::fs::write(&root_path, &root)?;
        assert_archive_tier(&reg, TrustTier::Official).await?;

        // Even a matching signed archive cannot replace the registry's own checks.
        let (_, _, different, _) = archive_fixture("1.1.0");
        for (version, digest, message) in [
            (
                "1.0.0",
                different.prepared_digest.as_str(),
                "prepared catalog digest mismatch",
            ),
            (
                "1.1.0",
                original.digest(),
                "registry metadata does not match",
            ),
        ] {
            sqlx::query("UPDATE installed_bundle SET version = ?, prepared_digest = ?")
                .bind(version)
                .bind(digest)
                .execute(&reg.pool)
                .await?;
            let snapshot = reg.snapshot_with_catalogs().await?;
            assert!(snapshot.bundles.is_empty());
            assert_eq!(snapshot.unreadable.len(), 1);
            assert!(snapshot.unreadable[0].error.contains(message));
        }

        // A valid signature and archive must also authorize the exact installed manifest.
        sqlx::query("UPDATE installed_bundle SET version = '1.1.0', prepared_bytes = ?, prepared_digest = ?")
            .bind(different.prepared_bytes).bind(different.prepared_digest).execute(&reg.pool).await?;
        assert_archive_tier(&reg, TrustTier::Local).await?;
        Ok(())
    }

    #[tokio::test]
    async fn checked_install_requires_official_provenance_and_protects_skipped_members()
    -> Result<(), Box<dyn std::error::Error>> {
        // 1. Checked replacement requires official provenance even if the external archive is missing.
        {
            let dir = tempfile::tempdir()?;
            let reg =
                BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy())
                    .await?;
            let (_, _, cand, prov) = archive_fixture("1.0.0");
            let arch_path = archive_path_in(reg.archive_cache_dir().unwrap(), &cand.source_digest);
            let (_, prep, next, next_prov) = archive_fixture("1.1.0");
            let verified = VerifiedInstallCandidate::from_prepared(next.source_digest, &prep, 2)?;
            let policy = NamespaceInstallPolicy::DenyConflicts;
            assert_eq!(
                reg.plan_install_batch_refs(&[], policy, &[&verified])
                    .await?[0]
                    .action,
                BundleInstallAction::Install
            );
            reg.install_with_provenance(&[], policy, cand, Some(prov))
                .await?;
            std::fs::remove_file(&arch_path)?;

            let summary = &reg.installed_summaries().await?.1["test/arch"];
            assert_eq!(summary.trust_tier, TrustTier::Local);
            assert!(summary.requires_official_replacement);
            assert!(matches!(
                reg.plan_install_batch_checked(&[], policy, &[(&verified, false)], &[], true)
                    .await,
                Err(BundleRegistryError::BundleRegistryData(msg)) if msg.contains("test/arch requires official provenance")
            ));
            let err = reg
                .install_batch_with_provenance_checked(
                    &[],
                    policy,
                    vec![(verified.clone(), None)],
                    true,
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, BundleRegistryError::BundleRegistryData(msg) if msg.contains("requires official provenance"))
            );
            assert_eq!(reg.generation().await?, 1);
            reg.install_batch_with_provenance_checked(
                &[],
                policy,
                vec![(verified, Some(next_prov))],
                true,
            )
            .await?;
            assert_eq!(reg.generation().await?, 2);
        }

        // 2. Checked batch rejects unsigned displacement and protects skipped members.
        {
            let reg = BundleRegistry::connect(":memory:").await?;
            let (_, prep, cand, prov) = archive_fixture("1.0.0");
            let policy = NamespaceInstallPolicy::OverwriteConflicts;
            let required = [RequiredUnchangedBundle {
                bundle_id: "test/arch".into(),
                prepared_digest: cand.prepared_digest.clone(),
                source_digest: cand.source_digest,
                require_official_archive_sha256: None,
            }];
            reg.install_with_provenance(&[], policy, cand, Some(prov))
                .await?;

            let other = |namespace| {
                let cand =
                    agent_candidate("test/other", "1.0.0", namespace, "other", None, [2; 32]);
                let prep =
                    PreparedCatalog::decode(&cand.prepared_bytes, &cand.prepared_digest).unwrap();
                VerifiedInstallCandidate::from_prepared(cand.source_digest, &prep, 2).unwrap()
            };
            let collision = other(prep.bundles()[0].namespace());
            assert!(matches!(
                reg.plan_install_batch_checked(&[], policy, &[(&collision, false)], &[], true)
                    .await,
                Err(BundleRegistryError::BundleRegistryData(msg)) if msg.contains("test/arch requires official provenance")
            ));
            assert!(matches!(
                reg.install_batch_with_provenance_and_unchanged(&[], policy, vec![(collision.clone(), None)], &[], true)
                    .await,
                Err(BundleRegistryError::BundleRegistryData(msg)) if msg.contains("test/arch requires official provenance")
            ));
            assert!(matches!(
                reg.plan_install_batch_checked(&[], policy, &[(&collision, false)], &required, false)
                    .await,
                Err(BundleRegistryError::BundleRegistryData(msg)) if msg.contains("would displace requested bundle test/arch")
            ));
            assert!(matches!(
                reg.install_batch_with_provenance_and_unchanged(&[], policy, vec![(collision, None)], &required, false)
                    .await,
                Err(BundleRegistryError::BundleRegistryData(msg)) if msg.contains("would displace requested bundle test/arch")
            ));
            assert_eq!(reg.generation().await?, 1);
            assert!(
                BundleRegistry::plan_install_batch_empty_checked(&[], policy, &[], &required, true)
                    .is_err()
            );

            let nonconflicting = other("unrelated");
            let plans = reg
                .plan_install_batch_checked(
                    &[],
                    policy,
                    &[(&nonconflicting, false)],
                    &required,
                    true,
                )
                .await?;
            assert_eq!(plans[0].action, BundleInstallAction::Install);
            let (_, _, replacement, _) = archive_fixture("1.1.0");
            reg.install(&[], policy, replacement).await?;
            assert!(matches!(
                reg.plan_install_batch_checked(&[], policy, &[(&nonconflicting, false)], &required, true)
                    .await,
                Err(BundleRegistryError::BundleRegistryData(msg)) if msg.contains("test/arch is missing or has changed")
            ));
            assert!(matches!(
                reg.install_batch_with_provenance_and_unchanged(&[], policy, vec![(nonconflicting, None)], &required, true)
                    .await,
                Err(BundleRegistryError::BundleRegistryData(msg)) if msg.contains("test/arch is missing or has changed")
            ));
            assert!(
                reg.install_batch_with_provenance_and_unchanged(
                    &[],
                    policy,
                    vec![],
                    &required,
                    true
                )
                .await
                .is_err()
            );
            assert_eq!(reg.generation().await?, 2);
        }
        Ok(())
    }

    #[tokio::test]
    async fn checked_batch_reverifies_skipped_official_bundle_at_commit()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("registry.sqlite3");
        let mut installer = BundleRegistry::connect(&path.to_string_lossy()).await?;
        let other = BundleRegistry::connect(&path.to_string_lossy()).await?;
        let (_, _, candidate, mut provenance) = archive_fixture("1.0.0");
        let (root, signature) = signed_v1_archive_fixture();
        std::fs::write(dir.path().join("trusted_root.json"), root)?;
        installer.trusted_root_dir = Some(dir.path().to_path_buf());
        provenance.sigstore_bundle_json = signature;
        let policy = NamespaceInstallPolicy::DenyConflicts;
        installer
            .install_with_provenance(&[], policy, candidate.clone(), Some(provenance))
            .await?;
        assert_archive_tier(&installer, TrustTier::Official).await?;

        let required = [RequiredUnchangedBundle {
            bundle_id: "test/arch".into(),
            source_digest: candidate.source_digest,
            prepared_digest: candidate.prepared_digest.clone(),
            require_official_archive_sha256: Some(candidate.source_digest),
        }];
        let incoming = agent_candidate("test/other", "1.0.0", "other", "other", None, [2; 32]);
        let prepared =
            PreparedCatalog::decode(&incoming.prepared_bytes, &incoming.prepared_digest)?;
        let incoming =
            VerifiedInstallCandidate::from_prepared(incoming.source_digest, &prepared, 2)?;
        let items = [(&incoming, false)];
        let plan = || installer.plan_install_batch_checked(&[], policy, &items, &required, true);
        let install = || {
            installer.install_batch_with_provenance_and_unchanged(
                &[],
                policy,
                vec![(incoming.clone(), None)],
                &required,
                true,
            )
        };
        let assert_provenance_error = |error| {
            assert!(
                matches!(error, BundleRegistryError::BundleRegistryData(ref msg)
                    if msg.contains("official provenance for requested bundle test/arch")
                    && msg.contains("reselect bundles")),
                "{error}"
            );
        };

        // Preview and commit must verify the archive even when the row still claims official.
        let archive_path = archive_path_in(
            installer.archive_cache_dir().unwrap(),
            &candidate.source_digest,
        );
        let backup = archive_path.with_extension("backup");
        std::fs::rename(&archive_path, &backup)?;
        assert_provenance_error(plan().await.unwrap_err());
        assert_provenance_error(install().await.unwrap_err());
        std::fs::rename(&backup, &archive_path)?;
        assert_eq!(plan().await?[0].action, BundleInstallAction::Install);

        other.uninstall("test/arch").await?;
        other.install(&[], policy, candidate.clone()).await?;
        let generation = other.generation().await?;
        assert_provenance_error(install().await.unwrap_err());

        let snapshot = installer.snapshot().await?;
        assert_eq!(snapshot.generation, generation);
        let [record] = snapshot.bundles.as_slice() else {
            panic!("the refused batch changed the installed bundle set");
        };
        assert_eq!(record.bundle_id, "test/arch");
        assert_eq!(record.prepared_bytes, candidate.prepared_bytes);
        assert_eq!(record.prepared_digest, candidate.prepared_digest);
        assert_eq!(record.source_digest, candidate.source_digest);
        assert_eq!(record.trust_tier, TrustTier::Local);
        assert_eq!(record.archive_sha256, None);
        assert!(record.sigstore_bundle_json.is_none());

        // The prepared bytes alone also cannot authorize a skip when no signature is required.
        let mut required = required;
        required[0].require_official_archive_sha256 = None;
        required[0].source_digest = [0xff; 32];
        assert!(matches!(
            installer.plan_install_batch_checked(&[], policy, &[], &required, false).await,
            Err(BundleRegistryError::BundleRegistryData(msg)) if msg.contains("test/arch is missing or has changed")
        ));
        assert!(matches!(
            installer.install_batch_with_provenance_and_unchanged(&[], policy, vec![], &required, false).await,
            Err(BundleRegistryError::BundleRegistryData(msg)) if msg.contains("test/arch is missing or has changed")
        ));
        Ok(())
    }

    #[tokio::test]
    async fn native_publication_waits_for_batch_commit() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let reg =
            BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
        let lib = b"batch-native";
        let (prepared, native) =
            native_cli_candidate("test/native", "1.0.0", "native", lib, [1; 32]);
        let (_, sha) = crate::bundle::native_library_identity(&prepared.bundles()[0]).unwrap();
        let path = reg.native_library_path(sha).unwrap();
        let other = agent_candidate("test/other", "1.0.0", "other", "other", None, [2; 32]);
        let policy = NamespaceInstallPolicy::DenyConflicts;
        sqlx::query(
            "CREATE TRIGGER refuse_other BEFORE INSERT ON installed_bundle
             WHEN NEW.bundle_id = 'test/other'
             BEGIN SELECT RAISE(ABORT, 'test write failure'); END",
        )
        .execute(&reg.pool)
        .await?;

        let error = reg
            .install_batch_with_provenance(
                &[],
                policy,
                vec![(native.clone(), None), (other.clone(), None)],
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("test write failure"), "{error}");
        let cache = reg.native_cache_dir();
        assert!(!cache.exists() || std::fs::read_dir(&cache)?.next().is_none());
        assert!(reg.snapshot().await?.bundles.is_empty());

        sqlx::query("DROP TRIGGER refuse_other")
            .execute(&reg.pool)
            .await?;
        reg.install_batch_with_provenance(&[], policy, vec![(native, None), (other, None)])
            .await?;
        assert_eq!(std::fs::read(path)?, lib);
        Ok(())
    }

    #[tokio::test]
    async fn archive_reclamation_is_namespaced_preserves_concurrent_reinstall_and_cleans_orphans()
    -> Result<(), Box<dyn std::error::Error>> {
        // 1. Archive reclamation is namespaced per DB file and preserves unmanaged files.
        {
            let dir = tempfile::tempdir()?;
            let a =
                BundleRegistry::connect(&dir.path().join("a.sqlite3").to_string_lossy()).await?;
            let mut b =
                BundleRegistry::connect(&dir.path().join("b.sqlite3").to_string_lossy()).await?;
            let (archive, _, cand, mut prov) = archive_fixture("1.0.0");
            let (root, sig) = signed_v1_archive_fixture();
            std::fs::write(dir.path().join("trusted_root.json"), root)?;
            b.trusted_root_dir = Some(dir.path().to_path_buf());
            prov.sigstore_bundle_json = sig;
            let policy = NamespaceInstallPolicy::DenyConflicts;
            a.install_with_provenance(&[], policy, cand.clone(), Some(prov.clone()))
                .await?;
            let sha = cand.source_digest;
            b.install_with_provenance(&[], policy, cand, Some(prov))
                .await?;

            let a_dir = a.archive_cache_dir().unwrap();
            let b_dir = b.archive_cache_dir().unwrap();
            let root = dir.path().canonicalize()?;
            assert_eq!(a_dir, root.join("a.sqlite3.archives"));
            assert_eq!(b_dir, root.join("b.sqlite3.archives"));
            let unmanaged = [
                a_dir.join("backup.hyabundle"),
                a_dir.join(format!("{}.hyabundle", "A".repeat(64))),
                a_dir.join(format!("{}.hyabundle", "g".repeat(64))),
            ];
            for path in &unmanaged {
                std::fs::write(path, b"backup")?;
            }
            let _b_lock = b.lock_archives(false).await?;
            tokio::time::timeout(Duration::from_secs(5), a.uninstall("test/arch")).await??;
            assert!(!archive_path_in(a_dir, &sha).exists());
            assert_eq!(std::fs::read(archive_path_in(b_dir, &sha))?, archive);
            for path in unmanaged {
                assert_eq!(std::fs::read(path)?, b"backup");
            }
            assert_archive_tier(&b, TrustTier::Official).await?;
        }

        // 2. Reclamation preserves a concurrent reinstall and removes orphan archives while keeping staging files.
        {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("registry.sqlite3");
            let remover = BundleRegistry::connect(&path.to_string_lossy()).await?;
            let installer = BundleRegistry::connect(&path.to_string_lossy()).await?;
            let (_, prep, cand, mut prov) = archive_fixture("1.0.0");
            let policy = NamespaceInstallPolicy::DenyConflicts;
            remover
                .install_with_provenance(&[], policy, cand.clone(), Some(prov.clone()))
                .await?;
            let arch_dir = installer.archive_cache_dir().unwrap();
            let arch_path = archive_path_in(arch_dir, &cand.source_digest);
            assert!(prov.externalize_into(arch_dir));
            let verified = VerifiedInstallCandidate::from_prepared(cand.source_digest, &prep, 2)?;

            let lock = installer.lock_archives(false).await?.unwrap();
            let exclusive = File::options()
                .read(true)
                .write(true)
                .open(dir.path().join(".archives.lock"))?;
            assert!(matches!(
                exclusive.try_lock(),
                Err(std::fs::TryLockError::WouldBlock)
            ));
            let uninstall = tokio::spawn(async move { remover.uninstall("test/arch").await });
            tokio::time::timeout(Duration::from_secs(5), async {
                while installer.generation().await.unwrap() < 2 {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            drop(lock);

            let reinstall = installer
                .install_batch_with_provenance_checked(
                    &[],
                    policy,
                    vec![(verified.clone(), Some(prov.clone()))],
                    true,
                )
                .await;
            uninstall.await??;
            if matches!(reinstall, Err(BundleRegistryError::BundleRegistryBusy)) {
                installer
                    .install_batch_with_provenance_checked(
                        &[],
                        policy,
                        vec![(verified, Some(prov))],
                        true,
                    )
                    .await?;
            } else {
                reinstall?;
            }
            assert!(arch_path.is_file());
            let (_, _, replacement, proof) = archive_fixture("1.1.0");
            let replacement_path = archive_path_in(arch_dir, &replacement.source_digest);
            let orphan_path = archive_path_in(arch_dir, &[0xab; 32]);
            let staging_path = arch_dir.join(".archive-active.hyabundle");
            std::fs::write(&orphan_path, b"abandoned")?;
            std::fs::write(&staging_path, b"staged")?;
            installer
                .install_with_provenance(&[], policy, replacement, Some(proof))
                .await?;
            assert!(!arch_path.exists());
            assert!(!orphan_path.exists());
            assert!(staging_path.exists());
            assert!(replacement_path.is_file());
            installer.uninstall("test/arch").await?;
            assert!(!replacement_path.exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn reader_holds_archive_through_verification_after_replacement()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("registry.sqlite3");
        let mut reader = BundleRegistry::connect(&path.to_string_lossy()).await?;
        let writer = BundleRegistry::connect(&path.to_string_lossy()).await?;
        let (_, _, cand, mut prov) = archive_fixture("1.0.0");
        let (root, sig) = signed_v1_archive_fixture();
        std::fs::write(dir.path().join("trusted_root.json"), root)?;
        reader.trusted_root_dir = Some(dir.path().to_path_buf());
        prov.sigstore_bundle_json = sig;
        let archive_path =
            archive_path_in(reader.archive_cache_dir().unwrap(), &cand.source_digest);
        let policy = NamespaceInstallPolicy::DenyConflicts;
        reader
            .install_with_provenance(&[], policy, cand, Some(prov))
            .await?;

        let pause = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        let snapshot = tokio::spawn({
            let pause = pause.clone();
            let reader = reader.clone();
            async move {
                reader
                    .verified_snapshot(None, std::convert::identity, Some(&pause))
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(5), pause.0.notified()).await?;
        let (_, _, replacement, _) = archive_fixture("1.1.0");
        let upgrade = tokio::spawn(async move { writer.install(&[], policy, replacement).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while reader.generation().await.unwrap() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let exclusive = File::options()
            .read(true)
            .write(true)
            .open(dir.path().join(".archives.lock"))?;
        assert!(matches!(
            exclusive.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        assert!(archive_path.is_file());
        assert!(!upgrade.is_finished());
        pause.1.notify_one();

        let (generation, bundles, _) =
            tokio::time::timeout(Duration::from_secs(5), snapshot).await???;
        assert_eq!(generation, 1);
        assert_eq!(bundles[0].trust_tier, TrustTier::Official);
        tokio::time::timeout(Duration::from_secs(5), upgrade).await???;
        assert!(!archive_path.exists());
        Ok(())
    }

    #[tokio::test]
    async fn external_archive_storage_memory_fallback_and_inline_repair()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let reg =
            BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
        let (archive, prep, cand, prov) = archive_fixture("1.0.0");
        let sha = cand.source_digest;
        validate_provenance(&cand, Some(&prov))?;
        let mut wrong_cand = cand.clone();
        wrong_cand.source_digest = [0xff; 32];
        assert!(validate_provenance(&wrong_cand, Some(&prov)).is_err());
        let mut unverified_prov = prov.clone();
        unverified_prov.verified_prepared_digest = None;
        validate_provenance(&cand, Some(&unverified_prov))?;

        // File-backed install externalizes signed_archive to archives/<sha>.hyabundle.
        reg.install_with_provenance(
            &[],
            NamespaceInstallPolicy::DenyConflicts,
            cand.clone(),
            Some(prov.clone()),
        )
        .await?;
        let inline_len: Option<i64> = sqlx::query_scalar(
            "SELECT length(signed_archive) FROM installed_bundle WHERE bundle_id = 'test/arch'",
        )
        .fetch_one(&reg.pool)
        .await?;
        assert_eq!(inline_len, None);
        let arch_path = dir
            .path()
            .join("archives")
            .join(format!("{}.hyabundle", hex::encode(sha)));
        assert_eq!(std::fs::read(&arch_path)?, archive);
        assert_archive_tier(&reg, TrustTier::Local).await?;

        sqlx::query("UPDATE installed_bundle SET signed_archive = ? WHERE bundle_id = 'test/arch'")
            .bind(b"tampered-inline-archive".as_slice())
            .execute(&reg.pool)
            .await?;
        let snap_tampered = reg.snapshot_with_catalogs().await?;
        assert_eq!(snap_tampered.bundles[0].trust_tier, TrustTier::Local);

        reg.uninstall("test/arch").await?;
        assert!(!arch_path.exists());

        let mut pre_ext_prov = prov.clone();
        let arch_dir = dir.path().join("archives");
        assert!(pre_ext_prov.externalize_into(&arch_dir));
        assert!(pre_ext_prov.archive_bytes().is_none());
        let verified_cand = VerifiedInstallCandidate::from_prepared(sha, &prep, 43)?;
        let outcomes = reg
            .install_batch_verified(
                &[],
                NamespaceInstallPolicy::DenyConflicts,
                vec![(verified_cand, Some(pre_ext_prov))],
            )
            .await?;
        assert_eq!(outcomes.len(), 1);
        let inline_after_pre_ext: Option<i64> = sqlx::query_scalar(
            "SELECT length(signed_archive) FROM installed_bundle WHERE bundle_id = 'test/arch'",
        )
        .fetch_one(&reg.pool)
        .await?;
        assert_eq!(inline_after_pre_ext, None);
        assert_eq!(std::fs::read(&arch_path)?, archive);
        reg.uninstall("test/arch").await?;

        // In-memory registry keeps signed_archive inline and reinstall repairs same-length corruption.
        let mut mem = BundleRegistry::connect(":memory:").await?;
        let (root, sig) = signed_v1_archive_fixture();
        std::fs::write(dir.path().join("trusted_root.json"), root)?;
        mem.trusted_root_dir = Some(dir.path().to_path_buf());
        let mut signed_prov = prov;
        signed_prov.sigstore_bundle_json = sig;
        let policy = NamespaceInstallPolicy::DenyConflicts;
        mem.install_with_provenance(&[], policy, cand.clone(), Some(signed_prov.clone()))
            .await?;
        let mem_inline_len: Option<i64> = sqlx::query_scalar(
            "SELECT length(signed_archive) FROM installed_bundle WHERE bundle_id = 'test/arch'",
        )
        .fetch_one(&mem.pool)
        .await?;
        assert_eq!(mem_inline_len, Some(archive.len() as i64));
        assert_archive_tier(&mem, TrustTier::Official).await?;

        let mut corrupted = archive;
        corrupted[0] ^= 1;
        sqlx::query("UPDATE installed_bundle SET signed_archive = ? WHERE bundle_id = 'test/arch'")
            .bind(corrupted)
            .execute(&mem.pool)
            .await?;
        assert_archive_tier(&mem, TrustTier::Local).await?;
        assert_eq!(
            mem.install_with_provenance(&[], policy, cand.clone(), Some(signed_prov.clone()))
                .await?,
            BundleInstallOutcome::Replaced { generation: 2 },
        );
        assert_archive_tier(&mem, TrustTier::Official).await?;
        assert_eq!(
            mem.install_with_provenance(&[], policy, cand, Some(signed_prov))
                .await?,
            BundleInstallOutcome::Unchanged { generation: 2 },
        );
        Ok(())
    }

    #[tokio::test]
    async fn reclaim_unreferenced_archives_defers_while_other_release_lease_active()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let reg =
            BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
        let archive_dir = reg.archive_cache_dir().unwrap().to_path_buf();
        std::fs::create_dir_all(&archive_dir)?;
        let orphan = archive_dir.join(format!("{}.hyabundle", "a".repeat(64)));
        std::fs::write(&orphan, b"orphan-archive")?;

        let prefix_tmp = tempfile::tempdir()?;
        let prefix = prefix_tmp.path().canonicalize()?;
        let rel_old = crate::install_layout::releases_dir(&prefix).join("0.63.0-old");
        let rel_cur = crate::install_layout::releases_dir(&prefix).join("0.64.0-cur");
        for rel in [&rel_old, &rel_cur] {
            std::fs::create_dir_all(rel.join("bin"))?;
            std::fs::write(rel.join("bin/hya"), "#!/bin/sh\n")?;
            std::fs::File::create(rel.join(crate::install_layout::LEASE_FILE))?;
            std::fs::write(rel.join(crate::install_layout::COMPLETE_MARKER), "ok\n")?;
        }
        crate::install_layout::atomic_symlink_swap(
            &crate::install_layout::current_link(&prefix),
            Path::new("releases/0.64.0-cur"),
        )?;

        // While rel_old holds a lease, unreferenced archive reclamation must defer.
        let leases = crate::install_layout::acquire_release_leases(&rel_old);
        assert!(!leases.is_empty());
        reg.reclaim_unreferenced_archives_for_prefix(Some(&prefix))
            .await?;
        assert!(orphan.is_file(), "orphan archive deleted while lease held");

        // Once the lease drops, reclamation removes the orphan archive.
        drop(leases);
        reg.reclaim_unreferenced_archives_for_prefix(Some(&prefix))
            .await?;
        assert!(
            !orphan.exists(),
            "orphan archive not reclaimed after lease drop"
        );
        Ok(())
    }

    #[tokio::test]
    async fn commit_and_rollback_update_plan_uses_short_cas_transactions()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let reg =
            BundleRegistry::connect(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
        let v1 = agent_candidate("test/agent", "1.0.0", "agent", "agent", None, [1; 32]);
        let v2 = agent_candidate("test/agent", "2.0.0", "agent", "agent", None, [2; 32]);
        let v3 = agent_candidate("test/agent", "3.0.0", "agent", "agent", None, [3; 32]);
        reg.install_with_provenance(&[], NamespaceInstallPolicy::DenyConflicts, v1, None)
            .await?;

        let snap1 = reg.snapshot().await?;
        assert_eq!(snap1.bundles[0].version, "1.0.0");

        // Stale generation CAS mismatch is rejected.
        assert!(
            reg.commit_update_replacements(
                snap1.generation + 99,
                &[],
                vec![(v2.clone(), None)],
                true,
                true,
            )
            .await
            .is_err()
        );

        // Matching generation commits cleanly and emits rollback snapshot.
        let rb = reg
            .commit_update_replacements(snap1.generation, &[], vec![(v2, None)], true, true)
            .await?;
        assert_eq!(reg.snapshot().await?.bundles[0].version, "2.0.0");
        assert_eq!(rb.previous.len(), 1);
        assert_eq!(rb.previous[0].version, "1.0.0");

        // Rollback restores 1.0.0 cleanly.
        let _ = reg.rollback_update_plan(&rb).await?;
        assert_eq!(reg.snapshot().await?.bundles[0].version, "1.0.0");

        // Rollback refuses to overwrite concurrent changes (CAS check) and returns inverse snapshot.
        let snap_after = reg.snapshot().await?;
        let rb2 = reg
            .commit_update_replacements(snap_after.generation, &[], vec![(v3, None)], true, true)
            .await?;
        assert!(reg.rollback_update_plan(&rb).await.is_err());
        let inv = reg.rollback_update_plan(&rb2).await?;
        assert_eq!(reg.snapshot().await?.bundles[0].version, "1.0.0");
        // Applying the inverse snapshot compensates back to 3.0.0 and produces a fresh rollback.
        let fresh_rb = reg.rollback_update_plan(&inv).await?;
        assert_eq!(reg.snapshot().await?.bundles[0].version, "3.0.0");
        let _ = reg.rollback_update_plan(&fresh_rb).await?;
        assert_eq!(reg.snapshot().await?.bundles[0].version, "1.0.0");
        Ok(())
    }

    #[tokio::test]
    async fn identity_snapshot_never_tears_generation_and_commit_id_under_concurrent_writes()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db_path = dir
            .path()
            .join("registry.sqlite3")
            .to_string_lossy()
            .into_owned();
        let writer_reg = std::sync::Arc::new(BundleRegistry::connect(&db_path).await?);
        let reader_reg = BundleRegistry::connect(&db_path).await?;
        let v1 = agent_candidate("test/agent", "1.0.0", "agent", "agent", None, [1; 32]);
        let v2 = agent_candidate("test/agent", "2.0.0", "agent", "agent", None, [2; 32]);
        writer_reg
            .install_with_provenance(
                &[],
                NamespaceInstallPolicy::OverwriteConflicts,
                v1.clone(),
                None,
            )
            .await?;

        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_done = done.clone();
        let writer_handle = tokio::spawn({
            let reg = writer_reg.clone();
            async move {
                for i in 0..30u32 {
                    let cand = if i % 2 == 0 { v2.clone() } else { v1.clone() };
                    reg.install_with_provenance(
                        &[],
                        NamespaceInstallPolicy::OverwriteConflicts,
                        cand,
                        None,
                    )
                    .await
                    .unwrap();
                }
                writer_done.store(true, std::sync::atomic::Ordering::Release);
            }
        });

        let mut observed = Vec::new();
        while !done.load(std::sync::atomic::Ordering::Acquire) {
            let snap = reader_reg.identity_snapshot(Some(1)).await?;
            let (_, commit_id) = snap.identity.expect("initialized identity");
            observed.push((snap.generation, commit_id, snap.history_commit));
            tokio::task::yield_now().await;
        }
        writer_handle.await?;
        assert!(!observed.is_empty());

        let mut history = std::collections::BTreeMap::new();
        let rows: Vec<(i64, String)> =
            sqlx::query_as("SELECT generation, commit_id FROM bundle_registry_commit_history")
                .fetch_all(&reader_reg.pool)
                .await?;
        for (row_gen, cid) in rows {
            history.insert(u64::try_from(row_gen).unwrap(), cid);
        }
        let gen1_commit = history.get(&1).cloned();
        for (obs_gen, commit_id, hist_gen1) in observed {
            assert_eq!(
                history.get(&obs_gen).map(String::as_str),
                Some(commit_id.as_str()),
                "identity_snapshot tore generation {obs_gen} from commit_id {commit_id}"
            );
            assert_eq!(hist_gen1, gen1_commit);
        }
        Ok(())
    }
}
