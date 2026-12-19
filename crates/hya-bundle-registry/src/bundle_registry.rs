//! Durable installed-bundle registry (separate SQLite DB from the session store).

mod blob;
mod replacements;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub use crate::bundle::installed::{
    BundleProfileOverrides, UnreadableBundleRegistryRecord, VerifiedRegistrySnapshot,
};
use crate::bundle::{
    Bundle, BundleCatalog, CliCommand, PreparedCatalog, PreparedRuntimeKind, TrustTier,
    inspect_public_package_prepared_only,
};
use crate::bundle_trust::{BundleVerifier, OfficialPolicy};
use sha2::{Digest, Sha256};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, Sqlite, Transaction};

pub fn bundle_registry_path() -> PathBuf {
    crate::version::paths::bundle_dir().join("registry.sqlite3")
}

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
const NATIVE_ABI_MAJOR: i64 = 3;
const BUNDLE_MIGRATIONS: hya_sqlite_migrations::EmbeddedMigrations = &[
    (
        1,
        "init",
        include_str!("../bundle_migrations/0001_init.sql"),
    ),
    (
        2,
        "disabled",
        include_str!("../bundle_migrations/0002_disabled.sql"),
    ),
    (
        3,
        "trust",
        include_str!("../bundle_migrations/0003_trust.sql"),
    ),
    (
        4,
        "fastpath cache",
        include_str!("../bundle_migrations/0004_fastpath_cache.sql"),
    ),
    (
        5,
        "listing cache",
        include_str!("../bundle_migrations/0005_listing_cache.sql"),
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
pub enum InstallScope {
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
    #[derive(Clone)] pub struct BundleCliCacheEntry { pub bundle_id: String, pub dedicated_profile: Option<String>, pub overrides: Option<String>, pub requires: Vec<String>, pub cli: Vec<CliCommand> }
    #[derive(Clone, Eq, PartialEq)] pub struct InstalledBundleSummary {
        pub bundle_id: String, pub version: String, pub publisher: String,
        pub source_digest: [u8; 32], pub prepared_digest: String,
        pub trust_tier: TrustTier, pub requires_official_replacement: bool, pub archive_sha256: Option<[u8; 32]>,
        pub native_abi_major: Option<u32>, pub bundle: Bundle,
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

pub struct StagedNativeAbi {
    pool: sqlx::SqlitePool,
    transaction: Transaction<'static, Sqlite>,
    rollback: NativeAbiRollback,
}
#[must_use]
pub struct NativeAbiRollback {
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
    pub trust_tier: String,
    pub(crate) archive_sha256_hex: Option<String>,
    pub sigstore_bundle_json: Option<String>,
    pub(crate) signed_archive_b64: Option<String>,
    pub(crate) prepared_digest: String,
    pub(crate) prepared_bytes_b64: String,
    pub(crate) installed_at: i64,
}

/// Serializable CAS rollback snapshot emitted by `update-preflight --commit`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct UpdateRegistryRollback {
    pub committed_generation: u64,
    pub(crate) previous: Vec<SavedRegistryRecord>,
    #[serde(default)]
    pub(crate) inserted_ids: Vec<String>,
    /// Persistent unique identity of the `registry.sqlite3` database that created this snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_id: Option<String>,
    /// Per-commit unique token recorded transactionally when this snapshot's state was committed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_id: Option<String>,
    /// Commit token observed immediately before this transaction rotated `commit_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_commit_id: Option<String>,
    /// Relative `current` symlink target (`releases/<id>`) that owns this rollback snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_release_target: Option<String>,
    /// Relative `previous` symlink target (`releases/<id>`) that this snapshot restores to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_release_target: Option<String>,
}

/// Outcome of applying an [`UpdateRegistryRollback`] with strict CAS generation & identity checks.
#[derive(Clone, Debug)]
pub enum RollbackApplyOutcome {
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
pub struct RegistryIdentitySnapshot {
    pub generation: u64,
    pub identity: Option<(String, String)>,
    pub history_commit: Option<String>,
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

pub const fn trust_tier_label(t: TrustTier) -> &'static str {
    match t {
        TrustTier::Official => "official",
        TrustTier::Verified => "verified",
        TrustTier::Local => "local",
    }
}

impl BundleRegistryRecord {
    fn from_candidate(
        bundle: &Bundle,
        cand: BundleInstallCandidate,
        provenance: Option<BundleInstallProvenance>,
        archive_cache_dir: Option<&Path>,
    ) -> Result<Self, BundleRegistryError> {
        let (archive_sha256, sigstore_bundle_json, signed_archive, trust_tier) = match provenance {
            Some(p) => {
                let sha = p.archive_sha256;
                let sig = p.sigstore_bundle_json.clone();
                let tier = p.trust_tier;
                let inline = p
                    .into_archive_for_storage(archive_cache_dir)
                    .map_err(data_err)?;
                (Some(sha), Some(sig), inline, tier)
            }
            None => (None, None, None, TrustTier::Local),
        };
        let id = bundle.identity();
        Ok(Self {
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
        })
    }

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
    pub fn verify(archive: Vec<u8>, sig: String) -> anyhow::Result<Self> {
        Self::verify_inner(archive, None, sig)
    }

    pub fn verify_expected_sha256(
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
    pub fn verify_with_verified_prepared(
        archive: Vec<u8>,
        sig: String,
        prepared_digest: String,
    ) -> anyhow::Result<Self> {
        let mut proof = Self::verify(archive, sig)?;
        proof.verified_prepared_digest = Some(prepared_digest);
        Ok(proof)
    }

    pub fn with_verified_prepared_digest(mut self, prepared_digest: String) -> Self {
        self.verified_prepared_digest = Some(prepared_digest);
        self
    }

    pub fn archive_bytes(&self) -> Option<&[u8]> {
        match &self.archive {
            ProvenanceArchive::Inline(bytes) => Some(bytes),
            ProvenanceArchive::Staged { .. } => None,
        }
    }

    /// Stages verified bytes on disk to bound batch memory. Commit publishes the archive
    /// under its digest while holding the lock that excludes reclamation.
    pub fn externalize_into(&mut self, dir: &Path) -> bool {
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

    pub fn archive_sha256(&self) -> [u8; 32] {
        self.archive_sha256
    }

    pub fn trust_tier(&self) -> TrustTier {
        self.trust_tier
    }

    pub fn sigstore_bundle_json(&self) -> &str {
        &self.sigstore_bundle_json
    }
}

impl VerifiedInstallCandidate {
    pub fn from_prepared(
        source_digest: [u8; 32],
        prepared: &PreparedCatalog,
        installed_at: i64,
    ) -> Result<Self, BundleRegistryError> {
        let bundle = prepared.bundle();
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
    pub async fn commit(self) -> Result<NativeAbiRollback, BundleRegistryError> {
        self.transaction.commit().await?;
        checkpoint_wal_truncate(&self.pool).await;
        Ok(self.rollback)
    }
}

impl NativeAbiRollback {
    pub async fn restore(self, reg: &BundleRegistry) -> Result<(), BundleRegistryError> {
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
    pub fn archive_cache_dir(&self) -> Option<&Path> {
        self.archive_store.as_ref().map(|store| store.dir.as_path())
    }
    pub fn native_library_path(&self, sha: &str) -> Option<PathBuf> {
        crate::bundle::native_library_path_in(&self.native_cache_dir, sha)
    }
    /// Open an installed-package database. Profile discovery is lazy, and is
    /// only used to translate pre-profile global disables in the migration
    /// transaction. An error leaves that upgrade retryable.
    pub async fn connect(
        path: &str,
        profiles: impl Fn() -> anyhow::Result<Vec<String>>,
    ) -> Result<Self, BundleRegistryError> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match Self::connect_once(path, &profiles).await {
                Err(e) if setup_busy(&e) && Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                res => return res,
            }
        }
    }
    async fn connect_once(
        path: &str,
        profiles: impl FnOnce() -> anyhow::Result<Vec<String>>,
    ) -> Result<Self, BundleRegistryError> {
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
        if let Err(error) = Self::migrate(&pool, profiles).await {
            pool.close().await;
            return Err(error);
        }
        let native_cache_dir = resolve_native_cache_dir(path);
        let db_filename: String =
            sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name = 'main'")
                .fetch_one(&pool)
                .await?;
        let archive_store = resolve_archive_store(Path::new(&db_filename));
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
    pub async fn profile_overrides(
        &self,
        profile: &str,
    ) -> Result<BundleProfileOverrides, BundleRegistryError> {
        Self::profile_overrides_in(&self.pool, profile).await
    }

    async fn profile_overrides_in<'e>(
        executor: impl sqlx::Executor<'e, Database = Sqlite>,
        profile: &str,
    ) -> Result<BundleProfileOverrides, BundleRegistryError> {
        let mut overrides = BundleProfileOverrides::default();
        for (id, enabled) in sqlx::query_as::<_, (String, bool)>(
            "SELECT bundle_id, 0 FROM bundle_profile_disabled WHERE profile = ?1
             UNION ALL
             SELECT bundle_id, 1 FROM bundle_profile_enabled WHERE profile = ?1",
        )
        .bind(profile)
        .fetch_all(executor)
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
                prepared
                    .bundle()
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

    /// Record the first retirement and disable atomically. The marker survives
    /// `bundle enable`: a later update must not override that user's choice.
    pub async fn reconcile_retirements(
        &self,
        generation: u64,
        profiles: &BTreeSet<String>,
        retired: &BTreeMap<String, bool>,
    ) -> Result<Vec<String>, BundleRegistryError> {
        let mut tx = begin_immediate(&self.pool).await?;
        if Self::generation_in(&mut tx).await? != generation {
            return Err(data_err(
                "installed bundles changed during retirement check",
            ));
        }
        // Local bookkeeping only, like the profile overrides. No registry
        // protocol or migration change; uninstall drops the matching flags.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS bundle_profile_retired (
            profile TEXT NOT NULL,
            bundle_id TEXT NOT NULL REFERENCES installed_bundle(bundle_id) ON DELETE CASCADE,
            PRIMARY KEY (profile, bundle_id)
        ) WITHOUT ROWID",
        )
        .execute(&mut *tx)
        .await?;
        let mut changed = Vec::new();
        for (id, missing) in retired {
            if !missing {
                sqlx::query("DELETE FROM bundle_profile_retired WHERE bundle_id = ?")
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
                continue;
            }
            let mut first = false;
            for profile in profiles {
                if sqlx::query("INSERT OR IGNORE INTO bundle_profile_retired(profile, bundle_id) VALUES (?, ?)")
                    .bind(profile).bind(id).execute(&mut *tx).await?.rows_affected() == 0 {
                    continue;
                }
                first = true;
                for sql in [
                    "DELETE FROM bundle_profile_enabled WHERE profile = ? AND bundle_id = ?",
                    "INSERT OR IGNORE INTO bundle_profile_disabled(profile, bundle_id) VALUES (?, ?)",
                ] {
                    sqlx::query(sql)
                        .bind(profile)
                        .bind(id)
                        .execute(&mut *tx)
                        .await?;
                }
            }
            if first {
                changed.push(id.clone());
            }
        }
        if !changed.is_empty() {
            advance_generation(&mut tx, generation).await?;
        }
        tx.commit().await?;
        Ok(changed)
    }

    pub async fn installed_summaries(
        &self,
    ) -> Result<(u64, BTreeMap<String, InstalledBundleSummary>), BundleRegistryError> {
        let snap = self.snapshot_with_catalogs().await?;
        let summaries = snap
            .bundles
            .into_iter()
            .map(|loaded| {
                let record = loaded.record;
                let bundle =
                    crate::bundle::without_native_library_payload(loaded.prepared.bundle());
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
        let VerifiedRegistrySnapshot {
            generation,
            bundles,
            unreadable,
            ..
        } = self
            .verified_snapshot(
                None,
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
        profile: Option<&str>,
        keep: fn(LoadedBundleRegistryRecord) -> T,
        #[cfg(test)] after_capture: Option<&(tokio::sync::Notify, tokio::sync::Notify)>,
    ) -> Result<VerifiedRegistrySnapshot<T>, BundleRegistryError> {
        let archive_lock = self.lock_archives(false).await?.map(Arc::new);
        let mut tx = self.pool.begin().await?;
        let generation = Self::generation_in(&mut tx).await?;
        let profile_overrides = match profile {
            Some(profile) => Self::profile_overrides_in(&mut *tx, profile).await?,
            None => BundleProfileOverrides::default(),
        };
        let (records, ready) = if let Some(dir) = &native_cache_dir {
            let (transaction, records, ready) = runtime_records(
                tx,
                dir.clone(),
                self.archive_cache_dir().map(Path::to_path_buf),
                archive_lock.clone(),
                #[cfg(test)]
                self.trusted_root_dir.clone(),
            )
            .await?;
            tx = transaction;
            (records, ready)
        } else {
            let records = sqlx::query(INSTALLED_ROWS)
                .fetch_all(&mut *tx)
                .await?
                .into_iter()
                .map(|row| record_from_row(&row))
                .collect::<Result<Vec<_>, _>>()?;
            (records, BTreeMap::new())
        };
        tx.commit().await?;

        #[cfg(test)]
        if let Some((captured, resume)) = after_capture {
            captured.notify_one();
            resume.notified().await;
        }

        let verified = verify_records_parallel(
            records,
            ready,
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
        Ok(VerifiedRegistrySnapshot {
            generation,
            bundles,
            unreadable,
            profile_overrides,
        })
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

    pub async fn plan_install_batch_verified(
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

    pub async fn install_batch_verified(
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
                map_install_items(items, workers, validate_one)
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
                    let record = BundleRegistryRecord::from_candidate(
                        &item.stripped,
                        item.cand,
                        item.prov,
                        archive_cache_dir.as_deref(),
                    )?;
                    Ok((item.plan, Some((record, is_native, item.stripped))))
                };
                let workers = write_count.min(parallel_verify_workers());
                map_install_items(planned, workers, prepare_one)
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
                            extract_native_library(&native_cache_dir, prep.bundle())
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

    pub async fn reclaim_unreferenced_archives(&self) -> Result<(), BundleRegistryError> {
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
    pub async fn reclaim_unreferenced_archives_for_prefix(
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
        let snapshot = self
            .verified_snapshot(
                Some(self.native_cache_dir.clone()),
                None,
                |loaded| loaded.prepared,
                #[cfg(test)]
                None,
            )
            .await?;
        Ok((snapshot.generation, snapshot.bundles, snapshot.unreadable))
    }

    pub async fn verified_profile(
        &self,
        profile: &str,
    ) -> Result<VerifiedRegistrySnapshot, BundleRegistryError> {
        self.verified_snapshot(
            Some(self.native_cache_dir.clone()),
            Some(profile),
            |loaded| Arc::new(loaded.prepared),
            #[cfg(test)]
            None,
        )
        .await
    }

    /// Display-only catalogs for `hya bundle list`, `search`, `GET /v2/bundles`
    /// and [`Self::cli_entries`]. Serves rows from the listing cache and
    /// decodes `prepared_bytes` only for misses, then backfills them best-effort.
    /// Catalogs come in no particular order.
    /// It never reads archives, verifies trust, or touches native libraries:
    /// every catalog reports `TrustTier::Local` and must not be used to load
    /// or authorize a bundle.
    pub async fn listing_catalogs(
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
                    .into_runtime_metadata();
                let json = listing_json(prepared.bundle());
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

    /// CLI contributions of every readable installed bundle, from the listing
    /// cache. They only build the command tree: a mounted command runs through
    /// the verified runtime. Verification never changes these fields, so
    /// hashing and verifying every archive here would buy nothing.
    pub async fn cli_entries(&self) -> Result<Vec<BundleCliCacheEntry>, BundleRegistryError> {
        let mut catalogs = self.listing_catalogs().await?.0;
        catalogs.sort_unstable_by(|a, b| a.bundle().identity().id.cmp(&b.bundle().identity().id));
        Ok(catalogs
            .into_iter()
            .map(|prepared| {
                let bundle = prepared.bundle();
                BundleCliCacheEntry {
                    bundle_id: bundle.identity().id.clone(),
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
    pub async fn identity_snapshot(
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
    async fn migrate(
        pool: &sqlx::SqlitePool,
        profile_names: impl FnOnce() -> anyhow::Result<Vec<String>>,
    ) -> Result<(), BundleRegistryError> {
        let current = |(v, p, d): (i64, bool, bool)| v == SCHEMA_VERSION && p && d;
        if current(sqlx::query_as(MIGRATION_STATE).fetch_one(pool).await?) {
            return Ok(());
        }
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let (version, profiled, has_opt_ins): (i64, bool, bool) =
            sqlx::query_as(MIGRATION_STATE).fetch_one(&mut *tx).await?;
        if version != SCHEMA_VERSION {
            hya_sqlite_migrations::embedded_migrator(BUNDLE_MIGRATIONS)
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
                let mut profiles = vec!["default".to_owned()];
                profiles.extend(
                    profile_names()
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
    pub async fn take_notices(&self) -> Result<Vec<String>, BundleRegistryError> {
        let pool = &self.pool;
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
    crate::version::paths::cache_dir().map(|p| p.join("sigstore"))
}

pub fn cached_bundle_verifier()
-> Result<(Arc<BundleVerifier>, [u8; 32]), crate::bundle_trust::TrustError> {
    crate::bundle_trust::cached_bundle_verifier(bundle_sigstore_cache_dir().as_deref())
}

/// Run the install steps in input order on one worker, short-circuiting on error.
/// Parallel batches finish all work before returning the first error in input order.
fn map_install_items<T: Send, R: Send>(
    items: Vec<T>,
    workers: usize,
    apply: impl Fn(T) -> Result<R, BundleRegistryError> + Sync,
) -> Result<Vec<R>, BundleRegistryError> {
    use std::sync::{Mutex, PoisonError};

    if workers <= 1 {
        return items.into_iter().map(apply).collect();
    }

    // Each index has one owner. The lock permits moving a non-Sync input
    // out of a shared slice and storing its result in that same slot.
    let slots: Vec<_> = items
        .into_iter()
        .map(|item| Mutex::new((Some(item), None)))
        .collect();
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                while let Some(slot) = slots.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
                    let (input, output) = &mut *slot;
                    if let Some(item) = input.take() {
                        *output = Some(apply(item));
                    }
                }
            });
        }
    });
    slots
        .into_iter()
        .filter_map(|slot| slot.into_inner().unwrap_or_else(PoisonError::into_inner).1)
        .collect()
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

pub fn check_reserved_agents(inc: &Bundle, resv: &[&str]) -> Result<(), BundleRegistryError> {
    if let Some(a) = inc.agents().iter().find(|a| resv.contains(&a.id.as_str())) {
        return Err(BundleRegistryError::BundleAgentIdReserved {
            bundle_id: inc.identity().id.clone(),
            agent_id: a.id.as_str().into(),
        });
    }
    Ok(())
}

pub fn validate_install_catalog<'a>(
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

pub fn plan_install<'a, D: PartialEq + ?Sized + 'a>(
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
        bundle: crate::bundle::without_native_library_payload(prepared.bundle()),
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

// Runtime snapshots only retain metadata after verifying the extracted library.
// Stream large native records in bounded chunks. Raw snapshots, inline
// archives, missing libraries and noncanonical rows keep the full path.
async fn runtime_records(
    mut tx: Transaction<'static, Sqlite>,
    dir: PathBuf,
    archive_cache_dir: Option<PathBuf>,
    archive_lock: Option<Arc<File>>,
    #[cfg(test)] trusted_root_dir: Option<PathBuf>,
) -> Result<
    (
        Transaction<'static, Sqlite>,
        Vec<BundleRegistryRecord>,
        BTreeMap<String, PreparedCatalog>,
    ),
    BundleRegistryError,
> {
    let rows = sqlx::query(
        "SELECT rowid, bundle_id, version, publisher, source_digest, prepared_digest,
            CASE WHEN trust_tier IN ('local', 'official') AND signed_archive IS NULL
                AND typeof(prepared_bytes) = 'blob'
                AND length(prepared_bytes) >= 262144 THEN X'' ELSE prepared_bytes END AS prepared_bytes,
            length(prepared_bytes) AS payload_len, installed_at, trust_tier, archive_sha256,
            sigstore_bundle_json, signed_archive FROM installed_bundle ORDER BY bundle_id COLLATE BINARY"
    ).fetch_all(&mut *tx).await?;
    let mut records = Vec::with_capacity(rows.len());
    let mut deferred = Vec::new();
    for row in rows {
        let record = record_from_row(&row)?;
        let len: i64 = row.try_get("payload_len")?;
        if record.prepared_bytes.is_empty() && len > 0 {
            deferred.push((len, row.try_get::<i64, _>("rowid")?, records.len()));
        }
        records.push(record);
    }
    if deferred.is_empty() {
        return Ok((tx, records, BTreeMap::new()));
    }
    let (mut tx, ready, misses, mut records) = tokio::task::spawn_blocking(move || {
        let _archive_lock = archive_lock;
        let policy = OfficialPolicy::hya_official_bundles();
        let verifier = deferred
            .iter()
            .any(|&(_, _, i)| records[i].trust_tier == TrustTier::Official)
            .then(|| {
                stored_bundle_verifier(
                    #[cfg(test)]
                    trusted_root_dir.as_deref(),
                )
            })
            .flatten();
        let mut ready = BTreeMap::new();
        let mut misses = Vec::new();
        {
            let db = std::sync::Mutex::new(
                tokio::runtime::Handle::current().block_on(tx.lock_handle())?,
            );
            let decode = |record: &BundleRegistryRecord, rowid, len| {
                let (len, blob) = blob::Blob::open(&db, rowid, len)?;
                // The label alone cannot grant official trust. Verify the signature
                // before opening the archive. A miss falls back to full verification.
                let official = record.trust_tier == TrustTier::Official;
                let archive = if official {
                    let sha = record.archive_sha256.as_ref()?;
                    if &record.source_digest != sha {
                        return None;
                    }
                    let sig = record.sigstore_bundle_json.as_deref()?;
                    verifier
                        .as_ref()?
                        .verify_artifact_bundle(*sha, sig, &policy)
                        .ok()?;
                    let path = archive_path_in(archive_cache_dir.as_deref()?, sha);
                    Some((open_archive(&path).ok()?.0, sha))
                } else {
                    None
                };
                let mut catalog = crate::bundle::try_decode_native_metadata(
                    len,
                    &record.prepared_digest,
                    archive,
                    |offset, buf| blob.read(offset, buf),
                )?;
                if official {
                    catalog.set_verified_trust(TrustTier::Official);
                }
                Some(catalog)
            };
            deferred.sort_unstable_by_key(|&(len, _, _)| std::cmp::Reverse(len));
            let work = deferred.into_iter().enumerate().collect();
            for (rowid, index, catalog) in map_queue(work, |(len, rowid, index)| {
                let record = &records[index];
                let verified = decode(record, rowid, len)
                    .and_then(|p| check_record_identity(record, p).ok())
                    .filter(|p| extract_native_library(&dir, p.bundle()).is_ok());
                (rowid, index, verified)
            }) {
                if let Some(p) = catalog {
                    ready.insert(
                        records[index].bundle_id.clone(),
                        p.into_runtime_metadata_in(&dir),
                    );
                } else {
                    misses.push((rowid, index));
                }
            }
        }
        Ok::<_, sqlx::Error>((tx, ready, misses, records))
    })
    .await
    .map_err(|e| data_err(format!("runtime bundle reader failed: {e}")))??;
    for (rowid, index) in misses {
        records[index].prepared_bytes =
            sqlx::query_scalar("SELECT prepared_bytes FROM installed_bundle WHERE rowid = ?")
                .bind(rowid)
                .fetch_one(&mut *tx)
                .await?;
    }
    Ok((tx, records, ready))
}

async fn verify_records_parallel<T: Send + 'static>(
    records: Vec<BundleRegistryRecord>,
    ready: BTreeMap<String, PreparedCatalog>,
    archive_cache_dir: Option<PathBuf>,
    native_cache_dir: Option<PathBuf>,
    archive_lock: Option<Arc<File>>,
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
            if let Some(prepared) = ready.get(&record.bundle_id) {
                return Ok(keep(LoadedBundleRegistryRecord {
                    record,
                    trust_tier: prepared.trust_tier,
                    prepared: prepared.clone(),
                }));
            }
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
                match extract_native_library(dir, prepared.bundle()) {
                    Ok(_) => prepared = prepared.into_runtime_metadata_in(dir),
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

fn verification_queue(items: Vec<BundleRegistryRecord>) -> Vec<(usize, BundleRegistryRecord)> {
    // Decoding and validating large native payloads dominates startup. Schedule
    // them first so a large record late in registry order doesn't leave all
    // the other workers idle. Keep each input index for deterministic results.
    let mut queue: Vec<_> = items.into_iter().enumerate().collect();
    queue.sort_unstable_by_key(|(index, record)| {
        (std::cmp::Reverse(record.prepared_bytes.len()), *index)
    });
    queue
}

/// Maps `items` on up to `parallel_verify_workers()` threads, preserving order.
fn parallel_map<R: Send>(
    items: Vec<BundleRegistryRecord>,
    f: impl Fn(BundleRegistryRecord) -> R + Sync,
) -> Vec<R> {
    map_queue(verification_queue(items), f)
}

fn map_queue<T: Send, R: Send>(items: Vec<(usize, T)>, f: impl Fn(T) -> R + Sync) -> Vec<R> {
    let workers = items.len().min(parallel_verify_workers());
    if workers <= 1 {
        let mut items = items;
        items.sort_unstable_by_key(|(idx, _)| *idx);
        return items.into_iter().map(|(_, v)| f(v)).collect();
    }
    let items = std::sync::Mutex::new(items.into_iter());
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
    let b = p.bundle();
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
    let inc = p.bundle();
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

pub fn user_registry_cache_dirs() -> (PathBuf, Option<PathBuf>) {
    let path = bundle_registry_path();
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

fn open_archive(path: &Path) -> Result<(File, usize), String> {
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
    Ok((file, meta.len() as usize))
}

fn load_archive(path: &Path, sha: &[u8; 32]) -> Result<Vec<u8>, String> {
    let (file, len) = open_archive(path)?;
    let max = crate::bundle::PUBLIC_PACKAGE_MAX_BYTES;
    let mut out = Vec::with_capacity(len);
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
    let mut hasher = ring::digest::Context::new(&ring::digest::SHA256);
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
    let mut digest = [0; 32];
    digest.copy_from_slice(hasher.finish().as_ref());
    Ok(digest)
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
mod tests;
