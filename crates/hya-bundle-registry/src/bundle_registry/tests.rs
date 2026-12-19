use super::*;

async fn open_registry(path: &str) -> Result<BundleRegistry, BundleRegistryError> {
    BundleRegistry::connect(path, || Ok(Vec::new())).await
}

#[tokio::test]
async fn new_and_current_databases_need_no_profile_discovery() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("registry.sqlite3");
    for _ in 0..2 {
        let registry = BundleRegistry::connect(&path.to_string_lossy(), || {
            anyhow::bail!("unexpected profile lookup")
        })
        .await?;
        registry.pool.close().await;
    }
    Ok(())
}

#[test]
fn large_records_start_first_but_do_not_reorder_results() {
    let records: Vec<_> = [1, 7, 7, 2, 9]
        .into_iter()
        .enumerate()
        .map(|(index, size)| {
            let mut record = BundleRegistryRecord::test_record(
                &index.to_string(),
                "1",
                "test",
                TrustTier::Local,
            );
            record.prepared_bytes.resize(size, 1);
            record
        })
        .collect();
    let order: Vec<_> = verification_queue(records.clone())
        .into_iter()
        .map(|(i, _)| i)
        .collect();
    assert_eq!(order, [4, 1, 2, 3, 0]);
    let results = parallel_map(records, |record| record.bundle_id);
    assert_eq!(results, ["0", "1", "2", "3", "4"]);
}

use crate::sigstore_fixture::{BUNDLE_CLAIMS, signed_fixture};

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
        let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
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
            let entries = reg.cli_entries().await?;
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
        let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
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
        let desc_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM bundle_native_descriptor")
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
    let reader = open_registry(&path.to_string_lossy()).await?;
    let writer = open_registry(&path.to_string_lossy()).await?;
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
        BTreeMap::new(),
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
    assert_eq!(reader.cli_entries().await?[0].cli[0].name, "new-cli");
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
            let (_, native) = native_cli_candidate("test/native", "1.0.0", "cli", b"lib", [1; 32]);
            let agent = agent_candidate("test/agent", "1.0.0", "agentns", "helper", None, [2; 32]);
            (native, agent)
        })
        .clone();
    let dir = tempfile::tempdir().unwrap();
    let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy())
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
async fn large_runtime_catalogs_stream_without_trusting_cached_files()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
    let payload = vec![0xa5; 512 * 1024];
    let (prep, candidate) = native_cli_candidate("test/large", "1.0.0", "large", &payload, [3; 32]);
    let bytes = &candidate.prepared_bytes;
    let stripped = crate::bundle::try_decode_native_metadata(
        bytes.len(),
        prep.digest(),
        None,
        |offset, out| {
            assert!(out.len() <= 64 * 1024);
            out.copy_from_slice(&bytes[offset..offset + out.len()]);
            true
        },
    )
    .unwrap();
    assert_eq!(
        stripped.bundles(),
        prep.without_native_library_payload().bundles()
    );
    reg.install(&[], NamespaceInstallPolicy::DenyConflicts, candidate)
        .await?;
    let path = reg
        .native_library_path(&crate::bundle::validation::digest_bytes(&payload))
        .unwrap();
    for warm in [true, false] {
        if !warm {
            std::fs::write(&path, vec![0; payload.len()])?;
        }
        let (_, catalogs, errors) = reg.verified_catalogs().await?;
        assert!(errors.is_empty());
        assert_eq!(catalogs[0].bundles(), stripped.bundles());
        assert_eq!(std::fs::read(&path)?, payload);
    }
    // Even a matching outer hash and correct extracted file must not
    // mask corruption of the embedded library.
    let mut corrupt = prep.bytes().to_vec();
    let mid = corrupt.len() / 2;
    corrupt[mid] = if corrupt[mid] == b'a' { b'b' } else { b'a' };
    let digest = crate::bundle::validation::digest_bytes(&corrupt);
    sqlx::query("UPDATE installed_bundle SET prepared_digest = ?, prepared_bytes = ?")
        .bind(digest)
        .bind(corrupt)
        .execute(&reg.pool)
        .await?;
    let (_, catalogs, errors) = reg.verified_catalogs().await?;
    assert!(catalogs.is_empty());
    assert_eq!(errors.len(), 1);
    assert_eq!(errors, reg.snapshot_with_catalogs().await?.unreadable);
    Ok(())
}

#[tokio::test]
async fn concurrent_profile_updates_cannot_mix_switches_and_catalog_generations()
-> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("registry.sqlite3");
    let reader = open_registry(&path.to_string_lossy()).await?;
    let writer = open_registry(&path.to_string_lossy()).await?;
    let (_, candidate) =
        native_cli_candidate("test/native", "1.0.0", "demo-fast", b"native", [1; 32]);
    reader
        .install(&[], NamespaceInstallPolicy::DenyConflicts, candidate)
        .await?;
    let pause = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let snapshot = tokio::spawn({
        let pause = Arc::clone(&pause);
        let reader = reader.clone();
        async move {
            reader
                .verified_snapshot(
                    Some(reader.native_cache_dir()),
                    Some("work"),
                    |loaded| Arc::new(loaded.prepared),
                    Some(&pause),
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), pause.0.notified()).await?;
    let generation = writer
        .set_bundle_enabled("work", "test/native", false)
        .await?;
    pause.1.notify_one();
    let before = tokio::time::timeout(Duration::from_secs(5), snapshot).await???;
    let after = reader.verified_profile("work").await?;
    assert_eq!((before.generation, after.generation), (1, generation));
    assert_eq!(generation, 2);
    assert_eq!(before.bundles[0].digest(), after.bundles[0].digest());
    assert!(!before.profile_overrides.disabled.contains("test/native"));
    assert!(after.profile_overrides.disabled.contains("test/native"));
    assert!(
        reader
            .verified_profile("default")
            .await?
            .profile_overrides
            .disabled
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn registry_disabled_native_extract_and_descriptors() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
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
    assert_eq!(
        cats[0].runtime_bundle().native_cache_dir(),
        Some(reg.native_cache_dir().as_path())
    );
    assert!(prep.runtime_bundle().native_cache_dir().is_none());
    assert!(
        cats[0].bundles()[0]
            .extensions()
            .iter()
            .find(|r| r.source_path == "native/libdemo.so")
            .unwrap()
            .binary_base64
            .is_none()
    );
    assert_eq!(reg.cli_entries().await?[0].cli[0].name, "demo-fast");

    // A missing native library is recovered from the installed prepared bytes.
    std::fs::remove_file(&extracted)?;
    assert!(!extracted.exists());
    let (_, recovered, unrd) = reg.verified_catalogs().await?;
    assert_eq!((recovered.len(), unrd.len()), (1, 0));
    assert_eq!(
        recovered[0].runtime_bundle().native_cache_dir(),
        Some(reg.native_cache_dir().as_path())
    );
    assert_eq!(std::fs::read(&extracted)?, lib_bytes);

    // Tampering with extracted .so invalidates fast check and re-extracts original bytes.
    std::fs::write(&extracted, b"tampered-native-bytes")?;
    let (_, recovered, unrd) = reg.verified_catalogs().await?;
    assert_eq!((recovered.len(), unrd.len()), (1, 0));
    assert_eq!(
        recovered[0].runtime_bundle().native_cache_dir(),
        Some(reg.native_cache_dir().as_path())
    );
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
    let reg = open_registry(&path_str).await?;

    // 1. take_notices stays read-only when empty under a concurrent writer.
    let mut writer = sqlx::SqliteConnection::connect(&format!("sqlite://{path_str}")).await?;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut writer).await?;
    assert!(reg.take_notices().await?.is_empty());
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

    // Profile discovery runs inside the upgrade. A failed read cannot commit
    // the new tables or lose the old disables, even on a subsequent retry.
    let failure =
        BundleRegistry::connect(&path_str, || anyhow::bail!("unavailable profiles")).await;
    assert!(
        matches!(failure, Err(BundleRegistryError::BundleRegistryData(message)) if message.contains("unavailable profiles"))
    );
    let reg =
        BundleRegistry::connect(&path_str, || Ok(vec!["default".into(), "work".into()])).await?;
    assert_eq!(
        reg.disabled_bundle_ids("work").await?,
        reg.disabled_bundle_ids("default").await?
    );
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
    let reg = open_registry(&path_str).await?;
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
        let reg = open_registry(":memory:").await?;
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
    let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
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
    let bad_conflict = agent_candidate("test/bad", "1.0.0", "base", "bad-agent", None, [0x50; 32]);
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
    let archive = hya_bundle_package::package::write_public_package(&source).unwrap();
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
            signed_fixture(&archive, BUNDLE_CLAIMS, false)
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
async fn streaming_native_archive_requires_the_signed_bytes_and_full_contents()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::bundle::{BundleSource, SourceFile};
    use crate::package_fixture::native_library_fixture;
    use hya_bundle_package::package::encode_public_package;

    let dir = tempfile::tempdir()?;
    let mut reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
    let mut lib = native_library_fixture(crate::version::TARGET);
    lib.resize(512 * 1024, 0x5a);
    let manifest = b"kind: Bundle\nschema_version: 2\nidentity: { id: test/arch, version: 1.0.0, publisher: test }\nruntime: { kind: native, abi_version: 3, library: native/libdemo.so, capabilities: [tools] }\n";
    let files = |bytes: Vec<u8>| {
        vec![
            SourceFile::new("bundle.yaml", manifest.as_slice()),
            SourceFile::new("native/libdemo.so", bytes),
        ]
    };
    let archive = hya_bundle_package::package::write_public_package(&BundleSource::new(
        "test/arch",
        files(lib.clone()),
    ))?;
    let sha: [u8; 32] = Sha256::digest(&archive).into();
    let prep = inspect_public_package_prepared_only(&archive)?;
    let (root, sig) = signed_fixture(&archive, BUNDLE_CLAIMS, false);
    std::fs::write(dir.path().join("trusted_root.json"), &root)?;
    reg.trusted_root_dir = Some(dir.path().to_path_buf());
    let candidate = BundleInstallCandidate {
        source_digest: sha,
        prepared_digest: prep.digest().into(),
        prepared_bytes: prep.bytes().to_vec(),
        installed_at: 1,
    };
    let prov = BundleInstallProvenance {
        archive: ProvenanceArchive::Inline(archive.clone()),
        archive_sha256: sha,
        sigstore_bundle_json: sig,
        trust_tier: TrustTier::Official,
        verified_prepared_digest: Some(prep.digest().into()),
    };
    reg.install_with_provenance(
        &[],
        NamespaceInstallPolicy::DenyConflicts,
        candidate,
        Some(prov),
    )
    .await?;
    let path = archive_path_in(reg.archive_cache_dir().unwrap(), &sha);
    let read = |offset: usize, out: &mut [u8]| {
        out.copy_from_slice(&prep.bytes()[offset..offset + out.len()]);
        true
    };
    let n = prep.bytes().len();
    let check = |file, sha: &[u8; 32]| {
        crate::bundle::try_decode_native_metadata(n, prep.digest(), Some((file, sha)), read)
    };
    assert!(check(File::open(&path)?, &sha).is_some());
    assert!(check(File::open(&path)?, &[0; 32]).is_none());
    let mut read_bytes = 0;
    let decoded = crate::bundle::try_decode_native_metadata(
        n,
        prep.digest(),
        Some((File::open(&path)?, &sha)),
        |off, out| {
            read_bytes += out.len();
            read(off, out)
        },
    );
    assert!(decoded.is_some());
    assert!(read_bytes <= n + 2 * 65536);
    // A valid archive must not substitute its own prepared bytes for
    // a different database payload, even when the envelope agrees.
    assert!(
        crate::bundle::try_decode_native_metadata(
            n,
            prep.digest(),
            Some((File::open(&path)?, &sha)),
            |off, out| {
                read(off, out);
                if (off..off + out.len()).contains(&150_000) {
                    out[150_000 - off] ^= 1;
                }
                true
            }
        )
        .is_none()
    );
    assert_archive_tier(&reg, TrustTier::Official).await?;
    lib[100_000] ^= 1;
    let other = encode_public_package(&prep, &files(lib))?;
    std::fs::write(&path, &other)?;
    let other_sha: [u8; 32] = Sha256::digest(&other).into();
    assert!(check(File::open(&path)?, &other_sha).is_none());
    assert!(inspect_public_package_prepared_only(&other).is_err());
    assert_archive_tier(&reg, TrustTier::Local).await?;
    std::fs::write(&path, &archive)?;
    assert_archive_tier(&reg, TrustTier::Official).await?;
    sqlx::query("UPDATE installed_bundle SET sigstore_bundle_json = '{}'")
        .execute(&reg.pool)
        .await?;
    assert_archive_tier(&reg, TrustTier::Local).await?;
    Ok(())
}

#[tokio::test]
async fn archive_removal_truncation_and_restoration_reverify_on_both_read_paths()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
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
    sqlx::query(
        "UPDATE installed_bundle SET version = '1.1.0', prepared_bytes = ?, prepared_digest = ?",
    )
    .bind(different.prepared_bytes)
    .bind(different.prepared_digest)
    .execute(&reg.pool)
    .await?;
    assert_archive_tier(&reg, TrustTier::Local).await?;
    Ok(())
}

#[tokio::test]
async fn checked_install_requires_official_provenance_and_protects_skipped_members()
-> Result<(), Box<dyn std::error::Error>> {
    // 1. Checked replacement requires official provenance even if the external archive is missing.
    {
        let dir = tempfile::tempdir()?;
        let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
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
        let reg = open_registry(":memory:").await?;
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
            let cand = agent_candidate("test/other", "1.0.0", namespace, "other", None, [2; 32]);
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
            .plan_install_batch_checked(&[], policy, &[(&nonconflicting, false)], &required, true)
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
            reg.install_batch_with_provenance_and_unchanged(&[], policy, vec![], &required, true)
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
    let mut installer = open_registry(&path.to_string_lossy()).await?;
    let other = open_registry(&path.to_string_lossy()).await?;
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
    let prepared = PreparedCatalog::decode(&incoming.prepared_bytes, &incoming.prepared_digest)?;
    let incoming = VerifiedInstallCandidate::from_prepared(incoming.source_digest, &prepared, 2)?;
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
    let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
    let lib = b"batch-native";
    let (prepared, native) = native_cli_candidate("test/native", "1.0.0", "native", lib, [1; 32]);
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
        let a = open_registry(&dir.path().join("a.sqlite3").to_string_lossy()).await?;
        let mut b = open_registry(&dir.path().join("b.sqlite3").to_string_lossy()).await?;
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
        let remover = open_registry(&path.to_string_lossy()).await?;
        let installer = open_registry(&path.to_string_lossy()).await?;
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
    let mut reader = open_registry(&path.to_string_lossy()).await?;
    let writer = open_registry(&path.to_string_lossy()).await?;
    let (_, _, cand, mut prov) = archive_fixture("1.0.0");
    let (root, sig) = signed_v1_archive_fixture();
    std::fs::write(dir.path().join("trusted_root.json"), root)?;
    reader.trusted_root_dir = Some(dir.path().to_path_buf());
    prov.sigstore_bundle_json = sig;
    let archive_path = archive_path_in(reader.archive_cache_dir().unwrap(), &cand.source_digest);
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
                .verified_snapshot(None, None, std::convert::identity, Some(&pause))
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

    let VerifiedRegistrySnapshot {
        generation,
        bundles,
        ..
    } = tokio::time::timeout(Duration::from_secs(5), snapshot).await???;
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
    let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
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
    let mut mem = open_registry(":memory:").await?;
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
    let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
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
    let reg = open_registry(&dir.path().join("registry.sqlite3").to_string_lossy()).await?;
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
    let writer_reg = std::sync::Arc::new(open_registry(&db_path).await?);
    let reader_reg = open_registry(&db_path).await?;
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
