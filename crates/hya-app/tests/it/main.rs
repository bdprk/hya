//! Boot a complete offline application with an external session adapter.
#![allow(clippy::unwrap_used)]

#[path = "../../../../tests/fixtures/memory_application.rs"]
mod application;
#[path = "../../../../tests/fixtures/engine.rs"]
mod fixtures;
#[path = "../../../../tests/fixtures/memory_journal.rs"]
pub mod journal;
#[path = "../../../../tests/fixtures/offline_catalogs.rs"]
mod offline_catalogs;
#[path = "../../../../tests/fixtures/private_home.rs"]
mod private_home;

use async_trait::async_trait;
use hya_app::app::{
    PreparedServer, RuntimeConfig, RuntimeFlags, offline_runtime, provider_kinds::ProviderKinds,
};
use hya_domain::domain::SessionId;
use hya_session::store::{StoreError, ports::SessionHistory};
use journal::{Journal, Step};
use std::{collections::HashSet, sync::Arc};

fn runtime() -> RuntimeConfig {
    offline_runtime(None, Arc::new(ProviderKinds::core()), Default::default()).with_flags(
        RuntimeFlags {
            pure: true,
            bare: true,
            ..Default::default()
        },
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recover_and_release_a_driver_free_application() {
    let log = Journal::default();
    let pinned = HashSet::from([SessionId::new()]);
    let start = || PreparedServer::build_with_handoff(log.clone(), runtime(), &pinned);
    log.fail_recovery();
    let err = start().await.err().unwrap();
    assert_eq!(
        err.root_cause().to_string(),
        StoreError::InvalidEvent("injected recovery failure".into()).to_string()
    );
    assert!(matches!(log.actions().as_slice(),
        [Step::Claim(first),Step::Recover(skip),Step::Release(last)] if first==last && skip==&pinned));

    let mut app = start().await.unwrap();
    let owner = app.built.owner_run_id().unwrap();
    let err = start().await.err().unwrap();
    assert!(matches!(
        err.downcast_ref::<StoreError>(),
        Some(StoreError::RuntimeOwnerBusy)
    ));
    let engine = app.built.engine();
    let dir = tempfile::tempdir().unwrap();
    let spec = fixtures::project(
        None,
        app.agent.name.clone(),
        app.agent.model.clone(),
        dir.path().to_string_lossy(),
    );
    let s = engine
        .create_with_options(None, spec, None, false, None)
        .await
        .unwrap();
    engine.admit_user_prompt(s, "one".into()).await.unwrap();
    let rows = log.replay(s).await.unwrap();
    assert!(rows.len() > 1);
    assert_eq!(
        engine.store().read_projection(s).await.unwrap(),
        hya_domain::domain::Projection::from_events(&rows)
    );
    app.built.shutdown().await.unwrap();
    assert_eq!(
        log.actions()[3..],
        [
            Step::Claim(owner),
            Step::Recover(pinned),
            Step::Drain,
            Step::Release(owner)
        ]
    );
}

#[derive(Default)]
struct Profiles {
    generation: std::sync::atomic::AtomicU64,
    reads: std::sync::atomic::AtomicUsize,
    fail_once: std::sync::atomic::AtomicBool,
    profiles: std::sync::Mutex<Vec<String>>,
}

use hya_app::app::{InstalledSource, RegistryRead, installed_source::VerifiedRegistrySnapshot};
use std::sync::atomic::Ordering::SeqCst;

#[async_trait]
impl RegistryRead for Profiles {
    async fn generation(&self) -> anyhow::Result<u64> {
        Ok(self.generation.load(SeqCst))
    }
    async fn verified_profile(&self, profile: &str) -> anyhow::Result<VerifiedRegistrySnapshot> {
        self.profiles.lock().unwrap().push(profile.to_owned());
        self.reads.fetch_add(1, SeqCst);
        if self.fail_once.swap(false, SeqCst) {
            anyhow::bail!("failed verification");
        }
        Ok(VerifiedRegistrySnapshot {
            generation: self.generation.load(SeqCst),
            bundles: vec![],
            unreadable: vec![],
            profile_overrides: Default::default(),
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_injects_both_log_and_installed_catalog_and_retries_failed_verification()
-> anyhow::Result<()> {
    let profiles = Arc::<Profiles>::default();
    profiles.generation.store(1, SeqCst);
    let config = offline_runtime(
        None,
        Arc::new(ProviderKinds::core()),
        InstalledSource::reader(profiles.clone()),
    );
    let mut app = PreparedServer::build(Journal::default(), config).await?;
    let runtime = app.built.engine().runtime_registry();
    let refresh = app.built.catalog_refresh();
    let installed = refresh.installed();
    assert_eq!(profiles.reads.load(SeqCst), 1);
    assert!(!installed.refresh_if_changed(&runtime).await?);
    assert_eq!(profiles.reads.load(SeqCst), 1);
    profiles.generation.store(2, SeqCst);
    profiles.fail_once.store(true, SeqCst);
    let err = installed.refresh_if_changed(&runtime).await.unwrap_err();
    assert!(err.to_string().contains("failed verification"));
    assert!(installed.refresh_if_changed(&runtime).await?);
    assert!(!installed.refresh_if_changed(&runtime).await?);
    assert_eq!(profiles.reads.load(SeqCst), 3);
    app.built.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_applications_keep_profiles_providers_and_permissions_separate() -> anyhow::Result<()> {
    use hya_app::app::{config, resolve_runtime_at};
    use std::fs;
    use std::path::Path;

    async fn start(
        dir: &Path,
        name: &str,
    ) -> anyhow::Result<(
        PreparedServer<Journal>,
        Arc<Profiles>,
        Arc<config::PermissionsStore>,
    )> {
        fs::create_dir_all(dir.join("profiles"))?;
        let file = dir.join("config.toml");
        fs::write(&file, format!("schema_version = 3\nprofile = '{name}'\n"))?;
        fs::write(
            config::profile_path(&file, name)?,
            format!("models_file = '{name}-models.toml'\npermissions_file = '{name}-rules.toml'\n"),
        )?;
        fs::write(
            dir.join(format!("profiles/{name}-rules.toml")),
            format!(
                "schema_version = 1\n[projects.'{}']\ntrust = 'limited'\n",
                dir.display()
            ),
        )?;
        fs::write(
            dir.join(format!("profiles/{name}-models.toml")),
            format!(
                "schema_version = 1\n[catalog]\nmodels_dev = false\nlitellm = false\ndiscover_local = false\n\
             [providers.{name}]\nkind = 'openai'\nbase_url = 'https://{name}.invalid/v1'\nmodels = ['one']\n"
            ),
        )?;
        let registry = Arc::new(Profiles::default());
        registry.generation.store(1, SeqCst);
        let runtime = resolve_runtime_at(
            &file,
            None,
            RuntimeFlags::default(),
            InstalledSource::reader(registry.clone()),
        )
        .await?;
        assert_eq!(runtime.settings.active_profile(), name);
        let store = Arc::clone(runtime.settings.permissions_store().unwrap());
        let permissions = store.snapshot();
        assert!(
            permissions
                .projects
                .contains_key(&dir.to_string_lossy().into_owned())
        );
        let app = PreparedServer::build(Journal::default(), runtime).await?;
        Ok((app, registry, store))
    }

    // Trap reads of the executable's defaults without mutating the parent test process.
    let Some(root) = private_home::run(
        two_applications_keep_profiles_providers_and_permissions_separate,
        |cmd, home| {
            let invalid = home.join("unused.toml");
            fs::write(&invalid, "invalid = [")?;
            cmd.env("HYA_CONFIG", invalid)
                .env_remove("HYA_MODEL")
                .env_remove("HYA_BUILTIN_BUNDLES");
            Ok(())
        },
    )?
    else {
        return Ok(());
    };
    let (left, right) = (root.join("left"), root.join("right"));
    let ((mut a, ra, pa), (mut b, rb, pb)) =
        tokio::try_join!(start(&left, "red"), start(&right, "blue"))?;
    let (ma, mb) = (a.built.provider_manager(), b.built.provider_manager());
    assert_eq!(ma.list_settings().unwrap()[0].id, "red");
    assert_eq!(mb.list_settings().unwrap()[0].id, "blue");
    let initial = fs::read(right.join("profiles/blue-models.toml"))?;
    let meta = config::ModelEntryOverride::default();
    let (edited, unchanged) =
        tokio::join!(ma.set_model("red", "left-only", &meta), mb.reload_catalog());
    edited.unwrap();
    assert!(!unchanged.unwrap());
    assert!(fs::read_to_string(left.join("profiles/red-models.toml"))?.contains("left-only"));
    assert_eq!(fs::read(right.join("profiles/blue-models.toml"))?, initial);
    let edited_left = fs::read(left.join("profiles/red-models.toml"))?;
    mb.set_model("blue", "right-only", &meta).await.unwrap();
    assert!(fs::read_to_string(right.join("profiles/blue-models.toml"))?.contains("right-only"));
    assert_eq!(
        fs::read(left.join("profiles/red-models.toml"))?,
        edited_left
    );

    let (ca, cb) = (a.built.catalog_refresh(), b.built.catalog_refresh());
    let before = pb.snapshot();
    fs::write(left.join("profiles/red-rules.toml"), "schema_version = 1\n")?;
    let (changed, untouched) =
        tokio::try_join!(ca.refresh_permission_slots(), cb.refresh_permission_slots())?;
    assert!(changed && !untouched);
    assert!(pa.snapshot().projects.is_empty());
    assert!(Arc::ptr_eq(&before, &pb.snapshot()));
    assert!(!left.join("models.toml").exists());
    assert!(!right.join("models.toml").exists());
    for (app, registry, profile) in [(&a, ra, "red"), (&b, rb, "blue")] {
        registry.generation.store(2, SeqCst);
        let runtime = app.built.engine().runtime_registry();
        app.built
            .catalog_refresh()
            .installed()
            .refresh_if_changed(&runtime)
            .await?;
        let reads = registry.profiles.lock().unwrap();
        assert!(reads.len() >= 2);
        assert!(reads.iter().all(|p| p == profile), "{reads:?}");
    }
    tokio::try_join!(a.built.shutdown(), b.built.shutdown())?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_commands_work_without_a_transport_or_database() -> anyhow::Result<()> {
    use hya_api::{error::Code, v2 as pb};
    use hya_app::app::{
        HostControls,
        runs::RunRegistry,
        service_storage::ServiceStorage,
        sessions::{DefaultAgent, SessionDefaults, Sessions, is_temp_chat},
    };

    let journal = Journal::default();
    let mut app = PreparedServer::build(journal.clone(), runtime()).await?;
    let engine = app.built.engine();
    let services = ServiceStorage::from(journal.clone());
    let runs = RunRegistry::default();
    let scratch = tempfile::tempdir()?;
    let defaults = SessionDefaults {
        fallback: &app.agent,
        preferred: &DefaultAgent::default(),
        models: None,
        scratch_root: Some(scratch.path()),
    };
    let commands = Sessions {
        engine: &engine,
        controls: &HostControls::new(services.clone()),
        runs: &runs,
        storage: &services,
    };
    let mut scheduled = vec![];
    let s = commands
        .create(
            pb::CreateSessionRequest {
                kind: pb::SessionKind::Temporary as i32,
                temp_chat: true,
                ..Default::default()
            },
            &defaults,
            |id| scheduled.push(id),
        )
        .await
        .unwrap();
    assert_eq!(scheduled, [s]);
    let before = journal.replay(s).await?;
    let err = commands
        .update(
            s,
            pb::UpdateSessionRequest {
                title: Some("rejected".into()),
                permission_mode: Some("invalid-mode".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(before.len(), journal.replay(s).await?.len());

    commands
        .update(
            s,
            pb::UpdateSessionRequest {
                title: Some("First".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let held = runs.for_engine(&engine).start_run(s).unwrap();
    let err = commands.refresh_context(s).await.unwrap_err();
    assert_eq!(err.code(), Code::SessionBusy);
    let error = commands.rebind(s, false).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(!held.token().is_cancelled());
    drop(held);
    let (_, generation) = commands.rebind(s, false).await.unwrap();
    assert_eq!(generation, engine.current_generation_id());
    assert!(!engine.session_generation_info(s).reload_pending);
    let (target, prompt) = commands
        .fork(s, pb::ForkSessionRequest::default(), &app.agent)
        .await
        .unwrap();
    assert_ne!(s, target);
    assert!(prompt.is_empty());
    let replay = |rows: &[_]| hya_domain::domain::Projection::from_events(rows);
    let first = replay(&journal.replay(s).await?);
    let second = replay(&journal.replay(target).await?);
    assert_eq!(first.session.title.as_deref(), Some("First"));
    assert_eq!(second.session.title.as_deref(), Some("First (fork)"));
    assert!(is_temp_chat(first.session.metadata.as_ref()));
    assert!(!is_temp_chat(second.session.metadata.as_ref()));
    assert_eq!(engine.store().read_projection(target).await?, second);
    app.built.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_turn_replays_and_only_matching_cancellation_propagates() -> anyhow::Result<()> {
    use hya_api::{
        error::Code,
        v2::{self as pb, create_turn_request::Kind},
    };
    use hya_app::app::{runs::RunRegistry, sessions::message_text, turns::Turns};
    use hya_domain::domain::{MessageId, Projection, Role};

    let journal = Journal::default();
    let mut app = PreparedServer::build(journal.clone(), runtime()).await?;
    let engine = app.built.engine();
    let dir = tempfile::tempdir()?;
    let spec = fixtures::project(
        None,
        app.agent.name.clone(),
        app.agent.model.clone(),
        dir.path().to_string_lossy(),
    );
    let s = engine
        .create_with_options(None, spec, None, false, None)
        .await?;
    let runs = RunRegistry::default();
    let turns = Turns {
        catalog: hya_app::app::commands::CommandCatalog {
            engine: &engine,
            trust_configured: false,
            user_root: None,
        },
        agent: &app.agent,
        queries: &journal,
        runs: &runs,
    };
    let before = journal.replay(s).await?;
    assert_eq!(
        turns.create(s, None, false).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(journal.replay(s).await?, before);
    let prompt = Kind::Prompt(pb::PromptTurn {
        text: "offline turn".into(),
        ..Default::default()
    });
    let started = turns
        .create(s, Some(prompt), false)
        .await
        .unwrap()
        .turn
        .unwrap();
    let finished = turns.wait(s, &started.id, 10_000).await.unwrap();
    assert_eq!(
        finished.state,
        pb::TurnState::Finished as i32,
        "{finished:?}"
    );
    assert_eq!(finished.finish, pb::FinishReason::Stop as i32);
    assert_eq!(turns.get(s, &started.id).await.unwrap(), finished);
    let replayed = Projection::from_events(&journal.replay(s).await?);
    assert_eq!(engine.store().read_projection(s).await?, replayed);
    let response = replayed.session.messages.last().unwrap();
    assert_eq!(response.role, Role::Assistant);
    assert!(message_text(&response.parts).contains("offline turn"));

    // Hold the next admission open so cancellation can't race the offline provider.
    let run = runs.for_engine(&engine).start_run(s).unwrap();
    let current = MessageId::new();
    let completion = run.admitted(current);
    let stale = turns.begin_cancel(s, started.id, true).await.unwrap();
    assert!(stale.settle.is_none());
    assert!(!run.token().is_cancelled());
    let stopped = turns.cancel(s, current.to_string(), true).await.unwrap();
    assert_eq!(stopped.state, pb::TurnState::Cancelled as i32);
    assert!(run.token().is_cancelled());
    drop((completion, run));
    app.built.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discovery_and_admission_share_only_the_selected_command_root() -> anyhow::Result<()> {
    use hya_api::v2::{self as pb, create_turn_request::Kind};
    use hya_app::app::{
        commands::{CatalogPlace, CommandCatalog, expand_session_prompt},
        runs::RunRegistry,
        sessions::message_text,
        turns::Turns,
    };
    use hya_domain::domain::{Projection, Role};
    let journal = Journal::default();
    let mut app = PreparedServer::build(journal.clone(), runtime()).await?;
    let engine = app.built.engine();
    let dir = tempfile::tempdir()?;
    let runs = RunRegistry::default();
    for name in ["east", "west"] {
        let path = dir.path().join(name).join("commands");
        std::fs::create_dir_all(&path)?;
        std::fs::write(path.join("direction.md"), format!("{name} $ARGUMENTS"))?;
    }
    for (root, expected) in [
        (Some("east"), "east here"),
        (Some("west"), "west here"),
        (None, "/direction here"),
    ] {
        let path = root.map(|n| dir.path().join(n));
        let spec = fixtures::project(
            None,
            app.agent.name.clone(),
            app.agent.model.clone(),
            dir.path().to_string_lossy(),
        );
        let s = engine
            .create_with_options(None, spec, None, false, None)
            .await?;
        let catalog = CommandCatalog {
            engine: &engine,
            trust_configured: false,
            user_root: path.as_deref(),
        };
        let place = CatalogPlace::for_session(catalog, s).await?;
        let expansion = expand_session_prompt(catalog, s, &place, "direction", "here")
            .await
            .unwrap();
        assert_eq!(expansion.as_deref(), root.map(|_| expected));

        let turns = Turns {
            catalog,
            agent: &app.agent,
            queries: &journal,
            runs: &runs,
        };
        let cmd = Kind::Command(pb::CommandTurn {
            command: "direction".into(),
            arguments: "here".into(),
            ..Default::default()
        });
        let started = turns
            .create(s, Some(cmd), false)
            .await
            .unwrap()
            .turn
            .unwrap();
        let done = turns.wait(s, &started.id, 10_000).await.unwrap();
        assert_eq!(done.state, pb::TurnState::Finished as i32);
        let p = Projection::from_events(&journal.replay(s).await?);
        let user = p
            .session
            .messages
            .iter()
            .find(|m| m.role == Role::User)
            .unwrap();
        assert_eq!(message_text(&user.parts), expected);
    }
    app.built.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_reads_combine_replay_and_only_the_current_owner() -> anyhow::Result<()> {
    use hya_api::{error::Code, v2 as pb};
    use hya_app::app::{
        HostControls,
        runs::RunRegistry,
        service_storage::ServiceStorage,
        session_reader::{SessionIndex, SessionOwner, SessionReader, SessionStatus},
        sessions::{DefaultAgent, SessionDefaults, Sessions},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Peer(SessionId, AtomicUsize);
    #[async_trait::async_trait]
    impl SessionOwner for Peer {
        async fn reconcile(&self, id: SessionId, status: &mut SessionStatus) {
            // A filtered-out session must not even reach the peer.
            assert_eq!(id, self.0);
            self.1.fetch_add(1, Ordering::Relaxed);
            status.pinned_server_instance = "retiring".into();
            status.runtime_generation = 7;
            status.busy = true;
        }
    }

    let journal = Journal::default();
    let mut app = PreparedServer::build(journal.clone(), runtime()).await?;
    let engine = app.built.engine();
    let services = ServiceStorage::from(journal.clone());
    let runs = RunRegistry::default();
    let controls = HostControls::new(services.clone());
    let scratch = tempfile::tempdir()?;
    let defaults = SessionDefaults {
        fallback: &app.agent,
        preferred: &DefaultAgent::default(),
        models: None,
        scratch_root: Some(scratch.path()),
    };
    let sessions = Sessions {
        engine: &engine,
        storage: &services,
        runs: &runs,
        controls: &controls,
    };
    let create = || pb::CreateSessionRequest {
        kind: pb::SessionKind::Temporary as i32,
        ..Default::default()
    };
    let first = sessions.create(create(), &defaults, |_| {}).await.unwrap();
    let other = sessions.create(create(), &defaults, |_| {}).await.unwrap();
    let index = SessionIndex::default();
    let local = SessionReader::new(&sessions, &index);
    let request = |cursor: String| pb::ListSessionsRequest {
        page: Some(pb::PageRequest { cursor, limit: 1 }),
        ..Default::default()
    };
    // Filters read placements, so rows that are not rendered are never folded.
    let reads = journal.projection_reads();
    let archived = pb::ListSessionsRequest {
        archived_only: true,
        ..request(String::new())
    };
    assert!(
        local
            .list(archived, None)
            .await
            .unwrap()
            .sessions
            .is_empty()
    );
    assert_eq!(journal.projection_reads(), reads);
    let a = local.list(request(String::new()), None).await.unwrap();
    assert_eq!(a.sessions.len(), 1);
    let page = a.page.unwrap();
    assert!(page.has_more);
    let b = local.list(request(page.next_cursor), None).await.unwrap();
    assert!(!b.page.unwrap().has_more);
    assert_eq!(
        HashSet::from([a.sessions[0].id.clone(), b.sessions[0].id.clone()]),
        HashSet::from([first.to_string(), other.to_string()])
    );
    assert_eq!(
        local
            .list(request("!".into()), None)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    let peer = Peer(first, AtomicUsize::new(0));
    let remote = SessionReader::new(&sessions, &index).with_owner(&peer);
    let visible = HashSet::from([first.to_string()]);
    let filtered = remote
        .list(request(String::new()), Some(&visible))
        .await
        .unwrap();
    assert!(!filtered.page.unwrap().has_more);
    assert_eq!(filtered.sessions[0].pinned_server_instance, "retiring");
    assert!(filtered.sessions[0].busy);
    assert_eq!(remote.get(first).await.unwrap().runtime_generation, 7);
    assert_eq!(peer.1.load(Ordering::Relaxed), 2);
    let fresh = local.get(first).await.unwrap();
    assert!(fresh.pinned_server_instance.is_empty());
    assert!(!fresh.busy);
    // Reuse exactly the same Arc and timestamps to force the metadata
    // cache path. Neither owner data nor an active run belongs in that cache.
    let placed = local.placed().await.unwrap();
    let snapshot = local
        .load(placed.into_iter().map(|(r, _)| r))
        .await
        .unwrap();
    let rows = [snapshot.iter().find(|(s, _)| s.session == first).unwrap()];
    let mut cached = local.batch().await.unwrap();
    let mut pinned = remote.batch().await.unwrap();
    assert!(!cached.render(&rows).await.unwrap()[0].busy);
    assert!(pinned.render(&rows).await.unwrap()[0].busy);
    assert!(!cached.render(&rows).await.unwrap()[0].busy);
    let held = runs.for_engine(&engine).start_run(first).unwrap();
    assert!(cached.render(&rows).await.unwrap()[0].busy);
    drop(held);
    assert!(!cached.render(&rows).await.unwrap()[0].busy);
    sessions
        .update(
            first,
            pb::UpdateSessionRequest {
                title: Some("From replay".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let changed = local.get(first).await.unwrap();
    assert_eq!(changed.title, "From replay");
    assert!(changed.last_seq > fresh.last_seq);
    assert_eq!(changed.last_seq, journal.replay(first).await?.len() as u64);
    assert!(!changed.busy);
    assert_eq!(peer.1.load(Ordering::Relaxed), 3);
    app.built.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn provider_edits_publish_to_an_independent_host() -> anyhow::Result<()> {
    use arc_swap::ArcSwap;
    use hya_app::app::{
        config::ModelEntryOverride,
        provider_control::{ProviderCatalogHost, ProviderManager, PublishedProviders},
    };
    use hya_providers::provider::{ProviderCatalogSnapshot, ProviderRouter};
    use std::{fs, sync::atomic::AtomicUsize};

    struct Host {
        current: ArcSwap<PublishedProviders>,
        invalidations: AtomicUsize,
    }
    impl ProviderCatalogHost for Host {
        fn snapshot(&self) -> PublishedProviders {
            self.current.load().as_ref().clone()
        }
        fn publish(&self, pair: PublishedProviders) {
            self.current.store(Arc::new(pair));
        }
        fn invalidate_catalog_inputs(&self) {
            self.invalidations.fetch_add(1, SeqCst);
        }
    }
    let Some(root) = private_home::run(provider_edits_publish_to_an_independent_host, |cmd, _| {
        cmd.env("HYA_DISABLE_MODELS_FETCH", "1")
            .env("HYA_DISABLE_LOCAL_DISCOVERY", "1");
        Ok(())
    })?
    else {
        return Ok(());
    };
    let config = root.join("config.toml");
    fs::write(&config, "schema_version = 3\n")?;
    let path = root.join("models.toml");
    fs::write(
        &path,
        "schema_version = 1\n[catalog]\nmodels_dev = false\nlitellm = false\ndiscover_local = false\n\
            [providers.lab]\nkind = 'openai'\nbase_url = 'https://lab.invalid/v1'\nmodels = ['one']\n",
    )?;
    let host = Arc::new(Host {
        current: ArcSwap::from_pointee(PublishedProviders {
            router: Arc::new(ProviderRouter::new()),
            catalog: Arc::new(ProviderCatalogSnapshot::build(Vec::new(), Vec::new(), None)),
        }),
        invalidations: AtomicUsize::new(0),
    });
    let manager = ProviderManager::with_host(host.clone(), Arc::new(ProviderKinds::core()), config);
    let initial = host.current.load_full();
    assert!(!manager.reload_catalog().await.unwrap());
    assert!(Arc::ptr_eq(&host.current.load_full(), &initial));
    manager
        .set_model("lab", "two", &ModelEntryOverride::default())
        .await
        .unwrap();
    let published = host.current.load_full();
    assert_eq!(host.invalidations.load(SeqCst), 1);
    assert!(!Arc::ptr_eq(&published, &initial));
    assert_eq!(initial.catalog.models().len(), 1);
    assert_eq!(initial.catalog.models()[0].provider_id, "hya");
    assert_eq!(initial.catalog.models()[0].model_id, "offline");
    assert!(
        initial
            .catalog
            .providers()
            .iter()
            .all(|p| p.provider_id != "lab")
    );
    assert!(
        published
            .catalog
            .providers()
            .iter()
            .any(|p| p.provider_id == "lab")
    );
    assert!(Arc::ptr_eq(
        &published.router.catalog_snapshot_arc().unwrap(),
        &published.catalog
    ));
    assert!(fs::read_to_string(&path)?.contains("two"));
    fs::write(&path, "invalid = [")?;
    assert!(manager.reload_catalog().await.is_err());
    assert!(Arc::ptr_eq(&published, &host.current.load_full()));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_queries_and_probes_need_no_server_or_credential_store() -> anyhow::Result<()> {
    use hya_api::{error::Code, v2::AuthStatus};
    use hya_app::app::{
        provider_catalog::{ProviderCatalog, test_model},
        provider_control::{ProviderKeySource, ProviderSettings},
    };
    let mut app = PreparedServer::build(Journal::default(), runtime()).await?;
    let engine = app.built.engine();
    let id = "configured_only";
    let catalog = ProviderCatalog::capture(&engine);
    assert!(catalog.provider(id).is_none());
    let before = catalog.models();
    let configured = catalog.with_settings([ProviderSettings {
        id: id.into(),
        kind: "http".into(),
        base_url: "https://models.invalid".into(),
        proxy: String::new(),
        key_source: ProviderKeySource::Config,
    }]);
    let info = configured.provider(id).unwrap();
    let summary = info.summary.unwrap();
    assert_eq!(summary.result, "unavailable");
    assert_eq!(summary.key_source, "config");
    assert_eq!(summary.model_count, 0);
    assert_eq!(summary.auth, AuthStatus::Credentialed as i32);
    assert!(info.models.is_empty());
    assert_eq!(configured.models(), before);
    assert!(ProviderCatalog::capture(&engine).provider(id).is_none());
    assert_eq!(
        test_model(&engine, id, "unregistered")
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        test_model(&engine, id, " ").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    app.built.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn code_tool_selection_respects_the_host_before_claiming_storage() -> anyhow::Result<()> {
    use hya_app::app::config::{CodeMode, load_existing_layers};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("config.toml");
    std::fs::write(&path, "schema_version = 3\n[tools.code]\nmode = \"only\"\n")?;
    let configured = |pure| -> anyhow::Result<RuntimeConfig> {
        let mut cfg = runtime();
        cfg.pure = pure;
        cfg.settings = load_existing_layers(&path, &[])?.settings;
        assert_eq!(cfg.settings.code_mode(), CodeMode::Only);
        Ok(cfg)
    };
    assert!(CodeMode::Normal.active_tool(false)?.is_none());
    assert!(CodeMode::WithTools.active_tool(true)?.is_none());
    let log = Journal::default();
    let built = PreparedServer::build(log.clone(), configured(false)?).await;
    #[cfg(feature = "code-mode")]
    {
        let mut app = built?;
        assert!(
            app.built
                .engine()
                .tool_schemas()
                .iter()
                .any(|t| t.name.as_str() == CodeMode::TOOL)
        );
        assert_eq!(
            CodeMode::WithTools.active_tool(false)?,
            Some(CodeMode::TOOL)
        );
        app.built.shutdown().await?;
    }
    #[cfg(not(feature = "code-mode"))]
    {
        let Err(err) = built else {
            anyhow::bail!("requested an unavailable code tool")
        };
        assert!(format!("{err:#}").contains("code-mode feature"), "{err:#}");
        assert!(log.actions().is_empty());
        assert!(CodeMode::WithTools.active_tool(false).is_err());
    }
    let mut pure = PreparedServer::build(log, configured(true)?).await?;
    assert!(
        !pure
            .built
            .engine()
            .tool_schemas()
            .iter()
            .any(|t| t.name.as_str() == "code-mode__run")
    );
    pure.built.shutdown().await?;
    Ok(())
}

#[test]
fn provider_setup_and_sign_in_views_work_without_a_server() {
    use hya_api::v2 as pb;
    use hya_app::app::{
        provider_forms::{login, provider_types},
        provider_login::{
            CODE_FIELD, LoginOutcome, LoginPhase, LoginSnapshot, LoginStep, LoginWait,
        },
    };
    let kinds = ProviderKinds::core();
    let forms = provider_types(&kinds);
    assert!(
        forms
            .iter()
            .any(|f| f.id.starts_with("protocol:") && f.bundle_id.is_empty())
    );
    let snapshot = |phase| LoginSnapshot {
        id: "sign-in".into(),
        provider: "local".into(),
        oauth_type: "test".into(),
        revision: 7,
        phase,
    };
    let mut reads = Vec::new();
    let waiting = login(
        snapshot(LoginPhase::Waiting(LoginStep {
            url: String::new(),
            verification_code: None,
            wait: LoginWait::Paste {
                prompt: Some("Enter code".into()),
            },
            open_browser: false,
        })),
        |id| {
            reads.push(id.to_owned());
            None
        },
    );
    assert!(reads.is_empty());
    assert_eq!(waiting.state, pb::ProviderLoginState::Waiting as i32);
    let step = waiting.step.unwrap();
    assert_eq!(step.wait, pb::ProviderLoginWait::Answer as i32);
    assert_eq!(step.message, "Enter code");
    assert_eq!(step.fields[0].key, CODE_FIELD);

    let ready = login(
        snapshot(LoginPhase::Succeeded(LoginOutcome {
            account: 3,
            endpoint: "local".into(),
            models: vec!["first".into()],
        })),
        |id| {
            reads.push(id.to_owned());
            Some(pb::ProviderInfo::default())
        },
    );
    assert_eq!(reads, ["local"]);
    assert_eq!(
        (ready.revision, ready.state),
        (7, pb::ProviderLoginState::Succeeded as i32)
    );
    let result = ready.result.unwrap();
    assert!(result.provider.is_some());
    assert_eq!(result.models, ["first"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_respects_busy_runs_dropped_claims_and_late_writes() -> anyhow::Result<()> {
    use hya_api::v2 as pb;
    use hya_app::app::{
        HostControls,
        runs::RunRegistry,
        service_storage::ServiceStorage,
        sessions::{DefaultAgent, SessionDefaults, Sessions, retention::ReapPlan},
    };

    let journal = Journal::default();
    let mut app = PreparedServer::build(journal.clone(), runtime()).await?;
    let engine = app.built.engine();
    let services = ServiceStorage::from(journal.clone());
    let runs = RunRegistry::default();
    let scratch = tempfile::tempdir()?;
    let defaults = SessionDefaults {
        fallback: &app.agent,
        preferred: &DefaultAgent::default(),
        models: None,
        scratch_root: Some(scratch.path()),
    };
    let commands = Sessions {
        engine: &engine,
        controls: &HostControls::new(services.clone()),
        runs: &runs,
        storage: &services,
    };
    let create = |temp_chat: bool, ephemeral: bool| {
        commands.create(
            pb::CreateSessionRequest {
                kind: pb::SessionKind::Temporary as i32,
                temp_chat,
                ephemeral,
                ..Default::default()
            },
            &defaults,
            |_| {},
        )
    };
    let chat = create(true, false).await.unwrap();
    let idle = create(false, true).await.unwrap();
    let plain = create(false, false).await.unwrap();
    let mut hints = HashSet::new();
    commands
        .scan_unwatched(|s| {
            hints.insert(s);
        })
        .await;
    assert_eq!(hints, HashSet::from([chat, idle]));
    assert!(matches!(
        commands.prepare_reap(chat).await?,
        ReapPlan::TemporaryChat
    ));
    assert!(matches!(
        commands.prepare_reap(plain).await?,
        ReapPlan::Keep
    ));
    let active = runs.for_engine(&engine).start_run(idle).unwrap();
    assert!(matches!(
        commands.prepare_reap(idle).await?,
        ReapPlan::Retry
    ));
    drop(active);
    let pending = commands.prepare_reap(idle).await?;
    assert!(matches!(&pending, ReapPlan::Ephemeral(_)));
    assert!(runs.for_engine(&engine).start_run(idle).is_none());
    drop(pending);
    let ReapPlan::Ephemeral(stale) = commands.prepare_reap(idle).await? else {
        anyhow::bail!("dropping a pending claim failed to release its reservation")
    };
    engine.set_title(idle, "Late write".into()).await?;
    let mut invalidated = false;
    assert!(!stale.commit(|| invalidated = true).await?);
    assert!(!invalidated && !journal.replay(idle).await?.is_empty());
    let fresh = create(false, true).await.unwrap();
    let ReapPlan::Ephemeral(leaf) = commands.prepare_reap(fresh).await? else {
        anyhow::bail!("a new unused leaf should be eligible")
    };
    assert!(
        leaf.commit(|| {
            assert!(runs.for_engine(&engine).start_run(fresh).is_none());
            invalidated = true;
        })
        .await?
    );
    assert!(invalidated && journal.replay(fresh).await?.is_empty());
    assert!(!journal.replay(plain).await?.is_empty());
    app.built.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn base_tools_are_selected_per_application_and_survive_catalog_refresh() -> anyhow::Result<()>
{
    use hya_tool_runtime::tool::{Tool, ToolCtx, ToolError, ToolRegistry};

    struct Custom;
    impl Tool for Custom {
        fn name(&self) -> &str {
            "custom"
        }
        fn schema(&self) -> hya_domain::domain::ToolSchema {
            fixtures::object_tool(self.name(), "host-specific")
        }
        fn execute<'a>(
            &'a self,
            _: &'a ToolCtx,
            input: serde_json::Value,
        ) -> futures::future::BoxFuture<'a, Result<serde_json::Value, ToolError>> {
            Box::pin(async move { Ok(input) })
        }
    }

    let tools = ToolRegistry::default();
    tools.register(Arc::new(Custom))?;
    let mut custom = runtime();
    custom.settings = custom.settings.with_base_tools(tools);
    let mut empty = runtime();
    empty.settings = empty.settings.with_base_tools(ToolRegistry::default());
    let mut installed = PreparedServer::build(Journal::default(), custom).await?;
    let mut minimal = PreparedServer::build(Journal::default(), empty).await?;
    let mut default = PreparedServer::build(Journal::default(), runtime()).await?;
    for (host, custom, read) in [
        (&installed, true, false),
        (&minimal, false, false),
        (&default, false, cfg!(feature = "builtins")),
    ] {
        let engine = host.built.engine();
        for _ in 0..2 {
            let g = engine.current_generation();
            assert_eq!(g.tools().resolve("custom").is_some(), custom);
            assert_eq!(g.tools().resolve("read").is_some(), read);
            engine.refresh_runtime(|_| Ok(()))?;
        }
    }
    installed.built.shutdown().await?;
    minimal.built.shutdown().await?;
    default.built.shutdown().await?;
    Ok(())
}
