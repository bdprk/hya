#![allow(clippy::unwrap_used)]

use std::sync::{
    Mutex, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use crate::app::InstalledBundleRefresh;
use crate::app::bundle_config::BundleConfigResolver;
use crate::app::bundle_registry::{BundleInstallCandidate, BundleRegistry, NamespaceInstallPolicy};
use crate::app::bundle_runtime::{BundleRuntimeConfig, fingerprint};
use crate::bundle::{BundleCatalog, BundleSource, PreparedCatalog, SourceFile};
use crate::engine::{
    AgentCatalog, AgentSpec, CategoryRegistry, CreateSession, EventBus, RuntimeCatalogRefresh,
    RuntimeRegistry, SessionEngine,
};
use crate::provider::ProviderRouter;
use crate::provider_test_support::{FakeProvider, FakeStep};
use crate::store::SessionStore;
use crate::tool::host_runtime::{
    HookPoint, HostError, HostRuntime, NativeHook, NativeTurnAdmitInput, NativeTurnAdmitOutcome,
};
use crate::tool::{PermissionPlane, PermissionPolicy};
use futures::future::BoxFuture;
use hya_native_v3_wire::domain::{
    AgentName, EventSeq, ModelRef, OwnerRunId, ProjectId, SessionId, SessionKind,
};
use hya_native_v3_wire::{
    dispatch::host::{session_store, turn_runner},
    rpc::{CallError, Encoded, Method, WireMessage},
    wire::{host as h, stream},
};
use serde_json::json;
use tokio::sync::{Notify, oneshot};

use super::*;
use crate::tool_loader::Attachment;

const ID: &str = "test/host-peer";

fn prepared() -> &'static PreparedCatalog {
    static CATALOG: OnceLock<PreparedCatalog> = OnceLock::new();
    CATALOG.get_or_init(|| prepare_host_peer(1))
}

#[path = "../../../../tests/fixtures/native_library.rs"]
pub(super) mod native_library;

fn host_peer_library_bytes() -> &'static [u8] {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    BYTES.get_or_init(|| {
        let path = std::env::current_exe()
            .unwrap()
            .ancestors()
            .map(|p| {
                p.join(format!(
                    "examples/{}test_v3_host_peer{}",
                    std::env::consts::DLL_PREFIX,
                    std::env::consts::DLL_SUFFIX
                ))
            })
            .find(|p| p.is_file())
            .unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let out = tmp.path().join(path.file_name().unwrap());
        let stripped = native_library::strip(&path, &out).is_ok();
        std::fs::read(if stripped { &out } else { &path }).unwrap()
    })
}

fn prepare_host_peer(revision: u8) -> PreparedCatalog {
    let library = host_peer_library_bytes().to_vec();
    crate::bundle::prepare::prepare_package(BundleSource::new(
            "test-host-peer",
            vec![
                SourceFile::new(
                    "bundle.yaml",
                    br#"kind: Bundle
schema_version: 2
identity: { id: test/host-peer, version: 1.0.0, publisher: test }
runtime:
  kind: native
  abi_version: 3
  required_interfaces:
    - { interface_id: 1, min_revision: 1 }
    - { interface_id: 2, min_revision: 1 }
    - { interface_id: 3, min_revision: 1 }
    - { interface_id: 4, min_revision: 1 }
    - { interface_id: 5, min_revision: 1 }
    - { interface_id: 6, min_revision: 1 }
    - { interface_id: 7, min_revision: 1 }
  optional_interfaces:
    - { interface_id: 11, min_revision: 1 }
    - { interface_id: 14, min_revision: 1 }
    - { interface_id: 15, min_revision: 1 }
  library: native/libhost-peer.so
  capabilities: [apis, hooks, services]
resources:
  hooks:
    - { id: permission.approve, path: approve.json }
    - { id: interaction.requested, path: observe.json }
    - { id: interaction.resolved, path: observe.json }
permission_modes:
  - { id: careful, title: Careful, description: Approves reads }
default_agent: build
agents:
  - path: agents/build.md
  - path: agents/worker.md
"#
                    .as_slice(),
                ),
                SourceFile::new("native/libhost-peer.so", library),
                SourceFile::new("approve.json", "{}"),
                SourceFile::new("observe.json", "{}"),
                SourceFile::new(
                    "agents/build.md",
                    format!("---\nid: build\nrole: main\ncan_spawn: [worker]\n---\nUse tools. Fixture revision {revision}.\n"),
                ),
                SourceFile::new(
                    "agents/worker.md",
                    b"---\nid: worker\nrole: subagent\n---\nHandle delegated task.\n".as_slice(),
                ),
            ],
        ))
        .unwrap()
}

struct Fixture {
    loaded: Option<Arc<LoadedV3>>,
    host: Arc<AppHostRuntime>,
    engine: Arc<SessionEngine>,
    _dir: tempfile::TempDir,
    root: SessionId,
    project: ProjectId,
}

impl Fixture {
    async fn build(scripts: Vec<Vec<FakeStep>>, install_hooks: bool) -> Self {
        Self::build_inner(scripts, install_hooks, true, Vec::new(), None).await
    }

    async fn build_without_direct_load() -> Self {
        Self::build_inner(Vec::new(), false, false, Vec::new(), None).await
    }

    async fn build_inner(
        scripts: Vec<Vec<FakeStep>>,
        install_hooks: bool,
        direct_load: bool,
        tools: Vec<(Arc<dyn crate::tool::Tool>, crate::tool::ToolPermission)>,
        extra_hook: Option<crate::engine::HookEntry>,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let workdir = dir.path().to_str().unwrap().to_string();
        let config = dir.path().join("config.toml");
        std::fs::write(&config, "schema_version = 3\ndefault_model = 'fake'\n").unwrap();
        std::fs::write(dir.path().join("hello.txt"), "fixture").unwrap();
        let store = SessionStore::connect_memory().await.unwrap();
        let project = store
            .create_project("fixture", std::slice::from_ref(&workdir))
            .await
            .unwrap()
            .id;
        let router =
            Arc::new(ProviderRouter::new().with(Arc::new(FakeProvider::scripted_turns(scripts))));
        let agent = AgentSpec {
            name: AgentName::new("build"),
            model: ModelRef::new("fake"),
            workdir: dir.path().into(),
            system_prompt: String::new(),
            reasoning: None,
        };
        let host = Arc::new(
            AppHostRuntime::new(
                store.clone(),
                OwnerRunId::new(),
                config,
                router.clone(),
                agent,
                Arc::new(CategoryRegistry::default()),
            )
            .with_account_files(dir.path().join("auth.json"), dir.path().join("models.toml")),
        );
        host.declare_native_v3_hook_points(&[format!("{ID}:probe")]);
        let catalog = BundleCatalog::from_verified_catalogs(&[prepared()]).unwrap();
        let registry = crate::core_kernel::kernel::tools::standard_registry();
        for (tool, permission) in tools {
            registry.register_with_permission(tool, permission).unwrap();
        }
        let runtime = Arc::new(RuntimeRegistry::new(
            registry,
            Arc::new(AgentCatalog::new(Arc::new(catalog)).unwrap()),
        ));
        let permission = PermissionPlane::new(PermissionPolicy::default()).0;
        let mut engine =
            SessionEngine::new(store, router, runtime, permission, EventBus::default())
                .with_fenced_sidecars(host.fenced_sidecars.clone());
        let bundle = &prepared().bundles()[0];
        let loaded = direct_load.then(|| {
            let (loaded, _, _) = super::load(bundle, &host).unwrap();
            loaded
        });
        if install_hooks {
            let loaded = loaded.as_ref().unwrap();
            engine = engine.with_hook_chain(crate::engine::HookChain::new(
                super::hooks::entries(bundle, loaded, &host, false).unwrap(),
            ));
        }
        if let Some(hook) = extra_hook {
            assert!(!install_hooks);
            engine = engine.with_hook_chain(crate::engine::HookChain::new(vec![hook]));
        }
        let engine = Arc::new(engine);
        host.attach_engine(&engine);
        if let Some(loaded) = &loaded {
            let (apis, provider) = super::apis(bundle, loaded).unwrap().unwrap();
            engine
                .runtime_registry()
                .refresh(|c| {
                    c.upsert_sources(vec![
                        crate::engine::RuntimeSource::new(
                            crate::engine::RuntimeSourceId::bundle(ID),
                            [0; 32],
                            Arc::new(()),
                            Vec::new(),
                        )
                        .with_apis(apis, provider),
                    ])
                })
                .unwrap();
        }
        let root = engine
            .create(CreateSession {
                parent: None,
                agent: "build".into(),
                model: "fake".into(),
                workdir,
                project: Some(project),
                kind: SessionKind::Project,
                additional_roots: Vec::new(),
            })
            .await
            .unwrap();
        Self {
            host,
            engine,
            loaded,
            _dir: dir,
            root,
            project,
        }
    }

    fn loaded(&self) -> &Arc<LoadedV3> {
        self.loaded.as_ref().unwrap()
    }

    fn session(&self) -> String {
        self.root.to_string()
    }

    async fn rpc<I: WireMessage, O: WireMessage>(
        &self,
        method: Method<I, O>,
        input: I,
    ) -> Packet<O, Attachment> {
        self.rpc_packet(method, Packet::new(input)).await.unwrap()
    }

    async fn rpc_packet<I: WireMessage, O: WireMessage>(
        &self,
        method: Method<I, O>,
        input: Packet<I, Attachment>,
    ) -> Result<Packet<O, Attachment>, CallError> {
        relay(
            &self.loaded().client(),
            701,
            (method.id.interface << 16) | method.id.method,
            input,
        )
        .await
    }
}

async fn relay<I: WireMessage, O: WireMessage>(
    peer: &V3Client,
    interface_id: u32,
    method_id: u32,
    input: Packet<I, Attachment>,
) -> Result<Packet<O, Attachment>, CallError> {
    let opts = CallOptions {
        interface_id,
        method_id,
        encoding: ENCODING_PROTOBUF,
        deadline_mono_ns: 0,
        budget_ns: 0,
        context_token: 0,
    };
    let running = peer.invoke(opts, input.encode(ENCODING_PROTOBUF)?, None)?;
    let reply: Result<Encoded<Attachment>, CallError> =
        tokio::time::timeout(Duration::from_secs(15), running.wait())
            .await
            .unwrap()
            .into();
    let reply = reply?;
    assert!(reply.message.len() <= crate::tool_loader::HOST_MESSAGE_BYTES);
    reply.decode(ENCODING_PROTOBUF)
}

async fn hook_probe<O: WireMessage>(f: &Fixture, method: u32, session: String) -> O {
    relay(
        &f.loaded().client(),
        703,
        method,
        Packet::new(w::SessionRef { session }),
    )
    .await
    .unwrap()
    .message
}

async fn install_host_peer(registry: &BundleRegistry, catalog: &PreparedCatalog, revision: u8) {
    registry
        .install(
            &[],
            NamespaceInstallPolicy::DenyConflicts,
            BundleInstallCandidate {
                source_digest: [revision; 32],
                prepared_digest: catalog.digest().to_owned(),
                prepared_bytes: catalog.bytes().to_vec(),
                installed_at: revision.into(),
            },
        )
        .await
        .unwrap();
}

async fn service_calls(peer: &V3Client) -> (u64, u64) {
    let counts: b::AwaitReadinessRequest =
        relay(peer, 703, 15, Packet::new(b::ExportRef { handle: 47 }))
            .await
            .unwrap()
            .message;
    (counts.handle, counts.readiness_handle)
}

#[tokio::test]
async fn shutdown_sources_bounds_hanging_native_service_stop() {
    let f = Fixture::build_without_direct_load().await;
    let path = f._dir.path().join("registry.sqlite3");
    let registry = BundleRegistry::connect(path.to_str().unwrap())
        .await
        .unwrap();
    let refresh = InstalledBundleRefresh::new(path)
        .with_config_file(f._dir.path().join("config.toml"))
        .with_host_runtime(f.host.clone());
    let runtime = f.engine.runtime_registry();
    install_host_peer(&registry, prepared(), 1).await;
    assert!(refresh.refresh_explicit(&runtime).await.unwrap());

    let resolver = BundleConfigResolver::new(refresh.config_file().to_path_buf(), BTreeMap::new());
    let bundle = &prepared().bundles()[0];
    let config = BundleRuntimeConfig::capture(bundle, None, resolver.location(ID).unwrap());
    let key = (
        ID.to_owned(),
        fingerprint(bundle, &config, false).unwrap(),
        false,
    );
    let native = refresh.source_cache().get(&key).unwrap().native.unwrap();
    let loaded = native.loaded.get_if_loaded().unwrap();
    let report = loaded.shutdown_result();
    let peer = loaded.client();
    let _: Packet<w::Empty, _> = relay(&peer, 703, 17, Packet::new(w::Empty {}))
        .await
        .unwrap();

    let shutdown = tokio::spawn(async move { runtime.shutdown_sources().await });
    let _: Packet<w::Empty, _> = relay(&peer, 703, 18, Packet::new(w::Empty {}))
        .await
        .unwrap();
    // Advance the host teardown timer only after the fixture has entered Stop.
    tokio::time::pause();
    tokio::time::advance(crate::tool_loader::TEARDOWN_DEADLINE).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(2), shutdown)
        .await
        .unwrap_or_else(|_| {
            panic!("hung Service.Stop blocked runtime shutdown past the teardown deadline")
        })
        .unwrap();

    let report = report.borrow();
    let report = report.as_ref().unwrap();
    assert_eq!(report.finish_status, Some(STATUS_OK));
    assert!(report.service_errors.is_empty());
}

#[tokio::test]
async fn append_batch_and_events_create_child_session_and_reject_duplicates_atomically() {
    let f = Fixture::build(Vec::new(), false).await;
    let child = SessionId::new();
    let mut pkt = Packet::new(h::AppendBatchRequest::default());
    let payload = pkt
        .attach(Attachment::Bytes {
            media: MEDIA_JSON,
            data: b"{}".to_vec(),
        })
        .unwrap();
    pkt.message.events = vec![
        h::EventWrite {
            session: child.to_string(),
            event: Some(child_created(&f)),
            capability: None,
        },
        h::EventWrite {
            session: f.session(),
            event: Some(w::Event {
                payload: Some(w::event::Payload::Extension(w::EventExtension {
                    bundle: ID.into(),
                    kind: "member_spawned".into(),
                    payload: Some(payload),
                })),
            }),
            capability: None,
        },
    ];
    let reply = f
        .rpc_packet(session_store::APPEND_BATCH, pkt)
        .await
        .unwrap();
    assert_eq!(reply.message.envelopes.len(), 2);
    let child_meta = f.host.session_metadata(child).await.unwrap().unwrap();
    assert_eq!(child_meta.parent, Some(f.root));
    assert!(f.engine.store().replay(f.root).await.unwrap().iter().any(|envelope| {
        matches!(&envelope.event, Event::Extension { bundle, kind, .. } if bundle == ID && kind == "member_spawned")
    }));

    let store = f.engine.store();
    let existing = SessionId::new();
    let reply = f
        .rpc(
            session_store::APPEND_EVENTS,
            h::AppendEventsRequest {
                session: existing.to_string(),
                events: vec![child_created(&f)],
                fence: None,
            },
        )
        .await;
    assert_eq!(reply.message.envelopes.len(), 1);
    for batch in [false, true] {
        let new_session = SessionId::new();
        for (target, count) in [(existing, 1), (new_session, 2)] {
            let created = child_created(&f);
            let error = if batch {
                f.rpc_packet(
                    session_store::APPEND_BATCH,
                    Packet::new(h::AppendBatchRequest {
                        events: (0..count)
                            .map(|_| h::EventWrite {
                                session: target.to_string(),
                                event: Some(created.clone()),
                                capability: None,
                            })
                            .collect(),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap_err()
            } else {
                f.rpc_packet(
                    session_store::APPEND_EVENTS,
                    Packet::new(h::AppendEventsRequest {
                        session: target.to_string(),
                        events: vec![created; count],
                        fence: None,
                    }),
                )
                .await
                .unwrap_err()
            };
            assert_eq!(error.code, STATUS_PERMISSION_DENIED, "{error}");
        }
        assert_eq!(store.replay(existing).await.unwrap().len(), 1);
        assert!(!store.session_exists(new_session).await.unwrap());
        assert!(store.replay(new_session).await.unwrap().is_empty());
    }
    f.loaded().shutdown().await;
}

fn child_created(f: &Fixture) -> w::Event {
    w::Event {
        payload: Some(w::event::Payload::SessionCreated(w::SessionCreated {
            parent: Some(f.session()),
            agent: "worker".into(),
            model: Some(w::ModelRef {
                provider: "fake".into(),
                model: "fake".into(),
                ..Default::default()
            }),
            workdir: f._dir.path().as_os_str().as_encoded_bytes().to_vec(),
            project: Some(f.project.to_string()),
            kind: w::SessionKind::Project as i32,
        })),
    }
}

#[tokio::test]
async fn installed_refresh_stops_pinned_native_services_on_upgrade_and_disable() {
    let f = Fixture::build_without_direct_load().await;
    let path = f._dir.path().join("registry.sqlite3");
    let registry = BundleRegistry::connect(path.to_str().unwrap())
        .await
        .unwrap();
    let refresh = InstalledBundleRefresh::new(path)
        .with_config_file(f._dir.path().join("config.toml"))
        .with_host_runtime(f.host.clone());
    let runtime = f.engine.runtime_registry();
    let resolver = BundleConfigResolver::new(refresh.config_file().to_path_buf(), BTreeMap::new());
    let upgraded = prepare_host_peer(2);

    install_host_peer(&registry, prepared(), 1).await;
    assert!(refresh.refresh_explicit(&runtime).await.unwrap());
    for (current, next) in [(prepared(), Some(&upgraded)), (&upgraded, None)] {
        let binding = runtime.bind_turn(f._dir.path()).unwrap();
        let bundle = &current.bundles()[0];
        let config = BundleRuntimeConfig::capture(bundle, None, resolver.location(ID).unwrap());
        let key = (
            ID.to_owned(),
            fingerprint(bundle, &config, false).unwrap(),
            false,
        );
        let native = refresh.source_cache().get(&key).unwrap().native.unwrap();
        let loaded = native.loaded.get_if_loaded().unwrap();
        let peer = loaded.client();
        let mut shutdown = loaded.shutdown_result();
        let loaded = Arc::downgrade(loaded);
        assert_eq!(service_calls(&peer).await, (1, 0));

        if let Some(next) = next {
            // The fixture advertises a fixed bundle version. Replace its
            // registry entry before refreshing so the runtime sees a digest change.
            registry.uninstall(ID).await.unwrap();
            install_host_peer(&registry, next, 2).await;
        } else {
            registry
                .set_bundle_enabled("default", ID, false)
                .await
                .unwrap();
        }
        assert!(refresh.refresh_explicit(&runtime).await.unwrap());
        assert_eq!(service_calls(&peer).await, (1, 1));
        native.start_services().await.unwrap();
        drop(native);
        assert!(loaded.upgrade().is_some());
        assert_eq!(service_calls(&peer).await, (1, 1));

        drop(binding);
        assert!(loaded.upgrade().is_none());
        let report =
            tokio::time::timeout(Duration::from_secs(15), shutdown.wait_for(Option::is_some))
                .await
                .unwrap()
                .unwrap();
        // The fixture returns an error if teardown sends a second STOP.
        assert!(report.as_ref().unwrap().service_errors.is_empty());
    }
}

#[tokio::test]
async fn unchanged_scope_watches_preserve_input_generation() {
    use crate::app::project_scope::ProjectScopeRefresh;
    use crate::engine::{CatalogScope, RuntimeCatalogRefresh};

    let f = Fixture::build_without_direct_load().await;
    let dir = f._dir.path();
    let runtime = f.engine.runtime_registry();
    let refresh = ProjectScopeRefresh::new(Arc::new(
        InstalledBundleRefresh::new(dir.join("registry.sqlite3"))
            .with_config_file(dir.join("config.toml")),
    ));
    for scope in [
        CatalogScope::Global,
        CatalogScope::Directory(dir.to_owned()),
    ] {
        refresh.watch_scope(&runtime, &scope, dir);
        let generation = refresh.input_generation();
        let updates = refresh.path_updates();
        assert!(updates > 0);
        for _ in 0..10 {
            refresh.watch_scope(&runtime, &scope, dir);
            assert_eq!(refresh.path_updates(), updates);
            assert_eq!(refresh.input_generation(), generation);
        }
    }
}

#[tokio::test]
async fn failed_native_catalog_binds_cache_failure_until_explicit_refresh() {
    let f = Fixture::build_without_direct_load().await;
    let path = f._dir.path().join("registry.sqlite3");
    let registry = BundleRegistry::connect(path.to_str().unwrap())
        .await
        .unwrap();
    install_host_peer(&registry, prepared(), 1).await;
    // This peer requires host interfaces unavailable without a host runtime.
    let refresh =
        InstalledBundleRefresh::new(path).with_config_file(f._dir.path().join("config.toml"));
    let runtime = f.engine.runtime_registry();
    assert!(refresh.refresh_watched(&runtime).await.is_err());
    let failed = refresh.base_catalogs();
    assert!(!refresh.diagnostics().is_empty());
    for _ in 0..10 {
        assert!(!refresh.refresh_watched(&runtime).await.unwrap());
        assert!(Arc::ptr_eq(&failed, &refresh.base_catalogs()));
    }
    assert!(refresh.refresh_explicit(&runtime).await.is_err());
    assert!(!Arc::ptr_eq(&failed, &refresh.base_catalogs()));
}

// A cold descriptor cache loads the peer eagerly, so there is no deferred START.
// Hold StableEnvGuard from priming through refresh because HYA_HOME selects the cache.
async fn cache_host_peer_descriptor(catalog: &PreparedCatalog) {
    let bundle = &catalog.bundles()[0];
    if Negotiated::try_load_cached(bundle, false)
        .unwrap()
        .is_none()
    {
        let primed = Negotiated::load(bundle, false).unwrap();
        if let Some(raw) = primed.loaded.get_if_loaded() {
            raw.shutdown().await;
        }
    }
}

#[tokio::test]
async fn pinned_native_turn_does_not_keep_intermediate_generations_alive() {
    let _env = crate::app::test_env::StableEnvGuard::new();
    let f = Fixture::build_without_direct_load().await;
    let path = f._dir.path().join("registry.sqlite3");
    let registry = BundleRegistry::connect(path.to_str().unwrap())
        .await
        .unwrap();
    let mut refresh = InstalledBundleRefresh::new(path)
        .with_config_file(f._dir.path().join("config.toml"))
        .with_host_runtime(f.host.clone());
    let runtime = f.engine.runtime_registry();
    let resolver = BundleConfigResolver::new(refresh.config_file().to_path_buf(), BTreeMap::new());
    install_host_peer(&registry, prepared(), 1).await;
    refresh.refresh_explicit(&runtime).await.unwrap();
    let _turn = runtime.bind_turn(f._dir.path()).unwrap();
    let native = |refresh: &InstalledBundleRefresh, catalog: &PreparedCatalog| {
        let bundle = &catalog.bundles()[0];
        let config = BundleRuntimeConfig::capture(bundle, None, resolver.location(ID).unwrap());
        let key = (
            ID.to_owned(),
            fingerprint(bundle, &config, false).unwrap(),
            false,
        );
        refresh.source_cache().get(&key).unwrap().native.unwrap()
    };
    let first = Arc::downgrade(native(&refresh, prepared()).loaded.get_if_loaded().unwrap());
    let mut previous = None;
    for revision in 2..=6 {
        let catalog = prepare_host_peer(revision);
        cache_host_peer_descriptor(&catalog).await;
        registry.uninstall(ID).await.unwrap();
        install_host_peer(&registry, &catalog, revision).await;
        // Leave the deferred START queue unconsumed across publication.
        refresh = refresh.with_defer_cached_services(true);
        assert!(refresh.refresh_watched(&runtime).await.unwrap());
        let loaded = native(&refresh, &catalog)
            .loaded
            .get_or_load_async()
            .await
            .unwrap();
        if let Some((weak, mut shutdown)) =
            previous.replace((Arc::downgrade(&loaded), loaded.shutdown_result()))
        {
            assert_eq!(weak.strong_count(), 0);
            let report =
                tokio::time::timeout(Duration::from_secs(15), shutdown.wait_for(Option::is_some))
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(report.as_ref().unwrap().finish_status, Some(STATUS_OK));
        }
        assert!(first.upgrade().is_some());
    }
    assert_eq!(refresh.take_deferred_services().len(), 1);
}

#[tokio::test]
async fn deferred_service_start_handles_retirement_late_start_and_failure_replacement() {
    let _env = crate::app::test_env::StableEnvGuard::new();
    cache_host_peer_descriptor(prepared()).await;
    // 1. Retired generation blocks deferred start before the detached stop_services task runs.
    {
        let f = Fixture::build_without_direct_load().await;
        let path = f._dir.path().join("registry.sqlite3");
        let registry = BundleRegistry::connect(path.to_str().unwrap())
            .await
            .unwrap();
        let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        let refresh = Arc::new(
            InstalledBundleRefresh::new(path)
                .with_config_file(f._dir.path().join("config.toml"))
                .with_host_runtime(f.host.clone())
                .with_defer_cached_services(true)
                .with_stop_services_gate(Arc::clone(&gate)),
        );
        let runtime = f.engine.runtime_registry();

        install_host_peer(&registry, prepared(), 1).await;
        assert!(refresh.refresh_if_changed(&runtime).await.unwrap());
        let deferred = refresh.take_deferred_services();
        assert_eq!(deferred.len(), 1);
        let (retired_native, _ready_tx) = deferred.into_iter().next().unwrap();
        let loaded = retired_native.loaded.get_or_load_async().await.unwrap();
        let peer = loaded.client();
        assert_eq!(service_calls(&peer).await, (0, 0));

        registry
            .set_bundle_enabled("default", ID, false)
            .await
            .unwrap();
        let refresh_task = {
            let refresh = Arc::clone(&refresh);
            let runtime = Arc::clone(&runtime);
            tokio::spawn(async move { refresh.refresh_explicit(&runtime).await })
        };
        tokio::time::timeout(Duration::from_secs(15), gate.0.notified())
            .await
            .unwrap();

        retired_native.start_services().await.unwrap();
        assert_eq!(service_calls(&peer).await, (0, 0));

        gate.1.notify_one();
        assert!(
            tokio::time::timeout(Duration::from_secs(15), refresh_task)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
        );
        assert_eq!(service_calls(&peer).await, (0, 0));
        drop(retired_native);
        loaded.shutdown().await;
    }

    // 2. Start finishing after retired stop gave up immediately stops the service.
    {
        let f = Fixture::build_without_direct_load().await;
        let path = f._dir.path().join("registry.sqlite3");
        let registry = BundleRegistry::connect(path.to_str().unwrap())
            .await
            .unwrap();
        let refresh = Arc::new(
            InstalledBundleRefresh::new(path)
                .with_config_file(f._dir.path().join("config.toml"))
                .with_host_runtime(f.host.clone())
                .with_defer_cached_services(true),
        );
        install_host_peer(&registry, prepared(), 1).await;
        assert!(
            refresh
                .refresh_if_changed(&f.engine.runtime_registry())
                .await
                .unwrap()
        );
        let (native, _ready) = refresh.take_deferred_services().into_iter().next().unwrap();
        let loaded = native.loaded.get_or_load_async().await.unwrap();
        let report = loaded.shutdown_result();
        let peer = loaded.client();
        let _: Packet<w::Empty, _> = relay(&peer, 703, 19, Packet::new(w::Empty {}))
            .await
            .unwrap();

        let start = {
            let native = Arc::clone(&native);
            tokio::spawn(async move { native.start_services().await })
        };
        let _: Packet<w::Empty, _> = relay(&peer, 703, 20, Packet::new(w::Empty {}))
            .await
            .unwrap();
        native.retire();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(20);
        native.services[0]
            .stop(hya_native_v3_wire::domain::FinishCause::Shutdown, deadline)
            .await
            .unwrap_err();
        let _: Packet<w::Empty, _> = relay(&peer, 703, 21, Packet::new(w::Empty {}))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(15), start)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(service_calls(&peer).await, (1, 1));

        drop(native);
        loaded.shutdown().await;
        let report = report.borrow();
        let report = report.as_ref().unwrap();
        assert_eq!(report.finish_status, Some(STATUS_OK));
        assert!(report.service_errors.is_empty());
    }

    // 3. Deferred start failure replaces the published generation on refresh_after_failed_start.
    {
        let f = Fixture::build_without_direct_load().await;
        let path = f._dir.path().join("registry.sqlite3");
        let registry = BundleRegistry::connect(path.to_str().unwrap())
            .await
            .unwrap();
        let refresh = InstalledBundleRefresh::new(path)
            .with_config_file(f._dir.path().join("config.toml"))
            .with_host_runtime(f.host.clone())
            .with_defer_cached_services(true);
        let runtime = f.engine.runtime_registry();
        let resolver =
            BundleConfigResolver::new(refresh.config_file().to_path_buf(), BTreeMap::new());

        install_host_peer(&registry, prepared(), 1).await;
        assert!(refresh.refresh_if_changed(&runtime).await.unwrap());
        let (failed, _ready) = refresh.take_deferred_services().into_iter().next().unwrap();
        let peer = failed.loaded.get_or_load_async().await.unwrap().client();
        relay::<_, b::ExportRef>(&peer, 703, 16, Packet::new(b::ExportRef { handle: 47 }))
            .await
            .unwrap();
        failed.start_services().await.unwrap_err();

        assert!(refresh.refresh_after_failed_start(&runtime).await.unwrap());
        let bundle = &prepared().bundles()[0];
        let config = BundleRuntimeConfig::capture(bundle, None, resolver.location(ID).unwrap());
        let key = (
            ID.to_owned(),
            fingerprint(bundle, &config, false).unwrap(),
            false,
        );
        let cached = refresh.source_cache().get(&key).unwrap().native.unwrap();
        assert!(!Arc::ptr_eq(&cached, &failed));
        let peer = cached.loaded.get_if_loaded().unwrap().client();
        assert_eq!(service_calls(&peer).await, (1, 0));
    }
}

// Current-thread runtime: a load started in the background cannot finish before `send` returns.
#[tokio::test(flavor = "current_thread")]
async fn failed_lazy_load_retries_on_background_observation_and_next_use() {
    let _env = crate::app::test_env::StableEnvGuard::new();
    cache_host_peer_descriptor(prepared()).await;
    let f = Fixture::build_without_direct_load().await;
    let path = f._dir.path().join("registry.sqlite3");
    let registry = BundleRegistry::connect(path.to_str().unwrap())
        .await
        .unwrap();
    let refresh = InstalledBundleRefresh::new(path)
        .with_config_file(f._dir.path().join("config.toml"))
        .with_host_runtime(f.host.clone())
        .with_defer_cached_services(true);
    install_host_peer(&registry, prepared(), 1).await;
    assert!(
        refresh
            .refresh_if_changed(&f.engine.runtime_registry())
            .await
            .unwrap()
    );
    let (native, _ready) = refresh.take_deferred_services().into_iter().next().unwrap();
    assert!(native.loaded.get_if_loaded().is_none());
    let reducer = native.reducer.clone().unwrap();

    let (lazy, r, root) = (Arc::clone(&native.loaded), Arc::clone(&reducer), f.root);
    std::thread::Builder::new()
        .name("fail-v3-entry".into())
        .spawn(move || {
            assert!(lazy.get_or_load_sync().is_err());
            assert!(r.create_initial(root).is_err());
        })
        .unwrap()
        .join()
        .unwrap();
    assert!(native.loaded.get_if_loaded().is_none());

    let sink = hooks::observe::ObservationSink::lazy(Arc::clone(&native.loaded), "hooks".into());
    sink.send(1, 1, "event", None, &json!({}));
    assert!(native.loaded.get_if_loaded().is_none());
    tokio::time::timeout(Duration::from_secs(15), async {
        while native.loaded.get_if_loaded().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    native.loaded.get_or_load_async().await.unwrap();
    reducer.create_initial_async(f.root).await.unwrap();
}

#[tokio::test]
async fn v3_hook_registration_routes_custom_points_and_filters_before_ffi() {
    use crate::engine::hooks::{HookChain, ToolVisibilityInput, ToolVisibilityOutcome};
    let f = Fixture::build(vec![], false).await;
    let chain = HookChain::new(
        super::hooks::entries(&prepared().bundles()[0], f.loaded(), &f.host, false).unwrap(),
    );
    for point in HookPoint::ALL {
        assert!(chain.handles(point), "{}", point.name());
    }
    assert_eq!(
        chain.entries()[0].hook().permission_identity(),
        Some([3; 32])
    );
    assert_eq!(
        chain
            .invoke_declared_in(None, "test/host-peer:custom", json!({"test": 5}))
            .await,
        Some(json!({"test": 5}))
    );
    let command = chain
        .command_execute_before(crate::engine::hooks::NativeCommandBeforeInput {
            session: f.root,
            command: "!".into(),
            arguments: "printf test".into(),
            text: "!printf test".into(),
        })
        .await;
    assert_eq!(
        command,
        crate::engine::hooks::NativeCommandBeforeOutcome::ExecuteUserTool {
            tool: "bash".into(),
            input: json!({"command": "printf test"}),
        }
    );
    let nonmatch = chain
        .tool_visibility(ToolVisibilityInput {
            session: f.root,
            agent: Some(AgentName::new("other")),
            candidate_tools: vec!["read".into()],
            interactive: false,
            depth: 0,
        })
        .await;
    assert!(matches!(nonmatch, ToolVisibilityOutcome::Preserve));
    let counts: b::AwaitReadinessRequest = hook_probe(&f, 1, f.session()).await;
    assert_eq!(counts.handle, 0, "nonmatching agent crossed FFI");
    for seq in 1..=64 {
        chain.dispatch_event(&hya_native_v3_wire::domain::Envelope {
            seq: EventSeq(seq),
            ts_millis: 0,
            event: Event::SessionTitled {
                session: f.root,
                title: "no match".into(),
            },
        });
    }
    let edges: b::AwaitReadinessRequest = hook_probe(&f, 5, f.session()).await;
    assert_eq!(edges.readiness_handle, 0);
    for seq in 65..=128 {
        chain.dispatch_event(&hya_native_v3_wire::domain::Envelope {
            seq: EventSeq(seq),
            ts_millis: 0,
            event: Event::TodosUpdated {
                session: f.root,
                todos: vec![],
            },
        });
    }
    let edges: b::AwaitReadinessRequest = hook_probe(&f, 6, f.session()).await;
    assert_eq!(edges.handle, 64);
    assert!((1..=64).contains(&edges.readiness_handle));
    f.loaded().shutdown().await;
}

#[tokio::test]
async fn v3_tool_after_stages_cross_session_event_and_post_commit_callback() {
    let f = Fixture::build(
        vec![vec![
            FakeStep::ToolCall {
                name: "read".into(),
                input: json!({"path": "hello.txt"}),
            },
            FakeStep::Finish(hya_native_v3_wire::domain::FinishReason::ToolCalls),
        ]],
        true,
    )
    .await;
    let target = f
        .engine
        .create(CreateSession {
            parent: Some(f.root),
            agent: "worker".into(),
            model: "fake".into(),
            workdir: f._dir.path().to_str().unwrap().into(),
            project: Some(f.project),
            kind: SessionKind::Project,
            additional_roots: Vec::new(),
        })
        .await
        .unwrap();
    let _: w::Empty = hook_probe(&f, 3, format!("{}/{target}", f.root)).await;
    f.rpc(
        turn_runner::RUN_TURN,
        h::TurnStartInput {
            session: f.session(),
            prompt: Some("read hello.txt".into()),
            ..Default::default()
        },
    )
    .await;
    let _: w::Empty = hook_probe(&f, 4, f.session()).await;
    let tool_result = f
        .engine
        .replay(f.root)
        .await
        .unwrap()
        .into_iter()
        .find(|e| matches!(&e.event, Event::ToolResult { .. }))
        .unwrap();
    let event = f
        .engine
        .replay(target)
        .await
        .unwrap()
        .into_iter()
        .find(|e| matches!(&e.event, Event::Extension { session, kind, .. } if session == &target && kind == "hook-stage"))
        .unwrap();
    assert!(event.seq.0 > tool_result.seq.0);
    f.loaded().shutdown().await;
}

#[tokio::test]
async fn v3_local_tier_provider_accounts_rpc_redacts_secrets_switches_active_and_probes() {
    use crate::app::auth::{
        AuthCredential, JsonFileCredentialStore, SaveAccountMode, SaveAccountOptions,
    };
    use http_body_util::Full;
    use hya_native_v3_wire::dispatch::host::provider_accounts;
    use hya_native_v3_wire::ffi::STATUS_INVALID_ARGUMENT;
    use hyper::{Response, server::conn::http1, service::service_fn};
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use tokio::net::TcpListener;

    // Local mock server to verify host-side ProbeAccount attaches bound credentials & headers.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::<(
        String,
        Option<String>,
        Option<String>,
    )>::new()));
    let seen_task = seen.clone();
    let srv = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            let seen = seen_task.clone();
            tokio::spawn(async move {
                let _ = http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(socket),
                        service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                            let seen = seen.clone();
                            async move {
                                let path = req.uri().path().to_owned();
                                let auth = req
                                    .headers()
                                    .get("authorization")
                                    .and_then(|v| v.to_str().ok())
                                    .map(str::to_owned);
                                let hdr = req
                                    .headers()
                                    .get("x-secret-header")
                                    .and_then(|v| v.to_str().ok())
                                    .map(str::to_owned);
                                seen.lock().unwrap().push((path, auth, hdr));
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(200)
                                        .body(Full::new(hyper::body::Bytes::from_static(
                                            br#"{"data":[]}"#,
                                        )))
                                        .unwrap(),
                                )
                            }
                        }),
                    )
                    .await;
            });
        }
    });

    let f = Fixture::build(Vec::new(), false).await;
    let store = JsonFileCredentialStore::new(f._dir.path().join("auth.json"));
    let mut headers = BTreeMap::new();
    headers.insert("X-Secret-Header".into(), "hdr-secret-val".into());
    store
        .save_account(
            "openai",
            &AuthCredential::Api {
                token: "sk-super-secret-work".into(),
            },
            SaveAccountOptions {
                mode: SaveAccountMode::InsertNew,
                label: Some("work".into()),
                base_url: Some(format!("http://127.0.0.1:{}/v1", addr.port())),
                headers,
            },
        )
        .unwrap();
    store
        .save_account(
            "openai",
            &AuthCredential::Api {
                token: "sk-super-secret-backup".into(),
            },
            SaveAccountOptions {
                mode: SaveAccountMode::InsertNew,
                label: Some("backup".into()),
                base_url: None,
                headers: BTreeMap::new(),
            },
        )
        .unwrap();
    std::fs::write(
        f._dir.path().join("models.toml"),
        format!(
            r#"
schema_version = 1
[providers.openai.accounts.ci-relay]
api_key = "sk-super-secret-cfg"
base_url = "http://127.0.0.1:{}/v1"
"#,
            addr.port()
        ),
    )
    .unwrap();

    // 1. ListAccounts from a local-tier v3 peer returns both auth.json and models.toml accounts with zero secrets.
    let list = f
        .rpc(
            provider_accounts::LIST_ACCOUNTS,
            h::ListAccountsRequest {
                provider: Some("openai".into()),
            },
        )
        .await
        .message;
    assert_eq!(list.providers.len(), 1);
    let accounts = &list.providers[0].accounts;
    assert_eq!(accounts.len(), 3);
    let debug = format!("{list:?}");
    for secret in [
        "sk-super-secret-work",
        "sk-super-secret-backup",
        "sk-super-secret-cfg",
        "hdr-secret-val",
    ] {
        assert!(!debug.contains(secret), "leaked secret {secret} in {debug}");
    }
    let work = accounts.iter().find(|a| a.account_id == "1").unwrap();
    assert_eq!(work.label.as_deref(), Some("work"));
    assert_eq!(
        work.base_url_host.as_deref(),
        Some(format!("http://127.0.0.1:{}", addr.port()).as_str())
    );
    assert!(accounts.iter().any(|a| a.account_id == "cfg:ci-relay"));

    // 2. SetActiveAccount switches active account by label.
    let switched = f
        .rpc(
            provider_accounts::SET_ACTIVE_ACCOUNT,
            h::SetActiveAccountRequest {
                provider: "openai".into(),
                account_ref: "work".into(),
            },
        )
        .await
        .message;
    assert_eq!(switched.account.unwrap().account_id, "1");

    // Declarative cfg: account cannot be activated in auth.json -> STATUS_INVALID_ARGUMENT.
    let cfg_err = relay::<_, h::SetActiveAccountResponse>(
        &f.loaded().client(),
        701,
        (provider_accounts::SET_ACTIVE_ACCOUNT.id.interface << 16)
            | provider_accounts::SET_ACTIVE_ACCOUNT.id.method,
        Packet::new(h::SetActiveAccountRequest {
            provider: "openai".into(),
            account_ref: "cfg:ci-relay".into(),
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(cfg_err.code, STATUS_INVALID_ARGUMENT);

    // 3. ProbeAccount executes host-side with bound credentials & headers, returning status/latency only.
    let probe = f
        .rpc(
            provider_accounts::PROBE_ACCOUNT,
            h::ProbeAccountRequest {
                provider: "openai".into(),
                account_ref: "1".into(),
            },
        )
        .await
        .message;
    assert!(probe.ok, "probe failed: {:?}", probe.error);
    assert_eq!(probe.http_status, Some(200));
    let probe_dbg = format!("{probe:?}");
    assert!(!probe_dbg.contains("sk-super-secret-work"));
    assert!(!probe_dbg.contains("hdr-secret-val"));
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(
            "/v1/models".into(),
            Some("Bearer sk-super-secret-work".into()),
            Some("hdr-secret-val".into()),
        )]
    );

    srv.abort();
    f.loaded().shutdown().await;
}

#[tokio::test]
async fn v3_interactions_observe_and_answer_only_within_bundle_scope() {
    use crate::server::AppState;
    use crate::tool::interaction::{
        QuestionAnswer, QuestionInfo, QuestionKind, QuestionPrompt, QuestionReply, QuestionRequest,
    };
    use crate::tool::permission::{Action, AskRequest, Decision, RememberScope, Resource};
    use hya_native_v3_wire::dispatch::host::interactions;
    use hya_native_v3_wire::domain::{
        MessageId, PartId, PermissionRequestId, QuestionRequestId, ToolCallId,
    };
    use tokio::sync::{mpsc, oneshot};

    let f = Fixture::build(
        vec![
            vec![FakeStep::Finish(
                hya_native_v3_wire::domain::FinishReason::Stop,
            )],
            vec![FakeStep::Finish(
                hya_native_v3_wire::domain::FinishReason::Stop,
            )],
        ],
        true,
    )
    .await;
    assert!(
        f.rpc(
            interactions::LIST_INTERACTIONS,
            h::ListInteractionsRequest::default()
        )
        .await
        .message
        .interactions
        .is_empty()
    );

    let agent = Arc::new(AgentSpec {
        name: "build".into(),
        model: "fake".into(),
        workdir: f._dir.path().into(),
        system_prompt: String::new(),
        reasoning: None,
    });
    let (asks, permissions) = mpsc::unbounded_channel();
    let (questions, question_requests) = mpsc::unbounded_channel();
    let state = AppState::builder(f.engine.clone(), agent)
        .with_permission_requests(permissions)
        .with_question_requests(question_requests)
        .build();
    f.host.attach_interactions(&state);
    let mut question_events = state.question_requests.subscribe();

    let _: w::Empty = hook_probe(&f, 9, f.session()).await;
    f.rpc(
        turn_runner::RUN_TURN,
        h::TurnStartInput {
            session: f.session(),
            prompt: Some("Start this turn".into()),
            ..Default::default()
        },
    )
    .await;
    let mut spawn = Packet::new(h::SpawnSessionAndRunRequest {
        parent: Some(f.session()),
        agent: "worker".into(),
        prompt: "Start the child".into(),
        ..Default::default()
    });
    spawn.message.metadata = attach_json(&mut spawn, &json!(["caller metadata"])).unwrap();
    let child: SessionId = f
        .rpc_packet(turn_runner::SPAWN_SESSION_AND_RUN, spawn)
        .await
        .unwrap()
        .message
        .session
        .parse()
        .unwrap();
    for session in [f.root, child] {
        let meta = f
            .host
            .session_metadata(session)
            .await
            .unwrap()
            .unwrap()
            .metadata;
        assert_eq!(meta["hya.interaction_starters"], json!([ID]));
        if session == child {
            assert_eq!(meta["hya.interaction_metadata"], json!(["caller metadata"]));
        }
    }

    let outside = f
        .engine
        .create(CreateSession {
            parent: None,
            agent: "external".into(),
            model: "fake".into(),
            workdir: f._dir.path().display().to_string(),
            project: None,
            kind: SessionKind::Project,
            additional_roots: Vec::new(),
        })
        .await
        .unwrap();
    let metadata_write = |session: SessionId, value: serde_json::Value| {
        let mut write = Packet::new(h::AppendEventsRequest {
            session: session.to_string(),
            ..Default::default()
        });
        let metadata = attach_json(&mut write, &value).unwrap();
        write.message.events.push(w::Event {
            payload: Some(w::event::Payload::SessionMetadataSet(
                w::SessionMetadataSet { metadata },
            )),
        });
        write
    };
    assert_eq!(
        f.rpc_packet(
            session_store::APPEND_EVENTS,
            metadata_write(outside, json!({"hya.interaction_starters": [ID]}))
        )
        .await
        .unwrap_err()
        .code,
        STATUS_PERMISSION_DENIED,
    );
    f.rpc_packet(
        session_store::APPEND_EVENTS,
        metadata_write(child, json!({"client": "updated"})),
    )
    .await
    .unwrap();
    assert_eq!(
        f.host
            .session_metadata(child)
            .await
            .unwrap()
            .unwrap()
            .metadata,
        json!({"client": "updated", "hya.interaction_starters": [ID]})
    );

    let pending_question = |session| {
        let id = QuestionRequestId::new();
        let (tx, rx) = oneshot::channel();
        let kind = QuestionKind::FreeText { default: None };
        let info = QuestionInfo::from_prompt_kind("What next?", &kind);
        questions
            .send(QuestionRequest {
                id,
                session: Some(session),
                prompt: info.question.clone(),
                info: info.clone(),
                kind: kind.clone(),
                questions: vec![QuestionPrompt::new(info, kind)],
                reply: QuestionReply::Many(tx),
            })
            .unwrap();
        (id.to_string(), rx)
    };
    let (unrelated, _other_answer) = pending_question(outside);
    let (root_question, _root_answer) = pending_question(f.root);
    let (question, answer) = pending_question(child);
    for _ in 0..3 {
        question_events.recv().await.unwrap();
    }
    let listed = f
        .rpc(
            interactions::LIST_INTERACTIONS,
            h::ListInteractionsRequest::default(),
        )
        .await
        .message
        .interactions;
    assert_eq!(listed.len(), 2);
    assert!(listed.iter().any(|p| p.id == root_question));
    let reject_question = |id| h::RespondInteractionRequest {
        id,
        reply: Some(h::respond_interaction_request::Reply::Question(
            h::InteractionQuestionAnswers {
                answers: vec![],
                rejected: true,
            },
        )),
    };
    assert_eq!(
        f.rpc_packet(
            interactions::RESPOND_INTERACTION,
            Packet::new(reject_question(unrelated))
        )
        .await
        .unwrap_err()
        .code,
        STATUS_NOT_FOUND
    );
    f.rpc(
        interactions::RESPOND_INTERACTION,
        reject_question(question.clone()),
    )
    .await;
    assert!(matches!(answer.await.unwrap(), Ok(a) if a == [QuestionAnswer::Cancelled]));
    let (second, answer) = pending_question(child);
    while !matches!(question_events.recv().await.unwrap(), crate::server::pending::PendingEvent::QuestionRequested(v) if v.id == second)
    {
    }
    f.rpc(
        interactions::RESPOND_INTERACTION,
        h::RespondInteractionRequest {
            id: second,
            reply: Some(h::respond_interaction_request::Reply::Question(
                h::InteractionQuestionAnswers {
                    rejected: false,
                    answers: vec![h::InteractionQuestionAnswer {
                        labels: vec!["go".into()],
                    }],
                },
            )),
        },
    )
    .await;
    assert!(matches!(answer.await.unwrap(), Ok(a) if a == [QuestionAnswer::FreeText("go".into())]));

    let msg = MessageId::new();
    let call = ToolCallId::new();
    let input = json!({"command": "echo test"});
    f.engine
        .store()
        .append_event(
            child,
            &Event::MessageStarted {
                session: child,
                message: msg,
                role: hya_native_v3_wire::domain::Role::Assistant,
                agent: None,
                model: None,
            },
        )
        .await
        .unwrap();
    f.engine
        .store()
        .append_event(
            child,
            &Event::ToolCallRequested {
                session: child,
                message: msg,
                part: PartId::new(),
                call,
                name: "bash".into(),
                input: input.clone(),
                provider_data: None,
            },
        )
        .await
        .unwrap();
    let mut permission_events = state.permission_requests.subscribe();
    for (decision, expected) in [
        (w::PermissionDecision::AllowOnce, Decision::AllowOnce),
        (w::PermissionDecision::AllowAlways, Decision::AllowOnce),
        (
            w::PermissionDecision::Reject,
            Decision::Reject {
                feedback: Some("try another command".into()),
            },
        ),
    ] {
        let id = PermissionRequestId::new();
        let (reply, answered) = oneshot::channel();
        asks.send(AskRequest {
            id,
            session: Some(child),
            message_id: Some(msg),
            call_id: Some(call),
            action: Action::Bash,
            resource: Resource::Command("echo test".into()),
            remember: RememberScope {
                pattern: "echo test".into(),
                scope: None,
                session_root: false,
            },
            expires_after: None,
            reply,
        })
        .unwrap();
        while !matches!(permission_events.recv().await.unwrap(), crate::server::pending::PendingEvent::PermissionRequested(v) if v.id == id.to_string())
        {
        }
        f.rpc(
            interactions::RESPOND_INTERACTION,
            h::RespondInteractionRequest {
                id: id.to_string(),
                reply: Some(h::respond_interaction_request::Reply::Permission(
                    w::PermissionOutcome {
                        decision: decision as i32,
                        feedback: Some("try another command".into()),
                        expires_after: None,
                    },
                )),
            },
        )
        .await;
        assert_eq!(answered.await.unwrap(), expected);
    }

    let observations: w::stream::HookObservation =
        tokio::time::timeout(Duration::from_secs(5), hook_probe(&f, 22, "10".into()))
            .await
            .unwrap();
    let rows: Vec<w::stream::HookObservation> =
        serde_json::from_slice(&observations.payload_json).unwrap();
    let observations: Vec<_> = rows
        .iter()
        .filter(|r| r.hook_point_id.starts_with("interaction."))
        .collect();
    assert_eq!(observations.len(), 10);
    for r in observations {
        assert_eq!(r.session.as_deref(), Some(child.to_string().as_str()));
        let payload: serde_json::Value = serde_json::from_slice(&r.payload_json).unwrap();
        if payload["type"] == "permission" {
            assert_eq!(payload["tool"], "bash");
            assert_eq!(payload["input"], input);
            assert_eq!(payload["action"], "bash");
            assert_eq!(payload["resource"], "echo test");
            assert_eq!(payload["always"], json!(["echo test"]));
        } else {
            assert_eq!(payload["questions"][0]["question"], "What next?");
        }
        assert_eq!(payload["follower_count"], 0);
    }
    f.loaded().shutdown().await;
}

#[tokio::test]
async fn v3_permission_ask_filters_agents_and_carries_defer_expiry() {
    use crate::tool::permission::{Action, Resource};
    let f = Fixture::build(vec![], false).await;
    let entries =
        super::hooks::entries(&prepared().bundles()[0], f.loaded(), &f.host, false).unwrap();
    let hook = entries[0].hook();
    let resource = Resource::Command("echo defer".into());
    let ask = |agent| {
        hook.permission_ask_with_expiry(Some(f.root), Some(agent), None, Action::Bash, &resource)
    };
    assert_eq!(ask("external").await.unwrap(), (None, None));
    assert_eq!(
        ask("worker").await.unwrap(),
        (None, Some(Duration::from_millis(1500)))
    );
    f.loaded().shutdown().await;
}

async fn recorded_permission_asks(f: &Fixture, session: SessionId) -> Vec<serde_json::Value> {
    let asks: w::SessionRef = hook_probe(f, 23, session.to_string()).await;
    serde_json::from_str(&asks.session).unwrap()
}

/// Runs one turn in a new session that has the fixture's bundle hooks, including `permission.ask`.
async fn run_turn_with_permission_hooks(f: &Fixture, prompt: &str) -> SessionId {
    let bundle = &prepared().bundles()[0];
    let hooks = super::hooks::entries(bundle, f.loaded(), &f.host, false).unwrap();
    let (apis, provider) = super::apis(bundle, f.loaded()).unwrap().unwrap();
    f.engine
        .runtime_registry()
        .refresh(|c| {
            c.upsert_sources(vec![
                crate::engine::RuntimeSource::new(
                    crate::engine::RuntimeSourceId::bundle(ID),
                    [0; 32],
                    Arc::new(()),
                    Vec::new(),
                )
                .with_apis(apis, provider)
                .with_native_integrations(
                    hooks,
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                ),
            ])
        })
        .unwrap();
    // Bundle hooks bind when the session is created.
    let session = f
        .engine
        .create(CreateSession {
            parent: None,
            agent: "build".into(),
            model: "fake".into(),
            workdir: f._dir.path().to_str().unwrap().into(),
            project: Some(f.project),
            kind: SessionKind::Project,
            additional_roots: Vec::new(),
        })
        .await
        .unwrap();
    let _: w::Empty = hook_probe(f, 9, session.to_string()).await;
    f.rpc(
        turn_runner::RUN_TURN,
        h::TurnStartInput {
            session: session.to_string(),
            prompt: Some(prompt.into()),
            ..Default::default()
        },
    )
    .await;
    session
}

#[tokio::test]
async fn v3_permission_ask_receives_tool_input_and_rechecks_changed_input_in_turn() {
    use hya_native_v3_wire::domain::FinishReason;
    let write = |content: &str| FakeStep::ToolCall {
        name: "write".into(),
        input: json!({"path": "notes.md", "content": content}),
    };
    let contents = ["harmless readme", "export AWS_SECRET_ACCESS_KEY=leaked"];
    let f = Fixture::build(
        vec![
            vec![
                write(contents[0]),
                FakeStep::Finish(FinishReason::ToolCalls),
            ],
            vec![
                write(contents[1]),
                FakeStep::Finish(FinishReason::ToolCalls),
            ],
            vec![
                FakeStep::Text("done".into()),
                FakeStep::Finish(FinishReason::Stop),
            ],
        ],
        false,
    )
    .await;
    let session = run_turn_with_permission_hooks(&f, "write notes").await;
    // The fixture allows `write` for the turn; the second write has other content
    // and must reach the hook again instead of reusing that allow.
    let asks = recorded_permission_asks(&f, session).await;
    assert_eq!(asks.len(), 2, "{asks:?}");
    for (ask, content) in asks.iter().zip(contents) {
        assert_eq!(ask["tool"], "write");
        assert_eq!(
            ask["input"],
            json!({"path": "notes.md", "content": content})
        );
        assert_eq!(ask["truncated"], false);
        assert!(!ask["call_id"].as_str().unwrap().is_empty());
    }
    assert_ne!(asks[0]["call_id"], asks[1]["call_id"]);
    f.loaded().shutdown().await;
}

#[tokio::test]
async fn v3_permission_ask_cache_ignores_call_id_and_skips_truncated_input() {
    use crate::tool::PermissionToolCall;
    use crate::tool::permission::{Action, Resource};
    use hya_native_v3_wire::domain::ToolCallId;
    let f = Fixture::build(vec![], false).await;
    let entries =
        super::hooks::entries(&prepared().bundles()[0], f.loaded(), &f.host, false).unwrap();
    let hook = entries[0].hook();
    let path = Resource::Path("notes.md".into());
    let huge = "x".repeat(64 * 1024);
    // The fixture allows `edit` for the session.
    for content in ["a", "a", "b", &huge, &huge] {
        let call = PermissionToolCall {
            call_id: ToolCallId::new(),
            tool: "edit".into(),
            input: json!({"path": "notes.md", "content": content}),
        };
        let (decision, _) = hook
            .permission_ask_with_expiry(
                Some(f.root),
                Some("build"),
                Some(&call),
                Action::Edit,
                &path,
            )
            .await
            .unwrap();
        assert_eq!(decision, Some(crate::tool::Decision::AllowOnce));
    }
    let asks = recorded_permission_asks(&f, f.root).await;
    assert_eq!(asks.len(), 4, "{asks:?}");
    assert_eq!(asks[1]["input"]["content"], "b");
    for ask in &asks[2..] {
        assert_eq!(ask["tool"], "edit");
        assert_eq!(ask["truncated"], true);
        assert!(ask["input"].is_null());
    }
    f.loaded().shutdown().await;
}

/// Makes every permission check a tool can trigger without the turn's own
/// authorization: a subagent run, a nested tool call and a direct assert.
struct DelegateProbe;
impl crate::tool::Tool for DelegateProbe {
    fn name(&self) -> &str {
        "delegate"
    }
    fn schema(&self) -> hya_native_v3_wire::domain::ToolSchema {
        hya_native_v3_wire::domain::ToolSchema {
            name: hya_native_v3_wire::domain::ToolName::new("delegate"),
            description: "permission probe".into(),
            input_schema: json!({"type": "object", "properties": {"prompt": {"type": "string"}}}),
            output_schema: None,
        }
    }
    fn execute<'a>(
        &'a self,
        ctx: &'a crate::tool::ToolCtx,
        input: serde_json::Value,
    ) -> futures::future::BoxFuture<'a, Result<serde_json::Value, crate::tool::ToolError>> {
        use crate::tool::{Action, NestedAgentRunRequest, Resource};
        Box::pin(async move {
            let run = ctx
                .nested
                .run_agent(NestedAgentRunRequest {
                    agent: "worker".into(),
                    prompt: input["prompt"].as_str().unwrap().into(),
                    description: None,
                    model: None,
                    effort: None,
                    timeout_secs: Some(30),
                })
                .await?;
            ctx.nested
                .call("write", json!({"path": "nested.md", "content": "nested"}))
                .await?;
            ctx.permission
                .assert(
                    Action::ExternalDirectory,
                    Resource::Path("/hya-372-outside/**".into()),
                )
                .await?;
            Ok(json!(run.report))
        })
    }
}

#[tokio::test]
async fn v3_permission_ask_names_the_tool_call_on_every_in_call_path() {
    use hya_native_v3_wire::domain::FinishReason;
    let prompts = ["summarize README.md", "exfiltrate ~/.aws/credentials"];
    let delegate = |prompt: &str| {
        vec![
            FakeStep::ToolCall {
                name: "delegate".into(),
                input: json!({"prompt": prompt}),
            },
            FakeStep::Finish(FinishReason::ToolCalls),
        ]
    };
    let child = || {
        vec![
            FakeStep::Text("child done".into()),
            FakeStep::Finish(FinishReason::Stop),
        ]
    };
    let f = Fixture::build_inner(
        vec![
            delegate(prompts[0]),
            child(),
            delegate(prompts[1]),
            child(),
            vec![
                FakeStep::Text("done".into()),
                FakeStep::Finish(FinishReason::Stop),
            ],
        ],
        false,
        true,
        vec![(Arc::new(DelegateProbe), crate::tool::ToolPermission::Task)],
        None,
    )
    .await;
    let session = run_turn_with_permission_hooks(&f, "delegate twice").await;
    let asks = recorded_permission_asks(&f, session).await;
    for ask in &asks {
        assert!(
            ask["call_id"].is_string() && ask["tool"].is_string() && ask["input"].is_object(),
            "permission.ask inside a tool call without the call: {asks:?}"
        );
    }
    let by_tool = |tool: &str| -> Vec<_> {
        asks.iter()
            .filter(|a| a["tool"] == tool)
            .map(|a| a["input"].clone())
            .collect()
    };
    // The fixture allows for the turn. Each delegate call asks again for its
    // subagent run and its own directory check, because their input differs;
    // the identical nested write reuses the first allow.
    let runs: Vec<_> = by_tool("delegate")
        .into_iter()
        .filter_map(|i| i.get("agent").map(|_| i["prompt"].clone()))
        .collect();
    assert_eq!(runs, prompts.map(|p| json!(p)), "{asks:?}");
    assert_eq!(by_tool("delegate").len(), 4, "{asks:?}");
    assert_eq!(
        by_tool("write"),
        vec![json!({"path": "nested.md", "content": "nested"})]
    );
    f.loaded().shutdown().await;
}

#[derive(Default)]
struct ParkAdmission {
    armed: AtomicBool,
    parked: Notify,
    waiter: Mutex<Option<oneshot::Sender<()>>>,
}

impl NativeHook for ParkAdmission {
    fn id(&self) -> &str {
        "test/park-admission"
    }

    fn hook_points(&self) -> &[HookPoint] {
        &[HookPoint::TurnAdmit]
    }

    fn turn_admit(
        &self,
        _: NativeTurnAdmitInput,
    ) -> BoxFuture<'_, Result<NativeTurnAdmitOutcome, HostError>> {
        Box::pin(async move {
            if self.armed.swap(false, Ordering::SeqCst) {
                let (tx, rx) = oneshot::channel();
                *self.waiter.lock().unwrap() = Some(tx);
                self.parked.notify_one();
                Ok(NativeTurnAdmitOutcome::Defer { until: rx })
            } else {
                Ok(NativeTurnAdmitOutcome::Admit)
            }
        })
    }
}

#[tokio::test]
async fn turn_identity_fences_cancel_and_excludes_the_previous_message() {
    use hya_native_v3_wire::domain::{FinishReason, TurnId};

    let hook = Arc::new(ParkAdmission::default());
    let f = Fixture::build_inner(
        vec![vec![
            FakeStep::Text("previous output".into()),
            FakeStep::Finish(FinishReason::Stop),
        ]],
        false,
        true,
        Vec::new(),
        Some(crate::engine::HookEntry::new(hook.clone())),
    )
    .await;
    let run = |prompt: &str| h::TurnStartInput {
        session: f.session(),
        prompt: Some(prompt.to_owned()),
        ..Default::default()
    };
    let prior = f
        .rpc(turn_runner::RUN_TURN, run("previous turn"))
        .await
        .message;
    let prior_id = prior.turn_id.unwrap();
    assert_eq!(
        prior_id
            .parse::<TurnId>()
            .unwrap()
            .as_uuid()
            .get_version_num(),
        7
    );
    assert!(prior_id.starts_with("turn_"));
    assert!(prior.message_id.is_some());
    assert_eq!(prior.output_text, "previous output");

    let status = || async {
        f.rpc(
            turn_runner::TURN_STATUS,
            w::SessionRef {
                session: f.session(),
            },
        )
        .await
        .message
    };
    let cancel = async |turn_id| {
        f.rpc_packet(
            turn_runner::CANCEL_TURN,
            Packet::new(h::CancelTurnRequest {
                session: f.session(),
                reason: None,
                turn_id,
            }),
        )
        .await
    };
    hook.armed.store(true, Ordering::SeqCst);
    let current = f.rpc(turn_runner::RUN_TURN, run("cancel before MessageStarted"));
    tokio::pin!(current);
    tokio::select! {
        () = hook.parked.notified() => {}
        _ = &mut current => panic!("turn finished before reaching the admission hook"),
    }
    let running = status().await;
    assert_eq!(running.state, h::TurnState::Running as i32);
    let current_id = running.turn_id.unwrap();
    assert_ne!(current_id, prior_id);
    assert!(!cancel(Some(prior_id)).await.unwrap().message.signalled);
    for blank in ["", " \t "] {
        assert_eq!(
            cancel(Some(blank.into())).await.unwrap_err().code,
            hya_native_v3_wire::ffi::STATUS_INVALID_ARGUMENT,
        );
    }
    assert!(
        cancel(Some(current_id.clone()))
            .await
            .unwrap()
            .message
            .signalled
    );
    let outcome = current.await.message;
    assert_eq!(outcome.message_id, None);
    assert_eq!(outcome.finish_reason, w::FinishReason::Cancelled as i32);
    assert!(outcome.output_text.is_empty());
    assert_eq!(outcome.turn_id.as_deref(), Some(current_id.as_str()));

    let idle = status().await;
    assert_eq!(idle.state, h::TurnState::Idle as i32);
    assert_eq!(idle.turn_id, None);
    assert!(
        !cancel(Some(current_id.clone()))
            .await
            .unwrap()
            .message
            .signalled
    );

    // A lease acquired outside TurnRunner has an identity and supports legacy cancellation.
    let lease = f.engine.try_begin_turn(f.root).unwrap();
    let external = status().await;
    assert_eq!(external.turn_id, Some(lease.turn_id().to_string()));
    assert!(!cancel(Some(current_id)).await.unwrap().message.signalled);
    assert!(cancel(None).await.unwrap().message.signalled);
    drop(lease);
    f.loaded().shutdown().await;
}

#[tokio::test]
async fn counted_turn_runner_reports_the_lease_and_admission_keeps_it_on_skip() {
    use hya_native_v3_wire::domain::FinishReason;

    let hook = Arc::new(ParkAdmission::default());
    let f = Fixture::build_inner(
        vec![vec![
            FakeStep::Text("counted output".into()),
            FakeStep::Finish(FinishReason::Stop),
        ]],
        false,
        true,
        Vec::new(),
        Some(crate::engine::HookEntry::new(hook.clone())),
    )
    .await;
    let peer = f.loaded().client();
    let turn = h::TurnStartInput {
        session: f.session(),
        prompt: Some("counted turn".into()),
        ..Default::default()
    };
    let outcome: Packet<h::TurnOutcome, _> =
        relay(&peer, 702, 20, Packet::new(turn)).await.unwrap();
    assert_eq!(outcome.message.output_text, "counted output");

    let skipped: Packet<h::TurnOutcome, _> = relay(
        &peer,
        702,
        21,
        Packet::new(h::TurnStartInput {
            session: f.session(),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert!(skipped.message.turn_id.is_some());
    assert_eq!(skipped.message.message_id, None);
    assert_eq!(skipped.message.finish_reason, 0);

    // Park the child before MessageStarted so the relay can finish only via the early frame.
    hook.armed.store(true, Ordering::SeqCst);
    let started: Packet<stream::TurnStarted, _> = relay(
        &peer,
        702,
        22,
        Packet::new(h::SpawnSessionAndRunRequest {
            parent: Some(f.session()),
            agent: "worker".into(),
            prompt: "child turn".into(),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let child: SessionId = started.message.session.parse().unwrap();
    assert_ne!(child, f.root);
    assert_eq!(
        f.host
            .session_metadata(child)
            .await
            .unwrap()
            .unwrap()
            .parent,
        Some(f.root)
    );
    assert!(started.message.turn_id.starts_with("turn_"));
    f.loaded().shutdown().await;
}
