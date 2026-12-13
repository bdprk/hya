//! `/v2` catalog, provider management, auth, agent-model preferences, bundles, commands, skills, tools, modes, and saved rules.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use axum::extract::{Path as AxumPath, Query, State};
use axum::response::IntoResponse as _;
use hya_api::error::Code;
use hya_api::v2 as pb;
use hya_native_v3_wire::domain::{AgentName, FinishReason, ModelRef, SessionId};
use serde_json::{Map, Value, json};

use crate::app::config::ModelEntryOverride;
use crate::app::provider_control::{ProviderChange, ProviderKeySource};
use crate::app::{AgentModelIdentity, PersistentAgentModelControl, ProviderManager};
use crate::bundle::BundleError;
use crate::bundle_tooling::admin::{BundleManager, RegistryView};
use crate::core_kernel::CoreError;
use crate::engine::{AgentEffortSource, CatalogScope, TurnBinding, permission_mode};
use crate::provider::{
    ProviderAuthState, ProviderCatalogResult, ProviderCatalogSnapshot, ProviderCatalogSource,
    ProviderError, ReasoningEffort, valid_provider_id,
};
use crate::server::support::{
    CatalogPlace, CommandInfo, SkillInfo, command_listing as sup_commands, session_skill_listing,
    skill_listing as sup_skills,
};
use crate::server::{BundleControlError, ServerState};
use crate::store::ModelEffortPreference;
use crate::tool::SkillDiagnostic;

use super::{
    Json, QMap, V2Error, V2Res, catalog_scope, enum_i32, ep, paginate, parse_session,
    query_request, request_scope, scope_session,
};

pub(crate) fn model_ref(reference: &str) -> Option<pb::ModelRef> {
    let (provider, rest) = reference.split_once('/')?;
    let (model, variant) = rest.split_once('#').map_or((rest, ""), |(m, v)| (m, v));
    Some(pb::ModelRef {
        provider_id: provider.into(),
        model_id: model.into(),
        variant: variant.into(),
    })
}

pub(crate) async fn resolve_new_session_agent_model(
    st: &ServerState,
    scope: &CatalogScope,
    workdir: &Path,
    requested: Option<&str>,
    explicit: Option<ModelRef>,
) -> Result<(AgentName, ModelRef), V2Error> {
    let binding = st.engine.bind_scope_runtime(scope, workdir).await?;
    resolve_agent_model(st, &binding, requested, explicit)
}

pub(super) fn resolve_agent_model(
    st: &ServerState,
    binding: &TurnBinding,
    requested: Option<&str>,
    explicit: Option<ModelRef>,
) -> Result<(AgentName, ModelRef), V2Error> {
    let cand = requested
        .map(str::to_owned)
        .or_else(|| st.default_agent())
        .unwrap_or_else(|| binding.agent_catalog().default_agent_id().to_owned());
    let def = binding.resolve_agent(&cand).ok_or_else(|| {
        V2Error::from(CoreError::bundle(BundleError::UnknownAgentId {
            agent_id: cand,
        }))
    })?;
    let agent = AgentName::new(def.stable_id);
    let model = match (explicit, &st.agent_model_control) {
        (Some(m), _) => m,
        (None, None) => st.agent.model.clone(),
        (None, Some(ctrl)) => {
            let row = ctrl
                .states(binding, &st.agent.model)
                .into_iter()
                .find(|s| s.agent_id == agent.as_str())
                .ok_or_else(|| {
                    V2Error::unavailable(
                        "Agent model control returned no state for the resolved Agent",
                    )
                })?;
            let id = row.effective.unwrap_or_default();
            ModelRef::new(if id.provider_id == "hya" && id.model_id != "offline" {
                id.model_id
            } else {
                format!("{}/{}", id.provider_id, id.model_id)
            })
        }
    };
    Ok((agent, model))
}

pub(crate) async fn agent_rows(
    st: &ServerState,
    place: &CatalogPlace,
) -> Result<Vec<pb::AgentSummary>, V2Error> {
    let binding = place
        .bind(st)
        .await
        .map_err(|e| V2Error::internal(e.to_string()))?;
    let def = st.default_agent();
    let def = def.as_deref();
    let mut rows: Vec<_> = binding
        .agent_catalog()
        .all()
        .into_iter()
        .map(|a| {
            let summary = pb::AgentSummary {
                name: a.stable_id.into(),
                model: a.model_policy.model.as_deref().and_then(model_ref),
                description: a.description.unwrap_or_default().into(),
                hidden: a.private,
            };
            (
                def.is_some_and(|d| d == a.stable_id && a.selector_mode() == "primary"),
                summary,
            )
        })
        .collect();
    rows.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.name.cmp(&b.1.name)));
    Ok(rows.into_iter().map(|(_, r)| r).collect())
}

fn bundle_err(e: BundleControlError) -> V2Error {
    match e.code.as_str() {
        crate::server::BUNDLE_INVALID_REQUEST => V2Error::invalid_argument(e.message),
        crate::server::BUNDLE_NOT_FOUND => V2Error::not_found(e.message),
        crate::server::BUNDLE_CONFLICT => V2Error::new(Code::FailedPrecondition, e.message),
        _ => V2Error::internal(e.message),
    }
}
fn bundles_mgr(st: &ServerState) -> Result<&BundleManager, V2Error> {
    st.bundle_control
        .as_deref()
        .ok_or_else(|| V2Error::unavailable("bundle control is unavailable"))
}
fn change_target(dir: &str, project: bool) -> Result<Option<PathBuf>, V2Error> {
    if !project {
        return Ok(None);
    }
    if dir.is_empty() {
        return Err(V2Error::invalid_argument(
            "a project bundle change needs a directory",
        ));
    }
    Ok(Some(Path::new(dir).join(".hya/bundles")))
}

async fn refresh_scope(
    st: &ServerState,
    dir: &str,
    session: Option<SessionId>,
) -> Result<pb::RefreshBundlesResponse, V2Error> {
    let r = match session {
        Some(s) => st.engine.refresh_session_bundles(s).await?,
        None => catalog_scope(st, dir).await?.refresh_bundles(st).await?,
    };
    let (b, proj) = (&r.binding, r.binding.project_bundle_dirs());
    let bundles = b
        .bundle_catalog()
        .bundles()
        .iter()
        .map(|bnd| {
            let id = bnd.identity();
            pb::RefreshedBundle {
                id: id.id.clone(),
                version: id.version.clone(),
                prepared_digest: bnd.digest().to_string(),
                scope: if proj.contains_key(&id.id) {
                    "project"
                } else {
                    "user"
                }
                .into(),
            }
        })
        .collect();
    if r.changed || session.is_some() {
        st.notify_catalog_updated_with_generation(None, st.server_generation(), r.changed);
    }
    if let Some(s) = session {
        let info = st.engine.session_generation_info(s);
        st.notify_session_generation_changed(
            s,
            pb::SessionGenerationChanged {
                runtime_generation: info.runtime_generation,
                latest_generation: info.latest_generation,
                reload_pending: info.reload_pending,
            },
        );
    }
    let errors = r
        .errors
        .iter()
        .flat_map(|e| match e {
            CoreError::BundleRefresh(es) => es
                .iter()
                .map(|(id, m)| pb::BundleRefreshError {
                    bundle_id: id.clone(),
                    message: m.clone(),
                })
                .collect(),
            CoreError::BundleRuntime { bundle_id, source } => {
                vec![pb::BundleRefreshError {
                    bundle_id: bundle_id.clone(),
                    message: source.to_string(),
                }]
            }
            other => vec![pb::BundleRefreshError {
                bundle_id: if dir.is_empty() { "global" } else { dir }.into(),
                message: other.to_string(),
            }],
        })
        .collect();
    let scope = match b.scope() {
        CatalogScope::Global => "global",
        CatalogScope::Directory(_) => "directory",
        CatalogScope::Project { .. } => "project",
    };
    Ok(pb::RefreshBundlesResponse {
        scope: scope.into(),
        generation: b.generation().get(),
        session_idle_secs: Some(st.engine.bundle_session_idle_secs()),
        bundles,
        errors,
    })
}

pub(super) async fn bundle_verb(
    State(st): State<ServerState>,
    AxumPath(verb): AxumPath<String>,
    Json(body): Json<Value>,
) -> Result<axum::response::Response, V2Error> {
    fn parse<T: serde::de::DeserializeOwned>(v: Value) -> Result<T, V2Error> {
        serde_json::from_value(v)
            .map_err(|e| V2Error::invalid_argument(format!("invalid request body: {e}")))
    }
    // Installed bundles are shared by every profile; enable state is not.
    let mut shared_change = false;
    let (bundle_id, dir) = match verb.as_str() {
        "refresh" => {
            let req: pb::RefreshBundlesRequest = parse(body)?;
            let s = scope_session(&st, req.session.as_deref().unwrap_or_default()).await?;
            return Ok(Json(refresh_scope(&st, &req.directory, s).await?).into_response());
        }
        "install" => {
            let req: pb::InstallBundleRequest = parse(body)?;
            catalog_scope(&st, &req.directory).await?;
            let path = PathBuf::from(&req.path);
            if !path.is_absolute() {
                return Err(V2Error::invalid_argument(format!(
                    "path must be absolute: `{}`",
                    req.path
                )));
            }
            let target = change_target(&req.directory, req.project)?;
            let id = bundles_mgr(&st)?
                .install(&path, target.as_deref(), req.overwrite)
                .await
                .map_err(bundle_err)?;
            shared_change = target.is_none();
            (id, req.directory)
        }
        "uninstall" => {
            let req: pb::UninstallBundleRequest = parse(body)?;
            catalog_scope(&st, &req.directory).await?;
            let target = change_target(&req.directory, req.project)?;
            bundles_mgr(&st)?
                .uninstall(&req.bundle_id, target.as_deref())
                .await
                .map_err(bundle_err)?;
            shared_change = target.is_none();
            (req.bundle_id, req.directory)
        }
        "install-from-registry" => {
            let req: pb::InstallRegistryBundleRequest = parse(body)?;
            catalog_scope(&st, &req.directory).await?;
            let registry = Some(req.registry.trim()).filter(|r| !r.is_empty());
            let id = bundles_mgr(&st)?
                .install_from_registry(&req.bundle, registry, req.overwrite)
                .await
                .map_err(bundle_err)?;
            shared_change = true;
            (id, req.directory)
        }
        "update" => {
            let req: pb::UpdateBundlesRequest = parse(body)?;
            catalog_scope(&st, &req.directory).await?;
            let registry = Some(req.registry.trim()).filter(|r| !r.is_empty());
            let mgr = bundles_mgr(&st)?;
            let bundle_ids = mgr
                .update_from_registry(&req.bundles, registry)
                .await
                .map_err(bundle_err)?;
            // One refresh for the whole batch: sessions move to a single new
            // bundle generation.
            mgr.refresh_other_profiles();
            st.engine.invalidate_catalog_inputs();
            let refresh = refresh_scope(&st, &req.directory, None).await?;
            return Ok(Json(pb::BundlesUpdate {
                bundle_ids,
                refresh: Some(refresh),
            })
            .into_response());
        }
        "set-enabled" => {
            let req: pb::SetBundleEnabledRequest = parse(body)?;
            catalog_scope(&st, &req.directory).await?;
            bundles_mgr(&st)?
                .set_enabled(&req.bundle_id, req.enabled)
                .await
                .map_err(bundle_err)?;
            (req.bundle_id, req.directory)
        }
        other => return Err(V2Error::not_found(format!("no bundle method `{other}`"))),
    };
    if shared_change {
        bundles_mgr(&st)?.refresh_other_profiles();
    }
    st.engine.invalidate_catalog_inputs();
    let refresh = refresh_scope(&st, &dir, None).await?;
    Ok(Json(pb::BundleChange {
        bundle_id,
        refresh: Some(refresh),
    })
    .into_response())
}

fn registry_info(r: RegistryView) -> pb::BundleRegistryInfo {
    pb::BundleRegistryInfo {
        name: r.name,
        url: r.url,
        official: r.official,
    }
}

ep!(get list_bundle_registries(st) -> pb::ListBundleRegistriesResponse {
    let registries = bundles_mgr(&st)?.registries().await.map_err(bundle_err)?;
    pb::ListBundleRegistriesResponse {
        registries: registries.into_iter().map(registry_info).collect(),
    }
});

ep!(path_json add_bundle_registry(st, name, req: pb::AddBundleRegistryRequest) -> pb::BundleRegistryInfo {
    if !req.name.is_empty() && req.name != name {
        return Err(V2Error::invalid_argument(format!(
            "body name `{}` does not match path name `{name}`",
            req.name
        )));
    }
    registry_info(bundles_mgr(&st)?.add_registry(name, req.url).await.map_err(bundle_err)?)
});

ep!(path remove_bundle_registry(st, name) -> pb::RemoveBundleRegistryResponse {
    let left = bundles_mgr(&st)?.remove_registry(name).await.map_err(bundle_err)?;
    pb::RemoveBundleRegistryResponse {
        registries: left.into_iter().map(registry_info).collect(),
    }
});

ep!(get_q search_registry_bundles(st, req: pb::SearchRegistryBundlesRequest) -> pb::SearchRegistryBundlesResponse {
    let registry = Some(req.registry.trim()).filter(|r| !r.is_empty());
    let found = bundles_mgr(&st)?
        .search_registries(&req.query, registry)
        .await
        .map_err(bundle_err)?;
    pb::SearchRegistryBundlesResponse {
        bundles: found
            .offers
            .into_iter()
            .map(|o| pb::RegistryBundle {
                id: o.entry.id,
                summary: o.entry.summary,
                latest_version: o.entry.latest_version,
                runtime_kind: o.entry.runtime_kind,
                trust_tier: o.entry.trust_tier,
                capabilities: o.entry.capabilities,
                tags: o.entry.tags,
                supported_targets: o.entry.supported_targets,
                registry: o.registry,
                installed_version: o.installed_version.unwrap_or_default(),
            })
            .collect(),
        errors: found
            .errors
            .into_iter()
            .map(|(registry, message)| pb::BundleRegistryError { registry, message })
            .collect(),
    }
});

pub(crate) async fn bundle_summaries(
    st: &ServerState,
    dir: Option<&Path>,
) -> Result<Vec<pb::BundleSummary>, V2Error> {
    let inv = dir.map(|d| d.join(".hya/bundles"));
    Ok(bundles_mgr(st)?
        .list(inv.as_deref())
        .await
        .map_err(bundle_err)?
        .into_iter()
        .map(|l| pb::BundleSummary {
            id: l.id,
            version: l.version,
            publisher: l.publisher,
            scope: l.scope,
            kind: l.kind,
            state: l.state,
            enabled: l.enabled,
            removable: l.removable,
            description: l.description,
            prepared_digest: l.prepared_digest,
            error: l.error,
            components: Some(pb::BundleComponents {
                agents: l.components.agents,
                skills: l.components.skills,
                tools: l.components.tools,
                mcp_servers: l.components.mcp_servers,
                permission_modes: l.components.permission_modes,
                apis: l.components.apis,
                hooks: l.components.hooks,
                tui: l.components.tui,
                tui_permissions: l.components.tui_permissions,
            }),
        })
        .collect())
}

pub(crate) fn validate_known_digests(digests: &[String]) -> Result<BTreeSet<String>, V2Error> {
    if digests.len() > 64
        || digests
            .iter()
            .any(|d| d.len() != 64 || !d.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(V2Error::invalid_argument(
            "known must contain at most 64 64-character hexadecimal digests",
        ));
    }
    Ok(digests.iter().map(|d| d.to_ascii_lowercase()).collect())
}

pub(crate) async fn tui_extension_rows(
    st: &ServerState,
    place: &CatalogPlace,
    known: &BTreeSet<String>,
) -> Result<Vec<pb::TuiExtensionDescriptor>, V2Error> {
    let b = place.bind(st).await?;
    Ok(b.bundle_catalog()
        .bundles()
        .iter()
        .filter_map(|bnd| {
            let (tui, id, digest) = (bnd.tui()?, bnd.identity(), bnd.digest().to_string());
            let cached = known.contains(&digest);
            let files = if cached { Vec::new() } else { tui_files(bnd) };
            Some(pb::TuiExtensionDescriptor {
                bundle_id: id.id.clone(),
                bundle_version: id.version.clone(),
                prepared_digest: digest,
                api_version: tui.api_version,
                entry: tui.entry.clone(),
                sdk: tui.sdk.clone(),
                permissions: tui.permissions.clone(),
                files,
                first_party: b.bundle_catalog().is_official(&id.id),
                cached,
            })
        })
        .collect())
}

fn tui_files(b: &crate::bundle::Bundle) -> Vec<pb::TuiExtensionFile> {
    // The TUI gets UTF-8 sources only. The catalog strips the native library's
    // payload, so that binary is found by its `library` stable id, not `binary_base64`.
    let lib = format!("bundle:{}/library/", b.identity().id);
    let mut files: Vec<_> = b
        .extensions()
        .iter()
        .filter(|r| r.binary_base64.is_none() && !r.stable_id.starts_with(&lib))
        .map(|r| pb::TuiExtensionFile {
            path: r.source_path.clone(),
            sha256: r.digest.clone(),
            content: r.content.clone(),
        })
        .collect();
    files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    files
}

async fn reload_catalog(st: &ServerState) {
    if let Some(c) = &st.provider_control
        && matches!(c.reload_catalog().await, Ok(true))
    {
        st.notify_catalog_updated();
    }
}
fn auth_status(a: ProviderAuthState) -> i32 {
    use {ProviderAuthState as A, pb::AuthStatus as P};
    enum_i32!(a; A::Credentialed => P::Credentialed, A::Unauthenticated => P::Unauthenticated, A::AuthRequired => P::AuthRequired, A::AuthRejected => P::AuthRejected, A::NotApplicable => P::NotApplicable)
}

pub(crate) fn model_rows(snap: &ProviderCatalogSnapshot) -> Vec<pb::ModelSummary> {
    let auths: BTreeMap<_, _> = snap
        .providers()
        .iter()
        .map(|p| (p.provider_id.as_str(), auth_status(p.auth)))
        .collect();
    snap.models()
        .iter()
        .map(|r| pb::ModelSummary {
            id: format!("{}/{}", r.provider_id, r.model_id),
            provider_id: r.provider_id.clone(),
            model_id: r.model_id.clone(),
            display_name: r.display_name.clone().unwrap_or_default(),
            reasoning: r.reasoning,
            auth: auths
                .get(r.provider_id.as_str())
                .copied()
                .unwrap_or(pb::AuthStatus::NotApplicable as i32),
            context_limit: u64::from(r.capabilities.max_context),
            output_limit: u64::from(r.capabilities.max_output),
            source: r.source.as_str().into(),
            image_input: r.capabilities.image_input,
            reasoning_variants: r.reasoning_variants.clone(),
            reasoning_default: r.reasoning_default.map(|e| e.as_str().into()),
        })
        .collect()
}
pub(crate) fn provider_protocols(st: &ServerState) -> Vec<pb::ProviderProtocol> {
    st.provider_control
        .as_ref()
        .map(|c| c.list_protocols())
        .unwrap_or_default()
}

pub(crate) fn provider_rows(
    st: &ServerState,
    snap: &ProviderCatalogSnapshot,
) -> Vec<pb::ProviderSummary> {
    use {ProviderAuthState as A, ProviderCatalogResult as R};
    let settings: BTreeMap<_, _> = st
        .provider_control
        .as_ref()
        .and_then(|c| c.list_settings().ok())
        .unwrap_or_default()
        .into_iter()
        .map(|s| (s.id.clone(), s))
        .collect();
    let ks_auth = |ks| {
        (if ks == ProviderKeySource::None {
            pb::AuthStatus::Unauthenticated
        } else {
            pb::AuthStatus::Credentialed
        }) as i32
    };
    let mk = |id: &str, auth, result: &str, kind, base_url, proxy, ks: ProviderKeySource| {
        pb::ProviderSummary {
            id: id.into(),
            name: id.into(),
            auth,
            result: result.into(),
            kind,
            base_url,
            proxy,
            key_source: ks.as_str().into(),
            ..Default::default()
        }
    };
    let mut rows = BTreeMap::new();
    for p in snap.providers() {
        let cfg = settings.get(&p.provider_id);
        let auth = match (p.auth, cfg.map(|c| c.key_source)) {
            (A::AuthRejected | A::AuthRequired | A::NotApplicable, _) | (_, None) => {
                auth_status(p.auth)
            }
            (_, Some(ks)) => ks_auth(ks),
        };
        let res = match p.result {
            R::Models => "models",
            R::Empty => "empty",
            R::Invalid => "invalid",
            _ => "unavailable",
        };
        let kind = cfg.map_or_else(
            || {
                if p.source == ProviderCatalogSource::Offline {
                    String::new()
                } else {
                    p.kind.clone()
                }
            },
            |c| c.kind.clone(),
        );
        let (base_url, proxy, ks) = cfg.map_or_else(
            || (String::new(), String::new(), ProviderKeySource::None),
            |c| (c.base_url.clone(), c.proxy.clone(), c.key_source),
        );
        rows.insert(
            p.provider_id.clone(),
            mk(&p.provider_id, auth, res, kind, base_url, proxy, ks),
        );
    }
    for (id, c) in &settings {
        rows.entry(id.clone()).or_insert_with(|| {
            mk(
                id,
                ks_auth(c.key_source),
                "unavailable",
                c.kind.clone(),
                c.base_url.clone(),
                c.proxy.clone(),
                c.key_source,
            )
        });
    }
    for m in snap.models() {
        if let Some(r) = rows.get_mut(&m.provider_id) {
            r.model_count = r.model_count.saturating_add(1);
        }
    }
    rows.into_values().collect()
}

pub(super) fn provider_info(st: &ServerState, pid: &str) -> Option<pb::ProviderInfo> {
    let snap = st.engine.provider_catalog_snapshot();
    let summary = provider_rows(st, &snap).into_iter().find(|r| r.id == pid)?;
    let models = model_rows(&snap)
        .into_iter()
        .filter(|m| m.provider_id == pid)
        .collect();
    let supports_oauth = snap
        .providers()
        .iter()
        .any(|p| p.provider_id == pid && p.supports_oauth);
    Some(pb::ProviderInfo {
        summary: Some(summary),
        models,
        supports_api_key: true,
        supports_oauth,
    })
}
fn p_ctrl(st: &ServerState) -> Result<&ProviderManager, V2Error> {
    st.provider_control
        .as_deref()
        .ok_or_else(|| V2Error::unavailable("provider control is unavailable"))
}
fn check_pid(pid: &str) -> Result<(), V2Error> {
    valid_provider_id(pid).then_some(()).ok_or_else(|| {
        V2Error::invalid_argument("invalid provider id: use 1-64 ASCII letters, digits, '-' or '_'")
    })
}
fn check_mid(mid: &str) -> Result<String, V2Error> {
    let m = mid.trim();
    if m.is_empty() || m.len() > 256 || m.chars().any(char::is_control) {
        return Err(V2Error::invalid_argument(
            "invalid model id: 1-256 characters without control characters",
        ));
    }
    Ok(m.to_owned())
}
fn p_update(st: &ServerState, pid: &str, ch: ProviderChange) -> pb::ProviderUpdate {
    st.notify_catalog_updated();
    pb::ProviderUpdate {
        provider: provider_info(st, pid),
        discovery: ch.discovery,
    }
}

ep!(path_q get_provider(st, pid, "provider_id" => req: pb::GetProviderRequest) -> pb::ProviderInfo {
    provider_info(&st, &req.provider_id).ok_or_else(|| V2Error::not_found(format!("provider not found: {}", req.provider_id)))?
});
ep!(path_json upsert_provider(st, pid, req: pb::UpsertProviderRequest) -> pb::ProviderUpdate {
    check_pid(&pid)?;
    if pid == "hya" { return Err(V2Error::invalid_argument("provider id `hya` is reserved for the offline provider")); }
    let key = req.api_key.as_deref().map(str::trim).filter(|k| !k.is_empty());
    let proxy = req.proxy.as_deref().map(str::trim);
    p_update(&st, &pid, p_ctrl(&st)?.upsert_provider(&pid, req.kind.trim(), req.base_url.trim(), key, proxy).await?)
});
pub(super) async fn refresh_provider(
    State(st): State<ServerState>,
    AxumPath(pid): AxumPath<String>,
    _: Option<Json<pb::RefreshProviderRequest>>,
) -> V2Res<pb::ProviderUpdate> {
    check_pid(&pid)?;
    Ok(Json(p_update(
        &st,
        &pid,
        p_ctrl(&st)?.refresh_provider(&pid).await?,
    )))
}
pub(super) async fn set_provider_model(
    State(st): State<ServerState>,
    AxumPath(pid): AxumPath<String>,
    Json(req): Json<pb::SetProviderModelRequest>,
) -> V2Res<pb::ProviderUpdate> {
    check_pid(&pid)?;
    let (mid, display_name) = (
        check_mid(&req.model_id)?,
        req.display_name.map(|n| n.trim().to_owned()),
    );
    if display_name
        .as_deref()
        .is_some_and(|n| n.len() > 256 || n.chars().any(char::is_control))
    {
        return Err(V2Error::invalid_argument(
            "invalid display name: at most 256 characters without control characters",
        ));
    }
    if let (Some(c), Some(o)) = (req.context_limit, req.output_limit)
        && c > 0
        && o > c
    {
        return Err(V2Error::invalid_argument(format!(
            "outputLimit {o} exceeds contextLimit {c}"
        )));
    }
    let ov = ModelEntryOverride {
        display_name,
        context_limit: req.context_limit,
        output_limit: req.output_limit,
        reasoning: req.reasoning,
    };
    Ok(Json(p_update(
        &st,
        &pid,
        p_ctrl(&st)?.set_model(&pid, &mid, &ov).await?,
    )))
}
ep!(path_q remove_provider_model(st, pid, "provider_id" => req: pb::RemoveProviderModelRequest) -> pb::ProviderUpdate {
    check_pid(&req.provider_id)?;
    let mid = check_mid(&req.model_id)?;
    p_update(&st, &pid, p_ctrl(&st)?.remove_model(&pid, &mid).await?)
});
pub(super) async fn test_provider_model(
    State(st): State<ServerState>,
    AxumPath(pid): AxumPath<String>,
    Json(req): Json<pb::TestProviderModelRequest>,
) -> V2Res<pb::TestProviderModelResponse> {
    check_pid(&pid)?;
    let mid = check_mid(&req.model_id)?;
    let snap = st.engine.provider_catalog_snapshot();
    if !snap
        .models()
        .iter()
        .any(|r| r.provider_id == pid && r.model_id == mid)
    {
        return Err(V2Error::not_found(format!("model not found: {pid}/{mid}")));
    }
    let out_toks = snap
        .providers()
        .iter()
        .find(|p| p.provider_id == pid)
        .map_or(1, |p| p.min_output_tokens);
    let started = Instant::now();
    let res = tokio::time::timeout(
        Duration::from_secs(60),
        st.engine
            .probe_model(&ModelRef::new(format!("{pid}/{mid}")), out_toks),
    )
    .await;
    let latency_ms = u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX);
    let cut = |s: String| {
        s.char_indices()
            .nth(512)
            .map_or(s.clone(), |(e, _)| s[..e].to_owned())
    };
    let resp = match res {
        Ok(Ok(r)) => {
            let fin = r.finish.map_or("", |f| match f {
                FinishReason::Stop => "stop",
                FinishReason::ToolCalls => "tool_calls",
                FinishReason::Length => "length",
                FinishReason::Cancelled => "cancelled",
                FinishReason::Error => "error",
                FinishReason::Refusal => "refusal",
            });
            pb::TestProviderModelResponse {
                ok: true,
                text: cut(r.text),
                latency_ms,
                finish_reason: fin.into(),
                ..Default::default()
            }
        }
        Ok(Err(e)) => {
            let error_code = match &e {
                ProviderError::HttpStatus { status, .. } => format!("http_{status}"),
                ProviderError::Transport(_) => "transport".into(),
                ProviderError::UnknownModel(_) => "unknown_model".into(),
                ProviderError::Incompatible(_) => "incompatible".into(),
                ProviderError::Encode(_) => "encode".into(),
                ProviderError::Decode(_) | ProviderError::Json(_) => "decode".into(),
                ProviderError::AuthExpired { .. } => "auth_expired".into(),
                _ => "provider_error".into(),
            };
            pb::TestProviderModelResponse {
                latency_ms,
                error_message: cut(e.to_string()),
                error_code,
                ..Default::default()
            }
        }
        Err(_) => pb::TestProviderModelResponse {
            latency_ms,
            error_code: "timeout".into(),
            error_message: "no complete reply within 60 seconds".into(),
            ..Default::default()
        },
    };
    Ok(Json(resp))
}

pub(crate) async fn command_listing(
    st: &ServerState,
    place: &CatalogPlace,
    s: Option<SessionId>,
) -> Result<(Vec<pb::CommandSummary>, Vec<pb::CatalogDiagnostic>), V2Error> {
    let (cmds, diags) = sup_commands(st, place, s).await?;
    let cmds = cmds
        .into_iter()
        .map(|r: CommandInfo| pb::CommandSummary {
            name: r.name,
            description: r.description.unwrap_or_default(),
            argument_hint: r.argument_hint.unwrap_or_default(),
            hints: r.hints,
            source: r.source.into(),
            template: r.template,
            agent: r.agent.unwrap_or_default(),
            model: r.model.unwrap_or_default(),
            subtask: r.subtask,
            scope: r.scope.into(),
        })
        .collect();
    let diags = diags
        .into_iter()
        .map(|d| pb::CatalogDiagnostic {
            path: d.path.to_string_lossy().into_owned(),
            kind: d.kind.into(),
            message: d.message,
        })
        .collect();
    Ok((cmds, diags))
}
fn map_skills(
    skills: Vec<SkillInfo>,
    diags: Vec<SkillDiagnostic>,
) -> (Vec<pb::SkillSummary>, Vec<pb::CatalogDiagnostic>) {
    let skills = skills
        .into_iter()
        .map(|r| pb::SkillSummary {
            name: r.name,
            description: r.description,
            source: r.source.into(),
            content: r.content,
            location: r.location,
            disable_model_invocation: r.disable_model_invocation,
            bundle_id: r.bundle_id.unwrap_or_default(),
        })
        .collect();
    let diags = diags
        .into_iter()
        .map(|d| pb::CatalogDiagnostic {
            path: d.path.to_string_lossy().into_owned(),
            kind: d.kind.as_str().into(),
            message: d.message,
        })
        .collect();
    (skills, diags)
}
pub(crate) fn skill_listing(
    st: &ServerState,
    place: &CatalogPlace,
) -> (Vec<pb::SkillSummary>, Vec<pb::CatalogDiagnostic>) {
    let (s, d) = sup_skills(st, place);
    map_skills(s, d)
}
pub(crate) fn tool_rows(st: &ServerState) -> Vec<pb::ToolSummary> {
    st.engine
        .tool_schemas()
        .into_iter()
        .map(|s| pb::ToolSummary {
            name: s.name.to_string(),
            description: s.description.clone(),
            kind: "builtin".into(),
            hidden: false,
        })
        .collect()
}
pub(crate) async fn permission_mode_rows(
    st: &ServerState,
    place: &CatalogPlace,
    s: Option<SessionId>,
) -> Result<Vec<pb::PermissionModeSummary>, V2Error> {
    let modes = match s {
        Some(sid) => st.engine.session_permission_modes(sid).await?,
        None if matches!(place.scope(), CatalogScope::Global) => st.engine.permission_modes().await,
        None => {
            let mut m = permission_mode::builtin_permission_modes();
            m.extend(place.bind(st).await?.published_permission_modes());
            m
        }
    };
    Ok(modes.into_iter().map(permission_mode_summary).collect())
}

pub(super) fn permission_mode_summary(
    m: permission_mode::PublishedPermissionMode,
) -> pb::PermissionModeSummary {
    pb::PermissionModeSummary {
        id: m.id,
        title: m.title,
        description: m.description,
        source: m.source,
    }
}
pub(crate) async fn saved_rule_rows(st: &ServerState) -> Result<Vec<pb::SavedRule>, V2Error> {
    let mut rules = Vec::new();
    if let Some(ctrl) = &st.permissions_control {
        for r in ctrl.list_rules().map_err(V2Error::internal)? {
            let (tool, pat) = r
                .rule
                .trim()
                .strip_suffix(')')
                .and_then(|s| s.split_once('('))
                .unwrap_or((r.rule.trim(), ""));
            let bucket = match r.permission {
                pb::RulePermission::Allow => "allow",
                pb::RulePermission::Ask => "ask",
                pb::RulePermission::Deny => "deny",
                _ => "",
            };
            rules.push(pb::SavedRule {
                id: r.id,
                permission: r.permission as i32,
                tool: tool.trim().into(),
                pattern: pat.trim().into(),
                project_id: if r.project_path.is_none() {
                    "global"
                } else {
                    ""
                }
                .into(),
                rule: Some(r.rule),
                bucket: Some(bucket.into()),
                project_path: r.project_path.map(|p| p.to_string_lossy().into_owned()),
                time_created: None,
            });
        }
    }
    for r in st.permission_requests.list_saved(None).await? {
        if st.permissions_control.is_some() && !crate::server::pending::is_group_rule(&r) {
            continue;
        }
        let (exact, grp) = (r.resource != "*", r.id.starts_with("psv_selector_"));
        let (tool, pattern) = match r.action.as_str() {
            "tool" | "mcp" if exact => (r.resource, String::new()),
            "bash_simple" | "bash_exact" if grp => ("bash".into(), r.resource),
            "webfetch_origin" if grp => ("webfetch".into(), r.resource),
            "websearch_exact" if grp => ("websearch".into(), r.resource),
            _ => (r.action, r.resource),
        };
        rules.push(pb::SavedRule {
            id: r.id,
            permission: pb::RulePermission::Allow as i32,
            tool,
            pattern,
            time_created: r.time_created_ms.and_then(super::convert::timestamp),
            project_id: r.project_id,
            ..Default::default()
        });
    }
    rules.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    Ok(rules)
}

ep!(get_q list_agents(st, req: pb::ListAgentsRequest) -> pb::ListAgentsResponse {
    let place = match scope_session(&st, &req.session).await? {
        Some(sid) => CatalogPlace::for_session(&st, sid).await?,
        None => catalog_scope(&st, &req.directory).await?,
    };
    let (agents, page) = paginate(agent_rows(&st, &place).await?, &req.page)?;
    pb::ListAgentsResponse { agents, page: Some(page) }
});
ep!(get_q list_bundles(st, req: pb::ListBundlesRequest) -> pb::ListBundlesResponse {
    if let Some(sid) = scope_session(&st, &req.session).await? {
        let binding = st.engine.acquire_session_catalog(sid).await?;
        let catalog = binding.bundle_catalog();
        let proj = binding.project_bundle_dirs();
        let bundles = catalog
            .bundles()
            .iter()
            .map(|b| {
                let id = b.identity();
                pb::BundleSummary {
                    id: id.id.clone(),
                    version: id.version.clone(),
                    scope: if proj.contains_key(&id.id) {
                        "project".into()
                    } else if catalog.is_official(&id.id) {
                        "builtin".into()
                    } else {
                        "user".into()
                    },
                    state: "active".into(),
                    enabled: true,
                    prepared_digest: b.digest().to_string(),
                    ..Default::default()
                }
            })
            .collect();
        return Ok(Json(pb::ListBundlesResponse { bundles }));
    }
    pb::ListBundlesResponse { bundles: bundle_summaries(&st, request_scope(&req.directory)?.as_deref()).await? }
});
ep!(get_q list_models(st, req: pb::ListModelsRequest) -> pb::ListModelsResponse {
    reload_catalog(&st).await;
    let mut rows = model_rows(&st.engine.provider_catalog_snapshot());
    if !req.provider_id.is_empty() { rows.retain(|m| m.provider_id == req.provider_id); }
    let (models, page) = paginate(rows, &req.page)?;
    pb::ListModelsResponse { models, page: Some(page) }
});
ep!(get_q list_providers(st, req: pb::ListProvidersRequest) -> pb::ListProvidersResponse {
    reload_catalog(&st).await;
    let (providers, page) = paginate(provider_rows(&st, &st.engine.provider_catalog_snapshot()), &req.page)?;
    pb::ListProvidersResponse { providers, page: Some(page), protocols: provider_protocols(&st) }
});
ep!(get_q list_commands(st, req: pb::ListCommandsRequest) -> pb::ListCommandsResponse {
    let s = scope_session(&st, &req.session).await?;
    let place = match s {
        Some(s) => CatalogPlace::for_session(&st, s).await?,
        None => catalog_scope(&st, &req.directory).await?.with_trust(&st).await?,
    };
    let (cmds, diagnostics) = command_listing(&st, &place, s).await?;
    let (commands, page) = paginate(cmds, &req.page)?;
    pb::ListCommandsResponse { commands, page: Some(page), diagnostics }
});
ep!(get_q list_skills(st, req: pb::ListSkillsRequest) -> pb::ListSkillsResponse {
    let (s, d) = match scope_session(&st, &req.session).await? {
        Some(sid) => session_skill_listing(&st, sid, &CatalogPlace::for_session(&st, sid).await?).await,
        None => sup_skills(&st, &catalog_scope(&st, &req.directory).await?.with_trust(&st).await?),
    };
    let (skills, diagnostics) = map_skills(s, d);
    let (skills, page) = paginate(skills, &req.page)?;
    pb::ListSkillsResponse { skills, page: Some(page), diagnostics }
});
ep!(get_q list_tools(st, req: pb::ListToolsRequest) -> pb::ListToolsResponse {
    let rows = if let Some(sid) = scope_session(&st, &req.session).await? {
        st.engine
            .acquire_session_catalog(sid)
            .await?
            .tool_schemas()
            .into_iter()
            .map(|s| pb::ToolSummary {
                name: s.name.to_string(),
                description: s.description.clone(),
                kind: "builtin".into(),
                hidden: false,
            })
            .collect()
    } else {
        tool_rows(&st)
    };
    let (tools, page) = paginate(rows, &req.page)?;
    pb::ListToolsResponse { tools, page: Some(page) }
});
ep!(get_q list_permission_modes(st, req: pb::ListPermissionModesRequest) -> pb::ListPermissionModesResponse {
    let modes = permission_mode_rows(&st, &catalog_scope(&st, &req.directory).await?, scope_session(&st, &req.session).await?).await?;
    pb::ListPermissionModesResponse { modes }
});
ep!(get_q list_saved_rules(st, req: pb::ListSavedRulesRequest) -> pb::ListSavedRulesResponse {
    let (rules, page) = paginate(saved_rule_rows(&st).await?, &req.page)?;
    pb::ListSavedRulesResponse { rules, page: Some(page) }
});
ep!(get_q list_agent_models(st, req: pb::ListAgentModelsRequest) -> pb::ListAgentModelsResponse {
    let (ctrl, b) = (am_ctrl(&st)?, model_binding(&st, &req.directory, &req.session).await?);
    let mut agents = Vec::new();
    for r in ctrl.states(&b, &st.agent.model) { agents.push(with_agent_effort(&st, &b, r).await?); }
    pb::ListAgentModelsResponse { agents }
});

pub(super) async fn list_tui_extensions(
    State(st): State<ServerState>,
    Query(mut q): Query<QMap>,
) -> V2Res<pb::ListTuiExtensionsResponse> {
    let known = match q.remove("known") {
        Some(v) => validate_known_digests(&v.split(',').map(str::to_owned).collect::<Vec<_>>())?,
        None => BTreeSet::new(),
    };
    let req: pb::ListTuiExtensionsRequest = query_request(&[], &q)?;
    let (place, generation) = match scope_session(&st, &req.session).await? {
        Some(sid) => (
            CatalogPlace::for_session(&st, sid).await?,
            st.engine
                .pinned_generation(sid)
                .map_or_else(|| st.server_generation(), |g| g.id()),
        ),
        None => (
            catalog_scope(&st, &req.directory).await?,
            st.server_generation(),
        ),
    };
    Ok(Json(pb::ListTuiExtensionsResponse {
        extensions: tui_extension_rows(&st, &place, &known).await?,
        generation,
    }))
}
pub(super) async fn list_runtime_schemas(State(st): State<ServerState>) -> Json<Value> {
    let (reg, eff) = (
        st.engine.runtime_registry(),
        st.engine.runtime_registry().effective_schemes(),
    );
    let schemas: Vec<_> = eff
        .schemes
        .iter()
        .map(|(s, b)| {
            let chain: Vec<_> = reg.scheme_chain(s).into_iter().map(|(o, t)| json!({"owner": o, "canonicalTool": t})).collect();
            json!({ "scheme": s, "owner": b.owner(), "canonicalTool": b.canonical_tool(), "writable": b.writable(), "chain": chain })
        })
        .collect();
    Json(json!({"generation": eff.generation.get(), "schemas": schemas}))
}
ep!(path delete_saved_rule(st, rule) -> pb::DeleteSavedRuleResponse {
    if let Some(c) = &st.permissions_control && c.delete_rule(&rule).await.map_err(V2Error::internal)? {
        st.notify_catalog_updated();
    }
    st.permission_requests.remove_saved(&rule, st.engine.permission_plane()).await?;
    pb::DeleteSavedRuleResponse {}
});
ep!(get list_provider_auth(st) -> pb::ListProviderAuthResponse {
    pb::ListProviderAuthResponse { provider_ids: p_ctrl(&st)?.list_saved_keys()? }
});
pub(super) async fn set_provider_auth(
    State(st): State<ServerState>,
    AxumPath(pid): AxumPath<String>,
    Json(req): Json<pb::SetProviderAuthRequest>,
) -> V2Res<pb::SetProviderAuthResponse> {
    check_pid(&pid)?;
    let tok = match &req.secret {
        Some(pb::set_provider_auth_request::Secret::ApiKey(k)) => k.trim(),
        Some(pb::set_provider_auth_request::Secret::Oauth(o)) => o.access_token.trim(),
        None => return Err(V2Error::invalid_argument("missing credential payload")),
    };
    if tok.is_empty() {
        return Err(V2Error::invalid_argument("credential payload is empty"));
    }
    if tok.chars().any(char::is_control) {
        return Err(V2Error::invalid_argument(
            "credential payload contains control characters",
        ));
    }
    let ch = p_ctrl(&st)?.set_key(&pid, tok).await?;
    st.notify_catalog_updated();
    Ok(Json(pb::SetProviderAuthResponse {
        status: pb::AuthStatus::Credentialed as i32,
        provider: ch.configured.then(|| provider_info(&st, &pid)).flatten(),
        discovery: ch.discovery,
    }))
}
ep!(path remove_provider(st, pid) -> pb::RemoveProviderResponse {
    check_pid(&pid)?;
    let (removed, references) = p_ctrl(&st)?.remove_provider(&pid).await?;
    st.notify_catalog_updated();
    pb::RemoveProviderResponse { removed, references }
});
ep!(path remove_provider_auth(st, pid) -> pb::RemoveProviderAuthResponse {
    check_pid(&pid)?;
    let ch = p_ctrl(&st)?.remove_key(&pid).await?;
    st.notify_catalog_updated();
    pb::RemoveProviderAuthResponse { provider: ch.configured.then(|| provider_info(&st, &pid)).flatten() }
});

fn am_ctrl(st: &ServerState) -> Result<&PersistentAgentModelControl, V2Error> {
    st.agent_model_control
        .as_deref()
        .ok_or_else(|| V2Error::unavailable("agent model control is unavailable"))
}
async fn model_binding(st: &ServerState, dir: &str, session: &str) -> Result<TurnBinding, V2Error> {
    if session.trim().is_empty() {
        return Ok(catalog_scope(st, dir).await?.bind(st).await?);
    }
    let s = parse_session(session)?;
    st.require_session(s).await?;
    Ok(st
        .engine
        .bind_session_runtime(s, &super::core::session_workdir(st, s).await?)
        .await?)
}
async fn with_agent_effort(
    st: &ServerState,
    b: &TurnBinding,
    mut row: pb::AgentModelState,
) -> Result<pb::AgentModelState, V2Error> {
    let authored = b.agent_catalog().resolve(&row.agent_id).and_then(|d| {
        d.model_policy
            .reasoning
            .as_deref()
            .and_then(ReasoningEffort::parse)
    });
    if let Some((e, src)) = st
        .engine
        .agent_effort(&row.agent_id, authored, Some(b))
        .await?
    {
        use {AgentEffortSource as S, pb::AgentEffortSource as P};
        (row.effort, row.effort_source) = (
            e.as_str().into(),
            enum_i32!(src; S::Preference => P::Preference, S::Configured => P::Configured, S::Authored => P::Authored),
        );
    }
    Ok(row)
}
async fn parse_am_body(
    st: &ServerState,
    body: Option<&Map<String, Value>>,
    field: &str,
) -> Result<(TurnBinding, Option<AgentModelIdentity>), V2Error> {
    let text = |k: &str| match body.and_then(|v| v.get(k)) {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(V2Error::invalid_argument(format!(
            "invalid request body: `{k}` must be a string"
        ))),
    };
    let (dir, sess) = (text("directory")?, text("session")?);
    let sel = match body.and_then(|v| v.get(field)) {
        None | Some(Value::Null) => None,
        Some(v) => {
            let s: pb::AgentModelSelection = serde_json::from_value(v.clone())
                .map_err(|e| V2Error::invalid_argument(format!("invalid {field}: {e}")))?;
            if s.provider_id.trim().is_empty() || s.model_id.trim().is_empty() {
                return Err(V2Error::invalid_argument(
                    "agent model providerId and modelId must not be empty",
                ));
            }
            if s.provider_id.chars().count() > 1024 || s.model_id.chars().count() > 4096 {
                return Err(V2Error::invalid_argument("agent model id is too long"));
            }
            Some(AgentModelIdentity::new(s.provider_id, s.model_id))
        }
    };
    Ok((model_binding(st, &dir, &sess).await?, sel))
}
pub(super) async fn set_agent_model(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<Map<String, Value>>>,
) -> V2Res<pb::AgentModelState> {
    let (b, pref) = parse_am_body(&st, body.as_ref().map(|j| &j.0), "preference").await?;
    let r = am_ctrl(&st)?
        .set_state(&b, &id, pref, &st.agent.model)
        .await?;
    st.bump_metadata_epoch();
    Ok(Json(with_agent_effort(&st, &b, r).await?))
}
pub(super) async fn save_agent_model_configuration(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<Map<String, Value>>>,
) -> V2Res<pb::AgentModelState> {
    let (b, m) = parse_am_body(&st, body.as_ref().map(|j| &j.0), "model").await?;
    let r = am_ctrl(&st)?
        .save_configuration(&b, &id, m, &st.agent.model)
        .await?;
    st.notify_catalog_updated();
    Ok(Json(with_agent_effort(&st, &b, r).await?))
}
fn effort_pb(r: ModelEffortPreference) -> pb::ModelEffortPreference {
    pb::ModelEffortPreference {
        provider_id: r.provider_id,
        model_id: r.model_id,
        effort: r.effort,
        updated_at: r.updated_at,
    }
}
ep!(get list_model_effort_preferences(st) -> pb::ListModelEffortPreferencesResponse {
    let preferences = am_ctrl(&st)?.list_model_effort_preferences().await?.into_iter().map(effort_pb).collect();
    pb::ListModelEffortPreferencesResponse { preferences }
});
pub(super) async fn set_model_effort_preference(
    State(st): State<ServerState>,
    AxumPath((pid, mid)): AxumPath<(String, String)>,
    body: Option<Json<Map<String, Value>>>,
) -> V2Res<pb::ModelEffortPreference> {
    let ctrl = am_ctrl(&st)?;
    let effort = match body.as_ref().and_then(|Json(v)| v.get("effort")) {
        None | Some(Value::Null) => "",
        Some(Value::String(s)) => s,
        Some(_) => {
            return Err(V2Error::invalid_argument(
                "invalid request body: `effort` must be a string",
            ));
        }
    };
    ctrl.set_model_effort_preference(&pid, &mid, effort).await?;
    st.notify_catalog_updated();
    let row = ctrl
        .list_model_effort_preferences()
        .await?
        .into_iter()
        .find(|r| r.provider_id == pid && r.model_id == mid);
    Ok(Json(row.map_or(
        pb::ModelEffortPreference {
            provider_id: pid,
            model_id: mid,
            ..Default::default()
        },
        effort_pb,
    )))
}
pub(super) async fn set_agent_effort(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<Map<String, Value>>>,
) -> V2Res<pb::AgentEffort> {
    let ctrl = am_ctrl(&st)?;
    let effort = match body.as_ref().and_then(|Json(v)| v.get("effort")) {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.trim().to_owned(),
        Some(_) => {
            return Err(V2Error::invalid_argument(
                "invalid request body: `effort` must be a string",
            ));
        }
    };
    if !effort.is_empty() && ReasoningEffort::parse(&effort).is_none() {
        return Err(V2Error::invalid_argument(format!(
            "unknown thinking effort `{effort}`"
        )));
    }
    let dir = body
        .as_ref()
        .and_then(|Json(v)| v.get("directory"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    if catalog_scope(&st, dir)
        .await?
        .bind(&st)
        .await?
        .agent_catalog()
        .resolve(&id)
        .is_none()
    {
        return Err(V2Error::not_found(format!("unknown Agent `{id}`")));
    }
    ctrl.set_agent_effort(&id, (!effort.is_empty()).then_some(effort.as_str()))
        .await?;
    st.notify_catalog_updated();
    Ok(Json(pb::AgentEffort {
        agent_id: id,
        effort,
    }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use crate::bundle::{
        BundleSource, SourceFile, prepare::prepare_package, without_native_library_payload,
    };

    #[test]
    fn tui_files_skip_a_native_library_whose_payload_was_stripped() {
        let p = prepare_package(BundleSource::new(
            "native-tui",
            vec![
                SourceFile::new(
                    "bundle.yaml",
                    "kind: Bundle\nschema_version: 2\nidentity: { id: test/native-tui, version: 1.0.0, publisher: test }\nruntime: { kind: native, abi_version: 3, library: native/libdemo.so }\nassets:\n  - { id: tui-main, path: tui/main.ts }\ntui: { api_version: 2, entry: tui/main.ts, sdk: \"2.1.0\", permissions: [tui.render] }\n",
                ),
                SourceFile::new("tui/main.ts", "export default {}\n"),
                SourceFile::new("native/libdemo.so", b"\x7fELFdemo".as_slice()),
            ],
        ))
        .unwrap();
        let files = super::tui_files(&without_native_library_payload(&p.bundles()[0]));
        assert!(
            files.iter().all(|f| f.path != "native/libdemo.so"),
            "{files:?}"
        );
        assert!(
            files
                .iter()
                .any(|f| f.path == "tui/main.ts" && !f.content.is_empty())
        );
    }
}
