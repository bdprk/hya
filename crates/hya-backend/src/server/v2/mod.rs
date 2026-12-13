//! `hya.v2` HTTP/SSE/WS and gRPC bindings.

pub(crate) mod catalog;
pub(crate) mod convert;
pub(crate) mod core;
pub(crate) mod extra;
mod grpc;
mod logins;
mod settings;

use std::collections::BTreeMap;
use std::path::PathBuf;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, FromRequest, OptionalFromRequest, Request};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use hya_api::error::Code;
use hya_api::v2 as pb;
use hya_native_v3_wire::domain::{MessageId, ProjectId, SessionId};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::server::ServerState;
use crate::server::support::CatalogPlace;

pub use grpc::V2Grpc;

pub(crate) type V2Res<T> = Result<Json<T>, V2Error>;
pub(crate) type QMap = BTreeMap<String, String>;

pub(crate) const REMOVED_DIRECTORY_HEADER: &str = "x-hya-directory";
pub(crate) const REMOVED_DIRECTORY_HEADER_MESSAGE: &str =
    "the x-hya-directory header is no longer supported; set the request's directory field";

macro_rules! routes {
    ($($p:literal => $h:expr;)*) => {{
        let r = Router::new();
        $(let r = r.route($p, $h);)*
        r
    }};
}
macro_rules! enum_i32 {
    ($v:expr; $($pat:pat => $out:expr),* $(,)?) => { (match $v { $($pat => $out,)* }) as i32 };
}
macro_rules! err_from {
    ($ty:ty as $E:ident => { $($pat:pat => $code:expr),* $(,)? }) => {
        impl From<$ty> for V2Error {
            fn from(err: $ty) -> Self {
                use $ty as $E;
                let code = match &err { $($pat => $code,)* };
                Self::new(code, err.to_string())
            }
        }
    };
}
macro_rules! ep {
    (get $fn:ident($st:ident) -> $R:ty $body:block) => {
        pub(super) async fn $fn(
            axum::extract::State($st): axum::extract::State<crate::server::ServerState>,
        ) -> crate::server::v2::V2Res<$R> {
            Ok(crate::server::v2::Json($body))
        }
    };
    (get_q $fn:ident($st:ident, $req:ident: $Req:ty) -> $R:ty $body:block) => {
        pub(super) async fn $fn(
            axum::extract::State($st): axum::extract::State<crate::server::ServerState>,
            axum::extract::Query(q): axum::extract::Query<crate::server::v2::QMap>,
        ) -> crate::server::v2::V2Res<$R> {
            let $req: $Req = crate::server::v2::query_request(&[], &q)?;
            Ok(crate::server::v2::Json($body))
        }
    };
    (path $fn:ident($st:ident, $id:ident) -> $R:ty $body:block) => {
        pub(super) async fn $fn(
            axum::extract::State($st): axum::extract::State<crate::server::ServerState>,
            axum::extract::Path($id): axum::extract::Path<String>,
        ) -> crate::server::v2::V2Res<$R> {
            Ok(crate::server::v2::Json($body))
        }
    };
    (path_q $fn:ident($st:ident, $id:ident, $k:literal => $req:ident: $Req:ty) -> $R:ty $body:block) => {
        pub(super) async fn $fn(
            axum::extract::State($st): axum::extract::State<crate::server::ServerState>,
            axum::extract::Path($id): axum::extract::Path<String>,
            axum::extract::Query(q): axum::extract::Query<crate::server::v2::QMap>,
        ) -> crate::server::v2::V2Res<$R> {
            let $req: $Req = crate::server::v2::query_request(&[($k, &$id)], &q)?;
            Ok(crate::server::v2::Json($body))
        }
    };
    (json $fn:ident($st:ident, $req:ident: $Req:ty) -> $R:ty $body:block) => {
        pub(super) async fn $fn(
            axum::extract::State($st): axum::extract::State<crate::server::ServerState>,
            crate::server::v2::Json($req): crate::server::v2::Json<$Req>,
        ) -> crate::server::v2::V2Res<$R> {
            Ok(crate::server::v2::Json($body))
        }
    };
    (path_json $fn:ident($st:ident, $id:ident, $req:ident: $Req:ty) -> $R:ty $body:block) => {
        pub(super) async fn $fn(
            axum::extract::State($st): axum::extract::State<crate::server::ServerState>,
            axum::extract::Path($id): axum::extract::Path<String>,
            crate::server::v2::Json($req): crate::server::v2::Json<$Req>,
        ) -> crate::server::v2::V2Res<$R> {
            Ok(crate::server::v2::Json($body))
        }
    };
}
pub(crate) use {enum_i32, ep};

pub(crate) async fn directory_header_guard(req: Request, next: axum::middleware::Next) -> Response {
    if let Err(err) = removed_directory_header(req.headers()) {
        return err.into_response();
    }
    next.run(req).await
}

pub(crate) fn removed_directory_header(headers: &HeaderMap) -> Result<(), V2Error> {
    if headers.contains_key(REMOVED_DIRECTORY_HEADER) {
        return Err(V2Error::invalid_argument(REMOVED_DIRECTORY_HEADER_MESSAGE));
    }
    Ok(())
}

pub(crate) fn router() -> Router<ServerState> {
    fn any_b<H: axum::handler::Handler<T, ServerState> + Clone, T: 'static>(
        h: H,
    ) -> axum::routing::MethodRouter<ServerState> {
        get(h.clone())
            .post(h.clone())
            .put(h.clone())
            .patch(h.clone())
            .delete(h)
    }
    use {catalog as cat, convert as ev, extra as ex};
    // Axum selects a static path before dispatching the method. Both names
    // remain valid provider IDs for PUT and DELETE.
    let auth_methods = |id: &'static str| {
        put(move |st, body| cat::set_provider_auth(st, axum::extract::Path(id.to_owned()), body))
            .delete(move |st| cat::remove_provider_auth(st, axum::extract::Path(id.to_owned())))
    };
    routes! {
        "/v2/health" => get(core::health);
        "/v2/location" => get(core::location);
        "/v2/server:reload" => post(core::reload_server);
        "/v2/system/update/check" => get(core::check_update);
        "/v2/system/update:apply" => post(core::apply_update);
        "/v2/system/update:rollback" => post(core::rollback_update);
        "/v2/config" => get(core::get_config).patch(core::update_config);
        "/v2/settings" => get(settings::get_settings).patch(settings::update_settings);
        "/v2/bootstrap" => get(core::bootstrap);
        "/v2/tui-hydrate" => post(core::hydrate_tui);
        "/v2/logs" => post(core::ingest_log);
        "/v2/projects" => get(core::list_projects).post(core::create_project);
        "/v2/projects/trust" => get(core::get_project_trust).put(core::set_project_trust);
        "/v2/projects/current" => get(core::current_project);
        "/v2/projects/resolve" => get(core::resolve_project);
        "/v2/projects/ensure" => post(core::ensure_project);
        "/v2/projects/{project}" => get(core::get_project).patch(core::update_project).delete(core::delete_project);
        "/v2/projects/{project}/directories" => get(core::list_project_directories);
        "/v2/projects/{project}/init-git" => post(core::init_project_git);
        "/v2/vcs" => get(core::get_vcs_status);
        "/v2/vcs/diff" => get(core::get_vcs_diff);
        "/v2/vcs/apply" => post(core::apply_patch);
        "/v2/sessions" => get(core::list_sessions).post(core::create_session);
        "/v2/sessions/{id}" => get(core::get_session).patch(core::update_session).delete(core::delete_session);
        "/v2/sessions/{id}/fork" => post(core::fork_session);
        "/v2/sessions/{id}/compact" => post(core::compact_session);
        "/v2/sessions/{id}/reload" => post(core::reload_session);
        "/v2/sessions/{id}/refresh-context" => post(core::refresh_session_context);
        "/v2/sessions/{id}/revert" => post(core::revert_session);
        "/v2/sessions/{id}/turns" => post(core::create_turn).layer(DefaultBodyLimit::max(crate::server::MAX_TURN_REQUEST_BYTES));
        "/v2/sessions/{id}/turns/{turn}" => get(core::get_turn);
        "/v2/sessions/{id}/turns/{turn}/wait" => post(core::wait_turn);
        "/v2/sessions/{id}/turns/{turn}/cancel" => post(core::cancel_turn);
        "/v2/sessions/{id}/events" => get(ev::list_events);
        "/v2/sessions/{id}/events/stream" => get(ev::stream_session);
        "/v2/events/stream" => get(ev::stream_global);
        "/v2/agents" => get(cat::list_agents);
        "/v2/models" => get(cat::list_models);
        "/v2/bundles" => get(cat::list_bundles);
        "/v2/bundles:{verb}" => post(cat::bundle_verb);
        "/v2/bundle-registries" => get(cat::list_bundle_registries);
        "/v2/bundle-registries/{name}" => put(cat::add_bundle_registry).delete(cat::remove_bundle_registry);
        "/v2/registry-bundles" => get(cat::search_registry_bundles);
        "/v2/providers" => get(cat::list_providers);
        "/v2/providers/{provider_id}" => get(cat::get_provider).put(cat::upsert_provider).delete(cat::remove_provider);
        "/v2/providers/{provider_id}/refresh" => post(cat::refresh_provider);
        "/v2/providers/{provider_id}/models" => put(cat::set_provider_model).delete(cat::remove_provider_model);
        "/v2/providers/{provider_id}/test" => post(cat::test_provider_model);
        "/v2/commands" => get(cat::list_commands);
        "/v2/skills" => get(cat::list_skills);
        "/v2/tools" => get(cat::list_tools);
        "/v2/permission-modes" => get(cat::list_permission_modes);
        "/v2/tui-extensions" => get(cat::list_tui_extensions);
        "/v2/runtime/schemas" => get(cat::list_runtime_schemas);
        "/v2/permissions/rules" => get(cat::list_saved_rules);
        "/v2/permissions/rules/{rule}" => delete(cat::delete_saved_rule);
        "/v2/auth" => get(cat::list_provider_auth);
        "/v2/auth/provider-types" => get(logins::list_provider_types).merge(auth_methods("provider-types"));
        "/v2/auth/logins" => post(logins::start_provider_login).merge(auth_methods("logins"));
        "/v2/auth/logins/{login_id}" => get(logins::get_provider_login);
        "/v2/auth/logins/{login_id}/answer" => post(logins::answer_provider_login);
        "/v2/auth/logins/{login_id}/cancel" => post(logins::cancel_provider_login);
        "/v2/auth/{provider_id}" => put(cat::set_provider_auth).delete(cat::remove_provider_auth);
        "/v2/agent-models" => get(cat::list_agent_models);
        "/v2/agent-models/{agent_id}" => put(cat::set_agent_model);
        "/v2/agent-models/{agent_id}/configuration" => put(cat::save_agent_model_configuration);
        "/v2/model-effort-preferences" => get(cat::list_model_effort_preferences);
        "/v2/model-effort-preferences/{provider_id}/{model_id}" => put(cat::set_model_effort_preference);
        "/v2/agent-efforts/{agent_id}" => put(cat::set_agent_effort);
        "/v2/interactions" => get(ex::list_interactions);
        "/v2/interactions/{id}/respond" => post(ex::respond_interaction);
        "/v2/interactions/{id}/members" => get(ex::list_interaction_members);
        "/v2/permissions/grants" => get(ex::list_session_grants);
        "/v2/permissions/grants/{id}" => delete(ex::revoke_session_grant);
        "/v2/sessions/{id}/messages" => get(ex::list_messages);
        "/v2/sessions/{id}/messages/{message}" => get(ex::get_message);
        "/v2/sessions/{id}/messages/{message}/parts/{part}" => delete(ex::delete_message_part);
        "/v2/sessions/{id}/todo" => get(ex::get_session_todo);
        "/v2/mcp" => get(ex::mcp_status).post(ex::mcp_add);
        "/v2/mcp/{name}/connect" => post(ex::mcp_connect);
        "/v2/mcp/{name}/disconnect" => post(ex::mcp_disconnect);
        "/v2/mcp/{name}/auth" => post(ex::mcp_start_auth).delete(ex::mcp_remove_auth);
        "/v2/mcp/{name}/auth/complete" => post(ex::mcp_complete_auth);
        "/v2/mcp/session" => post(ex::http_open_mcp_session);
        "/v2/bundle-apis" => get(ex::list_bundle_apis);
        "/v2/sessions/{id}/bundles/{bundle}/{*path}" => any_b(ex::invoke_session_bundle);
        "/v2/bundles/{bundle}/api/{*path}" => any_b(ex::invoke_global_bundle);
        "/v2/pty/shells" => get(ex::list_shells);
        "/v2/pty" => post(ex::create_pty);
        "/v2/pty/{id}" => get(ex::get_pty).put(ex::update_pty).delete(ex::delete_pty);
        "/v2/pty/{id}/connect-token" => post(ex::pty_connect_token);
        "/v2/pty/{id}/connect" => get(ex::pty_connect_ws);
        "/v2/relay/connect" => post(ex::relay_connect);
        "/v2/relay/disconnect" => post(ex::relay_disconnect);
        "/v2/relay/status" => get(ex::relay_status);
        "/v2/relay/link" => get(ex::relay_link);
        "/v2/relay/rotate" => post(ex::relay_rotate);
    }
    .route(core::ACP_SESSION_DEFAULTS_PATH, post(core::acp_session_defaults))
}

pub(crate) struct Json<T>(pub(crate) T);

fn json_body_rejection(rejection: JsonRejection) -> Response {
    if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
        return rejection.into_response();
    }
    V2Error::invalid_argument(format!("invalid request body: {}", rejection.body_text()))
        .into_response()
}

impl<T: DeserializeOwned, S: Send + Sync> FromRequest<S> for Json<T> {
    type Rejection = Response;
    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        <axum::Json<T> as FromRequest<S>>::from_request(req, state)
            .await
            .map(|axum::Json(value)| Self(value))
            .map_err(json_body_rejection)
    }
}
/// Only an empty body is absent; any other body must be valid JSON, so a
/// malformed PUT is rejected instead of read as a clear.
impl<T: DeserializeOwned, S: Send + Sync> OptionalFromRequest<S> for Json<T> {
    type Rejection = Response;
    async fn from_request(req: Request, state: &S) -> Result<Option<Self>, Self::Rejection> {
        let (parts, body) = req.into_parts();
        let mut body_req = Request::new(body);
        // The Bytes extractor reads the route's body limit from extensions.
        *body_req.extensions_mut() = parts.extensions.clone();
        let bytes = Bytes::from_request(body_req, state)
            .await
            .map_err(|rejection| json_body_rejection(rejection.into()))?;
        if bytes.is_empty() {
            return Ok(None);
        }
        <Self as FromRequest<S>>::from_request(Request::from_parts(parts, Body::from(bytes)), state)
            .await
            .map(Some)
    }
}
impl<T: Serialize> IntoResponse for Json<T> {
    fn into_response(self) -> Response {
        axum::Json(self.0).into_response()
    }
}

fn strip_weak_etag(tag: &str) -> &str {
    let t = tag.trim();
    t.strip_prefix("W/")
        .or_else(|| t.strip_prefix("w/"))
        .unwrap_or(t)
}

pub(crate) fn etag_matches(headers: &HeaderMap, etag: &str) -> bool {
    let target = strip_weak_etag(etag);
    headers
        .get_all(axum::http::header::IF_NONE_MATCH)
        .iter()
        .any(|val| {
            val.to_str().is_ok_and(|raw| {
                raw.split(',').any(|part| {
                    let p = part.trim();
                    p == "*" || strip_weak_etag(p) == target
                })
            })
        })
}

pub(crate) fn json_etag_response(
    headers: &HeaderMap,
    etag: &str,
    body: axum::body::Bytes,
) -> Response {
    let etag_hdr = axum::http::HeaderValue::from_str(etag).ok();
    if etag_matches(headers, etag) {
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        if let Some(val) = etag_hdr {
            resp.headers_mut().insert(axum::http::header::ETAG, val);
        }
        return resp;
    }
    let mut resp = (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/json"),
        )],
        body,
    )
        .into_response();
    if let Some(val) = etag_hdr {
        resp.headers_mut().insert(axum::http::header::ETAG, val);
    }
    resp
}

pub(crate) fn json_bytes_etag<T: Serialize>(
    value: &T,
    prefix: &str,
    rev: u64,
) -> Result<(axum::body::Bytes, String), V2Error> {
    use std::hash::{Hash as _, Hasher as _};
    let bytes = serde_json::to_vec(value)
        .map_err(|e| V2Error::internal(format!("encode response: {e}")))?;
    let mut h = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut h);
    let etag = format!("\"{prefix}-{rev}-{:016x}\"", h.finish());
    Ok((axum::body::Bytes::from(bytes), etag))
}

/// Shared HTTP and gRPC error using the stable v2 code table.
#[derive(Debug)]
pub struct ApiError {
    pub(crate) code: Code,
    pub(crate) message: String,
}
pub(crate) type V2Error = ApiError;

impl ApiError {
    pub(crate) const GRPC_ERROR_CODE_HEADER: &str = "x-hya-error-code";
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
    pub(crate) fn invalid_argument(m: impl Into<String>) -> Self {
        Self::new(Code::InvalidArgument, m)
    }
    pub(crate) fn failed_precondition(m: impl Into<String>) -> Self {
        Self::new(Code::FailedPrecondition, m)
    }
    pub(crate) fn message(&self) -> &str {
        &self.message
    }
    pub(crate) fn session_not_found(s: &str) -> Self {
        Self::new(Code::SessionNotFound, format!("session not found: {s}"))
    }
    pub(crate) fn session_busy() -> Self {
        Self::new(Code::SessionBusy, "session busy")
    }
    pub(crate) fn unavailable(m: impl Into<String>) -> Self {
        Self::new(Code::Unavailable, m)
    }
    pub(crate) fn not_found(m: impl Into<String>) -> Self {
        Self::new(Code::NotFound, m)
    }
    pub(crate) fn internal(m: impl Into<String>) -> Self {
        Self::new(Code::Internal, m)
    }
    pub(crate) fn grpc_status_from_code(code: Code, message: impl Into<String>) -> tonic::Status {
        let mut md = tonic::metadata::MetadataMap::new();
        if let Ok(v) = tonic::metadata::MetadataValue::try_from(code.as_str()) {
            md.insert(Self::GRPC_ERROR_CODE_HEADER, v);
        }
        tonic::Status::with_metadata(code.grpc_code(), message.into(), md)
    }
    pub(crate) fn grpc_status(&self) -> tonic::Status {
        Self::grpc_status_from_code(self.code, self.message.clone())
    }
}

impl From<crate::core_kernel::CoreError> for V2Error {
    fn from(error: crate::core_kernel::CoreError) -> Self {
        use crate::core_kernel::CoreError as E;
        if let E::Store(e) = error {
            return e.into();
        }
        let code = match &error {
            E::TurnAlreadyActive { .. } => Code::SessionBusy,
            E::Invalid(_) => Code::InvalidArgument,
            E::ProjectUntrusted(_) => Code::ProjectUntrusted,
            E::Cancelled => Code::Unavailable,
            E::Tool(e) if matches!(&**e, crate::tool::ToolError::Overloaded(_)) => Code::Overloaded,
            _ => Code::Internal,
        };
        Self::new(code, error.to_string())
    }
}
err_from!(crate::store::StoreError as E => {
    E::ProjectNameEmpty | E::ProjectRootsEmpty | E::ProjectRootNotAbsolute { .. } | E::ProjectRootInvalid { .. } => Code::InvalidArgument,
    E::ProjectNotFound { .. } => Code::NotFound,
    E::ProjectInUse { .. } => Code::FailedPrecondition,
    _ => Code::Internal,
});
err_from!(crate::engine::BundleApiError as E => {
    E::SessionNotFound(_) => Code::SessionNotFound,
    E::NotFound { .. } => Code::BundleApiNotFound,
    E::MethodNotAllowed { .. } => Code::BundleApiMethodNotAllowed,
    E::BadRequest(_) => Code::BundleApiBadRequest,
    E::Failed { .. } => Code::BundleApiFailed,
    E::Core(_) => Code::Internal,
});
err_from!(crate::server::relay_host::RelayHostError as E => {
    E::InvalidArgument(_) => Code::InvalidArgument,
    E::FailedPrecondition(_) => Code::FailedPrecondition,
    E::Identity(_) => Code::Internal,
    E::Stopping => Code::Unavailable,
});

impl IntoResponse for V2Error {
    fn into_response(self) -> Response {
        let st = StatusCode::from_u16(self.code.http_status())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (
            st,
            Json(json!({"error": {"code": self.code.as_str(), "message": self.message}})),
        )
            .into_response()
    }
}

pub(crate) fn parse_session(id: &str) -> Result<SessionId, V2Error> {
    id.parse()
        .map_err(|_| V2Error::invalid_argument(format!("invalid session id: {id}")))
}
pub(crate) fn parse_project(id: &str) -> Result<ProjectId, V2Error> {
    id.parse()
        .map_err(|_| V2Error::invalid_argument(format!("invalid project id: {id}")))
}
pub(crate) fn parse_msg(id: &str) -> Result<MessageId, V2Error> {
    id.parse()
        .map_err(|_| V2Error::invalid_argument(format!("invalid message id: {id}")))
}

pub(crate) fn request_scope(requested: &str) -> Result<Option<PathBuf>, V2Error> {
    let named = requested.trim();
    if named.is_empty() {
        return Ok(None);
    }
    let path = PathBuf::from(named);
    if !path.is_absolute() {
        return Err(V2Error::invalid_argument(format!(
            "the directory scope must be an absolute path, got `{named}`"
        )));
    }
    Ok(Some(path))
}
pub(crate) async fn catalog_scope(st: &ServerState, req: &str) -> Result<CatalogPlace, V2Error> {
    Ok(CatalogPlace::for_directory(st, request_scope(req)?).await?)
}
pub(crate) async fn scope_session(
    st: &ServerState,
    session: &str,
) -> Result<Option<SessionId>, V2Error> {
    let s = session.trim();
    if s.is_empty() {
        return Ok(None);
    }
    let id = parse_session(s)?;
    st.require_session(id).await?;
    Ok(Some(id))
}
pub(crate) fn scope_directory(requested: &str) -> Result<PathBuf, V2Error> {
    request_scope(requested)?.ok_or_else(|| {
        V2Error::invalid_argument(
            "this rpc needs a directory scope: set the request's `directory` field (hya server has no working directory)",
        )
    })
}

pub(crate) fn query_request<T: DeserializeOwned>(
    path_vars: &[(&str, &str)],
    query: &QMap,
) -> Result<T, V2Error> {
    query_request_pairs(path_vars, query.iter(), &[])
}
pub(crate) fn query_request_pairs<'a, T: DeserializeOwned>(
    path_vars: &[(&str, &str)],
    query: impl IntoIterator<Item = (&'a String, &'a String)>,
    repeated: &[&str],
) -> Result<T, V2Error> {
    let (mut map, mut page) = (serde_json::Map::new(), serde_json::Map::new());
    for (k, v) in query {
        if v.is_empty() {
            continue;
        }
        if repeated.contains(&k.as_str()) {
            if let Value::Array(items) = map
                .entry(k.clone())
                .or_insert_with(|| Value::Array(Vec::new()))
            {
                items.push(Value::String(v.clone()));
            }
            continue;
        }
        let val = match v.as_str() {
            "true" | "false" if !matches!(k.as_str(), "query" | "registry") => {
                Value::Bool(v == "true")
            }
            _ => Value::String(v.clone()),
        };
        if let Some(f @ ("cursor" | "limit")) = k.strip_prefix("page.") {
            page.insert(f.to_owned(), val);
        } else {
            map.insert(k.clone(), val);
        }
    }
    if !page.is_empty() {
        map.insert("page".into(), Value::Object(page));
    }
    for (k, v) in path_vars {
        map.insert((*k).into(), Value::String((*v).into()));
    }
    serde_json::from_value(Value::Object(map))
        .map_err(|e| V2Error::invalid_argument(format!("invalid request fields: {e}")))
}

pub(crate) fn paginate<T>(
    rows: Vec<T>,
    page: &Option<pb::PageRequest>,
) -> Result<(Vec<T>, pb::PageInfo), V2Error> {
    let off = hya_api::cursor::decode_offset(page.as_ref().map_or("", |p| p.cursor.as_str()))
        .map_err(|_| V2Error::invalid_argument("invalid pagination cursor"))?;
    let lim = page.as_ref().map_or(50, |p| {
        if p.limit == 0 {
            50
        } else {
            p.limit.min(500) as usize
        }
    });
    let total = rows.len();
    let off = usize::try_from(off).unwrap_or(usize::MAX).min(total);
    let out: Vec<_> = rows.into_iter().skip(off).take(lim).collect();
    let next = off + out.len();
    let has_more = next < total;
    let next_cursor = if has_more {
        hya_api::cursor::encode_offset(next as u64)
    } else {
        String::new()
    };
    Ok((
        out,
        pb::PageInfo {
            next_cursor,
            has_more,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hya_api::v2 as pb;

    #[test]
    fn query_request_paginate_and_grpc_error_metadata() {
        let q = BTreeMap::from([
            ("page.cursor".into(), "next".into()),
            ("page.limit".into(), "2".into()),
        ]);
        let r: pb::ListSessionsRequest = query_request(&[], &q).unwrap_or_default();
        assert_eq!(
            r.page.as_ref().map(|p| (p.cursor.as_str(), p.limit)),
            Some(("next", 2))
        );
        let st = ApiError::new(Code::SessionBusy, "busy").grpc_status();
        assert_eq!(st.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            st.metadata()
                .get(ApiError::GRPC_ERROR_CODE_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("session_busy")
        );
        for (off, exp, more) in [
            (0, vec![0, 1], true),
            (2, vec![2, 3], true),
            (4, vec![4], false),
            (u64::MAX, vec![], false),
        ] {
            let req = Some(pb::PageRequest {
                cursor: hya_api::cursor::encode_offset(off),
                limit: 2,
            });
            let (rows, page) = paginate((0..5).collect(), &req).unwrap_or_else(|e| panic!("{e:?}"));
            assert_eq!((rows, page.has_more), (exp, more));
        }
    }

    #[test]
    fn etag_matching_and_304_response() {
        let mut h = HeaderMap::new();
        assert!(!etag_matches(&h, "\"m-1-abc\""));
        if let Ok(v) = axum::http::HeaderValue::from_str("\"other\", W/\"m-1-abc\"") {
            h.insert(axum::http::header::IF_NONE_MATCH, v);
        }
        assert!(etag_matches(&h, "\"m-1-abc\""));
        assert!(!etag_matches(&h, "\"m-2-def\""));
        let resp = json_etag_response(&h, "\"m-1-abc\"", axum::body::Bytes::from_static(b"{}"));
        assert_eq!(resp.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(
            resp.headers()
                .get(axum::http::header::ETAG)
                .and_then(|v| v.to_str().ok()),
            Some("\"m-1-abc\"")
        );
        let resp2 = json_etag_response(&h, "\"m-2-def\"", axum::body::Bytes::from_static(b"{}"));
        assert_eq!(resp2.status(), StatusCode::OK);
    }
}
