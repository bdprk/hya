//! Provider types and interactive sign-in endpoints (`hya.v2.Auth`).

use std::time::Duration;

use axum::extract::{Path as AxumPath, Query, State};
use hya_api::error::Code;
use hya_api::v2 as pb;

use crate::app::config;
use crate::app::provider_control::ProviderManager;
use crate::app::provider_kinds::ProviderKinds;
use crate::app::provider_login::{
    CODE_FIELD, LoginError, LoginPhase, LoginSnapshot, LoginStart, LoginStep,
};
use crate::provider::login::LoginWait;
use crate::server::ServerState;
use crate::server::v2::{Json, QMap, V2Error, V2Res, query_request};

/// Longest long poll `GetProviderLogin` allows.
const MAX_WAIT: Duration = Duration::from_secs(30);

/// hya's presets in picker order: id, label, description.
const PRESETS: &[(&str, &str, &str)] = &[
    (
        "anthropic",
        "Anthropic",
        "Claude models through the Anthropic API, with an API key.",
    ),
    (
        "openai",
        "OpenAI",
        "OpenAI models through the OpenAI API, with an API key.",
    ),
    (
        "google",
        "Google Gemini",
        "Gemini models through the Gemini API, with an API key.",
    ),
    (
        "openrouter",
        "OpenRouter",
        "Many vendors' models through one OpenRouter key.",
    ),
    (
        "grok",
        "xAI Grok",
        "Grok models through the xAI API, with an API key.",
    ),
    (
        "ollama",
        "Ollama",
        "Models served by Ollama on this machine.",
    ),
    (
        "lmstudio",
        "LM Studio",
        "Models served by LM Studio on this machine.",
    ),
];

/// Returns the provider control, or `unavailable` without one.
fn manager(st: &ServerState) -> Result<&ProviderManager, V2Error> {
    st.provider_control
        .as_deref()
        .ok_or_else(|| V2Error::unavailable("provider control is unavailable"))
}

/// Maps a sign-in error onto the API's error codes.
fn api_error(e: LoginError) -> V2Error {
    match e {
        LoginError::Invalid(m) => V2Error::invalid_argument(m),
        LoginError::NotFound(_) => V2Error::not_found(e.to_string()),
        LoginError::Conflict(m) => V2Error::new(Code::FailedPrecondition, m),
    }
}

/// Builds a form field.
///
/// * `key` - value key.
/// * `label` - label.
/// * `help` - help line.
/// * `kind` - what it holds.
/// * `required` - whether it must be filled.
/// * `default` - starting value.
fn field(
    key: &str,
    label: &str,
    help: &str,
    kind: pb::FormFieldKind,
    required: bool,
    default: &str,
) -> pb::FormField {
    pb::FormField {
        key: key.into(),
        label: label.into(),
        help: help.into(),
        kind: kind as i32,
        required,
        default_value: default.into(),
        placeholder: String::new(),
        choices: Vec::new(),
    }
}

/// The fields every provider form starts with: its id.
///
/// * `default` - suggested id; empty for none.
fn id_field(default: &str) -> pb::FormField {
    field(
        "provider_id",
        "Provider id",
        "Name in models.toml and in model ids such as id/model; letters, digits, - and _.",
        pb::FormFieldKind::Text,
        true,
        default,
    )
}

/// The optional per-provider proxy field every "Add provider" form ends with.
fn proxy_field() -> pb::FormField {
    field(
        "proxy",
        "HTTP proxy",
        "Send this provider's requests through an HTTP(S) proxy, e.g. http://127.0.0.1:7890. Leave empty to use HTTPS_PROXY.",
        pb::FormFieldKind::Url,
        false,
        "",
    )
}

/// Lists the provider types a person can add with the server's current
/// protocols and sign-in flows.
///
/// * `kinds` - the registered protocols and flows.
pub(crate) fn provider_types(kinds: &ProviderKinds) -> Vec<pb::ProviderType> {
    use pb::FormFieldKind as K;
    let mut out = Vec::new();
    for (id, label, description) in PRESETS {
        let Some((kind, base_url, env)) = config::provider_preset(id) else {
            continue;
        };
        // A preset whose protocol no enabled bundle provides cannot work.
        if kinds.protocol(kind).is_none() {
            continue;
        }
        let local = config::is_local_provider(id);
        let mut fields = vec![
            id_field(id),
            field("base_url", "Base URL", "API root.", K::Url, true, base_url),
        ];
        if !local {
            let help = match env.first() {
                Some(var) => format!("Saved in hya's auth file. Empty uses ${var} when it is set."),
                None => "Saved in hya's auth file.".into(),
            };
            fields.push(field("api_key", "API key", &help, K::Secret, false, ""));
        }
        fields.push(proxy_field());
        out.push(pb::ProviderType {
            bundle_id: String::new(),
            id: format!("preset:{id}"),
            label: (*label).into(),
            description: (*description).into(),
            auth: if local {
                pb::ProviderTypeAuth::None
            } else {
                pb::ProviderTypeAuth::ApiKey
            } as i32,
            kind: kind.into(),
            suggested_provider_id: (*id).into(),
            oauth_type: String::new(),
            supports_loopback: false,
            requires_loopback: false,
            fields,
        });
    }
    for label in kinds.labels() {
        let Some(protocol) = kinds.protocol(label) else {
            continue;
        };
        // Aliases list under their canonical kind only.
        if protocol.kind() != label {
            continue;
        }
        let bundle_id = kinds
            .source(label)
            .filter(|src| *src != "core")
            .unwrap_or_default()
            .to_owned();
        // A process provider that reaches its service on its own gets a
        // form without an endpoint; one that calls an HTTP API is a custom
        // endpoint like any other protocol.
        if kinds.endpoint_optional(label) {
            out.push(process_type(label, protocol.description(), bundle_id));
            continue;
        }
        let prefix = if kinds.process_provider(label).is_some() {
            "bundle"
        } else {
            "protocol"
        };
        out.push(pb::ProviderType {
            bundle_id,
            id: format!("{prefix}:{label}"),
            label: format!("Custom {label} endpoint"),
            description: protocol.description().into(),
            auth: pb::ProviderTypeAuth::ApiKey as i32,
            kind: label.into(),
            suggested_provider_id: String::new(),
            oauth_type: String::new(),
            supports_loopback: false,
            requires_loopback: false,
            fields: vec![
                id_field(""),
                field(
                    "base_url",
                    "Base URL",
                    "API root, such as https://host/v1.",
                    K::Url,
                    true,
                    "",
                ),
                field(
                    "api_key",
                    "API key",
                    "Saved in hya's auth file. Leave empty for a server without keys.",
                    K::Secret,
                    false,
                    "",
                ),
                proxy_field(),
            ],
        });
    }
    for oauth_type in kinds.oauth_types() {
        let Some(kind) = kinds.oauth_kind(oauth_type) else {
            continue;
        };
        // Flow ids read `<vendor>-<plan>`; the vendor part is a fair
        // default provider id, and the person can change it.
        let suggested = oauth_type.split('-').next().unwrap_or(oauth_type);
        out.push(pb::ProviderType {
            bundle_id: kinds.flow_source(oauth_type).unwrap_or_default().to_owned(),
            id: format!("sign-in:{oauth_type}"),
            label: oauth_type.into(),
            description: format!(
                "Sign in with a subscription account in the browser ({} protocol).",
                kind.protocol.kind()
            ),
            auth: pb::ProviderTypeAuth::SignIn as i32,
            kind: kind.protocol.kind().into(),
            suggested_provider_id: suggested.into(),
            oauth_type: oauth_type.into(),
            supports_loopback: kind.flow.supports_loopback(),
            requires_loopback: kind.flow.requires_loopback(),
            fields: vec![
                id_field(suggested),
                field(
                    "label",
                    "Account label",
                    "Optional name for this account, such as work.",
                    K::Text,
                    false,
                    "",
                ),
                field(
                    "base_url",
                    "Base URL",
                    "Endpoint for this account; keep the default unless you use a relay.",
                    K::Url,
                    false,
                    kind.flow.default_base_url(),
                ),
                proxy_field(),
            ],
        });
    }
    out
}

/// The type of a provider a bundle runs itself without an endpoint, such
/// as one driving a local CLI: its process declared `endpoint: none`, so the
/// form asks for no URL and hya writes the entry without `base_url`.
///
/// * `kind` - the process provider's kind.
/// * `description` - what the bundle says it is.
/// * `bundle_id` - the bundle that registered it.
fn process_type(kind: &str, description: &str, bundle_id: String) -> pb::ProviderType {
    use pb::FormFieldKind as K;
    let mut suggested: String = kind
        .chars()
        .take(64)
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    if suggested == "hya" {
        suggested.push_str("-provider");
    }
    // Subscription support does not exclude API key authentication.
    let fields = vec![
        id_field(&suggested),
        field(
            "api_key",
            "API key",
            "Supply the key if your provider requires one. Leave empty for a provider that signs in itself.",
            K::Secret,
            false,
            "",
        ),
        proxy_field(),
    ];
    pb::ProviderType {
        id: format!("bundle:{kind}"),
        label: kind.into(),
        description: if description.is_empty() {
            format!("Models served by the {bundle_id} bundle.")
        } else {
            description.into()
        },
        auth: pb::ProviderTypeAuth::ApiKey as i32,
        kind: kind.into(),
        suggested_provider_id: suggested,
        oauth_type: String::new(),
        supports_loopback: false,
        requires_loopback: false,
        fields,
        bundle_id,
    }
}

/// The form of a "paste the code" step.
fn paste_fields() -> Vec<pb::FormField> {
    vec![pb::FormField {
        placeholder: "code#state, or http://localhost/…?code=…&state=…".into(),
        ..field(
            CODE_FIELD,
            "Authorization code",
            "Paste the code#state value or the full callback URL the page shows after you sign in.",
            pb::FormFieldKind::Secret,
            true,
            "",
        )
    }]
}

/// Converts a sign-in's state for the API.
///
/// * `st` - server state, for the provider after a successful sign-in.
/// * `s` - the state.
fn to_pb(st: &ServerState, s: LoginSnapshot) -> pb::ProviderLogin {
    use pb::ProviderLoginState as S;
    let mut out = pb::ProviderLogin {
        login_id: s.id,
        provider_id: s.provider.clone(),
        oauth_type: s.oauth_type,
        revision: s.revision,
        ..Default::default()
    };
    out.state = match s.phase {
        LoginPhase::Working | LoginPhase::Saving => S::Working,
        LoginPhase::Waiting(LoginStep {
            url,
            verification_code,
            wait,
            open_browser,
        }) => {
            let (wait, message, fields) = match wait {
                LoginWait::Callback => (pb::ProviderLoginWait::Callback, None, Vec::new()),
                LoginWait::Poll => (pb::ProviderLoginWait::Poll, None, Vec::new()),
                LoginWait::Paste { prompt } => {
                    (pb::ProviderLoginWait::Answer, prompt, paste_fields())
                }
            };
            out.step = Some(pb::ProviderLoginStep {
                url,
                verification_code: verification_code.unwrap_or_default(),
                wait: wait as i32,
                message: message.unwrap_or_default(),
                open_browser,
                fields,
            });
            S::Waiting
        }
        LoginPhase::Succeeded(o) => {
            out.result = Some(pb::ProviderLoginResult {
                account: o.account,
                endpoint: o.endpoint,
                models: o.models,
                provider: super::catalog::provider_info(st, &s.provider),
            });
            S::Succeeded
        }
        LoginPhase::Failed(e) => {
            out.error = e;
            S::Failed
        }
        LoginPhase::Cancelled => S::Cancelled,
    } as i32;
    out
}

pub(super) async fn list_provider_types(
    State(st): State<ServerState>,
) -> V2Res<pb::ListProviderTypesResponse> {
    let kinds = manager(&st)?.shared_kinds().load_full();
    Ok(Json(pb::ListProviderTypesResponse {
        types: provider_types(&kinds),
    }))
}

pub(super) async fn start_provider_login(
    State(st): State<ServerState>,
    Json(req): Json<pb::StartProviderLoginRequest>,
) -> V2Res<pb::ProviderLogin> {
    let m = manager(&st)?;
    let notify = st.clone();
    let snap = m
        .logins()
        .start(
            m,
            LoginStart {
                provider: req.provider_id,
                oauth_type: req.oauth_type,
                local: req.local,
                label: Some(req.label),
                new_account: req.new_account,
                account: req.account,
                base_url: Some(req.base_url),
                proxy: req
                    .proxy
                    .filter(|p| !p.trim().is_empty())
                    .map(crate::provider::SecretString::new),
            },
            move || notify.notify_catalog_updated(),
        )
        .map_err(api_error)?;
    Ok(Json(to_pb(&st, snap)))
}

pub(super) async fn get_provider_login(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<QMap>,
) -> V2Res<pb::ProviderLogin> {
    let req: pb::GetProviderLoginRequest = query_request(&[("loginId", &id)], &q)?;
    let wait = Duration::from_millis(req.wait_ms).min(MAX_WAIT);
    let snap = manager(&st)?
        .logins()
        .get(&req.login_id, req.after, wait)
        .await
        .map_err(api_error)?;
    Ok(Json(to_pb(&st, snap)))
}

pub(super) async fn answer_provider_login(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<pb::AnswerProviderLoginRequest>,
) -> V2Res<pb::ProviderLogin> {
    let snap = manager(&st)?
        .logins()
        .answer(&id, req.values.into_iter().collect())
        .map_err(api_error)?;
    Ok(Json(to_pb(&st, snap)))
}

pub(super) async fn cancel_provider_login(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
) -> V2Res<pb::ProviderLogin> {
    let snap = manager(&st)?.logins().cancel(&id).map_err(api_error)?;
    Ok(Json(to_pb(&st, snap)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn an_endpointless_process_provider_asks_for_no_url() {
        let t = process_type("agy", "Gemini through agy", "anyin233/agy".into());
        assert_eq!(
            (t.id.as_str(), t.label.as_str(), t.bundle_id.as_str()),
            ("bundle:agy", "agy", "anyin233/agy")
        );
        assert_eq!(t.suggested_provider_id, "agy");
        let keys: Vec<&str> = t.fields.iter().map(|f| f.key.as_str()).collect();
        assert_eq!(keys, ["provider_id", "api_key", "proxy"]);
        assert!(!t.fields[1].required);
        // Required fields start filled, so the form can be sent as is.
        assert!(
            t.fields
                .iter()
                .filter(|f| f.required)
                .all(|f| !f.default_value.is_empty()),
            "{t:?}"
        );
        for kind in ["community.cli", "hya", &"a".repeat(256)] {
            let t = process_type(kind, "", "test/bundle".into());
            assert_eq!(t.kind, kind);
            assert_eq!(t.fields[0].default_value, t.suggested_provider_id);
            assert_ne!(t.suggested_provider_id, "hya");
            assert!(crate::provider::valid_provider_id(&t.suggested_provider_id));
        }
        let keyed = process_type("x", "", "acme/x".into());
        assert_eq!(keyed.auth, pb::ProviderTypeAuth::ApiKey as i32);
        assert!(keyed.description.contains("acme/x"), "{keyed:?}");
    }
}
