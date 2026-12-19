//! `crate::app` — backend bootstrap library shared by `hya` and other hosts.
//!
//! Assembles the live runtime from config, auth, providers, MCP, plugins, agent
//! base, and the session store: [`resolve_runtime`], [`build_session_engine`],
//! and [`PreparedServer`] are the main entry points. Headless CLI commands
//! and the HTTP server both call into this crate so they share one composition
//! path without duplicating bootstrap glue in each binary.

mod agent_model;
/// Configuration-file model defaults for built-in and installed-bundle Agents.
pub mod agent_model_config;
/// Durable per-Agent model preference control owned by the application layer.
pub(crate) mod agent_model_control;
/// Provider credential files under `~/.config/hya/auth/`.
pub mod auth;
mod bundle_cli;
/// Per-bundle `config.toml` location, environment contract, and scope resolver.
pub mod bundle_config;
pub mod bundle_control;
pub mod bundle_runtime;
pub mod bundle_view;
/// Core Code Mode runtime promoted into `hya-bare` (ADR-0039).
#[cfg(feature = "code-mode")]
mod code_mode;
pub mod commands;
/// `config.toml` load, first-run bootstrap, and Compat import.
pub mod config;
pub mod control;
mod defaults;
mod file_changes;
pub mod files;
#[cfg(all(unix, feature = "native-v3"))]
mod governor;
mod headless;
mod headless_run;
pub mod oneshot;
mod host_controls;
mod host_runtime;
pub mod installed_source;
pub use host_controls::HostControls;
pub mod installed_bundle_refresh;
mod job_sink;
pub mod mcp;
pub mod model_cache;
#[cfg(all(unix, feature = "native-v3"))]
mod native_generation;
#[cfg(all(unix, feature = "native-v3"))]
mod native_rpc;
#[cfg(all(test, unix, feature = "native-v3"))]
mod native_test_support;
#[cfg(all(unix, feature = "native-v3"))]
mod native_v3;
#[cfg(not(all(unix, feature = "native-v3")))]
mod native_v3 {
    pub(super) fn unavailable(id: &str) -> String {
        let requirement = if cfg!(feature = "native-v3") {
            "a Unix host"
        } else {
            "the native-v3 feature"
        };
        format!("native bundle {id} requires {requirement}")
    }
}
/// Interactive OAuth login and access-token refresh.
pub mod oauth;
pub mod pending;
/// Headless permission auto-reject responder for non-interactive runs.
pub mod permission;
/// Live provider management behind the v1 provider routes.
mod permissions_control;
pub use permissions_control::PermissionsManager;
mod options;
/// Adapt plugin process handles to the engine runtime.
pub mod plugin_adapter;
/// Resolve plugin specs from config and per-root `.hya/plugins` manifests.
pub mod plugins;
pub mod project_bundles;
pub(crate) mod project_plugins;
mod project_scope;
pub mod projects;
pub mod provider_catalog;
pub mod provider_control;
pub mod provider_forms;
/// Provider kinds the runtime routes, by config `kind` label.
pub mod provider_kinds {
    pub use super::provider_loader::configured;
    pub use super::provider_registry::{
        ProviderKinds, provider_id_chars, suggested_oauth_id, suggested_provider_id,
    };
}
pub mod provider_loader;
pub mod provider_login;
mod provider_registry;
mod provider_sources;
pub mod runs;
/// Runtime assembly for storage, the engine and native bundles.
pub mod runtime;
pub mod service_storage;
mod session_content;
pub mod session_reader;
pub mod session_view;
pub mod sessions;
pub use options::RunFlags;
mod runtime_reconcile;
mod runtime_source;
/// Opt-in `HYA_STARTUP_TRACE` phase marks for `hya server` startup.
pub mod startup_trace;
pub mod tasks;
#[cfg(test)]
mod test_env;
pub mod turns;
pub mod vcs;

pub use agent_model::{AgentModelControlError, AgentModelIdentity};
pub use agent_model_control::PersistentAgentModelControl;
pub use bundle_cli::{invoke_read_only_bundle_api_for, invoke_stateless_bundle_api_for};
pub use config::builtin_selection_for;
pub use defaults::{builtin_agent_catalog, tools::bare_tool_registry};
pub use headless::prepare_driver;
pub use headless_run::run_headless_lead;
pub use installed_bundle_refresh::InstalledBundleRefresh;
pub use installed_source::{InstalledSource, RegistryRead};
pub use project_scope::ProjectScopeRefresh;
pub use provider_control::ProviderManager;
pub use runtime::{
    ApplicationStorage, BuiltSessionEngine, EngineBuild, OfflineNotice, PreparedServer,
    RuntimeConfig, RuntimeFlags, agent_base_with_model, agent_with_model, build_session_engine,
    offline_router, resolve_runtime, resolve_runtime_at,
};
pub use runtime::{
    agent_for_runtime, installed_agent_catalog, offline_runtime, resolve_headless_agent_name,
};

pub use control::lock_unpoison;
pub use plugin_adapter::host_info;

#[cfg(test)]
mod test_registry;

#[cfg(all(test, not(feature = "native-v3")))]
mod bundle_runtime_tests;

#[cfg(test)]
mod process_provider_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod provider_probe_tests;

#[cfg(test)]
mod login_lifetime_tests;

#[cfg(test)]
mod provider_kinds_tests;

#[cfg(all(test, unix, feature = "native-v3"))]
mod native_provider_tests;

#[cfg(all(test, unix, feature = "native-v3"))]
mod native_v3_tests;

#[cfg(test)]
mod provider_config_tests;
