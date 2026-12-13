//! `crate::app` — backend bootstrap library shared by `hya` and other hosts.
//!
//! Assembles the live runtime from config, auth, providers, MCP, plugins, agent
//! base, and the session store: [`resolve_runtime`], [`build_session_engine`],
//! and [`ServerEngine`] are the main entry points. Headless CLI commands
//! and the HTTP server both call into this crate so they share one composition
//! path without duplicating bootstrap glue in each binary.

/// Configuration-file model defaults for built-in and installed-bundle Agents.
pub mod agent_model_config;
/// Durable per-Agent model preference control owned by the application layer.
pub(crate) mod agent_model_control;
/// Provider credential files under `~/.config/hya/auth/`.
pub mod auth;
mod bundle_cli;
/// Per-bundle `config.toml` location, environment contract, and scope resolver.
pub(crate) mod bundle_config;
/// SQLite registry and install types for user bundles.
pub mod bundle_registry;
pub(crate) mod bundle_runtime;
/// Core Code Mode runtime promoted into `hya-bare` (ADR-0039).
pub(crate) mod code_mode;
/// `config.toml` load, first-run bootstrap, and Compat import.
pub mod config;
mod file_changes;
mod headless;
mod headless_run;
mod host_runtime;
pub(crate) mod installed_bundle_refresh;
mod job_sink;
/// SQLite remote-model cache (`$XDG_CACHE_HOME/hya/model_cache.db`).
pub mod model_cache;
#[cfg(unix)]
mod native_v3;
/// Interactive OAuth login and access-token refresh.
pub(crate) mod oauth;
/// Headless permission auto-reject responder for non-interactive runs.
pub(crate) mod permission;
/// Live provider management behind the v1 provider routes.
mod permissions_control;
/// Adapt plugin process handles to the engine runtime.
pub mod plugin_adapter;
/// Resolve plugin specs from config and per-root `.hya/plugins` manifests.
pub(crate) mod plugins;
pub mod project_bundles;
pub(crate) mod project_plugins;
mod project_scope;
pub(crate) mod provider_control;
/// Provider kinds the runtime routes, by config `kind` label.
pub mod provider_kinds;
pub(crate) mod provider_login;
/// Live Tier 1 in-process hot-reload coordinator (`ServerReloader`).
pub(crate) mod reload;
/// Runtime assembly: store, engine, native bundles, and the server runtime.
pub mod runtime;
mod runtime_reconcile;
/// Opt-in `HYA_STARTUP_TRACE` phase marks for `hya server` startup.
pub(crate) mod startup_trace;
#[cfg(test)]
mod test_env;

pub use agent_model_control::{
    AgentModelControlError, AgentModelIdentity, PersistentAgentModelControl,
};
pub(crate) use bundle_cli::CliContribution;
pub(crate) use bundle_cli::invoke_read_only_bundle_api_for;
pub(crate) use bundle_cli::invoke_stateless_bundle_api_for;
pub(crate) use bundle_cli::{cli_contributions_for, cli_resolution_for};
pub(crate) use headless::prepare_driver;
pub(crate) use headless_run::run_headless_lead;
pub use installed_bundle_refresh::InstalledBundleRefresh;
pub(crate) use installed_bundle_refresh::bundle_registry_path;
pub use project_scope::ProjectScopeRefresh;
pub use provider_control::ProviderManager;
pub use runtime::BuiltSessionEngine;
pub use runtime::EngineBuild;
pub use runtime::OfflineNotice;
pub use runtime::RuntimeConfig;
pub use runtime::RuntimeFlags;
pub(crate) use runtime::RuntimeStoreOpenError;
pub use runtime::ServerEngine;
pub use runtime::ServerRuntime;
pub use runtime::agent_base_with_model;
pub(crate) use runtime::agent_for_runtime;
pub use runtime::agent_with_model;
pub use runtime::build_session_engine;
pub(crate) use runtime::builtin_selection_for;
pub(crate) use runtime::installed_agent_catalog;
pub use runtime::offline_router;
pub(crate) use runtime::offline_runtime;
pub(crate) use runtime::open_runtime_store;
pub(crate) use runtime::open_runtime_store_handoff;
pub(crate) use runtime::open_runtime_store_or_memory;
pub use runtime::open_store;
pub(crate) use runtime::resolve_headless_agent_name;
pub use runtime::resolve_runtime;
pub use runtime::{bare_tool_registry, builtin_agent_catalog, host_info};

pub(crate) fn lock_unpoison<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}
