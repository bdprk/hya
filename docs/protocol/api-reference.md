# hya API v2 Reference

Generated from `proto/hya/v2` by `cargo run -p xtask -- gen-api`; do not edit by hand.
The same contract is served over HTTP/JSON+SSE and gRPC. Every rpc lists its
HTTP binding (`method path`) and its fully-qualified gRPC method
(`hya.v2.<Service>.<Rpc>`).

Conventions: pagination uses opaque cursors; errors use the stable code
table (`hya_api::error`); timestamps are RFC 3339 strings in JSON. An `ANY`
binding accepts GET, POST, PUT, PATCH, and DELETE on one path (the request
message names the method), and its trailing `{path}` spans every remaining
path segment.

## Contents

- [AgentModels service](#service-agentmodels)
- [Auth service](#service-auth)
- [BundleApi service](#service-bundleapi)
- [Catalog service](#service-catalog)
- [Events service](#service-events)
- [Interactions service](#service-interactions)
- [Logs service](#service-logs)
- [Mcp service](#service-mcp)
- [Messages service](#service-messages)
- [Process service](#service-process)
- [Project service](#service-project)
- [Pty service](#service-pty)
- [RelayControl service](#service-relaycontrol)
- [Session service](#service-session)
- [Settings service](#service-settings)
- [Turn service](#service-turn)
- [Messages](#messages)
- [Enums](#enums)

---

## Service `AgentModels`

Durable per-agent model preference surface, backed by the app-owned
control handle.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ListAgentModels` | `GET /v2/agent-models` | `hya.v2.AgentModels.ListAgentModels` | `ListAgentModelsRequest` | `ListAgentModelsResponse` |
| `SetAgentModel` | `PUT /v2/agent-models/{agent_id}` | `hya.v2.AgentModels.SetAgentModel` | `SetAgentModelRequest` | `AgentModelState` |
| `SaveAgentModelConfiguration` | `PUT /v2/agent-models/{agent_id}/configuration` | `hya.v2.AgentModels.SaveAgentModelConfiguration` | `SaveAgentModelConfigurationRequest` | `AgentModelState` |
| `ListModelEffortPreferences` | `GET /v2/model-effort-preferences` | `hya.v2.AgentModels.ListModelEffortPreferences` | `ListModelEffortPreferencesRequest` | `ListModelEffortPreferencesResponse` |
| `SetModelEffortPreference` | `PUT /v2/model-effort-preferences/{provider_id}/{model_id}` | `hya.v2.AgentModels.SetModelEffortPreference` | `SetModelEffortPreferenceRequest` | `ModelEffortPreference` |
| `SetAgentEffort` | `PUT /v2/agent-efforts/{agent_id}` | `hya.v2.AgentModels.SetAgentEffort` | `SetAgentEffortRequest` | `AgentEffort` |

### `AgentModels.ListAgentModels`

Effective model state for every catalog agent under one binding.


### `AgentModels.SetAgentModel`

Set or clear one agent's remembered preference; returns the
post-commit state.


### `AgentModels.SaveAgentModelConfiguration`

Set or clear the model in the owning user configuration file. Keeps a
distinct session override and applies the saved value live.


### `AgentModels.SetModelEffortPreference`

Empty effort clears the preference. Emits a live `catalogUpdated` frame
(sessions on the model may now resolve another `effective_effort`).

### `AgentModels.SetAgentEffort`

Set or clear (empty `effort`) one agent's default thinking effort,
independent of its model. Applies to the agent's next request; a `task`
spawn's own `effort` still wins. Emits a live `catalogUpdated` frame.


## Service `Auth`

Credential surface for model providers. This is hya's real auth system
(per-provider credentials in the user auth directory); it does not cover
third-party service connectors, which are out of scope for v2.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ListProviderAuth` | `GET /v2/auth` | `hya.v2.Auth.ListProviderAuth` | `ListProviderAuthRequest` | `ListProviderAuthResponse` |
| `SetProviderAuth` | `PUT /v2/auth/{provider_id}` | `hya.v2.Auth.SetProviderAuth` | `SetProviderAuthRequest` | `SetProviderAuthResponse` |
| `RemoveProviderAuth` | `DELETE /v2/auth/{provider_id}` | `hya.v2.Auth.RemoveProviderAuth` | `RemoveProviderAuthRequest` | `RemoveProviderAuthResponse` |
| `ListProviderTypes` | `GET /v2/auth/provider-types` | `hya.v2.Auth.ListProviderTypes` | `ListProviderTypesRequest` | `ListProviderTypesResponse` |
| `StartProviderLogin` | `POST /v2/auth/logins` | `hya.v2.Auth.StartProviderLogin` | `StartProviderLoginRequest` | `ProviderLogin` |
| `GetProviderLogin` | `GET /v2/auth/logins/{login_id}` | `hya.v2.Auth.GetProviderLogin` | `GetProviderLoginRequest` | `ProviderLogin` |
| `AnswerProviderLogin` | `POST /v2/auth/logins/{login_id}/answer` | `hya.v2.Auth.AnswerProviderLogin` | `AnswerProviderLoginRequest` | `ProviderLogin` |
| `CancelProviderLogin` | `POST /v2/auth/logins/{login_id}/cancel` | `hya.v2.Auth.CancelProviderLogin` | `CancelProviderLoginRequest` | `ProviderLogin` |

### `Auth.ListProviderAuth`

List provider ids with saved credentials. Never returns secret values.


### `Auth.SetProviderAuth`

Store an API key (written atomically with mode 0600 as `type: api`) and
rebuild that provider's route live; a provider with no cached remote
models also fetches its model list.


### `Auth.RemoveProviderAuth`

Delete the stored credentials for a provider and rebuild its route live
(an inline config `api_key`, if any, applies again).


### `Auth.ListProviderTypes`

Kinds of provider a person can add: hya's presets, a custom endpoint
for each registered protocol, and each sign-in flow the enabled bundles
register. Each type carries the form a settings UI shows for it.


### `Auth.StartProviderLogin`

Start an interactive sign-in (OAuth or device code) with one of the
flows in `ListProviderTypes`. The server runs the flow, including its
loopback listener, and reports each step that needs the person through
`GetProviderLogin`. On success the account is saved, a missing provider
entry is created in `models.toml`, and the provider is rebuilt live.


### `Auth.GetProviderLogin`

A sign-in's state. With `wait_ms`, waits up to that long for a revision
newer than `after` (long poll).


### `Auth.AnswerProviderLogin`

Answer the current step's form, such as a pasted `code#state` or
callback URL.


### `Auth.CancelProviderLogin`

Stop a sign-in before it starts saving. Once saving begins, return the
current state and let the sign-in finish. CANCELLED means nothing was saved.


## Service `BundleApi`

Endpoints that installed or native bundles register for themselves
(manifest `apis:` or `NativeBundleApiHandler`), answered by the bundle's
JS process or native ABI v2 handler. A session-scoped endpoint is mounted
under one session and may read that session's data; a global endpoint is
not tied to any session.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ListBundleApis` | `GET /v2/bundle-apis` | `hya.v2.BundleApi.ListBundleApis` | `ListBundleApisRequest` | `ListBundleApisResponse` |
| `InvokeSessionBundleApi` | `ANY /v2/sessions/{session}/bundles/{bundle}/{path}` | `hya.v2.BundleApi.InvokeSessionBundleApi` | `InvokeSessionBundleApiRequest` | `BundleApiResponse` |
| `InvokeGlobalBundleApi` | `ANY /v2/bundles/{bundle}/api/{path}` | `hya.v2.BundleApi.InvokeGlobalBundleApi` | `InvokeGlobalBundleApiRequest` | `BundleApiResponse` |

### `BundleApi.ListBundleApis`

List every endpoint the bundles of the request's catalog scope register
(a session's scope, else the directory's, else the global view), sorted
by bundle id then endpoint id.


### `BundleApi.InvokeSessionBundleApi`

Invoke one session-scoped bundle endpoint. Over HTTP `bundle` is one
percent-encoded path segment (`hya-extra%2Ftoken-summary`), `{path}` is
the rest of the URL path (matched against the bundle's templates), the
query string becomes `query`, a non-empty request body must be JSON, and
the response is the process's own status and JSON body verbatim (no
envelope). Over gRPC the reply is `BundleApiResponse`, whose `status`
carries the process status (a non-2xx process status is still an OK
gRPC call); only host-side failures are gRPC errors.


### `BundleApi.InvokeGlobalBundleApi`

Invoke one global bundle endpoint (not tied to a session); otherwise
identical to `InvokeSessionBundleApi`.


## Service `Catalog`

Catalog surface used by pickers, completion UIs, and setup flows, plus
the provider-management calls behind the TUI Provider View (add or update
a provider, refresh its remote model list, override model metadata in
`config.yaml`, and test a model). Provider changes apply live: the server
rebuilds that provider's route and the catalog, and emits
`catalog.updated`.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ListAgents` | `GET /v2/agents` | `hya.v2.Catalog.ListAgents` | `ListAgentsRequest` | `ListAgentsResponse` |
| `ListModels` | `GET /v2/models` | `hya.v2.Catalog.ListModels` | `ListModelsRequest` | `ListModelsResponse` |
| `ListProviders` | `GET /v2/providers` | `hya.v2.Catalog.ListProviders` | `ListProvidersRequest` | `ListProvidersResponse` |
| `GetProvider` | `GET /v2/providers/{provider_id}` | `hya.v2.Catalog.GetProvider` | `GetProviderRequest` | `ProviderInfo` |
| `UpsertProvider` | `PUT /v2/providers/{provider_id}` | `hya.v2.Catalog.UpsertProvider` | `UpsertProviderRequest` | `ProviderUpdate` |
| `RefreshProvider` | `POST /v2/providers/{provider_id}/refresh` | `hya.v2.Catalog.RefreshProvider` | `RefreshProviderRequest` | `ProviderUpdate` |
| `RemoveProvider` | `DELETE /v2/providers/{provider_id}` | `hya.v2.Catalog.RemoveProvider` | `RemoveProviderRequest` | `RemoveProviderResponse` |
| `RefreshBundles` | `POST /v2/bundles:refresh` | `hya.v2.Catalog.RefreshBundles` | `RefreshBundlesRequest` | `RefreshBundlesResponse` |
| `ListBundles` | `GET /v2/bundles` | `hya.v2.Catalog.ListBundles` | `ListBundlesRequest` | `ListBundlesResponse` |
| `InstallBundle` | `POST /v2/bundles:install` | `hya.v2.Catalog.InstallBundle` | `InstallBundleRequest` | `BundleChange` |
| `UninstallBundle` | `POST /v2/bundles:uninstall` | `hya.v2.Catalog.UninstallBundle` | `UninstallBundleRequest` | `BundleChange` |
| `SetBundleEnabled` | `POST /v2/bundles:set-enabled` | `hya.v2.Catalog.SetBundleEnabled` | `SetBundleEnabledRequest` | `BundleChange` |
| `InstallRegistryBundle` | `POST /v2/bundles:install-from-registry` | `hya.v2.Catalog.InstallRegistryBundle` | `InstallRegistryBundleRequest` | `BundleChange` |
| `UpdateBundles` | `POST /v2/bundles:update` | `hya.v2.Catalog.UpdateBundles` | `UpdateBundlesRequest` | `BundlesUpdate` |
| `ListBundleRegistries` | `GET /v2/bundle-registries` | `hya.v2.Catalog.ListBundleRegistries` | `ListBundleRegistriesRequest` | `ListBundleRegistriesResponse` |
| `AddBundleRegistry` | `PUT /v2/bundle-registries/{name}` | `hya.v2.Catalog.AddBundleRegistry` | `AddBundleRegistryRequest` | `BundleRegistryInfo` |
| `RemoveBundleRegistry` | `DELETE /v2/bundle-registries/{name}` | `hya.v2.Catalog.RemoveBundleRegistry` | `RemoveBundleRegistryRequest` | `RemoveBundleRegistryResponse` |
| `SearchRegistryBundles` | `GET /v2/registry-bundles` | `hya.v2.Catalog.SearchRegistryBundles` | `SearchRegistryBundlesRequest` | `SearchRegistryBundlesResponse` |
| `SetProviderModel` | `PUT /v2/providers/{provider_id}/models` | `hya.v2.Catalog.SetProviderModel` | `SetProviderModelRequest` | `ProviderUpdate` |
| `RemoveProviderModel` | `DELETE /v2/providers/{provider_id}/models` | `hya.v2.Catalog.RemoveProviderModel` | `RemoveProviderModelRequest` | `ProviderUpdate` |
| `TestProviderModel` | `POST /v2/providers/{provider_id}/test` | `hya.v2.Catalog.TestProviderModel` | `TestProviderModelRequest` | `TestProviderModelResponse` |
| `ListCommands` | `GET /v2/commands` | `hya.v2.Catalog.ListCommands` | `ListCommandsRequest` | `ListCommandsResponse` |
| `ListSkills` | `GET /v2/skills` | `hya.v2.Catalog.ListSkills` | `ListSkillsRequest` | `ListSkillsResponse` |
| `ListTools` | `GET /v2/tools` | `hya.v2.Catalog.ListTools` | `ListToolsRequest` | `ListToolsResponse` |
| `ListPermissionModes` | `GET /v2/permission-modes` | `hya.v2.Catalog.ListPermissionModes` | `ListPermissionModesRequest` | `ListPermissionModesResponse` |
| `ListTuiExtensions` | `GET /v2/tui-extensions` | `hya.v2.Catalog.ListTuiExtensions` | `ListTuiExtensionsRequest` | `ListTuiExtensionsResponse` |

### `Catalog.ListAgents`

Agents that can be bound to a session.


### `Catalog.ListModels`

Models across providers, optionally filtered to one provider.


### `Catalog.ListProviders`

Providers with their aggregate auth status, and the provider kinds a
new provider can use.


### `Catalog.GetProvider`

One provider's detail including its models.


### `Catalog.UpsertProvider`

Add or update a provider in `config.yaml` (and save its API key when
one is given), fetch its remote model list into the model cache, and
apply it live. A failed fetch does not fail the call: `discovery`
reports it.


### `Catalog.RefreshProvider`

Re-read the provider's config entry and key, fetch its remote model
list into the model cache, and apply it live.


### `Catalog.RemoveProvider`

Remove a provider from `models.toml` together with its saved
credentials and cached models (what `hya provider remove` does), and
apply it live. An environment key alone does not restore a removed
provider entry. Automatic discovery of local providers still applies.


### `Catalog.RefreshBundles`

Refresh the installed-bundle catalog and the directory's Project
overlay now instead of at the next bind, and report what is published.
A generation that fails to prepare (for example a bundle process that
does not start) keeps the previous one and is reported in `errors`.


### `Catalog.ListBundles`

Bundle inventory, as `hya bundle list` shows it. Includes first-party,
user registry, and bundles under the single requested directory's
`.hya/bundles`. An empty directory lists the first two tiers. Use
RefreshBundles to inspect the published multi-root Project overlay.


### `Catalog.InstallBundle`

Install a `.hyabundle` package from a path on the backend's machine
(what `hya bundle install` does), then refresh the scope. `project`
installs into `<directory>/.hya/bundles` instead of the user registry.


### `Catalog.UninstallBundle`

Remove an installed bundle (`hya bundle remove`), then refresh the
scope. First-party bundles cannot be removed.


### `Catalog.SetBundleEnabled`

Enable or disable a bundle by id in every scope for the serving
backend's configuration profile (`hya bundle enable|disable`), then
refresh. Servers of other profiles keep their own setting. A disabled bundle publishes nothing:
no agents, skills, tools, MCP servers, workflows, APIs, permission
modes, or TUI extension.


### `Catalog.InstallRegistryBundle`

Install a bundle from a bundle registry into the user registry (what
`hya bundle install [--registry NAME] ID[@VERSION] -y` does): resolve
its prerequisites, download and verify the archives for this machine,
install them as one batch, then refresh the scope. Installing a newer
version of an installed bundle replaces it, so this also upgrades.


### `Catalog.UpdateBundles`

Install or update a batch of bundles from the registries. Resolve
their prerequisites together, download and verify every archive,
commit the whole batch in one transaction, then refresh the scope once.
If any release cannot be installed, none is. Profile files are unchanged.


### `Catalog.ListBundleRegistries`

The bundle registries installs read from, in the order they are tried
(what `hya bundle registry list` shows): hya's `official` registry
first unless it was removed, then the added ones.


### `Catalog.AddBundleRegistry`

Add a bundle registry, or point an existing name at a new URL
(`hya bundle registry add NAME URL`). The list is shared by every
profile of this user.


### `Catalog.RemoveBundleRegistry`

Remove a bundle registry (`hya bundle registry remove NAME`); removing
`official` turns hya's registry off until it is added again. Installed
bundles stay installed.


### `Catalog.SearchRegistryBundles`

Bundles the registries offer (`hya bundle search`), read from each
registry's index. A registry that cannot be read is reported in
`errors`; the others are still listed.


### `Catalog.SetProviderModel`

Write one model's entry (with its metadata overrides) into the
provider's `models:` in `config.yaml` and apply it live. The model id
travels in the body because ids may contain `/` or `:`.


### `Catalog.RemoveProviderModel`

Remove one model's entry from the provider's `models:` in
`config.yaml` and apply it live; a remote model stays listed from the
model cache. The model id travels as the `modelId` query parameter.


### `Catalog.TestProviderModel`

Send one `hi` user message to a provider's model with max output tokens
1 (no tools, no reasoning) and report whether a normal reply came back.


### `Catalog.ListCommands`

Slash-command catalog entries.


### `Catalog.ListSkills`

Skill catalog entries.


### `Catalog.ListTools`

Tool registry entries including hidden aliases.


### `Catalog.ListPermissionModes`

Session permission modes accepted by `UpdateSession.permission_mode`:
`default`, `accept_edits`, `plan`, `dont_ask`, and `bypass`, then every bundle's
`permission_modes:` as `<bundle-id>/<mode-id>` in the request's catalog
scope: a session's own scope, else the directory's (its Project's
bundles when it lies inside one), else the global view (installed and
first-party bundles only; no Project bundle).


### `Catalog.ListTuiExtensions`

Verified frontend extension declarations from prepared bundles. Metadata only.

## Service `Events`

Replay and live-stream surface.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ListEvents` | `GET /v2/sessions/{session}/events` | `hya.v2.Events.ListEvents` | `ListEventsRequest` | `ListEventsResponse` |
| `StreamSessionEvents` | `GET /v2/sessions/{session}/events/stream (stream)` | `hya.v2.Events.StreamSessionEvents` | `StreamSessionEventsRequest` | `StreamFrame` |
| `StreamGlobalEvents` | `GET /v2/events/stream (stream)` | `hya.v2.Events.StreamGlobalEvents` | `StreamGlobalEventsRequest` | `StreamFrame` |

### `Events.ListEvents`

Replay events of one session after a sequence watermark.


### `Events.StreamSessionEvents`

Live stream for one session; server-streaming over gRPC and SSE over
HTTP. Delivers durable events and live-only (`seq = 0`) frames as they
happen; it does not replay history (read `ListEvents` for that). Emits
`resync` when the consumer lags: frames in the gap (live deltas
included) are lost, so re-read the projection (`ListMessages`) or
replay `ListEvents` from the last durable `seq` applied.


### `Events.StreamGlobalEvents`

Live stream across all sessions of a directory scope.


## Service `Interactions`

Interaction surface shared by permission and question requests.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ListInteractions` | `GET /v2/interactions` | `hya.v2.Interactions.ListInteractions` | `ListInteractionsRequest` | `ListInteractionsResponse` |
| `RespondInteraction` | `POST /v2/interactions/{request}/respond` | `hya.v2.Interactions.RespondInteraction` | `RespondInteractionRequest` | `RespondInteractionResponse` |
| `ListInteractionMembers` | `GET /v2/interactions/{request}/members` | `hya.v2.Interactions.ListInteractionMembers` | `ListInteractionMembersRequest` | `ListInteractionMembersResponse` |
| `ListSessionGrants` | `GET /v2/permissions/grants` | `hya.v2.Interactions.ListSessionGrants` | `ListSessionGrantsRequest` | `ListSessionGrantsResponse` |
| `RevokeSessionGrant` | `DELETE /v2/permissions/grants/{grant}` | `hya.v2.Interactions.RevokeSessionGrant` | `RevokeSessionGrantRequest` | `RevokeSessionGrantResponse` |
| `ListSavedRules` | `GET /v2/permissions/rules` | `hya.v2.Interactions.ListSavedRules` | `ListSavedRulesRequest` | `ListSavedRulesResponse` |
| `DeleteSavedRule` | `DELETE /v2/permissions/rules/{rule}` | `hya.v2.Interactions.DeleteSavedRule` | `DeleteSavedRuleRequest` | `DeleteSavedRuleResponse` |

### `Interactions.ListInteractions`

List pending permission/question requests, optionally scoped to one
session and filtered by type.


### `Interactions.RespondInteraction`

Respond to one pending request. Exactly one response kind is set.


### `Interactions.ListInteractionMembers`

Page the members of a pending permission group.


### `Interactions.ListSessionGrants`

List active step, turn, and session grants issued by a session.


### `Interactions.RevokeSessionGrant`

Revoke an active grant issued for a session.


### `Interactions.ListSavedRules`

List saved permission rules (persisted allow/deny/ask decisions).


### `Interactions.DeleteSavedRule`

Delete one saved permission rule.


## Service `Logs`

Frontends forward their own structured logs so backend logs correlate
with client-side behavior.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `IngestLog` | `POST /v2/logs` | `hya.v2.Logs.IngestLog` | `IngestLogRequest` | `IngestLogResponse` |

### `Logs.IngestLog`

Ingest one frontend log entry.


## Service `Mcp`

MCP control surface. Servers are managed as desired state mutated
through the app-owned MCP control handle; status composes desired and
observed state.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `OpenMcpSession` | `POST /v2/mcp/session (stream)` | `hya.v2.Mcp.OpenMcpSession` | `OpenMcpSessionRequest` | `OpenMcpSessionResponse` |
| `GetMcpStatus` | `GET /v2/mcp` | `hya.v2.Mcp.GetMcpStatus` | `GetMcpStatusRequest` | `GetMcpStatusResponse` |
| `AddMcpServer` | `POST /v2/mcp` | `hya.v2.Mcp.AddMcpServer` | `AddMcpServerRequest` | `McpServerStatus` |
| `ConnectMcp` | `POST /v2/mcp/{name}/connect` | `hya.v2.Mcp.ConnectMcp` | `ConnectMcpRequest` | `McpServerStatus` |
| `DisconnectMcp` | `POST /v2/mcp/{name}/disconnect` | `hya.v2.Mcp.DisconnectMcp` | `DisconnectMcpRequest` | `McpServerStatus` |
| `StartMcpAuth` | `POST /v2/mcp/{name}/auth` | `hya.v2.Mcp.StartMcpAuth` | `StartMcpAuthRequest` | `StartMcpAuthResponse` |
| `CompleteMcpAuth` | `POST /v2/mcp/{name}/auth/complete` | `hya.v2.Mcp.CompleteMcpAuth` | `CompleteMcpAuthRequest` | `McpServerStatus` |
| `RemoveMcpAuth` | `DELETE /v2/mcp/{name}/auth` | `hya.v2.Mcp.RemoveMcpAuth` | `RemoveMcpAuthRequest` | `RemoveMcpAuthResponse` |

### `Mcp.OpenMcpSession`

Create a root session with MCP peers supplied by a local client, or
attach them to an existing session (`session`). The first frame
identifies the session; closing the stream releases its peers.


### `Mcp.GetMcpStatus`

Status of every configured MCP server in a directory.


### `Mcp.AddMcpServer`

Add (or replace) one MCP server in desired state. The server is stored
even when it cannot start: a spawn or handshake failure is answered
with `state: MCP_SERVER_STATE_FAILED` and `error` (the call succeeds).
With `enabled: false` the server is stored without connecting
(`MCP_SERVER_STATE_DISCONNECTED`). Re-adding an unchanged config does
not reconnect.


### `Mcp.ConnectMcp`

Enable and connect one MCP server now. A connect failure is answered
with `state: MCP_SERVER_STATE_FAILED` and `error`; an unknown name is
`not_found`.


### `Mcp.DisconnectMcp`

Disconnect one MCP server.


### `Mcp.StartMcpAuth`

Begin an MCP server OAuth flow.


### `Mcp.CompleteMcpAuth`

Complete an MCP server OAuth flow.


### `Mcp.RemoveMcpAuth`

Remove stored MCP server credentials.


## Service `Messages`

Read surface over the projected transcript. This is a view over the
event log via the shared projection — the only durable read model.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ListMessages` | `GET /v2/sessions/{session}/messages` | `hya.v2.Messages.ListMessages` | `ListMessagesRequest` | `ListMessagesResponse` |
| `GetMessage` | `GET /v2/sessions/{session}/messages/{message}` | `hya.v2.Messages.GetMessage` | `GetMessageRequest` | `MessageInfo` |
| `DeleteMessagePart` | `DELETE /v2/sessions/{session}/messages/{message}/parts/{part}` | `hya.v2.Messages.DeleteMessagePart` | `DeleteMessagePartRequest` | `DeleteMessagePartResponse` |
| `GetSessionTodo` | `GET /v2/sessions/{session}/todo` | `hya.v2.Messages.GetSessionTodo` | `GetSessionTodoRequest` | `TodoList` |

### `Messages.ListMessages`

List the transcript messages of a session.


### `Messages.GetMessage`

Fetch one message with its parts.


### `Messages.DeleteMessagePart`

Delete one part of a message (message editing / redaction).


### `Messages.GetSessionTodo`

Read the session's todo list projection.


## Service `Process`

Process-wide surface: health, location metadata, the runtime config bag,
process disposal/upgrade, and the one-round-trip bootstrap snapshot.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `GetHealth` | `GET /v2/health` | `hya.v2.Process.GetHealth` | `GetHealthRequest` | `GetHealthResponse` |
| `GetLocation` | `GET /v2/location` | `hya.v2.Process.GetLocation` | `GetLocationRequest` | `LocationInfo` |
| `GetConfig` | `GET /v2/config` | `hya.v2.Process.GetConfig` | `GetConfigRequest` | `GetConfigResponse` |
| `UpdateConfig` | `PATCH /v2/config` | `hya.v2.Process.UpdateConfig` | `UpdateConfigRequest` | `GetConfigResponse` |
| `GetBootstrap` | `GET /v2/bootstrap` | `hya.v2.Process.GetBootstrap` | `GetBootstrapRequest` | `Bootstrap` |
| `HydrateTui` | `POST /v2/tui-hydrate` | `hya.v2.Process.HydrateTui` | `HydrateTuiRequest` | `HydrateTuiResponse` |
| `ReloadServer` | `POST /v2/server:reload` | `hya.v2.Process.ReloadServer` | `ReloadServerRequest` | `ReloadServerResponse` |
| `CheckUpdate` | `GET /v2/system/update/check` | `hya.v2.Process.CheckUpdate` | `CheckUpdateRequest` | `CheckUpdateResponse` |
| `ApplyUpdate` | `POST /v2/system/update:apply` | `hya.v2.Process.ApplyUpdate` | `ApplyUpdateRequest` | `ApplyUpdateResponse` |
| `RollbackUpdate` | `POST /v2/system/update:rollback` | `hya.v2.Process.RollbackUpdate` | `RollbackUpdateRequest` | `RollbackUpdateResponse` |

### `Process.GetHealth`

Liveness and version probe.


### `Process.GetLocation`

Identity of this backend process and the directory it serves.


### `Process.GetConfig`

Read the effective runtime configuration bag for a directory.


### `Process.UpdateConfig`

Deep-merge a JSON object into the runtime configuration bag.


### `Process.GetBootstrap`

Aggregated startup snapshot: config, catalogs, pending interactions,
and session summaries in a single round trip. Frontends call this once
at launch instead of fanning out over every list rpc.


### `Process.HydrateTui`

One-round-trip TUI startup hydration: process identity, project trust
check, optional project ensure, scoped catalogs with diagnostics,
sessions, initial session selection (or ephemeral creation) with
trailing messages and todos, TUI extensions, and bundle inventory.


### `Process.ReloadServer`

Trigger an online server hot-reload: Tier 1 (`binary = false`) reloads
config, providers, MCP declarations, and bundle runtime generations in
process; Tier 2 (`binary = true`) hands off listeners to an updated
`hya` binary on disk while draining active sessions without interruption.


### `Process.CheckUpdate`

Check whether a newer prebuilt `hya` release is available, whether
coordinated bundle updates are needed, and whether zero-downtime Tier 2
handoff is supported.


### `Process.ApplyUpdate`

Start a detached in-app `hya update` upgrade against the running
installation. Structured progress is streamed over `StreamGlobalEvents`
via `UpdateProgress` frames.


### `Process.RollbackUpdate`

Roll back the active release symlink to `previous` and perform a reverse
Tier 2 handoff on running daemons.


## Service `Project`

Project and VCS surface. A Project is a named, ordered,
non-empty list of absolute root directories on the backend machine; the
first root is the primary root. Sessions belong to at most one Project.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ListProjects` | `GET /v2/projects` | `hya.v2.Project.ListProjects` | `ListProjectsRequest` | `ListProjectsResponse` |
| `GetCurrentProject` | `GET /v2/projects/current` | `hya.v2.Project.GetCurrentProject` | `GetCurrentProjectRequest` | `ProjectInfo` |
| `ResolveProject` | `GET /v2/projects/resolve` | `hya.v2.Project.ResolveProject` | `ResolveProjectRequest` | `ResolveProjectResponse` |
| `EnsureProjectForPath` | `POST /v2/projects/ensure` | `hya.v2.Project.EnsureProjectForPath` | `EnsureProjectForPathRequest` | `EnsureProjectForPathResponse` |
| `GetProjectTrust` | `GET /v2/projects/trust` | `hya.v2.Project.GetProjectTrust` | `GetProjectTrustRequest` | `GetProjectTrustResponse` |
| `SetProjectTrust` | `PUT /v2/projects/trust` | `hya.v2.Project.SetProjectTrust` | `SetProjectTrustRequest` | `SetProjectTrustResponse` |
| `CreateProject` | `POST /v2/projects` | `hya.v2.Project.CreateProject` | `CreateProjectRequest` | `ProjectInfo` |
| `GetProject` | `GET /v2/projects/{project}` | `hya.v2.Project.GetProject` | `GetProjectRequest` | `ProjectInfo` |
| `UpdateProject` | `PATCH /v2/projects/{project}` | `hya.v2.Project.UpdateProject` | `UpdateProjectRequest` | `ProjectInfo` |
| `DeleteProject` | `DELETE /v2/projects/{project}` | `hya.v2.Project.DeleteProject` | `DeleteProjectRequest` | `DeleteProjectResponse` |
| `ListProjectDirectories` | `GET /v2/projects/{project}/directories` | `hya.v2.Project.ListProjectDirectories` | `ListProjectDirectoriesRequest` | `ListProjectDirectoriesResponse` |
| `InitProjectGit` | `POST /v2/projects/{project}/init-git` | `hya.v2.Project.InitProjectGit` | `InitProjectGitRequest` | `InitProjectGitResponse` |
| `GetVcsStatus` | `GET /v2/vcs` | `hya.v2.Project.GetVcsStatus` | `GetVcsStatusRequest` | `VcsStatus` |
| `GetVcsDiff` | `GET /v2/vcs/diff` | `hya.v2.Project.GetVcsDiff` | `GetVcsDiffRequest` | `GetVcsDiffResponse` |
| `ApplyPatch` | `POST /v2/vcs/apply` | `hya.v2.Project.ApplyPatch` | `ApplyPatchRequest` | `ApplyPatchResponse` |

### `Project.ListProjects`

List the Projects (archived ones are left out), most recently updated
first.


### `Project.GetCurrentProject`

The Project whose root contains the request's directory scope (its
`directory` field), matched like `ResolveProject`. `invalid_argument` without a scope or for a relative
scope; `not_found` when no Project contains it.


### `Project.ResolveProject`

The Project that contains `path`, without creating one: `project` is
unset when none does. A path inside several roots matches the longest
root. `invalid_argument` for a relative path or one with a `..`
component.


### `Project.EnsureProjectForPath`

The Project for a local working directory: the Project that contains
`path` (as `ResolveProject`), else a new Project named after the last
component of `path` whose only root is `path`. `created` tells which.
`invalid_argument` as for `ResolveProject`. A blocked path or Project
root returns `project_untrusted` (403 / gRPC PermissionDenied).


### `Project.GetProjectTrust`

Inspect a directory's recorded trust and detected repository artifacts.


### `Project.SetProjectTrust`

Record a trust decision for a canonical directory.


### `Project.CreateProject`

Create a Project. `invalid_argument` for an empty name, no roots, or a
relative root or one with a `..` component. Roots are normalized (`.`
components and trailing separators dropped) and de-duplicated; they need
not exist.


### `Project.GetProject`

Read one Project. `not_found` when it does not exist.


### `Project.UpdateProject`

Rename a Project and/or replace its roots, in one step. Running
sessions of the Project see new roots from their next turn.
`not_found` when it does not exist; `invalid_argument` as for
`CreateProject`.


### `Project.DeleteProject`

Delete a Project. `failed_precondition` while a non-archived root
session belongs to it; `not_found` when it does not exist. Archived and
deleted sessions keep the id, which then names no Project.


### `Project.ListProjectDirectories`

The roots of a Project, primary root first. `not_found` when it does
not exist.


### `Project.InitProjectGit`

Initialize git in the primary root of a Project that has no repository
yet. `not_found` when the Project does not exist.


### `Project.GetVcsStatus`

Repository status: branch, head, and changed files. Leaves the index unchanged.
`project_untrusted` when the directory's checkout trust is `none`.


### `Project.GetVcsDiff`

Unified diff of working-tree changes.
The repository's external diff and textconv drivers are not run.
Reports submodule changes as gitlink diffs and leaves the index unchanged.
Returns an error when a required Git object is unavailable locally.
`project_untrusted` when the directory's checkout trust is `none`.


### `Project.ApplyPatch`

Apply a unified diff patch to the working tree.
`project_untrusted` when the directory's checkout trust is `none`.


## Service `Pty`

PTY session surface for embedded terminals.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ListShells` | `GET /v2/pty/shells` | `hya.v2.Pty.ListShells` | `ListShellsRequest` | `ListShellsResponse` |
| `CreatePty` | `POST /v2/pty` | `hya.v2.Pty.CreatePty` | `CreatePtyRequest` | `PtySession` |
| `GetPty` | `GET /v2/pty/{id}` | `hya.v2.Pty.GetPty` | `GetPtyRequest` | `PtySession` |
| `UpdatePty` | `PUT /v2/pty/{id}` | `hya.v2.Pty.UpdatePty` | `UpdatePtyRequest` | `PtySession` |
| `DeletePty` | `DELETE /v2/pty/{id}` | `hya.v2.Pty.DeletePty` | `DeletePtyRequest` | `DeletePtyResponse` |
| `CreateConnectToken` | `POST /v2/pty/{id}/connect-token` | `hya.v2.Pty.CreateConnectToken` | `CreateConnectTokenRequest` | `CreateConnectTokenResponse` |
| `StreamPty` | `GET /v2/pty/{id}/connect (stream)` | `hya.v2.Pty.StreamPty` | `stream PtyClientFrame` | `PtyServerFrame` |

### `Pty.ListShells`

List available shell binaries on the host.


### `Pty.CreatePty`

Create a PTY session.


### `Pty.GetPty`

Read one PTY session's state.


### `Pty.UpdatePty`

Resize or otherwise update a PTY session.


### `Pty.DeletePty`

Terminate a PTY session.


### `Pty.CreateConnectToken`

Mint a one-time token authorizing a terminal connection.


### `Pty.StreamPty`

Bidirectional terminal stream: client sends input/resize/ping,
server replies output/exit/pong.


## Service `RelayControl`

Joins, leaves, inspects, and re-keys the relay this backend is hosted on.
Not to be confused with `hya.relay.v1.Relay`, the proxy's own protocol.

Loopback only: every rpc answers `permission_denied` to a request that
arrived through the relay (a link holder may not change the relay or
read or rotate the link away from the local owner), to a TCP peer that is
not a loopback address, and to a browser request (one with an `Origin`
or `Sec-Fetch-Site` header).

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `ConnectRelay` | `POST /v2/relay/connect` | `hya.v2.RelayControl.ConnectRelay` | `ConnectRelayRequest` | `ConnectRelayResponse` |
| `DisconnectRelay` | `POST /v2/relay/disconnect` | `hya.v2.RelayControl.DisconnectRelay` | `DisconnectRelayRequest` | `RelayStatus` |
| `GetRelayStatus` | `GET /v2/relay/status` | `hya.v2.RelayControl.GetRelayStatus` | `GetRelayStatusRequest` | `RelayStatus` |
| `GetRelayLink` | `GET /v2/relay/link` | `hya.v2.RelayControl.GetRelayLink` | `GetRelayLinkRequest` | `RelayLinkResponse` |
| `RotateRelayKey` | `POST /v2/relay/rotate` | `hya.v2.RelayControl.RotateRelayKey` | `RotateRelayKeyRequest` | `RelayLinkResponse` |

### `RelayControl.ConnectRelay`

Join a relay: load (or create) the relay identity and keep a host
control stream to `proxy_url`, reconnecting with backoff. Replaces any
current relay connection. Returns once the connector runs, before the
room is registered (see `GetRelayStatus`). `invalid_argument` for an
unparsable `proxy_url` or `transport`, or an unreadable CA file.


### `RelayControl.DisconnectRelay`

Leave the relay: close the control stream (the proxy releases the room)
and every open relay stream. Disconnecting while disconnected is not an
error.


### `RelayControl.GetRelayStatus`

The connector's state. Never contains key material.


### `RelayControl.GetRelayLink`

The full relay link — a secret: whoever holds it controls this backend.
`failed_precondition` while not connected to a relay.


### `RelayControl.RotateRelayKey`

Issue a new pre-shared key: every earlier link fails its next
handshake, and every open relay stream is closed. Persisted to the
identity file unless the identity is ephemeral. `link` is empty while
not connected. `failed_precondition` when there is no identity to
rotate (an in-memory database that never connected).


## Service `Session`

Session lifecycle surface. Sessions are the durable event-sourced roots;
every turn, message, and projection read hangs off a session id.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `CreateSession` | `POST /v2/sessions` | `hya.v2.Session.CreateSession` | `CreateSessionRequest` | `CreateSessionResponse` |
| `GetSession` | `GET /v2/sessions/{session}` | `hya.v2.Session.GetSession` | `GetSessionRequest` | `SessionInfo` |
| `ListSessions` | `GET /v2/sessions` | `hya.v2.Session.ListSessions` | `ListSessionsRequest` | `ListSessionsResponse` |
| `UpdateSession` | `PATCH /v2/sessions/{session}` | `hya.v2.Session.UpdateSession` | `UpdateSessionRequest` | `SessionInfo` |
| `DeleteSession` | `DELETE /v2/sessions/{session}` | `hya.v2.Session.DeleteSession` | `DeleteSessionRequest` | `DeleteSessionResponse` |
| `ForkSession` | `POST /v2/sessions/{session}/fork` | `hya.v2.Session.ForkSession` | `ForkSessionRequest` | `ForkSessionResponse` |
| `CompactSession` | `POST /v2/sessions/{session}/compact` | `hya.v2.Session.CompactSession` | `CompactSessionRequest` | `CompactSessionResponse` |
| `RefreshSessionContext` | `POST /v2/sessions/{session}/refresh-context` | `hya.v2.Session.RefreshSessionContext` | `RefreshSessionContextRequest` | `RefreshSessionContextResponse` |
| `RevertSession` | `POST /v2/sessions/{session}/revert` | `hya.v2.Session.RevertSession` | `RevertSessionRequest` | `RevertSessionResponse` |
| `ReloadSession` | `POST /v2/sessions/{session}/reload` | `hya.v2.Session.ReloadSession` | `ReloadSessionRequest` | `ReloadSessionResponse` |

### `Session.CreateSession`

Create a session, optionally as a child of an existing session and
optionally running the directory init turn.


### `Session.GetSession`

Fetch one session's projection summary.


### `Session.ListSessions`

List sessions, optionally scoped under one parent (subagent tree).
Archived root sessions are left out unless `include_archived` or
`archived_only` is set.


### `Session.UpdateSession`

Update mutable session fields: title, agent, model, background flag,
permission mode, and the archived flag of a root session.


### `Session.DeleteSession`

Delete a session and its event log.


### `Session.ForkSession`

Fork a session into a new session id. The fork copies the source's
visible messages (never those hidden by a pending revert): all of them
(the head), or those before `message_id`, or those started at or before
`until_seq`. The new session records its source (`SessionInfo
.forked_from`).


### `Session.CompactSession`

Compact a session's context using the configured method ladder.


### `Session.RefreshSessionContext`

Re-record a session's initial context at its next turn: the
environment, the `AGENTS.md` files, and the directory skill index it
recorded at its first turn (`InitialContextRecorded`) are discarded
(`InitialContextInvalidated`), so the next turn renders them from the
files as they are then. Every round reads the recorded context, so this
fails with `session_busy` while a turn runs. Only this session: each
subagent session keeps its own. The system prompt changes, so the next
request misses the provider's prompt cache once.


### `Session.RevertSession`

Revert a session to just before a user message (default: the last
one), or undo the pending revert (`undo`). A revert hides that user
message and every later message and restores the files their tool
calls changed; the next prompt or shell turn commits it. Fails with
`session_busy` while a turn runs.


### `Session.ReloadSession`

Explicitly rebind this session tree from its pinned generation to the
latest runtime generation (and signal a Tier 2 server handoff when
draining). Fails with `session_busy` while a turn runs unless
`force_cancel` is true.


## Service `Settings`

User configuration files: read them, and edit them key by key.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `GetSettings` | `GET /v2/settings` | `hya.v2.Settings.GetSettings` | `GetSettingsRequest` | `SettingsState` |
| `UpdateSettings` | `PATCH /v2/settings` | `hya.v2.Settings.UpdateSettings` | `UpdateSettingsRequest` | `SettingsState` |

### `Settings.GetSettings`

The user's `config.toml` and `permissions.toml`, with the keys a higher
layer (profile, environment, command line) overrides.


### `Settings.UpdateSettings`

Set or remove keys in one user file and return the new state. All edits
apply together or not at all: an edit that leaves the file invalid
fails the call and changes nothing.


## Service `Turn`

Turn admission and control surface.

| RPC | HTTP | gRPC | Request | Response |
|---|---|---|---|---|
| `CreateTurn` | `POST /v2/sessions/{session}/turns` | `hya.v2.Turn.CreateTurn` | `CreateTurnRequest` | `CreateTurnResponse` |
| `GetTurn` | `GET /v2/sessions/{session}/turns/{turn}` | `hya.v2.Turn.GetTurn` | `GetTurnRequest` | `TurnInfo` |
| `WaitTurn` | `POST /v2/sessions/{session}/turns/{turn}/wait` | `hya.v2.Turn.WaitTurn` | `WaitTurnRequest` | `TurnInfo` |
| `CancelTurn` | `POST /v2/sessions/{session}/turns/{turn}/cancel` | `hya.v2.Turn.CancelTurn` | `CancelTurnRequest` | `TurnInfo` |

### `Turn.CreateTurn`

Admit one turn into a session: a user prompt, a slash command, or a
direct shell execution. Returns as soon as the turn is admitted. There
is no server-side prompt queue: while another run owns the session the
call fails with `session_busy` (HTTP 409); clients queue follow-ups
themselves and submit after the assistant `messageFinished`.


### `Turn.GetTurn`

Read the current state of one turn.


### `Turn.WaitTurn`

Block until the turn reaches a terminal state or the timeout elapses.


### `Turn.CancelTurn`

Request cancellation of a running turn (cooperative abort).


## Messages

### `SetAgentEffortRequest`


| Field | Type | Description |
|---|---|---|
| `agent_id` (1) | `string` | Stable catalog agent id. |
| `effort` (2) | `string` | Effort label (`low`, `high`, `none`, …); empty clears the choice. |
| `directory` (3) | `string` | Directory scope whose catalog must know `agent_id` (its Project's bundle agents included); empty: the global catalog. |

### `AgentEffort`

One agent's saved runtime effort choice (empty when cleared).

| Field | Type | Description |
|---|---|---|
| `agent_id` (1) | `string` |  |
| `effort` (2) | `string` |  |

### `ModelEffortPreference`


| Field | Type | Description |
|---|---|---|
| `provider_id` (1) | `string` |  |
| `model_id` (2) | `string` |  |
| `effort` (3) | `string` |  |
| `updated_at` (4) | `int64` |  |

### `ListModelEffortPreferencesRequest`


| Field | Type | Description |
|---|---|---|

### `ListModelEffortPreferencesResponse`


| Field | Type | Description |
|---|---|---|
| `preferences` (1) | `repeated ModelEffortPreference` |  |

### `SetModelEffortPreferenceRequest`


| Field | Type | Description |
|---|---|---|
| `provider_id` (1) | `string` |  |
| `model_id` (2) | `string` |  |
| `effort` (3) | `string` |  |

### `AgentModelSelection`

A concrete provider/model selection.

| Field | Type | Description |
|---|---|---|
| `provider_id` (1) | `string` | Provider identifier. |
| `model_id` (2) | `string` | Provider-local model identifier. |

### `AgentModelState`

Effective model state for one catalog agent.

| Field | Type | Description |
|---|---|---|
| `agent_id` (1) | `string` | Stable catalog agent id. |
| `description` (2) | `string` | Human-readable agent description. |
| `mode` (3) | `string` | Selector role (`primary` or `subagent`). |
| `hidden` (4) | `bool` | Whether the agent is hidden from ordinary selection. |
| `configured` (5) | `bool` | Whether direct model/category configuration is present (such agents cannot take a remembered preference). |
| `settable` (6) | `bool` | Whether an automatic remembered preference can be set. |
| `preference` (7) | `AgentModelSelection` | Retained preference, including stale or configured rows. |
| `preference_available` (8) | `bool` | Whether the retained preference exactly matches the current catalog. |
| `effective` (9) | `AgentModelSelection` | Current effective model identity. |
| `source` (10) | `AgentModelSource` | Which tier resolved the effective model. |
| `configuration` (11) | `AgentModelSelection` | Model explicitly stored in the owning user configuration file. |
| `session_override` (12) | `AgentModelSelection` | Active root-session override captured for this agent. |
| `effort` (13) | `string` | The agent's default thinking effort (empty: its model's default). |
| `effort_source` (14) | `AgentEffortSource` | Which layer chose `effort`. |
| `configuration_path` (15) | `string` | Owning configuration file path, empty when no configuration exists. |

### `ListAgentModelsRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope for the agent binding (absolute). Optional: when both it and `session` are empty the global (project-less) binding is used. |
| `session` (2) | `string` | Bind against this session's runtime when non-empty (its workdir and session overrides); otherwise the directory root binding is used. |

### `ListAgentModelsResponse`


| Field | Type | Description |
|---|---|---|
| `agents` (1) | `repeated AgentModelState` | Effective state for every agent in the binding, stable id order. |

### `SetAgentModelRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope for the agent binding (absolute). Optional: when both it and `session` are empty the global (project-less) binding is used. |
| `session` (2) | `string` | Bind against this session's runtime when non-empty. |
| `agent_id` (3) | `string` | Stable catalog agent id whose preference is being set. |
| `preference` (4) | `optional AgentModelSelection` | New remembered preference; absent/null clears it. |

### `SaveAgentModelConfigurationRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope for the agent binding (absolute). Optional: when both it and `session` are empty the global (project-less) binding is used. |
| `session` (2) | `string` | Bind against this session's runtime when non-empty. |
| `agent_id` (3) | `string` | Stable catalog agent id whose configured model is being written. |
| `model` (4) | `optional AgentModelSelection` | New configured model; absent/null removes the agent's `model` leaf. |

### `ListProviderAuthRequest`


| Field | Type | Description |
|---|---|---|

### `ListProviderAuthResponse`


| Field | Type | Description |
|---|---|---|
| `provider_ids` (1) | `repeated string` | Sorted provider ids that have a stored credential file. |

### `OauthTokens`

OAuth tokens captured from a completed provider flow.

| Field | Type | Description |
|---|---|---|
| `access_token` (1) | `string` | Access token issued by the provider. |
| `refresh_token` (2) | `string` | Refresh token when the provider issued one. |
| `expires_at` (3) | `int64` | Token expiry as unix epoch seconds; 0 when unknown. |

### `SetProviderAuthRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory context for auth resolution. |
| `provider_id` (2) | `string` | Provider identifier the credentials belong to. |
| `api_key` (3) | `oneof `secret`: string` | Credential payload: an API key or captured OAuth tokens. Raw API key string. |
| `oauth` (4) | `oneof `secret`: OauthTokens` | OAuth token pair captured by the client. |

### `SetProviderAuthResponse`


| Field | Type | Description |
|---|---|---|
| `status` (1) | `AuthStatus` | Resulting auth status for the provider. |
| `provider` (2) | `ProviderInfo` | The provider after the live rebuild; unset when the id is not a configured provider. |
| `discovery` (3) | `DiscoveryOutcome` | Remote model-list fetch outcome when the save triggered one. |

### `RemoveProviderAuthRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory context for auth resolution. |
| `provider_id` (2) | `string` | Provider identifier whose credentials should be deleted. |

### `RemoveProviderAuthResponse`


| Field | Type | Description |
|---|---|---|
| `provider` (1) | `ProviderInfo` | The provider after the live rebuild; unset when the id is not a configured provider. |

### `ListProviderTypesRequest`


| Field | Type | Description |
|---|---|---|

### `ListProviderTypesResponse`


| Field | Type | Description |
|---|---|---|
| `types` (1) | `repeated ProviderType` | Presets first, then custom protocols, then sign-in flows. |

### `ProviderType`

One kind of provider a person can add.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Stable id: `preset:<id>` for a hya preset, `protocol:<kind>` for a custom endpoint, `bundle:<kind>` for a provider a bundle runs itself (a process provider, such as one that drives a local CLI), or `sign-in:<oauth_type>` for a sign-in flow. |
| `label` (2) | `string` | Short name for a picker. |
| `description` (3) | `string` | One line on what the type is for. |
| `auth` (4) | `ProviderTypeAuth` | How it authenticates. |
| `kind` (5) | `string` | Protocol `kind` the provider entry uses. |
| `suggested_provider_id` (6) | `string` | Provider id to suggest for a new provider; the person may change it. |
| `oauth_type` (7) | `string` | For `PROVIDER_TYPE_AUTH_SIGN_IN`: the flow's `oauth_type`. |
| `supports_loopback` (8) | `bool` | For a sign-in flow: whether it can finish through hya's loopback listener, which needs a browser on the server's machine. |
| `fields` (9) | `repeated FormField` | The form to show, in order. Keys a client passes on: `provider_id`, `base_url`, `api_key` and `proxy` to `UpsertProvider`, and `provider_id`, `label`, `base_url` and `proxy` to `StartProviderLogin`. |
| `bundle_id` (10) | `string` | Bundle that registered the protocol or sign-in flow, such as `anyin233/agy`; empty for hya's built-in protocol and presets. A type appears when its bundle is enabled and leaves when it is removed. |
| `requires_loopback` (11) | `bool` | Only offer this flow to clients with a browser on the server's machine. |

### `FormField`

One field of a form a server or bundle asks a client to show.

| Field | Type | Description |
|---|---|---|
| `key` (1) | `string` | Key the value is returned under. |
| `label` (2) | `string` | Label shown beside the field. |
| `help` (3) | `string` | One line of help under the label. |
| `kind` (4) | `FormFieldKind` | What the field holds. |
| `required` (5) | `bool` | Whether a value is needed to go on. |
| `default_value` (6) | `string` | Value to start with; empty for none. |
| `placeholder` (7) | `string` | Hint shown while the field is empty. |
| `choices` (8) | `repeated string` | For `FORM_FIELD_KIND_CHOICE`: the allowed values. |

### `StartProviderLoginRequest`


| Field | Type | Description |
|---|---|---|
| `provider_id` (1) | `string` | Provider id the account is saved under; created in `models.toml` when missing. |
| `oauth_type` (2) | `string` | Sign-in flow, a `ProviderType.oauth_type`. |
| `local` (3) | `bool` | The client runs on the server's machine, so a browser it opens can reach the server's loopback listener. When false, a flow that offers a pasted code uses it instead. A flow with requires_loopback is rejected. |
| `label` (4) | `string` | Optional account label (`[a-z0-9][a-z0-9_-]*`, not all digits). |
| `new_account` (5) | `bool` | Add another account instead of replacing the active one. |
| `account` (6) | `optional uint32` | Sign in again to this existing account id. |
| `base_url` (7) | `string` | Endpoint override for this account; empty keeps the flow's. |
| `proxy` (8) | `optional string` | `http://` or `https://` proxy for this provider. The sign-in's own HTTP goes through it, and it is written to the provider's `models.toml` entry. Absent or empty keeps the entry's current `proxy`, if any. |

### `ProviderLoginStep`

One step that needs the person.

| Field | Type | Description |
|---|---|---|
| `url` (1) | `string` | Page to open; empty when the step only asks for `fields`. |
| `verification_code` (2) | `string` | Code to type on that page (device-code flows). |
| `wait` (3) | `ProviderLoginWait` | How the flow waits. |
| `message` (4) | `string` | Instructions from the flow. |
| `open_browser` (5) | `bool` | Whether the flow expects the page opened in a browser right away. The server never opens one; the client does. |
| `fields` (6) | `repeated FormField` | For `PROVIDER_LOGIN_WAIT_ANSWER`: the form to answer. |

### `ProviderLoginResult`

What a finished sign-in saved.

| Field | Type | Description |
|---|---|---|
| `account` (1) | `uint32` | Account id under the provider. |
| `endpoint` (2) | `string` | Endpoint the account uses. |
| `models` (3) | `repeated string` | Models the provider listed right after sign-in; empty when the list could not be fetched yet. |
| `provider` (4) | `ProviderInfo` | The provider after the live rebuild; unset when it could not be read. |

### `ProviderLogin`


| Field | Type | Description |
|---|---|---|
| `login_id` (1) | `string` | Id for the other login calls. |
| `provider_id` (2) | `string` | Provider the account is saved under. |
| `oauth_type` (3) | `string` | Flow in use. |
| `state` (4) | `ProviderLoginState` | Where the sign-in is. |
| `step` (5) | `ProviderLoginStep` | Set while `state` is `PROVIDER_LOGIN_STATE_WAITING`. |
| `error` (6) | `string` | Set when `state` is `PROVIDER_LOGIN_STATE_FAILED`. |
| `result` (7) | `ProviderLoginResult` | Set when `state` is `PROVIDER_LOGIN_STATE_SUCCEEDED`. |
| `revision` (8) | `uint64` | Grows with every change; pass it to `GetProviderLogin.after`. |

### `GetProviderLoginRequest`


| Field | Type | Description |
|---|---|---|
| `login_id` (1) | `string` | Sign-in id. |
| `after` (2) | `uint64` | Wait for a revision newer than this one. |
| `wait_ms` (3) | `uint64` | Longest wait in milliseconds; 0 answers at once. Capped at 30000. |

### `AnswerProviderLoginRequest`


| Field | Type | Description |
|---|---|---|
| `login_id` (1) | `string` | Sign-in id. |
| `values` (2) | `map<string, string>` | Values of the current step's fields, by key. |

### `CancelProviderLoginRequest`


| Field | Type | Description |
|---|---|---|
| `login_id` (1) | `string` | Sign-in id. |

### `ListBundleApisRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Optional: with neither it nor `session`, the global view (installed and first-party bundles; no Project bundle) is listed. |
| `session` (2) | `string` | List the endpoints visible to this session (its own catalog scope, Project bundles included). Wins over `directory`. |

### `BundleApiInfo`

One endpoint a published bundle registers.

| Field | Type | Description |
|---|---|---|
| `bundle` (1) | `string` | Bundle identity id (for example `hya-extra/token-summary`). |
| `api` (2) | `string` | Endpoint id declared in the bundle manifest. |
| `method` (3) | `string` | HTTP method: `GET`, `POST`, `PUT`, `PATCH`, or `DELETE`. |
| `scope` (4) | `string` | Mount scope: `session` (`/v2/sessions/{session}/bundles/{bundle}/...`) or `global` (`/v2/bundles/{bundle}/api/...`). |
| `path` (5) | `string` | Path template below the mount, for example `/items/{id}`. |
| `description` (6) | `string` | Manifest description; empty when not declared. |
| `request_schema` (7) | `google.protobuf.Value` | JSON Schema of the request body; absent when not declared. |
| `response_schema` (8) | `google.protobuf.Value` | JSON Schema of the response body; absent when not declared. |

### `ListBundleApisResponse`


| Field | Type | Description |
|---|---|---|
| `apis` (1) | `repeated BundleApiInfo` | Endpoints sorted by bundle id, then endpoint id. |

### `InvokeSessionBundleApiRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session the endpoint is invoked for (must exist). |
| `bundle` (2) | `string` | Bundle identity id; contains `/`, so HTTP carries it percent-encoded as one path segment. |
| `method` (3) | `string` | HTTP method: `GET`, `POST`, `PUT`, `PATCH`, or `DELETE` (HTTP: the request method). |
| `path` (4) | `string` | Request path below the bundle mount with a leading `/` (for example `/items/42`); segments may be percent-encoded. |
| `query` (5) | `map<string, string>` | Query parameters passed to the process verbatim (HTTP: the query string). |
| `body` (6) | `google.protobuf.Value` | JSON request body; absent for none (HTTP: the request body, at most 512 KiB). |
| `body_json` (7) | `optional bytes` | Alternative gRPC input containing UTF-8 JSON bytes. Set only one body field. |

### `InvokeGlobalBundleApiRequest`


| Field | Type | Description |
|---|---|---|
| `bundle` (1) | `string` | Bundle identity id (HTTP: one percent-encoded path segment). |
| `method` (2) | `string` | HTTP method: `GET`, `POST`, `PUT`, `PATCH`, or `DELETE`. |
| `path` (3) | `string` | Request path below the bundle mount with a leading `/`. |
| `query` (4) | `map<string, string>` | Query parameters passed to the process verbatim. |
| `body` (5) | `google.protobuf.Value` | JSON request body; absent for none (at most 512 KiB). |
| `body_json` (6) | `optional bytes` | Alternative gRPC input containing UTF-8 JSON bytes. Set only one body field. |

### `BundleApiResponse`

One served bundle API call (the gRPC reply; HTTP returns `body` verbatim
with `status` as the HTTP status).

| Field | Type | Description |
|---|---|---|
| `bundle` (1) | `string` | Bundle identity id. |
| `api` (2) | `string` | Matched endpoint id. |
| `status` (3) | `uint32` | Status the bundle process answered, in 200..=599. |
| `content_type` (4) | `string` | Media type of `body`: `application/json`, or empty when there is no body. |
| `body` (5) | `google.protobuf.Value` | Legacy JSON answer; numbers in this field are doubles. |
| `body_json` (6) | `optional bytes` | UTF-8 JSON answer preserving exact integer values; absent for an empty body. |

### `ModelRef`

Provider/model identity pair. `model_id` is provider-local.

| Field | Type | Description |
|---|---|---|
| `provider_id` (1) | `string` | Provider identifier as configured (e.g. `anthropic`). |
| `model_id` (2) | `string` | Provider-local model identifier (e.g. `claude-sonnet-4-6`). |
| `variant` (3) | `string` | Optional reasoning variant suffix (e.g. `high`). |

### `ListAgentsRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Optional: empty lists the global view (no project sources). |
| `page` (2) | `PageRequest` | Standard pagination controls. |
| `session` (3) | `string` | List agents from this session's pinned runtime generation instead of the latest scope generation. Wins over `directory`. |

### `AgentSummary`

One selectable agent.

| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | Agent name used in `CreateSessionRequest.agent`. |
| `model` (2) | `ModelRef` | Default model the agent runs on. |
| `description` (3) | `string` | One-line description for pickers. |
| `hidden` (4) | `bool` | Whether the agent is hidden from default pickers. |

### `ListAgentsResponse`


| Field | Type | Description |
|---|---|---|
| `agents` (1) | `repeated AgentSummary` | Agents bound to the directory. |
| `page` (2) | `PageInfo` | Pagination outcome. |

### `ListModelsRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `provider_id` (2) | `string` | Restrict to one provider when non-empty. |
| `page` (3) | `PageRequest` | Standard pagination controls. |

### `ModelSummary`

One selectable model.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Fully qualified model reference string (`provider/model`). |
| `provider_id` (2) | `string` | Provider identifier. |
| `model_id` (3) | `string` | Provider-local model identifier. |
| `display_name` (4) | `string` | Display name when the provider publishes one. |
| `reasoning` (5) | `optional bool` | Whether the model supports reasoning effort variants, as declared by its metadata (the remote model list or the config `reasoning` field); unset when unknown. An unknown model still accepts the provider family's effort variants at runtime. |
| `auth` (6) | `AuthStatus` | Auth state of the owning provider route. |
| `context_limit` (7) | `uint64` | Context window in tokens from the model's metadata (config `limit.context`, else the remote model list); 0 (omitted) when unknown. With no known window the runtime sizes compaction against a 200000-token fallback. |
| `output_limit` (8) | `uint64` | Maximum output tokens from the model's metadata (config `limit.output`, else the remote model list); 0 (omitted) when unknown. |
| `source` (9) | `string` | Where the row comes from: `remote` (the provider's remote model list, via the model cache), `config` (only a `models:` entry in `config.yaml`), `override` (both; config fields win field by field), or `offline` (the built-in `hya/offline` row). |
| `image_input` (10) | `optional bool` | Whether the model accepts image input (config `modalities.input` contains `image`); unset when unknown. Prompt turns with attachments are refused only when this is `false`. |
| `reasoning_variants` (11) | `repeated string` | Effort labels accepted by this model, in provider order. Empty when unknown or unsupported. |
| `reasoning_default` (12) | `optional string` | Explicit configured effort default. Empty when no default is selected. |

### `ListModelsResponse`


| Field | Type | Description |
|---|---|---|
| `models` (1) | `repeated ModelSummary` | Models matching the filter. |
| `page` (2) | `PageInfo` | Pagination outcome. |

### `ListProvidersRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `page` (2) | `PageRequest` | Standard pagination controls. |

### `ProviderSummary`

One provider route with aggregate auth state.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Provider identifier as configured. |
| `name` (2) | `string` | Human-readable provider name. |
| `auth` (3) | `AuthStatus` | Aggregate auth status across the provider's routes. |
| `website` (4) | `string` | Vendor documentation/auth URL when known. |
| `result` (5) | `string` | Model discovery outcome: `models`, `empty`, `unavailable`, `invalid`. |
| `kind` (6) | `string` | Config `kind` as written (a registered kind such as `openai`, or an alias); empty for the offline provider. |
| `base_url` (7) | `string` | Config `base_url`; empty for the offline provider. |
| `key_source` (8) | `string` | Where the provider's credential comes from: `saved` (an API key in `auth/<id>.yaml`), `oauth` (a saved OAuth bundle), `config` (an inline `api_key` in `config.yaml`), or `none`. Never the secret itself. |
| `model_count` (9) | `uint32` | Number of model rows the provider currently serves. |
| `proxy` (10) | `string` | Config `proxy`: the `http://` or `https://` proxy this provider's requests go through; empty when unset (the `HTTPS_PROXY` environment applies). Credentials in the URL are replaced by `***`. |

### `ListProvidersResponse`


| Field | Type | Description |
|---|---|---|
| `providers` (1) | `repeated ProviderSummary` | Providers visible in this directory. |
| `page` (2) | `PageInfo` | Pagination outcome. |
| `protocols` (3) | `repeated ProviderProtocol` | Provider kinds registered by the core and the enabled bundles, sorted by kind and without aliases; the same on every page. Empty when the server runs without provider control. |

### `ProviderProtocol`

One registered provider kind: a value `UpsertProviderRequest.kind` accepts.

| Field | Type | Description |
|---|---|---|
| `kind` (1) | `string` | Config `kind` label (for example `openai`, `anthropic`). |
| `description` (2) | `string` | One-line description of the wire protocol. |
| `supports_oauth` (3) | `bool` | Whether the kind has an OAuth login flow (`hya oauth login`). |

### `GetProviderRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `provider_id` (2) | `string` | Provider identifier. |

### `ProviderInfo`

Provider detail with its model rows.

| Field | Type | Description |
|---|---|---|
| `summary` (1) | `ProviderSummary` | Provider summary. |
| `models` (2) | `repeated ModelSummary` | Models exposed by this provider. |
| `supports_api_key` (3) | `bool` | Whether an API-key auth method is supported. |
| `supports_oauth` (4) | `bool` | Whether an OAuth flow is supported. |

### `UpsertProviderRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory context (unused; providers are process-wide). |
| `provider_id` (2) | `string` | Provider id: 1-64 ASCII letters, digits, `-`, or `_` (`hya` is reserved for the offline provider). |
| `kind` (3) | `string` | Protocol kind: one of `ListProvidersResponse.protocols` or one of its aliases (`openai-compatible` and `openai-completion` for `openai`); another value is rejected with `invalid_argument`. |
| `base_url` (4) | `string` | API root, `http://` or `https://` (for example `https://api.openai.com/v1`). |
| `api_key` (5) | `optional string` | API key to save in `auth/<id>.yaml`; absent or empty keeps the current credential. |
| `proxy` (6) | `optional string` | `http://` or `https://` proxy to send this provider's requests through (for example `http://127.0.0.1:7890`), overriding `HTTPS_PROXY`. Absent keeps the current setting; empty removes it; a value is written to the provider's `models.toml` entry. Another scheme is rejected with `invalid_argument`. |

### `RefreshProviderRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory context (unused; providers are process-wide). |
| `provider_id` (2) | `string` | Configured provider id. |

### `RefreshBundlesRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope: its Project's bundles are refreshed too; empty: global. |
| `session` (2) | `optional string` | Session whose root tree should activate the refreshed stateless bundles. When set, the session determines the scope and directory. |

### `RefreshBundlesResponse`


| Field | Type | Description |
|---|---|---|
| `generation` (1) | `uint64` | Runtime configuration generation now bound for the scope. |
| `bundles` (2) | `repeated RefreshedBundle` | Every bundle published for the scope after the refresh. |
| `errors` (3) | `repeated BundleRefreshError` | Refresh failures; each kept the previous generation published. |
| `scope` (4) | `string` | `global`, `directory` (not inside a registered Project: no project bundles load), or `project`. |
| `session_idle_secs` (5) | `optional uint64` | The backend's idle interval for stateless bundle activation. |

### `RefreshedBundle`


| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` |  |
| `version` (2) | `string` |  |
| `prepared_digest` (3) | `string` | Prepared bundle digest (`hya bundle info` shows the same value). |
| `scope` (4) | `string` | `user` (installed registry, first-party included) or `project`. |

### `BundleRefreshError`


| Field | Type | Description |
|---|---|---|
| `bundle_id` (1) | `string` | Bundle the failure names; empty when the refresh cannot attribute it. |
| `message` (2) | `string` |  |

### `ListBundlesRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Absolute inventory directory. Surrounding whitespace is trimmed. An empty value lists user and first-party bundles only. |
| `session` (2) | `string` | Optional session id to inspect the bundle inventory visible to that session's pinned generation. |

### `ListBundlesResponse`


| Field | Type | Description |
|---|---|---|
| `bundles` (1) | `repeated BundleSummary` | Sorted by id, then scope (`project`, `user`, `first_party`). |

### `BundleSummary`

One bundle as installed or shipped.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` |  |
| `version` (2) | `string` |  |
| `publisher` (3) | `string` |  |
| `scope` (4) | `string` | `user` (installed registry), `project` (`<directory>/.hya/bundles`), or `first_party` (shipped with hya). |
| `kind` (5) | `string` | Manifest kind: `AgentBundle`, `AgentSetBundle`, `WorkflowBundle`, or `Plugin`. |
| `state` (6) | `string` | `active`, `shadowed` (a bundle in a higher scope claims the id or namespace), `disabled`, `inactive` (unmet prerequisites), or `unreadable`. |
| `enabled` (7) | `bool` | False after `SetBundleEnabled(false)` in this backend's profile. |
| `removable` (8) | `bool` | `UninstallBundle` can remove it (not first-party). |
| `description` (9) | `string` | Manifest description, if any. |
| `prepared_digest` (10) | `string` | Prepared bundle digest; empty when unreadable. |
| `error` (11) | `string` | Why the bundle is unreadable or inactive. Empty otherwise. |
| `components` (12) | `BundleComponents` |  |

### `BundleComponents`

What a bundle contributes, by id.

| Field | Type | Description |
|---|---|---|
| `agents` (1) | `repeated string` |  |
| `skills` (2) | `repeated string` |  |
| `tools` (3) | `repeated string` |  |
| `mcp_servers` (4) | `repeated string` |  |
| `permission_modes` (6) | `repeated string` |  |
| `apis` (7) | `repeated string` |  |
| `hooks` (8) | `uint32` |  |
| `tui` (9) | `bool` | The bundle declares a TUI extension (`tui:`). |
| `tui_permissions` (10) | `repeated string` | The TUI extension's permissions. |

### `InstallBundleRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope of the refresh, and the target of a `project` install. |
| `path` (2) | `string` | Absolute path of a `.hyabundle` package on the backend's machine. |
| `project` (3) | `bool` | Install into `<directory>/.hya/bundles` instead of the user registry. |
| `overwrite` (4) | `bool` | Replace an installed bundle with the same id even at a lower version. |

### `UninstallBundleRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` |  |
| `bundle_id` (2) | `string` |  |
| `project` (3) | `bool` | Remove it from `<directory>/.hya/bundles` instead of the user registry. |

### `SetBundleEnabledRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` |  |
| `bundle_id` (2) | `string` |  |
| `enabled` (3) | `bool` |  |

### `BundleChange`

The bundle a management call changed and the refresh that followed.

| Field | Type | Description |
|---|---|---|
| `bundle_id` (1) | `string` |  |
| `refresh` (2) | `RefreshBundlesResponse` |  |

### `InstallRegistryBundleRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope of the refresh that follows. |
| `bundle` (2) | `string` | Bundle id (`publisher/name`), optionally pinned as `publisher/name@1.2.3`. |
| `registry` (3) | `string` | When omitted, use the first registry offering each requested id and version. |
| `overwrite` (4) | `bool` | Replace installed bundles that claim the same namespace. |

### `UpdateBundlesRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope of the refresh that follows. |
| `bundles` (2) | `repeated string` | Releases to install, each `publisher/name@1.2.3` (or `publisher/name` for the newest), one per bundle; a client sends the releases it showed. |
| `registry` (3) | `string` | When omitted, use the first registry offering each requested id and version. |

### `BundlesUpdate`

The bundles an update installed and the one refresh that followed.

| Field | Type | Description |
|---|---|---|
| `bundle_ids` (1) | `repeated string` | Ids of the requested bundles, in request order. |
| `refresh` (2) | `RefreshBundlesResponse` |  |

### `ListBundleRegistriesRequest`


| Field | Type | Description |
|---|---|---|

### `ListBundleRegistriesResponse`


| Field | Type | Description |
|---|---|---|
| `registries` (1) | `repeated BundleRegistryInfo` | In the order installs try them. |

### `BundleRegistryInfo`

One bundle registry.

| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | Name `--registry` and `registry` fields take; `official` is hya's own. |
| `url` (2) | `string` | Root URL of the registry (it serves `v2/index.json`). |
| `official` (3) | `bool` | hya's official registry, whose artifacts must carry Sigstore proofs. |

### `AddBundleRegistryRequest`


| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | ASCII letters, digits, `-`, `_` and `.`. |
| `url` (2) | `string` | Root URL: `https://`, `http://` on a loopback host, or `file://`. |

### `RemoveBundleRegistryRequest`


| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` |  |

### `RemoveBundleRegistryResponse`


| Field | Type | Description |
|---|---|---|
| `registries` (1) | `repeated BundleRegistryInfo` | The registries left, in order. |

### `SearchRegistryBundlesRequest`


| Field | Type | Description |
|---|---|---|
| `query` (1) | `string` | Matched case-insensitively against id, summary, tags and capabilities; empty lists every bundle. |
| `registry` (2) | `string` | Only this registry; empty searches all of them. |

### `SearchRegistryBundlesResponse`


| Field | Type | Description |
|---|---|---|
| `bundles` (1) | `repeated RegistryBundle` | Sorted by registry order, then id. |
| `errors` (2) | `repeated BundleRegistryError` | Registries that could not be read. |

### `RegistryBundle`

One bundle a registry offers, from its index.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | `publisher/name`. |
| `summary` (2) | `string` |  |
| `latest_version` (3) | `string` |  |
| `runtime_kind` (4) | `string` | `js`, `python`, `native`, ... |
| `trust_tier` (5) | `string` | `official`, `verified`, `community` or `local`. |
| `capabilities` (6) | `repeated string` | What it contributes, such as `providers` or `agents`. |
| `tags` (7) | `repeated string` |  |
| `supported_targets` (8) | `repeated string` | Platforms with a prebuilt archive; `any` for every platform. |
| `registry` (9) | `string` | Registry that lists it. |
| `installed_version` (10) | `string` | Version in the user registry; empty when not installed there. |

### `BundleRegistryError`


| Field | Type | Description |
|---|---|---|
| `registry` (1) | `string` |  |
| `message` (2) | `string` |  |

### `SetProviderModelRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory context (unused; providers are process-wide). |
| `provider_id` (2) | `string` | Configured provider id. |
| `model_id` (3) | `string` | Provider-local model id (may contain `/` and `:`). |
| `display_name` (4) | `optional string` | Patch semantics: an absent field keeps the entry's current value; a present field sets it, and `""` / `0` clears it. The entry is created when missing.  Display name written as the entry's `name`; absent keeps it, `""` removes it. |
| `context_limit` (5) | `optional uint32` | Context window written as `limit.context`; absent keeps it, 0 removes it. A value outside 0..=4294967295 (or not an integer) is `invalid_argument`. |
| `output_limit` (6) | `optional uint32` | Max output tokens written as `limit.output`; absent keeps it, 0 removes it. Must not exceed `context_limit` when both are set. |
| `reasoning` (7) | `optional bool` | Reasoning switch written as `reasoning: true|false`; absent keeps the current `reasoning` field (a detailed `reasoning:` mapping is kept when this is true). Only `RemoveProviderModel` clears it. |

### `RemoveProviderModelRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory context (unused; providers are process-wide). |
| `provider_id` (2) | `string` | Configured provider id. |
| `model_id` (3) | `string` | Provider-local model id whose config entry is removed. |

### `DiscoveryOutcome`

Outcome of one remote model-list fetch.

| Field | Type | Description |
|---|---|---|
| `ok` (1) | `bool` | True when the remote model list was fetched and parsed (possibly empty). |
| `result` (2) | `string` | `models`, `empty`, `auth_required`, `auth_rejected`, `unavailable`, `invalid`, or `unsupported`. |
| `error_message` (3) | `string` | Bounded, non-secret failure description when `ok` is false. |
| `model_count` (4) | `uint32` | Number of remote models fetched (and now in the model cache). |

### `ProviderUpdate`

A provider after a change, applied live.

| Field | Type | Description |
|---|---|---|
| `provider` (1) | `ProviderInfo` | The provider with its effective model rows. |
| `discovery` (2) | `DiscoveryOutcome` | Remote model-list fetch outcome; unset when the call did not fetch. |

### `TestProviderModelRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory context (unused; providers are process-wide). |
| `provider_id` (2) | `string` | Configured provider id. |
| `model_id` (3) | `string` | Provider-local model id to probe. |

### `TestProviderModelResponse`


| Field | Type | Description |
|---|---|---|
| `ok` (1) | `bool` | True when the reply stream completed without an error (a `length` finish is a normal reply: the probe caps output at one token). |
| `text` (2) | `string` | Text the model returned (often one token or empty). |
| `finish_reason` (3) | `string` | Finish reason when the provider reported one: `stop`, `length`, `tool_calls`, `cancelled`, or `error`. |
| `error_code` (4) | `string` | Stable failure class when `ok` is false: `http_<status>`, `transport`, `timeout`, `unknown_model`, `incompatible`, `decode`, `auth_expired`, or `provider_error`. |
| `error_message` (5) | `string` | Bounded provider failure message when `ok` is false. |
| `latency_ms` (6) | `uint32` | Wall-clock time of the probe in milliseconds. |

### `ListCommandsRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Optional: empty lists the global view (no project sources). |
| `page` (2) | `PageRequest` | Standard pagination controls. |
| `session` (3) | `string` | List the catalog this session's command turns expand against instead: its recorded workdir, its Project's roots, and the `skill:<name>` rows of the bundle and plugin skills its agent can load. Wins over `directory`. `not_found` for an unknown session. |

### `CommandSummary`

One slash-command entry.

| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | Command name without the leading `/`. A skill is named `skill:<name>` (the reserved skill namespace); no other command uses that prefix. |
| `description` (2) | `string` | One-line description for completion UIs. |
| `argument_hint` (3) | `string` | Argument hint shown after the command name: `<arg>` marks a required argument, `[arg]` an optional one (`[request]` for every skill). |
| `hints` (5) | `repeated string` | Positional/flag hints from the command template, in template order. |
| `source` (6) | `string` | Where the command was discovered (`command`, `skill`, ...). |
| `template` (7) | `string` | Expansion template (positional `$1`/`$ARGUMENTS` placeholders); for a skill, its body, sent as a `<skill>` block with the arguments after it. |
| `agent` (8) | `string` | Agent the command run binds when authored. |
| `model` (9) | `string` | Model the command run binds when authored. |
| `subtask` (10) | `optional bool` | Whether the command runs as a detached subtask. |
| `scope` (11) | `string` | Where it is defined: `builtin` (the client-side rows and the `hya/core-commands` templates), `project` (`.hya/commands` of the directory or a Project root), `user` (`~/.config/hya/commands`); a skill row carries its `SkillSummary.source` (`project`, `user`, `bundle`, `builtin`). |

### `ListCommandsResponse`


| Field | Type | Description |
|---|---|---|
| `commands` (1) | `repeated CommandSummary` | Commands visible in this directory. |
| `page` (2) | `PageInfo` | Pagination outcome. |
| `diagnostics` (3) | `repeated CatalogDiagnostic` | Command files the catalog skipped or warns about (the same list on every page). |

### `CatalogDiagnostic`

A resource file a catalog skipped or warns about, for clients to show.

| Field | Type | Description |
|---|---|---|
| `path` (1) | `string` | The file it is about. |
| `kind` (2) | `string` | What is wrong: for a skill `invalid` (no or unclosed frontmatter, YAML that does not parse), `missing_name`, `missing_description`, `collision` (a skill of the same name was found first; this one is not listed), `name` (breaks the Agent Skills naming rule: lowercase letters, digits, and single hyphens, at most 64 characters), or `description_length` (over 1024 characters); for a command `reserved` (named `skill:…`) or `invalid` (frontmatter that does not parse). Only `name` and `description_length` leave the skill listed. |
| `message` (3) | `string` | One line for a person. |

### `ListSkillsRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Optional: empty lists the global view (no project sources). |
| `page` (2) | `PageRequest` | Standard pagination controls. |
| `session` (3) | `string` | List what this session's agent can load with the `skill` tool instead: the skills of its recorded workdir and Project roots, the built-in ones, and the bundle and plugin skills its agent selects. Wins over `directory`. `not_found` for an unknown session. |

### `SkillSummary`

One invocable skill.

| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | Skill name: `/skill:<name>` runs it, and the `skill` tool loads it by this name. |
| `description` (2) | `string` | One-line description of what the skill does. |
| `source` (3) | `string` | Where the skill was discovered: `builtin` (compiled in), `bundle` (a runtime resource), `project` (under the directory or a Project root), or `user` (any other file, such as `~/.codex/skills`). |
| `content` (4) | `string` | The skill's markdown body: the text after its frontmatter. |
| `location` (5) | `string` | Where the skill file lives (`<built-in>` for compiled-in skills). |
| `disable_model_invocation` (6) | `bool` | `disable-model-invocation: true` in its frontmatter: the model's skill index leaves it out; `/skill:<name>` still runs it. |
| `bundle_id` (7) | `string` | The bundle or plugin that contributes it (`source: bundle`), e.g. `hya/alpha` or `plugin:toolbox`; empty otherwise. |

### `ListSkillsResponse`


| Field | Type | Description |
|---|---|---|
| `skills` (1) | `repeated SkillSummary` | Skills visible in this directory. |
| `page` (2) | `PageInfo` | Pagination outcome. |
| `diagnostics` (3) | `repeated CatalogDiagnostic` | Skill files the catalog skipped or warns about (the same list on every page). |

### `ListToolsRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `page` (2) | `PageRequest` | Standard pagination controls. |
| `session` (3) | `string` | Optional session id to list tools from that session's pinned runtime generation. |

### `ToolSummary`

One tool registry entry.

| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | Canonical tool name. |
| `description` (2) | `string` | One-line description of the tool's contract. |
| `kind` (3) | `string` | Tool origin: `builtin`, `mcp`, or `plugin`. |
| `hidden` (4) | `bool` | Whether the name is a hidden alias. |

### `ListToolsResponse`


| Field | Type | Description |
|---|---|---|
| `tools` (1) | `repeated ToolSummary` | Tools visible in this directory. |
| `page` (2) | `PageInfo` | Pagination outcome. |

### `ListPermissionModesRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Optional: with neither it nor `session`, the global view is listed. |
| `session` (2) | `string` | List the modes `UpdateSession.permission_mode` accepts for this session (its own catalog scope). Wins over `directory`. |

### `PermissionModeSummary`

One selectable session permission mode.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Built-in mode id or `<bundle-id>/<mode-id>` for `UpdateSession.permission_mode`. |
| `title` (2) | `string` | Short human-readable name. |
| `description` (3) | `string` | Longer description; empty when the bundle declares none. |
| `source` (4) | `string` | `builtin` or the id of the bundle that declares the mode. |

### `ListPermissionModesResponse`


| Field | Type | Description |
|---|---|---|
| `modes` (1) | `repeated PermissionModeSummary` | Built-in modes first, then bundle modes sorted by bundle and mode id. |

### `ListTuiExtensionsRequest`

List verified, prepared frontend extension descriptors visible in a directory.

| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Empty lists the global view. |
| `session` (2) | `string` | Optional session id: when set, return the TUI extensions belonging to that session's pinned runtime generation so active sessions stay isolated. |

### `TuiExtensionDescriptor`


| Field | Type | Description |
|---|---|---|
| `bundle_id` (1) | `string` |  |
| `bundle_version` (2) | `string` |  |
| `prepared_digest` (3) | `string` |  |
| `api_version` (4) | `uint32` |  |
| `entry` (5) | `string` | Canonical bundle-relative entry path; guaranteed to be present in `files`. |
| `sdk` (6) | `string` |  |
| `permissions` (7) | `repeated string` |  |
| `files` (8) | `repeated TuiExtensionFile` | Every non-binary extension resource, sorted by canonical source path. |
| `first_party` (9) | `bool` | True only when the loaded bundle came from the trusted first-party inventory. |
| `cached` (10) | `bool` | True when the client already has the prepared bundle cache. |

### `TuiExtensionFile`


| Field | Type | Description |
|---|---|---|
| `path` (1) | `string` | Canonical bundle-relative source path. |
| `sha256` (2) | `string` | Lowercase hex SHA-256 digest of content bytes. |
| `content` (3) | `string` | UTF-8 source text. |

### `ListTuiExtensionsResponse`


| Field | Type | Description |
|---|---|---|
| `extensions` (1) | `repeated TuiExtensionDescriptor` |  |
| `generation` (2) | `uint64` | Runtime generation of the returned TUI extension descriptors. |

### `RemoveProviderRequest`


| Field | Type | Description |
|---|---|---|
| `provider_id` (1) | `string` | Provider to remove. |

### `RemoveProviderResponse`


| Field | Type | Description |
|---|---|---|
| `removed` (1) | `bool` | Whether `models.toml` had an entry for the provider. |
| `references` (2) | `repeated string` | `config.toml` keys that still name a model of the provider (such as `default_model`); they fail until changed. |

### `Error`

Stable, machine-readable HTTP error payload.

HTTP bindings render this payload inside an enclosing {"error": ...}
object. gRPC returns the corresponding canonical status and human-readable
message.

| Field | Type | Description |
|---|---|---|
| `code` (1) | `string` | Stable error code, e.g. `session_not_found`, `session_busy`. |
| `message` (2) | `string` | Human-readable explanation safe to show to an end user. |

### `PageRequest`

Standard list controls shared by every paginated rpc.

| Field | Type | Description |
|---|---|---|
| `cursor` (1) | `string` | Opaque cursor from a previous `PageInfo.next_cursor`; empty starts at the beginning. |
| `limit` (2) | `uint32` | Maximum entries to return; servers clamp to their own maximum. |

### `PageInfo`

Pagination outcome attached to every paginated response.

| Field | Type | Description |
|---|---|---|
| `next_cursor` (1) | `string` | Cursor to pass into the next `PageRequest`; empty when exhausted. |
| `has_more` (2) | `bool` | Whether more entries exist beyond this page. |

### `ListEventsRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier to replay. |
| `since_seq` (2) | `uint64` | Return only events with `seq` strictly greater than this value. |
| `limit` (3) | `uint32` | Maximum events to return; 0 uses the server default. |
| `include_raw` (4) | `bool` | When true, also return the canonical durable envelope JSON lines in `raw_envelopes` for tooling and test harnesses. The internal envelope shape is not a stable contract; clients must treat it as opaque. |

### `ListEventsResponse`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |
| `events` (2) | `repeated StreamEvent` | Replayed events in sequence order. |
| `next_seq` (3) | `uint64` | Highest `seq` contained in this response; pass as the next `since_seq`. |
| `raw_envelopes` (4) | `repeated string` | Canonical durable envelope JSON lines, present only when the request set `include_raw`. Internal shape; treat as opaque beyond replay. |

### `StreamSessionEventsRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier to stream. |
| `since_seq` (2) | `uint64` | Skip durable events with `seq` at or below this watermark. Live-only frames (`seq = 0`) are always delivered. No history is replayed. |
| `include_descendants` (3) | `bool` | Also deliver live interaction and compaction progress frames of every descendant session (subagents at any depth). Such a frame's `session` names the originating descendant. Also deliver SessionCostChanged when a descendant records usage. Durable events stay per session. |

### `StreamGlobalEventsRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `since_seq` (2) | `uint64` | Skip durable events with `seq` at or below this watermark. Live-only frames (`seq = 0`) are always delivered. No history is replayed. |
| `interactions_only` (3) | `bool` | Deliver only interaction and session-list frames: the live interaction frames (`permissionRequested`, `questionRequested`, `interactionResolved`) of every session, the process-wide `catalogUpdated` and `projectsUpdated` notices, and the session-list frames of root sessions — durable `sessionStarted` and `sessionUpdated` (title, agent, model, permission mode, archived), live `sessionUpdated.busy`, live `sessionDeleted`, and durable `extensionEvent` notices of root sessions (a bundle's facts there, such as a team member archived or revived). Every other engine event (text, tools, messages, and any child session's list changes) is skipped. A `resync` frame means session-list frames were lost: list the sessions again. For a client that follows one session on its session stream and needs only the asks of the others and live session and Project lists. |

### `StreamFrame`

One frame on a live stream.

| Field | Type | Description |
|---|---|---|
| `event` (1) | `oneof `frame`: StreamEvent` | Frame payload; exactly one kind is set. A projected event. |
| `resync` (2) | `oneof `frame`: ResyncFrame` | Lag signal: replay from `last_seq` to recover. |

### `ResyncFrame`

Typed lag signal replacing the legacy SSE `resync` event name.

| Field | Type | Description |
|---|---|---|
| `last_seq` (1) | `uint64` | The watermark the stream was opened with (`since_seq`); a client that tracks its own last applied durable `seq` should replay from that. |

### `StreamEvent`

One curated projected event or live-only notification.

| Field | Type | Description |
|---|---|---|
| `seq` (1) | `uint64` | Monotonic sequence number within the session; 0 (omitted in protojson) for live-only frames, which `ListEvents` never returns. |
| `session` (2) | `string` | Owning session identifier. |
| `time_recorded` (3) | `google.protobuf.Timestamp` | When the event was recorded. |
| `session_started` (4) | `oneof `payload`: SessionStarted` | Event payload; exactly one kind is set. A session was created. |
| `session_updated` (5) | `oneof `payload`: SessionUpdated` | Session metadata changed (title, model, agent, background, permission mode, archived), or — live-only — a root session's busy state. |
| `message_started` (6) | `oneof `payload`: MessageStarted` | A message started (user admitted or assistant round began). |
| `message_finished` (7) | `oneof `payload`: MessageFinished` | A message reached a terminal state. |
| `part_started` (8) | `oneof `payload`: PartStarted` | A part was appended to a message. |
| `part_appended` (9) | `oneof `payload`: PartAppended` | Content was appended to a streaming part (text/reasoning deltas). |
| `part_completed` (10) | `oneof `payload`: PartCompleted` | A part reached its final form. |
| `tool_state_changed` (11) | `oneof `payload`: ToolStateChanged` | A tool call's execution state changed. |
| `permission_requested` (12) | `oneof `payload`: PermissionRequested` | A permission decision is pending. |
| `question_requested` (13) | `oneof `payload`: QuestionRequested` | A question is pending. |
| `interaction_resolved` (14) | `oneof `payload`: InteractionResolved` | A pending interaction was resolved. |
| `todo_updated` (15) | `oneof `payload`: TodoUpdated` | The session todo list changed. |
| `extension_event` (16) | `oneof `payload`: ExtensionEvent` | A bundle-owned extension event was recorded. |
| `tokens_recorded` (17) | `oneof `payload`: TokensRecorded` | Token usage was recorded for a round. |
| `compaction_applied` (18) | `oneof `payload`: CompactionApplied` | A compaction strategy was applied to the context. |
| `session_deleted` (19) | `oneof `payload`: SessionDeleted` | A root session was deleted (live-only, global stream). |
| `part_replaced` (20) | `oneof `payload`: PartReplaced` | A text or reasoning part's whole text was set (the durable record of a streamed text part, or a plugin rewrite of it). |
| `error_reported` (21) | `oneof `payload`: ErrorReported` | A runtime error was recorded; when it names a message, the turn that drove that message failed (`MessageInfo.error`). |
| `session_reverted` (22) | `oneof `payload`: SessionReverted` | The session was reverted (durable), or its pending revert was undone (`undone`). Re-read the session (`SessionInfo.revert`) and its messages: a revert hides `messageId` and every later message; an undo brings them back. A later `messageStarted` commits a pending revert. |
| `parts_added` (23) | `oneof `payload`: PartsAdded` | Complete parts were added to a message in one step (durable): the images attached to a prompt turn, as `AttachmentPart`s without their bytes. Append them to the message after its text. |
| `catalog_updated` (24) | `oneof `payload`: CatalogUpdated` | A catalog changed: the provider/model catalog (a provider was added, edited, or refreshed, a key was set or removed, or startup discovery finished; `project_id` empty), or one Project's catalog tier (its roots changed or it was deleted; `project_id` names it). Live-only and process-wide: `seq` is 0 and `session` is empty on every stream it reaches (global and session). Re-read `ListModels` / `ListProviders`, and the agent/command/skill catalogs of the affected scope (every scope when `project_id` is empty). |
| `server_stopping` (25) | `oneof `payload`: ServerStopping` | The server is shutting down (ADR-0023): the last frame of every live stream (global and session, SSE and gRPC) before it ends, and the only frame of a stream opened while shutting down. Live-only and process-wide (`seq` 0, empty `session`). `reason` says whether a client should start the next server itself; see `ServerStopping`. |
| `projects_updated` (26) | `oneof `payload`: ProjectsUpdated` | The Project list changed: a Project was created, updated, or deleted, a Project gained or lost a session, or a Project's `busy` flag changed. Live-only and process-wide, delivered on the global stream only (also with `interactions_only`): `seq` is 0 and `session` is empty. Re-read `ListProjects`. |
| `part_deleted` (27) | `oneof `payload`: PartDeleted` | A part was removed from a message (durable): a part deleted through `DeleteMessagePart`, or a part of a failed bare round attempt that is retried. Drop the part with this id from the message. |
| `session_grant_changed` (28) | `oneof `payload`: SessionGrantChanged` | A process-local session grant changed (live-only). |
| `job_updated` (29) | `oneof `payload`: JobUpdated` | A background job started, ended, or had its completion notice delivered (durable). Merge it into the job with the same id in `SessionInfo.jobs`, or append it when the id is new. |
| `compaction_progress` (30) | `oneof `payload`: CompactionProgress` | A compaction started or ended (live-only). |
| `session_cost_changed` (31) | `oneof `payload`: SessionCostChanged` | A descendant recorded usage. On scoped streams with include_descendants, this live-only notice (seq 0) names the watched ancestor. Re-read its SessionInfo for the current descendant-inclusive cost. |
| `server_generation_available` (32) | `oneof `payload`: ServerGenerationAvailable` | A newer Tier 2 server binary generation (or TUI build) is live while the current server process is draining active sessions. Live-only and process-wide (`seq` 0, empty `session`). Active streams stay open. |
| `session_generation_changed` (33) | `oneof `payload`: SessionGenerationChanged` | A session's runtime generation or pending-reload state changed. Live-only (`seq` 0, `session` names the root session). |
| `update_progress` (34) | `oneof `payload`: UpdateProgress` | Live progress update emitted while an in-app `ApplyUpdate` or `RollbackUpdate` runs. Live-only and process-wide (`seq` 0, empty `session`). |

### `SessionCostChanged`


| Field | Type | Description |
|---|---|---|

### `JobUpdated`

A background job changed. A start carries every field of the job; an end
carries `id`, `status`, `exit_code`, and `finished_at`; a delivered notice
carries `id` and `notified`. Fields left unset did not change.

| Field | Type | Description |
|---|---|---|
| `job` (1) | `BackgroundJob` | The changed fields of the job. |

### `ExtensionEvent`

Bundle-owned extension event emitted on a session stream.

| Field | Type | Description |
|---|---|---|
| `session_id` (1) | `string` | Owning session identifier. |
| `bundle` (2) | `string` | Bundle identifier that emitted the event (for example `hya/multi-agent`). |
| `kind` (3) | `string` | Bundle-defined event kind string. |
| `payload` (4) | `google.protobuf.Value` | Bundle-defined JSON payload. |

### `CatalogUpdated`

A catalog changed.

| Field | Type | Description |
|---|---|---|
| `project_id` (1) | `string` | The Project whose catalog tier changed; empty for a global change (provider/model catalog, or an unknown set of scopes). |
| `generation` (2) | `uint64` | New runtime generation published for the affected scope (0 if unchanged). |
| `bundles_changed` (3) | `bool` | True when bundle/extension/command/skill definitions changed (not just providers/models). |

### `ServerGenerationAvailable`

A newer Tier 2 server binary generation (or TUI build) is live.

| Field | Type | Description |
|---|---|---|
| `instance_id` (1) | `string` | Server instance id of the newly active generation. |
| `version` (2) | `string` | Release version of the newly active server generation. |
| `url` (3) | `string` | URL of the newly active server generation (may equal the main URL on same-port FD handoff). |
| `drain_url` (4) | `string` | Private loopback URL of this draining process for pinned-session controls (`CancelTurn`, `RespondInteraction`, `GetSession`, `ListMessages`, session stream). |
| `tui_build_id` (5) | `string` | Fingerprint of the installed TUI + SDK assets on disk next to the new server. |
| `current_process_draining` (6) | `bool` | True when the process emitting this frame is draining and no longer accepts new sessions. |
| `tui_web_build_id` (7) | `string` | Fingerprint of the installed `hya-tui-web` static assets on disk next to the new server. |

### `UpdateProgress`

Live progress notification for an in-flight system update or rollback.

| Field | Type | Description |
|---|---|---|
| `phase` (1) | `string` | Machine phase identifier (`checking`, `downloading`, `verifying`, `staging`, `preflight`, `freezing`, `handoff`, `activating`, `rolling_back`, `done`, `failed`). |
| `percent` (2) | `uint32` | Completion percentage (`0..=100`). |
| `version` (3) | `string` | Target release version being applied or rolled back to, when known. |
| `detail` (4) | `string` | Human-readable status detail for the current phase. |
| `done` (5) | `bool` | True when the update operation has reached a terminal state (success or failure). |
| `error` (6) | `string` | Non-empty error text when the update failed. |

### `SessionGenerationChanged`

A session's pinned generation or reload-pending state changed.

| Field | Type | Description |
|---|---|---|
| `runtime_generation` (1) | `uint64` | Runtime generation the session is currently pinned to. |
| `latest_generation` (2) | `uint64` | Latest runtime generation available for the session's scope. |
| `reload_pending` (3) | `bool` | True when a newer generation is waiting for `/reload` or interrupt+restart. |

### `ProjectsUpdated`

The Project list changed; carries no fields.

| Field | Type | Description |
|---|---|---|

### `ServerStopping`

Why the server is going away.

| Field | Type | Description |
|---|---|---|
| `reason` (1) | `string` | `stop`: stopped on purpose (`hya server stop`); do not start another. `restart`: `hya server restart`; a new server of the same database follows, attach to it. `handoff`: this draining server process released an idle/unpinned session to an already-live replacement generation; clients should silently reconnect without entering restart-wait. `signal`: SIGTERM/SIGINT/SIGHUP from anything else (a foreground `hya server` interrupted, a supervisor); treat like `stop`. A stream that ends without this frame lost its server unexpectedly (crash, kill, network). |

### `PartsAdded`

Complete parts added to a message in one step.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Owning message identifier. |
| `parts` (2) | `repeated PartInfo` | The added parts, in message order. |

### `PartDeleted`

A part removed from a message.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Owning message identifier. |
| `part` (2) | `string` | The removed part's identifier. |

### `SessionReverted`

A session revert or its undo.

| Field | Type | Description |
|---|---|---|
| `message_id` (1) | `string` | The reverted user message; empty for an undo. |
| `undone` (2) | `bool` | True for an undo (`RevertSession.undo`). |
| `files` (3) | `repeated RevertedFile` | Files the operation wrote (or could not restore). |

### `SessionStarted`

A session was created.

| Field | Type | Description |
|---|---|---|
| `agent` (1) | `string` | Agent name bound to the new session. |
| `model` (2) | `string` | Model reference string the session starts on. |
| `workdir` (3) | `string` | Absolute working directory of the session. |
| `parent` (4) | `string` | Parent session id when this is a child. |

### `SessionUpdated`

Session metadata changed.

| Field | Type | Description |
|---|---|---|
| `title` (1) | `optional string` | New title when changed. |
| `model` (2) | `optional string` | New model reference string when changed. |
| `agent` (3) | `optional string` | New agent name when changed. |
| `background` (4) | `optional bool` | New background flag when changed. |
| `permission_mode` (5) | `optional string` | New permission mode of the session tree when changed (emitted on the root session only). |
| `archived` (6) | `optional bool` | New archived flag of a root session when changed: `true` when it was archived, `false` when it was unarchived (explicitly or by a new turn). |
| `busy` (7) | `optional bool` | New busy state of a root session (`SessionInfo.busy`). It is `true` while a server run, engine turn, or native service holds the session busy, and `false` when all such work has finished. Live-only (`seq` 0), set alone, and only on the global stream (also with `interactions_only`); never on session streams and never replayed. |

### `SessionDeleted`

A session was deleted: its log is gone. Live-only (`seq` 0), for root
sessions only, on the global stream (also with `interactions_only`).

| Field | Type | Description |
|---|---|---|

### `MessageStarted`

A message started.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Message identifier. |
| `role` (2) | `Role` | Author role. |
| `agent` (3) | `string` | Agent the assistant turn runs as; empty for user, system, and shell messages. |
| `model` (4) | `string` | Model the assistant turn requested (`provider/model`); the model that finally served it is `MessageInfo.model`. Empty where `agent` is. |

### `MessageFinished`

A message reached a terminal state.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Message identifier. |
| `finish` (2) | `FinishReason` | Terminal finish reason. |
| `usage` (3) | `TokenUsage` | Token usage of the final round when the backend accounts it here. |
| `cause` (4) | `FinishCause` | Harness cause of the finish (cancel, shutdown, crash recovery, provider failure). |

### `PartStarted`

A part was appended to a message.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Owning message identifier. |
| `part` (2) | `string` | Part identifier. |
| `kind` (3) | `string` | Part kind discriminator matching `PartInfo.kind`. |
| `tool` (4) | `string` | Tool name when `kind` is `tool_call`. |
| `call_id` (5) | `string` | Tool call id when `kind` is `tool_call`. |

### `PartAppended`

Streaming delta appended to a part. Text, reasoning, and tool-input deltas
are live-only (`seq = 0`); toolStateChanged supplies complete tool input.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Owning message identifier. |
| `part` (2) | `string` | Part identifier. |
| `text_delta` (3) | `string` | Incremental delta: text for text/reasoning parts, a raw argument JSON fragment for `tool_call` parts (append to `ToolCallPart.input_json`). |

### `PartCompleted`

A part reached its final form.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Owning message identifier. |
| `part` (2) | `string` | Part identifier. |

### `PartReplaced`

A text or reasoning part's text was replaced wholesale. Clients set the
part's text to `text` (not append); it supersedes any live deltas they
accumulated for the same part id.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Owning message identifier. |
| `part` (2) | `string` | Part identifier. |
| `text` (3) | `string` | Full text of the part. |

### `ErrorReported`

A runtime error was recorded.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Message whose turn failed; empty for errors not tied to a message. |
| `code` (2) | `string` | Stable machine code (for example `provider_error`). |
| `error_message` (3) | `string` | Human-readable error text as the engine recorded it. |

### `ToolStateChanged`

A tool call's execution state changed.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Owning message identifier. |
| `part` (2) | `string` | Part identifier of the tool call. |
| `call_id` (3) | `string` | Matching call id (empty on a direct part overwrite). |
| `state` (4) | `ToolExecutionState` | New execution state. |
| `error_code` (5) | `string` | Stable error code when the call failed. |
| `error_message` (6) | `string` | Error text when the call failed, was denied, or was blocked. |
| `input_json` (7) | `string` | Full parsed arguments as JSON text; set when the call is requested (`RUNNING`) and replaces the streamed argument fragments. |
| `output_json` (8) | `string` | Output as JSON text when the call finished OK (same cap as stored). |
| `duration_ms` (9) | `uint64` | Wall time in milliseconds when the call finished OK. |
| `tool` (10) | `string` | Tool name when known (set on `RUNNING`). |

### `PermissionRequested`

A permission decision is pending.

| Field | Type | Description |
|---|---|---|
| `request` (1) | `string` | Pending interaction id; respond via `Interactions.RespondInteraction`. |
| `interaction` (2) | `Interaction` | Interaction summary (title, options, payload). |

### `QuestionRequested`

A question is pending.

| Field | Type | Description |
|---|---|---|
| `request` (1) | `string` | Pending interaction id; respond via `Interactions.RespondInteraction`. |
| `interaction` (2) | `Interaction` | Interaction summary (title, options, payload). |

### `InteractionResolved`

A pending interaction was resolved.

| Field | Type | Description |
|---|---|---|
| `request` (1) | `string` | Resolved interaction id. |

### `TodoUpdated`

The session todo list changed.

| Field | Type | Description |
|---|---|---|
| `items` (1) | `repeated TodoItem` | Full replacement todo list (the same rows `GetSessionTodo` returns). |

### `TokensRecorded`

Billed usage of one provider call. Durable: one per streaming round of an
assistant message, plus side calls (title, summarizer) made for the
session, which carry no `message`.

| Field | Type | Description |
|---|---|---|
| `message` (1) | `string` | Assistant message the round belongs to; empty for a side call. |
| `usage` (2) | `TokenUsage` | Usage of this one call (not a message sum). |
| `model` (3) | `string` | Model that served the call (`provider/model`). |
| `cost` (4) | `optional double` | USD charged for this call, using the price resolved at record time. Unset when the price is unknown; zero is an explicitly known cost. |

### `CompactionProgress`

Live-only compaction progress (`seq` is 0); never returned by `ListEvents`.
Delivered on the session stream and on ancestor streams with
`include_descendants`. Pair frames in order within each session: every
`active = true` is followed by exactly one `active = false`, also when the
compaction fails or its caller goes away.

| Field | Type | Description |
|---|---|---|
| `active` (1) | `bool` | True when compaction starts, false when it ends. |
| `manual` (2) | `bool` | True for a manually requested compaction. |

### `CompactionApplied`

A compaction folded part of the context behind a summary. Emitted by the
automatic mid-turn strategies and by a manual `CompactSession`.

| Field | Type | Description |
|---|---|---|
| `until_seq` (1) | `uint64` | Sequence of this compaction record. |
| `strategy` (2) | `string` | Strategy recorded by the host: `rewrite` for a host fold, or `native` when a bundle rewriter folded the context. Older records may carry other strategy names. |
| `message` (3) | `string` | System message carrying the summary (the transcript divider). |
| `folded_count` (4) | `uint32` | Number of messages folded behind the summary. |
| `manual` (5) | `bool` | Whether a client asked for it (`CompactSession`) rather than the context crossing its threshold. |

### `SessionGrantChanged`


| Field | Type | Description |
|---|---|---|
| `grant` (1) | `SessionGrant` |  |
| `change` (2) | `SessionGrantChange` |  |

### `Interaction`

One pending interaction request.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Interaction identifier used in `RespondInteraction`. |
| `session` (2) | `string` | Owning session identifier; empty for process-wide requests. |
| `type` (3) | `InteractionType` | Whether this is a permission or a question request. |
| `title` (4) | `string` | Short human-readable title (for example the tool call summary). |
| `detail` (5) | `string` | Longer explanation body when the backend provides one. |
| `options` (6) | `repeated string` | Selectable option labels when the request is multiple-choice. |
| `payload` (7) | `google.protobuf.Struct` | Structured payload as a JSON object. For a permission request: `action` (permission action, e.g. `bash`, `edit`), `resource` (the pattern being decided, e.g. the command or path), `always` (patterns an "always" reply saves), and, when the ask is correlated with a tool call, `messageId`, `callId`, `tool` (tool name), and `input` (the call's parsed arguments object exactly as recorded on the tool part: e.g. `command` for bash; the path and old/new text or patch for edit tools). For a question request: `questions`, every question of the request in order, each with `question`, `header`, `options` (`label`, `description`), `multiple` when true, and `custom` (whether a custom answer is accepted) when known. Free-text questions may include a `default` string. Omitted `custom` means option-only when options are listed, and free text when there are no options. `title`, `detail` and `options` above describe only the first question. |
| `time_created` (8) | `google.protobuf.Timestamp` | When the request was created. |
| `group` (9) | `PermissionGroupInfo` | Typed group details when the request supports grouped responses. |

### `ListInteractionsRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `session` (2) | `string` | Restrict to one session when non-empty. |
| `type` (3) | `InteractionType` | Restrict to one interaction type when set. |
| `page` (4) | `PageRequest` | Standard pagination controls. |

### `ListInteractionsResponse`


| Field | Type | Description |
|---|---|---|
| `interactions` (1) | `repeated Interaction` | Pending requests, oldest first. |
| `page` (2) | `PageInfo` | Pagination outcome. |

### `PermissionResponse`

Response to a permission request.

| Field | Type | Description |
|---|---|---|
| `allowed` (1) | `bool` | Whether the tool call is allowed to proceed. |
| `persist` (2) | `bool` | Persist the decision as a saved rule for future matching calls. |

### `QuestionAnswer`

Answer to one question of a question request.

| Field | Type | Description |
|---|---|---|
| `labels` (1) | `repeated string` | Chosen option labels. A single-choice question takes exactly one label. A multiple-choice question takes zero or more distinct labels. A label that matches no option is a custom answer, allowed only as the sole label of a question that accepts custom answers. A free-text question takes at most one entry, its text; none takes the question's default. |

### `QuestionResponse`

Answer a single-question request or reject a request in its entirety.

| Field | Type | Description |
|---|---|---|
| `answer` (1) | `string` | One option label or the free-form text for a single-question request. |
| `rejected` (2) | `bool` | Reject the whole request instead of answering it. |
| `unsupported_reason` (4) | `string` | Explain why the client cannot present the question request. Valid only when `rejected` is true and `answer` is empty. The tool receives this error. |

### `QuestionBatchResponse`

Answer a question request in full. Invalid responses leave it pending.

| Field | Type | Description |
|---|---|---|
| `answers` (1) | `repeated QuestionAnswer` | One answer per question, in the order of the request's `payload.questions`. |

### `RespondInteractionRequest`


| Field | Type | Description |
|---|---|---|
| `request` (1) | `string` | Interaction identifier being responded to. |
| `permission` (2) | `oneof `response`: PermissionResponse` | Response payload; exactly one kind is set and must match the request type. Answer a permission request. |
| `question` (3) | `oneof `response`: QuestionResponse` | Answer one question or reject the whole question request. |
| `permission_group` (4) | `oneof `response`: PermissionGroupResponse` |  |
| `question_batch` (5) | `oneof `response`: QuestionBatchResponse` | Answer the whole question request as a batch. Servers predating this field reject the missing response instead of applying an empty answer. |

### `RespondInteractionResponse`


| Field | Type | Description |
|---|---|---|
| `applied` (1) | `bool` | Whether the response was applied to a still-pending request. False means the request was already resolved elsewhere (idempotent replay). |

### `SavedRule`

A persisted permission rule. Deleting it revokes it live.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Rule identifier. |
| `permission` (2) | `RulePermission` | Effect of the rule. |
| `tool` (3) | `string` | Tool the rule matches: the exact tool or MCP tool name for a tool grant, `bash` for a command grant, or the action name (`read`, `edit`, `webfetch`, ...) for an action-wide grant. |
| `pattern` (4) | `string` | Pattern the rule matches: the exact command for a `bash` grant, `*` for an action-wide grant, empty for an exact tool grant. |
| `time_created` (5) | `google.protobuf.Timestamp` | When the rule was saved; absent for rules saved before creation times were recorded. |
| `project_id` (6) | `string` | Legacy Project ID for a SQLite grant, or `"global"` for a global rule. Project-scoped TOML rules use project_path. |
| `rule` (7) | `optional string` | Exact Claude Code rule text in permissions.toml. |
| `bucket` (8) | `optional string` | One of allow, ask, or deny. |
| `project_path` (9) | `optional string` | Canonical directory for a project-scoped rule, absent for global rules. |

### `ListSavedRulesRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Accepted for symmetry and ignored. Rules from every scope are listed. |
| `page` (2) | `PageRequest` | Standard pagination controls. |

### `ListSavedRulesResponse`


| Field | Type | Description |
|---|---|---|
| `rules` (1) | `repeated SavedRule` | Saved rules in stable id order. |
| `page` (2) | `PageInfo` | Pagination outcome. |

### `DeleteSavedRuleRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Accepted for symmetry and ignored: a rule id is unique across every Project and the global scope. |
| `rule` (2) | `string` | Rule identifier to delete. |

### `DeleteSavedRuleResponse`


| Field | Type | Description |
|---|---|---|

### `PermissionGroupMember`

A single permission check awaiting approval.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` |  |
| `message_id` (2) | `string` |  |
| `call_id` (3) | `string` |  |
| `action` (4) | `string` |  |
| `resource` (5) | `string` |  |
| `tool` (6) | `string` |  |
| `input` (7) | `google.protobuf.Struct` |  |

### `PermissionGroupInfo`


| Field | Type | Description |
|---|---|---|
| `group_key` (1) | `string` | Opaque identity of the normalized capability. |
| `group_pattern` (2) | `string` | Verbatim normalized pattern. |
| `effect_class` (3) | `string` |  |
| `member_count` (4) | `uint32` |  |
| `sample_members` (5) | `repeated PermissionGroupMember` | Up to three members, in request order, including the head. |
| `available_scopes` (6) | `repeated ApprovalScope` |  |

### `PermissionGroupResponse`


| Field | Type | Description |
|---|---|---|
| `decision` (1) | `PermissionGroupDecision` |  |
| `scope` (2) | `ApprovalScope` | Required for ALLOW only. |
| `budget` (3) | `optional uint32` | Positive execution limit for a temporary scoped grant. Absent means unlimited. |

### `ListInteractionMembersRequest`


| Field | Type | Description |
|---|---|---|
| `request` (1) | `string` |  |
| `page` (2) | `PageRequest` |  |

### `ListInteractionMembersResponse`


| Field | Type | Description |
|---|---|---|
| `members` (1) | `repeated PermissionGroupMember` |  |
| `page` (2) | `PageInfo` |  |

### `SessionGrant`

An active grant issued by a session. Step and turn grants are live-only;
session grants can be restored from the event log with their last durable budget.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` |  |
| `session` (2) | `string` |  |
| `tool_or_effect` (3) | `string` |  |
| `pattern` (4) | `string` |  |
| `remaining_budget` (5) | `optional uint32` | Current uses remaining. Omit when unlimited. |
| `scope` (6) | `ApprovalScope` |  |

### `ListSessionGrantsRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` |  |
| `page` (2) | `PageRequest` |  |

### `ListSessionGrantsResponse`


| Field | Type | Description |
|---|---|---|
| `grants` (1) | `repeated SessionGrant` |  |
| `page` (2) | `PageInfo` |  |

### `RevokeSessionGrantRequest`


| Field | Type | Description |
|---|---|---|
| `grant` (1) | `string` |  |
| `session` (2) | `string` |  |

### `RevokeSessionGrantResponse`


| Field | Type | Description |
|---|---|---|
| `revoked` (1) | `bool` |  |

### `IngestLogRequest`


| Field | Type | Description |
|---|---|---|
| `service` (1) | `string` | Which frontend surface emitted the entry (for example `tui`). |
| `level` (2) | `LogLevel` | Entry severity. |
| `message` (3) | `string` | Entry message text. |
| `extra` (4) | `google.protobuf.Struct` | Structured extras as a JSON object. |

### `IngestLogResponse`


| Field | Type | Description |
|---|---|---|

### `McpServerStatus`

Status of one MCP server.

| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | Server name as configured. |
| `state` (2) | `McpServerState` | Connection state. |
| `tools` (3) | `repeated string` | Namespaced tools exposed by this server (`mcp__server__tool`). |
| `error` (4) | `string` | Human-readable error when state is FAILED. |
| `auth_required` (5) | `bool` | Whether the server requires an OAuth login. |

### `GetMcpStatusRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |

### `GetMcpStatusResponse`


| Field | Type | Description |
|---|---|---|
| `servers` (1) | `repeated McpServerStatus` | Status of every configured server. |

### `CommandTransport`

stdio transport: launch a local command.

| Field | Type | Description |
|---|---|---|
| `command` (1) | `string` | Executable to launch. |
| `args` (2) | `repeated string` | Arguments passed to the executable. |
| `env` (3) | `map<string, string>` | Extra environment variables for the child process. |

### `UrlTransport`

HTTP/SSE transport: connect to a URL.

| Field | Type | Description |
|---|---|---|
| `url` (1) | `string` | Server base URL. |

### `AddMcpServerRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `name` (2) | `string` | Server name used in tool namespaces. |
| `command` (3) | `oneof `transport`: CommandTransport` | Transport definition; exactly one kind is set. Launch a local stdio server. |
| `url` (4) | `oneof `transport`: UrlTransport` | Connect to a remote HTTP server. |
| `enabled` (5) | `optional bool` | Whether the server starts enabled; defaults to true. |

### `ConnectMcpRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `name` (2) | `string` | Server name to connect. |

### `DisconnectMcpRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `name` (2) | `string` | Server name to disconnect. |

### `StartMcpAuthRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `name` (2) | `string` | Server name to authenticate. |

### `StartMcpAuthResponse`


| Field | Type | Description |
|---|---|---|
| `authorization_url` (1) | `string` | Authorization URL the client must open in a browser. |

### `CompleteMcpAuthRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `name` (2) | `string` | Server name completing the flow. |
| `code` (3) | `string` | Authorization code returned by the provider callback. |

### `RemoveMcpAuthRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `name` (2) | `string` | Server name whose credentials should be removed. |

### `RemoveMcpAuthResponse`


| Field | Type | Description |
|---|---|---|

### `SessionMcpPeer`

A named MCP peer supplied by a local client: either a stdio server the
client bridges through a private Unix socket (`socket`), or a remote
server the backend connects to itself (`url`). Exactly one is set.

| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` |  |
| `socket` (2) | `string` | Private `/tmp/hya-acp-*/peer-*` socket owned by the daemon user. |
| `url` (3) | `string` | `http`/`https` endpoint of a remote MCP server. |
| `transport` (4) | `string` | Remote transport: `http` (Streamable HTTP) or `sse` (HTTP+SSE). |
| `headers` (5) | `repeated McpHeader` | HTTP headers sent with every request to `url`. |

### `McpHeader`


| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` |  |
| `value` (2) | `string` |  |

### `OpenMcpSessionRequest`


| Field | Type | Description |
|---|---|---|
| `workdir` (1) | `string` | Existing absolute workspace directory. Ignored with `session`. |
| `model` (2) | `string` | Optional provider/model override. Ignored with `session`. |
| `peers` (3) | `repeated SessionMcpPeer` |  |
| `session` (4) | `string` | Attach the peers to this existing session instead of creating one. They replace any peers an earlier stream attached to it. |
| `ephemeral` (5) | `bool` | Create the new session ephemeral (see `CreateSessionRequest.ephemeral`). Ignored with `session`. |
| `temp_chat` (6) | `bool` | Create the new session as a temp chat (see `CreateSessionRequest.temp_chat`). Ignored with `session`. |

### `OpenMcpSessionResponse`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session id for subsequent Turns, Events and Interactions requests. |

### `TokenUsage`

Token accounting for one model round.

| Field | Type | Description |
|---|---|---|
| `input` (1) | `uint64` | Uncached input tokens of the round; excludes `cache_read` and `cache_write`, so the whole prompt is their sum. |
| `output` (2) | `uint64` | All generated tokens of the round, thinking included. |
| `reasoning` (3) | `uint64` | Thinking tokens within `output` when the provider reports them; 0 when it does not (the thinking split is then unknown, never estimated). |
| `cache_read` (4) | `uint64` | Prompt tokens served from cache. |
| `cache_write` (5) | `uint64` | Prompt tokens written to cache (cache creation). |
| `reasoning_unknown` (6) | `bool` | The provider did not report the thinking share of `output` (for a sum: at least one summed call did not), so `reasoning` undercounts. |

### `TextPart`

Text part of a message.

| Field | Type | Description |
|---|---|---|
| `text` (1) | `string` | Concatenated text content so far. |

### `ReasoningPart`

Model reasoning trace part.

| Field | Type | Description |
|---|---|---|
| `text` (1) | `string` | Concatenated reasoning content so far. |
| `variant` (2) | `string` | Reasoning variant tag when the route exposes one. |

### `ToolCallPart`

A tool invocation requested by the model. One part covers the whole call:
arguments, execution state, and (once finished) its output or error.

| Field | Type | Description |
|---|---|---|
| `call_id` (1) | `string` | Engine-issued call id. |
| `tool` (2) | `string` | Canonical tool name. |
| `input_json` (3) | `string` | Tool input as JSON text, in every state (empty while the arguments are still streaming and unparsed). |
| `state` (4) | `ToolExecutionState` | Execution state of the call. |
| `error_code` (5) | `string` | Stable structured error type when the call failed (e.g. `unknown`). |
| `error_message` (6) | `string` | Error text when the call failed, denied, or was blocked. |
| `output_json` (7) | `string` | Tool output as JSON text when the call finished OK: the stored output, under the same size cap the model saw. For the `task` tool it is `{title, metadata: {sessionId, parentSessionId, subagent_type, status}, output}`; `metadata.sessionId` is the child session. |
| `duration_ms` (8) | `uint64` | Wall time of a finished OK call in milliseconds. |

### `ToolResultPart`

The outcome of a tool invocation.

| Field | Type | Description |
|---|---|---|
| `call_id` (1) | `string` | Matching call id from `ToolCallPart.call_id`. |
| `output` (2) | `string` | Tool output payload (text or serialized JSON). |
| `error_code` (3) | `string` | Stable error code when the call failed. |
| `error_message` (4) | `string` | Human-readable error text when the call failed. |

### `AttachmentPart`

A binary or file attachment on a message (for example an image attached
to a prompt turn).

| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | Attachment file name. |
| `mime` (2) | `string` | MIME type when known. |
| `data` (3) | `bytes` | Inline payload. Transcript reads (`ListMessages`, `GetMessage`, the `partsAdded` stream frame) leave it empty: prompt images are stored once in the session's blob store and only sent to the model. |
| `path` (4) | `string` | The client-side path the attachment was read from, when it sent one. |
| `size` (5) | `uint64` | Size of the attachment in bytes. |

### `PartInfo`

One part of a message body.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Part identifier unique within the message. |
| `text` (2) | `oneof `kind`: TextPart` | Part payload; exactly one kind is set. Visible text content. |
| `reasoning` (3) | `oneof `kind`: ReasoningPart` | Reasoning trace content. |
| `tool_call` (4) | `oneof `kind`: ToolCallPart` | A tool invocation. |
| `tool_result` (5) | `oneof `kind`: ToolResultPart` | A tool invocation outcome. |
| `attachment` (6) | `oneof `kind`: AttachmentPart` | An attachment. |

### `MessageInfo`

Projection snapshot of one message.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Message identifier. |
| `session` (2) | `string` | Owning session identifier. |
| `role` (3) | `Role` | Author role. |
| `agent` (4) | `string` | Agent the message's turn ran as (assistant messages); empty for user, system, and shell messages and for messages recorded before 0.41.0. |
| `model` (5) | `string` | Model that produced the message (`provider/model`): the model that served its latest round (after chat.params, fallback, or routing), else the model its turn requested. Empty when unknown. |
| `finish` (6) | `FinishReason` | Terminal finish reason for assistant messages. |
| `parts` (7) | `repeated PartInfo` | Ordered message parts. |
| `time_created` (8) | `google.protobuf.Timestamp` | When the message was created (its `MessageStarted` event). |
| `time_updated` (9) | `google.protobuf.Timestamp` | When the message projection last changed (parts, live deltas, usage, error, finish). |
| `finish_cause` (10) | `FinishCause` | Harness cause of the finish (cancel, shutdown, crash recovery, provider failure). |
| `error` (11) | `MessageError` | Why the turn that drove this assistant message failed; set only when the engine recorded an error for it (`finish` is then `FINISH_REASON_ERROR`). |
| `usage` (12) | `TokenUsage` | Billed usage of the assistant message: the sum of its provider rounds (`TokensRecorded`), or the finish total for messages recorded before per-round usage. Unset when no usage was reported. |
| `round_usage` (13) | `TokenUsage` | Usage of the message's latest provider round (the request `model` served last). Its `input + cache_read + cache_write` is the prompt that round sent: the session's context occupancy against the model's `ModelSummary.context_limit`. Unset without per-round usage. |

### `MessageError`

Recorded failure of the turn behind an assistant message.

| Field | Type | Description |
|---|---|---|
| `code` (1) | `string` | Stable machine code (for example `provider_error`). |
| `message` (2) | `string` | Human-readable error text as the engine recorded it. |

### `ListMessagesRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |
| `page` (2) | `PageRequest` | Standard pagination controls. |
| `tail` (3) | `uint32` | When non-zero, return up to this many trailing messages (clamped to 500) in append order; `PageInfo.next_cursor` carries an opaque `before` cursor for loading older pages. |
| `before` (4) | `string` | Opaque cursor from `HydrateTuiResponse.older_messages_cursor` or a prior tail/reverse `ListMessagesResponse.page.next_cursor`: return up to `page.limit` (or `tail`, default 50) messages strictly preceding this position, in append order. |

### `ListMessagesResponse`


| Field | Type | Description |
|---|---|---|
| `messages` (1) | `repeated MessageInfo` | Messages in append order. |
| `page` (2) | `PageInfo` | Pagination outcome. |

### `GetMessageRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |
| `message` (2) | `string` | Message identifier. |

### `DeleteMessagePartRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |
| `message` (2) | `string` | Message identifier. |
| `part` (3) | `string` | Part identifier within the message. |

### `DeleteMessagePartResponse`


| Field | Type | Description |
|---|---|---|

### `TodoItem`

One todo item of a session's plan.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Stable item identifier. |
| `content` (2) | `string` | Item content text. |
| `status` (3) | `TodoStatus` | Lifecycle status of the item. |

### `GetSessionTodoRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |

### `TodoList`

A session's todo list projection.

| Field | Type | Description |
|---|---|---|
| `items` (1) | `repeated TodoItem` | Ordered todo items. |

### `RevertedFile`

One file a session revert or unrevert wrote (or could not restore).

| Field | Type | Description |
|---|---|---|
| `path` (1) | `string` | Absolute path of the file. |
| `action` (2) | `string` | What happened: `restored` (content written back), `deleted` (the file did not exist at that point, so it was removed), `unchanged` (already in that state), `skipped` (its content was not kept — see `reason`), or `failed` (writing it failed — see `reason`). |
| `reason` (3) | `string` | Why a file was `skipped` (`too_large`, `session_cap`, `snapshot_budget`, `unreadable`) or the error of a `failed` write; empty otherwise. |

### `BackgroundJob`

A background shell job started by the core `bash` tool
(`background: true`). A service runs in its own session and can outlive
headless execution.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Job id, for example `j3fa2c1`, unique within the server process. |
| `command` (2) | `string` | Shell command the job runs. |
| `cwd` (3) | `string` | Absolute working directory of the command. |
| `pgid` (4) | `uint32` | Process group id of the job's shell. |
| `output_path` (5) | `string` | File receiving the job's combined stdout and stderr. |
| `status` (6) | `string` | `running`, or how the job ended: `exited`, `stopped`, `timed_out`, `budget`, `shutdown`, or `lost` (the server restarted while it ran). |
| `exit_code` (7) | `optional int32` | Exit code of the shell (128 + signal for a signal); unset while running or when the code is unknown. |
| `started_at` (8) | `google.protobuf.Timestamp` | When the job started. |
| `finished_at` (9) | `google.protobuf.Timestamp` | When the job ended; unset while it runs. |
| `notified` (10) | `bool` | Whether the model received the job's completion notice. |
| `tty` (11) | `bool` | The job runs in a pseudo-terminal and accepts `job` op `input`. |
| `notify` (12) | `optional string` | Regex whose matching output lines reach the model as notices; unset when the job has none. |
| `service` (13) | `bool` | Whether the job was started with `service: true`. |

### `GetHealthRequest`


| Field | Type | Description |
|---|---|---|

### `GetHealthResponse`


| Field | Type | Description |
|---|---|---|
| `ok` (1) | `bool` | Always `true` when the endpoint answers successfully. |
| `version` (2) | `string` | Backend aggregate release version. |
| `generation` (3) | `uint64` | Current server-wide runtime generation (monotonic counter bumped on Tier 1 reloads). |
| `instance_id` (4) | `string` | Unique per-process server instance id (distinguishes Tier 2 server processes even on the same port). |
| `draining` (5) | `bool` | True while this server process is draining pinned active sessions after Tier 2 handoff. |

### `GetLocationRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute), echoed in `LocationInfo.directory`. Optional: empty answers an empty `directory`. |

### `LocationInfo`

Where this backend runs and which directory it serves.

| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | The request's directory scope, empty when it named none: the backend has no working directory of its own. |
| `hostname` (2) | `string` | Hostname of the machine running the backend. |
| `pid` (3) | `uint32` | OS process id of the backend. |
| `version` (4) | `string` | Backend aggregate release version. |
| `generation` (5) | `uint64` | Current server-wide runtime generation (bumped on Tier 1 reloads). |
| `instance_id` (6) | `string` | Unique per-process server instance id (distinguishes Tier 2 processes). |
| `draining` (7) | `bool` | True while this process is draining pinned active sessions after Tier 2 handoff. |
| `drain_url` (8) | `string` | Optional private loopback URL for pinned-session RPCs while draining. |
| `replacement_url` (9) | `string` | URL of the replacement server generation (may equal the main URL on same-port FD handoff). |
| `tui_build_id` (10) | `string` | Digest/version fingerprint of the installed TUI + SDK assets on disk next to the server. |
| `tui_web_build_id` (11) | `string` | Digest/version fingerprint of the installed `hya-tui-web` static assets on disk next to the server. |

### `GetConfigRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |

### `GetConfigResponse`


| Field | Type | Description |
|---|---|---|
| `values` (1) | `google.protobuf.Struct` | Effective merged configuration as a JSON object. |

### `UpdateConfigRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Ignored: this rpc does not depend on a directory. |
| `patch` (2) | `google.protobuf.Struct` | JSON object deep-merged into the stored config. |

### `GetBootstrapRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Optional: empty lists the global view (no project sources). |

### `Bootstrap`

One-round-trip startup snapshot for frontends.

| Field | Type | Description |
|---|---|---|
| `location` (1) | `LocationInfo` | Process identity (directory, hostname, pid, version). |
| `config` (2) | `google.protobuf.Struct` | Effective runtime configuration for the directory. |
| `agents` (3) | `repeated AgentSummary` | Available agents bound to this directory. |
| `models` (4) | `repeated ModelSummary` | Available models across providers. |
| `providers` (5) | `repeated ProviderSummary` | Provider catalog with per-provider auth status. |
| `commands` (6) | `repeated CommandSummary` | Slash-command catalog. |
| `skills` (7) | `repeated SkillSummary` | Skill catalog. |
| `tools` (8) | `repeated ToolSummary` | Tool catalog including hidden aliases for completion UIs. |
| `interactions` (9) | `repeated Interaction` | Pending permission/question requests across sessions. |
| `saved_rules` (10) | `repeated SavedRule` | Saved permission rules. |
| `sessions_cursor` (12) | `string` | Cursor for the session list; fetch sessions with `Session.List`. |
| `context_files` (13) | `repeated ContextFile` | `AGENTS.md` files a full-mode session in this directory reads into its initial context, parent first (from the directory up to `$HOME`). Empty without a directory scope and with `hya server run --pure`. |

### `ContextFile`

One context file (`AGENTS.md`) of `Bootstrap.context_files`.

| Field | Type | Description |
|---|---|---|
| `path` (1) | `string` | Absolute path on the backend machine. |
| `scope` (2) | `string` | `project` (in the directory itself), `parent` (an ancestor directory), or `user` (`$HOME/AGENTS.md`). |
| `bytes` (3) | `uint64` | File size in bytes. |

### `HydrateTuiRequest`

Request for one-round-trip TUI startup hydration.

| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Absolute working directory on the backend machine; empty for remote or global startup. |
| `remote` (2) | `bool` | Whether the frontend is connecting in remote mode (skips local trust enforcement and automatic project ensure). |
| `session` (3) | `string` | Explicit session identifier to open (`--session <id>`). |
| `resume_session` (4) | `string` | Explicit session identifier to resume (`--resume <id>`). |
| `resume_picker` (5) | `bool` | Whether `--resume` picker mode is active (do not auto-select or auto-create an initial session). |
| `continue_session` (6) | `bool` | Whether `--continue` was passed (select newest non-archived root session of the active project). |
| `tail_messages` (7) | `uint32` | Maximum trailing messages to include for `initial_session` (0 defaults to 50; clamped to 500). |
| `known_extensions` (8) | `repeated string` | Known TUI extension prepared digests (64-character lowercase hex); matching descriptors omit `files` and set `cached = true`. |
| `ensure_project` (9) | `bool` | When true, `!remote`, and the directory is trusted, ensure a Project exists for `directory`. |
| `create_ephemeral_if_none` (10) | `bool` | When true, `!remote`, trusted, `!resume_picker`, `!continue_session`, and no session was selected, create an initial ephemeral session in the active project so cold startup finishes in one round trip. |
| `unarchive_initial` (11) | `bool` | When true, unarchive `initial_session` if it was selected as an archived prior session to resume. |

### `HydrateTuiResponse`

One-round-trip TUI startup hydration snapshot.

| Field | Type | Description |
|---|---|---|
| `location` (1) | `LocationInfo` | Process identity (directory, hostname, pid, version); always populated. |
| `trusted` (2) | `bool` | Whether the requested local directory (and any enclosing project's roots) is trusted. Always true for `remote = true` or empty `directory`. When false, project-scoped catalogs and sessions are omitted and `trust` holds the entries to prompt or report on. |
| `active_project` (3) | `ProjectInfo` | Resolved project for `directory` (or ensured project when trusted). |
| `project_created` (4) | `bool` | Whether `ensure_project` created `active_project` during this call. |
| `trust` (5) | `repeated GetProjectTrustResponse` | Project trust views for `[directory, ...resolved_project.roots]` (deduplicated by canonical path). |
| `bootstrap` (6) | `Bootstrap` | Full scoped bootstrap snapshot (populated when `trusted = true`). |
| `projects` (7) | `repeated ProjectInfo` | Non-archived projects, most recently updated first. |
| `protocols` (8) | `repeated ProviderProtocol` | Registered provider protocols (same as `ListProvidersResponse.protocols`). |
| `permission_modes` (9) | `repeated PermissionModeSummary` | Permission modes for the active scope (or `initial_session` when set). |
| `command_diagnostics` (10) | `repeated CatalogDiagnostic` | Slash-command catalog diagnostics for the active scope. |
| `skill_diagnostics` (11) | `repeated CatalogDiagnostic` | Skill catalog diagnostics for the active scope. |
| `sessions` (12) | `repeated SessionInfo` | Non-archived sessions list. |
| `initial_session` (13) | `SessionInfo` | Selected or newly created initial session, if any. |
| `initial_session_created` (14) | `bool` | Whether `initial_session` was freshly created as an ephemeral session. |
| `initial_session_resumed` (15) | `bool` | Whether `initial_session` was resumed from an existing prior or explicit session. |
| `initial_session_missing` (16) | `string` | Diagnostic notice when an explicit `session`, `resume_session`, or `continue_session` target was not found. |
| `initial_messages` (17) | `repeated MessageInfo` | Trailing messages of `initial_session` in append order. |
| `has_older_messages` (18) | `bool` | Whether `initial_session` has older messages preceding `initial_messages[0]`. |
| `older_messages_cursor` (19) | `string` | Opaque `before` cursor for `Messages.ListMessages` to load the page preceding `initial_messages`. |
| `initial_todos` (20) | `TodoList` | Todo list projection of `initial_session`. |
| `tui_extensions` (21) | `repeated TuiExtensionDescriptor` | Verified TUI extension descriptors for the active scope. |
| `bundles` (22) | `repeated BundleSummary` | Bundle inventory for the active scope. |
| `catalog_generation` (23) | `uint64` | Runtime generation of the returned catalogs and TUI extensions. |

### `ReloadServerRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Optional directory scope whose Project overlay is also refreshed; empty for global. |
| `binary` (2) | `bool` | False: Tier 1 in-process reload of config, providers, MCP, and bundles. True: Tier 2 spawn/handoff to an updated `hya` binary on disk. |

### `ReloadServerResponse`


| Field | Type | Description |
|---|---|---|
| `generation` (1) | `uint64` | Server runtime generation after the reload. |
| `instance_id` (2) | `string` | Server instance id serving new connections after the reload. |
| `version` (3) | `string` | Release version of the active server generation. |
| `handoff_started` (4) | `bool` | True when a Tier 2 cross-binary handoff was initiated. |
| `next_url` (5) | `string` | URL of the active server generation for new connections. |
| `tui_build_id` (6) | `string` | Fingerprint of the installed TUI + SDK assets on disk. |
| `errors` (7) | `repeated BundleRefreshError` | Non-fatal bundle/component refresh errors; failed bundles kept their previous generation. |

### `CheckUpdateRequest`


| Field | Type | Description |
|---|---|---|
| `version` (1) | `string` | Optional target release version (for example `0.65.0`); empty checks the latest release. |
| `bundles_mode` (2) | `string` | Optional bundle upgrade policy (`profile`, `compat`, `all`, or `none`); empty uses `profile`. |

### `CheckUpdateResponse`


| Field | Type | Description |
|---|---|---|
| `current_version` (1) | `string` | Currently running backend release version. |
| `target_version` (2) | `string` | Resolved target release version (equals `current_version` when already up to date). |
| `update_available` (3) | `bool` | True when an update to `target_version` is available. |
| `online_handoff` (4) | `bool` | True when the update can perform zero-downtime Tier 2 handoff without restarting active sessions. |
| `handoff_note` (5) | `string` | Human-readable explanation when `online_handoff` is false or constrained. |
| `bundles_update_needed` (6) | `bool` | True when one or more installed bundles will be upgraded alongside the core release. |
| `bundles_to_update` (7) | `repeated string` | Identifiers of bundles scheduled for coordinated upgrade. |
| `release_url` (8) | `string` | Release page or manifest source URL, when available. |
| `summary` (9) | `string` | Short human-readable summary of the check result. |
| `rollback_available` (10) | `bool` | True when a `previous` release is present on disk and available for rollback. |
| `previous_version` (11) | `string` | Release version pointed to by `previous`, when `rollback_available` is true. |
| `in_progress` (12) | `bool` | True when an update or rollback operation is currently in flight. |

### `ApplyUpdateRequest`


| Field | Type | Description |
|---|---|---|
| `version` (1) | `string` | Optional target release version (for example `0.65.0`); empty upgrades to latest. |
| `bundles_mode` (2) | `string` | Bundle upgrade policy: `profile` (default), `compat`, `all`, or `none`. |
| `force` (3) | `bool` | Reinstall even when the target version matches the running version. |

### `ApplyUpdateResponse`


| Field | Type | Description |
|---|---|---|
| `started` (1) | `bool` | True when the background update job was started. |
| `target_version` (2) | `string` | Target version being applied (or `latest` when resolved asynchronously). |
| `message` (3) | `string` | Human-readable status message. |

### `RollbackUpdateRequest`


| Field | Type | Description |
|---|---|---|
| `force` (1) | `bool` | Optional force flag to proceed even when warnings are present. |

### `RollbackUpdateResponse`


| Field | Type | Description |
|---|---|---|
| `started` (1) | `bool` | True when the background rollback job was started. |
| `target_version` (2) | `string` | Previous release version being restored, when known. |
| `message` (3) | `string` | Human-readable status message. |

### `ProjectInfo`

One Project.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Project identifier (`prj_...`). |
| `name` (3) | `string` | Display name. |
| `roots` (4) | `repeated string` | Absolute root directories on the backend machine, primary root first. Never empty. |
| `created_at` (5) | `google.protobuf.Timestamp` | When the Project was created. |
| `updated_at` (6) | `google.protobuf.Timestamp` | When the Project was last renamed or its roots replaced. |
| `session_count` (7) | `uint32` | Root sessions (not subagent sessions) of the Project that still exist, archived ones included. |
| `busy` (8) | `bool` | Whether any unarchived session of the Project is busy with a server run, engine turn, or native service lease. Archiving removes the session’s contribution without cancelling its work. Unarchiving an active session restores its contribution. Live changes arrive as `projectsUpdated` frames on the global event stream. |

### `ListProjectsRequest`


| Field | Type | Description |
|---|---|---|
| `page` (1) | `PageRequest` | Standard pagination controls. |

### `ListProjectsResponse`


| Field | Type | Description |
|---|---|---|
| `projects` (1) | `repeated ProjectInfo` | Projects, most recently updated first. |
| `page` (2) | `PageInfo` | Pagination outcome. |

### `GetCurrentProjectRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Required: without one the rpc fails with invalid_argument. |

### `ResolveProjectRequest`


| Field | Type | Description |
|---|---|---|
| `path` (1) | `string` | Absolute path to match against every Project's roots. |

### `ResolveProjectResponse`


| Field | Type | Description |
|---|---|---|
| `project` (1) | `ProjectInfo` | The Project whose root contains `path`; unset when none does. |

### `EnsureProjectForPathRequest`


| Field | Type | Description |
|---|---|---|
| `path` (1) | `string` | Absolute working directory. |

### `EnsureProjectForPathResponse`


| Field | Type | Description |
|---|---|---|
| `project` (1) | `ProjectInfo` | The matching or newly created Project. |
| `created` (2) | `bool` | Whether this call created the Project. |

### `CreateProjectRequest`


| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | Display name (non-empty after trimming). |
| `roots` (2) | `repeated string` | Absolute root directories, primary root first (at least one). |

### `GetProjectRequest`


| Field | Type | Description |
|---|---|---|
| `project` (1) | `string` | Project identifier. |

### `UpdateProjectRequest`


| Field | Type | Description |
|---|---|---|
| `project` (1) | `string` | Project identifier. |
| `name` (2) | `optional string` | New display name when set. |
| `roots` (3) | `repeated string` | New root list, primary root first, replacing the whole list; empty keeps the current roots. |

### `DeleteProjectRequest`


| Field | Type | Description |
|---|---|---|
| `project` (1) | `string` | Project identifier. |

### `DeleteProjectResponse`


| Field | Type | Description |
|---|---|---|

### `ListProjectDirectoriesRequest`


| Field | Type | Description |
|---|---|---|
| `project` (1) | `string` | Project identifier. |

### `ListProjectDirectoriesResponse`


| Field | Type | Description |
|---|---|---|
| `directories` (1) | `repeated string` | The Project's roots, primary root first. |

### `InitProjectGitRequest`


| Field | Type | Description |
|---|---|---|
| `project` (1) | `string` | Project identifier. |

### `InitProjectGitResponse`


| Field | Type | Description |
|---|---|---|
| `initialized` (1) | `bool` | Whether a new repository was initialized (false when one existed). |

### `GetVcsStatusRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Required: without one the rpc fails with invalid_argument (the backend has no working directory of its own). |

### `VcsStatus`

Repository status snapshot.

| Field | Type | Description |
|---|---|---|
| `branch` (1) | `string` | Current branch name; empty in detached HEAD. |
| `head` (2) | `string` | Current HEAD commit hash. |
| `dirty` (3) | `uint32` | Number of uncommitted changes. |
| `ahead` (4) | `uint32` | Commits ahead of the upstream when known. |
| `behind` (5) | `uint32` | Commits behind the upstream when known. |
| `files` (6) | `repeated VcsFileChange` | Changed files with their status. |

### `VcsFileChange`

One changed file.

| Field | Type | Description |
|---|---|---|
| `path` (1) | `string` | Repository-relative path. |
| `status` (2) | `VcsFileStatus` | Change status. |

### `GetVcsDiffRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Required: without one the rpc fails with invalid_argument (the backend has no working directory of its own). |
| `raw` (2) | `bool` | Accepted and ignored: the diff is always git's unified patch (`git diff HEAD` plus untracked files). |
| `paths` (3) | `repeated string` | Restrict to these paths (git pathspecs relative to the scope directory: a file or a directory prefix); empty diffs everything. Over HTTP repeat the query key (`?paths=a&paths=b`). A path that is absolute or contains `..` is `invalid_argument`. |

### `GetVcsDiffResponse`


| Field | Type | Description |
|---|---|---|
| `diff` (1) | `string` | Diff payload in the requested format. |

### `ApplyPatchRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Required: without one the rpc fails with invalid_argument (the backend has no working directory of its own). |
| `patch` (2) | `string` | Unified diff patch to apply. |

### `ApplyPatchResponse`


| Field | Type | Description |
|---|---|---|
| `applied` (1) | `bool` | Whether the patch applied cleanly. |
| `summary` (2) | `string` | Human-readable summary of the applied hunks. |

### `GetProjectTrustRequest`


| Field | Type | Description |
|---|---|---|
| `path` (1) | `string` | Absolute directory on the backend. |

### `GetProjectTrustResponse`


| Field | Type | Description |
|---|---|---|
| `canonical_path` (1) | `string` |  |
| `trust` (2) | `string` | Empty when undecided (omitted in JSON). Otherwise none, limited, or all. |
| `detected_artifacts` (3) | `repeated string` |  |

### `SetProjectTrustRequest`


| Field | Type | Description |
|---|---|---|
| `path` (1) | `string` |  |
| `trust` (2) | `string` | One of none, limited, or all. |

### `SetProjectTrustResponse`


| Field | Type | Description |
|---|---|---|
| `canonical_path` (1) | `string` |  |
| `trust` (2) | `string` |  |

### `PtySession`

State snapshot of one PTY session.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | PTY session identifier. |
| `shell` (2) | `string` | Shell binary the session runs. |
| `cols` (3) | `uint32` | Current terminal width in columns. |
| `rows` (4) | `uint32` | Current terminal height in rows. |
| `cwd` (5) | `string` | Working directory the session started in. |

### `ListShellsRequest`


| Field | Type | Description |
|---|---|---|

### `ListShellsResponse`


| Field | Type | Description |
|---|---|---|
| `shells` (1) | `repeated string` | Absolute paths of available shell binaries. |

### `CreatePtyRequest`


| Field | Type | Description |
|---|---|---|
| `directory` (1) | `string` | Directory scope (absolute). Required when `cwd` is empty: without either the rpc fails with invalid_argument. |
| `shell` (2) | `string` | Shell binary name or path; empty picks the default shell. |
| `cols` (3) | `uint32` | Initial terminal width in columns. |
| `rows` (4) | `uint32` | Initial terminal height in rows. |
| `cwd` (5) | `string` | Absolute working directory for the shell; defaults to the scope directory. |
| `env` (6) | `map<string, string>` | Extra environment variables for the shell process. |

### `GetPtyRequest`


| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | PTY session identifier. |

### `UpdatePtyRequest`


| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | PTY session identifier. |
| `cols` (2) | `optional uint32` | New terminal width in columns when resizing. |
| `rows` (3) | `optional uint32` | New terminal height in rows when resizing. |

### `DeletePtyRequest`


| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | PTY session identifier. |

### `DeletePtyResponse`


| Field | Type | Description |
|---|---|---|

### `CreateConnectTokenRequest`


| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | PTY session identifier. |

### `CreateConnectTokenResponse`


| Field | Type | Description |
|---|---|---|
| `token` (1) | `string` | One-time connection token. |
| `url` (2) | `string` | WebSocket URL to connect to with the token. |

### `PtyClientFrame`

Client-to-server terminal frame.

| Field | Type | Description |
|---|---|---|
| `attach` (4) | `oneof `frame`: PtyAttach` | Frame payload; exactly one kind is set. First frame on the gRPC `StreamPty` rpc: which session to attach to. |
| `input` (1) | `oneof `frame`: bytes` | Terminal input bytes (keystrokes, paste). |
| `resize` (2) | `oneof `frame`: PtyResize` | Terminal resize. |
| `ping` (3) | `oneof `frame`: bool` | Liveness ping. |
| `upload` (5) | `oneof `frame`: PtyUpload` | A file pasted or dropped into a WebUI tab (ADR-0037). The WebUI host stores it and answers `uploaded` with its path or `upload_failed`; `hya server` PTY sessions always answer `upload_failed`. |

### `PtyUpload`

One file uploaded from the browser.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Client-chosen id, echoed in the answer. |
| `name` (2) | `string` | File name as the browser reported it; the host sanitizes it. |
| `mime` (3) | `string` | MIME type the browser reported; may be empty. |
| `data` (4) | `bytes` | File bytes. |

### `PtyUploaded`

An upload stored on the host.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | The `PtyUpload.id` it answers. |
| `path` (2) | `string` | Absolute path of the stored file on the host machine. |

### `PtyUploadFailed`

An upload the host refused.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | The `PtyUpload.id` it answers. |
| `reason` (2) | `string` | Why, for the user. |

### `PtyAttach`

Session attachment envelope for the gRPC terminal stream.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | PTY session identifier to attach. |
| `token` (2) | `string` | Optional one-time connect token. |

### `PtyResize`

Terminal resize request.

| Field | Type | Description |
|---|---|---|
| `cols` (1) | `uint32` | New width in columns. |
| `rows` (2) | `uint32` | New height in rows. |

### `PtyServerFrame`

Server-to-client terminal frame.

| Field | Type | Description |
|---|---|---|
| `output` (1) | `oneof `frame`: bytes` | Frame payload; exactly one kind is set. Terminal output bytes. |
| `exit` (2) | `oneof `frame`: int32` | Session exit with the shell's exit code. |
| `pong` (3) | `oneof `frame`: bool` | Liveness pong. |
| `uploaded` (4) | `oneof `frame`: PtyUploaded` | An upload was stored (answer to `PtyClientFrame.upload`). |
| `upload_failed` (5) | `oneof `frame`: PtyUploadFailed` | An upload was refused. |

### `ConnectRelayRequest`


| Field | Type | Description |
|---|---|---|
| `proxy_url` (1) | `string` | The relay's public URL: `https://host[:port][/prefix]` (TLS to the first hop) or `http://…` (plaintext, LAN/tailnet/dev). The same forms with `hya://` and `hya+insecure://` are accepted. |
| `transport` (2) | `string` | Relay binding: `auto` (default when empty), `grpc`, or `ws`. Also the link's `t=` hint. |
| `extra_ca_path` (3) | `string` | A PEM file of extra trusted CA certificates (private CAs). Optional. |
| `ephemeral` (4) | `bool` | Use a throwaway identity for this connection instead of the database's identity file: the link dies with the connection. |

### `ConnectRelayResponse`


| Field | Type | Description |
|---|---|---|
| `status` (1) | `RelayStatus` | The connector's state right after starting. |
| `link` (2) | `string` | The full relay link (secret). |

### `DisconnectRelayRequest`


| Field | Type | Description |
|---|---|---|

### `GetRelayStatusRequest`


| Field | Type | Description |
|---|---|---|

### `GetRelayLinkRequest`


| Field | Type | Description |
|---|---|---|

### `RotateRelayKeyRequest`


| Field | Type | Description |
|---|---|---|

### `RelayStatus`


| Field | Type | Description |
|---|---|---|
| `state` (1) | `RelayState` | Connector state. |
| `proxy` (2) | `string` | The relay's public URL (`https://host[:port][/prefix]`), empty while disconnected. |
| `room_id` (3) | `string` | The room this backend owns on the relay (26 base32 characters). |
| `redacted_link` (4) | `string` | The link without its secret part: `hya[+insecure]://host[:port][/prefix]/<room>`. |
| `transport` (5) | `string` | The configured binding: `auto`, `grpc`, or `ws`. |
| `binding` (6) | `string` | The binding in use (`grpc` or `ws`), empty before the first negotiation. |
| `binding_reason` (7) | `string` | Why that binding: pinned, gRPC works, or why gRPC failed. |
| `last_error` (8) | `string` | The last connection or registration failure, empty after success. |
| `connected_since` (9) | `google.protobuf.Timestamp` | When the room was registered (unset unless connected). |
| `active_streams` (10) | `uint32` | Relay streams (client connections) currently served. |
| `ephemeral` (11) | `bool` | Whether the identity is a throwaway one (no identity file). |

### `RelayLinkResponse`


| Field | Type | Description |
|---|---|---|
| `link` (1) | `string` | The full relay link (secret); empty while not connected. |
| `status` (2) | `RelayStatus` | The connector's state. |

### `SessionRef`

Session id string (`hysec_...`, `ses_...`, or legacy raw UUID accepted on
input; canonical form on output).

| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |

### `SessionInfo`

Projection summary of one session.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Canonical session id. |
| `parent` (2) | `string` | Parent session id when this is a subagent/team child. |
| `title` (3) | `string` | Human-editable title; empty when unset. |
| `agent` (4) | `string` | Agent name bound to this session. |
| `model` (5) | `ModelRef` | Model the session currently runs on. |
| `workdir` (6) | `string` | Absolute working directory of the session. |
| `background` (7) | `bool` | Whether the session is flagged as background work. |
| `time_created` (8) | `google.protobuf.Timestamp` | When the session was created. |
| `time_updated` (9) | `google.protobuf.Timestamp` | When the session projection last changed. |
| `last_seq` (10) | `uint64` | Highest event sequence number recorded for this session. |
| `busy` (11) | `bool` | Whether a run currently owns the session's admission slot (derived from the process run registry, not the durable log). |
| `permission_mode` (12) | `string` | Effective permission mode of the session tree. See ListPermissionModes. The mode is recorded on the root session and inherited by its children. Labels recorded by older releases are reported by their canonical ID. |
| `extensions` (13) | `google.protobuf.Struct` | Per-bundle extension state folded from `Event::Extension` events, keyed by bundle id (for example `hya/multi-agent`, `hya/workflow`). |
| `usage` (14) | `TokenUsage` | Billed usage of the session: every provider call made for it (turn rounds plus title/summarizer side calls), summed. Never decreases (compaction, revert, and deletion keep billed usage). Unset when none. |
| `forked_from` (15) | `ForkSource` | Source of a forked session; unset for sessions that are not forks. |
| `revert` (16) | `SessionRevert` | Pending revert (`RevertSession`): its messages are hidden from `ListMessages` until an undo restores them or the next prompt or shell turn commits the revert. Unset when nothing is pending. |
| `archived` (17) | `bool` | Whether this root session is archived: hidden from `ListSessions` unless requested. Subagent child sessions are never archived; they follow their root. Archiving does not cancel a running turn. |
| `archived_at` (18) | `google.protobuf.Timestamp` | When the session was archived; unset when it is not archived. |
| `ephemeral` (19) | `bool` | Whether this root session was created `ephemeral` and is still unused (no message, title, archive, or fork from it yet): the server deletes it once no client has a `StreamSessionEvents` stream open on it. |
| `project_id` (20) | `string` | Project the session belongs to (a subagent session carries its root's); empty for a temporary session or one created before Projects existed. The id may name a Project that was deleted since. |
| `kind` (21) | `SessionKind` | Kind of the session: `SESSION_KIND_PROJECT` or `SESSION_KIND_TEMPORARY`. |
| `effective_effort` (22) | `string` | Effective reasoning effort selected for the current model. Empty means no effort. |
| `effort_source` (23) | `EffortSource` | Precedence layer that selected effective_effort. |
| `temp_chat` (24) | `bool` | Whether this root session is a temp chat (`CreateSessionRequest.temp_chat`): the server deletes it, used or not, once no client watches it. |
| `bundles_outdated` (25) | `bool` | The session tree is still using an older selection of stateless bundles. |
| `jobs` (26) | `repeated BackgroundJob` | Background jobs the core `bash` tool started in this session with `background: true`, oldest first, running and finished. |
| `instructions` (28) | `optional string` | Client instructions appended to the agent's system prompt. Unset when none. |
| `additional_roots` (29) | `repeated string` | Additional workspace roots recorded on this session, excluding its workdir and Project roots. |
| `own_cost` (27) | `SessionCost` | Cost of this session's own calls, including title and summarizer calls. Unset until there is at least one priced call. |
| `total_cost` (30) | `SessionCost` | Cost of this session and its descendants at every depth. Unset until there is at least one priced call in the tree. |
| `runtime_generation` (31) | `uint64` | Runtime generation id this session tree is currently pinned to. |
| `latest_generation` (32) | `uint64` | Latest runtime generation id available for this session's scope. |
| `reload_pending` (33) | `bool` | True when the session is pinned to an older generation (bundle, config, or server) and will upgrade on `/reload` or after interrupt + restart. |
| `pinned_server_instance` (34) | `string` | Server instance id currently executing/owning this session; empty when idle/unpinned. |
| `server_update_available` (35) | `bool` | True when a newer Tier 2 server binary generation is live. |

### `SessionCost`

A sum of the known record-time costs of provider calls.

| Field | Type | Description |
|---|---|---|
| `amount` (1) | `double` | Amount in USD. Zero is a known cost, not an unknown price. |
| `partial` (2) | `bool` | True when the sum excludes one or more calls with no recorded cost. |

### `ForkSource`

Where a forked session came from.

| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Source session id. |
| `message_id` (2) | `string` | Source user message the fork was cut before (the fork holds the messages strictly before it); empty for a head fork. |

### `SessionRevert`

A pending revert of a session.

| Field | Type | Description |
|---|---|---|
| `message_id` (1) | `string` | The reverted user message (the first hidden message). |
| `text` (2) | `string` | Text of that user message, e.g. to put it back in the composer. |
| `hidden_messages` (3) | `uint32` | Number of hidden messages (the reverted message and every later one). |
| `files` (4) | `repeated RevertedFile` | Files the revert restored, each as the revert left it. |

### `CreateSessionRequest`

Where a new root session works is chosen by the client (ADR-0024):

- `kind = SESSION_KIND_TEMPORARY`: no Project; the server creates the
session's scratch directory and uses it as the workdir. `project_id` and
`workdir` must be unset (`invalid_argument`).
- `project_id` set (kind `SESSION_KIND_PROJECT` or unset): the Project must
exist (`not_found`). `workdir`, when set, must lie inside one of its roots
(`invalid_argument` otherwise); unset means the primary root.
- no `project_id`, `workdir` set (kind `SESSION_KIND_PROJECT` or unset): the
Project is found or created as by `EnsureProjectForPath(workdir)` and the
session works in `workdir` (a local client passes its cwd). A temp chat
(`temp_chat`) only joins a Project that already contains `workdir`; with
none it is `SESSION_KIND_TEMPORARY` and works in `workdir`.
- neither: `invalid_argument`.

A child session (`parent` set) always joins its parent's Project and kind:
`project_id` and `kind` must be unset (`invalid_argument`); `workdir`
defaults to the parent's. `workdir` must be absolute without `..`
components.

| Field | Type | Description |
|---|---|---|
| `agent` (1) | `string` | Agent name or catalog id to bind as the session's default agent. Empty: the server's default agent (config `default_agent`, else the built-in agent). |
| `model` (2) | `string` | Model reference the session starts on (`provider/model[#variant]`). Empty: that agent's effective model. |
| `workdir` (3) | `optional string` | Absolute workdir for tools and relative paths in this session; see the rules above. |
| `parent` (4) | `string` | When set, marks the new session as a child of this parent id. |
| `initialize` (5) | `bool` | When true, run the directory initialization turn after creation. |
| `title` (6) | `string` | Initial title; empty lets the backend derive one. |
| `ephemeral` (7) | `bool` | Create the session ephemeral: the server deletes it while it is still unused (no message, title, archive, or fork from it) once no client has a `StreamSessionEvents` stream open on it, after a short grace. For sessions a client opens before the user asked for one (the TUI's session on connect). Ignored with `parent` or `title` set. |
| `project_id` (8) | `string` | Project of the new root session. |
| `kind` (9) | `SessionKind` | Kind of the new root session; unset means `SESSION_KIND_PROJECT`. |
| `temp_chat` (10) | `bool` | Create a temp chat: a root session the server deletes, used or not, once no client has a `StreamSessionEvents` stream open on it (after the same short grace as an ephemeral session), for throwaway work such as an orchestrator's title generation. It never registers a Project: with `workdir` and no `project_id`, it joins the Project whose roots contain `workdir`, else it has none (`SESSION_KIND_TEMPORARY`, working in `workdir`; no scratch directory). Ignored with `parent`; `title` and `ephemeral` do not keep it. A fork of a temp chat is an ordinary session. |
| `instructions` (12) | `optional string` | Append client instructions to the system prompt. If set, must be nonempty and at most 64 KiB (UTF-8 bytes). Not inherited by subagents. |
| `additional_roots` (13) | `repeated string` | Additional workspace roots. Each must be an existing absolute directory without `..` components. Invalid roots fail with `invalid_argument`; untrusted roots fail with `project_untrusted`. |

### `CreateSessionResponse`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `SessionInfo` | Projection summary of the new session. |

### `GetSessionRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |

### `ListSessionsRequest`


| Field | Type | Description |
|---|---|---|
| `parent` (2) | `string` | Restrict to direct children of this session id when non-empty. |
| `page` (3) | `PageRequest` | Standard pagination controls. |
| `include_archived` (4) | `bool` | Also list archived root sessions (default: they are left out). |
| `archived_only` (5) | `bool` | List only archived root sessions (implies `include_archived`). |
| `project_id` (6) | `string` | Restrict to the sessions (root and subagent) of this Project when non-empty; an id that names no Project lists nothing. |

### `ListSessionsResponse`


| Field | Type | Description |
|---|---|---|
| `sessions` (1) | `repeated SessionInfo` | Session summaries in reverse-creation order. |
| `page` (2) | `PageInfo` | Pagination outcome. |

### `AdditionalRoots`

A complete replacement list of additional workspace roots. An empty list
clears the existing roots. The same validation as for creation applies.

| Field | Type | Description |
|---|---|---|
| `roots` (1) | `repeated string` |  |

### `UpdateSessionRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |
| `title` (2) | `optional string` | New title when set. |
| `model` (3) | `optional string` | New model reference string when set. |
| `agent` (4) | `optional string` | New agent name when set. |
| `background` (5) | `optional bool` | New background flag when set. |
| `permission_mode` (6) | `optional string` | New permission mode for the whole session tree. Accepts the IDs from `ListPermissionModes` and the aliases `manual` (`default`) and `yolo`, `danger`, `bypassPermissions` (`bypass`); responses report the canonical ID. Unknown or unavailable modes are rejected with `invalid_argument`. Switching to `bypass`, `accept_edits`, or `dont_ask` re-decides the tree's pending permission asks under the new mode; explicit `deny` rules still apply unless `bypass_ignores_deny` is set. |
| `archived` (7) | `optional bool` | Archive (`true`) or unarchive (`false`) a root session when set. Idempotent: archiving an archived session keeps its first `archived_at`. Archiving a subagent child session is `invalid_argument`; unarchiving one is a no-op. Archiving does not cancel a running turn. A new prompt, command, or shell turn unarchives the session implicitly. |
| `additional_roots` (10) | `AdditionalRoots` | Replace the session's additional workspace roots when present; leave them unchanged when unset. |
| `instructions` (9) | `SessionInstructionsPatch` | Replace client instructions starting with the next turn. Unset leaves them unchanged. |

### `SessionInstructionsPatch`


| Field | Type | Description |
|---|---|---|
| `text` (1) | `string` | New instructions (at most 64 KiB in UTF-8 bytes); empty clears them. |

### `DeleteSessionRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |

### `DeleteSessionResponse`


| Field | Type | Description |
|---|---|---|

### `ForkSessionRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier to fork from. |
| `until_seq` (2) | `uint64` | Copy the messages whose start was recorded at or before this sequence number; 0 forks at the current head. Ignored when `message_id` is set. |
| `message_id` (3) | `string` | Fork before this user message of the source: the new session holds every message strictly before it. Empty forks at `until_seq` (or the head). A message that is not a visible user message of the source is `invalid_argument` (not a user message) or `not_found`. |

### `ForkSessionResponse`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `SessionInfo` | Projection summary of the forked session. |
| `prompt_text` (2) | `string` | Text of the user message the fork was cut before (`message_id`), e.g. to prefill the composer; empty for a head or `until_seq` fork. |

### `CompactSessionRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier to compact. |
| `until_seq` (2) | `uint64` | Deprecated and ignored: a manual compaction always folds the whole transcript at the head. The response's `compacted_until_seq` reports the watermark actually reached. |

### `CompactSessionResponse`


| Field | Type | Description |
|---|---|---|
| `compacted_until_seq` (1) | `uint64` | Watermark the context was compacted up to. |
| `strategy` (2) | `string` | Compaction strategy that ran, the same name the recorded `CompactionApplied.strategy` carries: `rewrite` for a host fold, or `native` when a bundle rewriter folded the context. |

### `RefreshSessionContextRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session whose recorded initial context is re-recorded. |

### `RefreshSessionContextResponse`


| Field | Type | Description |
|---|---|---|
| `pending` (1) | `bool` | True when a recorded context was discarded and the next turn records it anew; false when the session has not recorded one yet (its first turn reads the files as they are anyway). |

### `RevertSessionRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier to revert. |
| `until_seq` (2) | `uint64` | Deprecated: sequence targets are not supported; a nonzero value is `invalid_argument`. Use `message_id`. |
| `undo` (3) | `bool` | When true, undo the pending revert (`/redo`): the hidden messages come back and the files are written back to their state before the revert. `invalid_argument` when no revert is pending (none, or committed by a later prompt). |
| `message_id` (4) | `string` | User message to revert to (it and every later message are hidden). Empty reverts the last visible user message (`/undo`); repeating it reverts further back. `not_found` when the message is not in the session, `invalid_argument` when it is not a user message or already reverted. |

### `RevertSessionResponse`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `SessionInfo` | Projection summary after the revert (`revert` set after a revert, unset after an undo). |
| `files` (2) | `repeated RevertedFile` | Files this call wrote (or could not restore). |

### `ReloadSessionRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier to rebind to the latest generation. |
| `force_cancel` (2) | `bool` | When true, cancel any running turn and subagents before rebinding; when false, fails with `session_busy` while work is active. |
| `refresh_context` (3) | `bool` | When true, also invalidate recorded initial context (`AGENTS.md`, environment, skill index) so the next turn re-records it. |

### `ReloadSessionResponse`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `SessionInfo` | Projection summary of the session after rebinding. |
| `previous_generation` (2) | `uint64` | Runtime generation the session was previously pinned to. |
| `new_generation` (3) | `uint64` | Runtime generation the session is now bound to. |
| `handoff_required` (4) | `bool` | True when the session was unpinned from a draining server process and the client must reconnect to `target_url` for the new server generation. |
| `target_url` (5) | `string` | Replacement server URL to reconnect to when `handoff_required` is true. |

### `GetSettingsRequest`


| Field | Type | Description |
|---|---|---|

### `SettingsFileState`

One user configuration file as stored.

| Field | Type | Description |
|---|---|---|
| `file` (1) | `SettingsFile` | Which file this is. |
| `path` (2) | `string` | Absolute path of the file on the backend machine. |
| `exists` (3) | `bool` | Whether the file exists. A missing file reads as its defaults. |
| `values` (4) | `google.protobuf.Struct` | The file's own keys as a JSON object (no defaults, no other layers). Secret values (API keys, tokens, passwords, environment and header values) read as `"<redacted>"`; `{env:VAR}` references are shown. |
| `error` (5) | `string` | Why the file cannot be read or is invalid; `values` is then empty. |

### `SettingsOverride`

A `config.toml` key whose effective value comes from a layer above the
user's base file, so editing the base file does not change it.

| Field | Type | Description |
|---|---|---|
| `path` (1) | `repeated string` | Key path, e.g. `["context", "compact_max_context"]`. |
| `source` (2) | `string` | The layer that sets it: `profile:<name>`, `env:<VAR>` or `cli:<flag>`. |
| `value` (3) | `google.protobuf.Value` | The effective value from that layer (secrets redacted as in `values`). |

### `SettingsState`

The user configuration files and how they apply to this process.

| Field | Type | Description |
|---|---|---|
| `config` (1) | `SettingsFileState` | `config.toml`. |
| `permissions` (2) | `SettingsFileState` | `permissions.toml`. |
| `overrides` (3) | `repeated SettingsOverride` | `config.toml` keys a profile, environment variable or command-line flag overrides for this process. |
| `profile` (4) | `string` | The active configuration profile. |
| `restart_required` (5) | `bool` | A config edit since startup may require a restart for full effect. The daemon can reload default_agent, reasoning, context.compact_max_context and bundles.session_idle_secs directly. Permissions edits apply live. |

### `SettingsEdit`

One key to set or remove.

| Field | Type | Description |
|---|---|---|
| `path` (1) | `repeated string` | Key path from the file's root, e.g. `["context", "token_accounting"]` or `["mcp", "docs"]`. Must not be empty or name `schema_version`. |
| `value` (2) | `google.protobuf.Value` | New value. A JSON object becomes a TOML table; numbers without a fraction become integers. Absent or `null` removes the key. A value must not contain `"<redacted>"`. |

### `UpdateSettingsRequest`


| Field | Type | Description |
|---|---|---|
| `file` (1) | `SettingsFile` | The file to edit. |
| `edits` (2) | `repeated SettingsEdit` | Edits, applied in order. |

### `PromptTurn`

A plain user prompt turn.

| Field | Type | Description |
|---|---|---|
| `text` (1) | `string` | User text recorded as the next user message. |
| `attachments` (2) | `repeated PromptAttachment` | Images sent to the model with the text (at most 10 MiB each and 20 MiB per turn). Recorded atomically with the user message; listed back as `AttachmentPart`s without their bytes. A bad attachment, or one for a model that declares no image input, fails the call with `invalid_argument` and admits nothing. |

### `PromptAttachment`

One image attached to a prompt turn.

| Field | Type | Description |
|---|---|---|
| `name` (1) | `string` | File name shown in the transcript and sent to the model (required). |
| `mime` (2) | `string` | MIME type: `image/png`, `image/jpeg`, `image/gif`, or `image/webp`. Empty lets the server detect it from the bytes; when set it must match them. |
| `data` (3) | `bytes` | The image bytes (standard base64 in protojson). |
| `path` (4) | `string` | Where the client read the file from; recorded for display only, never read by the server. |

### `CommandTurn`

A slash-command turn.

| Field | Type | Description |
|---|---|---|
| `command` (1) | `string` | Command name without the leading `/` (for example `compact`). |
| `arguments` (2) | `string` | Raw argument string after the command name. |
| `text` (3) | `string` | Full composed text to store when the client already rendered the message body; empty lets the backend compose it. |
| `model` (4) | `string` | Model override for this turn (`provider/model[#variant]`). |

### `ShellTurn`

A synthetic shell turn, the `!` command: the bundle that claims it
(`hya/direct-shell`) runs the command line as the user's own `bash` call
with no model round; with no such bundle enabled the turn is refused with
`invalid_argument`. The user's own shell command never asks for permission
in any mode (approved once); an explicit Deny rule still blocks it, a
`tool.execute.before` hook can still veto it, and a directory outside the
working directory still asks.

| Field | Type | Description |
|---|---|---|
| `command` (1) | `string` | Shell command line to execute. |
| `agent` (2) | `string` | Unused: the turn runs under the session's agent and records none. |
| `model` (3) | `ModelRef` | Client model selection retained for session continuity. |

### `CreateTurnRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier to admit the turn into. |
| `prompt` (2) | `oneof `kind`: PromptTurn` | Turn payload; exactly one kind is set. Admit a user prompt. |
| `command` (3) | `oneof `kind`: CommandTurn` | Admit a slash command. |
| `shell` (4) | `oneof `kind`: ShellTurn` | Admit a direct shell execution. |

### `CreateTurnResponse`


| Field | Type | Description |
|---|---|---|
| `turn` (1) | `TurnInfo` | Handle for the admitted turn. |

### `TurnInfo`

Projection snapshot of one admitted turn. For prompt and command turns
the turn id is the id of the admitted **user** message; the assistant
message(s) the engine drives for it arrive on the event stream
(`messageStarted` with `ROLE_ASSISTANT`). For shell turns it is the id of
the synthetic assistant message. Slash commands intercepted by workflow
features return an empty id.

| Field | Type | Description |
|---|---|---|
| `id` (1) | `string` | Turn identifier (user message id for prompt/command turns). |
| `session` (2) | `string` | Owning session identifier. |
| `state` (3) | `TurnState` | Current lifecycle state. |
| `finish` (4) | `FinishReason` | Terminal finish reason once state is FINISHED. |
| `error_code` (5) | `string` | Stable error code when state is FAILED and the engine recorded an error for the failed assistant message (for example `provider_error`). |
| `error_message` (6) | `string` | Human-readable error message when state is FAILED (same source as `MessageInfo.error`). |

### `GetTurnRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |
| `turn` (2) | `string` | Turn identifier. |

### `WaitTurnRequest`


| Field | Type | Description |
|---|---|---|
| `session` (1) | `string` | Session identifier. |
| `turn` (2) | `string` | Turn identifier. |
| `timeout_ms` (3) | `uint64` | Maximum time to wait in milliseconds; 0 waits indefinitely. |

### `CancelTurnRequest`


| Field | Type | Description |
|---|---|---|
| `only_if_current` (3) | `bool` | Cancel only the admitted turn identified by turn. A stale ID is a no-op. By default cancellation targets the current session execution. |
| `session` (1) | `string` | Session identifier. |
| `turn` (2) | `string` | Turn identifier. |

## Enums

### `AgentEffortSource`

Which layer chose an agent's default thinking effort.

| Value | Number | Description |
|---|---|---|
| `AGENT_EFFORT_SOURCE_UNSPECIFIED` | 0 | Unset sentinel. |
| `AGENT_EFFORT_SOURCE_PREFERENCE` | 1 | Set by the user at runtime (`SetAgentEffort`). |
| `AGENT_EFFORT_SOURCE_CONFIGURED` | 2 | `agents.<id>.reasoning` in the user's configuration file. |
| `AGENT_EFFORT_SOURCE_AUTHORED` | 3 | The bundle agent's authored `model_policy.reasoning`. |
| `AGENT_EFFORT_SOURCE_NONE` | 4 | No agent-level effort: the model's default applies. |

### `AgentModelSource`

Which tier resolved an agent's effective base model.

| Value | Number | Description |
|---|---|---|
| `AGENT_MODEL_SOURCE_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `AGENT_MODEL_SOURCE_SESSION` | 1 | An explicit override captured for the current root session tree. |
| `AGENT_MODEL_SOURCE_CONFIGURED` | 2 | The agent has an explicit direct model or category policy. |
| `AGENT_MODEL_SOURCE_REMEMBERED` | 3 | A durable preference retained and matching the current catalog. |
| `AGENT_MODEL_SOURCE_DEFAULT` | 4 | No configured or retained model; the process base is used. |

### `ProviderTypeAuth`

How a provider of a type proves who is calling.

| Value | Number | Description |
|---|---|---|
| `PROVIDER_TYPE_AUTH_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `PROVIDER_TYPE_AUTH_API_KEY` | 1 | An API key, saved with `SetProviderAuth` or `UpsertProvider`. |
| `PROVIDER_TYPE_AUTH_NONE` | 2 | No credential (a local server such as Ollama). |
| `PROVIDER_TYPE_AUTH_SIGN_IN` | 3 | An interactive sign-in started with `StartProviderLogin`. |

### `FormFieldKind`

What a form field holds.

| Value | Number | Description |
|---|---|---|
| `FORM_FIELD_KIND_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `FORM_FIELD_KIND_TEXT` | 1 | One line of text. |
| `FORM_FIELD_KIND_SECRET` | 2 | A secret: shown masked and never echoed back by the server. |
| `FORM_FIELD_KIND_URL` | 3 | An `http://` or `https://` URL. |
| `FORM_FIELD_KIND_CHOICE` | 4 | One of `choices`. |

### `ProviderLoginState`

Where a sign-in is.

| Value | Number | Description |
|---|---|---|
| `PROVIDER_LOGIN_STATE_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `PROVIDER_LOGIN_STATE_WORKING` | 1 | The flow is working; nothing is asked of the person. |
| `PROVIDER_LOGIN_STATE_WAITING` | 2 | `step` says what the person must do. |
| `PROVIDER_LOGIN_STATE_SUCCEEDED` | 3 | Signed in; `result` is set. |
| `PROVIDER_LOGIN_STATE_FAILED` | 4 | Stopped with `error`; nothing was saved. |
| `PROVIDER_LOGIN_STATE_CANCELLED` | 5 | Cancelled; nothing was saved. |

### `ProviderLoginWait`

How the flow waits once the person has the page.

| Value | Number | Description |
|---|---|---|
| `PROVIDER_LOGIN_WAIT_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `PROVIDER_LOGIN_WAIT_CALLBACK` | 1 | The browser returns to hya's loopback listener by itself. |
| `PROVIDER_LOGIN_WAIT_POLL` | 2 | hya polls the provider until the person approves (device code). |
| `PROVIDER_LOGIN_WAIT_ANSWER` | 3 | The person answers `fields` with `AnswerProviderLogin`. |

### `AuthStatus`

Authentication state of a provider route.

| Value | Number | Description |
|---|---|---|
| `AUTH_STATUS_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `AUTH_STATUS_CREDENTIALED` | 1 | Credentials present and accepted. |
| `AUTH_STATUS_UNAUTHENTICATED` | 2 | Route needs no credentials. |
| `AUTH_STATUS_AUTH_REQUIRED` | 3 | Credentials missing; provider requires them. |
| `AUTH_STATUS_AUTH_REJECTED` | 4 | Credentials present but rejected by the provider. |
| `AUTH_STATUS_NOT_APPLICABLE` | 5 | Auth does not apply to this route kind. |

### `SessionGrantChange`


| Value | Number | Description |
|---|---|---|
| `SESSION_GRANT_CHANGE_UNSPECIFIED` | 0 |  |
| `SESSION_GRANT_CHANGE_CREATED` | 1 |  |
| `SESSION_GRANT_CHANGE_REVOKED` | 2 | Explicitly revoked or expired at the end of its scope. |
| `SESSION_GRANT_CHANGE_EXHAUSTED` | 3 |  |
| `SESSION_GRANT_CHANGE_UPDATED` | 4 | The remaining budget decreased and the grant is still active. |

### `InteractionType`

Kind of a pending interaction.

| Value | Number | Description |
|---|---|---|
| `INTERACTION_TYPE_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `INTERACTION_TYPE_PERMISSION` | 1 | A tool permission decision. |
| `INTERACTION_TYPE_QUESTION` | 2 | A question the engine asks the user. |

### `RulePermission`

Effect of a saved permission rule.

| Value | Number | Description |
|---|---|---|
| `RULE_PERMISSION_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `RULE_PERMISSION_ALLOW` | 1 | Allow matching calls without asking. |
| `RULE_PERMISSION_ASK` | 2 | Ask the user for matching calls. |
| `RULE_PERMISSION_DENY` | 3 | Deny matching calls without asking. |

### `ApprovalScope`

Lifetime of an approval.

| Value | Number | Description |
|---|---|---|
| `APPROVAL_SCOPE_UNSPECIFIED` | 0 |  |
| `APPROVAL_SCOPE_CALL` | 1 |  |
| `APPROVAL_SCOPE_STEP` | 2 |  |
| `APPROVAL_SCOPE_TURN` | 3 |  |
| `APPROVAL_SCOPE_SESSION` | 4 |  |
| `APPROVAL_SCOPE_ALWAYS` | 5 |  |

### `PermissionGroupDecision`


| Value | Number | Description |
|---|---|---|
| `PERMISSION_GROUP_DECISION_UNSPECIFIED` | 0 |  |
| `PERMISSION_GROUP_DECISION_ALLOW` | 1 |  |
| `PERMISSION_GROUP_DECISION_DENY_GROUP` | 2 |  |
| `PERMISSION_GROUP_DECISION_SPLIT_INDIVIDUAL` | 3 |  |

### `LogLevel`

Severity of an ingested log entry.

| Value | Number | Description |
|---|---|---|
| `LOG_LEVEL_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `LOG_LEVEL_DEBUG` | 1 | Debug-level diagnostics. |
| `LOG_LEVEL_INFO` | 2 | Informational entries. |
| `LOG_LEVEL_WARN` | 3 | Warnings. |
| `LOG_LEVEL_ERROR` | 4 | Errors. |

### `McpServerState`

Connection state of an MCP server.

| Value | Number | Description |
|---|---|---|
| `MCP_SERVER_STATE_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `MCP_SERVER_STATE_DESIRED` | 1 | Present in desired state but not yet connected. |
| `MCP_SERVER_STATE_CONNECTED` | 2 | Transport established and tools listed. |
| `MCP_SERVER_STATE_DISCONNECTED` | 3 | Deliberately disconnected. |
| `MCP_SERVER_STATE_FAILED` | 4 | Connection or protocol failure. |

### `FinishReason`

Terminal reason of an assistant message.

| Value | Number | Description |
|---|---|---|
| `FINISH_REASON_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `FINISH_REASON_STOP` | 1 | Normal completion with no further tool calls. |
| `FINISH_REASON_TOOL_CALLS` | 2 | Model requested tools; the turn continues with another round. |
| `FINISH_REASON_LENGTH` | 3 | Hit an output length limit. |
| `FINISH_REASON_CANCELLED` | 4 | Cancel token, sidecar loss, or client abort. |
| `FINISH_REASON_ERROR` | 5 | Hard provider/tool failure after the assistant message started. |
| `FINISH_REASON_REFUSAL` | 6 | The model refused to answer. The turn finished normally, not with an error. |

### `FinishCause`

Why the harness (not the model) ended an assistant message. Context on
top of FinishReason; unset when the model ended the message itself.

| Value | Number | Description |
|---|---|---|
| `FINISH_CAUSE_UNSPECIFIED` | 0 | No harness cause recorded. |
| `FINISH_CAUSE_USER_CANCEL` | 1 | A user stopped the turn (client abort, SIGINT on a one-shot run). |
| `FINISH_CAUSE_SHUTDOWN` | 2 | The process stopped gracefully and drained in-flight turns. |
| `FINISH_CAUSE_LEADER_FAILED` | 3 | The member was stopped because its team lead's turn failed. |
| `FINISH_CAUSE_INTERRUPTED` | 4 | The process died with the turn open; closed by startup crash recovery. |
| `FINISH_CAUSE_PROVIDER_ERROR` | 5 | The model provider failed the turn. |
| `FINISH_CAUSE_OTHER` | 6 | A cause this server build does not name. |
| `FINISH_CAUSE_ARCHIVED` | 7 | The member's parent archived it (`archive` tool) while it was mid-turn. |
| `FINISH_CAUSE_HANDOFF` | 8 | The open turn was durably checkpointed for successor restart. |

### `Role`

Author role of a message.

| Value | Number | Description |
|---|---|---|
| `ROLE_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `ROLE_USER` | 1 | Human user message. |
| `ROLE_ASSISTANT` | 2 | Model-generated message. |
| `ROLE_SYSTEM` | 3 | Engine-injected system message. |
| `ROLE_TOOL` | 4 | Synthetic tool-authored message (for example shell turns). |

### `ToolExecutionState`

Execution state of one tool call.

| Value | Number | Description |
|---|---|---|
| `TOOL_EXECUTION_STATE_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `TOOL_EXECUTION_STATE_PENDING` | 1 | Waiting for admission or permission. |
| `TOOL_EXECUTION_STATE_RUNNING` | 2 | Currently executing. |
| `TOOL_EXECUTION_STATE_OK` | 3 | Completed successfully. |
| `TOOL_EXECUTION_STATE_ERROR` | 4 | Failed with an error. |
| `TOOL_EXECUTION_STATE_DENIED` | 5 | Rejected by policy or the user. |

### `TodoStatus`

Lifecycle status of a todo item.

| Value | Number | Description |
|---|---|---|
| `TODO_STATUS_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `TODO_STATUS_PENDING` | 1 | Not started. |
| `TODO_STATUS_IN_PROGRESS` | 2 | Currently being worked on. |
| `TODO_STATUS_COMPLETED` | 3 | Done. |
| `TODO_STATUS_BLOCKED` | 4 | Waiting on an external unblock (dependency, user input, review). |

### `VcsFileStatus`

Change status of one file.

| Value | Number | Description |
|---|---|---|
| `VCS_FILE_STATUS_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `VCS_FILE_STATUS_ADDED` | 1 | Staged or unstaged addition. |
| `VCS_FILE_STATUS_MODIFIED` | 2 | Content modification. |
| `VCS_FILE_STATUS_DELETED` | 3 | Deletion. |
| `VCS_FILE_STATUS_RENAMED` | 4 | Rename. |
| `VCS_FILE_STATUS_UNTRACKED` | 5 | Not tracked by VCS. |

### `RelayState`

The host connector's state.

| Value | Number | Description |
|---|---|---|
| `RELAY_STATE_UNSPECIFIED` | 0 |  |
| `RELAY_STATE_DISCONNECTED` | 1 | Not joined to any relay. |
| `RELAY_STATE_CONNECTING` | 2 | Opening the control stream or registering the room. |
| `RELAY_STATE_CONNECTED` | 3 | The room is registered: clients holding the link can connect. |
| `RELAY_STATE_BACKOFF` | 4 | The last attempt failed; waiting before the next (`last_error`). |

### `EffortSource`

Source of a session's effective reasoning effort.

| Value | Number | Description |
|---|---|---|
| `EFFORT_SOURCE_UNSPECIFIED` | 0 |  |
| `EFFORT_SOURCE_SUFFIX` | 1 |  |
| `EFFORT_SOURCE_AGENT` | 2 |  |
| `EFFORT_SOURCE_PREFERENCE` | 3 |  |
| `EFFORT_SOURCE_MODEL_DEFAULT` | 4 |  |
| `EFFORT_SOURCE_GLOBAL_DEFAULT` | 5 |  |
| `EFFORT_SOURCE_NONE` | 6 |  |

### `SessionKind`

Kind of a session (ADR-0024).

| Value | Number | Description |
|---|---|---|
| `SESSION_KIND_UNSPECIFIED` | 0 | Unset. On `CreateSessionRequest` it means `SESSION_KIND_PROJECT`; the server never reports it. |
| `SESSION_KIND_PROJECT` | 1 | A session of a Project: its workdir lies inside the Project's roots (sessions created before Projects existed have no Project). |
| `SESSION_KIND_TEMPORARY` | 2 | A session of no Project, working in its own fresh scratch directory `$XDG_CACHE_HOME/hya/scratch/<session id>` (fallback `$HOME/.cache/hya/scratch/<session id>`), which hya never deletes. |

### `SettingsFile`

One of the user configuration files.

| Value | Number | Description |
|---|---|---|
| `SETTINGS_FILE_UNSPECIFIED` | 0 | Unset sentinel; rejected by `UpdateSettings`. |
| `SETTINGS_FILE_CONFIG` | 1 | `config.toml`: core backend configuration. |
| `SETTINGS_FILE_PERMISSIONS` | 2 | `permissions.toml`: permission rules, presets and Project trust. |

### `TurnState`

Terminal state of a turn.

| Value | Number | Description |
|---|---|---|
| `TURN_STATE_UNSPECIFIED` | 0 | Unset sentinel; never emitted by the server. |
| `TURN_STATE_ADMITTED` | 1 | Admitted and queued, not yet running. |
| `TURN_STATE_RUNNING` | 2 | Model/tool rounds in flight. |
| `TURN_STATE_FINISHED` | 3 | Terminal success. |
| `TURN_STATE_FAILED` | 4 | Terminal failure. |
| `TURN_STATE_CANCELLED` | 5 | Cancelled by the client or a stop signal. |

