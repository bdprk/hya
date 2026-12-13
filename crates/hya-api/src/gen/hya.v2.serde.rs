crate::protojson::impl_de_msg!(
    deny_unknown: true,
    Error,
    fields: [
        (code, "code", plain),
        (message, "message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PageRequest,
    fields: [
        (cursor, "cursor", plain),
        (limit, "limit", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PageInfo,
    fields: [
        (next_cursor, "nextCursor" | "next_cursor", plain),
        (has_more, "hasMore" | "has_more", plain),
    ]
);
crate::protojson::impl_enum!(AgentEffortSource, ["AGENT_EFFORT_SOURCE_UNSPECIFIED", "AGENT_EFFORT_SOURCE_PREFERENCE", "AGENT_EFFORT_SOURCE_CONFIGURED", "AGENT_EFFORT_SOURCE_AUTHORED", "AGENT_EFFORT_SOURCE_NONE"]);
crate::protojson::impl_enum!(AgentModelSource, ["AGENT_MODEL_SOURCE_UNSPECIFIED", "AGENT_MODEL_SOURCE_SESSION", "AGENT_MODEL_SOURCE_CONFIGURED", "AGENT_MODEL_SOURCE_REMEMBERED", "AGENT_MODEL_SOURCE_DEFAULT"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SetAgentEffortRequest,
    fields: [
        (agent_id, "agentId" | "agent_id", plain),
        (effort, "effort", plain),
        (directory, "directory", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    AgentEffort,
    fields: [
        (agent_id, "agentId" | "agent_id", plain),
        (effort, "effort", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ModelEffortPreference,
    fields: [
        (provider_id, "providerId" | "provider_id", plain),
        (model_id, "modelId" | "model_id", plain),
        (effort, "effort", plain),
        (updated_at, "updatedAt" | "updated_at", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListModelEffortPreferencesRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListModelEffortPreferencesResponse,
    fields: [
        (preferences, "preferences", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SetModelEffortPreferenceRequest,
    fields: [
        (provider_id, "providerId" | "provider_id", plain),
        (model_id, "modelId" | "model_id", plain),
        (effort, "effort", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    AgentModelSelection,
    fields: [
        (provider_id, "providerId" | "provider_id", plain),
        (model_id, "modelId" | "model_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    AgentModelState,
    fields: [
        (agent_id, "agentId" | "agent_id", plain),
        (description, "description", plain),
        (mode, "mode", plain),
        (hidden, "hidden", plain),
        (configured, "configured", plain),
        (settable, "settable", plain),
        (preference, "preference", opt_plain),
        (preference_available, "preferenceAvailable" | "preference_available", plain),
        (effective, "effective", opt_plain),
        (source, "source", enum(crate::v2::AgentModelSource)),
        (configuration, "configuration", opt_plain),
        (session_override, "sessionOverride" | "session_override", opt_plain),
        (effort, "effort", plain),
        (effort_source, "effortSource" | "effort_source", enum(crate::v2::AgentEffortSource)),
        (configuration_path, "configurationPath" | "configuration_path", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListAgentModelsRequest,
    fields: [
        (directory, "directory", plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListAgentModelsResponse,
    fields: [
        (agents, "agents", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SetAgentModelRequest,
    fields: [
        (directory, "directory", plain),
        (session, "session", plain),
        (agent_id, "agentId" | "agent_id", plain),
        (preference, "preference", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SaveAgentModelConfigurationRequest,
    fields: [
        (directory, "directory", plain),
        (session, "session", plain),
        (agent_id, "agentId" | "agent_id", plain),
        (model, "model", opt_plain),
    ]
);
crate::protojson::impl_enum!(AuthStatus, ["AUTH_STATUS_UNSPECIFIED", "AUTH_STATUS_CREDENTIALED", "AUTH_STATUS_UNAUTHENTICATED", "AUTH_STATUS_AUTH_REQUIRED", "AUTH_STATUS_AUTH_REJECTED", "AUTH_STATUS_NOT_APPLICABLE"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ModelRef,
    fields: [
        (provider_id, "providerId" | "provider_id", plain),
        (model_id, "modelId" | "model_id", plain),
        (variant, "variant", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListAgentsRequest,
    fields: [
        (directory, "directory", plain),
        (page, "page", opt_plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    AgentSummary,
    fields: [
        (name, "name", plain),
        (model, "model", opt_plain),
        (description, "description", plain),
        (hidden, "hidden", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListAgentsResponse,
    fields: [
        (agents, "agents", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListModelsRequest,
    fields: [
        (directory, "directory", plain),
        (provider_id, "providerId" | "provider_id", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ModelSummary,
    fields: [
        (id, "id", plain),
        (provider_id, "providerId" | "provider_id", plain),
        (model_id, "modelId" | "model_id", plain),
        (display_name, "displayName" | "display_name", plain),
        (reasoning, "reasoning", opt_plain),
        (auth, "auth", enum(crate::v2::AuthStatus)),
        (context_limit, "contextLimit" | "context_limit", num),
        (output_limit, "outputLimit" | "output_limit", num),
        (source, "source", plain),
        (image_input, "imageInput" | "image_input", opt_plain),
        (reasoning_variants, "reasoningVariants" | "reasoning_variants", plain),
        (reasoning_default, "reasoningDefault" | "reasoning_default", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListModelsResponse,
    fields: [
        (models, "models", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProvidersRequest,
    fields: [
        (directory, "directory", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProviderSummary,
    fields: [
        (id, "id", plain),
        (name, "name", plain),
        (auth, "auth", enum(crate::v2::AuthStatus)),
        (website, "website", plain),
        (result, "result", plain),
        (kind, "kind", plain),
        (base_url, "baseUrl" | "base_url", plain),
        (key_source, "keySource" | "key_source", plain),
        (model_count, "modelCount" | "model_count", num),
        (proxy, "proxy", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProvidersResponse,
    fields: [
        (providers, "providers", plain),
        (page, "page", opt_plain),
        (protocols, "protocols", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProviderProtocol,
    fields: [
        (kind, "kind", plain),
        (description, "description", plain),
        (supports_oauth, "supportsOauth" | "supports_oauth", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetProviderRequest,
    fields: [
        (directory, "directory", plain),
        (provider_id, "providerId" | "provider_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProviderInfo,
    fields: [
        (summary, "summary", opt_plain),
        (models, "models", plain),
        (supports_api_key, "supportsApiKey" | "supports_api_key", plain),
        (supports_oauth, "supportsOauth" | "supports_oauth", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UpsertProviderRequest,
    fields: [
        (directory, "directory", plain),
        (provider_id, "providerId" | "provider_id", plain),
        (kind, "kind", plain),
        (base_url, "baseUrl" | "base_url", plain),
        (api_key, "apiKey" | "api_key", opt_plain),
        (proxy, "proxy", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RefreshProviderRequest,
    fields: [
        (directory, "directory", plain),
        (provider_id, "providerId" | "provider_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RefreshBundlesRequest,
    fields: [
        (directory, "directory", plain),
        (session, "session", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RefreshBundlesResponse,
    fields: [
        (generation, "generation", num),
        (bundles, "bundles", plain),
        (errors, "errors", plain),
        (scope, "scope", plain),
        (session_idle_secs, "sessionIdleSecs" | "session_idle_secs", opt_num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RefreshedBundle,
    fields: [
        (id, "id", plain),
        (version, "version", plain),
        (prepared_digest, "preparedDigest" | "prepared_digest", plain),
        (scope, "scope", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BundleRefreshError,
    fields: [
        (bundle_id, "bundleId" | "bundle_id", plain),
        (message, "message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListBundlesRequest,
    fields: [
        (directory, "directory", plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListBundlesResponse,
    fields: [
        (bundles, "bundles", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BundleSummary,
    fields: [
        (id, "id", plain),
        (version, "version", plain),
        (publisher, "publisher", plain),
        (scope, "scope", plain),
        (kind, "kind", plain),
        (state, "state", plain),
        (enabled, "enabled", plain),
        (removable, "removable", plain),
        (description, "description", plain),
        (prepared_digest, "preparedDigest" | "prepared_digest", plain),
        (error, "error", plain),
        (components, "components", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BundleComponents,
    fields: [
        (agents, "agents", plain),
        (skills, "skills", plain),
        (tools, "tools", plain),
        (mcp_servers, "mcpServers" | "mcp_servers", plain),
        (permission_modes, "permissionModes" | "permission_modes", plain),
        (apis, "apis", plain),
        (hooks, "hooks", num),
        (tui, "tui", plain),
        (tui_permissions, "tuiPermissions" | "tui_permissions", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    InstallBundleRequest,
    fields: [
        (directory, "directory", plain),
        (path, "path", plain),
        (project, "project", plain),
        (overwrite, "overwrite", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UninstallBundleRequest,
    fields: [
        (directory, "directory", plain),
        (bundle_id, "bundleId" | "bundle_id", plain),
        (project, "project", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SetBundleEnabledRequest,
    fields: [
        (directory, "directory", plain),
        (bundle_id, "bundleId" | "bundle_id", plain),
        (enabled, "enabled", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BundleChange,
    fields: [
        (bundle_id, "bundleId" | "bundle_id", plain),
        (refresh, "refresh", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    InstallRegistryBundleRequest,
    fields: [
        (directory, "directory", plain),
        (bundle, "bundle", plain),
        (registry, "registry", plain),
        (overwrite, "overwrite", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UpdateBundlesRequest,
    fields: [
        (directory, "directory", plain),
        (bundles, "bundles", plain),
        (registry, "registry", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BundlesUpdate,
    fields: [
        (bundle_ids, "bundleIds" | "bundle_ids", plain),
        (refresh, "refresh", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListBundleRegistriesRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListBundleRegistriesResponse,
    fields: [
        (registries, "registries", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BundleRegistryInfo,
    fields: [
        (name, "name", plain),
        (url, "url", plain),
        (official, "official", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    AddBundleRegistryRequest,
    fields: [
        (name, "name", plain),
        (url, "url", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RemoveBundleRegistryRequest,
    fields: [
        (name, "name", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RemoveBundleRegistryResponse,
    fields: [
        (registries, "registries", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SearchRegistryBundlesRequest,
    fields: [
        (query, "query", plain),
        (registry, "registry", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SearchRegistryBundlesResponse,
    fields: [
        (bundles, "bundles", plain),
        (errors, "errors", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RegistryBundle,
    fields: [
        (id, "id", plain),
        (summary, "summary", plain),
        (latest_version, "latestVersion" | "latest_version", plain),
        (runtime_kind, "runtimeKind" | "runtime_kind", plain),
        (trust_tier, "trustTier" | "trust_tier", plain),
        (capabilities, "capabilities", plain),
        (tags, "tags", plain),
        (supported_targets, "supportedTargets" | "supported_targets", plain),
        (registry, "registry", plain),
        (installed_version, "installedVersion" | "installed_version", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BundleRegistryError,
    fields: [
        (registry, "registry", plain),
        (message, "message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SetProviderModelRequest,
    fields: [
        (directory, "directory", plain),
        (provider_id, "providerId" | "provider_id", plain),
        (model_id, "modelId" | "model_id", plain),
        (display_name, "displayName" | "display_name", opt_plain),
        (context_limit, "contextLimit" | "context_limit", opt_num),
        (output_limit, "outputLimit" | "output_limit", opt_num),
        (reasoning, "reasoning", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RemoveProviderModelRequest,
    fields: [
        (directory, "directory", plain),
        (provider_id, "providerId" | "provider_id", plain),
        (model_id, "modelId" | "model_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DiscoveryOutcome,
    fields: [
        (ok, "ok", plain),
        (result, "result", plain),
        (error_message, "errorMessage" | "error_message", plain),
        (model_count, "modelCount" | "model_count", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProviderUpdate,
    fields: [
        (provider, "provider", opt_plain),
        (discovery, "discovery", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TestProviderModelRequest,
    fields: [
        (directory, "directory", plain),
        (provider_id, "providerId" | "provider_id", plain),
        (model_id, "modelId" | "model_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TestProviderModelResponse,
    fields: [
        (ok, "ok", plain),
        (text, "text", plain),
        (finish_reason, "finishReason" | "finish_reason", plain),
        (error_code, "errorCode" | "error_code", plain),
        (error_message, "errorMessage" | "error_message", plain),
        (latency_ms, "latencyMs" | "latency_ms", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListCommandsRequest,
    fields: [
        (directory, "directory", plain),
        (page, "page", opt_plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CommandSummary,
    fields: [
        (name, "name", plain),
        (description, "description", plain),
        (argument_hint, "argumentHint" | "argument_hint", plain),
        (hints, "hints", plain),
        (source, "source", plain),
        (template, "template", plain),
        (agent, "agent", plain),
        (model, "model", plain),
        (subtask, "subtask", opt_plain),
        (scope, "scope", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListCommandsResponse,
    fields: [
        (commands, "commands", plain),
        (page, "page", opt_plain),
        (diagnostics, "diagnostics", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CatalogDiagnostic,
    fields: [
        (path, "path", plain),
        (kind, "kind", plain),
        (message, "message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListSkillsRequest,
    fields: [
        (directory, "directory", plain),
        (page, "page", opt_plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SkillSummary,
    fields: [
        (name, "name", plain),
        (description, "description", plain),
        (source, "source", plain),
        (content, "content", plain),
        (location, "location", plain),
        (disable_model_invocation, "disableModelInvocation" | "disable_model_invocation", plain),
        (bundle_id, "bundleId" | "bundle_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListSkillsResponse,
    fields: [
        (skills, "skills", plain),
        (page, "page", opt_plain),
        (diagnostics, "diagnostics", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListToolsRequest,
    fields: [
        (directory, "directory", plain),
        (page, "page", opt_plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ToolSummary,
    fields: [
        (name, "name", plain),
        (description, "description", plain),
        (kind, "kind", plain),
        (hidden, "hidden", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListToolsResponse,
    fields: [
        (tools, "tools", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListPermissionModesRequest,
    fields: [
        (directory, "directory", plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PermissionModeSummary,
    fields: [
        (id, "id", plain),
        (title, "title", plain),
        (description, "description", plain),
        (source, "source", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListPermissionModesResponse,
    fields: [
        (modes, "modes", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListTuiExtensionsRequest,
    fields: [
        (directory, "directory", plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TuiExtensionDescriptor,
    fields: [
        (bundle_id, "bundleId" | "bundle_id", plain),
        (bundle_version, "bundleVersion" | "bundle_version", plain),
        (prepared_digest, "preparedDigest" | "prepared_digest", plain),
        (api_version, "apiVersion" | "api_version", num),
        (entry, "entry", plain),
        (sdk, "sdk", plain),
        (permissions, "permissions", plain),
        (files, "files", plain),
        (first_party, "firstParty" | "first_party", plain),
        (cached, "cached", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TuiExtensionFile,
    fields: [
        (path, "path", plain),
        (sha256, "sha256", plain),
        (content, "content", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListTuiExtensionsResponse,
    fields: [
        (extensions, "extensions", plain),
        (generation, "generation", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RemoveProviderRequest,
    fields: [
        (provider_id, "providerId" | "provider_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RemoveProviderResponse,
    fields: [
        (removed, "removed", plain),
        (references, "references", plain),
    ]
);
crate::protojson::impl_enum!(ProviderTypeAuth, ["PROVIDER_TYPE_AUTH_UNSPECIFIED", "PROVIDER_TYPE_AUTH_API_KEY", "PROVIDER_TYPE_AUTH_NONE", "PROVIDER_TYPE_AUTH_SIGN_IN"]);
crate::protojson::impl_enum!(FormFieldKind, ["FORM_FIELD_KIND_UNSPECIFIED", "FORM_FIELD_KIND_TEXT", "FORM_FIELD_KIND_SECRET", "FORM_FIELD_KIND_URL", "FORM_FIELD_KIND_CHOICE"]);
crate::protojson::impl_enum!(ProviderLoginState, ["PROVIDER_LOGIN_STATE_UNSPECIFIED", "PROVIDER_LOGIN_STATE_WORKING", "PROVIDER_LOGIN_STATE_WAITING", "PROVIDER_LOGIN_STATE_SUCCEEDED", "PROVIDER_LOGIN_STATE_FAILED", "PROVIDER_LOGIN_STATE_CANCELLED"]);
crate::protojson::impl_enum!(ProviderLoginWait, ["PROVIDER_LOGIN_WAIT_UNSPECIFIED", "PROVIDER_LOGIN_WAIT_CALLBACK", "PROVIDER_LOGIN_WAIT_POLL", "PROVIDER_LOGIN_WAIT_ANSWER"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProviderAuthRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProviderAuthResponse,
    fields: [
        (provider_ids, "providerIds" | "provider_ids", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    OauthTokens,
    fields: [
        (access_token, "accessToken" | "access_token", plain),
        (refresh_token, "refreshToken" | "refresh_token", plain),
        (expires_at, "expiresAt" | "expires_at", num),
    ]
);
crate::protojson::impl_oneof_msg!(
    deny_unknown: true,
    SetProviderAuthRequest,
    fields: [
        (directory, "directory", string),
        (provider_id, "providerId" | "provider_id", string),
    ],
    oneof: secret => set_provider_auth_request::Secret {
        ("apiKey" | "api_key") => ApiKey(plain),
        ("oauth") => Oauth(plain),
    }
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SetProviderAuthResponse,
    fields: [
        (status, "status", enum(crate::v2::AuthStatus)),
        (provider, "provider", opt_plain),
        (discovery, "discovery", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RemoveProviderAuthRequest,
    fields: [
        (directory, "directory", plain),
        (provider_id, "providerId" | "provider_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RemoveProviderAuthResponse,
    fields: [
        (provider, "provider", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProviderTypesRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProviderTypesResponse,
    fields: [
        (types, "types", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProviderType,
    fields: [
        (id, "id", plain),
        (label, "label", plain),
        (description, "description", plain),
        (auth, "auth", enum(crate::v2::ProviderTypeAuth)),
        (kind, "kind", plain),
        (suggested_provider_id, "suggestedProviderId" | "suggested_provider_id", plain),
        (oauth_type, "oauthType" | "oauth_type", plain),
        (supports_loopback, "supportsLoopback" | "supports_loopback", plain),
        (fields, "fields", plain),
        (bundle_id, "bundleId" | "bundle_id", plain),
        (requires_loopback, "requiresLoopback" | "requires_loopback", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    FormField,
    fields: [
        (key, "key", plain),
        (label, "label", plain),
        (help, "help", plain),
        (kind, "kind", enum(crate::v2::FormFieldKind)),
        (required, "required", plain),
        (default_value, "defaultValue" | "default_value", plain),
        (placeholder, "placeholder", plain),
        (choices, "choices", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    StartProviderLoginRequest,
    fields: [
        (provider_id, "providerId" | "provider_id", plain),
        (oauth_type, "oauthType" | "oauth_type", plain),
        (local, "local", plain),
        (label, "label", plain),
        (new_account, "newAccount" | "new_account", plain),
        (account, "account", opt_num),
        (base_url, "baseUrl" | "base_url", plain),
        (proxy, "proxy", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProviderLoginStep,
    fields: [
        (url, "url", plain),
        (verification_code, "verificationCode" | "verification_code", plain),
        (wait, "wait", enum(crate::v2::ProviderLoginWait)),
        (message, "message", plain),
        (open_browser, "openBrowser" | "open_browser", plain),
        (fields, "fields", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProviderLoginResult,
    fields: [
        (account, "account", num),
        (endpoint, "endpoint", plain),
        (models, "models", plain),
        (provider, "provider", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProviderLogin,
    fields: [
        (login_id, "loginId" | "login_id", plain),
        (provider_id, "providerId" | "provider_id", plain),
        (oauth_type, "oauthType" | "oauth_type", plain),
        (state, "state", enum(crate::v2::ProviderLoginState)),
        (step, "step", opt_plain),
        (error, "error", plain),
        (result, "result", opt_plain),
        (revision, "revision", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetProviderLoginRequest,
    fields: [
        (login_id, "loginId" | "login_id", plain),
        (after, "after", num),
        (wait_ms, "waitMs" | "wait_ms", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    AnswerProviderLoginRequest,
    fields: [
        (login_id, "loginId" | "login_id", plain),
        (values, "values", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CancelProviderLoginRequest,
    fields: [
        (login_id, "loginId" | "login_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListBundleApisRequest,
    fields: [
        (directory, "directory", plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BundleApiInfo,
    fields: [
        (bundle, "bundle", plain),
        (api, "api", plain),
        (method, "method", plain),
        (scope, "scope", plain),
        (path, "path", plain),
        (description, "description", plain),
        (request_schema, "requestSchema" | "request_schema", opt_plain),
        (response_schema, "responseSchema" | "response_schema", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListBundleApisResponse,
    fields: [
        (apis, "apis", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    InvokeSessionBundleApiRequest,
    fields: [
        (session, "session", plain),
        (bundle, "bundle", plain),
        (method, "method", plain),
        (path, "path", plain),
        (query, "query", plain),
        (body, "body", opt_plain),
        (body_json, "bodyJson" | "body_json", opt_bytes),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    InvokeGlobalBundleApiRequest,
    fields: [
        (bundle, "bundle", plain),
        (method, "method", plain),
        (path, "path", plain),
        (query, "query", plain),
        (body, "body", opt_plain),
        (body_json, "bodyJson" | "body_json", opt_bytes),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BundleApiResponse,
    fields: [
        (bundle, "bundle", plain),
        (api, "api", plain),
        (status, "status", num),
        (content_type, "contentType" | "content_type", plain),
        (body, "body", opt_plain),
        (body_json, "bodyJson" | "body_json", opt_bytes),
    ]
);
crate::protojson::impl_enum!(InteractionType, ["INTERACTION_TYPE_UNSPECIFIED", "INTERACTION_TYPE_PERMISSION", "INTERACTION_TYPE_QUESTION"]);
crate::protojson::impl_enum!(RulePermission, ["RULE_PERMISSION_UNSPECIFIED", "RULE_PERMISSION_ALLOW", "RULE_PERMISSION_ASK", "RULE_PERMISSION_DENY"]);
crate::protojson::impl_enum!(ApprovalScope, ["APPROVAL_SCOPE_UNSPECIFIED", "APPROVAL_SCOPE_CALL", "APPROVAL_SCOPE_STEP", "APPROVAL_SCOPE_TURN", "APPROVAL_SCOPE_SESSION", "APPROVAL_SCOPE_ALWAYS"]);
crate::protojson::impl_enum!(PermissionGroupDecision, ["PERMISSION_GROUP_DECISION_UNSPECIFIED", "PERMISSION_GROUP_DECISION_ALLOW", "PERMISSION_GROUP_DECISION_DENY_GROUP", "PERMISSION_GROUP_DECISION_SPLIT_INDIVIDUAL"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    Interaction,
    fields: [
        (id, "id", plain),
        (session, "session", plain),
        (r#type, "type", enum(crate::v2::InteractionType)),
        (title, "title", plain),
        (detail, "detail", plain),
        (options, "options", plain),
        (payload, "payload", opt_plain),
        (time_created, "timeCreated" | "time_created", opt_plain),
        (group, "group", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListInteractionsRequest,
    fields: [
        (directory, "directory", plain),
        (session, "session", plain),
        (r#type, "type", enum(crate::v2::InteractionType)),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListInteractionsResponse,
    fields: [
        (interactions, "interactions", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PermissionResponse,
    fields: [
        (allowed, "allowed", plain),
        (persist, "persist", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    QuestionAnswer,
    fields: [
        (labels, "labels", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    QuestionResponse,
    fields: [
        (answer, "answer", plain),
        (rejected, "rejected", plain),
        (unsupported_reason, "unsupportedReason" | "unsupported_reason", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    QuestionBatchResponse,
    fields: [
        (answers, "answers", plain),
    ]
);
crate::protojson::impl_oneof_msg!(
    deny_unknown: true,
    RespondInteractionRequest,
    fields: [
        (request, "request", string),
    ],
    oneof: response => respond_interaction_request::Response {
        ("permission") => Permission(plain),
        ("question") => Question(plain),
        ("permissionGroup" | "permission_group") => PermissionGroup(plain),
        ("questionBatch" | "question_batch") => QuestionBatch(plain),
    }
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RespondInteractionResponse,
    fields: [
        (applied, "applied", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SavedRule,
    fields: [
        (id, "id", plain),
        (permission, "permission", enum(crate::v2::RulePermission)),
        (tool, "tool", plain),
        (pattern, "pattern", plain),
        (time_created, "timeCreated" | "time_created", opt_plain),
        (project_id, "projectId" | "project_id", plain),
        (rule, "rule", opt_plain),
        (bucket, "bucket", opt_plain),
        (project_path, "projectPath" | "project_path", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListSavedRulesRequest,
    fields: [
        (directory, "directory", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListSavedRulesResponse,
    fields: [
        (rules, "rules", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeleteSavedRuleRequest,
    fields: [
        (directory, "directory", plain),
        (rule, "rule", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeleteSavedRuleResponse,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PermissionGroupMember,
    fields: [
        (id, "id", plain),
        (message_id, "messageId" | "message_id", plain),
        (call_id, "callId" | "call_id", plain),
        (action, "action", plain),
        (resource, "resource", plain),
        (tool, "tool", plain),
        (input, "input", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PermissionGroupInfo,
    fields: [
        (group_key, "groupKey" | "group_key", plain),
        (group_pattern, "groupPattern" | "group_pattern", plain),
        (effect_class, "effectClass" | "effect_class", plain),
        (member_count, "memberCount" | "member_count", num),
        (sample_members, "sampleMembers" | "sample_members", plain),
        (available_scopes, "availableScopes" | "available_scopes", vec_enum(crate::v2::ApprovalScope)),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PermissionGroupResponse,
    fields: [
        (decision, "decision", enum(crate::v2::PermissionGroupDecision)),
        (scope, "scope", enum(crate::v2::ApprovalScope)),
        (budget, "budget", opt_num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListInteractionMembersRequest,
    fields: [
        (request, "request", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListInteractionMembersResponse,
    fields: [
        (members, "members", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionGrant,
    fields: [
        (id, "id", plain),
        (session, "session", plain),
        (tool_or_effect, "toolOrEffect" | "tool_or_effect", plain),
        (pattern, "pattern", plain),
        (remaining_budget, "remainingBudget" | "remaining_budget", opt_num),
        (scope, "scope", enum(crate::v2::ApprovalScope)),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListSessionGrantsRequest,
    fields: [
        (session, "session", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListSessionGrantsResponse,
    fields: [
        (grants, "grants", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RevokeSessionGrantRequest,
    fields: [
        (grant, "grant", plain),
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RevokeSessionGrantResponse,
    fields: [
        (revoked, "revoked", plain),
    ]
);
crate::protojson::impl_enum!(FinishReason, ["FINISH_REASON_UNSPECIFIED", "FINISH_REASON_STOP", "FINISH_REASON_TOOL_CALLS", "FINISH_REASON_LENGTH", "FINISH_REASON_CANCELLED", "FINISH_REASON_ERROR", "FINISH_REASON_REFUSAL"]);
crate::protojson::impl_enum!(FinishCause, ["FINISH_CAUSE_UNSPECIFIED", "FINISH_CAUSE_USER_CANCEL", "FINISH_CAUSE_SHUTDOWN", "FINISH_CAUSE_LEADER_FAILED", "FINISH_CAUSE_INTERRUPTED", "FINISH_CAUSE_PROVIDER_ERROR", "FINISH_CAUSE_OTHER", "FINISH_CAUSE_ARCHIVED", "FINISH_CAUSE_HANDOFF"]);
crate::protojson::impl_enum!(Role, ["ROLE_UNSPECIFIED", "ROLE_USER", "ROLE_ASSISTANT", "ROLE_SYSTEM", "ROLE_TOOL"]);
crate::protojson::impl_enum!(ToolExecutionState, ["TOOL_EXECUTION_STATE_UNSPECIFIED", "TOOL_EXECUTION_STATE_PENDING", "TOOL_EXECUTION_STATE_RUNNING", "TOOL_EXECUTION_STATE_OK", "TOOL_EXECUTION_STATE_ERROR", "TOOL_EXECUTION_STATE_DENIED"]);
crate::protojson::impl_enum!(TodoStatus, ["TODO_STATUS_UNSPECIFIED", "TODO_STATUS_PENDING", "TODO_STATUS_IN_PROGRESS", "TODO_STATUS_COMPLETED", "TODO_STATUS_BLOCKED"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TokenUsage,
    fields: [
        (input, "input", num),
        (output, "output", num),
        (reasoning, "reasoning", num),
        (cache_read, "cacheRead" | "cache_read", num),
        (cache_write, "cacheWrite" | "cache_write", num),
        (reasoning_unknown, "reasoningUnknown" | "reasoning_unknown", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TextPart,
    fields: [
        (text, "text", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ReasoningPart,
    fields: [
        (text, "text", plain),
        (variant, "variant", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ToolCallPart,
    fields: [
        (call_id, "callId" | "call_id", plain),
        (tool, "tool", plain),
        (input_json, "inputJson" | "input_json", plain),
        (state, "state", enum(crate::v2::ToolExecutionState)),
        (error_code, "errorCode" | "error_code", plain),
        (error_message, "errorMessage" | "error_message", plain),
        (output_json, "outputJson" | "output_json", plain),
        (duration_ms, "durationMs" | "duration_ms", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ToolResultPart,
    fields: [
        (call_id, "callId" | "call_id", plain),
        (output, "output", plain),
        (error_code, "errorCode" | "error_code", plain),
        (error_message, "errorMessage" | "error_message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    AttachmentPart,
    fields: [
        (name, "name", plain),
        (mime, "mime", plain),
        (data, "data", bytes),
        (path, "path", plain),
        (size, "size", num),
    ]
);
crate::protojson::impl_oneof_msg!(
    deny_unknown: true,
    PartInfo,
    fields: [
        (id, "id", string),
    ],
    oneof: kind => part_info::Kind {
        ("text") => Text(plain),
        ("reasoning") => Reasoning(plain),
        ("toolCall" | "tool_call") => ToolCall(plain),
        ("toolResult" | "tool_result") => ToolResult(plain),
        ("attachment") => Attachment(plain),
    }
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    MessageInfo,
    fields: [
        (id, "id", plain),
        (session, "session", plain),
        (role, "role", enum(crate::v2::Role)),
        (agent, "agent", plain),
        (model, "model", plain),
        (finish, "finish", enum(crate::v2::FinishReason)),
        (parts, "parts", plain),
        (time_created, "timeCreated" | "time_created", opt_plain),
        (time_updated, "timeUpdated" | "time_updated", opt_plain),
        (finish_cause, "finishCause" | "finish_cause", enum(crate::v2::FinishCause)),
        (error, "error", opt_plain),
        (usage, "usage", opt_plain),
        (round_usage, "roundUsage" | "round_usage", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    MessageError,
    fields: [
        (code, "code", plain),
        (message, "message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListMessagesRequest,
    fields: [
        (session, "session", plain),
        (page, "page", opt_plain),
        (tail, "tail", num),
        (before, "before", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListMessagesResponse,
    fields: [
        (messages, "messages", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetMessageRequest,
    fields: [
        (session, "session", plain),
        (message, "message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeleteMessagePartRequest,
    fields: [
        (session, "session", plain),
        (message, "message", plain),
        (part, "part", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeleteMessagePartResponse,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TodoItem,
    fields: [
        (id, "id", plain),
        (content, "content", plain),
        (status, "status", enum(crate::v2::TodoStatus)),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetSessionTodoRequest,
    fields: [
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TodoList,
    fields: [
        (items, "items", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RevertedFile,
    fields: [
        (path, "path", plain),
        (action, "action", plain),
        (reason, "reason", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    BackgroundJob,
    fields: [
        (id, "id", plain),
        (command, "command", plain),
        (cwd, "cwd", plain),
        (pgid, "pgid", num),
        (output_path, "outputPath" | "output_path", plain),
        (status, "status", plain),
        (exit_code, "exitCode" | "exit_code", opt_num),
        (started_at, "startedAt" | "started_at", opt_plain),
        (finished_at, "finishedAt" | "finished_at", opt_plain),
        (notified, "notified", plain),
        (tty, "tty", plain),
        (notify, "notify", opt_plain),
        (service, "service", plain),
    ]
);
crate::protojson::impl_enum!(SessionGrantChange, ["SESSION_GRANT_CHANGE_UNSPECIFIED", "SESSION_GRANT_CHANGE_CREATED", "SESSION_GRANT_CHANGE_REVOKED", "SESSION_GRANT_CHANGE_EXHAUSTED", "SESSION_GRANT_CHANGE_UPDATED"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListEventsRequest,
    fields: [
        (session, "session", plain),
        (since_seq, "sinceSeq" | "since_seq", num),
        (limit, "limit", num),
        (include_raw, "includeRaw" | "include_raw", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListEventsResponse,
    fields: [
        (session, "session", plain),
        (events, "events", plain),
        (next_seq, "nextSeq" | "next_seq", num),
        (raw_envelopes, "rawEnvelopes" | "raw_envelopes", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    StreamSessionEventsRequest,
    fields: [
        (session, "session", plain),
        (since_seq, "sinceSeq" | "since_seq", num),
        (include_descendants, "includeDescendants" | "include_descendants", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    StreamGlobalEventsRequest,
    fields: [
        (directory, "directory", plain),
        (since_seq, "sinceSeq" | "since_seq", num),
        (interactions_only, "interactionsOnly" | "interactions_only", plain),
    ]
);
crate::protojson::impl_oneof_msg!(
    deny_unknown: true,
    StreamFrame,
    fields: [
    ],
    oneof: frame => stream_frame::Frame {
        ("event") => Event(plain),
        ("resync") => Resync(plain),
    }
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ResyncFrame,
    fields: [
        (last_seq, "lastSeq" | "last_seq", num),
    ]
);
crate::protojson::impl_oneof_msg!(
    deny_unknown: true,
    StreamEvent,
    fields: [
        (seq, "seq", u64),
        (session, "session", string),
        (time_recorded, "timeRecorded" | "time_recorded", opt_plain),
    ],
    oneof: payload => stream_event::Payload {
        ("sessionStarted" | "session_started") => SessionStarted(plain),
        ("sessionUpdated" | "session_updated") => SessionUpdated(plain),
        ("messageStarted" | "message_started") => MessageStarted(plain),
        ("messageFinished" | "message_finished") => MessageFinished(plain),
        ("partStarted" | "part_started") => PartStarted(plain),
        ("partAppended" | "part_appended") => PartAppended(plain),
        ("partCompleted" | "part_completed") => PartCompleted(plain),
        ("toolStateChanged" | "tool_state_changed") => ToolStateChanged(plain),
        ("permissionRequested" | "permission_requested") => PermissionRequested(plain),
        ("questionRequested" | "question_requested") => QuestionRequested(plain),
        ("interactionResolved" | "interaction_resolved") => InteractionResolved(plain),
        ("todoUpdated" | "todo_updated") => TodoUpdated(plain),
        ("extensionEvent" | "extension_event") => ExtensionEvent(plain),
        ("tokensRecorded" | "tokens_recorded") => TokensRecorded(plain),
        ("compactionApplied" | "compaction_applied") => CompactionApplied(plain),
        ("sessionDeleted" | "session_deleted") => SessionDeleted(plain),
        ("partReplaced" | "part_replaced") => PartReplaced(plain),
        ("errorReported" | "error_reported") => ErrorReported(plain),
        ("sessionReverted" | "session_reverted") => SessionReverted(plain),
        ("partsAdded" | "parts_added") => PartsAdded(plain),
        ("catalogUpdated" | "catalog_updated") => CatalogUpdated(plain),
        ("serverStopping" | "server_stopping") => ServerStopping(plain),
        ("projectsUpdated" | "projects_updated") => ProjectsUpdated(plain),
        ("partDeleted" | "part_deleted") => PartDeleted(plain),
        ("sessionGrantChanged" | "session_grant_changed") => SessionGrantChanged(plain),
        ("jobUpdated" | "job_updated") => JobUpdated(plain),
        ("compactionProgress" | "compaction_progress") => CompactionProgress(plain),
        ("sessionCostChanged" | "session_cost_changed") => SessionCostChanged(plain),
        ("serverGenerationAvailable" | "server_generation_available") => ServerGenerationAvailable(plain),
        ("sessionGenerationChanged" | "session_generation_changed") => SessionGenerationChanged(plain),
        ("updateProgress" | "update_progress") => UpdateProgress(plain),
    }
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionCostChanged,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    JobUpdated,
    fields: [
        (job, "job", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ExtensionEvent,
    fields: [
        (session_id, "sessionId" | "session_id", plain),
        (bundle, "bundle", plain),
        (kind, "kind", plain),
        (payload, "payload", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CatalogUpdated,
    fields: [
        (project_id, "projectId" | "project_id", plain),
        (generation, "generation", num),
        (bundles_changed, "bundlesChanged" | "bundles_changed", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ServerGenerationAvailable,
    fields: [
        (instance_id, "instanceId" | "instance_id", plain),
        (version, "version", plain),
        (url, "url", plain),
        (drain_url, "drainUrl" | "drain_url", plain),
        (tui_build_id, "tuiBuildId" | "tui_build_id", plain),
        (current_process_draining, "currentProcessDraining" | "current_process_draining", plain),
        (tui_web_build_id, "tuiWebBuildId" | "tui_web_build_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UpdateProgress,
    fields: [
        (phase, "phase", plain),
        (percent, "percent", num),
        (version, "version", plain),
        (detail, "detail", plain),
        (done, "done", plain),
        (error, "error", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionGenerationChanged,
    fields: [
        (runtime_generation, "runtimeGeneration" | "runtime_generation", num),
        (latest_generation, "latestGeneration" | "latest_generation", num),
        (reload_pending, "reloadPending" | "reload_pending", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProjectsUpdated,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ServerStopping,
    fields: [
        (reason, "reason", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PartsAdded,
    fields: [
        (message, "message", plain),
        (parts, "parts", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PartDeleted,
    fields: [
        (message, "message", plain),
        (part, "part", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionReverted,
    fields: [
        (message_id, "messageId" | "message_id", plain),
        (undone, "undone", plain),
        (files, "files", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionStarted,
    fields: [
        (agent, "agent", plain),
        (model, "model", plain),
        (workdir, "workdir", plain),
        (parent, "parent", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionUpdated,
    fields: [
        (title, "title", opt_plain),
        (model, "model", opt_plain),
        (agent, "agent", opt_plain),
        (background, "background", opt_plain),
        (permission_mode, "permissionMode" | "permission_mode", opt_plain),
        (archived, "archived", opt_plain),
        (busy, "busy", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionDeleted,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    MessageStarted,
    fields: [
        (message, "message", plain),
        (role, "role", enum(crate::v2::Role)),
        (agent, "agent", plain),
        (model, "model", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    MessageFinished,
    fields: [
        (message, "message", plain),
        (finish, "finish", enum(crate::v2::FinishReason)),
        (usage, "usage", opt_plain),
        (cause, "cause", enum(crate::v2::FinishCause)),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PartStarted,
    fields: [
        (message, "message", plain),
        (part, "part", plain),
        (kind, "kind", plain),
        (tool, "tool", plain),
        (call_id, "callId" | "call_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PartAppended,
    fields: [
        (message, "message", plain),
        (part, "part", plain),
        (text_delta, "textDelta" | "text_delta", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PartCompleted,
    fields: [
        (message, "message", plain),
        (part, "part", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PartReplaced,
    fields: [
        (message, "message", plain),
        (part, "part", plain),
        (text, "text", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ErrorReported,
    fields: [
        (message, "message", plain),
        (code, "code", plain),
        (error_message, "errorMessage" | "error_message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ToolStateChanged,
    fields: [
        (message, "message", plain),
        (part, "part", plain),
        (call_id, "callId" | "call_id", plain),
        (state, "state", enum(crate::v2::ToolExecutionState)),
        (error_code, "errorCode" | "error_code", plain),
        (error_message, "errorMessage" | "error_message", plain),
        (input_json, "inputJson" | "input_json", plain),
        (output_json, "outputJson" | "output_json", plain),
        (duration_ms, "durationMs" | "duration_ms", num),
        (tool, "tool", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PermissionRequested,
    fields: [
        (request, "request", plain),
        (interaction, "interaction", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    QuestionRequested,
    fields: [
        (request, "request", plain),
        (interaction, "interaction", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    InteractionResolved,
    fields: [
        (request, "request", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TodoUpdated,
    fields: [
        (items, "items", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TokensRecorded,
    fields: [
        (message, "message", plain),
        (usage, "usage", opt_plain),
        (model, "model", plain),
        (cost, "cost", opt_num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CompactionProgress,
    fields: [
        (active, "active", plain),
        (manual, "manual", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CompactionApplied,
    fields: [
        (until_seq, "untilSeq" | "until_seq", num),
        (strategy, "strategy", plain),
        (message, "message", plain),
        (folded_count, "foldedCount" | "folded_count", num),
        (manual, "manual", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionGrantChanged,
    fields: [
        (grant, "grant", opt_plain),
        (change, "change", enum(crate::v2::SessionGrantChange)),
    ]
);
crate::protojson::impl_enum!(LogLevel, ["LOG_LEVEL_UNSPECIFIED", "LOG_LEVEL_DEBUG", "LOG_LEVEL_INFO", "LOG_LEVEL_WARN", "LOG_LEVEL_ERROR"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    IngestLogRequest,
    fields: [
        (service, "service", plain),
        (level, "level", enum(crate::v2::LogLevel)),
        (message, "message", plain),
        (extra, "extra", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    IngestLogResponse,
    fields: [
    ]
);
crate::protojson::impl_enum!(McpServerState, ["MCP_SERVER_STATE_UNSPECIFIED", "MCP_SERVER_STATE_DESIRED", "MCP_SERVER_STATE_CONNECTED", "MCP_SERVER_STATE_DISCONNECTED", "MCP_SERVER_STATE_FAILED"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    McpServerStatus,
    fields: [
        (name, "name", plain),
        (state, "state", enum(crate::v2::McpServerState)),
        (tools, "tools", plain),
        (error, "error", plain),
        (auth_required, "authRequired" | "auth_required", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetMcpStatusRequest,
    fields: [
        (directory, "directory", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetMcpStatusResponse,
    fields: [
        (servers, "servers", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CommandTransport,
    fields: [
        (command, "command", plain),
        (args, "args", plain),
        (env, "env", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UrlTransport,
    fields: [
        (url, "url", plain),
    ]
);
crate::protojson::impl_oneof_msg!(
    deny_unknown: true,
    AddMcpServerRequest,
    fields: [
        (directory, "directory", string),
        (name, "name", string),
        (enabled, "enabled", opt_plain),
    ],
    oneof: transport => add_mcp_server_request::Transport {
        ("command") => Command(plain),
        ("url") => Url(plain),
    }
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ConnectMcpRequest,
    fields: [
        (directory, "directory", plain),
        (name, "name", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DisconnectMcpRequest,
    fields: [
        (directory, "directory", plain),
        (name, "name", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    StartMcpAuthRequest,
    fields: [
        (directory, "directory", plain),
        (name, "name", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    StartMcpAuthResponse,
    fields: [
        (authorization_url, "authorizationUrl" | "authorization_url", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CompleteMcpAuthRequest,
    fields: [
        (directory, "directory", plain),
        (name, "name", plain),
        (code, "code", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RemoveMcpAuthRequest,
    fields: [
        (directory, "directory", plain),
        (name, "name", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RemoveMcpAuthResponse,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionMcpPeer,
    fields: [
        (name, "name", plain),
        (socket, "socket", plain),
        (url, "url", plain),
        (transport, "transport", plain),
        (headers, "headers", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    McpHeader,
    fields: [
        (name, "name", plain),
        (value, "value", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    OpenMcpSessionRequest,
    fields: [
        (workdir, "workdir", plain),
        (model, "model", plain),
        (peers, "peers", plain),
        (session, "session", plain),
        (ephemeral, "ephemeral", plain),
        (temp_chat, "tempChat" | "temp_chat", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    OpenMcpSessionResponse,
    fields: [
        (session, "session", plain),
    ]
);
crate::protojson::impl_enum!(VcsFileStatus, ["VCS_FILE_STATUS_UNSPECIFIED", "VCS_FILE_STATUS_ADDED", "VCS_FILE_STATUS_MODIFIED", "VCS_FILE_STATUS_DELETED", "VCS_FILE_STATUS_RENAMED", "VCS_FILE_STATUS_UNTRACKED"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ProjectInfo,
    fields: [
        (id, "id", plain),
        (name, "name", plain),
        (roots, "roots", plain),
        (created_at, "createdAt" | "created_at", opt_plain),
        (updated_at, "updatedAt" | "updated_at", opt_plain),
        (session_count, "sessionCount" | "session_count", num),
        (busy, "busy", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProjectsRequest,
    fields: [
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProjectsResponse,
    fields: [
        (projects, "projects", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetCurrentProjectRequest,
    fields: [
        (directory, "directory", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ResolveProjectRequest,
    fields: [
        (path, "path", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ResolveProjectResponse,
    fields: [
        (project, "project", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    EnsureProjectForPathRequest,
    fields: [
        (path, "path", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    EnsureProjectForPathResponse,
    fields: [
        (project, "project", opt_plain),
        (created, "created", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CreateProjectRequest,
    fields: [
        (name, "name", plain),
        (roots, "roots", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetProjectRequest,
    fields: [
        (project, "project", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UpdateProjectRequest,
    fields: [
        (project, "project", plain),
        (name, "name", opt_plain),
        (roots, "roots", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeleteProjectRequest,
    fields: [
        (project, "project", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeleteProjectResponse,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProjectDirectoriesRequest,
    fields: [
        (project, "project", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListProjectDirectoriesResponse,
    fields: [
        (directories, "directories", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    InitProjectGitRequest,
    fields: [
        (project, "project", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    InitProjectGitResponse,
    fields: [
        (initialized, "initialized", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetVcsStatusRequest,
    fields: [
        (directory, "directory", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    VcsStatus,
    fields: [
        (branch, "branch", plain),
        (head, "head", plain),
        (dirty, "dirty", num),
        (ahead, "ahead", num),
        (behind, "behind", num),
        (files, "files", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    VcsFileChange,
    fields: [
        (path, "path", plain),
        (status, "status", enum(crate::v2::VcsFileStatus)),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetVcsDiffRequest,
    fields: [
        (directory, "directory", plain),
        (raw, "raw", plain),
        (paths, "paths", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetVcsDiffResponse,
    fields: [
        (diff, "diff", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ApplyPatchRequest,
    fields: [
        (directory, "directory", plain),
        (patch, "patch", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ApplyPatchResponse,
    fields: [
        (applied, "applied", plain),
        (summary, "summary", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetProjectTrustRequest,
    fields: [
        (path, "path", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetProjectTrustResponse,
    fields: [
        (canonical_path, "canonicalPath" | "canonical_path", plain),
        (trust, "trust", plain),
        (detected_artifacts, "detectedArtifacts" | "detected_artifacts", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SetProjectTrustRequest,
    fields: [
        (path, "path", plain),
        (trust, "trust", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SetProjectTrustResponse,
    fields: [
        (canonical_path, "canonicalPath" | "canonical_path", plain),
        (trust, "trust", plain),
    ]
);
crate::protojson::impl_enum!(EffortSource, ["EFFORT_SOURCE_UNSPECIFIED", "EFFORT_SOURCE_SUFFIX", "EFFORT_SOURCE_AGENT", "EFFORT_SOURCE_PREFERENCE", "EFFORT_SOURCE_MODEL_DEFAULT", "EFFORT_SOURCE_GLOBAL_DEFAULT", "EFFORT_SOURCE_NONE"]);
crate::protojson::impl_enum!(SessionKind, ["SESSION_KIND_UNSPECIFIED", "SESSION_KIND_PROJECT", "SESSION_KIND_TEMPORARY"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionRef,
    fields: [
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionInfo,
    fields: [
        (id, "id", plain),
        (parent, "parent", plain),
        (title, "title", plain),
        (agent, "agent", plain),
        (model, "model", opt_plain),
        (workdir, "workdir", plain),
        (background, "background", plain),
        (time_created, "timeCreated" | "time_created", opt_plain),
        (time_updated, "timeUpdated" | "time_updated", opt_plain),
        (last_seq, "lastSeq" | "last_seq", num),
        (busy, "busy", plain),
        (permission_mode, "permissionMode" | "permission_mode", plain),
        (extensions, "extensions", opt_plain),
        (usage, "usage", opt_plain),
        (forked_from, "forkedFrom" | "forked_from", opt_plain),
        (revert, "revert", opt_plain),
        (archived, "archived", plain),
        (archived_at, "archivedAt" | "archived_at", opt_plain),
        (ephemeral, "ephemeral", plain),
        (project_id, "projectId" | "project_id", plain),
        (kind, "kind", enum(crate::v2::SessionKind)),
        (effective_effort, "effectiveEffort" | "effective_effort", plain),
        (effort_source, "effortSource" | "effort_source", enum(crate::v2::EffortSource)),
        (temp_chat, "tempChat" | "temp_chat", plain),
        (bundles_outdated, "bundlesOutdated" | "bundles_outdated", plain),
        (jobs, "jobs", plain),
        (instructions, "instructions", opt_plain),
        (additional_roots, "additionalRoots" | "additional_roots", plain),
        (own_cost, "ownCost" | "own_cost", opt_plain),
        (total_cost, "totalCost" | "total_cost", opt_plain),
        (runtime_generation, "runtimeGeneration" | "runtime_generation", num),
        (latest_generation, "latestGeneration" | "latest_generation", num),
        (reload_pending, "reloadPending" | "reload_pending", plain),
        (pinned_server_instance, "pinnedServerInstance" | "pinned_server_instance", plain),
        (server_update_available, "serverUpdateAvailable" | "server_update_available", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionCost,
    fields: [
        (amount, "amount", num),
        (partial, "partial", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ForkSource,
    fields: [
        (session, "session", plain),
        (message_id, "messageId" | "message_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionRevert,
    fields: [
        (message_id, "messageId" | "message_id", plain),
        (text, "text", plain),
        (hidden_messages, "hiddenMessages" | "hidden_messages", num),
        (files, "files", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CreateSessionRequest,
    fields: [
        (agent, "agent", plain),
        (model, "model", plain),
        (workdir, "workdir", opt_plain),
        (parent, "parent", plain),
        (initialize, "initialize", plain),
        (title, "title", plain),
        (ephemeral, "ephemeral", plain),
        (project_id, "projectId" | "project_id", plain),
        (kind, "kind", enum(crate::v2::SessionKind)),
        (temp_chat, "tempChat" | "temp_chat", plain),
        (instructions, "instructions", opt_plain),
        (additional_roots, "additionalRoots" | "additional_roots", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CreateSessionResponse,
    fields: [
        (session, "session", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetSessionRequest,
    fields: [
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListSessionsRequest,
    fields: [
        (parent, "parent", plain),
        (page, "page", opt_plain),
        (include_archived, "includeArchived" | "include_archived", plain),
        (archived_only, "archivedOnly" | "archived_only", plain),
        (project_id, "projectId" | "project_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListSessionsResponse,
    fields: [
        (sessions, "sessions", plain),
        (page, "page", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    AdditionalRoots,
    fields: [
        (roots, "roots", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UpdateSessionRequest,
    fields: [
        (session, "session", plain),
        (title, "title", opt_plain),
        (model, "model", opt_plain),
        (agent, "agent", opt_plain),
        (background, "background", opt_plain),
        (permission_mode, "permissionMode" | "permission_mode", opt_plain),
        (archived, "archived", opt_plain),
        (additional_roots, "additionalRoots" | "additional_roots", opt_plain),
        (instructions, "instructions", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SessionInstructionsPatch,
    fields: [
        (text, "text", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeleteSessionRequest,
    fields: [
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeleteSessionResponse,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ForkSessionRequest,
    fields: [
        (session, "session", plain),
        (until_seq, "untilSeq" | "until_seq", num),
        (message_id, "messageId" | "message_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ForkSessionResponse,
    fields: [
        (session, "session", opt_plain),
        (prompt_text, "promptText" | "prompt_text", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CompactSessionRequest,
    fields: [
        (session, "session", plain),
        (until_seq, "untilSeq" | "until_seq", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CompactSessionResponse,
    fields: [
        (compacted_until_seq, "compactedUntilSeq" | "compacted_until_seq", num),
        (strategy, "strategy", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RefreshSessionContextRequest,
    fields: [
        (session, "session", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RefreshSessionContextResponse,
    fields: [
        (pending, "pending", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RevertSessionRequest,
    fields: [
        (session, "session", plain),
        (until_seq, "untilSeq" | "until_seq", num),
        (undo, "undo", plain),
        (message_id, "messageId" | "message_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RevertSessionResponse,
    fields: [
        (session, "session", opt_plain),
        (files, "files", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ReloadSessionRequest,
    fields: [
        (session, "session", plain),
        (force_cancel, "forceCancel" | "force_cancel", plain),
        (refresh_context, "refreshContext" | "refresh_context", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ReloadSessionResponse,
    fields: [
        (session, "session", opt_plain),
        (previous_generation, "previousGeneration" | "previous_generation", num),
        (new_generation, "newGeneration" | "new_generation", num),
        (handoff_required, "handoffRequired" | "handoff_required", plain),
        (target_url, "targetUrl" | "target_url", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetHealthRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetHealthResponse,
    fields: [
        (ok, "ok", plain),
        (version, "version", plain),
        (generation, "generation", num),
        (instance_id, "instanceId" | "instance_id", plain),
        (draining, "draining", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetLocationRequest,
    fields: [
        (directory, "directory", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    LocationInfo,
    fields: [
        (directory, "directory", plain),
        (hostname, "hostname", plain),
        (pid, "pid", num),
        (version, "version", plain),
        (generation, "generation", num),
        (instance_id, "instanceId" | "instance_id", plain),
        (draining, "draining", plain),
        (drain_url, "drainUrl" | "drain_url", plain),
        (replacement_url, "replacementUrl" | "replacement_url", plain),
        (tui_build_id, "tuiBuildId" | "tui_build_id", plain),
        (tui_web_build_id, "tuiWebBuildId" | "tui_web_build_id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetConfigRequest,
    fields: [
        (directory, "directory", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetConfigResponse,
    fields: [
        (values, "values", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UpdateConfigRequest,
    fields: [
        (directory, "directory", plain),
        (patch, "patch", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetBootstrapRequest,
    fields: [
        (directory, "directory", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    Bootstrap,
    fields: [
        (location, "location", opt_plain),
        (config, "config", opt_plain),
        (agents, "agents", plain),
        (models, "models", plain),
        (providers, "providers", plain),
        (commands, "commands", plain),
        (skills, "skills", plain),
        (tools, "tools", plain),
        (interactions, "interactions", plain),
        (saved_rules, "savedRules" | "saved_rules", plain),
        (sessions_cursor, "sessionsCursor" | "sessions_cursor", plain),
        (context_files, "contextFiles" | "context_files", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ContextFile,
    fields: [
        (path, "path", plain),
        (scope, "scope", plain),
        (bytes, "bytes", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    HydrateTuiRequest,
    fields: [
        (directory, "directory", plain),
        (remote, "remote", plain),
        (session, "session", plain),
        (resume_session, "resumeSession" | "resume_session", plain),
        (resume_picker, "resumePicker" | "resume_picker", plain),
        (continue_session, "continueSession" | "continue_session", plain),
        (tail_messages, "tailMessages" | "tail_messages", num),
        (known_extensions, "knownExtensions" | "known_extensions", plain),
        (ensure_project, "ensureProject" | "ensure_project", plain),
        (create_ephemeral_if_none, "createEphemeralIfNone" | "create_ephemeral_if_none", plain),
        (unarchive_initial, "unarchiveInitial" | "unarchive_initial", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    HydrateTuiResponse,
    fields: [
        (location, "location", opt_plain),
        (trusted, "trusted", plain),
        (active_project, "activeProject" | "active_project", opt_plain),
        (project_created, "projectCreated" | "project_created", plain),
        (trust, "trust", plain),
        (bootstrap, "bootstrap", opt_plain),
        (projects, "projects", plain),
        (protocols, "protocols", plain),
        (permission_modes, "permissionModes" | "permission_modes", plain),
        (command_diagnostics, "commandDiagnostics" | "command_diagnostics", plain),
        (skill_diagnostics, "skillDiagnostics" | "skill_diagnostics", plain),
        (sessions, "sessions", plain),
        (initial_session, "initialSession" | "initial_session", opt_plain),
        (initial_session_created, "initialSessionCreated" | "initial_session_created", plain),
        (initial_session_resumed, "initialSessionResumed" | "initial_session_resumed", plain),
        (initial_session_missing, "initialSessionMissing" | "initial_session_missing", plain),
        (initial_messages, "initialMessages" | "initial_messages", plain),
        (has_older_messages, "hasOlderMessages" | "has_older_messages", plain),
        (older_messages_cursor, "olderMessagesCursor" | "older_messages_cursor", plain),
        (initial_todos, "initialTodos" | "initial_todos", opt_plain),
        (tui_extensions, "tuiExtensions" | "tui_extensions", plain),
        (bundles, "bundles", plain),
        (catalog_generation, "catalogGeneration" | "catalog_generation", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ReloadServerRequest,
    fields: [
        (directory, "directory", plain),
        (binary, "binary", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ReloadServerResponse,
    fields: [
        (generation, "generation", num),
        (instance_id, "instanceId" | "instance_id", plain),
        (version, "version", plain),
        (handoff_started, "handoffStarted" | "handoff_started", plain),
        (next_url, "nextUrl" | "next_url", plain),
        (tui_build_id, "tuiBuildId" | "tui_build_id", plain),
        (errors, "errors", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CheckUpdateRequest,
    fields: [
        (version, "version", plain),
        (bundles_mode, "bundlesMode" | "bundles_mode", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CheckUpdateResponse,
    fields: [
        (current_version, "currentVersion" | "current_version", plain),
        (target_version, "targetVersion" | "target_version", plain),
        (update_available, "updateAvailable" | "update_available", plain),
        (online_handoff, "onlineHandoff" | "online_handoff", plain),
        (handoff_note, "handoffNote" | "handoff_note", plain),
        (bundles_update_needed, "bundlesUpdateNeeded" | "bundles_update_needed", plain),
        (bundles_to_update, "bundlesToUpdate" | "bundles_to_update", plain),
        (release_url, "releaseUrl" | "release_url", plain),
        (summary, "summary", plain),
        (rollback_available, "rollbackAvailable" | "rollback_available", plain),
        (previous_version, "previousVersion" | "previous_version", plain),
        (in_progress, "inProgress" | "in_progress", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ApplyUpdateRequest,
    fields: [
        (version, "version", plain),
        (bundles_mode, "bundlesMode" | "bundles_mode", plain),
        (force, "force", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ApplyUpdateResponse,
    fields: [
        (started, "started", plain),
        (target_version, "targetVersion" | "target_version", plain),
        (message, "message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RollbackUpdateRequest,
    fields: [
        (force, "force", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RollbackUpdateResponse,
    fields: [
        (started, "started", plain),
        (target_version, "targetVersion" | "target_version", plain),
        (message, "message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PtySession,
    fields: [
        (id, "id", plain),
        (shell, "shell", plain),
        (cols, "cols", num),
        (rows, "rows", num),
        (cwd, "cwd", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListShellsRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ListShellsResponse,
    fields: [
        (shells, "shells", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CreatePtyRequest,
    fields: [
        (directory, "directory", plain),
        (shell, "shell", plain),
        (cols, "cols", num),
        (rows, "rows", num),
        (cwd, "cwd", plain),
        (env, "env", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetPtyRequest,
    fields: [
        (id, "id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UpdatePtyRequest,
    fields: [
        (id, "id", plain),
        (cols, "cols", opt_num),
        (rows, "rows", opt_num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeletePtyRequest,
    fields: [
        (id, "id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DeletePtyResponse,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CreateConnectTokenRequest,
    fields: [
        (id, "id", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CreateConnectTokenResponse,
    fields: [
        (token, "token", plain),
        (url, "url", plain),
    ]
);
crate::protojson::impl_oneof_msg!(
    deny_unknown: true,
    PtyClientFrame,
    fields: [
    ],
    oneof: frame => pty_client_frame::Frame {
        ("attach") => Attach(plain),
        ("input") => Input(bytes),
        ("resize") => Resize(plain),
        ("ping") => Ping(plain),
        ("upload") => Upload(plain),
    }
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PtyUpload,
    fields: [
        (id, "id", plain),
        (name, "name", plain),
        (mime, "mime", plain),
        (data, "data", bytes),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PtyUploaded,
    fields: [
        (id, "id", plain),
        (path, "path", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PtyUploadFailed,
    fields: [
        (id, "id", plain),
        (reason, "reason", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PtyAttach,
    fields: [
        (id, "id", plain),
        (token, "token", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PtyResize,
    fields: [
        (cols, "cols", num),
        (rows, "rows", num),
    ]
);
crate::protojson::impl_oneof_msg!(
    deny_unknown: true,
    PtyServerFrame,
    fields: [
    ],
    oneof: frame => pty_server_frame::Frame {
        ("output") => Output(bytes),
        ("exit") => Exit(i32),
        ("pong") => Pong(plain),
        ("uploaded") => Uploaded(plain),
        ("uploadFailed" | "upload_failed") => UploadFailed(plain),
    }
);
crate::protojson::impl_enum!(RelayState, ["RELAY_STATE_UNSPECIFIED", "RELAY_STATE_DISCONNECTED", "RELAY_STATE_CONNECTING", "RELAY_STATE_CONNECTED", "RELAY_STATE_BACKOFF"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ConnectRelayRequest,
    fields: [
        (proxy_url, "proxyUrl" | "proxy_url", plain),
        (transport, "transport", plain),
        (extra_ca_path, "extraCaPath" | "extra_ca_path", plain),
        (ephemeral, "ephemeral", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ConnectRelayResponse,
    fields: [
        (status, "status", opt_plain),
        (link, "link", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    DisconnectRelayRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetRelayStatusRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetRelayLinkRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RotateRelayKeyRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RelayStatus,
    fields: [
        (state, "state", enum(crate::v2::RelayState)),
        (proxy, "proxy", plain),
        (room_id, "roomId" | "room_id", plain),
        (redacted_link, "redactedLink" | "redacted_link", plain),
        (transport, "transport", plain),
        (binding, "binding", plain),
        (binding_reason, "bindingReason" | "binding_reason", plain),
        (last_error, "lastError" | "last_error", plain),
        (connected_since, "connectedSince" | "connected_since", opt_plain),
        (active_streams, "activeStreams" | "active_streams", num),
        (ephemeral, "ephemeral", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    RelayLinkResponse,
    fields: [
        (link, "link", plain),
        (status, "status", opt_plain),
    ]
);
crate::protojson::impl_enum!(SettingsFile, ["SETTINGS_FILE_UNSPECIFIED", "SETTINGS_FILE_CONFIG", "SETTINGS_FILE_PERMISSIONS"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetSettingsRequest,
    fields: [
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SettingsFileState,
    fields: [
        (file, "file", enum(crate::v2::SettingsFile)),
        (path, "path", plain),
        (exists, "exists", plain),
        (values, "values", opt_plain),
        (error, "error", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SettingsOverride,
    fields: [
        (path, "path", plain),
        (source, "source", plain),
        (value, "value", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SettingsState,
    fields: [
        (config, "config", opt_plain),
        (permissions, "permissions", opt_plain),
        (overrides, "overrides", plain),
        (profile, "profile", plain),
        (restart_required, "restartRequired" | "restart_required", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    SettingsEdit,
    fields: [
        (path, "path", plain),
        (value, "value", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    UpdateSettingsRequest,
    fields: [
        (file, "file", enum(crate::v2::SettingsFile)),
        (edits, "edits", plain),
    ]
);
crate::protojson::impl_enum!(TurnState, ["TURN_STATE_UNSPECIFIED", "TURN_STATE_ADMITTED", "TURN_STATE_RUNNING", "TURN_STATE_FINISHED", "TURN_STATE_FAILED", "TURN_STATE_CANCELLED"]);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PromptTurn,
    fields: [
        (text, "text", plain),
        (attachments, "attachments", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    PromptAttachment,
    fields: [
        (name, "name", plain),
        (mime, "mime", plain),
        (data, "data", bytes),
        (path, "path", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CommandTurn,
    fields: [
        (command, "command", plain),
        (arguments, "arguments", plain),
        (text, "text", plain),
        (model, "model", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    ShellTurn,
    fields: [
        (command, "command", plain),
        (agent, "agent", plain),
        (model, "model", opt_plain),
    ]
);
crate::protojson::impl_oneof_msg!(
    deny_unknown: true,
    CreateTurnRequest,
    fields: [
        (session, "session", string),
    ],
    oneof: kind => create_turn_request::Kind {
        ("prompt") => Prompt(plain),
        ("command") => Command(plain),
        ("shell") => Shell(plain),
    }
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CreateTurnResponse,
    fields: [
        (turn, "turn", opt_plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    TurnInfo,
    fields: [
        (id, "id", plain),
        (session, "session", plain),
        (state, "state", enum(crate::v2::TurnState)),
        (finish, "finish", enum(crate::v2::FinishReason)),
        (error_code, "errorCode" | "error_code", plain),
        (error_message, "errorMessage" | "error_message", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    GetTurnRequest,
    fields: [
        (session, "session", plain),
        (turn, "turn", plain),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    WaitTurnRequest,
    fields: [
        (session, "session", plain),
        (turn, "turn", plain),
        (timeout_ms, "timeoutMs" | "timeout_ms", num),
    ]
);
crate::protojson::impl_de_msg!(
    deny_unknown: true,
    CancelTurnRequest,
    fields: [
        (only_if_current, "onlyIfCurrent" | "only_if_current", plain),
        (session, "session", plain),
        (turn, "turn", plain),
    ]
);
