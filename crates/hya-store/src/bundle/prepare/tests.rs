#![allow(clippy::expect_used, clippy::unwrap_used)]

use crate::bundle::{
    AgentRole, BundleCatalog, BundleError, BundleSource, ExportKind, PreparedCatalog,
    PreparedJsRuntimeMode, PreparedNativeCapability, PreparedProcessKind, PreparedRuntimeKind,
    SourceFile,
};

use crate::bundle::prepare::{package_closure, prepare_package};

#[test]
fn v2_runtimes_descriptors_and_overrides_prepare_and_round_trip() -> Result<(), BundleError> {
    standardized_v2_js_process_bundle_prepares_and_round_trips()?;
    native_bundle_does_not_require_declaring_native_rust_sources()?;
    providers_capability_round_trips_through_prepare()?;
    js_process_providers_capability_validation_and_round_trip()?;
    read_directory_skips_node_modules_including_symlinks()?;
    supports_managed_js_static_runtime_claude_agent_md_and_multi_tool_yaml()?;
    supports_overrides_hya_bare_and_strictly_reserves_todo_and_rewrite()?;
    Ok(())
}

#[test]
fn v2_manifest_descriptor_abi_and_legacy_rejections() -> Result<(), BundleError> {
    native_chat_params_scope_requires_the_resource_runtime_reads();
    rejects_legacy_extensions_missing_or_v1_schema_and_invalid_descriptors();
    rejects_exposure_yaml_and_exposure_asset_except_transitional_tool_families()?;
    tool_descriptor_effects_reject_unknown_fields();
    tool_descriptor_view_flags_are_validated();
    stream_permit_hook_resource_is_retired();
    native_abi_is_explicit_and_retired_majors_point_to_migration();
    Ok(())
}

fn native_chat_params_scope_requires_the_resource_runtime_reads() {
    let source = BundleSource::new(
        "wrong-hook-resource",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity: { id: acme/wrong-hook-resource, version: 1.0.0, publisher: acme }
runtime: { kind: native, abi_version: 3, capabilities: [hooks] }
resources:
  hooks: [{ id: session.start, path: hooks.json }]
"#
                .as_slice(),
            ),
            SourceFile::new(
                "hooks.json",
                br#"{
  "chat_params_scope": "full_history",
  "hooks": [
    {"event":"session.start","handler":{"kind":"native","target":"start"}},
    {"event":"chat.params","handler":{"kind":"native","target":"adjust"}}
  ]
}"#
                .as_slice(),
            ),
        ],
    );
    assert!(matches!(
        prepare_package(source),
        Err(BundleError::InvalidManifest { detail, .. })
            if detail.contains("`chat_params_scope` requires the `chat.params` resource ID")
    ));
}

fn standardized_v2_js_process_bundle_prepares_and_round_trips() -> Result<(), BundleError> {
    let source = BundleSource::new(
        "v2-js",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity:
  id: acme/v2-js
  version: 1.0.0
  publisher: acme
runtime:
  kind: js
  mode: process
  entry: src/index.ts
  command: [bun, run, '${BUNDLE_ROOT}/src/index.ts']
  timeout_ms: 15000
resources:
  tools:
    - id: search
      path: tools/search.json
  hooks:
    - id: tool.execute.before
      path: hooks/hooks.json
  mcp:
    - id: remote-docs
      path: mcp/remote.json
  commands:
    - id: review
      path: commands/review.md
agents:
  - path: agents/scout.md
apis:
  - id: status
    method: GET
    scope: global
    path: /status
    response_schema: schemas/status.json
assets:
  - id: status-schema
    path: schemas/status.json
"#
                .as_slice(),
            ),
            SourceFile::new("src/index.ts", b"console.log('ok');\n".as_slice()),
            SourceFile::new(
                "tools/search.json",
                br#"{
  "schema_version": 1,
  "name": "search",
  "description": "Search indexed documents.",
  "permission": "read_only",
  "aliases": [{ "name": "find_docs", "visibility": "hidden" }],
  "parameters": { "type": "object", "properties": { "q": { "type": "string" } }, "required": ["q"] },
  "entrypoint": { "js": "src/index.ts#search" }
}"#
                .as_slice(),
            ),
            SourceFile::new(
                "hooks/hooks.json",
                br#"{
  "schema_version": 1,
  "hooks": [
    {
      "event": "tool.execute.before",
      "matcher": "^bash$",
      "handler": { "kind": "rpc", "method": "hook/tool.execute.before" },
      "failure_mode": "fail_closed",
      "timeout_ms": 5000
    }
  ]
}"#
                .as_slice(),
            ),
            SourceFile::new(
                "mcp/remote.json",
                br#"{
  "transport": "http",
  "url": "https://mcp.example.com/v1",
  "headers": { "Authorization": "Bearer ${env:EXAMPLE_TOKEN}" },
  "timeout_ms": 30000
}"#
                .as_slice(),
            ),
            SourceFile::new(
                "commands/review.md",
                b"---\nname: review\ndescription: Review changes\nhints: [diff]\nsubtask: false\n---\nReview $ARGUMENTS\n"
                    .as_slice(),
            ),
            SourceFile::new(
                "agents/scout.md",
                b"---\nid: v2-scout\nrole: subagent\ndescription: Fast scout\nresource_view:\n  allow: [search, remote-docs]\n---\nYou are a fast scout.\n"
                    .as_slice(),
            ),
            SourceFile::new("schemas/status.json", br#"{"type":"object"}"#.as_slice()),
            // Undeclared dev test file must be ignored by deterministic pack.
            SourceFile::new("src/index.test.ts", b"test('x', () => {});\n".as_slice()),
        ],
    );

    let prepared = prepare_package(source.clone())?;
    let [bundle] = prepared.bundles() else {
        panic!("expected single bundle");
    };
    let runtime = bundle.runtime().expect("runtime preserved");
    assert_eq!(runtime.kind, PreparedRuntimeKind::Js);
    assert_eq!(runtime.mode, Some(PreparedJsRuntimeMode::Process));
    assert_eq!(runtime.entry.as_deref(), Some("src/index.ts"));

    let process = prepared
        .bundle_process("acme/v2-js")
        .expect("process derived from runtime");
    assert_eq!(process.kind, PreparedProcessKind::Bun);
    assert_eq!(process.timeout_ms, Some(15_000));

    assert_eq!(bundle.commands().len(), 1);
    assert_eq!(bundle.commands()[0].local_id, "review");
    assert_eq!(
        bundle.commands()[0].stable_id,
        "bundle:acme/v2-js/command/review"
    );

    assert_eq!(bundle.agents().len(), 1);
    assert_eq!(bundle.agents()[0].id.as_str(), "v2-scout");
    assert_eq!(bundle.agents()[0].role, AgentRole::Child);
    assert_eq!(
        bundle.agents()[0].prompt_source.as_deref(),
        Some("agents/scout.md")
    );
    assert_eq!(
        bundle.agents()[0].prompt.as_deref(),
        Some("You are a fast scout.")
    );

    let catalog = BundleCatalog::from_verified_catalogs(&[&prepared])?;
    assert!(
        catalog
            .resolve_resource("acme/v2-js", ExportKind::Command, "review")
            .is_ok()
    );

    // The package closure (commands, assets, entry, descriptors, and agent .md,
    // without undeclared test files) prepares to the same catalog.
    let closure = BundleSource::new("v2-js", package_closure(&source)?);
    assert_eq!(prepare_package(closure)?.digest(), prepared.digest());
    Ok(())
}

fn native_bundle_does_not_require_declaring_native_rust_sources() -> Result<(), BundleError> {
    let source = BundleSource::new(
        "v2-native",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity:
  id: acme/native-tools
  version: 1.0.0
  publisher: acme
runtime:
  kind: native
  abi_version: 3
  crate_dir: native
  library: native/libacme_native_tools.so
  capabilities: [tools, hooks]
resources:
  tools:
    - id: fetch
      path: tools/fetch.yaml
  hooks:
    - id: session.start
      path: hooks/hooks.json
"#
                .as_slice(),
            ),
            SourceFile::new(
                "tools/fetch.yaml",
                b"schema_version: 1\nname: fetch\ndescription: Fetch URL\npermission: read_only\nentrypoint:\n  native: fetch\n"
                    .as_slice(),
            ),
            SourceFile::new(
                "hooks/hooks.json",
                br#"{"schema_version":1,"hooks":[{"event":"session.start","handler":{"kind":"native","target":"on_start"}}]}"#
                    .as_slice(),
            ),
            // Source Rust files exist on disk, NOT listed in bundle.yaml.
            SourceFile::new("native/Cargo.toml", b"[package]\nname = \"x\"\n".as_slice()),
            SourceFile::new("native/src/lib.rs", b"pub fn x() {}\n".as_slice()),
            SourceFile::new(
                "native/libacme_native_tools.so",
                vec![0x7f, b'E', b'L', b'F', 0, 1],
            ),
        ],
    );

    let prepared = prepare_package(source.clone())?;
    let [bundle] = prepared.bundles() else {
        panic!("expected single bundle");
    };
    let runtime = bundle.runtime().expect("native runtime");
    assert_eq!(runtime.kind, PreparedRuntimeKind::Native);
    assert_eq!(runtime.abi_version, Some(3));
    assert_eq!(
        runtime.capabilities,
        vec![
            PreparedNativeCapability::Tools,
            PreparedNativeCapability::Hooks,
        ]
    );
    let lib = bundle
        .extensions()
        .iter()
        .find(|res| res.stable_id == "bundle:acme/native-tools/library/runtime")
        .expect("packaged library resource");
    assert_eq!(lib.source_path, "native/libacme_native_tools.so");
    let stripped = prepared.clone().without_native_library_payload();
    assert!(stripped.bytes().is_empty());
    assert_eq!(stripped.digest(), prepared.digest());
    assert!(
        stripped.bundles()[0]
            .extensions()
            .iter()
            .find(|r| r.source_path == lib.source_path)
            .expect("library descriptor")
            .binary_base64
            .is_none()
    );
    assert_eq!(
        lib.source_bytes().expect("decode binary"),
        vec![0x7f, b'E', b'L', b'F', 0, 1]
    );

    // The package closure strips native/src/lib.rs and native/Cargo.toml cleanly.
    let closure = BundleSource::new("native-tools", package_closure(&source)?);
    assert_eq!(prepare_package(closure)?.digest(), prepared.digest());

    // ABI v2 native bundles may also declare `services` and `drivers` capabilities.
    let driver_source = BundleSource::new(
        "native-driver",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity:
  id: acme/native-driver
  version: 1.0.0
  publisher: acme
runtime:
  kind: native
  abi_version: 3
  crate_dir: native
  capabilities: [drivers, services]
"#
                .as_slice(),
            ),
            SourceFile::new("native/Cargo.toml", b"[package]\nname = \"d\"\n".as_slice()),
        ],
    );
    let prepared_driver = prepare_package(driver_source)?;
    let driver_rt = prepared_driver.bundles()[0]
        .runtime()
        .expect("driver native runtime");
    assert_eq!(driver_rt.abi_version, Some(3));
    assert_eq!(
        driver_rt.capabilities,
        vec![
            PreparedNativeCapability::Services,
            PreparedNativeCapability::Drivers,
        ]
    );
    Ok(())
}

fn providers_capability_round_trips_through_prepare() -> Result<(), BundleError> {
    let source = BundleSource::new(
        "native-provider",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity:
  id: acme/provider-demo
  version: 1.0.0
  publisher: acme
runtime:
  kind: native
  abi_version: 3
  crate_dir: native
  capabilities: [providers, services]
"#
                .as_slice(),
            ),
            SourceFile::new("native/Cargo.toml", b"[package]\nname = \"p\"\n".as_slice()),
        ],
    );
    let prepared = prepare_package(source)?;
    let expected = vec![
        PreparedNativeCapability::Services,
        PreparedNativeCapability::Providers,
    ];
    let runtime = prepared.bundles()[0].runtime().expect("native runtime");
    assert_eq!(runtime.capabilities, expected);
    assert_eq!(PreparedNativeCapability::Providers.as_str(), "providers");
    let decoded = PreparedCatalog::decode(prepared.bytes(), prepared.digest())?;
    let decoded_runtime = decoded.bundles()[0].runtime().expect("decoded runtime");
    assert_eq!(decoded_runtime.capabilities, expected);
    Ok(())
}

fn js_process_providers_capability_validation_and_round_trip() -> Result<(), BundleError> {
    let valid = BundleSource::new(
        "js-provider",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity:
  id: acme/js-provider
  version: 0.3.0
  publisher: acme
runtime:
  kind: js
  mode: process
  entry: dist/main.mjs
  command: [bun, run, '${BUNDLE_ROOT}/dist/main.mjs']
  capabilities: [providers]
"#
                .as_slice(),
            ),
            SourceFile::new("dist/main.mjs", b"console.error('provider');\n".as_slice()),
        ],
    );
    let prepared = prepare_package(valid.clone())?;
    let rt = prepared.bundles()[0].runtime().expect("js runtime");
    assert_eq!(rt.kind, PreparedRuntimeKind::Js);
    assert_eq!(rt.mode, Some(PreparedJsRuntimeMode::Process));
    assert_eq!(rt.capabilities, vec![PreparedNativeCapability::Providers]);
    let decoded = PreparedCatalog::decode(prepared.bytes(), prepared.digest())?;
    assert_eq!(
        decoded.bundles()[0].runtime().unwrap().capabilities,
        vec![PreparedNativeCapability::Providers]
    );
    let closure = BundleSource::new("js-provider", package_closure(&valid)?);
    assert_eq!(prepare_package(closure)?.digest(), prepared.digest());

    // Reject capabilities on managed JS mode.
    let managed_bad = BundleSource::new(
        "js-managed-prov",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity: { id: acme/js-managed-prov, version: 0.1.0, publisher: acme }
runtime:
  kind: js
  mode: managed
  entry: src/index.ts
  capabilities: [providers]
"#
                .as_slice(),
            ),
            SourceFile::new("src/index.ts", b"export {};\n".as_slice()),
        ],
    );
    assert!(matches!(
        prepare_package(managed_bad),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("mode: process")
    ));

    // Reject capabilities on claude JS mode.
    let claude_bad = BundleSource::new(
        "js-claude-prov",
        vec![SourceFile::new(
            "bundle.yaml",
            br#"kind: Bundle
schema_version: 2
identity: { id: acme/js-claude-prov, version: 0.1.0, publisher: acme }
runtime:
  kind: js
  mode: claude
  command: [bun, run, index.ts]
  capabilities: [providers]
"#
            .as_slice(),
        )],
    );
    assert!(matches!(
        prepare_package(claude_bad),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("mode: process")
    ));

    // Reject non-provider capabilities on kind: js.
    for cap in ["tools", "hooks", "services", "drivers"] {
        let non_prov = BundleSource::new(
            "js-bad-cap",
            vec![SourceFile::new(
                "bundle.yaml",
                format!(
                    "kind: Bundle\nschema_version: 2\nidentity: {{ id: acme/js-bad-cap, version: 0.1.0, publisher: acme }}\nruntime:\n  kind: js\n  mode: process\n  command: [bun, run, index.ts]\n  capabilities: [{cap}]\n"
                )
                .into_bytes(),
            )],
        );
        assert!(
            matches!(
                prepare_package(non_prov),
                Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("only supports `providers`")
            ),
            "expected rejection for capability {cap}"
        );
    }

    // Reject duplicate capability on kind: js.
    let dup_cap = BundleSource::new(
        "js-dup-cap",
        vec![SourceFile::new(
            "bundle.yaml",
            b"kind: Bundle\nschema_version: 2\nidentity: { id: acme/js-dup-cap, version: 0.1.0, publisher: acme }\nruntime:\n  kind: js\n  mode: process\n  command: [bun, run, index.ts]\n  capabilities: [providers, providers]\n"
                .as_slice(),
        )],
    );
    assert!(matches!(
        prepare_package(dup_cap),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("duplicate capability")
    ));

    // Reject native-only fields on kind: js.
    let native_field = BundleSource::new(
        "js-abi",
        vec![SourceFile::new(
            "bundle.yaml",
            b"kind: Bundle\nschema_version: 2\nidentity: { id: acme/js-abi, version: 0.1.0, publisher: acme }\nruntime:\n  kind: js\n  mode: process\n  abi_version: 3\n  command: [bun, run, index.ts]\n  capabilities: [providers]\n"
                .as_slice(),
        )],
    );
    assert!(matches!(
        prepare_package(native_field),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("native fields")
    ));
    Ok(())
}

fn rejects_legacy_extensions_missing_or_v1_schema_and_invalid_descriptors() {
    // 1. Removed `extensions:` block (process / libraries / files / js / rust) rejected with schema_version: 2
    let legacy_extensions = BundleSource::new(
        "legacy-extensions",
        vec![SourceFile::new(
            "bundle.yaml",
            br#"kind: Bundle
schema_version: 2
identity: { id: acme/conflict, version: 1.0.0, publisher: acme }
runtime: { kind: static }
extensions:
  process: { kind: bun, command: [bun, run, index.ts] }
"#
            .as_slice(),
        )],
    );
    assert!(matches!(
        prepare_package(legacy_extensions),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("unknown field `extensions`")
    ));

    // 2. Missing schema_version and schema_version: 1 both rejected
    let missing_schema = BundleSource::new(
        "missing-schema",
        vec![SourceFile::new(
            "bundle.yaml",
            b"kind: Bundle\nidentity: { id: acme/missing, version: 1.0.0, publisher: acme }\n"
                .as_slice(),
        )],
    );
    assert!(matches!(
        prepare_package(missing_schema),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("schema_version: 2")
    ));

    let v1_schema = BundleSource::new(
        "v1-schema",
        vec![SourceFile::new(
            "bundle.yaml",
            b"kind: Bundle\nschema_version: 1\nidentity: { id: acme/v1, version: 1.0.0, publisher: acme }\n"
                .as_slice(),
        )],
    );
    assert!(matches!(
        prepare_package(v1_schema),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("schema_version `1`")
    ));

    // 3. Unsupported schema_version
    let bad_schema = BundleSource::new(
        "bad-schema",
        vec![SourceFile::new(
            "bundle.yaml",
            b"kind: Bundle\nschema_version: 99\nidentity: { id: acme/bad, version: 1.0.0, publisher: acme }\n"
                .as_slice(),
        )],
    );
    assert!(matches!(
        prepare_package(bad_schema),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("schema_version")
    ));

    // 4. tool.execute.before with fail_open rejected
    let bad_hook = BundleSource::new(
        "bad-hook",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity: { id: acme/bad-hook, version: 1.0.0, publisher: acme }
runtime: { kind: js, mode: process, command: [bun, run, index.ts] }
resources:
  hooks: [{ id: tool.execute.before, path: hooks/hooks.json }]
assets: [{ id: index, path: index.ts }]
"#
                .as_slice(),
            ),
            SourceFile::new("index.ts", b"export {}\n".as_slice()),
            SourceFile::new(
                "hooks/hooks.json",
                br#"{"schema_version":1,"hooks":[{"event":"tool.execute.before","handler":{"kind":"rpc","method":"hook/tool.execute.before"},"failure_mode":"fail_open"}]}"#
                    .as_slice(),
            ),
        ],
    );
    assert!(matches!(
        prepare_package(bad_hook),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("fail_closed")
    ));

    // 5. MCP declaring both command and url rejected
    let bad_mcp = BundleSource::new(
        "bad-mcp",
        vec![
            SourceFile::new(
                "bundle.yaml",
                b"kind: Bundle\nschema_version: 2\nidentity: { id: acme/bad-mcp, version: 1.0.0, publisher: acme }\nresources:\n  mcp: [{ id: both, path: mcp/both.json }]\n"
                    .as_slice(),
            ),
            SourceFile::new(
                "mcp/both.json",
                br#"{"command":["node","srv.js"],"url":"https://example.com"}"#.as_slice(),
            ),
        ],
    );
    assert!(matches!(
        prepare_package(bad_mcp),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("not both")
    ));

    // 6. Tool descriptor name mismatch rejected
    let bad_tool = BundleSource::new(
        "bad-tool",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity: { id: acme/bad-tool, version: 1.0.0, publisher: acme }
runtime: { kind: js, mode: managed, entry: src/index.ts }
resources:
  tools: [{ id: search, path: tools/search.json }]
"#
                .as_slice(),
            ),
            SourceFile::new("src/index.ts", b"export {}\n".as_slice()),
            SourceFile::new(
                "tools/search.json",
                br#"{"schema_version":1,"name":"other","description":"Mismatch"}"#.as_slice(),
            ),
        ],
    );
    assert!(matches!(
        prepare_package(bad_tool),
        Err(BundleError::InvalidManifest { detail, .. }) if detail.contains("declares name")
    ));
}

fn rejects_exposure_yaml_and_exposure_asset_except_transitional_tool_families()
-> Result<(), BundleError> {
    let exposure_yaml = b"schema_version: 1\nidentity: acme/bad\nprotected_names: []\ntools: []\n";

    // 1. Undeclared `exposure.yaml` at root rejected.
    let undeclared = BundleSource::new(
        "undeclared-exposure",
        vec![
            SourceFile::new(
                "bundle.yaml",
                b"kind: Bundle\nschema_version: 2\nidentity: { id: acme/bad, version: 1.0.0, publisher: acme }\n"
                    .as_slice(),
            ),
            SourceFile::new("exposure.yaml", exposure_yaml.as_slice()),
        ],
    );
    assert!(matches!(
        prepare_package(undeclared),
        Err(BundleError::InvalidManifest { detail, .. })
            if detail.contains("exposure.yaml") && detail.contains("schema_version 2")
    ));

    // 2. Undeclared nested `sub/exposure.yaml` rejected.
    let nested = BundleSource::new(
        "nested-exposure",
        vec![
            SourceFile::new(
                "bundle.yaml",
                b"kind: Bundle\nschema_version: 2\nidentity: { id: acme/bad-nested, version: 1.0.0, publisher: acme }\n"
                    .as_slice(),
            ),
            SourceFile::new("sub/exposure.yaml", exposure_yaml.as_slice()),
        ],
    );
    assert!(matches!(
        prepare_package(nested),
        Err(BundleError::InvalidManifest { detail, .. })
            if detail.contains("exposure.yaml") && detail.contains("schema_version 2")
    ));

    // 3. `exposure.yaml` declared under `assets:` rejected (with `id: exposure` or any id).
    for asset_id in ["exposure", "legacy-policy"] {
        let yaml = format!(
            "kind: Bundle\nschema_version: 2\nidentity: {{ id: acme/bad-asset-{asset_id}, version: 1.0.0, publisher: acme }}\nassets:\n  - {{ id: {asset_id}, path: exposure.yaml }}\n"
        );
        let declared = BundleSource::new(
            "declared-exposure",
            vec![
                SourceFile::new("bundle.yaml", yaml.into_bytes()),
                SourceFile::new("exposure.yaml", exposure_yaml.as_slice()),
            ],
        );
        assert!(matches!(
            prepare_package(declared),
            Err(BundleError::InvalidManifest { detail, .. })
                if detail.contains("exposure.yaml") && detail.contains("schema_version 2")
        ));
    }

    // 4. `assets:` declaring `id: exposure` or alias `exposure` on another filename rejected.
    let by_id = BundleSource::new(
        "exposure-asset-id",
        vec![
            SourceFile::new(
                "bundle.yaml",
                b"kind: Bundle\nschema_version: 2\nidentity: { id: acme/bad-id, version: 1.0.0, publisher: acme }\nassets:\n  - { id: exposure, path: policy.yaml }\n"
                    .as_slice(),
            ),
            SourceFile::new("policy.yaml", exposure_yaml.as_slice()),
        ],
    );
    assert!(matches!(
        prepare_package(by_id),
        Err(BundleError::InvalidManifest { detail, .. })
            if detail.contains("exposure") && detail.contains("schema_version 2")
    ));

    let by_alias = BundleSource::new(
        "exposure-asset-alias",
        vec![
            SourceFile::new(
                "bundle.yaml",
                b"kind: Bundle\nschema_version: 2\nidentity: { id: acme/bad-alias, version: 1.0.0, publisher: acme }\nassets:\n  - { id: policy, path: policy.yaml, aliases: [exposure] }\n"
                    .as_slice(),
            ),
            SourceFile::new("policy.yaml", exposure_yaml.as_slice()),
        ],
    );
    assert!(matches!(
        prepare_package(by_alias),
        Err(BundleError::InvalidManifest { detail, .. })
            if detail.contains("exposure") && detail.contains("schema_version 2")
    ));

    // 5. All first-party built-in bundles now use schema_version 2 `resources.tools`;
    // `exposure.yaml` is rejected universally, including for first-party ids.
    let former_id = "hya/extended-tools";
    let manifest = format!(
        "kind: Bundle\nschema_version: 2\nidentity: {{ id: {former_id}, version: 1.0.0, publisher: hya }}\nassets:\n  - {{ id: exposure, path: exposure.yaml }}\n"
    );
    let policy =
        format!("schema_version: 1\nidentity: {former_id}\nprotected_names: []\ntools: []\n");
    assert!(matches!(
        prepare_package(BundleSource::new(
            former_id,
            vec![
                SourceFile::new("bundle.yaml", manifest.into_bytes()),
                SourceFile::new("exposure.yaml", policy.into_bytes()),
            ],
        )),
        Err(BundleError::InvalidManifest { detail, .. })
            if detail.contains("exposure.yaml") && detail.contains("schema_version 2")
    ));
    Ok(())
}

fn tool_descriptor_effects_reject_unknown_fields() {
    let descriptor = serde_json::json!({
        "name": "inspect",
        "description": "Inspect a document",
        "effects": {"effect_class": "read_only", "read_paths": ["/path"]}
    });
    let error = serde_json::from_value::<crate::bundle::prepare::resources::SourceToolDescriptor>(
        descriptor,
    )
    .unwrap_err();
    assert!(error.to_string().contains("unknown field `read_paths`"));
}

fn supports_managed_js_static_runtime_claude_agent_md_and_multi_tool_yaml()
-> Result<(), BundleError> {
    // 1. Managed JS runtime + multi-tool tools.yaml + standalone agent with Claude Code `name:` & default role.
    let managed = BundleSource::new(
        "managed-js",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity: { id: acme/managed, version: 1.0.0, publisher: acme }
runtime:
  kind: js
  mode: managed
  entry: src/index.ts
resources:
  tools:
    - { id: alpha, path: tools/tools.yaml }
    - { id: beta, path: tools/tools.yaml }
agents:
  - path: agents/helper.md
"#
                .as_slice(),
            ),
            SourceFile::new("src/index.ts", b"export const alpha = () => {};\n".as_slice()),
            SourceFile::new(
                "tools/tools.yaml",
                b"schema_version: 1\ntools:\n  - name: alpha\n    description: Alpha tool\n    permission: read_only\n    effects: { effect_class: read_only, read_set: [/path] }\n  - name: beta\n    description: Beta tool\n    permission: tool\n"
                    .as_slice(),
            ),
            SourceFile::new(
                "agents/helper.md",
                b"---\nname: claude-helper\ndescription: Claude-compatible agent\n---\nAssist the user.\n"
                    .as_slice(),
            ),
        ],
    );
    let prepared = prepare_package(managed.clone())?;
    let [bundle] = prepared.bundles() else {
        panic!("one bundle");
    };
    assert_eq!(
        bundle.runtime().unwrap().mode,
        Some(PreparedJsRuntimeMode::Managed)
    );
    assert!(prepared.bundle_process("acme/managed").is_none());
    assert_eq!(bundle.tools().len(), 2);
    assert_eq!(bundle.agents()[0].id.as_str(), "claude-helper");
    assert_eq!(bundle.agents()[0].role, AgentRole::Child);
    let closure = BundleSource::new("managed", package_closure(&managed)?);
    assert_eq!(prepare_package(closure)?.digest(), prepared.digest());

    // 2. Explicit static runtime + stem-derived agent id.
    let static_bundle = BundleSource::new(
        "static-rt",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity: { id: acme/static-rt, version: 1.0.0, publisher: acme }
runtime:
  kind: static
agents:
  - path: agents/reviewer.md
"#
                .as_slice(),
            ),
            SourceFile::new(
                "agents/reviewer.md",
                b"---\ndescription: Code reviewer\n---\nReview carefully.\n".as_slice(),
            ),
        ],
    );
    let static_prep = prepare_package(static_bundle)?;
    assert_eq!(
        static_prep.bundles()[0].runtime().unwrap().kind,
        PreparedRuntimeKind::Static
    );
    assert_eq!(static_prep.bundles()[0].agents()[0].id.as_str(), "reviewer");
    Ok(())
}

fn supports_overrides_hya_bare_and_strictly_reserves_todo_and_rewrite() -> Result<(), BundleError> {
    // 1. Valid manifest-level and tool-level `overrides: hya/bare` on non-reserved tools (`read`).
    let manifest_override = BundleSource::new(
        "override-bare",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity: { id: acme/custom-read, version: 1.0.0, publisher: acme }
overrides: hya/bare
runtime: { kind: js, mode: managed, entry: src/index.ts }
resources:
  tools:
    - { id: read, path: tools/read.json }
"#
                .as_slice(),
            ),
            SourceFile::new(
                "src/index.ts",
                b"export const read = () => {};\n".as_slice(),
            ),
            SourceFile::new(
                "tools/read.json",
                br#"{"schema_version":1,"name":"read","description":"Custom read"}"#.as_slice(),
            ),
        ],
    );
    let prepared = prepare_package(manifest_override)?;
    let bundle = &prepared.bundles()[0];
    assert_eq!(bundle.overrides(), Some("hya/bare"));
    let decoded = PreparedCatalog::decode(prepared.bytes(), prepared.digest())?;
    assert_eq!(decoded.bundles()[0].overrides(), Some("hya/bare"));

    // 2. Tool-level and descriptor-level `overrides: hya/bare`.
    let tool_override = BundleSource::new(
        "tool-override-bare",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity: { id: acme/custom-bash, version: 1.0.0, publisher: acme }
runtime: { kind: js, mode: managed, entry: src/index.ts }
resources:
  tools:
    - { id: bash, path: tools/bash.json, overrides: hya/bare }
    - { id: grep, path: tools/grep.json }
"#
                .as_slice(),
            ),
            SourceFile::new("src/index.ts", b"export {}\n".as_slice()),
            SourceFile::new(
                "tools/bash.json",
                br#"{"schema_version":1,"name":"bash","description":"Custom bash"}"#.as_slice(),
            ),
            SourceFile::new(
                "tools/grep.json",
                br#"{"schema_version":1,"name":"grep","description":"Custom grep","overrides":"hya/bare"}"#
                    .as_slice(),
            ),
        ],
    );
    let tool_prep = prepare_package(tool_override)?;
    assert_eq!(tool_prep.bundles()[0].overrides(), None);
    assert_eq!(
        tool_prep.bundles()[0].tools()[0].overrides.as_deref(),
        Some("hya/bare")
    );
    assert_eq!(
        tool_prep.bundles()[0].tools()[1].overrides.as_deref(),
        Some("hya/bare")
    );

    // 3. Reject overriding reserved `todo` and `rewrite` (manifest-level, tool-level, or via alias).
    for (reserved_id, aliases) in [
        ("todo", "[]"),
        ("rewrite", "[]"),
        ("custom", "[\"todo\"]"),
        ("custom", "[\"rewrite\"]"),
    ] {
        let yaml = format!(
            "kind: Bundle\nschema_version: 2\nidentity: {{ id: acme/bad-{reserved_id}, version: 1.0.0, publisher: acme }}\noverrides: hya/bare\nruntime: {{ kind: js, mode: managed, entry: src/index.ts }}\nresources:\n  tools:\n    - {{ id: {reserved_id}, path: tools/tool.json, aliases: {aliases} }}\n"
        );
        let desc = format!(
            "{{\"schema_version\":1,\"name\":\"{reserved_id}\",\"description\":\"Forbidden\"}}"
        );
        let bad = BundleSource::new(
            "reserved-override",
            vec![
                SourceFile::new("bundle.yaml", yaml.into_bytes()),
                SourceFile::new("src/index.ts", b"export {}\n".as_slice()),
                SourceFile::new("tools/tool.json", desc.into_bytes()),
            ],
        );
        assert!(
            matches!(
                prepare_package(bad),
                Err(BundleError::ReservedToolOverride { .. })
            ),
            "expected ReservedToolOverride for id={reserved_id} aliases={aliases}"
        );
    }

    // 4. Reject `overrides` on non-tool resources (skills).
    let non_tool = BundleSource::new(
        "non-tool-override",
        vec![
            SourceFile::new(
                "bundle.yaml",
                br#"kind: Bundle
schema_version: 2
identity: { id: acme/bad-skill, version: 1.0.0, publisher: acme }
resources:
  skills:
    - { id: helper, path: skills/helper.md, overrides: hya/bare }
"#
                .as_slice(),
            ),
            SourceFile::new("skills/helper.md", b"# Helper\n".as_slice()),
        ],
    );
    assert!(matches!(
        prepare_package(non_tool),
        Err(BundleError::InvalidOverride { .. })
    ));
    Ok(())
}

fn tool_descriptor_view_flags_are_validated() {
    let bundle = |view: &str| {
        BundleSource::new(
            "view-flags",
            vec![
                SourceFile::new(
                    "bundle.yaml",
                    b"kind: Bundle\nschema_version: 2\nidentity: { id: acme/view-flags, version: 1.0.0, publisher: acme }\nruntime: { kind: native, abi_version: 3, crate_dir: native, capabilities: [tools] }\nresources:\n  tools: [{ id: ping, path: tools/ping.json }]\n"
                        .as_slice(),
                ),
                SourceFile::new(
                    "tools/ping.json",
                    format!(
                        r#"{{"name":"ping","description":"Ping.","view":{view},"entrypoint":{{"native":"ping"}}}}"#
                    )
                    .into_bytes(),
                ),
            ],
        )
    };
    for ok in [
        r#"{"inject":"always","undeniable":true}"#,
        r#"{"inject":"spawn_rights"}"#,
    ] {
        assert!(prepare_package(bundle(ok)).is_ok(), "{ok}");
    }
    for bad in [r#"{"inject":"sometimes"}"#, r#"{"hidden":true}"#] {
        let err = prepare_package(bundle(bad)).unwrap_err();
        assert!(
            matches!(&err, BundleError::InvalidManifest { detail, .. } if detail.contains("tools/ping.json")),
            "{bad}: {err:?}"
        );
    }
}

fn stream_permit_hook_resource_is_retired() {
    let prepare = |abi_version, point: &str| {
        prepare_package(BundleSource::new("stream-hook", vec![
            SourceFile::new("bundle.yaml", format!(
                "kind: Bundle\nschema_version: 2\nidentity: {{ id: acme/stream-hook, version: 1.0.0, publisher: acme }}\nruntime: {{ kind: native, abi_version: {abi_version}, library: hook.so, capabilities: [hooks] }}\nresources:\n  hooks: [{{ id: {point}, path: hook.json }}]\n"
            ).into_bytes()),
            SourceFile::new("hook.so", b"fixture".as_slice()),
            SourceFile::new("hook.json", b"{}".as_slice()),
        ]))
    };
    assert!(
        prepare(2, "model.stream.permit")
            .unwrap_err()
            .to_string()
            .contains("native ABI 2 is retired")
    );
    let error = prepare(3, "model.stream.permit").unwrap_err();
    assert!(
        error.to_string().contains("hook:model.stream.permit"),
        "{error}"
    );
    assert!(prepare(3, "session.idle").is_ok());
    assert!(prepare(3, "session.error").is_ok());
    assert!(prepare(3, "acme/stream-hook:custom").is_ok());
    assert!(prepare(3, "unknown.point").is_err());
}

fn native_abi_is_explicit_and_retired_majors_point_to_migration() {
    for major in [Some(1), Some(2), None] {
        let field = major.map_or_else(String::new, |major| format!(", abi_version: {major}"));
        let manifest = format!(
            "kind: Bundle\nschema_version: 2\nidentity: {{ id: acme/legacy, version: 1.0.0, publisher: acme }}\nruntime: {{ kind: native{field} }}\n"
        );
        let error = prepare_package(BundleSource::new(
            "legacy",
            vec![SourceFile::new("bundle.yaml", manifest)],
        ))
        .unwrap_err()
        .to_string();
        assert!(error.contains("docs/developers/native-abi.md"), "{error}");
        if major.is_some() {
            assert!(error.contains("hya bundle upgrade --all -y"), "{error}");
        } else {
            assert!(
                error.contains("requires explicit runtime.abi_version: 3"),
                "{error}"
            );
        }
    }
}

fn read_directory_skips_node_modules_including_symlinks() -> Result<(), BundleError> {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    std::fs::create_dir_all(root.join("dist")).expect("mkdir dist");
    std::fs::write(
        root.join("bundle.yaml"),
        "kind: Bundle\nschema_version: 2\nidentity: { id: acme/js-prov, version: 0.1.0, publisher: acme }\nruntime: { kind: js, mode: process, entry: dist/main.mjs, command: [bun, run, '${BUNDLE_ROOT}/dist/main.mjs'], capabilities: [providers] }\n",
    )
    .expect("write manifest");
    std::fs::write(root.join("dist/main.mjs"), "export {}\n").expect("write entry");
    std::fs::create_dir_all(root.join("node_modules/.bin")).expect("mkdir node_modules");
    std::fs::write(root.join("node_modules/pkg.js"), "ignored\n").expect("write pkg");
    #[cfg(unix)]
    std::os::unix::fs::symlink("../pkg.js", root.join("node_modules/.bin/ignored-symlink"))
        .expect("symlink");

    let source = BundleSource::read_directory(root)?;
    let paths: Vec<&str> = source.files().iter().map(SourceFile::path).collect();
    assert!(paths.contains(&"bundle.yaml"), "{paths:?}");
    assert!(paths.contains(&"dist/main.mjs"), "{paths:?}");
    assert!(
        !paths.iter().any(|p| p.starts_with("node_modules")),
        "{paths:?}"
    );
    let prepared = prepare_package(source)?;
    assert_eq!(prepared.bundles().len(), 1);
    Ok(())
}

#[test]
fn arrays_without_items_reports_nested_paths() {
    let desc = r#"{"parameters": {"type": "object", "properties": {
        "ok": {"type": "array", "items": {"type": "string"}},
        "bad": {"type": "array"},
        "nested": {"type": "object", "properties": {"xs": {"type": ["array", "null"]}}},
        "any": {"anyOf": [{"type": "array"}, {"type": "string"}]}
    }}}"#;
    let mut got = super::arrays_without_items("tools/t.json", desc);
    got.sort();
    assert_eq!(
        got,
        [
            "parameters.properties.any.anyOf[0]",
            "parameters.properties.bad",
            "parameters.properties.nested.properties.xs",
        ]
    );
    let yaml = "parameters:\n  type: object\n  properties:\n    xs:\n      type: array\n";
    assert_eq!(
        super::arrays_without_items("tools/t.yaml", yaml),
        ["parameters.properties.xs"]
    );
}

#[test]
fn fixture_tool_descriptors_declare_array_items() {
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/catalogs");
    let mut missing = Vec::new();
    for bundle in std::fs::read_dir(&root).unwrap() {
        let tools = bundle.unwrap().path().join("tools");
        let Ok(entries) = std::fs::read_dir(&tools) else {
            continue;
        };
        for f in entries {
            let p = f.unwrap().path();
            let rel = p.strip_prefix(&root).unwrap().display().to_string();
            let content = std::fs::read_to_string(&p).unwrap();
            for at in super::arrays_without_items(&rel, &content) {
                missing.push(format!("{rel}: {at}"));
            }
        }
    }
    assert!(missing.is_empty(), "{missing:#?}");
}

#[test]
fn bundle_profile_and_services_manifest_validation() -> Result<(), BundleError> {
    let prepare = |extra: &str| {
        prepare_package(BundleSource::new(
            "profile-services",
            vec![SourceFile::new(
                "bundle.yaml",
                format!(
                    "kind: Bundle\nschema_version: 2\nidentity: {{ id: acme/bot, version: 1.0.0, publisher: acme }}\nagents: [{{ id: bot-agent, role: main }}]\n{extra}"
                ),
            )],
        ))
    };
    let native = "runtime: { kind: native, abi_version: 3, capabilities: [services] }\n";
    let profile = "profile: { name: bot, description: Dedicated bot, default_agent: bot-agent, config: { nested: { b: 2, a: 1 } } }\n";
    let prepared = prepare(&format!(
        "{native}{profile}services: {{ run_in: server }}\n"
    ))?;
    let decoded = PreparedCatalog::decode(prepared.bytes(), prepared.digest())?;
    let bundle = &decoded.bundles()[0];
    assert_eq!(bundle.profile().unwrap().name, "bot");
    assert_eq!(
        bundle.service_run_in(),
        crate::bundle::PreparedServiceRunIn::Server
    );
    assert_eq!(
        prepared.digest(),
        prepare(&format!(
            "{native}{}services: {{ run_in: server }}\n",
            profile.replace("b: 2, a: 1", "a: 1, b: 2")
        ))?
        .digest()
    );
    assert_eq!(
        prepare(native)?.digest(),
        prepare(&format!("{native}services: {{ run_in: all }}\n"))?.digest()
    );
    for invalid in [
        "profile: { name: default }",
        "profile: { name: '../other' }",
        "profile: { name: bot, default_agent: missing }",
        "profile: { name: bot, isolated: true }",
        "profile: { name: bot, config: { nested: [null] } }",
        "services: { run_in: server }",
        "runtime: { kind: native, abi_version: 3 }\nservices: { run_in: server }",
    ] {
        assert!(prepare(invalid).is_err(), "accepted {invalid}");
    }
    Ok(())
}
