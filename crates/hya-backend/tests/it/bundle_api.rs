//! Bundle management over the v1 API against a real daemon (`ListBundles`,
//! `InstallBundle`, `UninstallBundle`, `SetBundleEnabled`, `RefreshBundles`,
//! `ListTuiExtensions`).

use std::time::Duration;

use serde_json::{Value, json};

use crate::common::{Daemons, Scratch, TestResult, create_db};

const BUNDLE: &str = "e2e/tui-panel";

struct Api {
    client: reqwest::Client,
    url: String,
}

impl Api {
    async fn post(
        &self,
        path: &str,
        body: Value,
    ) -> Result<(u16, Value), Box<dyn std::error::Error>> {
        let resp = self
            .client
            .post(format!("{}{path}", self.url))
            .json(&body)
            .send()
            .await?;
        Ok((resp.status().as_u16(), resp.json().await?))
    }

    async fn status(&self, path: &str, body: Value) -> Result<u16, Box<dyn std::error::Error>> {
        Ok(self.post(path, body).await?.0)
    }

    async fn row(
        &self,
        dir: &str,
        id: &str,
        scope: &str,
    ) -> Result<Option<Value>, Box<dyn std::error::Error>> {
        let body: Value = self
            .client
            .get(format!("{}/v2/bundles", self.url))
            .query(&[("directory", dir)])
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(body["bundles"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|r| r["id"] == id && r["scope"] == scope)
            .cloned())
    }

    async fn has_tui_ext(&self, id: &str) -> Result<bool, Box<dyn std::error::Error>> {
        let body: Value = self
            .client
            .get(format!("{}/v2/tui-extensions", self.url))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(body["extensions"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|r| r["bundleId"] == id)))
    }
}

#[tokio::test]
async fn bundles_api_lifecycle_and_project_root_inventory_refresh() -> TestResult {
    let scratch = Scratch::new("hya-bundle-api")?;
    let root = &scratch.0;
    create_db(&root.join("s.db"))?;
    let started = scratch
        .hya()
        .args(["server", "start", "--json", "--db"])
        .arg(root.join("s.db"))
        .output()?;
    let info: Value = serde_json::from_slice(&started.stdout)?;
    let _daemon = Daemons(vec![i32::try_from(info["pid"].as_i64().ok_or("no pid")?)?]);
    let api = Api {
        client: reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()?,
        url: info["url"].as_str().ok_or("no url")?.into(),
    };

    let src = hya_backend::bundle::BundleSource::new(
        "tui-panel",
        vec![
            hya_backend::bundle::SourceFile::new(
                "bundle.yaml",
                b"schema_version: 2\nkind: Bundle\nidentity: { id: e2e/tui-panel, version: 1.0.0, publisher: e2e }\nassets: [{ id: panel, path: tui/main.ts }]\ntui: { api_version: 2, entry: tui/main.ts, sdk: 2.0.0, permissions: [tui.panel] }\n".to_vec(),
            ),
            hya_backend::bundle::SourceFile::new("tui/main.ts", b"export default {}\n".to_vec()),
        ],
    );
    let pkg = root.join("tui-panel.hyabundle");
    std::fs::write(
        &pkg,
        hya_backend::bundle_tooling::write_public_package(&src)?,
    )?;

    assert_eq!(
        api.status(
            "/v2/bundles:install",
            json!({"path": "tui-panel.hyabundle"})
        )
        .await?,
        400
    );

    let (st, body) = api
        .post("/v2/bundles:install", json!({"path": pkg}))
        .await?;
    assert_eq!((st, body["bundleId"].as_str()), (200, Some(BUNDLE)));
    assert!(api.has_tui_ext(BUNDLE).await?);

    assert_eq!(
        api.status(
            "/v2/bundles:set-enabled",
            json!({"bundleId": BUNDLE, "enabled": false})
        )
        .await?,
        200
    );
    assert_eq!(
        api.row("", BUNDLE, "user").await?.ok_or("disabled")?["state"],
        "disabled"
    );
    assert!(!api.has_tui_ext(BUNDLE).await?);
    assert_eq!(
        api.status(
            "/v2/bundles:set-enabled",
            json!({"bundleId": BUNDLE, "enabled": true})
        )
        .await?,
        200
    );
    assert!(api.has_tui_ext(BUNDLE).await?);

    assert_eq!(
        api.status("/v2/bundles:uninstall", json!({"bundleId": BUNDLE}))
            .await?,
        200
    );
    assert_eq!(
        api.status("/v2/bundles:uninstall", json!({"bundleId": BUNDLE}))
            .await?,
        404
    );

    let work = root.join("work");
    std::fs::create_dir_all(&work)?;
    let wd = work.to_string_lossy().into_owned();
    assert_eq!(
        api.status(
            "/v2/bundles:install",
            json!({"directory": wd, "path": pkg, "project": true})
        )
        .await?,
        200
    );
    assert_eq!(
        api.row(&wd, BUNDLE, "project").await?.ok_or("project")?["state"],
        "active"
    );
    assert!(api.row("", BUNDLE, "project").await?.is_none());
    assert_eq!(
        api.status(
            "/v2/bundles:uninstall",
            json!({"directory": wd, "bundleId": BUNDLE, "project": true})
        )
        .await?,
        200
    );

    // Multi-root project inventory vs refresh resolution.
    let (first, second) = (root.join("first"), root.join("second"));
    let nested = first.join("nested");
    for (dir, name, ns) in [
        (&first, "first", "s-inv"),
        (&second, "second", "s-inv"),
        (&second, "disabled", "d-inv"),
        (&nested, "nested", "n-inv"),
    ] {
        let b = dir.join(".hya/bundles").join(name);
        std::fs::create_dir_all(&b)?;
        std::fs::write(
            b.join("bundle.yaml"),
            format!(
                "schema_version: 2\nkind: Bundle\nidentity: {{ id: inventory/{name}, version: 1.0.0, publisher: inventory }}\nnamespace: {ns}\nresources:\n  skills: [{{ id: inv-demo, path: skill.md }}]\n"
            ),
        )?;
        std::fs::write(
            b.join("skill.md"),
            "---\nname: inv-demo\ndescription: d\n---\nbody\n",
        )?;
    }
    let broken = nested.join(".hya/bundles/broken");
    std::fs::create_dir_all(&broken)?;
    std::fs::write(broken.join("bundle.yaml"), "kind: [\n")?;

    for dir in [&first, &second] {
        let resp = api
            .client
            .put(format!("{}/v2/projects/trust", api.url))
            .json(&json!({"path": dir, "trust": "all"}))
            .send()
            .await?;
        assert_eq!(resp.status().as_u16(), 200);
    }
    assert_eq!(
        api.status(
            "/v2/projects",
            json!({"name": "inventory", "roots": [first, second]})
        )
        .await?,
        200
    );
    assert_eq!(
        api.status(
            "/v2/bundles:set-enabled",
            json!({"bundleId": "inventory/disabled", "enabled": false})
        )
        .await?,
        200
    );
    let nested_req = format!(" {} ", nested.display());
    assert_eq!(
        api.row(&nested_req, "inventory/nested", "project")
            .await?
            .ok_or("nested")?["state"],
        "active"
    );
    assert_eq!(
        api.row(&nested_req, broken.to_str().ok_or("b")?, "project")
            .await?
            .ok_or("broken")?["state"],
        "unreadable"
    );
    assert!(
        api.row(&nested_req, "inventory/first", "project")
            .await?
            .is_none()
    );
    assert_eq!(
        api.row(second.to_str().ok_or("s")?, "inventory/disabled", "project")
            .await?
            .ok_or("dis")?["state"],
        "disabled"
    );

    let (st, pub_resp) = api
        .post("/v2/bundles:refresh", json!({"directory": nested}))
        .await?;
    assert_eq!((st, pub_resp["scope"].as_str()), (200, Some("project")));
    let ids: Vec<&str> = pub_resp["bundles"]
        .as_array()
        .ok_or("bundles")?
        .iter()
        .filter_map(|r| r["id"].as_str())
        .filter(|id| id.starts_with("inventory/"))
        .collect();
    assert_eq!(ids, ["inventory/first"], "{pub_resp}");
    Ok(())
}

impl Api {
    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<(u16, Value), Box<dyn std::error::Error>> {
        let mut req = self.client.request(method, format!("{}{path}", self.url));
        if let Some(body) = body {
            req = req.json(&body);
        }
        let resp = req.send().await?;
        Ok((resp.status().as_u16(), resp.json().await?))
    }

    async fn registry_names(&self) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let (st, body) = self
            .send(reqwest::Method::GET, "/v2/bundle-registries", None)
            .await?;
        assert_eq!(st, 200, "{body}");
        Ok(body["registries"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|r| r["name"].as_str().map(str::to_owned))
            .collect())
    }
}

/// Writes a `file://` registry offering `local/greet` 1.0.0 and returns its
/// root URL.
fn greet_registry(root: &std::path::Path) -> Result<String, Box<dyn std::error::Error>> {
    use sha2::{Digest as _, Sha256};
    let reg = root.join("registry");
    std::fs::create_dir_all(reg.join(".well-known"))?;
    std::fs::create_dir_all(reg.join("v2/bundles/local"))?;
    std::fs::write(
        reg.join(".well-known/hya-registry-v2.json"),
        serde_json::to_vec(&json!({
            "protocol_version": 2, "name": "fixture", "index_url": "v2/index.json",
            "bundle_url_template": "v2/bundles/{publisher}/{name}.json",
        }))?,
    )?;
    let bytes = hya_backend::bundle_tooling::write_public_package(
        &hya_backend::bundle::BundleSource::new(
            "greet",
            vec![
                hya_backend::bundle::SourceFile::new(
                    "bundle.yaml",
                    b"schema_version: 2\nkind: Bundle\nidentity: { id: local/greet, version: 1.0.0, publisher: local }\n".to_vec(),
                ),
                hya_backend::bundle::SourceFile::new("server.sh", b"exit 0\n".to_vec()),
            ],
        ),
    )?;
    std::fs::write(reg.join("greet.hyabundle"), &bytes)?;
    std::fs::write(
        reg.join("v2/bundles/local/greet.json"),
        serde_json::to_vec(&json!({
            "schema_version": 2, "id": "local/greet", "publisher": "local", "trust_tier": "local",
            "versions": [{
                "version": "1.0.0", "published_at": "", "requires": [], "runtime_kind": "static",
                "artifacts": [{ "target": "any", "filename": "greet.hyabundle",
                    "download_url": "greet.hyabundle",
                    "sha256": hex::encode(Sha256::digest(&bytes)), "size_bytes": bytes.len() }],
            }],
        }))?,
    )?;
    std::fs::write(
        reg.join("v2/index.json"),
        serde_json::to_vec(&json!({
            "schema_version": 2, "profiles": [],
            "bundles": [{
                "id": "local/greet", "summary": "Says hello.", "runtime_kind": "static",
                "trust_tier": "local", "capabilities": ["agents"], "latest_version": "1.0.0",
                "tags": ["greeting"], "supported_targets": ["any"],
            }],
        }))?,
    )?;
    Ok(url::Url::from_directory_path(&reg)
        .map_err(|()| "registry URL")?
        .to_string())
}

#[tokio::test]
async fn bundle_registries_are_managed_searched_and_installed_from() -> TestResult {
    use reqwest::Method;
    let scratch = Scratch::new("hya-bundle-registry-api")?;
    let root = &scratch.0;
    create_db(&root.join("s.db"))?;
    let started = scratch
        .hya()
        .args(["server", "start", "--json", "--db"])
        .arg(root.join("s.db"))
        .output()?;
    let info: Value = serde_json::from_slice(&started.stdout)?;
    let _daemon = Daemons(vec![i32::try_from(info["pid"].as_i64().ok_or("no pid")?)?]);
    let api = Api {
        client: reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()?,
        url: info["url"].as_str().ok_or("no url")?.into(),
    };
    let url = greet_registry(root)?;

    // hya's own registry is listed until it is removed.
    assert_eq!(api.registry_names().await?, ["official"]);
    let (st, body) = api
        .send(Method::DELETE, "/v2/bundle-registries/official", None)
        .await?;
    // Empty lists are left out of the JSON.
    assert_eq!((st, body.get("registries")), (200, None), "{body}");
    let (st, _) = api
        .send(Method::DELETE, "/v2/bundle-registries/official", None)
        .await?;
    assert_eq!(st, 404);

    let (st, body) = api
        .send(
            Method::PUT,
            "/v2/bundle-registries/fixture",
            Some(json!({"url": url})),
        )
        .await?;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["name"], "fixture");
    assert_eq!(body.get("official").and_then(Value::as_bool), None);
    assert_eq!(api.registry_names().await?, ["fixture"]);
    // Concurrent changes must both survive, even for names that look like booleans.
    let (first, second) = tokio::try_join!(
        api.send(
            Method::PUT,
            "/v2/bundle-registries/true",
            Some(json!({"url":url}))
        ),
        api.send(
            Method::PUT,
            "/v2/bundle-registries/false",
            Some(json!({"url":url}))
        ),
    )?;
    assert_eq!((first.0, second.0), (200, 200));
    let sdk = hya_api::sdk::Sdk::for_local_daemon(&api.url, "")?;
    let result = sdk.search_registry_bundles("false", "true").await?;
    assert!(result.bundles.is_empty());
    for name in ["true", "false"] {
        let (st, body) = api
            .send(
                Method::DELETE,
                &format!("/v2/bundle-registries/{name}"),
                None,
            )
            .await?;
        assert_eq!(st, 200, "{body}");
    }

    for (path, body) in [
        (
            "/v2/bundle-registries/bad",
            json!({"url": "ftp://example.com/r"}),
        ),
        ("/v2/bundle-registries/bad name", json!({"url": url})),
        ("/v2/bundle-registries/x", json!({"name": "y", "url": url})),
    ] {
        let (st, body) = api.send(Method::PUT, path, Some(body)).await?;
        assert_eq!(st, 400, "{path}: {body}");
    }

    let (st, body) = api
        .send(Method::GET, "/v2/registry-bundles?query=GREETING", None)
        .await?;
    assert_eq!(st, 200, "{body}");
    let offer = &body["bundles"][0];
    assert_eq!(
        (&offer["id"], &offer["registry"], &offer["trustTier"]),
        (&json!("local/greet"), &json!("fixture"), &json!("local"))
    );
    assert_eq!(offer.get("installedVersion"), None);
    let (_, body) = api
        .send(
            Method::GET,
            "/v2/registry-bundles?query=nothing-like-it",
            None,
        )
        .await?;
    assert_eq!(body.get("bundles"), None, "{body}");
    let (st, _) = api
        .send(Method::GET, "/v2/registry-bundles?registry=nope", None)
        .await?;
    assert_eq!(st, 404);

    // A failed connection to the first registry must not hide a later match.
    let offline = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let (st, body) = api
        .send(
            Method::PUT,
            "/v2/bundle-registries/official",
            Some(json!({"url":format!("http://{offline}")})),
        )
        .await?;
    assert_eq!(st, 200, "{body}");
    assert_eq!(api.registry_names().await?, ["official", "fixture"]);
    let (st, body) = api
        .post(
            "/v2/bundles:install-from-registry",
            json!({"bundle": "local/greet"}),
        )
        .await?;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["bundleId"], "local/greet");
    assert!(
        body["refresh"]["bundles"]
            .as_array()
            .is_some_and(|b| b.iter().any(|b| b["id"] == "local/greet")),
        "{body}"
    );
    assert_eq!(
        api.row("", "local/greet", "user")
            .await?
            .ok_or("installed")?["state"],
        "active"
    );
    let (st, body) = api
        .send(Method::DELETE, "/v2/bundle-registries/official", None)
        .await?;
    assert_eq!(st, 200, "{body}");
    let (_, body) = api.send(Method::GET, "/v2/registry-bundles", None).await?;
    assert_eq!(body["bundles"][0]["installedVersion"], "1.0.0", "{body}");

    for (req, code) in [
        (json!({"bundle": "local/missing"}), 404),
        (json!({"bundle": "local/greet", "registry": "nope"}), 404),
        (json!({"bundle": "no-publisher"}), 400),
    ] {
        let (st, body) = api
            .post("/v2/bundles:install-from-registry", req.clone())
            .await?;
        assert_eq!(st, code, "{req}: {body}");
    }
    Ok(())
}

/// Writes a `file://` registry named `batch` offering `local/<name>` at each
/// listed version (the last is the latest) and returns its root URL.
///
/// * `root` - scratch directory to write the registry under.
/// * `bundles` - bundle names and their versions, oldest first.
fn versioned_registry(
    root: &std::path::Path,
    bundles: &[(&str, &[&str])],
) -> Result<String, Box<dyn std::error::Error>> {
    use sha2::{Digest as _, Sha256};
    let reg = root.join("batch-registry");
    std::fs::create_dir_all(reg.join(".well-known"))?;
    std::fs::create_dir_all(reg.join("v2/bundles/local"))?;
    std::fs::write(
        reg.join(".well-known/hya-registry-v2.json"),
        serde_json::to_vec(&json!({
            "protocol_version": 2, "name": "batch", "index_url": "v2/index.json",
            "bundle_url_template": "v2/bundles/{publisher}/{name}.json",
        }))?,
    )?;
    let mut index = Vec::new();
    for (name, versions) in bundles {
        let mut rows = Vec::new();
        for version in *versions {
            let mut manifest = format!(
                "schema_version: 2\nkind: Bundle\nidentity: {{ id: local/{name}, version: {version}, publisher: local }}\n"
            );
            if *name == "alpha" && *version == "1.0.0" {
                manifest.push_str("profile: { name: legacy }\n");
            }
            let bytes = hya_backend::bundle_tooling::write_public_package(
                &hya_backend::bundle::BundleSource::new(
                    *name,
                    vec![
                        hya_backend::bundle::SourceFile::new("bundle.yaml", manifest.into_bytes()),
                        hya_backend::bundle::SourceFile::new("server.sh", b"exit 0\n".to_vec()),
                    ],
                ),
            )?;
            let file = format!("{name}-{version}.hyabundle");
            std::fs::write(reg.join(&file), &bytes)?;
            rows.push(json!({
                "version": version, "published_at": "", "requires": [], "runtime_kind": "static",
                "artifacts": [{ "target": "any", "filename": file, "download_url": file,
                    "sha256": hex::encode(Sha256::digest(&bytes)), "size_bytes": bytes.len() }],
            }));
        }
        std::fs::write(
            reg.join(format!("v2/bundles/local/{name}.json")),
            serde_json::to_vec(&json!({
                "schema_version": 2, "id": format!("local/{name}"), "publisher": "local",
                "trust_tier": "local", "versions": rows,
            }))?,
        )?;
        index.push(json!({
            "id": format!("local/{name}"), "summary": "Fixture.", "runtime_kind": "static",
            "trust_tier": "local", "capabilities": ["agents"],
            "latest_version": versions.last().ok_or("no versions")?,
            "tags": [], "supported_targets": ["any"],
        }));
    }
    std::fs::write(
        reg.join("v2/index.json"),
        serde_json::to_vec(&json!({ "schema_version": 2, "profiles": [], "bundles": index }))?,
    )?;
    Ok(url::Url::from_directory_path(&reg)
        .map_err(|()| "registry URL")?
        .to_string())
}

#[tokio::test]
async fn bundles_update_together_or_not_at_all() -> TestResult {
    use reqwest::Method;
    let scratch = Scratch::new("hya-bundle-update-api")?;
    let root = &scratch.0;
    create_db(&root.join("s.db"))?;
    let started = scratch
        .hya()
        .args(["server", "start", "--json", "--db"])
        .arg(root.join("s.db"))
        .output()?;
    let info: Value = serde_json::from_slice(&started.stdout)?;
    let _daemon = Daemons(vec![i32::try_from(info["pid"].as_i64().ok_or("no pid")?)?]);
    let api = Api {
        client: reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()?,
        url: info["url"].as_str().ok_or("no url")?.into(),
    };
    let (st, body) = api
        .send(Method::DELETE, "/v2/bundle-registries/official", None)
        .await?;
    assert_eq!(st, 200, "{body}");
    let url = versioned_registry(
        root,
        &[
            ("alpha", &["1.0.0", "1.1.0"]),
            ("beta", &["1.0.0", "1.1.0"]),
        ],
    )?;
    let (st, body) = api
        .send(
            Method::PUT,
            "/v2/bundle-registries/batch",
            Some(json!({"url": url})),
        )
        .await?;
    assert_eq!(st, 200, "{body}");
    let version = |row: Option<Value>| row.map(|r| r["version"].clone());
    // Proto JSON writes `uint64` as a string.
    let generation = |body: &Value| {
        let g = &body["refresh"]["generation"];
        g.as_u64().or_else(|| g.as_str()?.parse().ok())
    };

    // The batch also installs: both bundles at their old release.
    let (st, body) = api
        .post(
            "/v2/bundles:update",
            json!({"bundles": ["local/alpha@1.0.0", "local/beta@1.0.0"], "registry": "batch"}),
        )
        .await?;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["bundleIds"], json!(["local/alpha", "local/beta"]));
    let before = generation(&body).ok_or("generation")?;
    // The API manages the registry. The CLI owns the user's profile files.
    let profiles = root.join("config/hya/profiles");
    std::fs::create_dir_all(&profiles)?;
    let old_profile = profiles.join("legacy.toml");
    std::fs::write(&old_profile, "")?;

    // One release that cannot install keeps the other from installing.
    let (st, body) = api
        .post(
            "/v2/bundles:update",
            json!({"bundles": ["local/alpha@1.1.0", "local/beta@9.9.9"]}),
        )
        .await?;
    assert_ne!(st, 200, "{body}");
    for id in ["local/alpha", "local/beta"] {
        assert_eq!(
            version(api.row("", id, "user").await?),
            Some(json!("1.0.0"))
        );
    }

    let (st, body) = api
        .post(
            "/v2/bundles:update",
            json!({"bundles": ["local/alpha@1.1.0", "local/beta@1.1.0"]}),
        )
        .await?;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["bundleIds"], json!(["local/alpha", "local/beta"]));
    // Both moved in the one refresh that followed.
    assert!(generation(&body) > Some(before), "{body}");
    for id in ["local/alpha", "local/beta"] {
        assert_eq!(
            version(api.row("", id, "user").await?),
            Some(json!("1.1.0"))
        );
    }

    // The first registry has alpha, but only the second has the requested release.
    let extra = versioned_registry(&root.join("extra"), &[("alpha", &["1.2.0"])])?;
    let (st, body) = api
        .send(
            Method::PUT,
            "/v2/bundle-registries/extra",
            Some(json!({"url": extra})),
        )
        .await?;
    assert_eq!(st, 200, "{body}");
    let (st, body) = api
        .post(
            "/v2/bundles:update",
            json!({"bundles": ["local/beta@1.1.0", "local/alpha@1.2.0"]}),
        )
        .await?;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["bundleIds"], json!(["local/beta", "local/alpha"]));
    assert_eq!(
        version(api.row("", "local/alpha", "user").await?),
        Some(json!("1.2.0"))
    );

    assert!(old_profile.exists());

    for req in [
        json!({"bundles": []}),
        json!({"bundles": ["local/alpha@1.1.0", "local/alpha"]}),
        json!({"bundles": ["no-publisher"]}),
    ] {
        let (st, body) = api.post("/v2/bundles:update", req.clone()).await?;
        assert_eq!(st, 400, "{req}: {body}");
    }
    let (st, _) = api
        .post(
            "/v2/bundles:update",
            json!({"bundles": ["local/alpha"], "registry": "nope"}),
        )
        .await?;
    assert_eq!(st, 404);
    Ok(())
}
