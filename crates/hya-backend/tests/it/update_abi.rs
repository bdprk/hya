//! Exercise the update CLI against local release and bundle mirrors.
#![allow(clippy::unwrap_used)]

use crate::common::hya_bin;
use std::{
    fs,
    io::Cursor,
    os::unix::fs::{MetadataExt as _, PermissionsExt as _},
    path::Path,
    process::{Command, Output},
};

use hya_backend::app::bundle_registry::BundleRegistry;
use hya_backend::bundle::{
    BundleSource, PREPARED_ARCHIVE_ENTRY, SourceFile,
    validation::{digest_bytes, set_bundle_digest},
};
use serde_json::json;
use sevenz_rust2::{ArchiveEntry, ArchiveWriter, EncoderConfiguration, EncoderMethod};

fn write(path: &Path, text: impl AsRef<[u8]>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn executable(path: &Path, text: &str) {
    write(path, text);
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn succeeded(output: Output) {
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

fn opentui_target_pkg(target: &str) -> (&'static str, &'static str) {
    match target {
        "x86_64-unknown-linux-gnu" => ("core-linux-x64", "libopentui.so"),
        "aarch64-unknown-linux-gnu" => ("core-linux-arm64", "libopentui.so"),
        "aarch64-apple-darwin" => ("core-darwin-arm64", "libopentui.dylib"),
        other => panic!("unsupported test target for opentui: {other}"),
    }
}

#[derive(Clone, Copy)]
enum ReleaseFormat {
    TarGzWithBun,
    TarXzWithoutBun,
}

fn active_lib(prefix: &Path) -> std::path::PathBuf {
    let cur = prefix.join("lib/hya/current/lib/hya");
    if cur.is_dir() {
        cur
    } else {
        prefix.join("lib/hya")
    }
}

fn release(root: &Path, version: &str, restart_fails: bool, format: ReleaseFormat) {
    let target = hya_backend::version::TARGET;
    let name = format!("hya-{version}-{target}");
    let package = root.join(&name);
    let restart = if restart_fails {
        "printf '%s' attempted > \"$HYA_TEST_RESTART_MARKER\"; exit 42"
    } else {
        "exit 1"
    };
    executable(
        &package.join("bin/hya"),
        &format!(
            "#!/bin/sh\ncase \"$1\" in\nupdate-preflight)\n  case \"$0\" in */lib/hya/releases/*/bin/hya|*/.hya-update-stage.*/bin/hya) ;; *) exit 2;; esac\n  exec \"$HYA_TEST_REAL_HYA\" \"$@\";;\n--version) echo 'hya {version}';;\n*) case \"$*\" in *' server restart'*|*' server upgrade'*) {restart} ;; *) exit 1;; esac;;\nesac\n"
        ),
    );
    if matches!(format, ReleaseFormat::TarGzWithBun) {
        executable(
            &package.join("lib/hya/bin/bun"),
            "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 1.4.2; fi\n",
        );
        let (opentui_pkg, opentui_lib) = opentui_target_pkg(target);
        let opentui_dir = package.join(format!("lib/hya/tui/node_modules/@opentui/{opentui_pkg}"));
        write(&opentui_dir.join(opentui_lib), "seeded-opentui");
        write(
            &opentui_dir.join("package.json"),
            format!("{{\"name\":\"@opentui/{opentui_pkg}\",\"version\":\"0.5.12\"}}\n"),
        );
    }
    write(&package.join("lib/hya/bun-adapter/build"), version);
    write(
        &package.join("lib/hya/tui/frontend-version.ts"),
        format!("export const frontendVersion = \"{version}\"\n"),
    );
    write(&package.join("lib/hya/tui-web/build"), version);
    write(&package.join("bundles/hya-shipped.hyabundle"), version);

    let dir = root.join(format!("download/v{version}"));
    fs::create_dir_all(&dir).unwrap();
    let (ext, tar_flag) = match format {
        ReleaseFormat::TarGzWithBun => ("tar.gz", "-czf"),
        ReleaseFormat::TarXzWithoutBun => ("tar.xz", "-cJf"),
    };
    let filename = format!("{name}.{ext}");
    let archive = dir.join(&filename);
    succeeded(
        Command::new("tar")
            .args([tar_flag])
            .arg(&archive)
            .arg(&name)
            .current_dir(root)
            .output()
            .unwrap(),
    );
    write(
        &dir.join("SHA256SUMS"),
        format!(
            "{}  {filename}\n",
            digest_bytes(&fs::read(&archive).unwrap())
        ),
    );
}

fn library_fixture() -> Vec<u8> {
    if cfg!(target_os = "macos") {
        let cpu = if cfg!(target_arch = "aarch64") {
            0x0100_000cu32
        } else {
            0x0100_0007
        };
        let mut bytes = vec![0; 32];
        bytes[..4].copy_from_slice(&[0xcf, 0xfa, 0xed, 0xfe]);
        bytes[4..8].copy_from_slice(&cpu.to_le_bytes());
        bytes[12..16].copy_from_slice(&6u32.to_le_bytes());
        bytes
    } else {
        let mut bytes = vec![0; 64];
        bytes[..6].copy_from_slice(b"\x7fELF\x02\x01");
        bytes[16] = 3;
        bytes[18] = if cfg!(target_arch = "aarch64") {
            0xb7
        } else {
            0x3e
        };
        bytes
    }
}

/// The prepared payload and source manifest of a native ABI v3 bundle for `target`.
fn native_parts(id: &str, target: &str) -> (Vec<u8>, String) {
    let source = BundleSource::new(
        id,
        vec![
            SourceFile::new(
                "bundle.yaml",
                format!(
                    "kind: Bundle\nschema_version: 2\nidentity: {{ id: {id}, publisher: test, version: 1.0.0 }}\nruntime: {{ kind: native, abi_version: 3, library: libfixture.so }}\n"
                )
                .into_bytes(),
            ),
            SourceFile::new("libfixture.so", library_fixture()),
        ],
    );
    let (catalog, files) =
        hya_backend::bundle::prepare::package_closure_with_prepared(&source).unwrap();
    let catalog = catalog
        .with_native_artifact(hya_native_v3_wire::domain::bundle::PreparedNativeArtifact {
            target: target.into(),
            abi_version: 3,
            abi_digest: String::new(),
            rustc: hya_backend::version::RUSTC.into(),
            library_sha256: digest_bytes(
                files
                    .iter()
                    .find(|file| file.path() == "libfixture.so")
                    .unwrap()
                    .bytes(),
            ),
        })
        .unwrap();
    let mut bundle = catalog.bundles()[0].clone();
    set_bundle_digest(&mut bundle).unwrap();
    let prepared = serde_json::to_vec(&bundle).unwrap();
    let manifest = String::from_utf8(
        files
            .iter()
            .find(|file| file.path() == "bundle.yaml")
            .unwrap()
            .bytes()
            .to_vec(),
    )
    .unwrap();
    (prepared, manifest)
}

fn native_package(id: &str) -> Vec<u8> {
    let (prepared, manifest) = native_parts(id, hya_backend::version::TARGET);
    let library = library_fixture();
    let mut writer = ArchiveWriter::new(Cursor::new(Vec::new())).unwrap();
    writer.set_encrypt_header(false);
    writer.set_content_methods(vec![EncoderConfiguration::new(EncoderMethod::COPY)]);
    for (name, bytes) in [
        (PREPARED_ARCHIVE_ENTRY, prepared.as_slice()),
        ("bundle.yaml", manifest.as_bytes()),
        ("libfixture.so", library.as_slice()),
    ] {
        writer
            .push_archive_entry(ArchiveEntry::new_file(name), Some(Cursor::new(bytes)))
            .unwrap();
    }
    writer.finish().unwrap().into_inner()
}

async fn seed_incompatible(path: &Path, id: &str) {
    let (bytes, _) = native_parts(id, "other-target");
    let prepared =
        hya_backend::bundle::PreparedCatalog::decode(&bytes, &digest_bytes(&bytes)).unwrap();
    let sql = sqlx::SqlitePool::connect(path.to_str().unwrap())
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO installed_bundle
         (bundle_id, version, publisher, source_digest, prepared_digest, prepared_bytes, installed_at)
         VALUES (?, '1.0.0', 'test', ?, ?, ?, 1)",
    )
    .bind(id)
    .bind(vec![1u8; 32])
    .bind(prepared.digest())
    .bind(prepared.bytes())
    .execute(&sql)
    .await
    .unwrap();
    sql.close().await;
}

fn publish(registry: &Path, name: &str, bytes: &[u8]) {
    write(
        &registry.join(".well-known/hya-registry-v2.json"),
        json!({
            "protocol_version": 2, "name": "fixture", "index_url": "v2/index.json",
            "bundle_url_template": "v2/bundles/{publisher}/{name}.json",
            "profile_url_template": "v2/profiles/{name}.json",
        })
        .to_string(),
    );
    let path = format!("v2/artifacts/{name}.hyabundle");
    write(&registry.join(&path), bytes);
    let manifest = json!({
        "schema_version": 2, "id": format!("test/{name}"), "publisher": "test", "trust_tier": "local",
        "versions": [{
            "version": "1.0.0", "published_at": "2026-01-01T00:00:00Z", "requires": [],
            "runtime_kind": "native",
            "artifacts": [{
                "target": hya_backend::version::TARGET, "abi_major": 3,
                "filename": format!("{name}.hyabundle"), "download_url": path,
                "sha256": digest_bytes(bytes), "size_bytes": bytes.len(),
            }],
        }],
    });
    write(
        &registry.join(format!("v2/bundles/test/{name}.json")),
        manifest.to_string(),
    );
}

#[tokio::test]
async fn update_preflights_the_staged_release_and_rolls_back_restart_failure() {
    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path();
    let prefix = root.join("prefix");
    let mirror = root.join("registry");
    let releases = root.join("releases");
    let registry_url = reqwest::Url::from_directory_path(&mirror).unwrap();
    let release_url = reqwest::Url::from_directory_path(&releases).unwrap();
    let no_bun_mirror = reqwest::Url::from_directory_path(root.join("no-bun-mirror")).unwrap();
    let no_opentui_mirror =
        reqwest::Url::from_file_path(root.join("no-opentui-mirror.tgz")).unwrap();
    let db = root.join("daemon.db");
    let restart_marker = root.join("restart.marker");
    let hya_bin = hya_bin();
    let hya = || {
        let mut cmd = Command::new(&hya_bin);
        cmd.arg("--db")
            .arg(&db)
            .current_dir(root)
            .env("HYA_TEST_RESTART_MARKER", &restart_marker)
            .env("HYA_TEST_REAL_HYA", &hya_bin)
            .env("HYA_BUILTIN_BUNDLES", "bare")
            .env("HYA_TARGET", hya_backend::version::TARGET)
            .env("HYA_RELEASES_URL", release_url.as_str())
            .env("HYA_BUN_RELEASES_URL", no_bun_mirror.as_str())
            .env("HYA_OPENTUI_TARBALL_URL", no_opentui_mirror.as_str())
            .env_remove("HYA_BUN_PATH")
            .env_remove("HYA_REUSE_BUN_PATH")
            .env_remove("HYA_OPENTUI_PATH")
            .env_remove("HYA_REUSE_OPENTUI_PATH")
            .env_remove("HYA_HOME")
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("XDG_CACHE_HOME", root.join("cache"));
        cmd
    };
    let update = |version: &str| {
        hya()
            .args([
                "update",
                "--version",
                version,
                "--registry",
                registry_url.as_str(),
                "--prefix",
            ])
            .arg(&prefix)
            .output()
            .unwrap()
    };
    release(&releases, "9.9.1", false, ReleaseFormat::TarGzWithBun);
    succeeded(update("9.9.1"));

    let registry_path = root.join("data/hya/bundles/registry.sqlite3");
    fs::create_dir_all(registry_path.parent().unwrap()).unwrap();
    let registry = BundleRegistry::connect(registry_path.to_str().unwrap())
        .await
        .unwrap();
    seed_incompatible(&registry_path, "test/first").await;
    seed_incompatible(&registry_path, "test/second").await;
    registry
        .set_bundle_enabled("default", "test/second", false)
        .await
        .unwrap();
    let before = registry.snapshot().await.unwrap();

    let executable = prefix.join("bin/hya");
    let original = fs::read(&executable).unwrap();
    let original_inode = fs::metadata(&executable).unwrap().ino();
    write(&prefix.join("bin/user-script"), "foreign file");
    let same_release = update("9.9.1");
    assert!(String::from_utf8_lossy(&same_release.stdout).contains("already installed"));
    succeeded(same_release);
    assert_eq!(fs::metadata(&executable).unwrap().ino(), original_inode);

    release(&releases, "9.9.2", false, ReleaseFormat::TarXzWithoutBun);
    publish(&mirror, "first", &native_package("test/first"));
    let rejected = update("9.9.2");
    assert!(!rejected.status.success());
    let error = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        error.contains("native bundles incompatible") && error.contains("test/second"),
        "{error}"
    );
    assert_eq!(fs::read(&executable).unwrap(), original);
    assert_eq!(fs::metadata(&executable).unwrap().ino(), original_inode);
    assert_eq!(
        fs::read_to_string(active_lib(&prefix).join("tui-web/build")).unwrap(),
        "9.9.1"
    );
    assert_eq!(
        fs::read_to_string(prefix.join("bundles/hya-shipped.hyabundle")).unwrap(),
        "9.9.1"
    );
    assert_eq!(
        registry.snapshot().await.unwrap().generation,
        before.generation
    );

    publish(&mirror, "second", &native_package("test/second"));
    // Preserve the stored official tier even if the original proof cannot be reverified.
    let sql = sqlx::SqlitePool::connect(registry_path.to_str().unwrap())
        .await
        .unwrap();
    sqlx::query(
        "UPDATE installed_bundle SET trust_tier = 'official' WHERE bundle_id = 'test/first'",
    )
    .execute(&sql)
    .await
    .unwrap();
    let rejected = update("9.9.2");
    assert!(!rejected.status.success());
    let error = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        error.contains("test/first") && error.contains("must declare advisories_url"),
        "{error}"
    );
    assert_eq!(fs::metadata(&executable).unwrap().ino(), original_inode);
    assert_eq!(
        registry.snapshot().await.unwrap().generation,
        before.generation
    );
    sqlx::query("UPDATE installed_bundle SET trust_tier = 'local' WHERE bundle_id = 'test/first'")
        .execute(&sql)
        .await
        .unwrap();
    sql.close().await;

    let daemon = || {
        let mut cmd = hya();
        cmd.arg("server");
        cmd
    };
    succeeded(daemon().arg("start").output().unwrap());
    let daemon = DaemonGuard(daemon());
    release(&releases, "9.9.3", true, ReleaseFormat::TarXzWithoutBun);
    let rejected = update("9.9.3");
    assert!(!rejected.status.success());
    let error = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        error.contains("restored previous hya release and bundle registry"),
        "{error}"
    );
    assert_eq!(fs::read_to_string(&restart_marker).unwrap(), "attempted");
    assert_eq!(fs::metadata(&executable).unwrap().ino(), original_inode);
    assert_eq!(fs::read(&executable).unwrap(), original);
    assert_eq!(
        fs::read_to_string(active_lib(&prefix).join("tui-web/build")).unwrap(),
        "9.9.1"
    );
    assert_eq!(
        fs::read_to_string(prefix.join("bundles/hya-shipped.hyabundle")).unwrap(),
        "9.9.1"
    );
    let restored = registry.snapshot().await.unwrap();
    assert_eq!(restored.bundles, before.bundles);
    assert_eq!(restored.generation, before.generation + 2);
    drop(daemon);

    succeeded(update("9.9.2"));
    assert_ne!(fs::read(executable).unwrap(), original);
    let after = registry.snapshot_with_catalogs().await.unwrap();
    assert_eq!(after.generation, restored.generation + 1);
    assert_eq!(after.bundles.len(), 2);
    for loaded in after.bundles {
        assert_eq!(loaded.record.version, "1.0.0");
        assert_eq!(
            loaded.prepared.bundles()[0]
                .runtime()
                .unwrap()
                .native_artifact
                .as_ref()
                .unwrap()
                .abi_version,
            3
        );
    }
    release(&releases, "9.9.4", false, ReleaseFormat::TarXzWithoutBun);
    succeeded(update("9.9.4"));
    assert_eq!(
        registry.snapshot().await.unwrap().generation,
        after.generation,
        "activating a different release with the same ABI must skip native replacement"
    );
    assert!(
        registry
            .disabled_bundle_ids("default")
            .await
            .unwrap()
            .contains("test/second")
    );
    assert_eq!(
        fs::read_to_string(prefix.join("bin/user-script")).unwrap(),
        "foreign file"
    );
    let bun_version = Command::new(active_lib(&prefix).join("bin/bun"))
        .arg("--version")
        .output()
        .unwrap();
    assert!(bun_version.status.success());
    assert_eq!(String::from_utf8_lossy(&bun_version.stdout).trim(), "1.4.2");
    let (opentui_pkg, opentui_lib) = opentui_target_pkg(hya_backend::version::TARGET);
    assert_eq!(
        fs::read_to_string(active_lib(&prefix).join(format!(
            "tui/node_modules/@opentui/{opentui_pkg}/{opentui_lib}"
        )))
        .unwrap(),
        "seeded-opentui"
    );
    assert!(!fs::read_dir(&prefix).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".hya-update-stage.")
    }));
}

struct DaemonGuard(Command);

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        if let Ok(output) = self.0.args(["stop", "--force"]).output()
            && !output.status.success()
        {
            eprintln!(
                "stop update fixture daemon: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}

/// A mock release whose `bin/hya` delegates `update-preflight` and `server restart` to the real
/// `hya` binary (optionally failing `server restart` after stopping the old daemon to exercise
/// rollback restart).
fn release_delegating(root: &Path, version: &str, fail_restart: bool, format: ReleaseFormat) {
    let target = hya_backend::version::TARGET;
    let name = format!("hya-{version}-{target}");
    let package = root.join(&name);
    let restart_body = if fail_restart {
        // Stop the old daemon so rollback must restart it with its original launch precedence,
        // then fail the restart to trigger rollback.
        "\"$HYA_TEST_REAL_HYA\" $(printf '%s\\n' \"$@\" | awk '$0==\"--exe\"{skip=1;next} skip{skip=0;next} $0==\"restart\"||$0==\"upgrade\"{print \"stop\";next} {print}') >/dev/null 2>&1 || true; exit 42"
    } else {
        "exec \"$HYA_TEST_REAL_HYA\" \"$@\""
    };
    executable(
        &package.join("bin/hya"),
        &format!(
            "#!/bin/sh\ncase \"$*\" in\n*update-preflight*)\n  case \"$0\" in */lib/hya/releases/*/bin/hya|*/.hya-update-stage.*/bin/hya) ;; *) exit 2;; esac\n  exec \"$HYA_TEST_REAL_HYA\" \"$@\";;\n--version) echo 'hya {version}';;\n'server run'*|*' server run'*) exec \"$HYA_TEST_REAL_HYA\" \"$@\" ;;\n*' server restart'*|*' server upgrade'*) {restart_body} ;;\n*) exit 1;;\nesac\n"
        ),
    );
    if matches!(format, ReleaseFormat::TarGzWithBun) {
        executable(
            &package.join("lib/hya/bin/bun"),
            "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 1.4.2; fi\n",
        );
        let (opentui_pkg, opentui_lib) = opentui_target_pkg(target);
        let opentui_dir = package.join(format!("lib/hya/tui/node_modules/@opentui/{opentui_pkg}"));
        write(&opentui_dir.join(opentui_lib), "seeded-opentui");
        write(
            &opentui_dir.join("package.json"),
            format!("{{\"name\":\"@opentui/{opentui_pkg}\",\"version\":\"0.5.12\"}}\n"),
        );
    }
    write(&package.join("lib/hya/bun-adapter/build"), version);
    write(
        &package.join("lib/hya/tui/frontend-version.ts"),
        format!("export const frontendVersion = \"{version}\"\n"),
    );
    write(&package.join("lib/hya/tui-web/build"), version);
    write(&package.join("bundles/hya-shipped.hyabundle"), version);

    let dir = root.join(format!("download/v{version}"));
    fs::create_dir_all(&dir).unwrap();
    let (ext, tar_flag) = match format {
        ReleaseFormat::TarGzWithBun => ("tar.gz", "-czf"),
        ReleaseFormat::TarXzWithoutBun => ("tar.xz", "-cJf"),
    };
    let filename = format!("{name}.{ext}");
    let archive = dir.join(&filename);
    succeeded(
        Command::new("tar")
            .args([tar_flag])
            .arg(&archive)
            .arg(&name)
            .current_dir(root)
            .output()
            .unwrap(),
    );
    write(
        &dir.join("SHA256SUMS"),
        format!(
            "{}  {filename}\n",
            digest_bytes(&fs::read(&archive).unwrap())
        ),
    );
}

#[tokio::test]
async fn update_preserves_explicit_and_implicit_profile_precedence_and_custom_db_env() {
    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path().canonicalize().unwrap();
    let prefix = root.join("prefix");
    let releases = root.join("releases");
    let release_url = reqwest::Url::from_directory_path(&releases).unwrap();
    let no_bun_mirror = reqwest::Url::from_directory_path(root.join("no-bun-mirror")).unwrap();
    let no_opentui_mirror =
        reqwest::Url::from_file_path(root.join("no-opentui-mirror.tgz")).unwrap();
    let hya_bin = hya_bin();

    // Base config sets `profile = "auto"`.
    // `auto` is clean; `proj` references a sentinel `permission_preset` so Project scope refresh
    // visibly distinguishes whether the trusted Project's `profile = "proj"` overlay applied or
    // was overridden by an explicit `--profile auto`.
    let config_dir = root.join("config/hya");
    write(
        &config_dir.join("config.toml"),
        "schema_version = 3\nprofile = \"auto\"\n",
    );
    write(&config_dir.join("profiles/auto.toml"), "");
    write(
        &config_dir.join("profiles/proj.toml"),
        "permission_preset = \"missing-proj-preset\"\n",
    );
    let project = root.join("trusted-project");
    write(&project.join(".hya/config.toml"), "profile = \"proj\"\n");

    // An alternate config file where `auto` sets its own sentinel preset, to verify explicit
    // `--db` does not inherit the updater's `HYA_CONFIG`.
    let alt_config = root.join("alt/config.toml");
    write(&alt_config, "schema_version = 3\nprofile = \"auto\"\n");
    write(
        &root.join("alt/profiles/auto.toml"),
        "permission_preset = \"alt-config-preset\"\n",
    );

    let base_cmd = || {
        let mut cmd = Command::new(&hya_bin);
        cmd.env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", root.join("home"))
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("HYA_TEST_REAL_HYA", &hya_bin)
            .env("HYA_DISABLE_LOCAL_DISCOVERY", "1")
            .env("HYA_DISABLE_MODELS_FETCH", "1")
            .env("HYA_BUILTIN_BUNDLES", "bare")
            .env("HYA_TARGET", hya_backend::version::TARGET)
            .env("HYA_RELEASES_URL", release_url.as_str())
            .env("HYA_BUN_RELEASES_URL", no_bun_mirror.as_str())
            .env("HYA_OPENTUI_TARBALL_URL", no_opentui_mirror.as_str())
            .current_dir(&root);
        cmd
    };

    succeeded(
        base_cmd()
            .args(["trust", "set", "all"])
            .arg(&project)
            .output()
            .unwrap(),
    );

    // Seed initial installed release in `prefix`.
    release_delegating(&releases, "9.9.1", false, ReleaseFormat::TarGzWithBun);
    succeeded(
        base_cmd()
            .args(["update", "--version", "9.9.1", "--prefix"])
            .arg(&prefix)
            .output()
            .unwrap(),
    );

    let client = reqwest::Client::builder()
        .no_proxy()
        .pool_max_idle_per_host(0)
        .build()
        .unwrap();
    let register_project = |url: String, project: std::path::PathBuf| {
        let client = client.clone();
        async move {
            let resp = client
                .post(format!("{url}/v2/projects"))
                .json(&hya_api::v2::CreateProjectRequest {
                    name: "trusted-project".into(),
                    roots: vec![project.to_string_lossy().into_owned()],
                })
                .send()
                .await
                .unwrap();
            assert!(
                resp.status().is_success(),
                "create project failed: {} {}",
                resp.status(),
                resp.text().await.unwrap()
            );
        }
    };
    let project_overlay_applied = |url: String, project: std::path::PathBuf| {
        let client = client.clone();
        async move {
            let resp = client
                .post(format!("{url}/v2/bundles:refresh"))
                .json(&hya_api::v2::RefreshBundlesRequest {
                    directory: project.to_string_lossy().into_owned(),
                    session: None,
                })
                .send()
                .await
                .unwrap();
            let status = resp.status();
            let text = resp.text().await.unwrap();
            assert!(
                !text.contains("alt-config-preset"),
                "daemon unexpectedly loaded updater HYA_CONFIG: {status} {text}"
            );
            if status == reqwest::StatusCode::BAD_REQUEST {
                assert!(
                    text.contains("missing-proj-preset"),
                    "unexpected 400 from /v2/bundles:refresh: {text}"
                );
                return true;
            }
            assert!(
                status.is_success(),
                "unexpected status from /v2/bundles:refresh: {status} {text}"
            );
            let body: hya_api::v2::RefreshBundlesResponse = serde_json::from_str(&text).unwrap();
            assert_eq!(body.scope, "project", "expected registered project scope");
            assert!(
                body.errors.is_empty(),
                "unexpected refresh errors: {:?}",
                body.errors
            );
            false
        }
    };
    let read_disc = |db: &Path| -> serde_json::Value {
        serde_json::from_slice(&fs::read(format!("{}.server.json", db.display())).unwrap()).unwrap()
    };

    let auto_db = root.join("state/hya/profiles/auto/sessions.db");

    // 1. Implicit start on base profile `auto`: Project `profile = "proj"` applies before & after
    // `hya update` (even when the updater itself has `HYA_PROFILE=auto` set!).
    let started = base_cmd()
        .args(["server", "start", "--json"])
        .output()
        .unwrap();
    succeeded(started.clone());
    let mut guard = DaemonGuard({
        let mut c = base_cmd();
        c.args(["server"]);
        c
    });
    let info: serde_json::Value = serde_json::from_slice(&started.stdout).unwrap();
    let pid1 = info["pid"].as_i64().unwrap();
    let url1 = info["url"].as_str().unwrap().to_owned();
    register_project(url1.clone(), project.clone()).await;
    assert_eq!(read_disc(&auto_db)["launch"]["profileSource"], "base");
    assert!(
        project_overlay_applied(url1, project.clone()).await,
        "implicit base-profile daemon must apply trusted Project profile overlay"
    );

    release_delegating(&releases, "9.9.2", false, ReleaseFormat::TarXzWithoutBun);
    succeeded(
        base_cmd()
            .env("HYA_PROFILE", "auto")
            .args(["update", "--version", "9.9.2", "--prefix"])
            .arg(&prefix)
            .output()
            .unwrap(),
    );
    let after1 = read_disc(&auto_db);
    assert_ne!(after1["pid"].as_i64().unwrap(), pid1);
    assert_eq!(after1["launch"]["profileSource"], "base");
    assert!(
        project_overlay_applied(after1["url"].as_str().unwrap().to_owned(), project.clone()).await,
        "implicit daemon lost Project profile overlay after hya update"
    );
    drop(guard);

    // 2. Explicit `--profile auto` start on the exact same base profile: Project overlay is
    // overridden before AND after `hya update` AND after rollback!
    let started = base_cmd()
        .args(["--profile", "auto", "server", "start", "--json"])
        .output()
        .unwrap();
    succeeded(started.clone());
    guard = DaemonGuard({
        let mut c = base_cmd();
        c.args(["--profile", "auto", "server"]);
        c
    });
    let info: serde_json::Value = serde_json::from_slice(&started.stdout).unwrap();
    let pid2 = info["pid"].as_i64().unwrap();
    let url2 = info["url"].as_str().unwrap().to_owned();
    assert_eq!(read_disc(&auto_db)["launch"]["profileSource"], "cli");
    assert_eq!(read_disc(&auto_db)["launch"]["explicitProfile"], "auto");
    assert!(
        !project_overlay_applied(url2, project.clone()).await,
        "explicit --profile auto daemon must override Project profile overlay"
    );

    release_delegating(&releases, "9.9.3", false, ReleaseFormat::TarXzWithoutBun);
    succeeded(
        base_cmd()
            .args(["update", "--version", "9.9.3", "--prefix"])
            .arg(&prefix)
            .output()
            .unwrap(),
    );
    let after2 = read_disc(&auto_db);
    assert_ne!(after2["pid"].as_i64().unwrap(), pid2);
    assert_eq!(after2["launch"]["profileSource"], "cli");
    assert_eq!(after2["launch"]["explicitProfile"], "auto");
    assert!(
        !project_overlay_applied(after2["url"].as_str().unwrap().to_owned(), project.clone()).await,
        "explicit --profile auto daemon lost --profile precedence after hya update"
    );

    // 2b. Rollback after failed restart must also preserve `--profile auto` precedence.
    let pid_before_rb = after2["pid"].as_i64().unwrap();
    release_delegating(&releases, "9.9.4", true, ReleaseFormat::TarXzWithoutBun);
    let failed = base_cmd()
        .args(["update", "--version", "9.9.4", "--prefix"])
        .arg(&prefix)
        .output()
        .unwrap();
    assert!(!failed.status.success());
    let after_rb = read_disc(&auto_db);
    assert_ne!(after_rb["pid"].as_i64().unwrap(), pid_before_rb);
    assert_eq!(after_rb["launch"]["profileSource"], "cli");
    assert_eq!(after_rb["launch"]["explicitProfile"], "auto");
    assert!(
        !project_overlay_applied(
            after_rb["url"].as_str().unwrap().to_owned(),
            project.clone()
        )
        .await,
        "explicit --profile auto daemon lost --profile precedence after rollback"
    );
    drop(guard);

    // 3. Explicit `--db` daemon started implicitly must NOT inherit updater's `HYA_PROFILE` or
    // `HYA_CONFIG` on `hya update --db <custom>`.
    let custom_db = root.join("custom.db");
    let started = base_cmd()
        .arg("--db")
        .arg(&custom_db)
        .args(["server", "start", "--json"])
        .output()
        .unwrap();
    succeeded(started.clone());
    let _custom_guard = DaemonGuard({
        let mut c = base_cmd();
        c.arg("--db").arg(&custom_db).arg("server");
        c
    });
    let info: serde_json::Value = serde_json::from_slice(&started.stdout).unwrap();
    let pid3 = info["pid"].as_i64().unwrap();
    let url3 = info["url"].as_str().unwrap().to_owned();
    register_project(url3.clone(), project.clone()).await;
    assert!(
        project_overlay_applied(url3, project.clone()).await,
        "implicit custom --db daemon must apply trusted Project profile overlay"
    );

    release_delegating(&releases, "9.9.5", false, ReleaseFormat::TarXzWithoutBun);
    succeeded(
        base_cmd()
            .env("HYA_PROFILE", "auto")
            .env("HYA_CONFIG", &alt_config)
            .arg("--db")
            .arg(&custom_db)
            .args(["update", "--version", "9.9.5", "--prefix"])
            .arg(&prefix)
            .output()
            .unwrap(),
    );
    let after3 = read_disc(&custom_db);
    assert_ne!(after3["pid"].as_i64().unwrap(), pid3);
    assert_eq!(after3["launch"]["profileSource"], "base");
    assert!(after3["launch"].get("config").is_none());
    assert!(
        project_overlay_applied(after3["url"].as_str().unwrap().to_owned(), project).await,
        "custom --db daemon inherited updater's HYA_PROFILE/HYA_CONFIG"
    );
}

/// An isolated update environment: a release mirror, a bundle mirror and XDG dirs.
struct UpdateEnv {
    _scratch: tempfile::TempDir,
    root: std::path::PathBuf,
    prefix: std::path::PathBuf,
    releases: std::path::PathBuf,
    mirror: std::path::PathBuf,
}

impl UpdateEnv {
    fn new() -> Self {
        // Inside the target dir, so a test can hard-link the hya binary into the prefix.
        let scratch = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        let root = scratch.path().canonicalize().unwrap();
        Self {
            prefix: root.join("prefix"),
            releases: root.join("releases"),
            mirror: root.join("registry"),
            root,
            _scratch: scratch,
        }
    }
    fn hya(&self, program: &Path) -> Command {
        let mut cmd = Command::new(program);
        let url = |p: &Path| reqwest::Url::from_directory_path(p).unwrap().to_string();
        cmd.arg("--db")
            .arg(self.root.join("daemon.db"))
            .current_dir(&self.root)
            .env("HYA_TEST_REAL_HYA", hya_bin())
            .env("HYA_BUILTIN_BUNDLES", "bare")
            .env("HYA_TARGET", hya_backend::version::TARGET)
            .env("HYA_RELEASES_URL", url(&self.releases))
            .env(
                "HYA_BUN_RELEASES_URL",
                url(&self.root.join("no-bun-mirror")),
            )
            .env(
                "HYA_OPENTUI_TARBALL_URL",
                reqwest::Url::from_file_path(self.root.join("no-opentui-mirror.tgz"))
                    .unwrap()
                    .to_string(),
            )
            .env_remove("HYA_BUN_PATH")
            .env_remove("HYA_REUSE_BUN_PATH")
            .env_remove("HYA_OPENTUI_PATH")
            .env_remove("HYA_REUSE_OPENTUI_PATH")
            .env_remove("HYA_HOME")
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CACHE_HOME", self.root.join("cache"));
        cmd
    }
    fn registry_url(&self) -> String {
        reqwest::Url::from_directory_path(&self.mirror)
            .unwrap()
            .to_string()
    }
    /// `hya update --prefix` run by the test's hya binary.
    fn update(&self, version: &str) -> Output {
        self.hya(Path::new(&hya_bin()))
            .args(["update", "--version", version, "--registry"])
            .arg(self.registry_url())
            .arg("--prefix")
            .arg(&self.prefix)
            .output()
            .unwrap()
    }
    fn offline_official_update(&self) -> Command {
        let mut cmd = self.hya(Path::new(&hya_bin()));
        // Port zero cannot be a listening endpoint. Force the official HTTPS request to fail locally.
        cmd.env_remove("HYA_RELEASES_URL")
            .env_remove("HYA_REPO")
            .env_remove("HYA_VERSION")
            .env_remove("NO_PROXY")
            .env_remove("no_proxy")
            .env("HTTPS_PROXY", "http://127.0.0.1:0")
            .env("https_proxy", "http://127.0.0.1:0")
            .args(["update", "--prefix"])
            .arg(&self.prefix);
        cmd
    }
    /// Seed `test/first` built for another target and publish its ABI v3 replacement.
    async fn seed_first(&self) -> BundleRegistry {
        let path = self.root.join("data/hya/bundles/registry.sqlite3");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let registry = BundleRegistry::connect(path.to_str().unwrap())
            .await
            .unwrap();
        seed_incompatible(&path, "test/first").await;
        publish(&self.mirror, "first", &native_package("test/first"));
        registry
    }
    /// Release `version` with `script` as its `bin/hya`.
    fn release_with_script(&self, version: &str, script: &str) {
        release(
            &self.releases,
            version,
            false,
            ReleaseFormat::TarXzWithoutBun,
        );
        let name = format!("hya-{version}-{}", hya_backend::version::TARGET);
        executable(&self.releases.join(&name).join("bin/hya"), script);
        let dir = self.releases.join(format!("download/v{version}"));
        let filename = format!("{name}.tar.xz");
        succeeded(
            Command::new("tar")
                .arg("-cJf")
                .arg(dir.join(&filename))
                .arg(&name)
                .current_dir(&self.releases)
                .output()
                .unwrap(),
        );
        write(
            &dir.join("SHA256SUMS"),
            format!(
                "{}  {filename}\n",
                digest_bytes(&fs::read(dir.join(&filename)).unwrap())
            ),
        );
    }
    fn stage_dirs(&self) -> Vec<String> {
        fs::read_dir(&self.prefix)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".hya-update-stage."))
            .collect()
    }
}

async fn first_abi(registry: &BundleRegistry) -> String {
    let snap = registry.snapshot_with_catalogs().await.unwrap();
    let loaded = snap
        .bundles
        .iter()
        .find(|l| l.record.bundle_id == "test/first")
        .unwrap();
    let artifact = loaded.prepared.bundles()[0]
        .runtime()
        .unwrap()
        .native_artifact
        .clone()
        .unwrap();
    format!("{}/abi{}", artifact.target, artifact.abi_version)
}

fn assert_official_fetch_failed(output: Output, checksums_path: &str) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let expected = format!(
        "Error: fetch https://github.com/chrono-foundry/hya/releases/{checksums_path}/SHA256SUMS"
    );
    assert!(!output.status.success());
    assert!(stderr.lines().any(|line| line == expected), "{stderr}");
}

fn assert_update_selects_release(flags: &[&str], checksums_path: &str, version: &str) {
    let env = UpdateEnv::new();
    assert_official_fetch_failed(
        env.offline_official_update()
            .env("HYA_VERSION", "v9.9.1")
            .args(flags)
            .output()
            .unwrap(),
        checksums_path,
    );

    // Exercise the same selection through the installer using the local release mirror.
    for version in ["9.9.1", "9.9.2"] {
        release(&env.releases, version, false, ReleaseFormat::TarGzWithBun);
    }
    write(
        &env.releases.join("latest/download/SHA256SUMS"),
        fs::read(env.releases.join("download/v9.9.2/SHA256SUMS")).unwrap(),
    );
    succeeded(
        env.hya(Path::new(&hya_bin()))
            .env("HYA_VERSION", "v9.9.1")
            .args(["update", "--prefix"])
            .arg(&env.prefix)
            .args(flags)
            .output()
            .unwrap(),
    );
    assert_eq!(
        fs::read_to_string(active_lib(&env.prefix).join("tui-web/build")).unwrap(),
        version
    );
}

#[test]
fn update_uses_hya_version_for_official_checksums_and_installation() {
    assert_update_selects_release(&[], "download/v9.9.1", "9.9.1");
}

#[test]
fn update_empty_cli_version_selects_latest_over_hya_version() {
    assert_update_selects_release(&["--version", ""], "latest/download", "9.9.2");
}

fn interrupted_update() -> (UpdateEnv, Vec<u8>) {
    let env = UpdateEnv::new();
    release(&env.releases, "9.9.1", false, ReleaseFormat::TarGzWithBun);
    succeeded(env.update("9.9.1"));
    let bin = env.prefix.join("bin/hya");
    let original = fs::read(&bin).unwrap();
    // Killed after swapping bin/hya in, before lib/hya.
    let stage = env.prefix.join(".hya-update-stage.1");
    write(&stage.join("swap.list"), "bin/hya\nlib/hya\n");
    write(&stage.join("lib/hya/tui-web/build"), "9.9.2");
    fs::create_dir_all(stage.join("bin")).unwrap();
    fs::create_dir_all(stage.join("previous/bin")).unwrap();
    fs::rename(&bin, stage.join("previous/bin/hya")).unwrap();
    executable(&bin, "#!/bin/sh\nexit 1\n");
    (env, original)
}

#[test]
fn update_rolls_back_a_swap_that_a_killed_update_left_half_done() {
    let (env, original) = interrupted_update();
    let out = env.update("9.9.1");
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("already installed"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    succeeded(out);
    assert_eq!(fs::read(env.prefix.join("bin/hya")).unwrap(), original);
    assert_eq!(
        fs::read_to_string(active_lib(&env.prefix).join("tui-web/build")).unwrap(),
        "9.9.1"
    );
    assert!(env.stage_dirs().is_empty());
}

#[test]
fn update_recovers_an_interrupted_swap_when_official_fetch_fails() {
    let (env, original) = interrupted_update();
    assert_official_fetch_failed(
        env.offline_official_update().output().unwrap(),
        "latest/download",
    );
    assert_eq!(fs::read(env.prefix.join("bin/hya")).unwrap(), original);
    assert_eq!(
        fs::read_to_string(active_lib(&env.prefix).join("tui-web/build")).unwrap(),
        "9.9.1"
    );
    assert!(env.stage_dirs().is_empty());
}

#[test]
fn installed_hya_recovers_an_interrupted_runtime_swap() {
    let env = UpdateEnv::new();
    let (version, target) = (env!("CARGO_PKG_VERSION"), hya_backend::version::TARGET);
    let bin = env.prefix.join("bin/hya");
    let stage = env.prefix.join(".hya-update-stage.1");
    let previous = stage.join("previous");
    // The new binary is live, but the old runtime was moved aside before its replacement.
    write(&stage.join("swap.list"), "bin/hya\nlib/hya\n");
    write(&stage.join("lib/hya/tui-web/build"), "incoming");
    write(&previous.join("lib/hya/tui-web/build"), "original");
    fs::create_dir_all(stage.join("bin")).unwrap();
    fs::create_dir_all(env.prefix.join("lib")).unwrap();
    let old_bin = previous.join("bin/hya");
    fs::create_dir_all(old_bin.parent().unwrap()).unwrap();
    // Launch the hard link. A concurrent fork can briefly hold a copy's write
    // descriptor open and make exec fail with ETXTBSY on Linux.
    fs::copy(hya_bin(), &old_bin).unwrap();
    fs::create_dir_all(bin.parent().unwrap()).unwrap();
    fs::hard_link(hya_bin(), &bin).unwrap();
    let old_inode = fs::metadata(&old_bin).unwrap().ino();
    // A retry sees the restored release as already installed and needs no archive.
    write(
        &env.releases.join(format!("download/v{version}/SHA256SUMS")),
        format!("{}  hya-{version}-{target}.tar.gz\n", "0".repeat(64)),
    );

    let out = env
        .hya(&bin)
        .args(["update", "--version", version])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("already installed"));
    assert_eq!(fs::metadata(&bin).unwrap().ino(), old_inode);
    assert_eq!(
        fs::read_to_string(env.prefix.join("lib/hya/tui-web/build")).unwrap(),
        "original"
    );
    assert!(env.stage_dirs().is_empty());
}

#[tokio::test]
async fn self_update_of_the_installed_release_replaces_old_abi_native_bundles() {
    let env = UpdateEnv::new();
    let (version, target) = (env!("CARGO_PKG_VERSION"), hya_backend::version::TARGET);
    let bin = env.prefix.join("bin/hya");
    fs::create_dir_all(env.prefix.join("lib/hya")).unwrap();
    fs::create_dir_all(bin.parent().unwrap()).unwrap();
    fs::hard_link(hya_bin(), &bin).unwrap();
    // The installer reports "already installed" before it downloads the archive.
    write(
        &env.releases.join(format!("download/v{version}/SHA256SUMS")),
        format!("{}  hya-{version}-{target}.tar.gz\n", "0".repeat(64)),
    );
    let registry = env.seed_first().await;

    let out = env
        .hya(&bin)
        .args(["update", "--version", version, "--registry"])
        .arg(env.registry_url())
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("already installed"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    succeeded(out);
    assert_eq!(first_abi(&registry).await, format!("{target}/abi3"));
}

#[tokio::test]
async fn update_keeps_the_new_release_when_the_preflight_fails_after_the_registry_commit() {
    let env = UpdateEnv::new();
    release(&env.releases, "9.9.1", false, ReleaseFormat::TarGzWithBun);
    succeeded(env.update("9.9.1"));
    let registry = env.seed_first().await;
    // The staged preflight rejects `--plan` (exercising the legacy 1-byte UDS fallback), commits
    // the registry and gets the final go-ahead, then fails.
    let script = "#!/bin/sh\ncase \"$*\" in\n*update-preflight*--plan*) echo \"error: unexpected argument '--plan'\" >&2; exit 2;;\n*update-preflight*) \"$HYA_TEST_REAL_HYA\" \"$@\"; exit 9;;\n--version) echo 'hya 9.9.2';;\n*) exit 1;;\nesac\n";
    env.release_with_script("9.9.2", script);

    let out = env.update("9.9.2");
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    succeeded(out);
    assert!(
        stderr.contains("after the bundle registry commit"),
        "{stderr}"
    );
    assert_eq!(
        fs::read_to_string(env.prefix.join("bin/hya")).unwrap(),
        script
    );
    assert_eq!(
        first_abi(&registry).await,
        format!("{}/abi3", hya_backend::version::TARGET)
    );
    assert!(env.stage_dirs().is_empty());
}

#[tokio::test]
async fn update_removes_stale_stage_dirs_that_never_started_a_swap() {
    let env = UpdateEnv::new();
    release(&env.releases, "9.9.1", false, ReleaseFormat::TarGzWithBun);
    succeeded(env.update("9.9.1"));
    write(
        &env.prefix.join(".hya-update-stage.1/previous/bin/hya"),
        "stale",
    );

    succeeded(env.update("9.9.1"));
    assert!(env.stage_dirs().is_empty());
}

/// Packages a real `hya` binary archive (matching `CARGO_PKG_VERSION`) with a custom
/// `release-manifest.json` and `tui-web/build` marker into `releases_root/download/v<ver>/`.
fn real_binary_release(
    releases_root: &Path,
    version: &str,
    tui_build_id: &str,
    tui_web_build_id: &str,
    marker: &str,
    format: ReleaseFormat,
) {
    let target = hya_backend::version::TARGET;
    let name = format!("hya-{version}-{target}");
    let package = releases_root.join(&name);
    let _ = fs::remove_dir_all(&package);
    fs::create_dir_all(package.join("bin")).unwrap();
    // Copy the real `hya` binary so `/proc/<pid>/exe` resolves inside `lib/hya/releases/<id>/bin/hya`.
    fs::copy(hya_bin(), package.join("bin/hya")).unwrap();
    fs::set_permissions(package.join("bin/hya"), fs::Permissions::from_mode(0o755)).unwrap();
    if matches!(format, ReleaseFormat::TarGzWithBun) {
        executable(
            &package.join("lib/hya/bin/bun"),
            "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 1.4.2; fi\n",
        );
        let (opentui_pkg, opentui_lib) = opentui_target_pkg(target);
        let opentui_dir = package.join(format!("lib/hya/tui/node_modules/@opentui/{opentui_pkg}"));
        write(&opentui_dir.join(opentui_lib), "seeded-opentui");
        write(
            &opentui_dir.join("package.json"),
            format!("{{\"name\":\"@opentui/{opentui_pkg}\",\"version\":\"0.5.12\"}}\n"),
        );
    }
    write(&package.join("lib/hya/bun-adapter/build"), marker);
    write(
        &package.join("lib/hya/tui/frontend-version.ts"),
        format!("export const frontendVersion = \"{version}\"\n"),
    );
    write(&package.join("lib/hya/tui-web/build"), marker);
    write(
        &package.join("release-manifest.json"),
        serde_json::to_vec_pretty(&json!({
            "schema_version": 1,
            "version": version,
            "tag": format!("v{version}"),
            "published_at": "2026-12-12T00:00:00Z",
            "minimum_backend_version": hya_backend::version::MINIMUM_BACKEND_VERSION,
            "handoff": {
                "min_protocol_version": 1,
                "max_protocol_version": 2,
                "event_codec_version": 1,
                "capabilities": ["update_freeze", "tui_web_build_id"]
            },
            "store_schema": {
                "version": 8,
                "min_online_handoff_from_version": 8,
                "migration_class": "online_additive"
            },
            "frontend": {
                "tui_build_id": tui_build_id,
                "tui_web_build_id": tui_web_build_id,
                "tui_sdk_version": "2.1.0"
            }
        }))
        .unwrap(),
    );

    let dir = releases_root.join(format!("download/v{version}"));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let (ext, tar_flag) = match format {
        ReleaseFormat::TarGzWithBun => ("tar.gz", "-czf"),
        ReleaseFormat::TarXzWithoutBun => ("tar.xz", "-cJf"),
    };
    let filename = format!("{name}.{ext}");
    let archive = dir.join(&filename);
    let mut tar_cmd = Command::new("tar");
    if matches!(format, ReleaseFormat::TarXzWithoutBun) {
        tar_cmd.env("XZ_OPT", "-0");
    }
    succeeded(
        tar_cmd
            .args([tar_flag])
            .arg(&archive)
            .arg(&name)
            .current_dir(releases_root)
            .output()
            .unwrap(),
    );
    write(
        &dir.join("SHA256SUMS"),
        format!(
            "{}  {filename}\n",
            digest_bytes(&fs::read(&archive).unwrap())
        ),
    );
}

#[tokio::test]
async fn live_prebuilt_hot_update_retains_lease_and_rolls_back_zero_downtime() {
    let env = UpdateEnv::new();
    let version = env!("CARGO_PKG_VERSION");
    let db = env.root.join("daemon.db");

    // 1. Install v1 real binary into immutable prefix.
    real_binary_release(
        &env.releases,
        version,
        &format!("{version}-aaaa11112222"),
        &format!("{version}-bbbb11112222"),
        "build-v1",
        ReleaseFormat::TarGzWithBun,
    );
    succeeded(
        env.hya(Path::new(&hya_bin()))
            .args(["update", "--version", version, "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap(),
    );
    let rel_v1 = env.prefix.join("lib/hya/current").canonicalize().unwrap();
    assert_eq!(
        fs::read_to_string(active_lib(&env.prefix).join("tui-web/build")).unwrap(),
        "build-v1"
    );

    // 2. Start the real installed daemon via `<prefix>/bin/hya` and verify `.lease` is held.
    let installed_hya = env.prefix.join("bin/hya");
    let started = env
        .hya(&installed_hya)
        .args(["server", "start", "--json"])
        .output()
        .unwrap();
    succeeded(started.clone());
    let _guard = DaemonGuard({
        let mut c = env.hya(&installed_hya);
        c.arg("server");
        c
    });
    let info1: serde_json::Value = serde_json::from_slice(&started.stdout).unwrap();
    let pid1 = info1["pid"].as_i64().unwrap();
    let url1 = info1["url"].as_str().unwrap().to_owned();
    assert!(
        hya_backend::install_layout::is_lease_held(&rel_v1.join(".lease")),
        "running daemon must hold LOCK_SH lease on its immutable release directory"
    );

    // 3. Publish v2 real binary archive (reusing runtimes pool) and hot-update with --json-progress.
    real_binary_release(
        &env.releases,
        version,
        &format!("{version}-cccc33334444"),
        &format!("{version}-dddd33334444"),
        "build-v2",
        ReleaseFormat::TarXzWithoutBun,
    );
    let upd_out = env
        .hya(&installed_hya)
        .args([
            "update",
            "--version",
            version,
            "--force",
            "--bundles=none",
            "--json-progress",
            "--prefix",
        ])
        .arg(&env.prefix)
        .output()
        .unwrap();
    succeeded(upd_out.clone());
    let stdout = String::from_utf8_lossy(&upd_out.stdout);
    let progress_lines: Vec<serde_json::Value> = stdout
        .lines()
        .filter(|l| l.trim_start().starts_with('{'))
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        progress_lines
            .last()
            .is_some_and(|v| v["done"] == true && v["error"].is_null()),
        "expected final done=true NDJSON progress line; got:\n{stdout}"
    );

    let rel_v2 = env.prefix.join("lib/hya/current").canonicalize().unwrap();
    let prev_after_upd = env.prefix.join("lib/hya/previous").canonicalize().unwrap();
    assert_ne!(rel_v2, rel_v1);
    assert_eq!(prev_after_upd, rel_v1);
    assert_eq!(
        fs::read_to_string(active_lib(&env.prefix).join("tui-web/build")).unwrap(),
        "build-v2"
    );

    // Verify Tier 2 SCM_RIGHTS handoff preserved the exact listening port with a new PID & lease.
    let disc2: serde_json::Value =
        serde_json::from_slice(&fs::read(format!("{}.server.json", db.display())).unwrap())
            .unwrap();
    let pid2 = disc2["pid"].as_i64().unwrap();
    assert_ne!(pid2, pid1);
    assert_eq!(disc2["url"].as_str().unwrap(), url1);
    assert!(
        hya_backend::install_layout::is_lease_held(&rel_v2.join(".lease")),
        "new daemon must hold LOCK_SH lease on releases/<v2>"
    );
    // GC must preserve both `current` (v2) and `previous` (v1).
    let gc = hya_backend::install_layout::gc_releases(&env.prefix).unwrap();
    assert!(gc.removed_releases.is_empty());
    assert!(rel_v1.is_dir() && rel_v2.is_dir());

    // 4. Perform zero-downtime `hya update --rollback` back to v1 on the exact same port.
    let rb_out = env
        .hya(&installed_hya)
        .args(["update", "--rollback", "--json-progress", "--prefix"])
        .arg(&env.prefix)
        .output()
        .unwrap();
    succeeded(rb_out);
    assert_eq!(
        env.prefix.join("lib/hya/current").canonicalize().unwrap(),
        rel_v1
    );
    assert_eq!(
        env.prefix.join("lib/hya/previous").canonicalize().unwrap(),
        rel_v2
    );
    let disc3: serde_json::Value =
        serde_json::from_slice(&fs::read(format!("{}.server.json", db.display())).unwrap())
            .unwrap();
    let pid3 = disc3["pid"].as_i64().unwrap();
    assert_ne!(pid3, pid2);
    assert_eq!(
        disc3["url"].as_str().unwrap(),
        url1,
        "reverse Tier 2 rollback must preserve the exact listening port"
    );
    assert!(
        hya_backend::install_layout::is_lease_held(&rel_v1.join(".lease")),
        "rolled-back daemon must hold LOCK_SH lease on releases/<v1>"
    );
}

#[test]
fn rollback_reconciles_shipped_bundles_and_directory_conflict_leaves_active_release_intact() {
    let env = UpdateEnv::new();
    let target = hya_backend::version::TARGET;

    // Build mock 9.9.1 and 9.9.2 releases with secondary `bin/hya-migration` and differing shipped bundles.
    for (version, extra_bundle) in [("9.9.1", None), ("9.9.2", Some("hya-only-992.hyabundle"))] {
        let name = format!("hya-{version}-{target}");
        let package = env.releases.join(&name);
        executable(
            &package.join("bin/hya"),
            &format!(
                "#!/bin/sh\ncase \"$1\" in\nupdate-preflight) exec \"$HYA_TEST_REAL_HYA\" \"$@\";;\n--version) echo 'hya {version}';;\n*) exit 0;;\nesac\n"
            ),
        );
        executable(
            &package.join("bin/hya-migration"),
            &format!("#!/bin/sh\necho 'hya-migration {version}'\n"),
        );
        executable(
            &package.join("lib/hya/bin/bun"),
            "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 1.4.2; fi\n",
        );
        let (opentui_pkg, opentui_lib) = opentui_target_pkg(target);
        let opentui_dir = package.join(format!("lib/hya/tui/node_modules/@opentui/{opentui_pkg}"));
        write(&opentui_dir.join(opentui_lib), "seeded-opentui");
        write(
            &opentui_dir.join("package.json"),
            format!("{{\"name\":\"@opentui/{opentui_pkg}\",\"version\":\"0.5.12\"}}\n"),
        );
        write(&package.join("lib/hya/bun-adapter/build"), version);
        write(
            &package.join("lib/hya/tui/frontend-version.ts"),
            format!("export const frontendVersion = \"{version}\"\n"),
        );
        write(&package.join("lib/hya/tui-web/build"), version);
        write(
            &package.join("bundles/hya-coding-extras.hyabundle"),
            version,
        );
        if let Some(extra) = extra_bundle {
            write(&package.join("bundles").join(extra), version);
        }

        let dir = env.releases.join(format!("download/v{version}"));
        fs::create_dir_all(&dir).unwrap();
        let filename = format!("{name}.tar.gz");
        let archive = dir.join(&filename);
        succeeded(
            Command::new("tar")
                .args(["-czf"])
                .arg(&archive)
                .arg(&name)
                .current_dir(&env.releases)
                .output()
                .unwrap(),
        );
        write(
            &dir.join("SHA256SUMS"),
            format!(
                "{}  {filename}\n",
                digest_bytes(&fs::read(&archive).unwrap())
            ),
        );
    }

    // 1. Install 9.9.1 and drop an unrelated user bundle into `<prefix>/bundles/`.
    succeeded(
        env.hya(Path::new(&hya_bin()))
            .args(["update", "--version", "9.9.1", "--no-bundles", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap(),
    );
    write(&env.prefix.join("bundles/my-own.hyabundle"), "user-owned");
    assert_eq!(
        fs::read_to_string(env.prefix.join("bundles/hya-coding-extras.hyabundle")).unwrap(),
        "9.9.1"
    );

    // 2. Upgrade 9.9.1 -> 9.9.2.
    succeeded(
        env.hya(Path::new(&hya_bin()))
            .args(["update", "--version", "9.9.2", "--no-bundles", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap(),
    );
    assert_eq!(
        fs::read_to_string(env.prefix.join("bundles/hya-coding-extras.hyabundle")).unwrap(),
        "9.9.2"
    );
    assert!(env.prefix.join("bundles/hya-only-992.hyabundle").is_file());
    assert_eq!(
        fs::read_to_string(env.prefix.join("bundles/my-own.hyabundle")).unwrap(),
        "user-owned"
    );

    // 3. Finding #3 regression: `hya update --rollback` restores 9.9.1 shipped bundles,
    // removes newer 9.9.2-only shipped bundles, and preserves unrelated user bundles.
    succeeded(
        env.hya(Path::new(&hya_bin()))
            .args(["update", "--rollback", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap(),
    );
    let ver_after_rb = Command::new(env.prefix.join("bin/hya"))
        .arg("--version")
        .output()
        .unwrap();
    succeeded(ver_after_rb.clone());
    assert_eq!(
        String::from_utf8_lossy(&ver_after_rb.stdout).trim(),
        "hya 9.9.1"
    );
    assert_eq!(
        fs::read_to_string(env.prefix.join("bundles/hya-coding-extras.hyabundle")).unwrap(),
        "9.9.1",
        "rollback must restore previous release's shipped bundle"
    );
    assert!(
        !env.prefix.join("bundles/hya-only-992.hyabundle").exists(),
        "rollback must remove newer shipped bundles absent from rollback target"
    );
    assert_eq!(
        fs::read_to_string(env.prefix.join("bundles/my-own.hyabundle")).unwrap(),
        "user-owned",
        "rollback must preserve unrelated user bundles"
    );

    // 4. Finding #1 regression: directory conflict on secondary `bin/hya-migration` fails
    // activation cleanly while leaving `current` and `bin/hya` working on 9.9.1!
    let cur_before = fs::read_link(env.prefix.join("lib/hya/current")).unwrap();
    let prev_before = fs::read_link(env.prefix.join("lib/hya/previous")).unwrap();
    fs::remove_file(env.prefix.join("bin/hya-migration")).unwrap();
    fs::create_dir(env.prefix.join("bin/hya-migration")).unwrap();

    let conflict_out = env
        .hya(Path::new(&hya_bin()))
        .args(["update", "--version", "9.9.2", "--no-bundles", "--prefix"])
        .arg(&env.prefix)
        .output()
        .unwrap();
    assert!(
        !conflict_out.status.success(),
        "expected activation failure on bin/hya-migration directory conflict"
    );
    assert_eq!(
        fs::read_link(env.prefix.join("lib/hya/current")).unwrap(),
        cur_before,
        "failed activation must leave current pointing to 9.9.1"
    );
    assert_eq!(
        fs::read_link(env.prefix.join("lib/hya/previous")).unwrap(),
        prev_before,
        "failed activation must leave previous unchanged"
    );
    let ver_after_fail = Command::new(env.prefix.join("bin/hya"))
        .arg("--version")
        .output()
        .unwrap();
    succeeded(ver_after_fail.clone());
    assert_eq!(
        String::from_utf8_lossy(&ver_after_fail.stdout).trim(),
        "hya 9.9.1",
        "bin/hya must remain executable on 9.9.1 after failed activation"
    );
    assert_eq!(
        fs::read_to_string(env.prefix.join("bundles/hya-coding-extras.hyabundle")).unwrap(),
        "9.9.1",
        "failed activation must not overwrite shipped bundles"
    );
}

#[test]
fn preflight_commit_aborts_registry_transaction_when_rollback_snapshot_write_fails() {
    let env = UpdateEnv::new();
    let work = env.root.join("finding2-work");
    let sample_dir = work.join("sample");
    fs::create_dir_all(&sample_dir).unwrap();

    let hya_cli = || {
        let mut cmd = Command::new(hya_bin());
        cmd.current_dir(&work)
            .env("HYA_BUILTIN_BUNDLES", "bare")
            .env_remove("HYA_HOME")
            .env("XDG_CONFIG_HOME", env.root.join("config"))
            .env("XDG_DATA_HOME", env.root.join("data"))
            .env("XDG_STATE_HOME", env.root.join("state"))
            .env("XDG_CACHE_HOME", env.root.join("cache"));
        cmd
    };

    // Pack v1.0.0 and v2.0.0 of `test/sample`.
    for v in [1u32, 2u32] {
        write(
            &sample_dir.join("bundle.yaml"),
            format!(
                "kind: Bundle\nschema_version: 2\nidentity: {{ id: test/sample, publisher: test, version: {v}.0.0 }}\n"
            ),
        );
        succeeded(
            hya_cli()
                .args(["bundle", "pack"])
                .arg(&sample_dir)
                .arg(work.join(format!("{v}.hyabundle")))
                .output()
                .unwrap(),
        );
    }

    // Install 1.0.0 (registry generation becomes 1).
    succeeded(
        hya_cli()
            .args(["bundle", "install"])
            .arg(work.join("1.hyabundle"))
            .arg("-y")
            .output()
            .unwrap(),
    );

    let plan_path = work.join("plan.json");
    write(
        &plan_path,
        serde_json::to_string(&json!({
            "expected_generation": 1,
            "bundles_mode": "all",
            "entries": [{
                "bundle_id": "test/sample",
                "version": "2.0.0",
                "archive_path": work.join("2.hyabundle"),
                "native_abi_required": false
            }]
        }))
        .unwrap(),
    );

    // Point `--rollback-out` at an existing directory to force a snapshot write failure.
    let fail_out = hya_cli()
        .args(["update-preflight", "--commit"])
        .arg(&plan_path)
        .args(["--rollback-out"])
        .arg(&sample_dir)
        .arg("--defer-archive-gc")
        .output()
        .unwrap();
    assert!(
        !fail_out.status.success(),
        "commit must fail when --rollback-out cannot be written"
    );

    // Registry must remain untouched on v1.0.0 with generation 1.
    let list_after_fail = hya_cli().args(["bundle", "list"]).output().unwrap();
    succeeded(list_after_fail.clone());
    let list_txt = String::from_utf8_lossy(&list_after_fail.stdout);
    assert!(
        list_txt.contains("test/sample") && list_txt.contains("1.0.0"),
        "expected test/sample 1.0.0 after aborted commit, got:\n{list_txt}"
    );
    assert!(
        !list_txt.contains("2.0.0"),
        "aborted commit must not leave 2.0.0 in registry:\n{list_txt}"
    );

    // Immediate retry with the exact same plan (expected_generation=1) and a valid rollback path MUST succeed.
    let retry_rb = work.join("retry.json");
    succeeded(
        hya_cli()
            .args(["update-preflight", "--commit"])
            .arg(&plan_path)
            .args(["--rollback-out"])
            .arg(&retry_rb)
            .arg("--defer-archive-gc")
            .output()
            .unwrap(),
    );
    assert!(
        retry_rb.is_file(),
        "retry commit must write rollback snapshot"
    );

    let list_after_retry = hya_cli().args(["bundle", "list"]).output().unwrap();
    succeeded(list_after_retry.clone());
    let list_retry_txt = String::from_utf8_lossy(&list_after_retry.stdout);
    assert!(
        list_retry_txt.contains("test/sample") && list_retry_txt.contains("2.0.0"),
        "expected test/sample 2.0.0 after retry commit, got:\n{list_retry_txt}"
    );
}

#[test]
fn rollback_conflict_preserves_registry_and_snapshot_save_failure_aborts_upgrade() {
    let target = hya_backend::version::TARGET;

    // Shared helper: installs 9.9.1 + test/sample 1.0.0 and builds a 9.9.2 archive whose
    // `update-preflight --plan` emits a deterministic plan upgrading test/sample to 2.0.0.
    let setup_case = |label: &str| {
        let env = UpdateEnv::new();
        let work = env.root.join(label);
        let sample_dir = work.join("sample");
        fs::create_dir_all(&sample_dir).unwrap();

        let hya_no_db = || {
            let mut cmd = Command::new(hya_bin());
            cmd.current_dir(&work)
                .env("HYA_BUILTIN_BUNDLES", "bare")
                .env_remove("HYA_HOME")
                .env("XDG_CONFIG_HOME", env.root.join("config"))
                .env("XDG_DATA_HOME", env.root.join("data"))
                .env("XDG_STATE_HOME", env.root.join("state"))
                .env("XDG_CACHE_HOME", env.root.join("cache"));
            cmd
        };

        for v in [1u32, 2u32] {
            write(
                &sample_dir.join("bundle.yaml"),
                format!(
                    "kind: Bundle\nschema_version: 2\nidentity: {{ id: test/sample, publisher: test, version: {v}.0.0 }}\n"
                ),
            );
            succeeded(
                hya_no_db()
                    .args(["bundle", "pack"])
                    .arg(&sample_dir)
                    .arg(work.join(format!("{v}.hyabundle")))
                    .output()
                    .unwrap(),
            );
        }
        succeeded(
            hya_no_db()
                .args(["bundle", "install"])
                .arg(work.join("1.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );
        let plan_path = work.join("plan.json");
        write(
            &plan_path,
            serde_json::to_string(&json!({
                "expected_generation": 1,
                "bundles_mode": "all",
                "entries": [{
                    "bundle_id": "test/sample",
                    "version": "2.0.0",
                    "archive_path": work.join("2.hyabundle"),
                    "native_abi_required": false
                }]
            }))
            .unwrap(),
        );

        for version in ["9.9.1", "9.9.2"] {
            let name = format!("hya-{version}-{target}");
            let package = env.releases.join(&name);
            let preflight_arm = if version == "9.9.2" {
                format!(
                    "update-preflight) if [ \"$2\" = --plan ]; then cp '{}' \"$3\"; else exec \"$HYA_TEST_REAL_HYA\" \"$@\"; fi ;;",
                    plan_path.display()
                )
            } else {
                "update-preflight) exec \"$HYA_TEST_REAL_HYA\" \"$@\";;".to_owned()
            };
            executable(
                &package.join("bin/hya"),
                &format!(
                    "#!/bin/sh\ncase \"$1\" in\n{preflight_arm}\n--version) echo 'hya {version}';;\n*) exit 0;;\nesac\n"
                ),
            );
            executable(
                &package.join("bin/hya-migration"),
                &format!("#!/bin/sh\necho 'hya-migration {version}'\n"),
            );
            executable(
                &package.join("lib/hya/bin/bun"),
                "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 1.4.2; fi\n",
            );
            let (opentui_pkg, opentui_lib) = opentui_target_pkg(target);
            let opentui_dir =
                package.join(format!("lib/hya/tui/node_modules/@opentui/{opentui_pkg}"));
            write(&opentui_dir.join(opentui_lib), "seeded-opentui");
            write(
                &opentui_dir.join("package.json"),
                format!("{{\"name\":\"@opentui/{opentui_pkg}\",\"version\":\"0.5.12\"}}\n"),
            );
            write(&package.join("lib/hya/bun-adapter/build"), version);
            write(
                &package.join("lib/hya/tui/frontend-version.ts"),
                format!("export const frontendVersion = \"{version}\"\n"),
            );
            write(&package.join("lib/hya/tui-web/build"), version);

            let dir = env.releases.join(format!("download/v{version}"));
            fs::create_dir_all(&dir).unwrap();
            let filename = format!("{name}.tar.gz");
            let archive = dir.join(&filename);
            succeeded(
                Command::new("tar")
                    .args(["-czf"])
                    .arg(&archive)
                    .arg(&name)
                    .current_dir(&env.releases)
                    .output()
                    .unwrap(),
            );
            write(
                &dir.join("SHA256SUMS"),
                format!(
                    "{}  {filename}\n",
                    digest_bytes(&fs::read(&archive).unwrap())
                ),
            );
        }

        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--version", "9.9.1", "--no-bundles", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        (env, work)
    };

    let bundle_list = |env: &UpdateEnv, work: &Path| {
        let out = Command::new(hya_bin())
            .current_dir(work)
            .env("HYA_BUILTIN_BUNDLES", "bare")
            .env_remove("HYA_HOME")
            .env("XDG_CONFIG_HOME", env.root.join("config"))
            .env("XDG_DATA_HOME", env.root.join("data"))
            .env("XDG_STATE_HOME", env.root.join("state"))
            .env("XDG_CACHE_HOME", env.root.join("cache"))
            .args(["bundle", "list"])
            .output()
            .unwrap();
        succeeded(out.clone());
        String::from_utf8_lossy(&out.stdout).into_owned()
    };

    let installed_version = |env: &UpdateEnv| {
        let out = Command::new(env.prefix.join("bin/hya"))
            .arg("--version")
            .output()
            .unwrap();
        succeeded(out.clone());
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };

    // Case A (Re-review Finding #2): blocking `lib/hya/.last-registry-rollback.json` with a
    // directory MUST fail the upgrade and compensate the registry back to 1.0.0 while keeping 9.9.1.
    {
        let (env, work) = setup_case("save-conflict");
        fs::create_dir_all(env.prefix.join("lib/hya/.last-registry-rollback.json")).unwrap();
        let out = env
            .hya(Path::new(&hya_bin()))
            .args(["update", "--version", "9.9.2", "--bundles=all", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "upgrade must fail when .last-registry-rollback.json cannot be persisted"
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        let list = bundle_list(&env, &work);
        assert!(
            list.contains("test/sample") && list.contains("1.0.0") && !list.contains("2.0.0"),
            "failed snapshot persistence must roll back registry to 1.0.0, got:\n{list}"
        );
    }

    // Case B (Re-review Finding #1): directory conflict on `bin/hya-migration` during `--rollback`
    // MUST fail without mutating the registry away from 2.0.0; removing the conflict lets retry succeed.
    {
        let (env, work) = setup_case("reverse-conflict");
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--version", "9.9.2", "--bundles=all", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        assert!(bundle_list(&env, &work).contains("2.0.0"));

        fs::remove_file(env.prefix.join("bin/hya-migration")).unwrap();
        fs::create_dir(env.prefix.join("bin/hya-migration")).unwrap();

        let rb_fail = env
            .hya(Path::new(&hya_bin()))
            .args(["update", "--rollback", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !rb_fail.status.success(),
            "rollback must fail on bin/hya-migration directory conflict"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        let list_after_fail = bundle_list(&env, &work);
        assert!(
            list_after_fail.contains("test/sample")
                && list_after_fail.contains("2.0.0")
                && !list_after_fail.contains("1.0.0"),
            "failed rollback must keep registry on 2.0.0 to match 9.9.2 binary, got:\n{list_after_fail}"
        );

        // Removing the conflict allows rollback retry to restore BOTH 9.9.1 and 1.0.0!
        fs::remove_dir(env.prefix.join("bin/hya-migration")).unwrap();
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        let list_after_retry = bundle_list(&env, &work);
        assert!(
            list_after_retry.contains("test/sample")
                && list_after_retry.contains("1.0.0")
                && !list_after_retry.contains("2.0.0"),
            "retry rollback must restore registry to 1.0.0, got:\n{list_after_retry}"
        );
    }
}

#[test]
fn followup_upgrade_failure_readonly_rollback_and_double_rollback_keep_registry_aligned() {
    let target = hya_backend::version::TARGET;

    let setup_v2 = |label: &str| {
        let env = UpdateEnv::new();
        let work = env.root.join(label);
        let sample_dir = work.join("sample");
        fs::create_dir_all(&sample_dir).unwrap();

        let hya_no_db = || {
            let mut cmd = Command::new(hya_bin());
            cmd.current_dir(&work)
                .env("HYA_BUILTIN_BUNDLES", "bare")
                .env_remove("HYA_HOME")
                .env("XDG_CONFIG_HOME", env.root.join("config"))
                .env("XDG_DATA_HOME", env.root.join("data"))
                .env("XDG_STATE_HOME", env.root.join("state"))
                .env("XDG_CACHE_HOME", env.root.join("cache"));
            cmd
        };

        for v in [1u32, 2u32, 3u32] {
            write(
                &sample_dir.join("bundle.yaml"),
                format!(
                    "kind: Bundle\nschema_version: 2\nidentity: {{ id: test/sample, publisher: test, version: {v}.0.0 }}\n"
                ),
            );
            succeeded(
                hya_no_db()
                    .args(["bundle", "pack"])
                    .arg(&sample_dir)
                    .arg(work.join(format!("{v}.hyabundle")))
                    .output()
                    .unwrap(),
            );
        }
        succeeded(
            hya_no_db()
                .args(["bundle", "install"])
                .arg(work.join("1.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );

        let build_release = |v: u32, plan_file: Option<&Path>| {
            let version = format!("9.9.{v}");
            let name = format!("hya-{version}-{target}");
            let package = env.releases.join(&name);
            let preflight_arm = match plan_file {
                Some(pf) => format!(
                    "update-preflight) if [ \"$2\" = --plan ]; then cp '{}' \"$3\"; else exec \"$HYA_TEST_REAL_HYA\" \"$@\"; fi ;;",
                    pf.display()
                ),
                None => "update-preflight) exec \"$HYA_TEST_REAL_HYA\" \"$@\";;".to_owned(),
            };
            executable(
                &package.join("bin/hya"),
                &format!(
                    "#!/bin/sh\ncase \"$1\" in\n{preflight_arm}\n--version) echo 'hya {version}';;\n*) exit 0;;\nesac\n"
                ),
            );
            executable(
                &package.join("bin/hya-migration"),
                &format!("#!/bin/sh\necho 'hya-migration {version}'\n"),
            );
            executable(
                &package.join("lib/hya/bin/bun"),
                "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 1.4.2; fi\n",
            );
            let (opentui_pkg, opentui_lib) = opentui_target_pkg(target);
            let opentui_dir =
                package.join(format!("lib/hya/tui/node_modules/@opentui/{opentui_pkg}"));
            write(&opentui_dir.join(opentui_lib), "seeded-opentui");
            write(
                &opentui_dir.join("package.json"),
                format!("{{\"name\":\"@opentui/{opentui_pkg}\",\"version\":\"0.5.12\"}}\n"),
            );
            write(&package.join("lib/hya/bun-adapter/build"), &version);
            write(
                &package.join("lib/hya/tui/frontend-version.ts"),
                format!("export const frontendVersion = \"{version}\"\n"),
            );
            write(&package.join("lib/hya/tui-web/build"), &version);

            let dir = env.releases.join(format!("download/v{version}"));
            fs::create_dir_all(&dir).unwrap();
            let filename = format!("{name}.tar.gz");
            let archive = dir.join(&filename);
            succeeded(
                Command::new("tar")
                    .args(["-czf"])
                    .arg(&archive)
                    .arg(&name)
                    .current_dir(&env.releases)
                    .output()
                    .unwrap(),
            );
            write(
                &dir.join("SHA256SUMS"),
                format!(
                    "{}  {filename}\n",
                    digest_bytes(&fs::read(&archive).unwrap())
                ),
            );
        };

        let plan2 = work.join("plan2.json");
        write(
            &plan2,
            serde_json::to_string(&json!({
                "expected_generation": 1,
                "bundles_mode": "all",
                "entries": [{
                    "bundle_id": "test/sample",
                    "version": "2.0.0",
                    "archive_path": work.join("2.hyabundle"),
                    "native_abi_required": false
                }]
            }))
            .unwrap(),
        );
        let plan3 = work.join("plan3.json");
        write(
            &plan3,
            serde_json::to_string(&json!({
                "expected_generation": 2,
                "bundles_mode": "all",
                "entries": [{
                    "bundle_id": "test/sample",
                    "version": "3.0.0",
                    "archive_path": work.join("3.hyabundle"),
                    "native_abi_required": false
                }]
            }))
            .unwrap(),
        );

        build_release(1, None);
        build_release(2, Some(&plan2));
        build_release(3, Some(&plan3));

        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--version", "9.9.1", "--no-bundles", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--version", "9.9.2", "--bundles=all", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        (env, work)
    };

    let bundle_list = |env: &UpdateEnv, work: &Path| {
        let out = Command::new(hya_bin())
            .current_dir(work)
            .env("HYA_BUILTIN_BUNDLES", "bare")
            .env_remove("HYA_HOME")
            .env("XDG_CONFIG_HOME", env.root.join("config"))
            .env("XDG_DATA_HOME", env.root.join("data"))
            .env("XDG_STATE_HOME", env.root.join("state"))
            .env("XDG_CACHE_HOME", env.root.join("cache"))
            .args(["bundle", "list"])
            .output()
            .unwrap();
        succeeded(out.clone());
        String::from_utf8_lossy(&out.stdout).into_owned()
    };

    let installed_version = |env: &UpdateEnv| {
        let out = Command::new(env.prefix.join("bin/hya"))
            .arg("--version")
            .output()
            .unwrap();
        succeeded(out.clone());
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };

    // Case 1 (Round 2 Finding #1 — `later`): failed follow-up upgrade 9.9.2 -> 9.9.3 after
    // committing + compensating advances registry generation 2 -> 3 -> 4; prior rollback snapshot
    // must be rebased to generation 4 so rolling back to 9.9.1 still restores test/sample 1.0.0.
    {
        let (env, work) = setup_v2("r2-later");
        fs::remove_file(env.prefix.join("bin/hya-migration")).unwrap();
        fs::create_dir(env.prefix.join("bin/hya-migration")).unwrap();
        let u3 = env
            .hya(Path::new(&hya_bin()))
            .args(["update", "--version", "9.9.3", "--bundles=all", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !u3.status.success(),
            "9.9.3 upgrade must fail on bin/hya-migration conflict"
        );
        fs::remove_dir(env.prefix.join("bin/hya-migration")).unwrap();
        assert_eq!(installed_version(&env), "hya 9.9.2");
        assert!(bundle_list(&env, &work).contains("2.0.0"));

        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        let list = bundle_list(&env, &work);
        assert!(
            list.contains("test/sample") && list.contains("1.0.0") && !list.contains("2.0.0"),
            "rollback after failed follow-up upgrade must still restore 1.0.0, got:\n{list}"
        );
    }

    // Case 2 (Round 2 Finding #2 — `refresh`): read-only `lib/hya` fails rollback before mutating
    // the registry, so restoring permissions allows rollback retry to restore 9.9.1 + 1.0.0.
    {
        let (env, work) = setup_v2("r2-refresh");
        let lib_dir = env.prefix.join("lib/hya");
        fs::set_permissions(&lib_dir, fs::Permissions::from_mode(0o555)).unwrap();
        let rb_fail = env
            .hya(Path::new(&hya_bin()))
            .args(["update", "--rollback", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        fs::set_permissions(&lib_dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            !rb_fail.status.success(),
            "rollback must fail when lib/hya is read-only"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        assert!(bundle_list(&env, &work).contains("2.0.0"));

        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        let list = bundle_list(&env, &work);
        assert!(
            list.contains("test/sample") && list.contains("1.0.0") && !list.contains("2.0.0"),
            "rollback after repairing lib/hya permissions must restore 1.0.0, got:\n{list}"
        );
    }

    // Case 3 (Round 2 Finding #3 — `twice`): second consecutive rollback flips both binary AND
    // bundle registry back to 9.9.2 / 2.0.0 because the first rollback persisted its inverse.
    {
        let (env, work) = setup_v2("r2-twice");
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        assert!(bundle_list(&env, &work).contains("1.0.0"));

        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        let list = bundle_list(&env, &work);
        assert!(
            list.contains("test/sample") && list.contains("2.0.0") && !list.contains("1.0.0"),
            "second rollback must restore 2.0.0 alongside 9.9.2, got:\n{list}"
        );
    }

    // Case 4 (Round 3 Finding #1 — `standalone` release-pair guard): if `current`/`previous` move
    // to 9.9.3/9.9.2 externally while the old 9.9.2/9.9.1 rollback snapshot remains on disk,
    // rolling back 9.9.3 -> 9.9.2 must NOT apply the 9.9.2 -> 9.9.1 bundle rollback!
    {
        let (env, work) = setup_v2("r3-standalone-pair");
        let saved_rb = env.prefix.join("lib/hya/.last-registry-rollback.json");
        assert!(saved_rb.is_file());
        let rel_992 = fs::read_link(env.prefix.join("lib/hya/current")).unwrap();
        // Stage a 9.9.3 release directly as an external standalone install would, leaving the
        // older 9.9.2/9.9.1 `.last-registry-rollback.json` untouched on disk.
        let rel_993_id = "9.9.3-standalone";
        let rel_993_dir = env.prefix.join("lib/hya/releases").join(rel_993_id);
        executable(
            &rel_993_dir.join("bin/hya"),
            "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'hya 9.9.3'; fi\n",
        );
        executable(
            &rel_993_dir.join("bin/hya-migration"),
            "#!/bin/sh\necho 'hya-migration 9.9.3'\n",
        );
        fs::File::create(rel_993_dir.join(".lease")).unwrap();
        write(&rel_993_dir.join(".complete"), "9.9.3\n");
        hya_backend::install_layout::atomic_symlink_swap(
            &env.prefix.join("lib/hya/previous"),
            &rel_992,
        )
        .unwrap();
        hya_backend::install_layout::atomic_symlink_swap(
            &env.prefix.join("lib/hya/current"),
            &Path::new("releases").join(rel_993_id),
        )
        .unwrap();
        assert_eq!(installed_version(&env), "hya 9.9.3");

        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        let list = bundle_list(&env, &work);
        assert!(
            list.contains("test/sample") && list.contains("2.0.0") && !list.contains("1.0.0"),
            "rolling back standalone 9.9.3 -> 9.9.2 must not undo unrelated 9.9.1->9.9.2 bundle upgrade, got:\n{list}"
        );
    }

    // Case 5 (Round 3 Finding #2 — `readonly` forward upgrade): read-only `lib/hya` during
    // forward 9.9.3 upgrade must fail BEFORE committing the registry, leaving generation 2 and
    // prior `.last-registry-rollback.json` intact so rollback after `chmod 755` restores 9.9.1/1.0.0.
    {
        let (env, work) = setup_v2("r3-readonly-forward");
        let lib_dir = env.prefix.join("lib/hya");
        fs::set_permissions(&lib_dir, fs::Permissions::from_mode(0o555)).unwrap();
        let u3 = env
            .hya(Path::new(&hya_bin()))
            .args(["update", "--version", "9.9.3", "--bundles=all", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        fs::set_permissions(&lib_dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            !u3.status.success(),
            "forward upgrade must fail when lib/hya is read-only"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        assert!(bundle_list(&env, &work).contains("2.0.0"));

        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        let list = bundle_list(&env, &work);
        assert!(
            list.contains("test/sample") && list.contains("1.0.0") && !list.contains("2.0.0"),
            "rollback after read-only forward upgrade failure must restore 1.0.0, got:\n{list}"
        );
    }

    // Case 6 (Round 3 Finding #3 — `unreadable` rollback snapshot): `chmod 000` on
    // `.last-registry-rollback.json` must abort rollback before switching releases and preserve
    // the file; restoring read permission lets retry restore both 9.9.1 and 1.0.0.
    {
        let (env, work) = setup_v2("r3-unreadable-snapshot");
        let saved_rb = env.prefix.join("lib/hya/.last-registry-rollback.json");
        assert!(saved_rb.is_file());
        fs::set_permissions(&saved_rb, fs::Permissions::from_mode(0o000)).unwrap();
        let rb_fail = env
            .hya(Path::new(&hya_bin()))
            .args(["update", "--rollback", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !rb_fail.status.success(),
            "rollback must fail when .last-registry-rollback.json is unreadable"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        assert!(bundle_list(&env, &work).contains("2.0.0"));
        assert!(
            saved_rb.is_file(),
            "unreadable rollback snapshot must be preserved on error"
        );

        fs::set_permissions(&saved_rb, fs::Permissions::from_mode(0o600)).unwrap();
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        let list = bundle_list(&env, &work);
        assert!(
            list.contains("test/sample") && list.contains("1.0.0") && !list.contains("2.0.0"),
            "retry rollback after repairing snapshot permissions must restore 1.0.0, got:\n{list}"
        );
    }

    // Case 7 (Round 4 Finding #1 — cross-registry identity mismatch): running `update --rollback`
    // against a shared prefix with a different `XDG_DATA_HOME` whose unrelated registry happens to
    // sit at the same generation (2) MUST fail BEFORE modifying either registry or release links.
    {
        let (env, work) = setup_v2("r4-cross-registry");
        let other_data = env.root.join("other-data");
        let hya_other = || {
            let mut cmd = Command::new(hya_bin());
            cmd.current_dir(&work)
                .env("HYA_BUILTIN_BUNDLES", "bare")
                .env_remove("HYA_HOME")
                .env("XDG_CONFIG_HOME", env.root.join("config"))
                .env("XDG_DATA_HOME", &other_data)
                .env("XDG_STATE_HOME", env.root.join("state"))
                .env("XDG_CACHE_HOME", env.root.join("cache"));
            cmd
        };
        // Advance unrelated registry B to generation 2 with test/sample 3.0.0.
        succeeded(
            hya_other()
                .args(["bundle", "install"])
                .arg(work.join("2.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );
        succeeded(
            hya_other()
                .args(["bundle", "install"])
                .arg(work.join("3.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );

        let rb_wrong = env
            .hya(Path::new(&hya_bin()))
            .env("XDG_DATA_HOME", &other_data)
            .args(["update", "--rollback", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !rb_wrong.status.success(),
            "rollback must reject snapshot bound to a different bundle registry"
        );
        assert_eq!(
            installed_version(&env),
            "hya 9.9.2",
            "rejected cross-registry rollback must not switch active release"
        );
        let other_list_out = hya_other().args(["bundle", "list"]).output().unwrap();
        succeeded(other_list_out.clone());
        let other_list = String::from_utf8_lossy(&other_list_out.stdout);
        assert!(
            other_list.contains("test/sample")
                && other_list.contains("3.0.0")
                && !other_list.contains("1.0.0"),
            "unrelated registry must remain untouched on 3.0.0, got:\n{other_list}"
        );

        // Rolling back with the original XDG_DATA_HOME succeeds and restores 9.9.1 / 1.0.0.
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        let orig_list = bundle_list(&env, &work);
        assert!(
            orig_list.contains("test/sample")
                && orig_list.contains("1.0.0")
                && !orig_list.contains("2.0.0"),
            "original registry must roll back to 1.0.0, got:\n{orig_list}"
        );
        // Unrelated registry B is STILL untouched on 3.0.0.
        let other_list_after = hya_other().args(["bundle", "list"]).output().unwrap();
        succeeded(other_list_after.clone());
        assert!(String::from_utf8_lossy(&other_list_after.stdout).contains("3.0.0"));
    }

    // Case 8 (Round 5 Finding #1 — copied data dir divergence): copying the data directory while
    // idle preserves `registry_id` and `generation = 1`; if original upgrades 1.0.0 -> 2.0.0 (gen 2)
    // and the copy independently installs 3.0.0 (gen 2), rollback MUST reject the copy's divergent
    // `commit_id` BEFORE mutating either registry or release links.
    {
        let env = UpdateEnv::new();
        let work = env.root.join("r5-copied-dir");
        let sample_dir = work.join("sample");
        fs::create_dir_all(&sample_dir).unwrap();

        let hya_for_data = |data_dir: &Path| {
            let mut cmd = Command::new(hya_bin());
            cmd.current_dir(&work)
                .env("HYA_BUILTIN_BUNDLES", "bare")
                .env_remove("HYA_HOME")
                .env("XDG_CONFIG_HOME", env.root.join("config"))
                .env("XDG_DATA_HOME", data_dir)
                .env("XDG_STATE_HOME", env.root.join("state"))
                .env("XDG_CACHE_HOME", env.root.join("cache"));
            cmd
        };

        for v in [1u32, 2u32, 3u32] {
            write(
                &sample_dir.join("bundle.yaml"),
                format!(
                    "kind: Bundle\nschema_version: 2\nidentity: {{ id: test/sample, publisher: test, version: {v}.0.0 }}\n"
                ),
            );
            succeeded(
                hya_for_data(&env.root.join("data"))
                    .args(["bundle", "pack"])
                    .arg(&sample_dir)
                    .arg(work.join(format!("{v}.hyabundle")))
                    .output()
                    .unwrap(),
            );
        }
        succeeded(
            hya_for_data(&env.root.join("data"))
                .args(["bundle", "install"])
                .arg(work.join("1.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );

        // Copy the data dir BEFORE the 9.9.2 upgrade so both share the exact same `registry_id`
        // and `generation = 1`.
        fn copy_tree(src: &Path, dst: &Path) {
            fs::create_dir_all(dst).unwrap();
            for ent in fs::read_dir(src).unwrap() {
                let ent = ent.unwrap();
                let ty = ent.file_type().unwrap();
                let to = dst.join(ent.file_name());
                if ty.is_dir() {
                    copy_tree(&ent.path(), &to);
                } else {
                    fs::copy(ent.path(), &to).unwrap();
                }
            }
        }
        let copied_data = env.root.join("copied-data");
        copy_tree(&env.root.join("data"), &copied_data);

        let plan2 = work.join("plan2.json");
        write(
            &plan2,
            serde_json::to_string(&json!({
                "expected_generation": 1,
                "bundles_mode": "all",
                "entries": [{
                    "bundle_id": "test/sample",
                    "version": "2.0.0",
                    "archive_path": work.join("2.hyabundle"),
                    "native_abi_required": false
                }]
            }))
            .unwrap(),
        );
        for (version, plan_opt) in [("9.9.1", None), ("9.9.2", Some(plan2.as_path()))] {
            let name = format!("hya-{version}-{target}");
            let package = env.releases.join(&name);
            let preflight_arm = match plan_opt {
                Some(pf) => format!(
                    "update-preflight) if [ \"$2\" = --plan ]; then cp '{}' \"$3\"; else exec \"$HYA_TEST_REAL_HYA\" \"$@\"; fi ;;",
                    pf.display()
                ),
                None => "update-preflight) exec \"$HYA_TEST_REAL_HYA\" \"$@\";;".to_owned(),
            };
            executable(
                &package.join("bin/hya"),
                &format!(
                    "#!/bin/sh\ncase \"$1\" in\n{preflight_arm}\n--version) echo 'hya {version}';;\n*) exit 0;;\nesac\n"
                ),
            );
            executable(
                &package.join("lib/hya/bin/bun"),
                "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 1.4.2; fi\n",
            );
            let (opentui_pkg, opentui_lib) = opentui_target_pkg(target);
            let opentui_dir =
                package.join(format!("lib/hya/tui/node_modules/@opentui/{opentui_pkg}"));
            write(&opentui_dir.join(opentui_lib), "seeded-opentui");
            write(
                &opentui_dir.join("package.json"),
                format!("{{\"name\":\"@opentui/{opentui_pkg}\",\"version\":\"0.5.12\"}}\n"),
            );
            write(&package.join("lib/hya/bun-adapter/build"), version);
            write(
                &package.join("lib/hya/tui/frontend-version.ts"),
                format!("export const frontendVersion = \"{version}\"\n"),
            );
            write(&package.join("lib/hya/tui-web/build"), version);
            let dir = env.releases.join(format!("download/v{version}"));
            fs::create_dir_all(&dir).unwrap();
            let filename = format!("{name}.tar.gz");
            let archive = dir.join(&filename);
            succeeded(
                Command::new("tar")
                    .args(["-czf"])
                    .arg(&archive)
                    .arg(&name)
                    .current_dir(&env.releases)
                    .output()
                    .unwrap(),
            );
            write(
                &dir.join("SHA256SUMS"),
                format!(
                    "{}  {filename}\n",
                    digest_bytes(&fs::read(&archive).unwrap())
                ),
            );
        }

        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--version", "9.9.1", "--no-bundles", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--version", "9.9.2", "--bundles=all", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );

        // Diverge the copied data dir to generation 2 with 3.0.0.
        succeeded(
            hya_for_data(&copied_data)
                .args(["bundle", "install"])
                .arg(work.join("3.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );

        let rb_copy = env
            .hya(Path::new(&hya_bin()))
            .env("XDG_DATA_HOME", &copied_data)
            .args(["update", "--rollback", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !rb_copy.status.success(),
            "rollback must reject copied data dir with divergent commit_id at same generation"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        let copy_list = hya_for_data(&copied_data)
            .args(["bundle", "list"])
            .output()
            .unwrap();
        succeeded(copy_list.clone());
        let copy_txt = String::from_utf8_lossy(&copy_list.stdout);
        assert!(
            copy_txt.contains("3.0.0") && !copy_txt.contains("1.0.0"),
            "copied data dir must keep 3.0.0 untouched, got:\n{copy_txt}"
        );

        // Rolling back with the original data dir succeeds and restores 9.9.1 / 1.0.0.
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        assert!(bundle_list(&env, &work).contains("1.0.0"));
    }

    // Case 9 (Round 5 Finding #2 — binary-only upgrade with directory at rollback snapshot):
    // `--bundles=none` must still reject a directory at `.last-registry-rollback.json` BEFORE
    // publishing 9.9.2.
    {
        let (env, _work) = setup_v2("r5-binary-only-dir");
        let saved_rb = env.prefix.join("lib/hya/.last-registry-rollback.json");
        fs::remove_file(&saved_rb).unwrap();
        fs::create_dir(&saved_rb).unwrap();

        let u3 = env
            .hya(Path::new(&hya_bin()))
            .args(["update", "--version", "9.9.3", "--bundles=none", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !u3.status.success(),
            "binary-only upgrade must fail when .last-registry-rollback.json is a directory"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
    }

    // Case 10 (Round 5 Finding #3 — zero writes when opening pre-identity registry for reads):
    // a read-only pre-identity DB must allow `bundle list`, and `update --rollback` against an
    // unrelated writable pre-identity DB must fail WITHOUT creating `bundle_registry_identity`.
    {
        let (env, work) = setup_v2("r5-pre-identity-ro");
        let other_data = env.root.join("other-pre-id");
        let hya_other = |d: &Path| {
            let mut cmd = Command::new(hya_bin());
            cmd.current_dir(&work)
                .env("HYA_BUILTIN_BUNDLES", "bare")
                .env_remove("HYA_HOME")
                .env("XDG_CONFIG_HOME", env.root.join("config"))
                .env("XDG_DATA_HOME", d)
                .env("XDG_STATE_HOME", env.root.join("state"))
                .env("XDG_CACHE_HOME", env.root.join("cache"));
            cmd
        };
        succeeded(
            hya_other(&other_data)
                .args(["bundle", "install"])
                .arg(work.join("2.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );
        succeeded(
            hya_other(&other_data)
                .args(["bundle", "install"])
                .arg(work.join("3.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );

        let other_db = other_data.join("hya/bundles/registry.sqlite3");
        let rt = tokio::runtime::Runtime::new().unwrap();
        let has_identity_table = |db_path: &Path| -> bool {
            rt.block_on(async {
                let pool = sqlx::sqlite::SqlitePoolOptions::new()
                    .max_connections(1)
                    .connect(&format!("sqlite://{}?mode=ro", db_path.display()))
                    .await
                    .unwrap();
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'bundle_registry_identity')",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                pool.close().await;
                exists
            })
        };
        rt.block_on(async {
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect(&format!("sqlite://{}", other_db.display()))
                .await
                .unwrap();
            sqlx::query("DROP TABLE IF EXISTS bundle_registry_identity")
                .execute(&pool)
                .await
                .unwrap();
            pool.close().await;
        });
        assert!(!has_identity_table(&other_db));

        // Copy to a read-only registry file and verify `bundle list` succeeds with zero writes.
        let ro_data = env.root.join("ro-pre-id");
        let ro_db = ro_data.join("hya/bundles/registry.sqlite3");
        fs::create_dir_all(ro_db.parent().unwrap()).unwrap();
        fs::copy(&other_db, &ro_db).unwrap();
        fs::set_permissions(&ro_db, fs::Permissions::from_mode(0o444)).unwrap();
        let ro_list = hya_other(&ro_data)
            .args(["bundle", "list"])
            .output()
            .unwrap();
        fs::set_permissions(&ro_db, fs::Permissions::from_mode(0o644)).unwrap();
        succeeded(ro_list.clone());
        assert!(String::from_utf8_lossy(&ro_list.stdout).contains("3.0.0"));

        // Rollback against the writable pre-identity DB must reject WITHOUT creating the table.
        let rb_other = env
            .hya(Path::new(&hya_bin()))
            .env("XDG_DATA_HOME", &other_data)
            .args(["update", "--rollback", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(!rb_other.status.success());
        assert!(
            !has_identity_table(&other_db),
            "rejected rollback identity check must not mutate unrelated pre-identity DB schema"
        );
    }

    // Case 11 (Round 6 Finding #1 — compensation must NOT rebind prior snapshot to a divergent
    // copy): original and copied data dir share `registry_id` and generation 2 (different
    // `commit_id`). Running a failed 9.9.3 upgrade against the copy commits gen 3 and compensates
    // back to gen 4; `rebase_prior_rollback_after_compensation` must verify `previous_commit_id`
    // matches `prior_rb.commit_id` and leave the original 9.9.2 snapshot untouched.
    {
        let env = UpdateEnv::new();
        let work = env.root.join("r6-comp-rebind");
        let sample_dir = work.join("sample");
        fs::create_dir_all(&sample_dir).unwrap();

        let hya_for_data = |data_dir: &Path| {
            let mut cmd = Command::new(hya_bin());
            cmd.current_dir(&work)
                .env("HYA_BUILTIN_BUNDLES", "bare")
                .env_remove("HYA_HOME")
                .env("XDG_CONFIG_HOME", env.root.join("config"))
                .env("XDG_DATA_HOME", data_dir)
                .env("XDG_STATE_HOME", env.root.join("state"))
                .env("XDG_CACHE_HOME", env.root.join("cache"));
            cmd
        };

        for v in [1u32, 2u32, 3u32, 4u32] {
            write(
                &sample_dir.join("bundle.yaml"),
                format!(
                    "kind: Bundle\nschema_version: 2\nidentity: {{ id: test/sample, publisher: test, version: {v}.0.0 }}\n"
                ),
            );
            succeeded(
                hya_for_data(&env.root.join("data"))
                    .args(["bundle", "pack"])
                    .arg(&sample_dir)
                    .arg(work.join(format!("{v}.hyabundle")))
                    .output()
                    .unwrap(),
            );
        }
        succeeded(
            hya_for_data(&env.root.join("data"))
                .args(["bundle", "install"])
                .arg(work.join("1.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );

        fn copy_tree_r6(src: &Path, dst: &Path) {
            fs::create_dir_all(dst).unwrap();
            for ent in fs::read_dir(src).unwrap() {
                let ent = ent.unwrap();
                let ty = ent.file_type().unwrap();
                let to = dst.join(ent.file_name());
                if ty.is_dir() {
                    copy_tree_r6(&ent.path(), &to);
                } else {
                    fs::copy(ent.path(), &to).unwrap();
                }
            }
        }
        let other_data = env.root.join("other-data");
        copy_tree_r6(&env.root.join("data"), &other_data);

        let plan2 = work.join("plan2.json");
        write(
            &plan2,
            serde_json::to_string(&json!({
                "expected_generation": 1,
                "bundles_mode": "all",
                "entries": [{
                    "bundle_id": "test/sample",
                    "version": "2.0.0",
                    "archive_path": work.join("2.hyabundle"),
                    "native_abi_required": false
                }]
            }))
            .unwrap(),
        );
        let plan4 = work.join("plan4.json");
        write(
            &plan4,
            serde_json::to_string(&json!({
                "expected_generation": 2,
                "bundles_mode": "all",
                "entries": [{
                    "bundle_id": "test/sample",
                    "version": "4.0.0",
                    "archive_path": work.join("4.hyabundle"),
                    "native_abi_required": false
                }]
            }))
            .unwrap(),
        );

        for (version, plan_opt, chmod_bundles_on_commit) in [
            ("9.9.1", None, false),
            ("9.9.2", Some(plan2.as_path()), false),
            ("9.9.3", Some(plan4.as_path()), true),
        ] {
            let name = format!("hya-{version}-{target}");
            let package = env.releases.join(&name);
            let preflight_arm = match (plan_opt, chmod_bundles_on_commit) {
                (Some(pf), true) => format!(
                    "update-preflight) if [ \"$2\" = --plan ]; then cp '{}' \"$3\"; elif [ \"$2\" = --commit ]; then \"$HYA_TEST_REAL_HYA\" \"$@\" || exit 1; chmod 555 \"$HYA_TEST_FAIL_DIR\"; else exec \"$HYA_TEST_REAL_HYA\" \"$@\"; fi ;;",
                    pf.display()
                ),
                (Some(pf), false) => format!(
                    "update-preflight) if [ \"$2\" = --plan ]; then cp '{}' \"$3\"; else exec \"$HYA_TEST_REAL_HYA\" \"$@\"; fi ;;",
                    pf.display()
                ),
                (None, _) => "update-preflight) exec \"$HYA_TEST_REAL_HYA\" \"$@\";;".to_owned(),
            };
            executable(
                &package.join("bin/hya"),
                &format!(
                    "#!/bin/sh\ncase \"$1\" in\n{preflight_arm}\n--version) echo 'hya {version}';;\n*) exit 0;;\nesac\n"
                ),
            );
            executable(
                &package.join("lib/hya/bin/bun"),
                "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 1.4.2; fi\n",
            );
            let (opentui_pkg, opentui_lib) = opentui_target_pkg(target);
            let opentui_dir =
                package.join(format!("lib/hya/tui/node_modules/@opentui/{opentui_pkg}"));
            write(&opentui_dir.join(opentui_lib), "seeded-opentui");
            write(
                &opentui_dir.join("package.json"),
                format!("{{\"name\":\"@opentui/{opentui_pkg}\",\"version\":\"0.5.12\"}}\n"),
            );
            write(&package.join("lib/hya/bun-adapter/build"), version);
            write(
                &package.join("lib/hya/tui/frontend-version.ts"),
                format!("export const frontendVersion = \"{version}\"\n"),
            );
            write(&package.join("lib/hya/tui-web/build"), version);
            if version == "9.9.3" {
                write(
                    &package.join("bundles/hya-coding-extras.hyabundle"),
                    "9.9.3",
                );
            }
            let dir = env.releases.join(format!("download/v{version}"));
            fs::create_dir_all(&dir).unwrap();
            let filename = format!("{name}.tar.gz");
            let archive = dir.join(&filename);
            succeeded(
                Command::new("tar")
                    .args(["-czf"])
                    .arg(&archive)
                    .arg(&name)
                    .current_dir(&env.releases)
                    .output()
                    .unwrap(),
            );
            write(
                &dir.join("SHA256SUMS"),
                format!(
                    "{}  {filename}\n",
                    digest_bytes(&fs::read(&archive).unwrap())
                ),
            );
        }

        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--version", "9.9.1", "--no-bundles", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--version", "9.9.2", "--bundles=all", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        // Diverge `other_data` to generation 2 with 3.0.0.
        succeeded(
            hya_for_data(&other_data)
                .args(["bundle", "install"])
                .arg(work.join("3.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );

        let saved_rb = env.prefix.join("lib/hya/.last-registry-rollback.json");
        let saved_rb_before = fs::read(&saved_rb).unwrap();
        let bundles_dir = env.prefix.join("bundles");
        fs::create_dir_all(&bundles_dir).unwrap();

        let u3 = env
            .hya(Path::new(&hya_bin()))
            .env("XDG_DATA_HOME", &other_data)
            .env("HYA_TEST_FAIL_DIR", &bundles_dir)
            .args(["update", "--version", "9.9.3", "--bundles=all", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        fs::set_permissions(&bundles_dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            !u3.status.success(),
            "9.9.3 upgrade must fail when bundles dir becomes read-only"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        assert_eq!(
            fs::read(&saved_rb).unwrap(),
            saved_rb_before,
            "compensation on divergent copy must NOT rebind prior snapshot"
        );
        let rb_json: serde_json::Value =
            serde_json::from_slice(&fs::read(&saved_rb).unwrap()).unwrap();
        assert_eq!(
            rb_json["committed_generation"].as_u64(),
            Some(2),
            "prior snapshot must stay at generation 2, got: {rb_json}"
        );

        let cur_before_rb = fs::read_link(env.prefix.join("lib/hya/current")).unwrap();
        let prev_before_rb = fs::read_link(env.prefix.join("lib/hya/previous")).unwrap();
        let other_db = other_data.join("hya/bundles/registry.sqlite3");
        let other_db_before = fs::read(&other_db).unwrap();

        // Rollback against `other_data` (gen 4, divergent history at gen 2) MUST be rejected
        // BEFORE changing release links, SQLite, or `.last-registry-rollback.json`.
        let rb_other = env
            .hya(Path::new(&hya_bin()))
            .env("XDG_DATA_HOME", &other_data)
            .args(["update", "--rollback", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !rb_other.status.success(),
            "rollback must reject divergent copy whose history does not descend from snapshot commit"
        );
        // Verify BOTH `update --rollback` and `update-preflight --rollback` report the true live
        // head commit alongside `gen 4` and label the conflicting gen-2 history entry separately.
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (other_live_gen, other_head_commit, other_gen2_commit): (i64, String, String) =
            rt.block_on(async {
                let pool = sqlx::sqlite::SqlitePoolOptions::new()
                    .max_connections(1)
                    .connect(&format!("sqlite://{}?mode=ro", other_db.display()))
                    .await
                    .unwrap();
                let (live_gen, head_commit): (i64, String) = sqlx::query_as(
                    "SELECT generation, commit_id FROM bundle_registry_generation CROSS JOIN bundle_registry_identity",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                let gen2_commit: String = sqlx::query_scalar(
                    "SELECT commit_id FROM bundle_registry_commit_history WHERE generation = 2",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                pool.close().await;
                (live_gen, head_commit, gen2_commit)
            });
        let expected_head_frag =
            format!("active registry commit {other_head_commit} (gen {other_live_gen})");
        let expected_hist_frag = format!("history at gen 2: {other_gen2_commit}");
        let rb_other_stderr = String::from_utf8_lossy(&rb_other.stderr);
        assert!(
            rb_other_stderr.contains(&expected_head_frag)
                && rb_other_stderr.contains(&expected_hist_frag),
            "update --rollback divergence error must pair live head commit with live gen and label gen-2 history separately, got:\n{rb_other_stderr}"
        );
        let pf_rb_other = hya_for_data(&other_data)
            .args(["update-preflight", "--rollback"])
            .arg(&saved_rb)
            .output()
            .unwrap();
        assert!(!pf_rb_other.status.success());
        let pf_rb_stderr = String::from_utf8_lossy(&pf_rb_other.stderr);
        assert!(
            pf_rb_stderr.contains(&expected_head_frag)
                && pf_rb_stderr.contains(&expected_hist_frag),
            "update-preflight --rollback divergence error must pair live head commit with live gen and label gen-2 history separately, got:\n{pf_rb_stderr}"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");
        assert_eq!(
            fs::read_link(env.prefix.join("lib/hya/current")).unwrap(),
            cur_before_rb
        );
        assert_eq!(
            fs::read_link(env.prefix.join("lib/hya/previous")).unwrap(),
            prev_before_rb
        );
        assert_eq!(fs::read(&saved_rb).unwrap(), saved_rb_before);
        assert_eq!(fs::read(&other_db).unwrap(), other_db_before);
        let other_list = hya_for_data(&other_data)
            .args(["bundle", "list"])
            .output()
            .unwrap();
        succeeded(other_list.clone());
        let other_txt = String::from_utf8_lossy(&other_list.stdout);
        assert!(
            other_txt.contains("3.0.0") && !other_txt.contains("1.0.0"),
            "divergent copy must stay on 3.0.0, got:\n{other_txt}"
        );

        // Returning to the original data dir STILL rolls back cleanly to 9.9.1 and restores 1.0.0.
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        let orig_list = bundle_list(&env, &work);
        assert!(
            orig_list.contains("1.0.0") && !orig_list.contains("2.0.0"),
            "original registry must still roll back to 1.0.0, got:\n{orig_list}"
        );
        // Divergent copy remains completely untouched on 3.0.0.
        let other_list_after = hya_for_data(&other_data)
            .args(["bundle", "list"])
            .output()
            .unwrap();
        succeeded(other_list_after.clone());
        assert!(String::from_utf8_lossy(&other_list_after.stdout).contains("3.0.0"));
    }

    // Case 12 (Round 7 genuine same-registry intervening edit control): installing 3.0.0 on the
    // SAME registry after upgrading 9.9.1 -> 9.9.2 advances gen 2 -> gen 3 while preserving
    // `(2, C2)` in `bundle_registry_commit_history`, so rollback MUST succeed, switch binary to
    // 9.9.1, and preserve 3.0.0.
    {
        let (env, work) = setup_v2("r7-same-registry-advance");
        succeeded(
            Command::new(hya_bin())
                .current_dir(&work)
                .env("HYA_BUILTIN_BUNDLES", "bare")
                .env_remove("HYA_HOME")
                .env("XDG_CONFIG_HOME", env.root.join("config"))
                .env("XDG_DATA_HOME", env.root.join("data"))
                .env("XDG_STATE_HOME", env.root.join("state"))
                .env("XDG_CACHE_HOME", env.root.join("cache"))
                .args(["bundle", "install"])
                .arg(work.join("3.hyabundle"))
                .arg("-y")
                .output()
                .unwrap(),
        );
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
        let list = bundle_list(&env, &work);
        assert!(
            list.contains("test/sample") && list.contains("3.0.0") && !list.contains("1.0.0"),
            "genuine same-registry intervening edit must allow binary-only rollback preserving 3.0.0, got:\n{list}"
        );
    }

    // Case 12 (Round 6 Finding #2 — FIFO at `.last-registry-rollback.json`): both
    // `--bundles=none` upgrade and `--rollback` must reject a named pipe immediately without
    // hanging or publishing a new release.
    {
        let (env, _work) = setup_v2("r6-fifo-snapshot");
        let saved_rb = env.prefix.join("lib/hya/.last-registry-rollback.json");
        fs::remove_file(&saved_rb).unwrap();
        succeeded(Command::new("mkfifo").arg(&saved_rb).output().unwrap());

        let u3 = env
            .hya(Path::new(&hya_bin()))
            .args(["update", "--version", "9.9.3", "--bundles=none", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !u3.status.success(),
            "binary-only upgrade must reject a FIFO at .last-registry-rollback.json"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");

        let rb_fifo = env
            .hya(Path::new(&hya_bin()))
            .args(["update", "--rollback", "--prefix"])
            .arg(&env.prefix)
            .output()
            .unwrap();
        assert!(
            !rb_fifo.status.success(),
            "rollback must immediately reject a FIFO at .last-registry-rollback.json without blocking"
        );
        assert_eq!(installed_version(&env), "hya 9.9.2");

        fs::remove_file(&saved_rb).unwrap();
        succeeded(
            env.hya(Path::new(&hya_bin()))
                .args(["update", "--rollback", "--prefix"])
                .arg(&env.prefix)
                .output()
                .unwrap(),
        );
        assert_eq!(installed_version(&env), "hya 9.9.1");
    }
}
