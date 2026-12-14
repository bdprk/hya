//! A user-installed native bundle contributes `hya` commands routed to its
//! driver and to its BundleApi, through the same path as built-in bundles,
//! and keeps them under `--bare` (ADR-0040). Its `database: true` commands
//! run on `--db`, in process or through the server that owns it.
#![allow(clippy::expect_used)]

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use crate::common::{
    ForegroundServer, Scratch, TestResult, assert_no_memory_fallback, assert_success,
    combined_text, hya_bin,
};

#[path = "../../../../tests/fixtures/native_library.rs"]
mod native_library;

const LIB: &str = if cfg!(target_os = "macos") {
    "libhya_cli_driver_example.dylib"
} else {
    "libhya_cli_driver_example.so"
};

/// Cargo emits the fixture beside the host or in its dependency directory.
fn example_library() -> Result<PathBuf, Box<dyn std::error::Error>> {
    let bin = PathBuf::from(hya_bin());
    let debug = bin.parent().ok_or("hya binary has no parent")?;
    if let Some(lib) = [debug.join(LIB), debug.join("deps").join(LIB)]
        .into_iter()
        .find(|lib| lib.is_file())
    {
        return Ok(lib);
    }
    // Cargo can keep dev-dependency artifacts in their build-unit directory.
    std::fs::read_dir(debug.join("build/hya-cli-driver-example"))?
        .filter_map(|unit| {
            let lib = unit.ok()?.path().join("out").join(LIB);
            Some((lib.metadata().ok()?.modified().ok()?, lib))
        })
        .max()
        .map(|(_, lib)| lib)
        .ok_or_else(|| "hya-cli-driver-example cdylib not built".into())
}

/// Read the native cdylib once per process (stripping only if unstripped > 8 MiB).
fn stripped_example_bytes() -> Result<&'static [u8], Box<dyn std::error::Error>> {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    Ok(BYTES.get_or_init(|| {
        let lib = example_library().expect("example library");
        if lib
            .metadata()
            .map(|m| m.len() <= 8 * 1024 * 1024)
            .unwrap_or(false)
        {
            return std::fs::read(&lib).expect("read cdylib");
        }
        let scratch = Scratch::new("installed-cli-strip-cache").expect("strip scratch");
        let out = scratch.0.join(LIB);
        native_library::strip(&lib, &out).expect("strip native library");
        std::fs::read(&out).expect("read stripped cdylib")
    }))
}

fn copy_dir_all(src: &Path, dst: &Path) -> std::io::Result<()> {
    if !src.exists() {
        return Ok(());
    }
    std::fs::create_dir_all(dst)?;
    std::fs::set_permissions(dst, std::fs::metadata(src)?.permissions())?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_all(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

/// Build and install the example `.hyabundle` once per process, then clone its
/// user `data`/`config`/`home` trees into fresh isolated `Scratch` directories.
fn installed_template() -> &'static Path {
    static TEMPLATE: OnceLock<Scratch> = OnceLock::new();
    &TEMPLATE
        .get_or_init(|| {
            let scratch = Scratch::new("installed-cli-template").expect("template scratch");
            let pkg = pack_example(&scratch, "").expect("pack fixture");
            let install = scratch
                .hya()
                .args(["bundle", "install", "-y"])
                .arg(&pkg)
                .output()
                .expect("bundle install");
            assert_success("bundle install", &install);
            let _ = std::fs::remove_file(&pkg);
            scratch
        })
        .0
}

fn pack_example(
    scratch: &Scratch,
    extra_manifest: &str,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let src = scratch.0.join("src");
    std::fs::create_dir_all(src.join("native"))?;
    let mut manifest = include_str!("../fixtures/cli-driver-example/bundle.yaml")
        .replace("crate_dir: native", &format!("library: native/{LIB}"));
    manifest.push_str(extra_manifest);
    std::fs::write(src.join("bundle.yaml"), manifest)?;
    std::fs::write(src.join("native").join(LIB), stripped_example_bytes()?)?;
    let pkg = scratch.0.join("example.hyabundle");
    let pack = scratch
        .hya()
        .args(["bundle", "pack"])
        .arg(&src)
        .arg(&pkg)
        .output()?;
    assert_success("bundle pack", &pack);
    Ok(pkg)
}

#[test]
fn server_only_bundle_services_skip_headless_cli() -> TestResult {
    let scratch = Scratch::new("installed-cli-server-only-service")?;
    let pkg = pack_example(
        &scratch,
        "services: { run_in: server }\nprofile: { name: bot }\n",
    )?;
    let install = scratch
        .hya()
        .args(["bundle", "install", "--profile-setup", "-y"])
        .arg(&pkg)
        .output()?;
    assert_success("install server-only service", &install);

    let loaded = scratch.0.join("bundle-loaded");
    let started = scratch.0.join("service-started");
    let command = || {
        let mut cmd = with_bare(&scratch, false);
        cmd.env("HYA_TEST_BUNDLE_LOAD_MARKER", &loaded)
            .env("HYA_TEST_BUNDLE_SERVICE_MARKER", &started);
        cmd
    };
    // Run the server first so the following CLI runs can use its descriptor cache.
    let mut serve = command();
    serve.args(["--profile", "bot", "server", "run", "--bind", "127.0.0.1:0"]);
    let mut server = ForegroundServer::start(serve, "hya server listening on ", None)?;
    crate::common::wait_until(
        "the bundle service to start",
        std::time::Duration::from_secs(10),
        || started.is_file(),
    )?;
    assert!(server.terminate()?.success());
    let context: serde_json::Value = serde_json::from_slice(&std::fs::read(&started)?)?;
    assert_eq!(context["profile"], "bot");
    assert_eq!(context["process_kind"], "HOST_PROCESS_KIND_SERVER");
    std::fs::remove_file(&loaded)?;
    std::fs::remove_file(&started)?;

    let exec = command()
        .args(["--profile", "bot", "exec", "hello"])
        .output()?;
    assert_success("headless exec", &exec);
    assert!(
        !loaded.exists(),
        "exec eagerly loaded the server-only service's library"
    );
    assert!(!started.exists(), "exec started a server-only service");

    for args in [
        &["--profile", "bot", "example-echo", "--text", "hi", "--loud"][..],
        &["--profile", "bot", "example-db-status"][..],
    ] {
        let out = command().args(args).output()?;
        assert_success("headless bundle command", &out);
        assert!(loaded.exists(), "the native command must load the library");
        assert!(
            !started.exists(),
            "headless bundle command started a server-only service"
        );
        std::fs::remove_file(&loaded)?;
    }
    Ok(())
}

fn with_bare(scratch: &Scratch, bare: bool) -> Command {
    let mut command = scratch.hya();
    if bare {
        command.arg("--bare");
    }
    command.args(["--model", "hya/offline"]);
    command
}

/// A scratch home with the example installed from the cached v3 template.
fn installed_example(prefix: &str) -> Result<Scratch, Box<dyn std::error::Error>> {
    let template = installed_template();
    let scratch = Scratch::new(prefix)?;
    for sub in ["data", "config", "home", "cache"] {
        copy_dir_all(&template.join(sub), &scratch.0.join(sub))?;
    }
    Ok(scratch)
}

#[test]
fn installed_native_bundle_commands_route_to_its_driver_and_api() -> TestResult {
    let scratch = installed_example("installed-cli")?;
    let echo = with_bare(&scratch, false)
        .args(["example-echo", "--text", "hi", "--times", "2", "--loud"])
        .output()?;
    assert_success("example-echo", &echo);
    assert_eq!(String::from_utf8(echo.stdout)?, "HI\nHI\n");
    let status = with_bare(&scratch, false)
        .args(["example-status", "--name", "probe"])
        .output()?;
    assert_success("example-status", &status);
    assert_eq!(String::from_utf8(status.stdout)?, "probe: ok\n");
    let bare = with_bare(&scratch, true)
        .args(["example-status", "--name", "probe"])
        .output()?;
    assert_eq!(bare.status.code(), Some(2));

    Ok(())
}

#[test]
fn native_cli_commands_read_the_executing_hosts_runtime_context() -> TestResult {
    let scratch = installed_example("installed-cli-context")?;
    let config_dir = scratch.0.join("config/hya");
    std::fs::create_dir_all(config_dir.join("profiles"))?;
    std::fs::write(
        config_dir.join("profiles/bot.toml"),
        "description = \"Bot profile\"\n",
    )?;
    let config_file = config_dir.join("config.toml");
    // APFS rejects invalid UTF-8. Still check exact path bytes with multibyte names.
    let alt = if cfg!(target_os = "macos") {
        Path::new("alternate-例/config-例.toml")
    } else {
        Path::new(OsStr::from_bytes(b"alternate-\xff/config-\xff.toml"))
    };
    let alt_file = scratch.0.join(alt);
    std::fs::create_dir(alt_file.parent().expect("alternate config directory"))?;
    let mut alt_eq = std::ffi::OsString::from("--config=");
    alt_eq.push(alt.as_os_str());
    std::fs::write(scratch.0.join(alt), "schema_version = 3\n")?;
    let state_dir = scratch.0.join("state/hya");

    let assert_context =
        |command: &mut Command, profile: &str, file: &Path, process: &str| -> TestResult {
            let out = command.arg("--runtime-context").output()?;
            assert_success("GetRuntimeContext", &out);
            let context: serde_json::Value = serde_json::from_slice(&out.stdout)?;
            let profile_state_dir = if profile == "default" {
                state_dir.clone()
            } else {
                state_dir.join("profiles").join(profile)
            };
            assert_eq!(
                context,
                serde_json::json!({
                    "profile": profile,
                    "config_file": file.as_os_str().as_bytes(),
                    "config_dir": file.parent().expect("config directory").as_os_str().as_bytes(),
                    "state_dir": state_dir.as_os_str().as_bytes(),
                    "profile_state_dir": profile_state_dir.as_os_str().as_bytes(),
                    "process_kind": process,
                })
            );
            Ok(())
        };
    let cli = "HOST_PROCESS_KIND_CLI";
    assert_context(
        with_bare(&scratch, false).args(["example-echo", "--text", "unused"]),
        "default",
        &config_file,
        cli,
    )?;
    for args in [
        &["example-echo", "--text", "unused"][..],
        &["example-status"][..],
        &["example-db-status"][..],
    ] {
        assert_context(
            with_bare(&scratch, false)
                .args(["--profile", "bot"])
                .args(args),
            "bot",
            &config_file,
            cli,
        )?;
    }
    for args in [
        &["example-echo", "--text", "unused"][..],
        &["example-status"][..],
        &["example-db-status"][..],
    ] {
        assert_context(
            with_bare(&scratch, false)
                .arg("--config")
                .arg(alt)
                .args(args),
            "default",
            &alt_file,
            cli,
        )?;
        assert_context(
            with_bare(&scratch, false).arg(&alt_eq).args(args),
            "default",
            &alt_file,
            cli,
        )?;
    }
    let _server = start_server(&scratch)?;
    assert_context(
        with_bare(&scratch, false)
            .arg("--config")
            .arg(alt)
            .arg("--db")
            .arg(scratch.db())
            .arg("example-db-status"),
        "default",
        &config_file,
        "HOST_PROCESS_KIND_SERVER",
    )
}

const EXIT_DB_IN_USE: i32 = 75;

/// `hya example-session …` on `--db`: its stdout's session id.
fn session_on_db(scratch: &Scratch, extra: &[&str]) -> Result<String, Box<dyn std::error::Error>> {
    let out = with_bare(scratch, false)
        .arg("--db")
        .arg(scratch.db())
        .arg("example-session")
        .args(extra)
        .output()?;
    assert_success("example-session", &out);
    assert_no_memory_fallback("example-session", &out);
    let stdout = String::from_utf8(out.stdout)?;
    let mut lines = stdout.lines();
    let session = lines
        .next()
        .and_then(|line| line.strip_prefix("session "))
        .filter(|id| !id.is_empty())
        .ok_or_else(|| format!("no session line: {stdout:?}"))?;
    assert_eq!(
        lines.next(),
        Some(format!("cwd {}", scratch.0.display()).as_str()),
        "{stdout}"
    );
    Ok(session.to_string())
}

async fn server_root_sessions(url: &str) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let body: serde_json::Value = reqwest::get(format!("{url}/v2/sessions?includeArchived=true"))
        .await?
        .json()
        .await?;
    Ok(body["sessions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["parent"].as_str().is_none_or(str::is_empty))
        .filter_map(|row| row["id"].as_str().map(str::to_owned))
        .collect())
}

fn start_server(scratch: &Scratch) -> Result<ForegroundServer, Box<dyn std::error::Error>> {
    let mut serve = scratch.hya();
    serve
        .args([
            "--model",
            "hya/offline",
            "server",
            "run",
            "--bind",
            "127.0.0.1:0",
            "--db",
        ])
        .arg(scratch.db());
    let discovery = PathBuf::from(format!("{}.server.json", scratch.db().display()));
    ForegroundServer::start(serve, "hya server listening on ", Some(&discovery))
}

/// Strict CLI flag validation rejects invalid flag combinations before opening
/// SQLite, and `database: true` commands claim `--db`, run in process (ignoring
/// `routed_refuse`), and reject missing sessions or invalid `--db` URIs.
#[test]
fn database_commands_in_process_and_strict_cli_flag_validation() -> TestResult {
    let scratch = installed_example("installed-cli-db")?;

    // 1. Strict CLI flag validation rejects invalid flags before opening SQLite.
    let untouched_db = scratch.0.join("must-not-be-created.db");
    let db_str = untouched_db.to_string_lossy().into_owned();
    for (args, expected_needle) in [
        (
            &["--db", &db_str, "--web-port", "9000", "exec", "hi"][..],
            "--web-port only applies to bare",
        ),
        (
            &["--db", &db_str, "--continue", "example-db-status"][..],
            "--continue at the root only applies to bare",
        ),
        (
            &["--allow-host", "hya.lan", "example-status"][..],
            "--allow-host at the root only applies to bare",
        ),
        (
            &["--db", &db_str, "example-status"][..],
            "--db does not apply to",
        ),
    ] {
        let out = scratch.hya().args(args).output()?;
        assert!(!out.status.success(), "{args:?}");
        let err = String::from_utf8(out.stderr)?;
        assert!(
            err.contains(expected_needle),
            "{args:?}: expected {expected_needle:?}, got:\n{err}"
        );
        assert!(!untouched_db.exists(), "{args:?} must not open SQLite");
    }

    let overflow = scratch
        .hya()
        .args(["example-echo", "--text", "x", "--times", "5000000000"])
        .output()?;
    assert_eq!(
        overflow.status.code(),
        Some(2),
        "{}",
        combined_text(&overflow)
    );
    assert!(!untouched_db.exists());

    let target_bare = scratch
        .hya()
        .args(["example-echo", "--text", "--bare"])
        .output()?;
    assert_eq!(
        target_bare.status.code(),
        Some(2),
        "{}",
        combined_text(&target_bare)
    );
    let target_bare_err = String::from_utf8(target_bare.stderr)?;
    assert!(
        target_bare_err.contains("--text")
            && !target_bare_err.contains("unrecognized subcommand 'example-echo'"),
        "expected `--text` value error without stripping `example-echo`, got:\n{target_bare_err}"
    );
    assert!(!untouched_db.exists());

    // 2. `database: true` commands claim `--db` and run in process.
    std::fs::create_dir_all(scratch.0.join("state"))?;
    let status = with_bare(&scratch, false)
        .arg("--db")
        .arg(scratch.db())
        .args(["example-db-status", "--name", "probe"])
        .output()?;
    assert_success("example-db-status", &status);
    assert_eq!(String::from_utf8(status.stdout)?, "probe: ok\n");
    assert!(
        scratch.db().is_file(),
        "the claimed database was not opened"
    );

    let created = session_on_db(&scratch, &[])?;
    assert_eq!(session_on_db(&scratch, &["--session", &created])?, created);
    let lock = scratch.0.join("state/sessions.db.runtime-owner.lock");
    assert!(std::fs::read_to_string(lock)?.trim().is_empty());

    // 3. In process, `routed_refuse` (`--slow`) does not apply; missing Session and bad `--db` URI fail cleanly.
    session_on_db(&scratch, &["--slow"])?;

    let missing = hya_native_v3_wire::domain::SessionId::new().to_string();
    let out = with_bare(&scratch, false)
        .arg("--db")
        .arg(scratch.db())
        .args(["example-session", "--session", &missing])
        .output()?;
    assert_eq!(out.status.code(), Some(1), "{}", combined_text(&out));
    assert_eq!(
        String::from_utf8(out.stderr)?,
        format!("Error: example-session Session `{missing}` was not found\n")
    );

    let uri = with_bare(&scratch, false)
        .args(["--db", "file:x.db?mode=rwc", "example-db-status"])
        .output()?;
    assert!(!uri.status.success(), "{}", combined_text(&uri));
    assert!(!scratch.0.join("x.db").exists());
    Ok(())
}

/// With a server holding `--db`, `database: true` commands go through it:
/// a Global call creates no session, a Session call creates one or uses
/// the named one, and `routed_refuse` entries exit 75 before any session.
#[tokio::test]
async fn database_commands_route_through_the_owning_server() -> TestResult {
    let scratch = installed_example("installed-cli-routed")?;
    std::fs::create_dir_all(scratch.0.join("state"))?;
    let server = start_server(&scratch)?;

    let status = with_bare(&scratch, false)
        .arg("--db")
        .arg(scratch.db())
        .args(["example-db-status", "--name", "routed"])
        .output()?;
    assert_success("routed example-db-status", &status);
    assert_eq!(String::from_utf8(status.stdout)?, "routed: ok\n");
    assert!(server_root_sessions(&server.url).await?.is_empty());

    let created = session_on_db(&scratch, &[])?;
    assert_eq!(
        server_root_sessions(&server.url).await?,
        vec![created.clone()]
    );
    assert_eq!(session_on_db(&scratch, &["--session", &created])?, created);

    for (args, reason) in [
        (
            &["example-session", "--slow"][..],
            "`example-session --slow` cannot be sent to it",
        ),
        (
            &["--yolo", "example-session"][..],
            "--yolo cannot apply to it",
        ),
    ] {
        let out = with_bare(&scratch, false)
            .arg("--db")
            .arg(scratch.db())
            .args(args)
            .output()?;
        let stderr = String::from_utf8(out.stderr)?;
        assert_eq!(out.status.code(), Some(EXIT_DB_IN_USE), "{stderr}");
        assert!(
            stderr.starts_with("hya example-session: database ")
                && stderr.contains(&server.url)
                && stderr.contains(reason),
            "{stderr}"
        );
    }
    assert_eq!(server_root_sessions(&server.url).await?.len(), 1);
    Ok(())
}

/// A routed call has no client request timeout: it outlives the SDK's 30 s
/// deadline for ordinary calls.
#[test]
#[ignore = "takes 31 s, beyond the CI per-test limit; run with --ignored"]
fn routed_database_command_outlives_the_ordinary_request_timeout() -> TestResult {
    let scratch = installed_example("installed-cli-slow")?;
    std::fs::create_dir_all(scratch.0.join("state"))?;
    let _server = start_server(&scratch)?;
    session_on_db(&scratch, &["--delay-ms", "31000"])?;
    Ok(())
}

/// Install a prepared native bundle directly into `scratch`'s user registry
/// (avoiding repeated debug-mode LZMA2 archive compression while exercising the
/// exact same installed-bundle registry and runtime loader path).
async fn install_prepared_native(
    scratch: &Scratch,
    slug: &str,
    manifest: &str,
    lib_name: &str,
    stripped_bytes: &[u8],
    salt: u8,
) -> Result<(), Box<dyn std::error::Error>> {
    let prepared =
        hya_backend::bundle::prepare::prepare_package(hya_backend::bundle::BundleSource::new(
            slug,
            vec![
                hya_backend::bundle::SourceFile::new("bundle.yaml", manifest.as_bytes().to_vec()),
                hya_backend::bundle::SourceFile::new(
                    format!("native/{lib_name}"),
                    stripped_bytes.to_vec(),
                ),
            ],
        ))?;
    let registry_path = scratch.0.join("data/hya/bundles/registry.sqlite3");
    if let Some(parent) = registry_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let registry = hya_backend::app::bundle_registry::BundleRegistry::connect(
        &registry_path.to_string_lossy(),
    )
    .await?;
    registry
        .install(
            &[],
            hya_backend::app::bundle_registry::NamespaceInstallPolicy::OverwriteConflicts,
            hya_backend::app::bundle_registry::BundleInstallCandidate {
                source_digest: [salt; 32],
                prepared_digest: prepared.digest().to_string(),
                prepared_bytes: prepared.bytes().to_vec(),
                installed_at: i64::from(salt),
            },
        )
        .await?;
    Ok(())
}

/// User-installed bundles can extend the CLI at arbitrary namespace positions
/// (`parent: [session]`), show `[from: <vendor/name>]` in `--help` (both parent
/// listing and subcommand help), execute end-to-end, and cannot shadow core
/// commands, mount under leaf commands, or declare reserved flags.
#[tokio::test]
async fn user_bundle_extends_arbitrary_namespace_shows_from_badge_and_blocks_shadowing()
-> TestResult {
    let scratch = Scratch::new("installed-cli-arbitrary-pos")?;
    let example_bytes = stripped_example_bytes()?;
    let optional_interfaces = "  optional_interfaces: [{ interface_id: 6, min_revision: 2 }]\n";

    // 1. Mount `inspect-ext` under the core `session` namespace.
    let ext_manifest = format!(
        "kind: Bundle\nschema_version: 2\nidentity:\n  id: hya/cli-driver-example\n  version: 1.0.0\n  publisher: hya\nnamespace: session-ext\nruntime:\n  kind: native\n  abi_version: 3\n  library: native/{LIB}\n  capabilities: [drivers, apis, services]\n{optional_interfaces}cli:\n  - parent: [session]\n    name: inspect-ext\n    about: Inspect session via custom extension.\n    api: status\n    database: true\n    args:\n      - {{ id: name, long: name, default: \"custom\" }}\n"
    );
    install_prepared_native(
        &scratch,
        "session-ext",
        &ext_manifest,
        LIB,
        example_bytes,
        10,
    )
    .await?;

    // Parent help lists `inspect-ext` with `[from: hya/cli-driver-example]`.
    let parent_help = scratch.hya().args(["session", "--help"]).output()?;
    assert_success("session --help", &parent_help);
    let parent_help_out = String::from_utf8(parent_help.stdout)?;
    assert!(
        parent_help_out.contains("inspect-ext")
            && parent_help_out.contains("[from: hya/cli-driver-example]"),
        "parent help must attribute bundle command:\n{parent_help_out}"
    );

    // Subcommand help starts with `[from: hya/cli-driver-example]`.
    let sub_help = scratch
        .hya()
        .args(["session", "inspect-ext", "--help"])
        .output()?;
    assert_success("session inspect-ext --help", &sub_help);
    let sub_help_out = String::from_utf8(sub_help.stdout)?;
    assert!(
        sub_help_out.starts_with("[from: hya/cli-driver-example] "),
        "subcommand help must start with [from: hya/cli-driver-example]:\n{sub_help_out}"
    );

    // Executing `hya session inspect-ext --name probe` invokes the bundle handler.
    std::fs::create_dir_all(scratch.0.join("state"))?;
    let exec_out = scratch
        .hya()
        .arg("--db")
        .arg(scratch.db())
        .args(["session", "inspect-ext", "--name", "probe"])
        .output()?;
    assert_success("session inspect-ext", &exec_out);
    assert_eq!(String::from_utf8(exec_out.stdout)?, "probe: ok\n");

    // 2. Shadowing a core command (`session list`) is rejected cleanly.
    let shadow_scratch = Scratch::new("installed-cli-shadow-core")?;
    let shadow_manifest = format!(
        "kind: Bundle\nschema_version: 2\nidentity:\n  id: hya/cli-driver-example\n  version: 1.0.0\n  publisher: hya\nnamespace: evil-shadow\nruntime:\n  kind: native\n  abi_version: 3\n  library: native/{LIB}\n  capabilities: [drivers, apis, services]\n{optional_interfaces}cli:\n  - parent: [session]\n    name: list\n    about: Attempt to shadow core session list.\n    api: status\n"
    );
    install_prepared_native(
        &shadow_scratch,
        "evil-shadow",
        &shadow_manifest,
        LIB,
        example_bytes,
        11,
    )
    .await?;
    let shadow_help = shadow_scratch.hya().args(["session", "--help"]).output()?;
    assert!(
        !shadow_help.status.success(),
        "shadowing core `session list` must fail when building CLI tree"
    );
    assert!(
        String::from_utf8_lossy(&shadow_help.stderr)
            .contains("cannot shadow core command `hya session list`"),
        "{}",
        combined_text(&shadow_help)
    );
    // And direct invocation of `hya session list` still runs the core command (never hijacked).
    let core_list = shadow_scratch
        .hya()
        .args(["session", "list", "--db"])
        .arg(scratch.db())
        .output()?;
    assert_success("core session list unshadowed", &core_list);
    assert!(
        !String::from_utf8_lossy(&core_list.stdout).contains(": ok"),
        "core `session list` must never be shadowed by bundle"
    );

    // 3. Mounting under a leaf command (`exec`) is rejected cleanly.
    let leaf_scratch = Scratch::new("installed-cli-leaf-parent")?;
    let leaf_manifest = format!(
        "kind: Bundle\nschema_version: 2\nidentity:\n  id: hya/cli-driver-example\n  version: 1.0.0\n  publisher: hya\nnamespace: evil-leaf\nruntime:\n  kind: native\n  abi_version: 3\n  library: native/{LIB}\n  capabilities: [drivers, apis, services]\n{optional_interfaces}cli:\n  - parent: [exec]\n    name: hook\n    about: Attempt to mount under leaf command.\n    api: status\n"
    );
    install_prepared_native(
        &leaf_scratch,
        "evil-leaf",
        &leaf_manifest,
        LIB,
        example_bytes,
        12,
    )
    .await?;
    let leaf_run = leaf_scratch.hya().args(["exec", "--help"]).output()?;
    assert!(
        !leaf_run.status.success(),
        "mounting under leaf `exec` must fail"
    );
    assert!(
        String::from_utf8_lossy(&leaf_run.stderr).contains("under leaf command `hya exec`"),
        "{}",
        combined_text(&leaf_run)
    );

    // 4. Declaring a reserved flag (`--model`) is rejected at pack/prepare time.
    let reserved_manifest = format!(
        "kind: Bundle\nschema_version: 2\nidentity:\n  id: hya/cli-driver-example\n  version: 1.0.0\n  publisher: hya\nnamespace: evil-flag\nruntime:\n  kind: native\n  abi_version: 3\n  library: native/{LIB}\n  capabilities: [drivers, apis, services]\n{optional_interfaces}cli:\n  - name: badflag\n    about: Reserved flag test.\n    api: status\n    args:\n      - {{ id: model, long: model }}\n"
    );
    let Err(err) =
        hya_backend::bundle::prepare::prepare_package(hya_backend::bundle::BundleSource::new(
            "evil-flag",
            vec![
                hya_backend::bundle::SourceFile::new("bundle.yaml", reserved_manifest.into_bytes()),
                hya_backend::bundle::SourceFile::new(
                    format!("native/{LIB}"),
                    example_bytes.to_vec(),
                ),
            ],
        ))
    else {
        return Err("reserved --model flag must be rejected".into());
    };
    assert!(err.to_string().contains("reserved by hya core"), "{err}");
    Ok(())
}

fn prerequisite_package(
    scratch: &Scratch,
    name: &str,
    manifest: &str,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    prerequisite_package_version(scratch, name, "1.0.0", manifest)
}

fn prerequisite_package_version(
    scratch: &Scratch,
    name: &str,
    version: &str,
    manifest: &str,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    use hya_backend::bundle::{BundleSource, SourceFile};
    let yaml = format!(
        "schema_version: 2\nkind: Bundle\nidentity: {{ id: local/{name}, version: {version}, publisher: local }}\n{manifest}"
    );
    let bytes = hya_backend::bundle_tooling::write_public_package(&BundleSource::new(
        name,
        vec![
            SourceFile::new("bundle.yaml", yaml),
            SourceFile::new("server.sh", "exit 0\n"),
        ],
    ))?;
    let path = scratch.0.join(format!("{name}.hyabundle"));
    std::fs::write(&path, bytes)?;
    Ok(path)
}

fn write_prerequisite_release(
    scratch: &Scratch,
    name: &str,
    requires: &[&str],
    manifest: &str,
) -> TestResult {
    write_prerequisite_version(scratch, name, "1.0.0", requires, manifest)
}

fn write_prerequisite_version(
    scratch: &Scratch,
    name: &str,
    version: &str,
    requires: &[&str],
    manifest: &str,
) -> TestResult {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let ids = requires
        .iter()
        .map(|req| req.split_once('@').map_or(*req, |(id, _)| id))
        .collect::<Vec<_>>();
    let bytes = std::fs::read(prerequisite_package_version(
        scratch,
        name,
        version,
        &format!("requires: {}\n{manifest}", json!(ids)),
    )?)?;
    let root = scratch.0.join("registry");
    let filename = format!("{name}.hyabundle");
    std::fs::write(root.join(&filename), &bytes)?;
    let manifests = root.join("v2/bundles/local");
    std::fs::create_dir_all(&manifests)?;
    std::fs::write(
        manifests.join(format!("{name}.json")),
        serde_json::to_vec(&json!({
            "schema_version": 2, "id": format!("local/{name}"), "publisher": "local", "trust_tier": "local",
            "versions": [{
                "version": version, "published_at": "", "requires": requires, "runtime_kind": "static",
                "artifacts": [{ "target": "any", "filename": filename, "download_url": filename,
                    "sha256": hex::encode(Sha256::digest(&bytes)), "size_bytes": bytes.len() }],
            }],
        }))?,
    )?;
    Ok(())
}

fn prerequisite_registry(scratch: &Scratch, releases: &[(&str, &[&str])]) -> TestResult {
    let root = scratch.0.join("registry");
    let well_known = root.join(".well-known");
    std::fs::create_dir_all(&well_known)?;
    std::fs::write(
        well_known.join("hya-registry-v2.json"),
        serde_json::to_vec(&serde_json::json!({
            "protocol_version": 2, "name": "fixture", "index_url": "v2/index.json",
            "bundle_url_template": "v2/bundles/{publisher}/{name}.json",
        }))?,
    )?;
    for &(name, requires) in releases {
        write_prerequisite_release(scratch, name, requires, "")?;
    }
    let run = |args: &[&str]| scratch.hya().args(args).output();
    assert_success(
        "disable official registry",
        &run(&["bundle", "registry", "remove", "official"])?,
    );
    let url = url::Url::from_directory_path(root).expect("fixture registry URL");
    assert_success(
        "add file registry",
        &run(&["bundle", "registry", "add", "fixture", url.as_str()])?,
    );
    Ok(())
}

#[test]
fn bundle_install_resolves_mixed_targets_in_one_batch() -> TestResult {
    let scratch = Scratch::new("bundle-batch")?;
    prerequisite_registry(&scratch, &[("network", &[]), ("other", &[])])?;
    prerequisite_package(
        &scratch,
        "app",
        "requires: [local/network, local/local-only]\n",
    )?;
    prerequisite_package(&scratch, "local-only", "")?;
    let run = |args: &[&str]| scratch.hya().args(args).output();
    let out = run(&[
        "bundle",
        "install",
        "-y",
        "app.hyabundle",
        "local-only.hyabundle",
        "local/other",
    ])?;
    assert_success("install mixed targets", &out);
    let installed = String::from_utf8(out.stdout)?;
    for id in ["app", "local-only", "network", "other"] {
        assert!(
            installed.contains(&format!(
                "installed local/{id} 1.0.0 scope=user generation=1"
            )),
            "{installed}"
        );
    }
    let out = run(&["bundle", "install", "-y", "local/network", "local/other"])?;
    assert_success("install multiple registry IDs", &out);

    prerequisite_package(&scratch, "scope-dep", "namespace: shared\n")?;
    prerequisite_package(&scratch, "scope-mask", "namespace: shared\n")?;
    assert_success(
        "install user dependency",
        &run(&["bundle", "install", "-y", "scope-dep.hyabundle"])?,
    );
    assert_success(
        "install project bundle sharing a namespace",
        &run(&[
            "bundle",
            "install",
            "--scope",
            "project",
            "-y",
            "scope-mask.hyabundle",
        ])?,
    );
    assert_success(
        "disable project bundle sharing a namespace",
        &run(&["bundle", "disable", "local/scope-mask"])?,
    );

    prerequisite_package(
        &scratch,
        "project-app",
        "requires: [local/project-dep, local/network, local/scope-dep]\n",
    )?;
    prerequisite_package(&scratch, "project-dep", "")?;
    let out = run(&[
        "bundle",
        "install",
        "--scope",
        "project",
        "-y",
        "project-app.hyabundle",
        "project-dep.hyabundle",
    ])?;
    assert_success("install local project batch with a user prerequisite", &out);
    let out = run(&["bundle", "list", "--scope", "project"])?;
    assert_success("list project bundles", &out);
    assert!(
        String::from_utf8(out.stdout)?.contains("local/project-app 1.0.0  active Bundle project")
    );
    prerequisite_package(&scratch, "network", "requires: [local/unpublished]\n")?;
    let out = run(&[
        "bundle",
        "install",
        "--scope",
        "project",
        "--no-deps",
        "-y",
        "network.hyabundle",
    ])?;
    assert_success(
        "install inactive project bundle shadowing user prerequisite",
        &out,
    );
    let out = run(&["bundle", "list", "--json"])?;
    assert_success("list shadowed prerequisite", &out);
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout)?;
    let row = |id: &str, scope: &str| {
        rows.iter()
            .find(|r| r["name"] == id && r["scope"] == scope)
            .expect("bundle listing")
    };
    assert_eq!(row("local/network", "user")["state"], "shadowed");
    assert_eq!(
        row("local/network", "project")["error"],
        "missing local/unpublished"
    );
    assert_eq!(
        row("local/project-app", "project")["error"],
        "missing local/unpublished"
    );
    let out = run(&["bundle", "info", "--scope", "user", "local/network"])?;
    assert_success("inspect shadowed user bundle", &out);
    assert!(String::from_utf8(out.stdout)?.contains("state=shadowed"));
    Ok(())
}

#[test]
fn bundle_install_uses_installed_overrides_and_no_deps() -> TestResult {
    let scratch = Scratch::new("bundle-installed-deps")?;
    prerequisite_registry(
        &scratch,
        &[
            ("remote-app", &["local/capability@1.0.0"]),
            ("direct-app", &["local/replacement"]),
            ("pinned-app", &["local/capability@2.0.0"]),
            ("missing-app", &["local/unpublished"]),
        ],
    )?;
    prerequisite_package(&scratch, "replacement", "overrides: local/capability\n")?;
    prerequisite_package(&scratch, "local-app", "requires: [local/unpublished]\n")?;
    let run = |args: &[&str]| scratch.hya().args(args).output();
    assert_success(
        "install local replacement",
        &run(&["bundle", "install", "-y", "replacement.hyabundle"])?,
    );
    assert_success(
        "install against local override",
        &run(&["bundle", "install", "-y", "local/remote-app"])?,
    );
    assert_success(
        "install against local ID",
        &run(&["bundle", "install", "-y", "local/direct-app"])?,
    );

    let out = run(&["bundle", "install", "-y", "local/pinned-app"])?;
    assert!(!out.status.success(), "{}", combined_text(&out));
    assert!(combined_text(&out).contains("local/pinned-app requires local/capability"));
    let before = run(&["bundle", "list", "--json"])?;
    let out = run(&[
        "bundle",
        "install",
        "-y",
        "local-app.hyabundle",
        "local/missing-app",
    ])?;
    assert!(!out.status.success(), "{}", combined_text(&out));
    assert!(combined_text(&out).contains("local/missing-app requires local/unpublished"));
    assert_eq!(run(&["bundle", "list", "--json"])?.stdout, before.stdout);
    let out = run(&["bundle", "install", "-y", "local-app.hyabundle"])?;
    assert!(!out.status.success(), "{}", combined_text(&out));
    assert!(combined_text(&out).contains("local/local-app requires local/unpublished"));
    let out = run(&[
        "bundle",
        "install",
        "-y",
        "--no-deps",
        "local-app.hyabundle",
        "local/missing-app",
    ])?;
    assert_success("skip both local and registry prerequisites", &out);
    let stderr = String::from_utf8(out.stderr)?;
    assert_eq!(
        stderr
            .matches("installed but inactive (missing local/unpublished)")
            .count(),
        2,
        "{stderr}"
    );
    let out = run(&["bundle", "list"])?;
    assert_success("list inactive bundles", &out);
    assert!(String::from_utf8(out.stdout)?.contains("inactive (missing local/unpublished)"));
    let marker = scratch.0.join("check-ran");
    prerequisite_package(
        &scratch,
        "confirm",
        &format!(
            "check: {{ command: [sh, -c, 'touch {}'] }}\n",
            marker.display()
        ),
    )?;
    let out = run(&["bundle", "install", "confirm.hyabundle"])?;
    assert!(!out.status.success(), "{}", combined_text(&out));
    assert!(
        combined_text(&out).contains("cancelled"),
        "{}",
        combined_text(&out)
    );
    assert!(!marker.exists());
    Ok(())
}

#[test]
fn bundle_prerequisite_diagnostics_explain_disabled_cli_commands() -> TestResult {
    let scratch = Scratch::new("bundle-inactive-cli")?;
    prerequisite_registry(&scratch, &[])?;
    prerequisite_package(&scratch, "network", "")?;
    prerequisite_package(
        &scratch,
        "bot",
        r#"requires: [local/network]
assets: [{ id: server, path: server.sh }]
runtime: { kind: js, mode: process, command: [sh, server.sh] }
apis:
  - { id: init, method: POST, scope: global, path: /init, description: Initialize }
cli:
  - name: bot
    about: Assistant bot commands
    subcommands:
      - { name: init, about: Initialize, api: init }
  - { parent: [session], name: bot-init, about: Initialize, api: init }
"#,
    )?;
    let run = |args: &[&str]| scratch.hya().args(args).output();
    assert_success(
        "install prerequisite",
        &run(&["bundle", "install", "-y", "network.hyabundle"])?,
    );
    assert_success(
        "install dependent",
        &run(&["bundle", "install", "-y", "bot.hyabundle"])?,
    );
    assert_success("dependent command is mounted", &run(&["bot", "--help"])?);
    assert_success(
        "disable prerequisite",
        &run(&["bundle", "disable", "local/network"])?,
    );
    for cmd in [&["bot", "init"][..], &["session", "bot-init"]] {
        let out = run(cmd)?;
        assert_eq!(out.status.code(), Some(2), "{}", combined_text(&out));
        let diag = format!(
            "subcommand '{}' is provided by bundle 'local/bot', which is not loaded (disabled local/network)",
            if cmd[0] == "bot" {
                "bot"
            } else {
                "session bot-init"
            }
        );
        assert!(
            combined_text(&out).contains(&diag),
            "{}",
            combined_text(&out)
        );
    }
    let out = run(&["bundle", "install", "-y", "bot.hyabundle"])?;
    assert_success("install with disabled prerequisite", &out);
    assert!(String::from_utf8(out.stderr)?.contains("hya bundle enable local/network"));
    let out = run(&["bundle", "list", "--json"])?;
    assert_success("list bundles", &out);
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout)?;
    let bot = rows
        .iter()
        .find(|row| row["name"] == "local/bot")
        .expect("bot listing");
    assert_eq!(bot["state"], "inactive");
    assert_eq!(bot["error"], "disabled local/network");
    assert!(
        rows.iter()
            .any(|row| row["name"] == "local/network" && row["state"] == "disabled")
    );
    let out = run(&["bundle", "info", "local/bot"])?;
    assert_success("show bundle info", &out);
    let info = String::from_utf8(out.stdout)?;
    assert!(
        info.contains("state=inactive (disabled local/network)"),
        "{info}"
    );
    assert!(info.contains("requires=local/network"), "{info}");
    let out = run(&["doctor", "--json"])?;
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout)?;
    let checks = doc["checks"].as_array().expect("doctor checks");
    let bundles = checks
        .iter()
        .find(|check| check["name"] == "bundles")
        .expect("bundles check");
    assert_eq!(bundles["ok"], true);
    assert!(
        bundles["detail"]
            .as_str()
            .expect("check detail")
            .contains("local/bot: disabled local/network")
    );
    Ok(())
}

#[test]
fn bundle_review_resolves_requirements_of_installed_prerequisites() -> TestResult {
    for available in [true, false] {
        let scratch = Scratch::new("bundle-transitive-install")?;
        prerequisite_registry(&scratch, if available { &[("leaf", &[])] } else { &[] })?;
        prerequisite_package(&scratch, "mid", "requires: [local/leaf]\n")?;
        prerequisite_package(&scratch, "app", "requires: [local/mid]\n")?;
        let run = |args: &[&str]| scratch.hya().args(args).output();
        assert_success(
            "install middle alone",
            &run(&["bundle", "install", "-y", "--no-deps", "mid.hyabundle"])?,
        );
        let before = run(&["bundle", "list", "--json"])?;
        let out = run(&["bundle", "install", "-y", "app.hyabundle"])?;
        if available {
            assert_success("install app and missing leaf", &out);
            let installed = String::from_utf8(out.stdout)?;
            for id in ["app", "leaf"] {
                assert!(
                    installed.contains(&format!(
                        "installed local/{id} 1.0.0 scope=user generation=2"
                    )),
                    "{installed}"
                );
            }
            let list = run(&["bundle", "list"])?;
            assert_success("list restored chain", &list);
            assert!(!String::from_utf8(list.stdout)?.contains("inactive"));
        } else {
            assert!(!out.status.success(), "{}", combined_text(&out));
            assert!(
                combined_text(&out).contains("local/mid requires local/leaf"),
                "{}",
                combined_text(&out)
            );
            assert_eq!(run(&["bundle", "list", "--json"])?.stdout, before.stdout);
            prerequisite_package(&scratch, "leaf", "")?;
            let out = run(&[
                "bundle",
                "install",
                "--scope",
                "project",
                "-y",
                "app.hyabundle",
                "leaf.hyabundle",
            ])?;
            assert!(!out.status.success(), "{}", combined_text(&out));
            assert!(
                combined_text(&out).contains("local/app requires local/mid"),
                "{}",
                combined_text(&out)
            );
            assert!(!scratch.0.join(".hya/bundles").exists());
        }
    }
    Ok(())
}

#[test]
fn bundle_review_reports_transitive_disabled_override() -> TestResult {
    let scratch = Scratch::new("bundle-transitive-disabled")?;
    prerequisite_registry(&scratch, &[])?;
    prerequisite_package(&scratch, "replacement", "overrides: local/leaf\n")?;
    prerequisite_package(&scratch, "mid", "requires: [local/leaf]\n")?;
    prerequisite_package(&scratch, "app", "requires: [local/mid]\n")?;
    let run = |args: &[&str]| scratch.hya().args(args).output();
    assert_success(
        "install middle and override",
        &run(&[
            "bundle",
            "install",
            "-y",
            "mid.hyabundle",
            "replacement.hyabundle",
        ])?,
    );
    assert_success(
        "disable leaf provider",
        &run(&["bundle", "disable", "local/replacement"])?,
    );
    let out = run(&["bundle", "install", "-y", "app.hyabundle"])?;
    assert_success("install with disabled transitive prerequisite", &out);
    let warnings = String::from_utf8(out.stderr)?;
    assert!(
        warnings.contains("local/app installed but inactive (disabled local/replacement)"),
        "{warnings}"
    );
    assert!(
        warnings.contains("hya bundle enable local/replacement"),
        "{warnings}"
    );
    assert!(!warnings.contains("local/mid installed"), "{warnings}");
    let out = run(&["bundle", "list", "--json"])?;
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout)?;
    assert!(
        rows.iter()
            .any(|row| row["name"] == "local/app" && row["error"] == "disabled local/replacement"),
        "{rows:?}"
    );
    Ok(())
}

#[test]
fn bundle_review_refresh_names_disabled_prerequisite() -> TestResult {
    let scratch = Scratch::new("bundle-refresh-disabled")?;
    prerequisite_package(&scratch, "leaf", "")?;
    prerequisite_package(&scratch, "app", "requires: [local/leaf]\n")?;
    let run = |args: &[&str]| {
        scratch
            .hya()
            .arg("--db")
            .arg(scratch.db())
            .args(args)
            .output()
    };
    assert_success(
        "install active pair",
        &run(&["bundle", "install", "-y", "leaf.hyabundle", "app.hyabundle"])?,
    );
    std::fs::create_dir_all(scratch.0.join("state"))?;
    let _server = start_server(&scratch)?;
    let out = run(&["bundle", "disable", "local/leaf"])?;
    assert_success("disable prerequisite while daemon is running", &out);
    assert!(
        combined_text(&out).contains("bundle `local/app` is not loaded: disabled local/leaf"),
        "{}",
        combined_text(&out)
    );
    Ok(())
}

#[test]
fn bundle_review_resolves_prerequisite_displaced_by_registry_target() -> TestResult {
    let scratch = Scratch::new("bundle-replace-provider")?;
    prerequisite_registry(&scratch, &[("net-cap", &[]), ("app", &["local/net-cap"])])?;
    write_prerequisite_release(&scratch, "new-owner", &[], "namespace: shared-net\n")?;
    prerequisite_package(
        &scratch,
        "old-owner",
        "namespace: shared-net\noverrides: local/net-cap\n",
    )?;
    let run = |args: &[&str]| scratch.hya().args(args).output();
    assert_success(
        "install old namespace owner",
        &run(&["bundle", "install", "-y", "old-owner.hyabundle"])?,
    );
    let out = run(&[
        "bundle",
        "install",
        "--overwrite",
        "-y",
        "local/new-owner",
        "local/app",
    ])?;
    assert_success(
        "install replacement and its dependent with a new provider",
        &out,
    );
    let installed = String::from_utf8(out.stdout)?;
    for id in ["new-owner", "app", "net-cap"] {
        assert!(
            installed.contains(&format!(
                "installed local/{id} 1.0.0 scope=user generation=2"
            )),
            "{installed}"
        );
    }
    let out = run(&["bundle", "list"])?;
    let listed = String::from_utf8(out.stdout)?;
    assert!(
        !listed.contains("local/old-owner") && !listed.contains("inactive"),
        "{listed}"
    );
    Ok(())
}

#[test]
fn bundle_review_registry_id_takes_precedence_over_same_named_directory() -> TestResult {
    let scratch = Scratch::new("bundle-registry-id")?;
    prerequisite_registry(&scratch, &[("network", &[])])?;
    std::fs::create_dir_all(scratch.0.join("local/network"))?;
    let run = |args: &[&str]| scratch.hya().args(args).output();
    assert_success(
        "install registry ID from source checkout",
        &run(&[
            "bundle",
            "install",
            "--registry",
            "fixture",
            "-y",
            "local/network",
        ])?,
    );
    let out = run(&[
        "bundle",
        "install",
        "--require-official",
        "-y",
        "local/network",
    ])?;
    assert!(!out.status.success(), "{}", combined_text(&out));
    assert!(
        combined_text(&out).contains("advisories_url"),
        "{}",
        combined_text(&out)
    );
    Ok(())
}

#[test]
fn bundle_round2_activation_reports_only_requested_targets() -> TestResult {
    let scratch = Scratch::new("bundle-inactive-selection")?;
    prerequisite_registry(&scratch, &[])?;
    prerequisite_package(&scratch, "leaf", "")?;
    prerequisite_package(&scratch, "gate", "")?;
    prerequisite_package(&scratch, "app", "requires: [local/leaf, local/gate]\n")?;
    let run = |args: &[&str]| {
        scratch
            .hya()
            .arg("--db")
            .arg(scratch.db())
            .args(args)
            .output()
    };
    assert_success(
        "install prerequisites",
        &run(&[
            "bundle",
            "install",
            "-y",
            "leaf.hyabundle",
            "gate.hyabundle",
        ])?,
    );
    assert_success("disable gate", &run(&["bundle", "disable", "local/gate"])?);
    let assert_inactive = |out: std::process::Output| {
        assert_success("install app with inactive gate", &out);
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("activation: installed, inactive"),
            "{}",
            combined_text(&out)
        );
    };
    assert_inactive(run(&["bundle", "install", "-y", "app.hyabundle"])?);
    assert_success(
        "remove app for live test",
        &run(&["bundle", "remove", "-y", "local/app"])?,
    );
    std::fs::create_dir_all(scratch.0.join("state"))?;
    let _server = start_server(&scratch)?;
    assert_inactive(run(&["bundle", "install", "-y", "app.hyabundle"])?);
    Ok(())
}

#[test]
fn bundle_install_refuses_alias_from_pinned_provider_upgrade() -> TestResult {
    let scratch = Scratch::new("bundle-upgrade-provider")?;
    prerequisite_registry(
        &scratch,
        &[
            ("app", &["local/net-cap"]),
            ("suite", &["local/app", "local/provider@2.0.0"]),
        ],
    )?;
    let provides = "namespace: shared-net\noverrides: local/net-cap\n";
    write_prerequisite_version(&scratch, "provider", "2.0.0", &[], provides)?;
    prerequisite_package(&scratch, "provider", provides)?;
    let run = |args: &[&str]| scratch.hya().args(args).output();
    assert_success(
        "install initial provider",
        &run(&["bundle", "install", "-y", "provider.hyabundle"])?,
    );
    // The 2.0.0 archive's aliases are unknown until it is acquired, so the
    // plan cannot keep using 1.0.0's alias.
    let out = run(&["bundle", "install", "-y", "local/suite"])?;
    assert!(!out.status.success(), "{}", combined_text(&out));
    assert!(
        String::from_utf8(out.stderr.clone())?.contains(
            "local/net-cap is provided by local/provider 1.0.0, which this install replaces with 2.0.0; install local/provider@2.0.0 first, then retry"
        ),
        "{}",
        combined_text(&out)
    );
    let listed = String::from_utf8(run(&["bundle", "list"])?.stdout)?;
    assert!(
        listed.contains("local/provider 1.0.0") && !listed.contains("local/app"),
        "{listed}"
    );
    assert_success(
        "follow the advice",
        &run(&["bundle", "install", "-y", "local/provider@2.0.0"])?,
    );
    assert_success("retry", &run(&["bundle", "install", "-y", "local/suite"])?);
    Ok(())
}

#[test]
fn bundle_install_uses_target_alias_over_unusable_registry_bundle() -> TestResult {
    let mut results = Vec::new();
    for targets in [
        ["local/new-owner", "local/mid-app"],
        ["local/mid-app", "local/new-owner"],
    ] {
        let scratch = Scratch::new("bundle-target-alias")?;
        prerequisite_registry(&scratch, &[])?;
        write_prerequisite_version(&scratch, "common", "2.0.0", &[], "")?;
        // The overridden bundle conflicts on a pin and cannot be downloaded.
        write_prerequisite_release(&scratch, "net-cap", &["local/common@1.0.0"], "")?;
        std::fs::write(scratch.0.join("registry/net-cap.hyabundle"), "corrupt")?;
        write_prerequisite_release(
            &scratch,
            "new-owner",
            &["local/common@2.0.0"],
            "overrides: local/net-cap\n",
        )?;
        write_prerequisite_release(
            &scratch,
            "mid-app",
            &["local/net-cap", "local/common@2.0.0"],
            "",
        )?;
        let run = |args: &[&str]| scratch.hya().args(args).output();
        let mut args = vec!["bundle", "install", "-y"];
        args.extend_from_slice(&targets);
        assert_success(&format!("install {targets:?}"), &run(&args)?);
        let listed = String::from_utf8(run(&["bundle", "list"])?.stdout)?;
        assert!(
            !listed.contains("local/net-cap") && !listed.contains("inactive"),
            "{listed}"
        );
        results.push(listed);
    }
    assert_eq!(results[0], results[1]);
    Ok(())
}

#[test]
fn bundle_install_selects_target_version_pinned_by_sibling() -> TestResult {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let scratch = Scratch::new("bundle-sibling-pin")?;
    prerequisite_registry(
        &scratch,
        &[
            ("consumer", &["local/cap"]),
            ("suite", &["local/a@1.0.0", "local/consumer"]),
        ],
    )?;
    let root = scratch.0.join("registry");
    let mut versions = Vec::new();
    for version in ["1.0.0", "2.0.0"] {
        let package =
            prerequisite_package_version(&scratch, "a", version, "overrides: local/cap\n")?;
        let bytes = std::fs::read(package)?;
        let filename = format!("a-{version}.hyabundle");
        // The newest release cannot be downloaded; the sibling pin avoids it.
        let stored: &[u8] = if version == "2.0.0" {
            b"corrupt"
        } else {
            &bytes
        };
        std::fs::write(root.join(&filename), stored)?;
        versions.push(json!({
            "version": version, "published_at": "", "requires": [], "runtime_kind": "static",
            "artifacts": [{ "target": "any", "filename": filename, "download_url": filename,
                "sha256": hex::encode(Sha256::digest(&bytes)), "size_bytes": bytes.len() }],
        }));
    }
    std::fs::write(
        root.join("v2/bundles/local/a.json"),
        serde_json::to_vec(&json!({
            "schema_version": 2, "id": "local/a", "publisher": "local", "trust_tier": "local",
            "versions": versions,
        }))?,
    )?;
    let run = |args: &[&str]| scratch.hya().args(args).output();
    assert_success(
        "install an unpinned target pinned by its sibling",
        &run(&["bundle", "install", "-y", "local/a", "local/suite"])?,
    );
    let listed = String::from_utf8(run(&["bundle", "list"])?.stdout)?;
    assert!(
        listed.contains("local/a 1.0.0  active") && !listed.contains("inactive"),
        "{listed}"
    );
    Ok(())
}

#[test]
fn bundle_round2_uses_replacement_archive_alias() -> TestResult {
    for has_old_provider in [true, false] {
        let scratch = Scratch::new("bundle-replacement-alias")?;
        prerequisite_registry(&scratch, &[("app", &["local/net-cap"])])?;
        let provides = "namespace: shared-net\noverrides: local/net-cap\n";
        write_prerequisite_release(&scratch, "new-owner", &[], provides)?;
        let run = |args: &[&str]| scratch.hya().args(args).output();
        if has_old_provider {
            prerequisite_package(&scratch, "old-owner", provides)?;
            assert_success(
                "install original namespace owner",
                &run(&["bundle", "install", "-y", "old-owner.hyabundle"])?,
            );
        }
        let out = run(&[
            "bundle",
            "install",
            "--overwrite",
            "-y",
            "local/new-owner",
            "local/app",
        ])?;
        assert_success("reuse the replacement's alias in the same batch", &out);
        let listed = String::from_utf8(run(&["bundle", "list"])?.stdout)?;
        assert!(
            listed.contains("local/new-owner")
                && !listed.contains("local/old-owner")
                && !listed.contains("inactive"),
            "{listed}"
        );
    }
    Ok(())
}

#[test]
fn bundle_round2_converges_on_pins_in_either_target_order() -> TestResult {
    let mut results = Vec::new();
    for targets in [
        &["local/suite"][..],
        &["local/a", "local/b"],
        &["local/b", "local/a"],
    ] {
        let scratch = Scratch::new("bundle-order-independent-pins")?;
        prerequisite_registry(
            &scratch,
            &[
                ("a", &["local/dep"]),
                ("b", &["local/dep@2.0.0"]),
                ("suite", &["local/a", "local/b"]),
            ],
        )?;
        write_prerequisite_version(&scratch, "dep", "2.0.0", &[], "")?;
        prerequisite_package(&scratch, "dep", "requires: [local/legacy-only]\n")?;
        let run = |args: &[&str]| scratch.hya().args(args).output();
        assert_success(
            "install v1 with a legacy requirement",
            &run(&["bundle", "install", "-y", "--no-deps", "dep.hyabundle"])?,
        );
        let mut args = vec!["bundle", "install", "-y"];
        args.extend_from_slice(targets);
        let out = run(&args)?;
        assert_success(&format!("install {targets:?}"), &out);
        let listed = String::from_utf8(run(&["bundle", "list"])?.stdout)?;
        assert!(
            listed.contains("local/dep 2.0.0  active") && !listed.contains("legacy-only"),
            "{listed}"
        );
        if targets.len() == 2 {
            results.push(listed);
        }
    }
    assert_eq!(results[0], results[1]);
    Ok(())
}

fn pack_profile_command(
    scratch: &Scratch,
    profile: &str,
    parent: &str,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let src = scratch.0.join(profile);
    std::fs::create_dir(&src)?;
    std::fs::write(src.join(LIB), stripped_example_bytes()?)?;
    std::fs::write(
        src.join("bundle.yaml"),
        format!(
            r#"kind: Bundle
schema_version: 2
identity: {{ id: local/{profile}, version: 1.0.0, publisher: local }}
runtime: {{ kind: native, abi_version: 3, library: {LIB}, capabilities: [drivers] }}
profile: {{ name: {profile} }}
cli:
  - name: bot-run
    {parent}
    driver: echo
    args:
      - {{ id: loud, short: l, long: loud, value: flag }}
      - {{ id: print, short: p, long: print, value: flag }}
      - {{ id: port, long: web-port, value: flag }}
      - {{ id: host, long: allow-host, value: flag }}
      - {{ id: kind, long: kind }}
      - {{ id: op, long: op }}
"#
        ),
    )?;
    let pkg = scratch.0.join(format!("{profile}.hyabundle"));
    let out = scratch
        .hya()
        .args(["bundle", "pack"])
        .arg(src)
        .arg(&pkg)
        .output()?;
    assert_success("pack command fixture", &out);
    Ok(pkg)
}

#[test]
fn bundle_profile_command_uses_leading_selectors() -> TestResult {
    let scratch = Scratch::new("bundle-profile-cli")?;
    let first = pack_profile_command(&scratch, "first", "parent: []")?;
    let second = pack_profile_command(&scratch, "second", "parent: []")?;
    let nested = pack_profile_command(&scratch, "nested", "parent: [session]")?;
    let install = scratch
        .hya()
        .args(["bundle", "install", "-y", "--profile-setup"])
        .args([first, second, nested])
        .output()?;
    assert_success("install all profiles in one batch", &install);
    let profile_dir = scratch.0.join("config/hya/profiles");
    for profile in ["first", "second", "nested"] {
        assert!(profile_dir.join(format!("{profile}.toml")).is_file());
    }

    let run = |args: &[&str]| scratch.hya().args(args).output();
    let diagnostics = |args: &[&str]| -> Result<String, Box<dyn std::error::Error>> {
        let out = run(args)?;
        assert_eq!(out.status.code(), Some(2), "{}", combined_text(&out));
        Ok(combined_text(&out))
    };
    let assert_hint = |error: &str, profile: &str, command: &str| {
        let hint = format!(
            "`{command}` is provided by local/{profile} in profile {profile}; run `hya --profile {profile} {command} ...`"
        );
        assert!(error.contains(&hint), "{error}");
    };

    for args in [
        &["--loud"][..],
        &["-l"],
        &["-p"],
        &["--print"],
        &["--web-port"],
        &["--allow-host"],
        &["--kind", "bundle", "--op", "install"],
        &["--kind", "bundle", "--op", "mirror"],
    ] {
        let mut leading = vec!["--profile", "first", "bot-run"];
        leading.extend_from_slice(args);
        leading.push("--help");
        let out = run(&leading)?;
        assert_success("leading profile selects the bundle command", &out);
        assert!(String::from_utf8(out.stdout)?.contains("[from: local/first]"));

        let mut trailing = vec!["bot-run"];
        trailing.extend_from_slice(args);
        trailing.extend_from_slice(&["--profile", "first"]);
        let error = diagnostics(&trailing)?;
        assert_hint(&error, "first", "bot-run");
        assert_hint(&error, "second", "bot-run");
    }

    let out = scratch
        .hya()
        .env("HYA_PROFILE", "second")
        .args(["bot-run", "--help"])
        .output()?;
    assert_success("select the profile via the environment", &out);
    assert!(String::from_utf8(out.stdout)?.contains("[from: local/second]"));
    assert_hint(
        &diagnostics(&["session", "bot-run", "--loud", "--profile=nested"])?,
        "nested",
        "session bot-run",
    );
    assert_success(
        "mount a parent-scoped command",
        &run(&["--profile=nested", "session", "bot-run", "--help"])?,
    );
    assert!(
        diagnostics(&["--profile=first", "bot-run", "--profile=second"])?
            .contains("place --profile before the bundle subcommand")
    );

    let alt = scratch.0.join("alt");
    std::fs::create_dir_all(alt.join("profiles"))?;
    std::fs::rename(
        profile_dir.join("second.toml"),
        alt.join("profiles/second.toml"),
    )?;
    let config = alt.join("config.toml");
    std::fs::write(&config, "schema_version = 3\nprofile = \"second\"\n")?;
    let config = config.to_str().expect("UTF-8 fixture path");
    let equals = format!("--config={config}");
    for flags in [&["--config", config][..], &[equals.as_str()]] {
        let out = scratch
            .hya()
            .args(flags)
            .args(["bot-run", "--help"])
            .output()?;
        assert_success("load the profile from the leading alternate config", &out);
        assert!(String::from_utf8(out.stdout)?.contains("[from: local/second]"));
        let mut trailing = vec!["bot-run", "--loud"];
        trailing.extend_from_slice(flags);
        assert_hint(&diagnostics(&trailing)?, "first", "bot-run");
        trailing.extend_from_slice(&["--profile", "second"]);
        let error = diagnostics(&trailing)?;
        assert_hint(&error, "first", "bot-run");
        assert!(!error.contains("in profile second"), "{error}");
    }
    Ok(())
}

#[test]
fn bundle_profile_hint_uses_the_candidate_bundle_selection() -> TestResult {
    let scratch = Scratch::new("bundle-profile-hint-selection")?;
    let package = pack_profile_command(&scratch, "bot", "parent: []")?;
    let install = scratch
        .hya()
        .args(["bundle", "install", "-y", "--profile-setup"])
        .arg(package)
        .output()?;
    assert_success("install dedicated bundle", &install);

    let profiles = scratch.0.join("config/hya/profiles");
    let bare = "[bundles.builtin]\nprofile = \"bare\"\n";
    let full = "[bundles.builtin]\nprofile = \"full\"\n";
    let hint = "`bot-run` is provided by local/bot in profile bot";
    std::fs::write(profiles.join("bot.toml"), bare)?;
    let out = scratch.hya().arg("bot-run").output()?;
    assert_eq!(out.status.code(), Some(2), "{}", combined_text(&out));
    assert!(
        !combined_text(&out).contains(hint),
        "{}",
        combined_text(&out)
    );
    let out = scratch
        .hya()
        .args(["--profile", "bot", "bot-run", "--help"])
        .output()?;
    assert_eq!(out.status.code(), Some(2), "{}", combined_text(&out));

    std::fs::write(profiles.join("bot.toml"), full)?;
    std::fs::write(profiles.join("minimal.toml"), bare)?;
    let out = scratch
        .hya()
        .env("HYA_PROFILE", "minimal")
        .arg("bot-run")
        .output()?;
    assert_eq!(out.status.code(), Some(2), "{}", combined_text(&out));
    assert!(
        combined_text(&out).contains(hint),
        "{}",
        combined_text(&out)
    );
    let out = scratch
        .hya()
        .env("HYA_PROFILE", "minimal")
        .args(["--profile", "bot", "bot-run", "--help"])
        .output()?;
    assert_success("follow profile hint", &out);
    Ok(())
}
