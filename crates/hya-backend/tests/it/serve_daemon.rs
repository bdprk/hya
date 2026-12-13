//! The persistent backend daemon (ADR-0023): detached start, status, stop,
//! restart, concurrent-start arbitration, handover, and strict open failures.

use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::common::{
    Daemons, Scratch, TestResult, assert_success, create_db, run_bounded, wait_until,
};

fn serve(scratch: &Scratch, db: &Path, args: &[&str]) -> Command {
    let mut cmd = scratch.hya();
    cmd.arg("server").args(args).arg("--db").arg(db);
    cmd
}

fn run(scratch: &Scratch, db: &Path, args: &[&str]) -> Result<Output, Box<dyn std::error::Error>> {
    Ok(serve(scratch, db, args).output()?)
}

fn json(out: &Output) -> Result<Value, Box<dyn std::error::Error>> {
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn pid_of(v: &Value) -> Result<i32, Box<dyn std::error::Error>> {
    Ok(i32::try_from(v["pid"].as_i64().ok_or("no pid")?)?)
}

fn alive(pid: i32) -> bool {
    // SAFETY: signal 0 only checks process existence.
    unsafe { libc::kill(pid, 0) == 0 }
}

fn authority(url: &str) -> Result<&str, Box<dyn std::error::Error>> {
    Ok(url
        .strip_prefix("http://")
        .ok_or("not http")?
        .trim_end_matches('/'))
}

fn healthy(url: &str) -> bool {
    let Ok(addr) = authority(url) else {
        return false;
    };
    let Ok(mut s) = TcpStream::connect(addr) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
    if write!(
        s,
        "GET /v2/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .is_err()
    {
        return false;
    }
    let mut text = String::new();
    s.read_to_string(&mut text).is_ok() && text.contains("\"ok\":true")
}

fn open_events(url: &str) -> Result<TcpStream, Box<dyn std::error::Error>> {
    let mut s = TcpStream::connect(authority(url)?)?;
    s.set_read_timeout(Some(Duration::from_secs(15)))?;
    write!(
        s,
        "GET /v2/events/stream HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n"
    )?;
    let mut head = [0u8; 64];
    let n = s.read(&mut head)?;
    assert!(String::from_utf8_lossy(&head[..n]).starts_with("HTTP/1.1 200"));
    Ok(s)
}

fn rest_of(mut s: TcpStream) -> String {
    let mut buf = Vec::new();
    let _ = s.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

#[test]
fn start_runs_a_detached_daemon_that_status_reports_restart_replaces_and_stop_ends() -> TestResult {
    use std::os::unix::fs::PermissionsExt as _;
    use std::os::unix::process::CommandExt as _;

    // 1. Default state dir, database, discovery, and log are created owner-only (700 / 600) even under permissive umask,
    //    followed by status, restart handover, and stop on the same daemon lifecycle.
    let scratch = Scratch::new("hya-daemon")?;
    let mut daemons = Daemons(Vec::new());
    let mut start = scratch.hya();
    start.args(["server", "start", "--json"]);
    // SAFETY: umask is async-signal-safe.
    unsafe {
        start.pre_exec(|| {
            libc::umask(0o002);
            Ok(())
        });
    }
    let started = run_bounded(&mut start, Duration::from_secs(60))?;
    assert_success("serve start", &started);
    let info = json(&started)?;
    let pid = pid_of(&info)?;
    daemons.0.push(pid);
    let db = PathBuf::from(info["db"].as_str().ok_or("no db")?);
    let url = info["url"].as_str().ok_or("no url")?.to_string();
    let mode =
        |p: &Path| std::fs::metadata(p).map(|m| format!("{:o}", m.permissions().mode() & 0o777));
    assert_eq!(mode(db.parent().ok_or("no state dir")?)?, "700");
    for suffix in ["", "-wal", "-shm", ".server.json", ".server.log"] {
        let p = PathBuf::from(format!("{}{suffix}", db.display()));
        assert_eq!(mode(&p)?, "600", "{}", p.display());
    }
    assert_eq!(
        (&info["started"], &info["version"]),
        (
            &Value::Bool(true),
            &Value::String(env!("CARGO_PKG_VERSION").into())
        )
    );
    assert!(url.starts_with("http://127.0.0.1:"));
    // SAFETY: getsid only reads process attributes.
    assert!(alive(pid) && unsafe { libc::getsid(0) != libc::getsid(pid) } && healthy(&url));

    let again = json(&run(&scratch, &db, &["start", "--json"])?)?;
    assert!(again["started"] == false && pid_of(&again)? == pid);
    let human = run(&scratch, &db, &["status"])?;
    assert_success("status", &human);
    let text = String::from_utf8_lossy(&human.stdout);
    for needle in [
        url.as_str(),
        &format!("pid {pid}"),
        env!("CARGO_PKG_VERSION"),
        "uptime",
    ] {
        assert!(text.contains(needle), "status lacks {needle}: {text}");
    }
    assert!(
        json(&run(&scratch, &db, &["status", "--json"])?)?["uptimeMs"]
            .as_u64()
            .is_some()
    );

    // 2. Restart replaces the daemon and emits `serverStopping: {"reason": "restart"}`.
    let restart_stream = open_events(&url)?;
    let restarted = run(&scratch, &db, &["restart", "--json"])?;
    assert_success("restart", &restarted);
    let ready = json(&restarted)?;
    let new_url = ready["url"].as_str().ok_or("no restart url")?.to_string();
    assert!(ready["restarted"] == true && pid_of(&ready)? != pid);
    assert!(rest_of(restart_stream).contains(r#""serverStopping":{"reason":"restart"}"#));

    let deadline = Instant::now() + Duration::from_secs(20);
    let second_pid = loop {
        if let Ok(out) = run(&scratch, &db, &["status", "--json"])
            && out.status.success()
        {
            let st = json(&out)?;
            if pid_of(&st)? != pid && st["url"].as_str() == Some(&new_url) && healthy(&new_url) {
                break pid_of(&st)?;
            }
        }
        if Instant::now() > deadline {
            return Err("timed out waiting for successor".into());
        }
        std::thread::sleep(Duration::from_millis(15));
    };
    daemons.0.push(second_pid);
    wait_until("old exited", Duration::from_secs(10), || !alive(pid))?;

    // 3. Stop terminates the successor cleanly, emits `serverStopping: {"reason": "stop"}`,
    //    and unlocked stale lock file naming a live process does not block a fresh start.
    let stop_stream = open_events(&new_url)?;
    let stopped = run(&scratch, &db, &["stop"])?;
    assert_success("stop", &stopped);
    let stop_out = String::from_utf8_lossy(&stopped.stdout);
    assert!(
        stop_out.contains(&format!("pid {second_pid}"))
            && stop_out.contains("stay disconnected until /reconnect")
    );
    assert!(rest_of(stop_stream).contains(r#""serverStopping":{"reason":"stop"}"#));
    wait_until("daemon exited", Duration::from_secs(5), || {
        !alive(second_pid)
    })?;
    assert!(
        !PathBuf::from(format!("{}.server.json", db.display())).exists()
            && !PathBuf::from(format!("{}.server.stop", db.display())).exists()
    );
    assert!(!run(&scratch, &db, &["status"])?.status.success());
    let idle = run(&scratch, &db, &["stop"])?;
    assert!(
        idle.status.success()
            && String::from_utf8_lossy(&idle.stdout).contains("no hya server is running")
    );

    // Unlocked stale lock file naming a live process must not block start.
    std::fs::write(
        format!("{}.runtime-owner.lock", db.display()),
        format!("{}\n", std::process::id()),
    )?;
    let restarted_after_stale = run(&scratch, &db, &["start", "--json"])?;
    assert_success("start with stale unlocked lockfile", &restarted_after_stale);
    let third_pid = pid_of(&json(&restarted_after_stale)?)?;
    daemons.0.push(third_pid);
    assert_success("stop third", &run(&scratch, &db, &["stop"])?);
    wait_until("third exited", Duration::from_secs(5), || !alive(third_pid))?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn server_status_accepts_a_foreign_owned_state_dir() -> TestResult {
    use std::os::unix::fs::{MetadataExt as _, symlink};

    let foreign = Path::new("/proc/1");
    let meta = std::fs::metadata(foreign)?;
    // SAFETY: geteuid only reads process attributes.
    if meta.uid() == unsafe { libc::geteuid() } {
        eprintln!("foreign-owned directory fixture unavailable");
        return Ok(());
    }
    assert_ne!(meta.mode() & 0o077, 0);
    let scratch = Scratch::new("hya-foreign-state")?;
    std::fs::create_dir(scratch.0.join("state"))?;
    symlink(foreign, scratch.0.join("state/hya"))?;
    let out = run_bounded(
        scratch.hya().args(["server", "status"]),
        Duration::from_secs(30),
    )?;
    let text = crate::common::combined_text(&out);
    assert!(text.contains("no hya server is running"), "{text}");
    assert_eq!(std::fs::metadata(foreign)?.mode(), meta.mode());
    Ok(())
}

#[test]
fn concurrent_starts_share_one_daemon() -> TestResult {
    let scratch = Scratch::new("hya-daemon-race")?;
    let db = scratch.0.join("s.db");
    create_db(&db)?;
    let mut daemons = Daemons(Vec::new());
    let starters: Vec<_> = (0..3)
        .map(|_| {
            serve(&scratch, &db, &["start", "--json"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
        })
        .collect::<Result<_, _>>()?;
    let mut infos = Vec::new();
    for s in starters {
        let out = s.wait_with_output()?;
        assert_success("concurrent start", &out);
        infos.push(json(&out)?);
    }
    let pid = pid_of(&infos[0])?;
    daemons.0.push(pid);
    assert!(infos.iter().all(|i| pid_of(i).ok() == Some(pid)));
    assert_eq!(infos.iter().filter(|i| i["started"] == true).count(), 1);
    assert!(run(&scratch, &db, &["stop"])?.status.success());
    wait_until("exited", Duration::from_secs(5), || !alive(pid))?;
    Ok(())
}

#[test]
fn start_waits_out_a_server_that_is_shutting_down() -> TestResult {
    let scratch = Scratch::new("hya-daemon-handover")?;
    let db = scratch.0.join("s.db");
    create_db(&db)?;
    let mut daemons = Daemons(Vec::new());
    let first = json(&run(&scratch, &db, &["start", "--json"])?)?;
    let first_pid = pid_of(&first)?;
    daemons.0.push(first_pid);
    let stream = open_events(first["url"].as_str().ok_or("no url")?)?;
    // SAFETY: `kill` targets our daemon process.
    unsafe { libc::kill(first_pid, libc::SIGTERM) };
    assert!(rest_of(stream).contains(r#""serverStopping":{"reason":"signal"}"#));

    let next_pid = pid_of(&json(&run(&scratch, &db, &["start", "--json"])?)?)?;
    daemons.0.push(next_pid);
    assert_ne!(next_pid, first_pid);
    assert!(run(&scratch, &db, &["stop"])?.status.success());
    wait_until("exited", Duration::from_secs(5), || !alive(next_pid))?;
    Ok(())
}

#[test]
fn strict_open_rejects_unopenable_database_across_serve_and_short_commands() -> TestResult {
    let scratch = Scratch::new("hya-strict-open")?;
    let db = scratch.0.join("db-as-directory");
    std::fs::create_dir(&db)?;

    let fg = run_bounded(
        &mut serve(&scratch, &db, &["run", "--bind", "127.0.0.1:0"]),
        Duration::from_secs(10),
    )?;
    let fg_err = String::from_utf8_lossy(&fg.stderr);
    assert!(
        !fg.status.success()
            && !fg_err.contains("running in memory")
            && fg_err.contains("open store"),
        "{fg_err}"
    );

    let det = run_bounded(
        &mut serve(&scratch, &db, &["start", "--json"]),
        Duration::from_secs(15),
    )?;
    let det_err = String::from_utf8_lossy(&det.stderr);
    let log =
        std::fs::read_to_string(scratch.0.join("db-as-directory.server.log")).unwrap_or_default();
    assert!(
        !det.status.success()
            && !det_err.contains("did not answer within")
            && !log.contains("running in memory")
    );
    assert!(det_err.contains("open store") || log.contains("open store"));

    let sid = hya_native_v3_wire::domain::SessionId::new().to_string();
    {
        let args = ["session", "archive", &sid];
        let out = run_bounded(
            scratch.hya().arg("--db").arg(&db).args(args),
            Duration::from_secs(10),
        )?;
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success()
                && !err.contains("running in memory")
                && err.contains("open store"),
            "{args:?}: {err}"
        );
    }
    Ok(())
}

#[test]
fn serve_relay_failure_cleans_discovery_and_locks() -> TestResult {
    let scratch = Scratch::new("hya-serve-relay-fail")?;
    let db = scratch.0.join("s.db");
    create_db(&db)?;
    std::fs::write(
        format!("{}.relay-identity.json", db.display()),
        "invalid identity",
    )?;
    let out = run_bounded(
        &mut serve(
            &scratch,
            &db,
            &[
                "run",
                "--bind",
                "127.0.0.1:0",
                "--relay",
                "http://127.0.0.1:1",
                "--relay-quiet-link",
            ],
        ),
        Duration::from_secs(15),
    )?;
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("identity"));
    assert!(!scratch.0.join("s.db.server.json").exists());

    let next = run_bounded(
        &mut serve(&scratch, &db, &["start", "--json"]),
        Duration::from_secs(15),
    )?;
    assert_success("restart after relay fail", &next);
    let mut daemon = Daemons(vec![pid_of(&json(&next)?)?]);
    assert!(run(&scratch, &db, &["stop"])?.status.success());
    daemon.0.clear();
    Ok(())
}

#[test]
fn each_profile_has_its_own_daemon_and_server_list_shows_them() -> TestResult {
    let scratch = Scratch::new("hya-daemon-profiles")?;
    std::fs::create_dir_all(scratch.0.join("config/hya/profiles"))?;
    std::fs::write(scratch.0.join("config/hya/profiles/auto.toml"), "")?;
    let mut daemons = Daemons(Vec::new());
    let hya = |env_profile: Option<&str>, args: &[&str]| {
        let mut cmd = scratch.hya();
        if let Some(p) = env_profile {
            cmd.env("HYA_PROFILE", p);
        }
        run_bounded(cmd.args(args), Duration::from_secs(60))
    };
    let base = hya(None, &["server", "start", "--json"])?;
    assert_success("default start", &base);
    let base = json(&base)?;
    daemons.0.push(pid_of(&base)?);
    let auto = hya(None, &["--profile", "auto", "server", "start", "--json"])?;
    assert_success("auto start", &auto);
    let auto = json(&auto)?;
    daemons.0.push(pid_of(&auto)?);
    let state = scratch.0.join("state/hya");
    assert_ne!(pid_of(&base)?, pid_of(&auto)?);
    assert_eq!(
        base["db"].as_str(),
        Some(state.join("sessions.db").to_string_lossy().as_ref())
    );
    assert_eq!(
        auto["db"].as_str(),
        Some(
            state
                .join("profiles/auto/sessions.db")
                .to_string_lossy()
                .as_ref()
        )
    );
    // HYA_PROFILE finds the same server as --profile.
    let again = json(&hya(Some("auto"), &["server", "start", "--json"])?)?;
    assert!(again["started"] == false && pid_of(&again)? == pid_of(&auto)?);

    let list = hya(None, &["server", "list", "--json"])?;
    assert_success("server list", &list);
    let rows: Vec<(String, i64)> = json(&list)?
        .as_array()
        .ok_or("server list is not an array")?
        .iter()
        .map(|r| {
            (
                r["profile"].as_str().unwrap_or("").to_owned(),
                r["pid"].as_i64().unwrap_or(0),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            ("default".to_owned(), i64::from(pid_of(&base)?)),
            ("auto".to_owned(), i64::from(pid_of(&auto)?))
        ]
    );
    // The bundle registry is shared, so user-scope install and remove refresh every
    // profile's server: the active one proves activation, the others are refreshed.
    let pkg = scratch.0.join("demo.hyabundle");
    std::fs::write(
        &pkg,
        include_bytes!("../fixtures/bundle/packages/valid_public_bundle_copy.7z"),
    )?;
    let install = hya(
        Some("auto"),
        &["bundle", "install", "-y", &pkg.to_string_lossy()],
    )?;
    assert_success("install", &install);
    let out = String::from_utf8(install.stdout)?;
    assert!(
        out.contains(&format!(
            "refreshed profile default (pid {})",
            pid_of(&base)?
        )) && !out.contains("refreshed profile auto"),
        "{out}"
    );
    let remove = hya(None, &["bundle", "remove", "-y", "hya/valid-public"])?;
    assert_success("remove", &remove);
    let out = String::from_utf8(remove.stdout)?;
    assert!(
        out.contains(&format!("refreshed profile auto (pid {})", pid_of(&auto)?))
            && !out.contains("refreshed profile default"),
        "{out}"
    );
    for profile in [None, Some("auto")] {
        assert_success("stop", &hya(profile, &["server", "stop"])?);
    }
    let list = hya(None, &["server", "list"])?;
    assert_eq!(
        String::from_utf8_lossy(&list.stdout).trim(),
        "no hya server is running"
    );
    Ok(())
}

#[tokio::test]
async fn api_bundle_change_refreshes_other_profile_even_when_local_refresh_fails() -> TestResult {
    let scratch = Scratch::new("hya-api-bundle-refresh-other")?;
    std::fs::create_dir_all(scratch.0.join("config/hya/profiles"))?;
    std::fs::write(scratch.0.join("config/hya/profiles/auto.toml"), "")?;
    // Creating the registry itself publishes an empty generation. Do it before
    // either watcher starts so the first notification really is the install.
    let bundles = scratch.0.join("data/hya/bundles");
    std::fs::create_dir_all(&bundles)?;
    hya_backend::app::bundle_registry::BundleRegistry::connect(
        &bundles.join("registry.sqlite3").to_string_lossy(),
    )
    .await?;
    let blocked = scratch.0.join("blocked-project");
    std::fs::create_dir_all(&blocked)?;
    let blocked_s = blocked.to_string_lossy().into_owned();
    let trust_out = run_bounded(
        scratch.hya().args(["trust", "set", "none", &blocked_s]),
        Duration::from_secs(15),
    )?;
    assert_success("trust none", &trust_out);

    let mut daemons = Daemons(Vec::new());
    let start_profile =
        |profile: Option<&str>| -> Result<(i32, String), Box<dyn std::error::Error>> {
            let mut cmd = scratch.hya();
            if let Some(p) = profile {
                cmd.args(["--profile", p]);
            }
            let out = run_bounded(
                cmd.args(["server", "start", "--json"]),
                Duration::from_secs(60),
            )?;
            assert_success("server start", &out);
            let info = json(&out)?;
            Ok((
                pid_of(&info)?,
                info["url"].as_str().ok_or("no url")?.to_owned(),
            ))
        };
    let (base_pid, base_url) = start_profile(None)?;
    daemons.0.push(base_pid);
    let (auto_pid, auto_url) = start_profile(Some("auto"))?;
    daemons.0.push(auto_pid);

    let pkg = scratch.0.join("demo.hyabundle");
    std::fs::write(
        &pkg,
        include_bytes!("../fixtures/bundle/packages/valid_public_bundle_copy.7z"),
    )?;

    let client = reqwest::Client::builder().no_proxy().build()?;
    let subscribe = || client.get(format!("{auto_url}/v2/events/stream")).send();
    async fn wait_bundle_update(mut stream: reqwest::Response) -> TestResult {
        // A settings reload can also publish catalogUpdated. Wait for the
        // registry change before starting the opposite operation.
        let mut buf = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(chunk) = stream.chunk().await? {
                buf.extend_from_slice(&chunk);
                if buf.split(|&b| b == b'\n').any(|line| {
                    line.strip_prefix(b"data: ")
                        .and_then(|json| serde_json::from_slice::<Value>(json).ok())
                        .is_some_and(|v| v["event"]["catalogUpdated"]["bundlesChanged"] == true)
                }) {
                    return Ok(());
                }
            }
            Err("other daemon closed the event stream".into())
        })
        .await
        .map_err(|_| {
            format!(
                "missing bundle update, got: {}",
                String::from_utf8_lossy(&buf)
            )
        })?
    }

    // 1. User-scope install on `default` daemon with a blocked `directory` causes local
    // refresh_scope to fail after committing to the shared registry, yet `auto` still refreshes.
    let sse_install = subscribe().await?.error_for_status()?;
    let resp = client
        .post(format!("{base_url}/v2/bundles:install"))
        .json(&hya_api::v2::InstallBundleRequest {
            directory: blocked_s.clone(),
            path: pkg.to_string_lossy().into_owned(),
            project: false,
            overwrite: false,
        })
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let error = resp.text().await?;
    assert!(error.contains("project trust is set to none"), "{error}");
    wait_bundle_update(sse_install)
        .await
        .map_err(|e| format!("install refresh check: {e}"))?;

    // 2. Same for user-scope uninstall when local refresh fails.
    let sse_uninstall = subscribe().await?.error_for_status()?;
    let resp = client
        .post(format!("{base_url}/v2/bundles:uninstall"))
        .json(&hya_api::v2::UninstallBundleRequest {
            directory: blocked_s,
            bundle_id: "hya/valid-public".into(),
            project: false,
        })
        .send()
        .await?;
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let error = resp.text().await?;
    assert!(error.contains("project trust is set to none"), "{error}");
    wait_bundle_update(sse_uninstall)
        .await
        .map_err(|e| format!("uninstall refresh check: {e}"))?;

    for profile in [None, Some("auto")] {
        let mut cmd = scratch.hya();
        if let Some(p) = profile {
            cmd.args(["--profile", p]);
        }
        assert_success(
            "stop",
            &run_bounded(cmd.args(["server", "stop"]), Duration::from_secs(30))?,
        );
    }
    daemons.0.clear();
    Ok(())
}
