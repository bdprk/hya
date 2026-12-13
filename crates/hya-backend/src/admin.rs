//! Admin CLI subcommands: auth, provider, model, session, agent, config, trust, permissions, profile, doctor, completions.
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::{BufRead as _, IsTerminal as _, Read as _, Write as _};
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, bail, ensure};
use clap::Command as ClapCommand;
use hya_api::sdk::{Sdk, SdkError};
use hya_api::v2::{ApprovalScope, PageRequest};
use hya_native_v3_wire::domain::{
    SessionId, permission::PermissionGrantScope, session_archive_event,
};
use serde_json::{Value, json};

use crate::app::config::{
    self, ConfigSource, PermissionRuleScope, PermissionsStore, ProjectTrust, active_config_path,
    load_effective_config, models_path_from_report, profile_path, schema::published_schema,
    validate_models_file,
};
use crate::app::oauth::{self, OAuthLoginOptions};
use crate::app::provider_control::{SavedProviderKey, persist_provider_upsert};
use crate::app::{auth, provider_kinds};
use crate::cli_args::*;
use crate::daemon::{self, Writer};
use crate::jobj;
use crate::provider::{ProviderCatalogSnapshot, ProviderModel};

pub(crate) fn print_json(v: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(v)?);
    Ok(())
}

pub(crate) async fn open_ro_store(db: &str) -> Result<crate::store::SessionStore> {
    crate::store::SessionStore::connect_read_only(db)
        .await
        .with_context(|| format!("open existing database read-only at {db}"))
}

pub(crate) fn write_stdout_ok(bytes: &[u8], ctx: &str) -> Result<()> {
    match std::io::stdout().lock().write_all(bytes) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        Err(e) => Err(e).context(ctx.to_owned()),
    }
}

#[cfg(unix)]
pub(crate) fn read_secret_prompt(prompt: &str, line: &mut String) -> Result<usize> {
    let mut stdin = std::io::stdin().lock();
    let echo = hidden_terminal::EchoOff::new().context("disable terminal echo")?;
    {
        let mut stderr = std::io::stderr().lock();
        write!(stderr, "{prompt}")?;
        stderr.flush()?;
    }
    let read = stdin.read_line(line);
    drop(echo);
    eprintln!();
    Ok(read?)
}

#[cfg(not(unix))]
pub(crate) fn read_secret_prompt(_prompt: &str, _line: &mut String) -> Result<usize> {
    bail!("hidden terminal input is unavailable")
}

#[cfg(unix)]
mod hidden_terminal {
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};

    const SIGNALS: [libc::c_int; 4] = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP, libc::SIGQUIT];
    static LOCKED: AtomicBool = AtomicBool::new(false);
    static mut SAVED: Option<Saved> = None;

    struct Saved {
        termios: libc::termios,
        actions: [Option<libc::sigaction>; SIGNALS.len()],
    }

    impl Saved {
        fn restore(&self) {
            // SAFETY: The terminal settings and dispositions were saved by libc.
            unsafe {
                libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &self.termios);
                for (signal, action) in SIGNALS.into_iter().zip(&self.actions) {
                    if let Some(action) = action {
                        libc::sigaction(signal, action, std::ptr::null_mut());
                    }
                }
            }
        }
    }

    fn with_saved<T>(f: impl FnOnce(&mut Option<Saved>) -> T) -> T {
        // Block cancellation on this thread before taking the lock. A handler
        // on another thread can wait for the terminal transition to finish.
        // SAFETY: The masks are valid for pthread_sigmask, and SAVED is only
        // accessed while holding the lock. The handler uses no Rust locks.
        unsafe {
            let mut mask = std::mem::zeroed();
            let mut previous = std::mem::zeroed();
            libc::sigemptyset(&mut mask);
            for signal in SIGNALS {
                libc::sigaddset(&mut mask, signal);
            }
            libc::pthread_sigmask(libc::SIG_BLOCK, &mask, &mut previous);
            while LOCKED.swap(true, Ordering::Acquire) {
                std::hint::spin_loop();
            }
            let saved = &raw mut SAVED;
            let result = f(&mut *saved);
            LOCKED.store(false, Ordering::Release);
            libc::pthread_sigmask(libc::SIG_SETMASK, &previous, std::ptr::null_mut());
            result
        }
    }

    extern "C" fn cancel(signal: libc::c_int) {
        with_saved(|saved| {
            if let Some(saved) = saved {
                saved.restore();
            }
            // SAFETY: The handler received a valid signal. These calls are
            // async-signal-safe. The original disposition is now installed.
            unsafe {
                let mut mask = std::mem::zeroed();
                libc::sigemptyset(&mut mask);
                libc::sigaddset(&mut mask, signal);
                libc::pthread_sigmask(libc::SIG_UNBLOCK, &mask, std::ptr::null_mut());
                libc::raise(signal);
                libc::_exit(128 + signal);
            }
        });
    }

    pub(super) struct EchoOff;

    impl EchoOff {
        pub(super) fn new() -> io::Result<Self> {
            with_saved(|slot| {
                // SAFETY: All termios and sigaction pointers refer to local
                // storage, and cancel has the ABI of a one-argument handler.
                unsafe {
                    let mut termios = std::mem::zeroed();
                    if libc::tcgetattr(libc::STDIN_FILENO, &mut termios) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    let mut saved = Saved {
                        termios,
                        actions: [None; SIGNALS.len()],
                    };
                    let mut action: libc::sigaction = std::mem::zeroed();
                    action.sa_sigaction = cancel as *const () as libc::sighandler_t;
                    libc::sigfillset(&mut action.sa_mask);
                    for (signal, previous) in SIGNALS.into_iter().zip(&mut saved.actions) {
                        let mut old: libc::sigaction = std::mem::zeroed();
                        let get = libc::sigaction(signal, std::ptr::null(), &mut old);
                        if get == 0 && old.sa_sigaction == libc::SIG_IGN {
                            continue;
                        }
                        if get != 0 || libc::sigaction(signal, &action, &mut old) != 0 {
                            let error = io::Error::last_os_error();
                            saved.restore();
                            return Err(error);
                        }
                        *previous = Some(old);
                    }
                    termios.c_lflag &= !libc::ECHO;
                    if libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &termios) != 0 {
                        let error = io::Error::last_os_error();
                        saved.restore();
                        return Err(error);
                    }
                    *slot = Some(saved);
                    Ok(Self)
                }
            })
        }
    }

    impl Drop for EchoOff {
        fn drop(&mut self) {
            with_saved(|saved| {
                if let Some(saved) = saved.take() {
                    saved.restore();
                }
            });
        }
    }
}

fn ask(q: &str, hidden: bool) -> Result<Option<String>> {
    let (stdin, mut stderr) = (std::io::stdin(), std::io::stderr());
    let mut line = String::new();
    let n = if hidden && stdin.is_terminal() {
        read_secret_prompt(q, &mut line)?
    } else {
        write!(stderr, "{q}")?;
        stderr.flush()?;
        stdin.lock().read_line(&mut line)?
    };
    if n == 0 {
        eprintln!();
        return Ok(None);
    }
    Ok(Some(line.trim().to_owned()))
}

fn ask_req(q: &str, flag: &str, hidden: bool) -> Result<String> {
    ask(q, hidden)?.with_context(|| format!("no answer on stdin; pass {flag}"))
}

fn ask_until<T>(q: &str, flag: &str, mut f: impl FnMut(String) -> Result<T, String>) -> Result<T> {
    loop {
        match f(ask_req(q, flag, false)?) {
            Ok(v) => return Ok(v),
            Err(e) => eprintln!("{e}"),
        }
    }
}

fn confirm(q: &str) -> Result<bool> {
    Ok(ask(&format!("{q} [y/N] "), false)?
        .is_some_and(|a| matches!(a.to_ascii_lowercase().as_str(), "y" | "yes")))
}

fn cwd_or(p: Option<PathBuf>) -> std::io::Result<PathBuf> {
    p.map_or_else(std::env::current_dir, Ok)
}

pub(crate) fn cmd_profile(cmd: ProfileCommand) -> Result<()> {
    let cfg = active_config_path();
    match cmd {
        ProfileCommand::List => {
            for p in config::list_profiles(&cfg)? {
                match p.description {
                    Some(d) => println!("{}\t{d}", p.name),
                    None => println!("{}", p.name),
                }
            }
        }
        ProfileCommand::Show { name } => {
            let p = config::show_profile(&cfg, &name)?;
            println!(
                "# {}\n# Inheritance: {}",
                p.summary.path.display(),
                p.chain.join(" -> ")
            );
            for l in p.summary.description.iter().flat_map(|d| d.lines()) {
                println!("# {l}");
            }
            let mut eff = serde_json::to_value(&p.effective)?;
            redact_config_json(&mut eff);
            print_json(&eff)?;
        }
        ProfileCommand::Create { name } => {
            let p = config::profile_path(&cfg, &name)?;
            if let Some(d) = p.parent() {
                std::fs::create_dir_all(d).with_context(|| format!("create {}", d.display()))?;
            }
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&p)
                .and_then(|mut f| {
                    std::io::Write::write_all(
                        &mut f,
                        b"#:schema https://hya.ed-aisys.com/schema/v3/profile.json\n",
                    )
                })
                .with_context(|| format!("create profile {}", p.display()))?;
            println!("{}", p.display());
        }
    }
    Ok(())
}

pub(crate) async fn cmd_agent(cmd: AgentCommand, rt: &crate::app::RuntimeFlags) -> Result<()> {
    let AgentCommand::List(jf) = cmd;
    let sel = crate::app::builtin_selection_for(rt.bare, rt.bundles.as_deref())?;
    let cat = crate::app::installed_agent_catalog(&sel, rt.pure).await?;
    let mut list = cat.selectable();
    if rt.pure {
        list.retain(|a| matches!(a.origin, crate::engine::AgentOrigin::Builtin));
    }
    list.sort_unstable_by(|a, b| a.stable_id.cmp(b.stable_id));
    let orig = |o: &crate::engine::AgentOrigin| {
        if matches!(o, crate::engine::AgentOrigin::Builtin) {
            "builtin"
        } else {
            "bundle"
        }
    };
    if jf.json {
        let rows: Vec<_> = list
            .iter()
            .map(|a| jobj! { "id": a.stable_id, "mode": a.selector_mode(), "origin": orig(&a.origin), "description": a.description })
            .collect();
        return print_json(&rows);
    }
    let mut out = String::new();
    for a in list {
        let _ = writeln!(
            out,
            "{} ({}) [{}]",
            a.stable_id,
            a.selector_mode(),
            orig(&a.origin)
        );
        if let Some(d) = a.description.filter(|d| !d.is_empty()) {
            let _ = writeln!(out, "  {d}");
        }
    }
    write_stdout_ok(out.as_bytes(), "write agent list")
}

async fn load_catalog(
    db: &str,
    only: Option<&str>,
    refresh: bool,
    bootstrap: bool,
    flags: &crate::app::RuntimeFlags,
) -> Result<std::sync::Arc<ProviderCatalogSnapshot>> {
    if bootstrap {
        config::first_run_config_bootstrap(false)?;
    }
    let refreshed = if refresh && !flags.bare && flags.bundles.is_none() && !flags.pure {
        refresh_through_backend(db, only).await?
    } else {
        None
    };
    let (router, mut catalog, kinds, mut pending) = if bootstrap {
        let rt = crate::app::resolve_runtime(None, flags.clone()).await?;
        (rt.router, rt.catalog, rt.kinds, rt.pending_discovery)
    } else {
        let kinds =
            provider_kinds::load_for_selection(flags.bare, flags.bundles.as_deref(), flags.pure)
                .await?;
        let res =
            config::resolve(config::parse()?.context("models.toml is missing")?, &kinds).await?;
        (res.router, res.catalog, kinds, Vec::new())
    };
    if let Some(ref r) = refreshed {
        pending.retain(|e| !r.contains(&e.provider_id));
    }
    if refresh && refreshed.is_none() {
        let ids = only.map(|id| BTreeSet::from([id.to_owned()]));
        let reb = config::rebuild_providers(
            ids.as_ref(),
            config::DiscoverMode::Always,
            catalog.as_ref(),
            &router,
            &kinds,
        )
        .await?;
        if bootstrap {
            for (pid, d) in &reb.discovery {
                if let Some(e) = d.error_message() {
                    eprintln!("hya: {pid}: model list {}: {e}", d.label());
                }
            }
        }
        catalog = reb.catalog;
    } else if !pending.is_empty() {
        catalog = config::refresh_pending_catalogs(pending, catalog.as_ref(), &router)
            .await?
            .1;
    }
    Ok(catalog)
}

pub(crate) async fn cmd_model_list(
    db: &str,
    provider: Option<String>,
    refresh: bool,
    json: bool,
    flags: &crate::app::RuntimeFlags,
) -> Result<()> {
    let cat = load_catalog(db, provider.as_deref(), refresh, true, flags).await?;
    cmd_models(&cat, provider, json)
}

pub(crate) fn cmd_models(
    catalog: &ProviderCatalogSnapshot,
    provider: Option<String>,
    json: bool,
) -> Result<()> {
    let mut rows: Vec<&ProviderModel> = catalog
        .models()
        .iter()
        .filter(|m| provider.as_deref().is_none_or(|p| m.provider_id == p))
        .collect();
    rows.sort_unstable_by(|a, b| (&a.provider_id, &a.model_id).cmp(&(&b.provider_id, &b.model_id)));
    ensure!(
        !rows.is_empty(),
        "Provider not found: {}",
        provider.unwrap_or_default()
    );
    if json {
        let items: Vec<_> = rows
            .into_iter()
            .map(|m| {
                let mut e = jobj! { "ref": format!("{}/{}", m.provider_id, m.model_id), "id": m.model_id, "provider": m.provider_id, "source": m.source.as_str() };
                if let Some(n) = m.display_name.as_deref() { e["name"] = json!(n); }
                if m.capabilities.max_context > 0 { e["context"] = json!(m.capabilities.max_context); }
                if m.capabilities.max_output > 0 { e["output"] = json!(m.capabilities.max_output); }
                if let Some(c) = m.capabilities.cost { e["cost"] = json!(c); }
                if let Some(r) = m.reasoning { e["reasoning"] = json!(r); }
                e
            })
            .collect();
        return print_json(&items);
    }
    for m in rows {
        println!("{}/{}", m.provider_id, m.model_id);
    }
    Ok(())
}

pub(crate) fn cmd_model_default(model: Option<String>, json: bool) -> Result<()> {
    let cfg = active_config_path();
    let val = match model {
        None => config::parse()?.and_then(|p| p.default_model().map(str::to_owned)),
        Some(v) => {
            let t = v.trim();
            let (base, eff) = t.split_once('#').map_or((t, None), |(b, e)| (b, Some(e)));
            let (p, m) = base.split_once('/').with_context(|| {
                format!(
                    "default model must be `<provider>/<model>` (optionally `#<effort>`), got `{t}`"
                )
            })?;
            ensure!(
                !p.is_empty() && !m.is_empty() && !t.chars().any(char::is_whitespace),
                "default model must be `<provider>/<model>` without whitespace, got `{t}`"
            );
            if let Some(e) = eff {
                crate::provider::ReasoningEffort::parse(e)
                    .with_context(|| format!("invalid reasoning effort `{e}` in `{t}`"))?;
            }
            config::set_default_model(&cfg, t).map_err(anyhow::Error::msg)?;
            if !json {
                println!("Set default_model to `{t}` in {}", cfg.display());
                return Ok(());
            }
            Some(t.to_owned())
        }
    };
    if json {
        print_json(&jobj! { "default_model": val, "config": cfg.display().to_string() })?;
    } else {
        println!("{}", val.as_deref().unwrap_or("(not set)"));
    }
    Ok(())
}

#[derive(serde::Serialize)]
struct SessionRow {
    #[serde(skip_serializing_if = "Option::is_none")]
    profile: Option<String>,
    id: String,
    events: u64,
    started_ms: i64,
    archived_ms: Option<i64>,
    parent: Option<String>,
}

impl SessionRow {
    fn line(&self) -> String {
        format!(
            "{}{}  events={}  started_ms={}{}",
            self.profile
                .as_deref()
                .map_or_else(String::new, |p| format!("{p}  ")),
            self.id,
            self.events,
            self.started_ms,
            self.archived_ms
                .map_or_else(String::new, |ms| format!("  archived_ms={ms}"))
        )
    }
}

/// The rows `hya session list` shows from one database, newest first.
async fn session_rows(db: &str, all: bool, archived: bool) -> Result<Vec<SessionRow>> {
    let store = open_ro_store(db).await?;
    let mut list = store.list_sessions().await?;
    list.sort_by(|a, b| {
        b.started_millis
            .cmp(&a.started_millis)
            .then_with(|| a.session.cmp(&b.session))
    });
    let mut rows = Vec::new();
    for row in list {
        let p = store.read_projection_shared(row.session).await?;
        let arch = p.session.archived_at_millis();
        if if archived {
            arch.is_some()
        } else {
            all || (p.session.parent.is_none() && arch.is_none())
        } {
            rows.push(SessionRow {
                profile: None,
                id: row.session.to_string(),
                events: row.events,
                started_ms: row.started_millis,
                archived_ms: arch,
                parent: p.session.parent.map(|x| x.to_string()),
            });
        }
    }
    Ok(rows)
}

fn print_session_rows(rows: &[SessionRow], json: bool, archived: bool, place: &str) -> Result<()> {
    if json {
        return print_json(&rows);
    }
    if rows.is_empty() {
        let what = if archived {
            "no archived sessions"
        } else {
            "no sessions"
        };
        println!("{what} found in {place}");
    }
    for r in rows {
        println!("{}", r.line());
    }
    Ok(())
}

/// `hya session list --all-profiles`: every profile's database, read-only; profiles that
/// have no database yet are skipped and nothing is created.
pub(crate) async fn cmd_session_list_all_profiles(
    all: bool,
    archived: bool,
    json: bool,
) -> Result<()> {
    let mut rows = Vec::new();
    for (profile, db) in crate::profile_dbs()? {
        if !Path::new(&db)
            .try_exists()
            .with_context(|| format!("check {db}"))?
        {
            continue;
        }
        let found = session_rows(&db, all, archived)
            .await
            .with_context(|| format!("profile {profile}"))?;
        rows.extend(found.into_iter().map(|r| SessionRow {
            profile: Some(profile.clone()),
            ..r
        }));
    }
    rows.sort_by(|a, b| (b.started_ms, &a.profile, &a.id).cmp(&(a.started_ms, &b.profile, &b.id)));
    print_session_rows(&rows, json, archived, "any profile")
}

pub(crate) async fn cmd_session(db: String, cmd: SessionCommand) -> Result<()> {
    match cmd {
        SessionCommand::List {
            all,
            archived,
            all_profiles: _,
            json,
        } => print_session_rows(
            &session_rows(&db, all, archived).await?,
            json,
            archived,
            &db,
        )?,
        SessionCommand::Archive { ref id } | SessionCommand::Unarchive { ref id } => {
            let archived = matches!(cmd, SessionCommand::Archive { .. });
            let session: SessionId = id
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid session id: {id}"))?;
            match daemon::claim(&db, "session").await? {
                Writer::Server(srv) => {
                    let req = hya_api::v2::UpdateSessionRequest {
                        session: session.to_string(),
                        archived: Some(archived),
                        ..Default::default()
                    };
                    Sdk::for_local_daemon(srv.url.trim_end_matches('/'), "")?
                        .update_session(req)
                        .await
                        .map_err(|e| match e {
                            SdkError::Api { message, .. } => {
                                anyhow::anyhow!("{message}: {session}")
                            }
                            e => anyhow::Error::new(e)
                                .context(format!("reach the hya server at {}", srv.url)),
                        })?;
                }
                Writer::Direct(store) => {
                    let mut sigs = crate::headless::StopSignals::install()?;
                    let work = async {
                        store.claim_runtime_owner(crate::store::OwnerRunId::new())?;
                        let proj = store.read_projection_shared(session).await?;
                        let now = i64::try_from(daemon::unix_ms()).unwrap_or(i64::MAX);
                        let ev = session_archive_event(&proj, archived, now);
                        drop(proj);
                        if let Some(e) = ev.map_err(|e| anyhow::anyhow!("{e}: {session}"))? {
                            store.append_event(session, &e).await?;
                        }
                        Ok::<(), anyhow::Error>(())
                    };
                    let (out, stop) = tokio::select! { o = work => (o, None), s = sigs.recv() => (Ok(()), Some(s)) };
                    sigs.drain_store_on_exit(&store, stop.is_some()).await;
                    crate::headless::exit_if_stopped(stop);
                    out?;
                }
            }
            println!(
                "{} {session}",
                if archived { "archived" } else { "unarchived" }
            );
        }
        SessionCommand::Events { id } => {
            let mut out = String::new();
            for env in open_ro_store(&db).await?.replay(id.parse()?).await? {
                out.push_str(&serde_json::to_string(&env)?);
                out.push('\n');
            }
            write_stdout_ok(out.as_bytes(), "write envelope")?;
        }
    }
    Ok(())
}

pub(crate) fn cmd_config_schema(kind: &str, output: Option<PathBuf>) -> Result<()> {
    let s = published_schema(kind).context("unknown configuration schema")?;
    match output {
        Some(p) => std::fs::write(&p, s)?,
        None => print!("{s}"),
    }
    Ok(())
}

async fn registered_roots(db: &str, dir: Option<PathBuf>) -> Result<Vec<PathBuf>> {
    let dir = match dir {
        Some(d) => d.canonicalize()?,
        None => std::env::current_dir()?,
    };
    if db == ":memory:"
        || (!db.starts_with("file:")
            && !db.starts_with("sqlite:")
            && !Path::new(db).try_exists()?)
    {
        return Ok(Vec::new());
    }
    let proj =
        crate::engine::catalog_scope::resolve_project(&open_ro_store(db).await?, &dir).await?;
    Ok(proj
        .map(|p| p.roots.into_iter().map(PathBuf::from).collect())
        .unwrap_or_default())
}

pub(crate) fn redact_config_json(eff: &mut Value) {
    if let Some(bs) = eff.get_mut("bundles").and_then(Value::as_object_mut) {
        for (id, v) in bs {
            if id != "builtin" {
                redact_val(v, true);
            }
        }
    }
    if let Some(ps) = eff.get_mut("plugins").and_then(Value::as_object_mut) {
        for p in ps.values_mut() {
            if let Some(c) = p.get_mut("config") {
                redact_val(c, true);
            }
        }
    }
    redact_val(eff, false);
}

fn redact_val(v: &mut Value, sens: bool) {
    const KEYS: &[&str] = &[
        "apikey",
        "token",
        "secret",
        "password",
        "authorization",
        "credential",
        "privatekey",
        "cookie",
    ];
    match v {
        Value::Object(t) => {
            for (k, val) in t {
                let n = k.to_ascii_lowercase().replace(['-', '_'], "");
                let sec = n != "tokenaccounting"
                    && (KEYS.iter().any(|w| n.contains(w))
                        || matches!(
                            n.as_str(),
                            "key" | "env" | "headers" | "command" | "url" | "baseurl"
                        ));
                redact_val(val, sens || sec);
            }
        }
        Value::Array(xs) => xs.iter_mut().for_each(|x| redact_val(x, sens)),
        Value::String(s)
            if s.strip_prefix("{env:")
                .and_then(|n| n.strip_suffix('}'))
                .is_some_and(|n| {
                    !n.is_empty() && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                }) => {}
        _ if sens => *v = json!("<redacted>"),
        _ => {}
    }
}

pub(crate) async fn cmd_config(
    cmd: ConfigCommand,
    db: Result<String>,
    model: Option<String>,
    bare: bool,
    bundles: Option<&str>,
    yolo: bool,
) -> Result<()> {
    let paths = crate::version::paths::HyaPaths::from_env();
    let state = paths
        .state_dir
        .as_deref()
        .unwrap_or(Path::new(".local/state/hya"));
    // An unknown profile or broken config.toml is what `config validate` reports.
    let db = db.map(crate::absolute_db);
    let cfg = active_config_path();
    let tui = crate::env_path("HYA_TUI_TOML")
        .or_else(|| crate::env_path("HYA_TUI_CONFIG").map(|p| p.with_file_name("tui.toml")))
        .unwrap_or_else(|| {
            paths
                .config_dir
                .as_deref()
                .unwrap_or(Path::new(".config/hya"))
                .join("tui.toml")
        });
    let load = async |dir, show| -> Result<_> {
        let db = db.as_deref().map_err(|e| anyhow::anyhow!("{e:#}"))?;
        let roots = registered_roots(db, dir).await?;
        let r = (|| {
            let pol = PermissionsStore::open(config::active_permissions_path()?)?;
            load_effective_config(
                &cfg,
                &config::runtime_roots_trust(&pol.snapshot(), &roots).trusted_all_roots,
            )
        })();
        let rep = if show {
            r.map_err(|_| {
                anyhow::anyhow!(
                    "invalid configuration for {}; run hya config validate for diagnostics",
                    cfg.display()
                )
            })?
        } else {
            r?
        };
        Ok((rep, roots))
    };
    match cmd {
        ConfigCommand::Schema { .. } => unreachable!(),
        ConfigCommand::Validate { dir, json } => {
            let res = async {
                config::validate_base_config(&cfg)?;
                let (rep, _) = load(dir, false).await?;
                rep.validate(&cfg)?;
                validate_models_file(&models_path_from_report(&cfg, &rep))?;
                config::validate_tui_file(&tui)
            }
            .await;
            match res {
                Ok(()) if json => println!("{}", json!({"ok": true})),
                Ok(()) => println!("Configuration OK"),
                Err(e) if json => {
                    println!("{}", json!({"ok": false, "error": format!("{e:#}")}));
                    std::process::exit(1);
                }
                Err(e) => return Err(e),
            }
        }
        ConfigCommand::Show { effective, json } => {
            let (mut rep, _) = load(None, true).await?;
            rep.apply_cli(model, bare, bundles, yolo)
                .map_err(|_| anyhow::anyhow!("invalid CLI configuration override"))?;
            let mut eff = serde_json::to_value(rep.table)?;
            redact_config_json(&mut eff);
            let prov: Vec<_> = rep
                .provenance
                .into_iter()
                .map(|(k, ss)| {
                    let ss: Vec<_> = ss
                        .iter()
                        .map(|s| match s {
                            ConfigSource::Default => "default".into(),
                            ConfigSource::Env(n) => format!("env:{n}"),
                            ConfigSource::Cli(f) => format!("cli:{f}"),
                            ConfigSource::Profile { path, .. }
                            | ConfigSource::BaseConfig(path)
                            | ConfigSource::ProjectShared(path)
                            | ConfigSource::ProjectLocal(path)
                            | ConfigSource::ExternalBundle(path)
                            | ConfigSource::Policy(path) => path.display().to_string(),
                        })
                        .collect();
                    (k, ss)
                })
                .collect();
            if json {
                let p: Vec<_> = prov
                    .into_iter()
                    .map(|(k, s)| jobj! { "key": k, "sources": s })
                    .collect();
                print_json(&jobj! { "effective": eff, "provenance": p })?;
            } else {
                print_json(&eff)?;
                if effective {
                    for (k, s) in prov {
                        println!("# {}: {}", k.join("."), s.join(" -> "));
                    }
                }
            }
        }
        ConfigCommand::Paths(jf) => {
            let (rep, roots) = load(None, false).await?;
            let (ap, root) = (rep.settings.active_profile(), roots.first());
            let prof_state = crate::profile_state_dir(state, &config::state_profile()?);
            let tui_st = crate::env_path("HYA_TUI_STATE")
                .or_else(|| crate::env_path("HYA_TUI_CONFIG"))
                .unwrap_or_else(|| prof_state.join("tui-state.json"));
            let vals = jobj! {
                "hya_home": crate::env_path("HYA_HOME"), "config_dir": paths.config_dir, "data_dir": paths.data_dir,
                "state_dir": state, "profile_state_dir": prof_state, "cache_dir": paths.cache_dir, "config_file": cfg,
                "models_file": models_path_from_report(&cfg, &rep), "permissions_file": config::permissions_path_from_report(&cfg, &rep),
                "profiles_dir": cfg.with_file_name("profiles"), "active_profile": ap, "active_profile_file": profile_path(&cfg, ap)?,
                "auth_file": auth::auth_file_path(), "tui_config_file": tui, "tui_state_file": tui_st,
                "models_registry_cache": paths.cache_dir.as_ref().map(|p| p.join("models-registry.json")),
                "models_discovered_dir": paths.cache_dir.as_ref().map(|p| p.join("models-discovered")),
                "db_file": db?, "project_root": root,
                "project_config_file": root.map(|p| p.join(".hya/config.toml")),
                "project_local_config_file": root.map(|p| p.join(".hya/config.local.toml")),
            };
            if jf.json {
                print_json(&vals)?;
            } else if let Some(o) = vals.as_object() {
                for (k, v) in o {
                    if let Some(s) = v.as_str() {
                        println!("{k} = {s}");
                    }
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn preflight_trust(dir: &Path, cli_trust: Option<ProjectTrust>) -> Result<()> {
    preflight_trust_at(&active_config_path(), dir, cli_trust)
}

pub(crate) fn preflight_trust_at(
    config_path: &Path,
    dir: &Path,
    cli_trust: Option<ProjectTrust>,
) -> Result<()> {
    let v = config::inspect_project_trust(config_path, dir)?;
    ensure!(
        v.trust != Some(ProjectTrust::None),
        "project {} is blocked by permissions.toml; run `hya trust <path> limited|all` to allow opening",
        v.canonical_path.display()
    );
    if v.trust.is_none() && cli_trust != Some(ProjectTrust::All) && !v.detected_artifacts.is_empty()
    {
        eprintln!(
            "hya: project trust is undecided; opening in limited mode (see `hya trust --help`)"
        );
    }
    Ok(())
}

pub(crate) fn cmd_trust(cmd: TrustCommand) -> Result<()> {
    let cfg = active_config_path();
    let (level, path) = match cmd {
        TrustCommand::Set { level, path } => (level.into(), path),
        TrustCommand::All { path } => (ProjectTrust::All, path),
        TrustCommand::Limited { path } => (ProjectTrust::Limited, path),
        TrustCommand::None { path } => (ProjectTrust::None, path),
        TrustCommand::PathFirst(args) => {
            let [path, level] = args.as_slice() else {
                bail!("expected hya trust <path> <none|limited|all>")
            };
            (
                level
                    .to_str()
                    .and_then(ProjectTrust::parse)
                    .context("trust must be none, limited, or all")?,
                Some(path.into()),
            )
        }
        TrustCommand::Show { path } => {
            let v = config::inspect_project_trust(&cfg, &cwd_or(path)?)?;
            println!(
                "{}: {}",
                v.canonical_path.display(),
                v.trust.map_or("undecided", |t| t.as_str())
            );
            v.detected_artifacts.iter().for_each(|a| println!("  {a}"));
            return Ok(());
        }
        TrustCommand::List(jf) => {
            let rows = config::list_project_trusts(&cfg)?;
            if jf.json {
                let items: Vec<_> = rows
                    .into_iter()
                    .map(|(p, t)| jobj! { "path": p, "trust": t })
                    .collect();
                print_json(&items)?;
            } else {
                for (p, t) in rows {
                    println!("{t}\t{}", p.display());
                }
            }
            return Ok(());
        }
    };
    let canon = config::inspect_project_trust(&cfg, &cwd_or(path)?)?.canonical_path;
    config::set_project_trust(&cfg, &canon, level)?;
    println!("{}: {level}", canon.display());
    Ok(())
}

pub(crate) async fn cmd_permissions(cmd: PermissionsCommand, db: &str) -> Result<()> {
    let cfg = active_config_path();
    match cmd {
        PermissionsCommand::Show {
            dir,
            json,
            session,
            backend,
        } => {
            let dir = cwd_or(dir)?;
            let exp = match (session, backend.as_deref()) {
                (Some(s), Some(u)) => live_grants(&Sdk::new(u, ""), s).await?,
                _ => None,
            };
            let view = config::inspect_project_trust(&cfg, &dir)?;
            let rr = registered_roots(db, Some(dir)).await;
            let mut roots = if exp.is_some() {
                rr.unwrap_or_default()
            } else {
                rr?
            };
            let perms = PermissionsStore::open(config::active_permissions_path()?)?.snapshot();
            let reg = !roots.is_empty();
            if !reg {
                roots.push(view.canonical_path.clone());
            }
            let trust = config::effective_roots_trust(&perms, &roots);
            let eff_trust = if trust.has_blocked || view.trust == Some(ProjectTrust::None) {
                ProjectTrust::None
            } else if crate::engine::catalog_scope::trusted_workdir(
                &view.canonical_path,
                &roots,
                &trust.trusted_all_roots,
            ) {
                ProjectTrust::All
            } else {
                ProjectTrust::Limited
            };
            let tr = if reg && eff_trust != ProjectTrust::None {
                trust.trusted_all_roots.as_slice()
            } else {
                &[]
            };
            let spec = config::effective_permission_spec(
                &perms,
                load_effective_config(&cfg, tr)?
                    .settings
                    .permission_preset(),
                &roots,
                None,
            )?;
            let mut vals = jobj! { "default_mode": spec.default_mode.as_str(), "bypass_ignores_deny": spec.bypass_ignores_deny, "allow": spec.allow, "ask": spec.ask, "deny": spec.deny, "additional_directories": spec.additional_directories, "trust": eff_trust };
            if let Some(s) = session {
                let grants = match exp {
                    Some(g) => g,
                    None if backend.is_none() => match daemon::running(db).await {
                        Some(d) => {
                            match live_grants(&Sdk::for_local_daemon(d.url, "")?, s).await? {
                                Some(g) => g,
                                None => offline_grants(db, s).await?,
                            }
                        }
                        None => offline_grants(db, s).await?,
                    },
                    None => offline_grants(db, s).await?,
                };
                vals["active_grants"] = Value::Array(grants);
            }
            if json {
                print_json(&vals)?;
            } else if let Some(o) = vals.as_object() {
                for (k, v) in o {
                    println!("{k} = {v}");
                }
            }
        }
        PermissionsCommand::List(jf) => {
            let rows = config::list_permission_rules(&cfg)?;
            let sc = |s: &PermissionRuleScope| match s {
                PermissionRuleScope::Global => "global".into(),
                PermissionRuleScope::Project(p) => p.to_string_lossy().into_owned(),
            };
            if jf.json {
                let items: Vec<_> = rows.iter().map(|r| jobj! { "id": r.id, "scope": sc(&r.scope), "bucket": r.bucket.as_str(), "rule": r.rule }).collect();
                print_json(&items)?;
            } else {
                for r in &rows {
                    println!(
                        "{}\t{}\t{}\t{}",
                        r.id,
                        sc(&r.scope),
                        r.bucket.as_str(),
                        r.rule
                    );
                }
            }
        }
        PermissionsCommand::Add {
            bucket,
            rule,
            project,
        } => {
            config::add_permission_rule(&cfg, project.as_deref(), bucket.into(), &rule)?;
        }
        PermissionsCommand::Revoke {
            id_or_rule,
            project,
        } => {
            let removed = if let Some(r) = config::list_permission_rules(&cfg)?
                .into_iter()
                .find(|r| r.id == id_or_rule)
            {
                let root = match &r.scope {
                    PermissionRuleScope::Global => None,
                    PermissionRuleScope::Project(p) => Some(p.as_path()),
                };
                if let Some(p) = project {
                    ensure!(
                        root == Some(
                            config::inspect_project_trust(&cfg, &p)?
                                .canonical_path
                                .as_path()
                        ),
                        "permission rule is outside the selected Project scope"
                    );
                }
                r.remove(&cfg)?
            } else {
                config::remove_permission_rule(&cfg, project.as_deref(), None, &id_or_rule)?
            };
            ensure!(removed, "permission rule not found: {id_or_rule}");
        }
    }
    Ok(())
}

async fn live_grants(sdk: &Sdk, session: SessionId) -> Result<Option<Vec<Value>>> {
    let (sid, mut page, mut out) = (session.to_string(), PageRequest::default(), Vec::new());
    let mut resp = match sdk.list_session_grants(&sid, &page).await {
        Ok(r) => r,
        Err(SdkError::Http(e)) if e.is_connect() => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    loop {
        for g in resp.grants {
            let sc = match g.scope() {
                ApprovalScope::Step => "step",
                ApprovalScope::Turn => "turn",
                ApprovalScope::Session => "session",
                ApprovalScope::Call => "call",
                ApprovalScope::Always => "always",
                ApprovalScope::Unspecified => "unspecified",
            };
            out.push(jobj! { "id": g.id, "session": g.session, "tool_or_effect": g.tool_or_effect, "pattern": g.pattern, "scope": sc, "remaining_budget": g.remaining_budget });
        }
        let Some(info) = resp.page.filter(|i| i.has_more) else {
            return Ok(Some(out));
        };
        page.cursor = info.next_cursor;
        resp = sdk.list_session_grants(&sid, &page).await?;
    }
}

async fn offline_grants(db: &str, session: SessionId) -> Result<Vec<Value>> {
    let sid = session.to_string();
    Ok(open_ro_store(db).await?.with_projection(session, |p| {
        p.session.active_grants.values().filter_map(|g| {
            let sc = match g.scope {
                PermissionGrantScope::Step => "step", PermissionGrantScope::Turn => "turn", PermissionGrantScope::Session => "session",
                PermissionGrantScope::Call | PermissionGrantScope::Always => return None,
            };
            let tool = g.binding.as_ref().and_then(|b| b.selector.get("tool"));
            Some(jobj! { "id": g.id, "session": sid, "tool_or_effect": tool, "pattern": g.pattern, "scope": sc, "remaining_budget": g.budget })
        }).collect()
    }).await?)
}

pub(crate) async fn cmd_doctor(
    db: Result<String>,
    flags: &crate::app::RuntimeFlags,
    json: bool,
) -> Result<i32> {
    let cfg = active_config_path();
    let c_cfg = match config::parse() {
        Ok(Some(p)) => (
            true,
            format!(
                "{} ({} provider(s), default_model={})",
                cfg.display(),
                p.provider_count(),
                p.default_model().unwrap_or("(unset)")
            ),
            None,
        ),
        Ok(None) => (
            true,
            format!("{} (not created yet; defaults active)", cfg.display()),
            Some("run `hya provider add` to configure a model provider"),
        ),
        Err(e) => (
            false,
            format!("{}: {e}", cfg.display()),
            Some("fix TOML syntax or schema errors in config.toml"),
        ),
    };
    let c_auth = match auth::auth_dir() {
        None => (
            false,
            "no data directory (HYA_HOME / XDG_DATA_HOME / HOME unset)".into(),
            None,
        ),
        Some(dir) => match oauth::oauth_status_in(&dir, None) {
            Err(e) => (
                false,
                format!("failed to inspect {}: {e}", dir.display()),
                None,
            ),
            Ok(sts) => {
                let exp: Vec<_> = sts
                    .iter()
                    .filter(|s| s.expired)
                    .map(|s| s.provider.as_str())
                    .collect();
                if exp.is_empty() {
                    (
                        true,
                        format!("{} saved credential(s) in {}", sts.len(), dir.display()),
                        None,
                    )
                } else {
                    (
                        false,
                        format!("expired OAuth credential(s): {}", exp.join(", ")),
                        Some("re-authenticate with `hya auth login <provider> --oauth <type>`"),
                    )
                }
            }
        },
    };
    let c_bun = match crate::app::builtin_selection_for(flags.bare, flags.bundles.as_deref()) {
        Err(e) => (false, format!("invalid bundle selection: {e}"), None),
        Ok(sel) => {
            let mode = if flags.bare || sel.is_bare() {
                "bare"
            } else {
                "installed"
            };
            match crate::app::cli_resolution_for(flags.bare, flags.bundles.as_deref(), flags.pure)
                .await
            {
                Ok(resolution) => {
                    let mut detail = format!(
                        "{mode} bundle mode, {} CLI contribution(s)",
                        resolution.active.len()
                    );
                    let hint = if resolution.inactive.is_empty() {
                        None
                    } else {
                        let reasons = resolution
                            .inactive
                            .iter()
                            .map(|(entry, unmet)| format!("{}: {unmet}", entry.bundle_id))
                            .collect::<Vec<_>>();
                        detail.push_str(&format!(
                            "; {} inactive bundle(s) ({})",
                            reasons.len(),
                            reasons.join(", ")
                        ));
                        Some(
                            "run `hya bundle list` or `hya bundle install` to resolve missing prerequisites",
                        )
                    };
                    (true, detail, hint)
                }
                Err(e) => (
                    false,
                    format!("bundle CLI resolution failed: {e}"),
                    Some("run `hya bundle list` to inspect installed bundles"),
                ),
            }
        }
    };
    let c_dm = match &db {
        Err(e) => (
            false,
            format!("{e:#}"),
            Some("fix `profile` in config.toml, or create the profile with `hya profile create`"),
        ),
        Ok(db) => match daemon::running(db).await {
            Some(f) => (
                true,
                format!(
                    "running pid {} at {} (v{}, db {db})",
                    f.pid, f.url, f.version
                ),
                None,
            ),
            None => (
                true,
                format!("stopped for {db}"),
                Some("start with `hya server start` or launch bare `hya`"),
            ),
        },
    };
    let c_fe = match crate::frontend::check_bun(crate::app::plugins::find_bun()) {
        Ok(p) => (true, format!("Bun available at {}", p.display()), None),
        Err(r) => (
            true,
            format!("Bun unavailable ({r})"),
            Some(
                "interactive `hya` needs Bun; headless `hya exec` and `hya server` work without it",
            ),
        ),
    };
    let checks = [
        ("config", c_cfg),
        ("auth", c_auth),
        ("bundles", c_bun),
        ("daemon", c_dm),
        ("frontend", c_fe),
    ];
    let healthy = checks.iter().all(|(_, c)| c.0);
    if json {
        let cs: Vec<_> = checks
            .into_iter()
            .map(|(n, (ok, d, h))| {
                let mut o = jobj! { "name": n, "ok": ok, "detail": d };
                if let Some(h) = h {
                    o["hint"] = json!(h);
                }
                o
            })
            .collect();
        print_json(
            &jobj! { "version": crate::version::VERSION, "healthy": healthy, "checks": cs },
        )?;
    } else {
        println!("hya doctor (v{})", crate::version::VERSION);
        for (n, (ok, d, h)) in checks {
            println!("  [{}] {:<10} {d}", if ok { "ok  " } else { "FAIL" }, n);
            if let Some(h) = h {
                println!("         hint: {h}");
            }
        }
    }
    Ok(i32::from(!healthy))
}

pub(crate) fn render_completions(shell: CompletionShell, root: &ClapCommand) -> String {
    fn vis(c: &ClapCommand) -> Vec<&ClapCommand> {
        c.get_subcommands()
            .filter(|s| !s.is_hide_set() && s.get_name() != "help")
            .collect()
    }
    fn collect<'a>(c: &'a ClapCommand, p: &[&str], out: &mut Vec<(Vec<String>, &'a ClapCommand)>) {
        out.push((p.iter().map(|s| (*s).to_owned()).collect(), c));
        for s in vis(c) {
            let mut n = p.to_vec();
            n.push(s.get_name());
            collect(s, &n, out);
        }
    }
    let flags = |c: &ClapCommand| {
        let mut f: Vec<_> = c
            .get_arguments()
            .filter(|a| !a.is_hide_set())
            .flat_map(|a| {
                a.get_long()
                    .map(|l| format!("--{l}"))
                    .into_iter()
                    .chain(a.get_short().map(|s| format!("-{s}")))
            })
            .chain(["--help".into()])
            .collect();
        f.sort_unstable();
        f.dedup();
        f
    };
    let esc = |s: &str| s.replace('\'', "'\\''");
    let (bin, mut nodes, mut out) = (root.get_name(), Vec::new(), String::new());
    collect(root, &[], &mut nodes);
    match shell {
        CompletionShell::Bash => {
            let _ = writeln!(
                out,
                "# bash completion for {bin}\n_{bin}_completions() {{\n    local cur=\"${{COMP_WORDS[COMP_CWORD]}}\" path=\"\" w\n    for ((i=1; i<COMP_CWORD; i++)); do w=\"${{COMP_WORDS[i]}}\"; [[ \"$w\" == -* ]] && continue; path=\"${{path:+$path }}$w\"; done\n    case \"$path\" in"
            );
            for (p, c) in &nodes {
                let w: Vec<_> = vis(c)
                    .into_iter()
                    .map(|s| s.get_name().to_owned())
                    .chain(flags(c))
                    .collect();
                let _ = writeln!(
                    out,
                    "        \"{}\") COMPREPLY=( $(compgen -W \"{}\" -- \"$cur\") ) ;;",
                    p.join(" "),
                    w.join(" ")
                );
            }
            let _ = writeln!(
                out,
                "        *) COMPREPLY=() ;;\n    esac\n}}\ncomplete -F _{bin}_completions {bin}"
            );
        }
        CompletionShell::Zsh => {
            let _ = writeln!(
                out,
                "#compdef {bin}\n_{bin}() {{\n    local -a subcmds opts; local path=\"\" i w\n    for ((i=2; i<CURRENT; i++)); do w=\"${{words[i]}}\"; [[ \"$w\" == -* ]] && continue; path=\"${{path:+$path }}$w\"; done\n    case \"$path\" in"
            );
            for (p, c) in &nodes {
                let subs: Vec<_> = vis(c)
                    .into_iter()
                    .map(|s| {
                        format!(
                            "'{}:{}'",
                            s.get_name(),
                            esc(&s
                                .get_about()
                                .map(|a| a.to_string())
                                .unwrap_or_default()
                                .replace(':', "\\:"))
                        )
                    })
                    .collect();
                let fls: Vec<_> = flags(c).into_iter().map(|f| format!("'{f}'")).collect();
                let _ = writeln!(out, "        '{}')", p.join(" "));
                if !subs.is_empty() {
                    let _ = writeln!(
                        out,
                        "            subcmds=({}); _describe 'command' subcmds",
                        subs.join(" ")
                    );
                }
                if !fls.is_empty() {
                    let _ = writeln!(
                        out,
                        "            opts=({}); _arguments $opts",
                        fls.join(" ")
                    );
                }
                let _ = writeln!(out, "            ;;");
            }
            let _ = writeln!(out, "    esac\n}}\ncompdef _{bin} {bin}");
        }
        CompletionShell::Fish => {
            let _ = writeln!(out, "# fish completion for {bin}");
            for (p, c) in &nodes {
                let cond = if p.is_empty() {
                    "__fish_use_subcommand".into()
                } else {
                    let mut parts: Vec<_> = p
                        .iter()
                        .map(|s| format!("__fish_seen_subcommand_from {s}"))
                        .collect();
                    let ch: Vec<_> = vis(c).into_iter().map(ClapCommand::get_name).collect();
                    if !ch.is_empty() {
                        parts.push(format!("not __fish_seen_subcommand_from {}", ch.join(" ")));
                    }
                    parts.join("; and ")
                };
                for s in vis(c) {
                    let _ = writeln!(
                        out,
                        "complete -c {bin} -f -n '{cond}' -a '{}' -d '{}'",
                        s.get_name(),
                        esc(&s.get_about().map(|a| a.to_string()).unwrap_or_default())
                    );
                }
                for a in c.get_arguments().filter(|a| !a.is_hide_set()) {
                    let mut l = format!("complete -c {bin} -n '{cond}'");
                    if let Some(long) = a.get_long() {
                        let _ = write!(l, " -l {long}");
                    }
                    if let Some(sh) = a.get_short() {
                        let _ = write!(l, " -s {sh}");
                    }
                    if let Some(h) = a
                        .get_help()
                        .map(|h| h.to_string())
                        .filter(|h| !h.is_empty())
                    {
                        let _ = write!(l, " -d '{}'", esc(&h));
                    }
                    let _ = writeln!(out, "{l}");
                }
            }
        }
        CompletionShell::Powershell => {
            let _ = writeln!(
                out,
                "# PowerShell completion for {bin}\nRegister-ArgumentCompleter -Native -CommandName '{bin}' -ScriptBlock {{\n    param($w, $ast, $pos)\n    $path = ($ast.CommandElements | Select-Object -Skip 1 | ForEach-Object {{ $_.Extent.Text }} | Where-Object {{ $_ -notlike '-*' -and $_ -ne $w }}) -join ' '\n    $cands = switch ($path) {{"
            );
            for (p, c) in &nodes {
                let w: Vec<_> = vis(c)
                    .into_iter()
                    .map(|s| format!("'{}'", s.get_name()))
                    .chain(flags(c).into_iter().map(|f| format!("'{f}'")))
                    .collect();
                let _ = writeln!(out, "        '{}' {{ @({}) }}", p.join(" "), w.join(", "));
            }
            let _ = writeln!(
                out,
                "        default {{ @() }}\n    }}\n    $cands | Where-Object {{ $_ -like \"$w*\" }} | ForEach-Object {{ [System.Management.Automation.CompletionResult]::new($_, $_, 'ParameterValue', $_) }}\n}}"
            );
        }
    }
    out
}

fn cred_label(c: &auth::AuthCredential) -> String {
    let (ot, id, st) = match c {
        auth::AuthCredential::OAuth(o) => (
            &o.oauth_type,
            o.id_token
                .as_deref()
                .and_then(oauth::id_token_email)
                .or_else(|| o.account_id.clone()),
            "",
        ),
        auth::AuthCredential::SignedOut(a) => (
            &a.oauth_type,
            a.email.clone().or_else(|| a.account_id.clone()),
            ", signed out",
        ),
        auth::AuthCredential::Api { .. } => return "api key".into(),
    };
    match id {
        Some(a) => format!("oauth {ot}, {a}{st}"),
        None => format!("oauth {ot}{st}"),
    }
}
fn account_choices(p: &str, accs: &[auth::SavedAccount]) -> String {
    let s: Vec<_> = accs
        .iter()
        .map(|a| match &a.label {
            Some(lbl) => format!("{} [{lbl}] ({})", a.id, cred_label(&a.credential)),
            None => format!("{} ({})", a.id, cred_label(&a.credential)),
        })
        .collect();
    format!("{} (`hya auth logout {p} <id>`)", s.join(", "))
}
fn read_stdin_key(non_empty: bool) -> Result<String> {
    let mut b = String::new();
    std::io::stdin().read_to_string(&mut b)?;
    let t = b.trim().to_owned();
    ensure!(!non_empty || !t.is_empty(), "empty API key on stdin");
    Ok(t)
}
fn provider_auth_label(id: &str, inline_api_key: bool, json: bool) -> Result<&'static str> {
    let (a, b) = match auth::load_credential(id)? {
        Some(c) if !c.signed_in() => ("signed_out", "signed out"),
        Some(c) if c.oauth().is_some() => ("oauth", "oauth"),
        Some(_) => ("saved_key", "saved key"),
        None if inline_api_key => ("config_api_key", "config api_key"),
        None => ("none", "no key"),
    };
    Ok(if json { a } else { b })
}

pub(crate) fn oauth_login_summary(r: &oauth::OAuthLoginResult) -> String {
    let provider_url = r
        .provider_base_url
        .as_ref()
        .map_or_else(String::new, |url| format!(" (base_url: {url})"));
    format!(
        "Saved OAuth credentials for provider '{}' ({}) as account {}, now active.\n  auth:   {}\n  config: {}{provider_url}\n  endpoint: {} (kind: {})",
        r.provider,
        r.oauth_type,
        r.account,
        r.auth_path.display(),
        r.config_path.display(),
        r.endpoint,
        r.kind,
    )
}

pub(crate) async fn cmd_acp_login(
    provider: String,
    api_key_stdin: bool,
    db: &str,
    flags: &crate::app::RuntimeFlags,
) -> Result<()> {
    let mut oauth_type = None;
    if !api_key_stdin && std::io::stdin().is_terminal() {
        let declaration = config::provider_declarations()?
            .into_iter()
            .find(|d| d.id == provider);
        if let Some(d) = declaration {
            let kinds = provider_kinds::load_for_selection(
                flags.bare,
                flags.bundles.as_deref(),
                flags.pure,
            )
            .await?;
            if let Some(protocol) = kinds.protocol(&d.kind) {
                oauth_type = kinds
                    .oauth_types()
                    .find(|t| {
                        kinds
                            .oauth_kind(t)
                            .is_some_and(|k| k.protocol.kind() == protocol.kind())
                    })
                    .map(str::to_owned);
            }
        }
    }
    cmd_auth(
        AuthCommand::Login {
            provider,
            oauth_type,
            account: None,
            new_account: false,
            label: None,
            loopback: false,
            no_browser: false,
            browser: false,
            register_model: None,
            base_url: None,
            api_key_stdin,
        },
        db,
        flags,
    )
    .await
}

pub(crate) async fn cmd_auth(
    cmd: AuthCommand,
    db: &str,
    flags: &crate::app::RuntimeFlags,
) -> Result<()> {
    let sync_if = |p: String| async move {
        if config::provider_declarations()?.iter().any(|d| d.id == p) {
            sync_running_backend(db, &p, true).await;
        }
        anyhow::Ok(())
    };
    match cmd {
        AuthCommand::Login {
            provider,
            oauth_type: Some(ot),
            account,
            new_account,
            label,
            loopback,
            no_browser,
            browser,
            register_model,
            base_url,
            ..
        } => {
            let kinds = provider_kinds::load_for_selection(
                flags.bare,
                flags.bundles.as_deref(),
                flags.pure,
            )
            .await?;
            let opts = OAuthLoginOptions {
                provider,
                oauth_type: ot.trim().into(),
                account,
                new_account,
                label,
                loopback,
                browser: (browser || no_browser).then_some(browser),
                model: register_model,
                base_url,
                proxy: None,
                auth_dir: None,
                config_path: None,
                timeout: std::time::Duration::from_secs(600),
                interaction: std::sync::Arc::new(crate::provider::login::TerminalLoginInteraction),
            };
            let r = oauth::login(opts, &kinds)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            println!("{}", oauth_login_summary(&r));
            if r.models_from_catalog {
                println!(
                    "  catalog preview: {} models (preferred {}/{})",
                    r.models.len(),
                    r.provider,
                    r.model
                );
                r.models.iter().for_each(|id| println!("    - {id}"));
            } else {
                println!("  models: discovered on next startup; no guessed model was written");
            }
            sync_running_backend(db, &r.provider, true).await;
        }
        AuthCommand::Login {
            provider,
            oauth_type: None,
            new_account,
            label,
            base_url,
            api_key_stdin,
            ..
        } => {
            ensure!(
                crate::provider::valid_provider_id(&provider),
                "invalid provider id `{provider}`: use letters, digits, `-`, or `_`"
            );
            if let Some(ref lbl) = label {
                auth::validate_account_label(lbl)?;
            }
            if let Some(ref url) = base_url {
                config::validate_base_url(url).map_err(anyhow::Error::msg)?;
            }
            let token = if api_key_stdin {
                read_stdin_key(true)?
            } else {
                let e = ask(&format!("API key for `{provider}` (input hidden): "), true)?.context(
                    "no API key on stdin; pass `--api-key-stdin` when running non-interactively",
                )?;
                ensure!(!e.trim().is_empty(), "API key must not be empty");
                e.trim().to_owned()
            };
            let acc = auth::save_token_with_options(
                &provider,
                &token,
                auth::SaveAccountOptions {
                    mode: if new_account {
                        auth::SaveAccountMode::InsertNew
                    } else {
                        auth::SaveAccountMode::ReplaceOrInsert
                    },
                    label: label.clone(),
                    base_url,
                    headers: Default::default(),
                },
            )?;
            match label {
                Some(lbl) => println!(
                    "Saved auth token for provider '{provider}' as account {acc} ({lbl}), now active."
                ),
                None => println!(
                    "Saved auth token for provider '{provider}' as account {acc}, now active."
                ),
            }
            sync_if(provider).await?;
        }
        AuthCommand::Logout {
            provider,
            account,
            forget,
        } => {
            let store = auth::default_store()?;
            let accs = store.accounts(&provider)?;
            let id = match (account, accs.as_slice()) {
                (Some(id), _) => id,
                (None, [only]) => only.id,
                (None, []) => {
                    let s = auth::list_tokens()?;
                    bail!(
                        "no saved credentials for `{provider}`; saved: {} (see `hya auth list`)",
                        if s.is_empty() {
                            "none".into()
                        } else {
                            s.join(", ")
                        }
                    );
                }
                (None, _) => bail!(
                    "`{provider}` has {} accounts; name one: {}",
                    accs.len(),
                    account_choices(&provider, &accs)
                ),
            };
            let logout = store.begin_logout(&provider, id)?.with_context(|| {
                format!(
                    "`{provider}` has no account {id}; saved: {}",
                    account_choices(&provider, &accs)
                )
            })?;
            let lbl = cred_label(logout.credential());
            let kinds = if logout.credential().oauth().is_some() {
                provider_kinds::load_for_selection(flags.bare, flags.bundles.as_deref(), flags.pure)
                    .await
                    .ok()
            } else {
                None
            };
            if let Some(w) = oauth::logout(
                logout,
                forget,
                kinds.as_deref(),
                &active_config_path(),
                &provider,
            )
            .await?
            {
                eprintln!("hya: `{provider}` account {id}: {w}");
            }
            println!("Logged out `{provider}` account {id} ({lbl}).");
            if let Some(a) = store.accounts(&provider)?.into_iter().find(|a| a.active) {
                println!(
                    "`{provider}` now uses account {} ({}).",
                    a.id,
                    cred_label(&a.credential)
                );
            }
            sync_if(provider).await?;
        }
        AuthCommand::Use { provider, account } => {
            let store = auth::default_store()?;
            let id = match store.activate_by_ref(&provider, &account) {
                Ok(id) => id,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    bail!(
                        "`{provider}` has no account `{account}`; saved: {}",
                        account_choices(&provider, &store.accounts(&provider)?)
                    );
                }
                Err(e) => return Err(e.into()),
            };
            if account == id.to_string() {
                println!("`{provider}` now uses account {id}.");
            } else {
                println!("`{provider}` now uses account {id} ({account}).");
            }
            sync_if(provider).await?;
        }
        AuthCommand::List { provider, json } => {
            let dir = auth::auth_dir()
                .context("no Hya data directory (set HYA_HOME, XDG_DATA_HOME, or HOME)")?;
            let saved = oauth::oauth_status_in(&dir, provider.as_deref())
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let decls: Vec<_> = config::provider_declarations()?
                .into_iter()
                .filter(|d| provider.as_deref().is_none_or(|id| d.id == id))
                .collect();
            let mut ids: Vec<&str> = decls.iter().map(|d| d.id.as_str()).collect();
            for s in &saved {
                if !ids.contains(&s.provider.as_str()) {
                    ids.push(&s.provider);
                }
            }
            let rows: Vec<_> = ids
                .into_iter()
                .map(|id| {
                    (
                        id,
                        decls.iter().find(|d| d.id == id),
                        saved
                            .iter()
                            .filter(|s| s.provider == id)
                            .collect::<Vec<_>>(),
                    )
                })
                .collect();
            if json {
                let items: Vec<_> = rows.iter().map(|(id, d, accs)| {
                    let ac: Vec<_> = accs.iter().map(|s| jobj! { "id": s.account, "label": s.label, "base_url": s.base_url, "active": s.active, "signed_in": s.signed_in, "credential": s.kind, "oauth_type": s.oauth_type, "account_id": s.account_id, "email": s.email, "expires_at": s.expires_at, "expired": s.expired }).collect();
                    jobj! { "provider": id, "provider_kind": d.map(|d| &d.kind), "config_api_key": d.is_some_and(|d| d.inline_api_key), "accounts": ac }
                }).collect();
                return print_json(&items);
            }
            if rows.is_empty() {
                println!(
                    "No providers configured and no credentials saved.\nLog in with `hya auth login <provider> [--oauth <type>]`."
                );
                return Ok(());
            }
            for (id, d, accs) in rows {
                let kind = d.map_or("(not in models.toml)", |d| d.kind.as_str());
                let tail = match (accs.is_empty(), d) {
                    (false, _) => "",
                    (true, Some(d)) if d.inline_api_key => "  config api_key",
                    (true, _) => "  not logged in",
                };
                println!("{id}  {kind}{tail}");
                for s in accs {
                    let lbl = match &s.oauth_type {
                        Some(ot) => match s.email.as_ref().or(s.account_id.as_ref()) {
                            Some(a) => format!("oauth {ot}, {a}"),
                            None => format!("oauth {ot}"),
                        },
                        None => "api key".into(),
                    };
                    print!("  {} {}", if s.active { '*' } else { ' ' }, s.account);
                    if let Some(name) = &s.label {
                        print!(" ({name})");
                    }
                    print!("  {lbl}");
                    if let Some(url) = &s.base_url {
                        print!("  base_url={url}");
                    }
                    if !s.signed_in {
                        print!("  signed out");
                    } else if let Some(ot) = &s.oauth_type {
                        print!("  expires={}", s.expires_at.as_deref().unwrap_or("?"));
                        if s.expired {
                            print!("  EXPIRED (re-login: hya auth login {id} --oauth {ot})");
                        }
                    }
                    println!();
                }
            }
            println!("* = active account. Switch with `hya auth use <provider> <id-or-label>`.");
        }
    }
    Ok(())
}

fn check_provider_id(id: &str) -> Result<(), String> {
    if crate::provider::valid_provider_id(id) && id != "hya" {
        Ok(())
    } else {
        Err(format!(
            "invalid provider id `{id}`: use letters, digits, `-`, or `_` (not `hya`)"
        ))
    }
}

fn suggested_id(base_url: &str) -> String {
    let host = reqwest::Url::parse(base_url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
        .unwrap_or_default();
    if host.is_empty()
        || host == "localhost"
        || host.parse::<std::net::IpAddr>().is_ok()
        || host.starts_with('[')
    {
        return "local".into();
    }
    let id: String = host
        .split('.')
        .find(|l| !matches!(*l, "api" | "www" | "gateway"))
        .unwrap_or("provider")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    if check_provider_id(&id).is_ok() {
        id
    } else {
        "provider".into()
    }
}

pub(crate) async fn cmd_provider(
    cmd: ProviderCommand,
    db: String,
    flags: &crate::app::RuntimeFlags,
) -> Result<()> {
    let confirm_rep = |id: &str, yes: bool| -> Result<()> {
        if let Some(ex) = config::provider_declarations()?
            .into_iter()
            .find(|p| p.id == id)
        {
            ensure!(
                yes || confirm(&format!(
                    "Provider `{id}` exists ({}, {}). Replace it?",
                    ex.kind, ex.base_url
                ))?,
                "provider `{id}` left unchanged"
            );
        }
        Ok(())
    };
    match cmd {
        ProviderCommand::Add(args) => {
            let named = match &args.name {
                Some(n) => {
                    check_provider_id(n).map_err(anyhow::Error::msg)?;
                    confirm_rep(n, args.yes)?;
                    Some(n.clone())
                }
                None => None,
            };
            let kinds = provider_kinds::load_for_selection(
                flags.bare,
                flags.bundles.as_deref(),
                flags.pure,
            )
            .await?;
            let given = args
                .protocol
                .as_deref()
                .map(|l| {
                    kinds
                        .protocol(l)
                        .map(|p| p.kind().to_owned())
                        .ok_or_else(|| {
                            anyhow::anyhow!("--protocol: {}", config::unknown_kind(l, &kinds))
                        })
                })
                .transpose()?;
            let proxy = args
                .proxy
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .map(str::to_owned);
            if let Some(p) = &proxy {
                crate::provider::validate_proxy_url(p)
                    .map_err(|e| anyhow::anyhow!("--proxy: {e}"))?;
            }
            let base_url = match args.base_url {
                Some(u) => {
                    config::validate_base_url(&u).map_err(anyhow::Error::msg)?;
                    u.trim_end_matches('/').to_owned()
                }
                None if given.as_deref().is_some_and(|k| kinds.endpoint_optional(k)) => {
                    String::new()
                }
                None => ask_until(
                    "Base URL (e.g. https://api.openai.com/v1): ",
                    "--base-url",
                    |u| config::validate_base_url(&u).map(|()| u.trim_end_matches('/').to_owned()),
                )?,
            };
            let protocol = match given {
                Some(p) => p,
                None => {
                    let menu: Vec<_> = kinds
                        .labels()
                        .filter_map(|l| {
                            kinds
                                .protocol(l)
                                .filter(|p| p.kind() == l)
                                .map(|p| (l, p.description()))
                        })
                        .collect();
                    let guess = menu
                        .iter()
                        .position(|(l, _)| base_url.contains(l))
                        .or_else(|| menu.iter().position(|(l, _)| *l == "openai"))
                        .unwrap_or(0);
                    let w = menu.iter().map(|(l, _)| l.len()).max().unwrap_or(0);
                    eprintln!("Protocol:");
                    for (i, (l, d)) in menu.iter().enumerate() {
                        eprintln!("  {}) {l:<w$}  {d}", i + 1);
                    }
                    ask_until(&format!("Choose [{}]: ", guess + 1), "--protocol", |a| {
                        let ch = if a.is_empty() {
                            menu.get(guess)
                        } else {
                            a.parse::<usize>()
                                .ok()
                                .and_then(|n| n.checked_sub(1))
                                .and_then(|i| menu.get(i))
                                .or_else(|| menu.iter().find(|(l, _)| *l == a))
                        };
                        ch.map(|(l, _)| (*l).to_owned())
                            .ok_or_else(|| format!("choose 1-{} or a kind label", menu.len()))
                    })?
                }
            };
            let self_auth = kinds.endpoint_optional(&protocol)
                && kinds
                    .process_provider(&protocol)
                    .is_some_and(|p| p.info().supports_subscription_auth);
            let keep_key = self_auth && !args.api_key_stdin && args.api_key.is_none();
            let raw_key = if args.api_key_stdin {
                read_stdin_key(false)?
            } else if let Some(k) = args.api_key {
                k
            } else if self_auth {
                String::new()
            } else {
                ask_req(
                    "API key (input hidden; empty for none): ",
                    "--api-key-stdin",
                    true,
                )?
            };
            let api_key = Some(raw_key.trim().to_owned()).filter(|k| !k.is_empty());
            let id = match named {
                Some(id) => id,
                None => {
                    let sug = suggested_id(&base_url);
                    let id = ask_until(&format!("Provider name [{sug}]: "), "--name", |a| {
                        let id = if a.is_empty() { sug.clone() } else { a };
                        check_provider_id(&id).map(|()| id)
                    })?;
                    confirm_rep(&id, args.yes)?;
                    id
                }
            };
            let probe_proxy = match &proxy {
                Some(p) => Some(p.clone()),
                None => config::configured_proxy(&active_config_path(), &id)?,
            };
            if base_url.is_empty() {
                eprintln!("Fetching models from {protocol} …");
            } else {
                eprintln!("Fetching models from {base_url}/models …");
            }
            let key_op = if keep_key {
                SavedProviderKey::Keep
            } else {
                api_key
                    .as_deref()
                    .map_or(SavedProviderKey::Remove, SavedProviderKey::Set)
            };
            let disc = config::probe_provider(
                &id,
                &protocol,
                &base_url,
                key_op,
                probe_proxy.as_deref(),
                &kinds,
            )
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
            let ids = disc.model_ids();
            if disc.ok() {
                println!(
                    "Found {} model{}:",
                    ids.len(),
                    if ids.len() == 1 { "" } else { "s" }
                );
                if !ids.is_empty() {
                    println!(
                        "  {}",
                        ids.iter().take(20).cloned().collect::<Vec<_>>().join(", ")
                    );
                    if ids.len() > 20 {
                        println!("  … and {} more (`hya model list`)", ids.len() - 20);
                    }
                }
            } else {
                let reason = match disc.label() {
                    "auth_rejected" => "the endpoint rejected the API key".into(),
                    "auth_required" => "the endpoint requires an API key".into(),
                    l => l.replace('_', " "),
                };
                eprintln!(
                    "Could not list models: {reason}{}.",
                    disc.error_message()
                        .map(|m| format!(" ({m})"))
                        .unwrap_or_default()
                );
                ensure!(
                    confirm("Save the provider anyway?")?,
                    "provider not saved: {reason}"
                );
            }
            persist_provider_upsert(
                &active_config_path(),
                &id,
                &protocol,
                &base_url,
                key_op,
                proxy.as_deref(),
                Some(&disc),
                &kinds,
            )
            .await?;
            let endpoint = if base_url.is_empty() {
                String::new()
            } else {
                format!(", {base_url}")
            };
            println!(
                "Saved provider `{id}` ({protocol}{endpoint}) to {}",
                config::active_models_path()?.display()
            );
            if api_key.is_some()
                && let Some(p) = auth::auth_file_path()
            {
                println!("Saved its key to {}", p.display());
            }
            if let Some(first) = ids.first() {
                println!(
                    "Use a model with `hya -m {id}/{first}`, or set it default via `hya model default {id}/{first}`"
                );
            }
            sync_running_backend(&db, &id, true).await;
        }
        ProviderCommand::List { refresh, json } => {
            let decls = config::provider_declarations()?;
            let orphans: Vec<_> = auth::list_tokens()?
                .into_iter()
                .filter(|id| !decls.iter().any(|p| &p.id == id))
                .collect();
            if !json && decls.is_empty() && orphans.is_empty() {
                println!("No providers configured. Add one with `hya provider add`.");
                return Ok(());
            }
            let mut counts: BTreeMap<String, usize> = BTreeMap::new();
            if !decls.is_empty() {
                let cat = load_catalog(&db, None, refresh, false, flags).await?;
                for m in cat.models() {
                    *counts.entry(m.provider_id.clone()).or_default() += 1;
                }
            }
            if json {
                let mut rows = Vec::with_capacity(decls.len());
                for p in &decls {
                    rows.push(jobj! { "id": p.id, "protocol": p.kind, "base_url": p.base_url, "auth": provider_auth_label(&p.id, p.inline_api_key, true)?, "models": counts.get(&p.id).copied().unwrap_or(0) });
                }
                return print_json(&jobj! { "providers": rows, "orphan_credentials": orphans });
            }
            for p in &decls {
                let n = counts.get(&p.id).copied().unwrap_or(0);
                println!(
                    "{}  {}  {}  {}  ({n} model{})",
                    p.id,
                    p.kind,
                    p.base_url,
                    provider_auth_label(&p.id, p.inline_api_key, false)?,
                    if n == 1 { "" } else { "s" }
                );
            }
            if !decls.is_empty() {
                println!("Run `hya model list [<provider>]` to inspect individual models.");
            }
            if !orphans.is_empty() {
                if !decls.is_empty() {
                    println!();
                }
                println!(
                    "Saved credentials without a provider in models.toml (`hya auth logout <id> --forget` deletes one):"
                );
                orphans.iter().for_each(|id| println!("  {id}"));
            }
        }
        ProviderCommand::Remove { id, yes } => {
            let p = config::provider_declarations()?
                .into_iter()
                .find(|p| p.id == id)
                .with_context(|| {
                    format!("provider `{id}` is not configured (see `hya provider list`)")
                })?;
            ensure!(
                yes || confirm(&format!(
                    "Remove provider `{id}` ({}, {}) with its saved key and cached models?",
                    p.kind, p.base_url
                ))?,
                "provider `{id}` left unchanged"
            );
            config::remove_provider_entry(&active_config_path(), &id)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            println!("Removed provider `{id}`");
            for path in config::provider_model_references(&id)? {
                println!("warning: `{path}` in config.toml still names a model of `{id}`");
            }
            sync_running_backend(&db, &id, false).await;
        }
    }
    Ok(())
}

async fn sync_running_backend(db: &str, id: &str, rebuild: bool) {
    let Some(f) = daemon::running(db).await else {
        return;
    };
    let url = f.url.trim_end_matches('/');
    let (m, path, body) = if rebuild {
        (
            reqwest::Method::POST,
            format!("/v2/providers/{id}/refresh"),
            Some(json!({})),
        )
    } else {
        (reqwest::Method::DELETE, format!("/v2/auth/{id}"), None)
    };
    match crate::relay::call(url, m, &path, body).await {
        Ok(_) => println!("Updated the running backend at {url}"),
        Err(e) => eprintln!(
            "warning: could not update the running backend at {url} ({e}); `hya server restart` applies the change"
        ),
    }
}

pub(crate) async fn refresh_through_backend(
    db: &str,
    only: Option<&str>,
) -> Result<Option<BTreeSet<String>>> {
    let Some(f) = daemon::running(db).await else {
        return Ok(None);
    };
    let (url, client, mut done) = (
        f.url.trim_end_matches('/'),
        reqwest::Client::builder().no_proxy().build()?,
        BTreeSet::new(),
    );
    for p in config::provider_declarations()? {
        if only.is_some_and(|o| o != p.id) {
            continue;
        }
        let resp = client
            .post(format!("{url}/v2/providers/{}/refresh", p.id))
            .json(&json!({}))
            .timeout(std::time::Duration::from_secs(120))
            .send()
            .await?;
        let st = resp.status();
        let body: Value = resp.json().await?;
        ensure!(
            st.is_success(),
            "the backend at {url} answered {st} refreshing `{}`: {body}",
            p.id
        );
        if let Some(err) = body["discovery"]["errorMessage"]
            .as_str()
            .filter(|e| !e.is_empty())
        {
            eprintln!(
                "hya: {}: model list {}: {err}",
                p.id,
                body["discovery"]["result"].as_str().unwrap_or("failed")
            );
        }
        done.insert(p.id);
    }
    Ok((!done.is_empty()).then_some(done))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use clap::CommandFactory as _;

    #[test]
    fn suggested_id_and_completions_work() {
        assert_eq!(suggested_id("https://api.openai.com/v1"), "openai");
        assert_eq!(suggested_id("http://127.0.0.1:8080/v1"), "local");
        assert_eq!(suggested_id("https://api.hya.dev/v1"), "provider");
        let cmd = Cli::command();
        for (sh, m) in [
            (CompletionShell::Bash, "complete -F _hya_completions hya"),
            (CompletionShell::Zsh, "#compdef hya"),
            (CompletionShell::Fish, "complete -c hya"),
            (CompletionShell::Powershell, "Register-ArgumentCompleter"),
        ] {
            assert!(render_completions(sh, &cmd).contains(m));
        }
    }
}
