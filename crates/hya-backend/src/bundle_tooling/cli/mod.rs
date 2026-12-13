//! The `hya bundle` CLI subcommands, pack/verify/smoke, and daemon refresh/Claude adapter glue.

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use crate::app::bundle_registry::{LoadedBundleRegistryRecord, NamespaceInstallPolicy};
use crate::bundle::prepare::{arrays_without_items, prepare_package};
use crate::bundle::{
    Bundle, BundleSource, PreparedCatalog, SourceFile, all_resources, inspect_public_package,
};
use crate::bundle_tooling::{admin as bundle_admin, write_public_package};
use anyhow::{Context as _, bail};
use clap::{Subcommand, ValueEnum};
use futures::future::BoxFuture;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};

pub(crate) mod install;
pub(crate) use install::confirm;

#[derive(ValueEnum, Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum WriteScope {
    #[default]
    User,
    Project,
}
#[derive(ValueEnum, Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum ReadScope {
    #[default]
    All,
    Builtin,
    User,
    Project,
}
#[derive(Subcommand)]
pub(crate) enum RegistryCommand {
    List {
        #[arg(long)]
        json: bool,
    },
    Add {
        name: String,
        url: String,
    },
    Remove {
        name: String,
    },
    Refresh {
        name: Option<String>,
    },
}
#[derive(Subcommand)]
pub(crate) enum BundleCommand {
    Install {
        #[arg(value_name = "TARGET", conflicts_with_all = ["claude", "profile"])]
        packages: Vec<PathBuf>,
        /// Install only the requested targets.
        #[arg(long, conflicts_with = "profile")]
        no_deps: bool,
        #[arg(long, value_name = "SOURCE", conflicts_with = "profile")]
        claude: Option<PathBuf>,
        #[arg(long)]
        profile: Option<String>,
        #[arg(long)]
        registry: Option<String>,
        #[arg(long, conflicts_with_all = ["claude", "sigstore"])]
        require_official: bool,
        #[arg(long, conflicts_with_all = ["claude", "sigstore"])]
        from_source: bool,
        #[arg(long, conflicts_with_all = ["claude", "sigstore"])]
        auto_toolchain: bool,
        #[arg(
            long,
            value_name = "PATH",
            requires = "packages",
            conflicts_with = "claude"
        )]
        sigstore: Option<PathBuf>,
        #[arg(long)]
        overwrite: bool,
        #[arg(long, value_enum, default_value_t = WriteScope::User)]
        scope: WriteScope,
        /// Create the bundle's configuration profile on user-scope installs if it is missing.
        #[arg(long)]
        profile_setup: bool,
        #[arg(short = 'y', long)]
        yes: bool,
    },
    #[command(subcommand)]
    Registry(RegistryCommand),
    Upgrade {
        #[arg(
            value_name = "BUNDLE_ID",
            required_unless_present = "all",
            conflicts_with = "all"
        )]
        name: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        registry: Option<String>,
        #[arg(short = 'y', long)]
        yes: bool,
    },
    Mirror {
        #[arg(long)]
        profile: String,
        #[arg(long)]
        target: String,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        registry: Option<String>,
    },
    Enable {
        name: String,
    },
    Disable {
        name: String,
    },
    Refresh,
    List {
        #[arg(long, value_enum, default_value_t = ReadScope::All)]
        scope: ReadScope,
        #[arg(long)]
        json: bool,
    },
    Search {
        #[arg(value_name = "QUERY")]
        query: String,
        #[arg(long)]
        remote: bool,
        #[arg(long)]
        installed: bool,
        #[arg(long)]
        registry: Option<String>,
        #[arg(long, value_enum, default_value_t = ReadScope::All)]
        scope: ReadScope,
        #[arg(long)]
        json: bool,
    },
    Remove {
        name: String,
        #[arg(long, value_enum, default_value_t = WriteScope::User)]
        scope: WriteScope,
        #[arg(short = 'y', long)]
        yes: bool,
    },
    Pack {
        #[arg(value_name = "SOURCE_DIR")]
        source: PathBuf,
        #[arg(value_name = "OUTPUT")]
        output: PathBuf,
    },
    Verify {
        #[arg(value_name = "PACKAGE_OR_LIBRARY")]
        package: PathBuf,
        #[arg(long, conflicts_with_all = ["overwrite", "strict", "protocol_smoke", "scope", "json"])]
        conformance: bool,
        #[arg(long, hide = true, requires = "conformance")]
        conformance_worker: bool,
        #[arg(long)]
        overwrite: bool,
        #[arg(long)]
        strict: bool,
        #[arg(long)]
        protocol_smoke: bool,
        #[arg(long, value_enum, default_value_t = WriteScope::User)]
        scope: WriteScope,
        #[arg(long)]
        json: bool,
    },
    Info {
        #[arg(value_name = "BUNDLE_ID_OR_FILE")]
        target: String,
        #[arg(long)]
        registry: Option<String>,
        #[arg(long, value_enum, default_value_t = ReadScope::All)]
        scope: ReadScope,
        #[arg(long)]
        json: bool,
    },
    Schema {
        #[arg(value_name = "BUNDLE_ID_OR_FILE")]
        target: String,
        #[arg(long, value_enum, default_value_t = ReadScope::All)]
        scope: ReadScope,
        #[arg(long)]
        json: bool,
    },
}
#[derive(Clone, Debug)]
pub(crate) struct RunningBackend {
    pub url: String,
    pub pid: u32,
}
pub(crate) type FindBackend =
    dyn for<'a> Fn(&'a str) -> BoxFuture<'a, Option<RunningBackend>> + Sync;

impl WriteScope {
    fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Project => "project",
        }
    }
}
impl ReadScope {
    fn admits(self, s: &str) -> bool {
        matches!(
            (self, s),
            (Self::All, _)
                | (Self::Builtin, "builtin")
                | (Self::User, "user")
                | (Self::Project, "project")
        )
    }
}

pub(crate) fn check(ok: bool, msg: impl std::fmt::Display) -> anyhow::Result<()> {
    if ok { Ok(()) } else { bail!("{msg}") }
}
fn policy(ov: bool) -> NamespaceInstallPolicy {
    if ov {
        NamespaceInstallPolicy::OverwriteConflicts
    } else {
        NamespaceInstallPolicy::DenyConflicts
    }
}
fn project_bundles_dir() -> Option<PathBuf> {
    std::env::current_dir().ok().map(|d| d.join(".hya/bundles"))
}
fn project_dir() -> anyhow::Result<PathBuf> {
    project_bundles_dir().context("resolve cwd for `--scope project`")
}
fn report_refresh_errors_for(
    ids: Option<&BTreeSet<&str>>,
    errors: &[hya_api::v2::BundleRefreshError],
) -> anyhow::Result<()> {
    let mut fail = Vec::new();
    for e in errors {
        let msg = format!("{}: {}", e.bundle_id, e.message);
        if ids.is_none_or(|set| set.contains(e.bundle_id.as_str())) {
            fail.push(msg);
        } else {
            eprintln!("warning: {msg}");
        }
    }
    check(
        fail.is_empty(),
        format!("backend bundle refresh failed:\n  {}", fail.join("\n  ")),
    )
}
fn report_refresh_errors(
    id: Option<&str>,
    errors: &[hya_api::v2::BundleRefreshError],
) -> anyhow::Result<()> {
    let single = id.map(|i| BTreeSet::from([i]));
    report_refresh_errors_for(single.as_ref(), errors)
}
pub(crate) fn verify_conformance(library: &Path, worker: bool) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        if worker {
            return crate::tool_loader::conformance::run_worker(library)
                .map_err(anyhow::Error::msg);
        }
        crate::tool_loader::conformance::verify(
            &["bundle", "verify", "--conformance", "--conformance-worker"],
            library,
        )
        .map_err(anyhow::Error::msg)?;
        println!("ABI v3 conformance passed");
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (library, worker);
        bail!("Native ABI v3 conformance requires Unix")
    }
}
fn pack(source: &Path, output: &Path) -> anyhow::Result<()> {
    check(
        source.is_dir(),
        format!(
            "bundle pack source must be a directory: {}",
            source.display()
        ),
    )?;
    bundle_admin::validate_package_path(output)?;
    let bytes = write_public_package(&BundleSource::read_directory(source)?)?;
    let ins = inspect_public_package(&bytes)?;
    let [bundle] = ins.bundles() else {
        bail!("packed package must contain one bundle");
    };
    let par = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(par)?;
    let tmp = par.join(format!(
        ".{}.tmp-{}",
        output
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("bundle.hyabundle"),
        std::process::id()
    ));
    fs::write(&tmp, &bytes)?;
    if let Err(e) = fs::rename(&tmp, output) {
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    let id = bundle.identity();
    println!(
        "packed {} {}\noutput={}\nbytes={}\nprepared_digest={}",
        id.id,
        id.version,
        output.display(),
        bytes.len(),
        ins.digest()
    );
    Ok(())
}
/// Tool parameter arrays without `items` warn, and fail `--strict`: Gemini
/// rejects a whole request over one, but other providers accept them.
fn check_tool_arrays(b: &Bundle, strict: bool) -> anyhow::Result<()> {
    for r in b.tools() {
        for at in arrays_without_items(&r.source_path, &r.content) {
            let msg = format!(
                "tool `{}`: `{at}` is an array without `items`",
                r.source_path
            );
            if strict {
                bail!("strict check failed: {msg}");
            }
            eprintln!("warning: {msg}");
        }
    }
    Ok(())
}
fn verify_strict(b: &Bundle, dir: Option<&Path>, files: &[SourceFile]) -> anyhow::Result<()> {
    let id = b.identity();
    check(
        !id.publisher.trim().is_empty(),
        "strict check failed: empty publisher",
    )?;
    semver::Version::parse(&id.version).context("strict check failed: invalid SemVer")?;
    for (k, list) in [("tool", b.tools()), ("hook", b.hooks())] {
        for r in list {
            check(
                !serde_json::from_slice::<serde_json::Value>(r.content.as_bytes())
                    .ok()
                    .and_then(|v| v.as_object().map(|m| m.is_empty()))
                    .unwrap_or(false),
                format!(
                    "strict check failed: {k} `{}` is empty `{{}}`",
                    r.source_path
                ),
            )?;
        }
    }
    for (k, list) in [("skill", b.skills()), ("command", b.commands())] {
        for r in list {
            check(
                !r.content.trim().is_empty() && r.content.len() <= 256 * 1024,
                format!("strict check failed: {k} `{}` invalid size", r.source_path),
            )?;
        }
    }
    for m in b.mcp() {
        validate_mcp(&m.source_path, &m.content)?;
    }
    let mut scans = Vec::new();
    if let Some(d) = dir {
        let n = if d.join("bundle.yaml").is_file() {
            "bundle.yaml"
        } else {
            "bundle.hya.md"
        };
        scans.push((n.into(), fs::read_to_string(d.join(n))?));
        for ex in ["config.example.yml", "config.example.yaml"] {
            if let Ok(t) = fs::read_to_string(d.join(ex)) {
                scans.push((ex.into(), t));
            }
        }
    } else {
        let f = files
            .iter()
            .find(|f| matches!(f.path(), "bundle.yaml" | "bundle.hya.md"))
            .context("missing manifest")?;
        scans.push((
            f.path().into(),
            String::from_utf8_lossy(f.bytes()).into_owned(),
        ));
    }
    for a in b.agents() {
        if let Some(p) = &a.prompt {
            scans.push((
                a.prompt_source
                    .clone()
                    .unwrap_or_else(|| format!("agent:{}", a.id)),
                p.clone(),
            ));
        }
    }
    for r in all_resources(b) {
        if r.binary_base64.is_none() {
            scans.push((r.source_path.clone(), r.content.clone()));
        }
    }
    for (p, t) in &scans {
        if let Some(why) = find_secret(t) {
            bail!("strict check failed: potential secret in `{p}` ({why})");
        }
    }
    Ok(())
}
fn validate_mcp(path: &str, content: &str) -> anyhow::Result<()> {
    let val: serde_json::Value = serde_json::from_slice(content.as_bytes())?;
    let obj = val.as_object().context("MCP must be JSON object")?;
    for a in obj
        .get("command")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str())
    {
        check_ph(path, a)?;
    }
    if let Some(u) = obj.get("url").and_then(|v| v.as_str()) {
        check_ph(path, u)?;
    }
    for sec in ["env", "headers"] {
        for (k, v) in obj
            .get(sec)
            .and_then(|v| v.as_object())
            .into_iter()
            .flatten()
        {
            if let Some(t) = v.as_str() {
                check_ph(path, t)?;
                let kl = k.to_ascii_lowercase();
                let sens = kl == "authorization"
                    || [
                        "token", "secret", "api_key", "apikey", "api-key", "password",
                    ]
                    .iter()
                    .any(|w| kl.contains(w));
                check(
                    !sens || !hardcoded_secret(t),
                    format!("strict check failed: MCP `{path}` {sec} `{k}` hardcoded secret"),
                )?;
            }
        }
    }
    Ok(())
}
fn check_ph(path: &str, mut rest: &str) -> anyhow::Result<()> {
    while let Some(i) = rest.find("${") {
        let after = &rest[i + 2..];
        let end = after
            .find('}')
            .with_context(|| format!("unclosed placeholder in `{path}`"))?;
        let tok = &after[..end];
        let ok = matches!(
            tok,
            "BUNDLE_ROOT" | "BUNDLE_CONFIG_FILE" | "BUNDLE_CONFIG_DIR" | "CLAUDE_PLUGIN_ROOT"
        ) || tok.strip_prefix("env:").is_some_and(|v| {
            !v.is_empty() && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        });
        check(
            ok,
            format!("strict check failed: unsupported placeholder `${{{tok}}}` in `{path}`"),
        )?;
        rest = &after[end + 1..];
    }
    Ok(())
}
fn hardcoded_secret(v: &str) -> bool {
    let t = v.trim();
    if t.is_empty() || t.contains("${") || t.starts_with('$') {
        return false;
    }
    let tok = t
        .strip_prefix("Bearer ")
        .or_else(|| t.strip_prefix("bearer "))
        .unwrap_or(t)
        .trim();
    let low = tok.to_ascii_lowercase();
    tok.len() >= 12
        && !low.starts_with('<')
        && ![
            "example",
            "placeholder",
            "your_",
            "your-",
            "changeme",
            "replace",
        ]
        .iter()
        .any(|w| low.contains(w))
}
fn find_secret(text: &str) -> Option<&'static str> {
    if text.contains("-----BEGIN ") && text.contains("PRIVATE KEY-----") {
        return Some("PEM private key");
    }
    for (pfx, min, lbl) in [
        ("sk-ant-", 16, "Anthropic key"),
        ("sk-proj-", 16, "OpenAI key"),
        ("github_pat_", 20, "GitHub token"),
        ("ghp_", 20, "GitHub token"),
        ("gho_", 20, "GitHub token"),
        ("ghu_", 20, "GitHub token"),
        ("ghs_", 20, "GitHub token"),
        ("xoxb-", 16, "Slack token"),
        ("xoxp-", 16, "Slack token"),
        ("AIza", 35, "Google key"),
    ] {
        let mut s = text;
        while let Some(i) = s.find(pfx) {
            let after = &s[i + pfx.len()..];
            let n = after
                .bytes()
                .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                .count();
            let low = after[..n].to_ascii_lowercase();
            if n >= min && !low.contains("example") && !low.contains("placeholder") {
                return Some(lbl);
            }
            s = after;
        }
    }
    let b = text.as_bytes();
    for i in 0..b.len().saturating_sub(3) {
        if &b[i..i + 3] == b"sk-"
            && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_'))
        {
            let n = b[i + 3..]
                .iter()
                .take_while(|c| c.is_ascii_alphanumeric())
                .count();
            let low = std::str::from_utf8(&b[i + 3..i + 3 + n])
                .unwrap_or_default()
                .to_ascii_lowercase();
            if n >= 20
                && !low.starts_with("test")
                && !low.contains("example")
                && !low.contains("placeholder")
            {
                return Some("API key");
            }
        }
        if i + 20 <= b.len()
            && &b[i..i + 4] == b"AKIA"
            && (i == 0 || !b[i - 1].is_ascii_alphanumeric())
            && b[i + 4..i + 20]
                .iter()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            && (i + 20 == b.len() || !b[i + 20].is_ascii_alphanumeric())
        {
            return Some("AWS access key ID");
        }
    }
    None
}

#[cfg(test)]
pub(crate) async fn run(cmd: BundleCommand, db: String, fb: &FindBackend) -> anyhow::Result<()> {
    run_inner(cmd, db, fb, None, false).await
}
pub(crate) async fn run_with_selection(
    cmd: BundleCommand,
    db: String,
    fb: &FindBackend,
    sel: &crate::bundle::BuiltinBundleSelection,
    pure: bool,
) -> anyhow::Result<()> {
    crate::app::bundle_registry::show_notices_here();
    run_inner(cmd, db, fb, Some(sel), pure).await
}
async fn run_inner(
    cmd: BundleCommand,
    db: String,
    fb: &FindBackend,
    sel: Option<&crate::bundle::BuiltinBundleSelection>,
    pure: bool,
) -> anyhow::Result<()> {
    use crate::bundle_tooling::registry as reg;
    match cmd {
        BundleCommand::Install {
            packages,
            no_deps,
            claude,
            profile,
            registry,
            sigstore,
            require_official,
            from_source,
            auto_toolchain,
            overwrite,
            scope,
            yes,
            profile_setup,
        } => {
            install::install_targets(
                packages,
                install::TargetOpts {
                    claude,
                    profile,
                    registry,
                    sigstore,
                    from_source,
                    auto_toolchain,
                    no_deps,
                    registry_only: false,
                },
                &install::RegOpts {
                    policy: policy(overwrite),
                    scope,
                    require_official,
                    yes,
                    profile_setup: Some(profile_setup),
                    cli_activation: Some((&db, fb)),
                },
            )
            .await
        }
        BundleCommand::Registry(c) => install::reg_manage(c).await,
        BundleCommand::Upgrade {
            name,
            registry,
            yes,
            ..
        } => {
            install::reg_upgrade(
                name.as_deref(),
                registry.as_deref(),
                &install::RegOpts {
                    policy: NamespaceInstallPolicy::UpgradeNativeAbi,
                    scope: WriteScope::User,
                    require_official: false,
                    yes,
                    profile_setup: None,
                    cli_activation: Some((&db, fb)),
                },
            )
            .await
        }
        BundleCommand::Mirror {
            profile,
            target,
            out,
            registry,
        } => {
            let mut st = reg::ArtifactTarget::current()?;
            st.target = target;
            reg::mirror_profile(
                &reg::RegistryConfig::load()?.clients(registry.as_deref())?,
                &profile,
                &st,
                &out,
            )
            .await
        }
        BundleCommand::Enable { name } => set_enabled(&name, true, &db, fb).await,
        BundleCommand::Disable { name } => set_enabled(&name, false, &db, fb).await,
        BundleCommand::Refresh => refresh_daemon(&db, None, fb).await,
        BundleCommand::List { scope, json } => install::list(scope, sel, pure, json).await,
        BundleCommand::Search {
            query,
            remote,
            installed,
            registry,
            scope,
            json,
        } => {
            if remote || registry.is_some() {
                install::reg_search(&query, registry.as_deref(), installed, scope, json).await
            } else {
                install::search(&query, scope, sel, installed, pure, json).await
            }
        }
        BundleCommand::Remove { name, scope, yes } => {
            install::remove(&name, scope, yes, &db, fb).await
        }
        BundleCommand::Pack { source, output } => pack(&source, &output),
        BundleCommand::Verify {
            package,
            conformance,
            conformance_worker,
            overwrite,
            strict,
            protocol_smoke,
            scope,
            json,
        } => {
            if conformance {
                return tokio::task::spawn_blocking(move || {
                    verify_conformance(&package, conformance_worker)
                })
                .await?;
            }
            verify(
                &package,
                policy(overwrite),
                scope,
                strict,
                protocol_smoke,
                json,
            )
            .await
        }
        BundleCommand::Info {
            target,
            registry,
            scope,
            json,
        } => {
            if registry.is_some() {
                return install::reg_info(&target, registry.as_deref()).await;
            }
            if target.ends_with(".hyabundle") && Path::new(&target).is_file() {
                return install::info_file(Path::new(&target), json);
            }
            match install::info(&target, scope, sel, json).await {
                Err(e)
                    if scope == ReadScope::All
                        && reg::qualified_id(&target).is_ok()
                        && matches!(
                            e.downcast_ref(),
                            Some(
                                crate::app::bundle_registry::BundleRegistryError::BundleNotFound { .. }
                            )
                        ) =>
                {
                    install::reg_info(&target, None).await
                }
                other => other,
            }
        }
        BundleCommand::Schema {
            target,
            scope,
            json,
        } => install::schema(&target, scope, json).await,
    }
}
async fn set_enabled(id: &str, en: bool, db: &str, fb: &FindBackend) -> anyhow::Result<()> {
    let profile = crate::app::config::state_profile()?;
    bundle_admin::set_enabled(&profile, id, en).await?;
    println!(
        "{} {id} in profile {profile}",
        if en { "enabled" } else { "disabled" }
    );
    refresh_daemon(db, Some(id), fb).await
}
async fn post_refresh(url: &str, dir: &str) -> anyhow::Result<hya_api::v2::RefreshBundlesResponse> {
    let resp = reqwest::Client::builder()
        .no_proxy()
        .build()?
        .post(format!("{url}/v2/bundles:refresh"))
        .json(&serde_json::json!({ "directory": dir }))
        .timeout(Duration::from_secs(120))
        .send()
        .await?;
    if !resp.status().is_success() {
        bail!(
            "the backend answered {}: {}",
            resp.status(),
            resp.text().await?
        );
    }
    Ok(resp.json().await?)
}
async fn refresh_daemon(db: &str, id: Option<&str>, fb: &FindBackend) -> anyhow::Result<()> {
    let Some(found) = fb(db).await else {
        if id.is_none() {
            println!("no backend runs for {db}; nothing to refresh");
        }
        return Ok(());
    };
    let r = post_refresh(
        &found.url,
        &std::env::current_dir()
            .context("read cwd")?
            .to_string_lossy(),
    )
    .await?;
    report_refresh_errors(id, &r.errors)?;
    if id.is_none() {
        println!("refreshed bundles: generation={}", r.generation);
    }
    Ok(())
}
/// User-scope install, upgrade and remove change the registry that every profile reads, so
/// refresh the other profiles' running servers too. The change itself already succeeded, so
/// anything that goes wrong here only warns.
pub(crate) async fn refresh_other_profiles(db: &str, fb: &FindBackend) {
    let profiles = match crate::profile_dbs() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("warning: cannot list profiles to refresh their servers: {e:#}");
            return;
        }
    };
    // Compare servers, not paths: `--db` may name a profile's database by another path.
    let here = fb(db).await.map(|b| b.url);
    for (profile, other) in profiles {
        let Some(found) = fb(&other).await else {
            continue;
        };
        if here.as_deref() == Some(found.url.as_str()) {
            continue;
        }
        match post_refresh(&found.url, "").await {
            Ok(r) => {
                for e in &r.errors {
                    eprintln!("warning: profile {profile}: {}: {}", e.bundle_id, e.message);
                }
                println!(
                    "refreshed profile {profile} (pid {}): generation={}",
                    found.pid, r.generation
                );
            }
            Err(e) => eprintln!(
                "warning: cannot refresh profile {profile} (pid {}): {e:#}",
                found.pid
            ),
        }
    }
}
async fn installed_record_if_exists(
    id: &str,
) -> anyhow::Result<Option<(LoadedBundleRegistryRecord, bool)>> {
    let Some(reg) = bundle_admin::existing_registry().await? else {
        return Ok(None);
    };
    let profile = crate::app::config::state_profile()?;
    let (snap, overrides) = (
        reg.snapshot_with_catalogs()
            .await
            .map_err(bundle_admin::store_error)?,
        reg.profile_overrides(&profile).await?,
    );
    if let Some(row) = snap.unreadable.iter().find(|r| r.bundle_id == id) {
        bail!(
            "installed bundle {id} is unreadable{}: {}",
            if overrides.disabled.contains(id) {
                " (disabled)"
            } else {
                ""
            },
            row.error
        );
    }
    Ok(snap
        .bundles
        .into_iter()
        .find(|l| l.record.bundle_id == id)
        .map(|l| {
            let en = overrides.allows_bundle(&profile, &l.prepared.bundles()[0]);
            (l, en)
        }))
}
async fn stage_claude_source(src: &Path) -> anyhow::Result<PathBuf> {
    #[derive(serde::Deserialize)]
    struct EmitFile {
        path: String,
        content: String,
    }
    #[derive(serde::Deserialize)]
    struct Emit {
        manifest: String,
        #[serde(default)]
        files: Vec<EmitFile>,
    }
    let txt = src.to_string_lossy();
    let market = (!src.is_dir())
        .then(|| {
            txt.rsplit_once('#')
                .filter(|(r, e)| !r.is_empty() && !e.is_empty())
        })
        .flatten();
    check(
        src.is_dir() || market.is_some(),
        "--claude requires plugin dir or <marketplace>#<entry>",
    )?;
    let bun =
        crate::app::plugins::find_bun().context("BUN_REQUIRED: installing --claude needs Bun")?;
    let adapter = crate::app::plugins::claude_adapter_dir().join("src/main.ts");
    check(
        adapter.is_file(),
        format!("claude adapter not found at {}", adapter.display()),
    )?;
    let mut cmd = tokio::process::Command::new(&bun);
    cmd.arg("run").arg(&adapter).arg("--emit-bundle-manifest");
    if let Some((r, e)) = market {
        cmd.args(["--marketplace", r, "--entry", e]);
    } else {
        cmd.arg("--plugin-dir").arg(src);
    }
    let out = cmd.output().await?;
    check(
        out.status.success(),
        format!(
            "claude adapter failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ),
    )?;
    let emit: Emit = serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim())?;
    let mut files = vec![SourceFile::new("bundle.yaml", emit.manifest.into_bytes())];
    files.extend(
        emit.files
            .into_iter()
            .map(|f| SourceFile::new(f.path, f.content.into_bytes())),
    );
    let bytes = write_public_package(&BundleSource::new(src.display().to_string(), files))?;
    let staging = crate::app::bundle_registry_path()
        .parent()
        .context("no registry parent")?
        .join("staging");
    fs::create_dir_all(&staging)?;
    let ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let p = staging.join(format!("claude-install-{ns}.hyabundle"));
    fs::write(&p, bytes)?;
    Ok(p)
}
async fn verify(
    pkg: &Path,
    policy: NamespaceInstallPolicy,
    scope: WriteScope,
    strict: bool,
    smoke: bool,
    json: bool,
) -> anyhow::Result<()> {
    let (fmt, src_dig, prep_dig, public, smoke_st) = if pkg.is_dir() {
        let src = BundleSource::read_directory(pkg)?;
        let prep = prepare_package(src.clone())?;
        let [b] = prep.bundles() else {
            bail!("bundle source must contain one bundle");
        };
        let arch = write_public_package(&src)?;
        if crate::tool_loader::is_v3_bundle(b) {
            crate::tool_loader::load_bundle_v3(b)?;
        }
        install::report_self_check(bundle_admin::run_check(pkg, b).await?);
        check_tool_arrays(b, strict)?;
        if strict {
            check(
                arch == write_public_package(&src)?,
                "strict check failed: non-deterministic pack",
            )?;
            verify_strict(b, Some(pkg), &[])?;
        }
        let sm = if smoke {
            Some(run_protocol_smoke(&prep, b, Some(pkg), None).await?)
        } else {
            None
        };
        (
            "source",
            None,
            prep.digest().to_owned(),
            bundle_admin::stage_and_inspect(&arch)?,
            sm,
        )
    } else {
        let public = bundle_admin::inspect_installable(pkg)?;
        let [b] = public.prepared.bundles() else {
            bail!("package must contain one bundle");
        };
        if let Some(art) = b.runtime().and_then(|r| r.native_artifact.as_ref()) {
            check(
                art.target == crate::version::TARGET,
                format!(
                    "target mismatch: {} vs {}",
                    art.target,
                    crate::version::TARGET
                ),
            )?;
            crate::tool_loader::check_bundle_v3_compatibility(b)?;
        }
        install::report_self_check(bundle_admin::run_install_check(&public).await?);
        check_tool_arrays(b, strict)?;
        if strict {
            verify_strict(b, None, &public.files)?;
        }
        let sm = if smoke {
            Some(run_protocol_smoke(&public.prepared, b, None, Some(&public.files)).await?)
        } else {
            None
        };
        (
            "public-v1",
            Some(hex::encode(public.source_digest)),
            public.prepared.digest().to_owned(),
            public,
            sm,
        )
    };
    let (b, reg) = (
        &public.prepared.bundles()[0],
        if scope == WriteScope::User {
            bundle_admin::existing_registry().await?
        } else {
            None
        },
    );
    let (id, prev) = (
        b.identity(),
        install::preview_install(&public, policy, scope, reg.as_ref()).await?,
    );
    let act = install::action_label(&prev.action);
    if json {
        let mut obj = serde_json::json!({"name": id.id, "version": id.version, "format": fmt, "kind": b.kind().as_str(), "prepared_digest": prep_dig, "scope": scope.as_str(), "target": prev.target, "action": act, "removes": prev.displaced, "strict": strict.then_some("passed"), "protocol_smoke": smoke_st});
        if let Some(sd) = src_dig {
            obj["source_digest"] = sd.into();
        }
        println!("{}", serde_json::to_string_pretty(&obj)?);
    } else {
        println!(
            "verified {} {}\nformat={fmt}\nkind={}",
            id.id,
            id.version,
            b.kind().as_str()
        );
        if let Some(sd) = src_dig {
            println!("source_digest={sd}");
        }
        println!(
            "prepared_digest={prep_dig}\nscope={}\ntarget={}\naction={act}",
            scope.as_str(),
            prev.target
        );
        for d in prev.displaced {
            println!("removes={d}");
        }
        if strict {
            println!("strict=passed");
        }
        if let Some(s) = smoke_st {
            println!("protocol_smoke={s}");
        }
    }
    Ok(())
}
async fn run_protocol_smoke(
    prep: &PreparedCatalog,
    b: &Bundle,
    dir: Option<&Path>,
    files: Option<&[SourceFile]>,
) -> anyhow::Result<String> {
    let id = &b.identity().id;
    let Some(proc) = prep.bundle_process(id) else {
        return Ok("skipped (no process runtime)".into());
    };
    let tmp = tempfile::tempdir()?;
    let (root, cfg_dir) = (tmp.path().join("bundle"), tmp.path().join("config"));
    let cfg_file = cfg_dir.join("config.yml");
    fs::create_dir_all(&root)?;
    fs::create_dir_all(&cfg_dir)?;
    fs::write(&cfg_file, b"")?;
    let execs: BTreeSet<&str> = b
        .extensions()
        .iter()
        .filter(|r| r.binary_base64.is_some() && !r.stable_id.contains("/library/"))
        .map(|r| r.source_path.as_str())
        .collect();
    let put = |rel: &str, data: &[u8]| -> anyhow::Result<()> {
        let p = root.join(rel);
        if let Some(par) = p.parent() {
            fs::create_dir_all(par)?;
        }
        fs::write(&p, data)?;
        if execs.contains(rel) {
            fs::set_permissions(&p, fs::Permissions::from_mode(0o700))?;
        }
        Ok(())
    };
    if let Some(fs_list) = files {
        for f in fs_list {
            put(f.path(), f.bytes())?;
        }
    } else {
        if let Some(d) = dir {
            for n in ["bundle.yaml", "bundle.hya.md"] {
                if d.join(n).is_file() {
                    fs::write(root.join(n), fs::read(d.join(n))?)?;
                }
            }
        }
        for r in all_resources(b) {
            put(&r.source_path, &r.source_bytes()?)?;
        }
    }
    let (cmd, _) = crate::app::bundle_config::resolve_process_command(
        b.namespace(),
        proc,
        &root,
        &cfg_file,
        &cfg_dir,
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;
    let (prog, args) = cmd.split_first().context("empty process command")?;
    let mut envs = vec![
        ("HYA_BUNDLE_ROOT", root.to_string_lossy().into_owned()),
        ("CLAUDE_PLUGIN_ROOT", root.to_string_lossy().into_owned()),
        (
            "HYA_BUNDLE_CONFIG_FILE",
            cfg_file.to_string_lossy().into_owned(),
        ),
        (
            "HYA_BUNDLE_CONFIG_DIR",
            cfg_dir.to_string_lossy().into_owned(),
        ),
    ];
    let declares_providers = b.runtime().is_some_and(|r| {
        r.capabilities
            .contains(&crate::bundle::PreparedNativeCapability::Providers)
    });
    for k in ["PATH", "HOME"] {
        if let Ok(v) = std::env::var(k) {
            envs.push((k, v));
        }
    }
    if declares_providers {
        for &k in crate::app::bundle_runtime::PROVIDER_FORWARDED_ENV {
            if k != "HOME"
                && let Ok(v) = std::env::var(k)
            {
                envs.push((k, v));
            }
        }
    }
    let mut child = tokio::process::Command::new(prog)
        .args(args)
        .current_dir(&root)
        .env_clear()
        .envs(envs)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let (mut stdin, mut reader, mut stderr) = (
        child.stdin.take().context("stdin")?,
        BufReader::new(child.stdout.take().context("stdout")?),
        child.stderr.take().context("stderr")?,
    );
    let err_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf).await;
        if buf.len() > 8192 {
            buf.drain(..buf.len() - 8192);
        }
        String::from_utf8_lossy(&buf).into_owned()
    });
    let init = serde_json::json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocol_version":1,"host":{"name":"hya","version":crate::version::VERSION}}});
    stdin.write_all(format!("{init}\n").as_bytes()).await?;
    stdin.flush().await?;
    let mut line = String::new();
    if tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
        .await
        .context("initialize timeout")??
        == 0
    {
        let _ = child.start_kill();
        let _ = child.wait().await;
        bail!(
            "protocol smoke: exited before initialize\nstderr: {}",
            err_task.await.unwrap_or_default().trim()
        );
    }
    let reply: serde_json::Value = serde_json::from_str(line.trim())?;
    check(
        reply["jsonrpc"] == "2.0" && reply["id"] == 1 && reply.get("error").is_none(),
        format!("invalid reply: {reply}"),
    )?;
    let res = reply["result"].as_object().context("missing `result`")?;
    check(
        res.get("protocol_version").and_then(|v| v.as_u64()) == Some(1),
        "expected protocol_version 1",
    )?;
    check(
        !res.get("plugin")
            .and_then(|p| p["id"].as_str())
            .unwrap_or_default()
            .trim()
            .is_empty(),
        "missing `plugin.id`",
    )?;
    let mut act_tools = BTreeSet::new();
    for t in res
        .get("tools")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
    {
        let name = t["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .context("tool missing name")?;
        check(
            t["inputSchema"]["type"].as_str() == Some("object"),
            format!("tool `{name}` schema must be object"),
        )?;
        act_tools.insert(name.to_string());
    }
    let names = |k| {
        res.get(k)
            .and_then(|v| v.as_array())
            .into_iter()
            .flatten()
            .filter_map(|v| v["name"].as_str().map(String::from))
            .collect::<BTreeSet<_>>()
    };
    let (dec_tools, dec_hooks, dec_apis): (BTreeSet<_>, BTreeSet<_>, BTreeSet<_>) = (
        b.tools().iter().map(|t| t.local_id.clone()).collect(),
        b.hooks().iter().map(|h| h.local_id.clone()).collect(),
        prep.bundle_apis(id).iter().map(|a| a.id.clone()).collect(),
    );
    check(
        dec_tools == act_tools && dec_hooks == names("hooks") && dec_apis == names("apis"),
        "protocol smoke declaration mismatch",
    )?;
    let plugin_id = res
        .get("plugin")
        .and_then(|p| p["id"].as_str())
        .unwrap_or(id.as_str());
    let act_providers: Vec<crate::plugin::messages::ProviderKindInfo> = match res.get("providers") {
        Some(v) => serde_json::from_value(v.clone())
            .context("protocol smoke: invalid `providers` declaration")?,
        None => Vec::new(),
    };
    crate::plugin::messages::PluginContributionSet {
        providers: act_providers.clone(),
        ..Default::default()
    }
    .validate(plugin_id)
    .map_err(|e| anyhow::anyhow!("protocol smoke: invalid provider declaration: {e}"))?;
    if declares_providers {
        check(
            !act_providers.is_empty(),
            "protocol smoke: bundle declares `capabilities: [providers]` but `initialize` returned no providers",
        )?;
    } else {
        check(
            act_providers.is_empty(),
            "protocol smoke: `initialize` returned `providers` without `capabilities: [providers]`",
        )?;
    }
    let _ = stdin
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"shutdown\",\"params\":{}}\n")
        .await;
    let _ = stdin.flush().await;
    let _ =
        tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut String::new())).await;
    drop(stdin);
    let st = match tokio::time::timeout(Duration::from_secs(2), child.wait()).await {
        Ok(r) => r?,
        Err(_) => {
            let _ = child.start_kill();
            let _ = child.wait().await;
            bail!("shutdown timeout");
        }
    };
    check(
        st.success(),
        format!(
            "protocol smoke non-zero exit {st}\nstderr: {}",
            err_task.await.unwrap_or_default().trim()
        ),
    )?;
    Ok(format!(
        "passed (tools={} hooks={} apis={})",
        dec_tools.len(),
        dec_hooks.len(),
        dec_apis.len()
    ))
}

#[cfg(test)]
mod verify_tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::bundle_tooling::package::{native_library_fixture, validate_native_library_bytes};
    #[tokio::test]
    async fn verify_strict_descriptors_secrets_and_native_headers() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("skills")).unwrap();
        fs::write(dir.path().join("bundle.yaml"), "schema_version: 2\nkind: Bundle\nidentity: { id: acme/s, version: 1.0.0, publisher: acme }\nresources: { skills: [{ id: sk, path: skills/sk.md }] }\n").unwrap();
        fs::write(
            dir.path().join("skills/sk.md"),
            "---\nname: sk\ndescription: ok\n---\nbody\n",
        )
        .unwrap();
        verify_strict(
            &prepare_package(BundleSource::read_directory(dir.path()).unwrap())
                .unwrap()
                .bundles()[0],
            Some(dir.path()),
            &[],
        )
        .unwrap();
        fs::write(
            dir.path().join("skills/sk.md"),
            "---\nname: sk\ndescription: ok\n---\nsk-ant-1234567890abcdef1234\n",
        )
        .unwrap();
        assert!(
            verify_strict(
                &prepare_package(BundleSource::read_directory(dir.path()).unwrap())
                    .unwrap()
                    .bundles()[0],
                Some(dir.path()),
                &[]
            )
            .unwrap_err()
            .to_string()
            .contains("potential secret")
        );
        for t in [
            "x86_64-unknown-linux-gnu",
            "aarch64-unknown-linux-gnu",
            "x86_64-apple-darwin",
            "aarch64-apple-darwin",
        ] {
            validate_native_library_bytes(&native_library_fixture(t), t).unwrap();
        }
        assert!(
            validate_native_library_bytes(
                &native_library_fixture("x86_64-unknown-linux-gnu"),
                "aarch64-apple-darwin"
            )
            .is_err()
        );
    }
    #[tokio::test]
    async fn verify_protocol_smoke_handshake() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("server.sh");
        fs::write(&script, "#!/bin/sh\nwhile IFS= read -r line; do\n  case \"$line\" in\n    *initialize*) printf '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocol_version\":1,\"plugin\":{\"id\":\"smoke\"},\"tools\":[{\"name\":\"ping\",\"inputSchema\":{\"type\":\"object\"}}],\"hooks\":[],\"apis\":[]}}\\n' ;;\n    *shutdown*) printf '{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{}}\\n'; exit 0 ;;\n  esac\ndone\n").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        fs::create_dir_all(dir.path().join("tools")).unwrap();
        fs::write(
            dir.path().join("tools/ping.json"),
            "{\"name\":\"ping\",\"description\":\"ping\",\"parameters\":{\"type\":\"object\"}}",
        )
        .unwrap();
        fs::write(dir.path().join("bundle.yaml"), "schema_version: 2\nkind: Bundle\nidentity: { id: acme/smoke, version: 1.0.0, publisher: acme }\nassets: [{ id: srv, path: server.sh }]\nresources: { tools: [{ id: ping, path: tools/ping.json }] }\nruntime: { kind: js, mode: process, command: [sh, server.sh] }\n").unwrap();
        let prep = prepare_package(BundleSource::read_directory(dir.path()).unwrap()).unwrap();
        assert_eq!(
            run_protocol_smoke(&prep, &prep.bundles()[0], Some(dir.path()), None)
                .await
                .unwrap(),
            "passed (tools=1 hooks=0 apis=0)"
        );
    }
}
