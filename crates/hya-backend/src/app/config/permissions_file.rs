//! User-local permission rules and Project trust.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::SystemTime;

use anyhow::{Context as _, ensure};
use serde::{Deserialize, Deserializer};
use sha2::{Digest as _, Sha256};
use toml_edit::{Array, DocumentMut, Item, TableLike};

use super::str_enum;
use crate::app::agent_model_config::{atomic_replace, lock_for};
use crate::tool::{
    Action, ParsedRule, PermissionModel as PM, PermissionPolicy, PermissionRuleSpec,
};

pub(crate) use crate::engine::catalog_scope::canonical_project_path as canonical_path;
pub use crate::tool::{ProjectTrust, ProjectTrustStatus};
use ProjectTrust as PT;

pub(crate) const DEFAULT_PERMISSIONS_TOML: &str =
    "#:schema https://hya.ed-aisys.com/schema/v3/permissions.json\nschema_version = 1\n";
const PERMS_ENV: &str = "HYA_PERMISSIONS_CONFIG";
const BUCKETS: [RuleBucket; 3] = [RuleBucket::Deny, RuleBucket::Ask, RuleBucket::Allow];
static CLI_TRUST: RwLock<ProjectTrustStatus> = RwLock::new(None);

fn parse_mode<'de, D: Deserializer<'de>>(d: D) -> Result<PM, D::Error> {
    let s = String::deserialize(d)?;
    PM::from_label(&s).ok_or_else(|| {
        serde::de::Error::custom(format!(
            "invalid permission mode {s:?}; expected default, accept_edits, plan, dont_ask, or bypass"
        ))
    })
}
fn opt_mode<'de, D: Deserializer<'de>>(d: D) -> Result<Option<PM>, D::Error> {
    parse_mode(d).map(Some)
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionsFile {
    pub schema_version: u32,
    #[serde(default, deserialize_with = "parse_mode")]
    pub default_mode: PM,
    #[serde(default)]
    pub bypass_ignores_deny: bool,
    #[serde(default)]
    pub deny: Vec<String>,
    #[serde(default)]
    pub ask: Vec<String>,
    #[serde(default)]
    pub allow: Vec<String>,
    #[serde(default)]
    remembered: Vec<RememberedRule>,
    #[serde(default)]
    pub additional_directories: Vec<PathBuf>,
    #[serde(default)]
    pub(crate) presets: BTreeMap<String, PermissionPresetConfig>,
    #[serde(default)]
    pub projects: BTreeMap<String, ProjectPermissionsConfig>,
}
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct PermissionPresetConfig {
    #[serde(deserialize_with = "opt_mode")]
    pub default_mode: Option<PM>,
    pub bypass_ignores_deny: Option<bool>,
    pub deny: Vec<String>,
    pub ask: Vec<String>,
    pub allow: Vec<String>,
    pub additional_directories: Vec<PathBuf>,
}
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProjectPermissionsConfig {
    pub trust: ProjectTrustStatus,
    pub updated_at: Option<String>,
    #[serde(deserialize_with = "opt_mode")]
    pub default_mode: Option<PM>,
    pub bypass_ignores_deny: Option<bool>,
    pub deny: Vec<String>,
    pub ask: Vec<String>,
    pub allow: Vec<String>,
    remembered: Vec<RememberedRule>,
    pub additional_directories: Vec<PathBuf>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RememberedRule {
    rule: String,
    pub(crate) action: Action,
    pattern: Option<String>,
}
#[derive(Debug)]
pub(crate) struct ProjectTrustSnapshot {
    pub canonical_path: PathBuf,
    pub trust: ProjectTrustStatus,
    pub detected_artifacts: Vec<String>,
}
#[derive(Debug, Default)]
pub(crate) struct RootsTrust {
    pub has_blocked: bool,
    pub trusted_all_roots: Vec<PathBuf>,
    pub undecided_roots: Vec<PathBuf>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoredPermissionRule {
    pub id: String,
    pub scope: PermissionRuleScope,
    pub bucket: RuleBucket,
    pub rule: String,
    remembered_action: Option<Action>,
}

str_enum!(pub(crate) enum RuleBucket { Deny => "deny", Ask => "ask", Allow => "allow" });

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PermissionRuleScope {
    Global,
    Project(PathBuf),
}

fn rem_pat(rule: &str) -> Option<(&str, &str)> {
    rule.strip_suffix(')')?
        .split_once('(')
        .filter(|(t, p)| !t.is_empty() && !p.is_empty())
}

impl RememberedRule {
    pub(crate) fn selector(&self) -> anyhow::Result<(&str, bool)> {
        let (tool, pat) = rem_pat(&self.rule)
            .with_context(|| format!("invalid remembered permission rule {}", self.rule))?;
        let (sel, a) = (self.pattern.as_deref().unwrap_or(pat), self.action.as_str());
        ensure!(
            self.pattern.is_none() || matches!(self.action, Action::Tool | Action::Mcp),
            "alternate selector requires a Tool or Mcp rule"
        );
        let norm = (a == "bash_simple" && tool == "Bash" && pat.ends_with(" *"))
            || matches!(
                (a, tool),
                ("bash_exact", "Bash") | ("websearch_exact", "WebSearch")
            )
            || (a == "webfetch_origin" && tool == "WebFetch" && pat.ends_with("/*"));
        let exact = if self.action == Action::ExternalDirectory {
            !pat.contains('\\')
                && ParsedRule::parse(&crate::tool::format_rule_for_grant(
                    Action::ExternalDirectory,
                    pat,
                ))
                .is_ok()
        } else {
            !sel.is_empty() && !sel.contains('*')
        };
        ensure!(
            norm || exact,
            "invalid remembered permission rule {}",
            self.rule
        );
        Ok((sel, norm))
    }
}

impl PermissionsFile {
    pub(crate) fn remembered<'a>(
        &'a self,
        roots: &[PathBuf],
    ) -> anyhow::Result<Vec<&'a RememberedRule>> {
        if roots.is_empty() {
            return Ok(self.remembered.iter().collect());
        }
        let mut out = Vec::new();
        for r in roots {
            if let Some(p) = self.projects.get(&project_key(r)?) {
                out.extend(&p.remembered);
            }
        }
        Ok(out)
    }
}

pub(crate) fn permissions_path_from_report(
    cfg: &Path,
    r: &super::EffectiveConfigReport,
) -> PathBuf {
    super::user_file_path(
        cfg,
        r,
        PERMS_ENV,
        "permissions_file",
        r.settings.file.permissions_file.as_deref(),
        "permissions.toml",
    )
}
pub(crate) fn active_permissions_path() -> anyhow::Result<PathBuf> {
    path_for_config(&super::active_config_path())
}
pub(crate) fn path_for_config(cfg: &Path) -> anyhow::Result<PathBuf> {
    if let Some(p) = super::env_path(PERMS_ENV) {
        return Ok(p);
    }
    Ok(permissions_path_from_report(
        cfg,
        &super::load_existing_layers(cfg, &[])?,
    ))
}
pub(crate) fn set_cli_trust_override(t: ProjectTrustStatus) {
    *CLI_TRUST.write().unwrap_or_else(|e| e.into_inner()) = t;
}
pub(crate) fn cli_trust_override() -> ProjectTrustStatus {
    *CLI_TRUST.read().unwrap_or_else(|e| e.into_inner())
}

fn project_key(path: &Path) -> anyhow::Result<String> {
    canonical_path(path)?
        .into_os_string()
        .into_string()
        .map_err(|_| anyhow::anyhow!("Project root is not a UTF-8 path: {}", path.display()))
}

fn parse(raw: &str) -> anyhow::Result<PermissionsFile> {
    let mut f: PermissionsFile = super::parse_toml_err(raw, "permissions.toml")?;
    ensure!(
        f.schema_version == 1,
        "permissions.toml requires schema_version = 1"
    );
    let mut entries = Vec::new();
    for (k, v) in std::mem::take(&mut f.projects) {
        ensure!(
            Path::new(&k).is_absolute(),
            "expected an absolute Project root: {k}"
        );
        // A stale recorded root must not make the whole file unusable; it stays inert.
        let c = project_key(Path::new(&k)).unwrap_or_else(|e| {
            tracing::warn!(project = %k, "keeping unresolvable Project root as recorded: {e:#}");
            k.clone()
        });
        entries.push((k, c, v));
    }
    // An exact canonical key wins over other keys that now resolve to the same root.
    entries.sort_by_key(|(k, c, _)| k != c);
    for (k, c, v) in entries {
        let key = if f.projects.contains_key(&c) {
            tracing::warn!(project = %k, root = %c, "ignoring permissions table that resolves to an already recorded Project root");
            k
        } else {
            c
        };
        ensure!(
            f.projects.insert(key.clone(), v).is_none(),
            "multiple permissions tables use Project key {key}"
        );
    }
    Ok(f)
}

pub(super) fn read(path: &Path) -> anyhow::Result<(Option<fs::Metadata>, String)> {
    use std::io::Read as _;
    let mut f = match fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok((None, DEFAULT_PERMISSIONS_TOML.into()));
        }
        Err(e) => return Err(e).with_context(|| format!("open {}", path.display())),
    };
    let (meta, mut raw) = (f.metadata()?, String::new());
    f.read_to_string(&mut raw)
        .with_context(|| format!("read {}", path.display()))?;
    Ok((Some(meta), raw))
}

fn recorded_trust(f: &PermissionsFile, canon: &Path) -> ProjectTrustStatus {
    let at = |p: &Path| p.to_str().and_then(|k| f.projects.get(k))?.trust;
    if canon.ancestors().any(|p| at(p) == Some(PT::None)) {
        Some(PT::None)
    } else {
        at(canon)
    }
}

pub(crate) fn inspect_project_trust(
    cfg: &Path,
    dir: &Path,
) -> anyhow::Result<ProjectTrustSnapshot> {
    inspect_trust_snapshot(&parse(&read(&path_for_config(cfg)?)?.1)?, dir)
}

pub(crate) fn inspect_trust_snapshot(
    f: &PermissionsFile,
    dir: &Path,
) -> anyhow::Result<ProjectTrustSnapshot> {
    let (canon, mut detected_artifacts) = (canonical_path(dir)?, Vec::new());
    for a in [
        ".hya/config.toml",
        ".hya/config.local.toml",
        ".hya/bundles",
        ".hya/plugins",
        ".hya/workflows",
        ".hya/commands",
        ".hya/skills",
        ".agents/skills",
    ] {
        if canon.join(a).try_exists()? {
            detected_artifacts.push(a.into());
        }
    }
    Ok(ProjectTrustSnapshot {
        trust: recorded_trust(f, &canon),
        canonical_path: canon,
        detected_artifacts,
    })
}

pub(crate) fn effective_roots_trust(f: &PermissionsFile, roots: &[PathBuf]) -> RootsTrust {
    roots_trust(f, roots, None)
}
pub(crate) fn runtime_roots_trust(f: &PermissionsFile, roots: &[PathBuf]) -> RootsTrust {
    roots_trust(f, roots, cli_trust_override())
}

fn roots_trust(f: &PermissionsFile, roots: &[PathBuf], ov: ProjectTrustStatus) -> RootsTrust {
    let mut res = RootsTrust::default();
    for root in roots {
        let Ok(canon) = canonical_path(root) else {
            res.has_blocked = true;
            continue;
        };
        let rec = recorded_trust(f, &canon);
        if rec.is_none() {
            res.undecided_roots.push(root.clone());
        }
        match if rec == Some(PT::None) {
            rec
        } else {
            ov.or(rec)
        } {
            Some(PT::None) => res.has_blocked = true,
            Some(PT::All) => res.trusted_all_roots.push(root.clone()),
            _ => {}
        }
    }
    res
}

pub(crate) fn path_is_blocked(f: &PermissionsFile, path: &Path) -> anyhow::Result<bool> {
    Ok(cli_trust_override() == Some(PT::None)
        || recorded_trust(f, &canonical_path(path)?) == Some(PT::None))
}

/// Restrictiveness order used when Project roots select different modes.
fn mode_rank(m: PM) -> u8 {
    match m {
        PM::DontAsk => 0,
        PM::Plan => 1,
        PM::Default => 2,
        PM::AcceptEdits => 3,
        PM::Bypass => 4,
    }
}

macro_rules! ext {
    ($s:expr, $x:expr) => {{
        $s.deny.extend_from_slice(&$x.deny);
        $s.ask.extend_from_slice(&$x.ask);
        $s.allow.extend_from_slice(&$x.allow);
        $s.additional_directories
            .extend_from_slice(&$x.additional_directories);
    }};
}

fn compile(mut spec: PermissionRuleSpec) -> anyhow::Result<PermissionPolicy> {
    let mut existing = Vec::new();
    for dir in spec.additional_directories {
        ensure!(
            dir.is_absolute(),
            "expected an absolute additional directory: {}",
            dir.display()
        );
        match fs::metadata(&dir) {
            Ok(m) => {
                ensure!(
                    m.is_dir(),
                    "additional directory is not a directory: {}",
                    dir.display()
                );
                existing.push(dir);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tracing::warn!(directory = %dir.display(), "skipping missing additional permission directory");
            }
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("inspect additional directory {}", dir.display()));
            }
        }
    }
    spec.additional_directories = existing;
    Ok(PermissionPolicy::compile(spec)?)
}

pub(crate) fn compile_effective_policy(
    f: &PermissionsFile,
    preset: Option<&str>,
    roots: &[PathBuf],
    cli: Option<PM>,
) -> anyhow::Result<PermissionPolicy> {
    compile(effective_permission_spec(f, preset, roots, cli)?)
}

pub fn effective_permission_spec(
    f: &PermissionsFile,
    preset: Option<&str>,
    roots: &[PathBuf],
    cli: Option<PM>,
) -> anyhow::Result<PermissionRuleSpec> {
    let project_trust = (!roots.is_empty()).then(|| {
        let t = runtime_roots_trust(f, roots);
        if t.has_blocked {
            PT::None
        } else if t.trusted_all_roots.len() == roots.len() {
            PT::All
        } else {
            PT::Limited
        }
    });
    let mut spec = PermissionRuleSpec {
        default_mode: f.default_mode,
        bypass_ignores_deny: f.bypass_ignores_deny,
        project_trust,
        ..Default::default()
    };
    ext!(spec, f);
    if let Some(name) = preset {
        let p = f
            .presets
            .get(name)
            .with_context(|| format!("unknown permission preset {name:?}"))?;
        spec.default_mode = p.default_mode.unwrap_or(spec.default_mode);
        spec.bypass_ignores_deny = p.bypass_ignores_deny.unwrap_or(spec.bypass_ignores_deny);
        ext!(spec, p);
    }
    let (mut p_mode, mut bypass) = (None, None);
    for root in roots {
        let proj = f.projects.get(&project_key(root)?);
        let rb = proj
            .and_then(|p| p.bypass_ignores_deny)
            .unwrap_or(spec.bypass_ignores_deny);
        bypass = Some(bypass.unwrap_or(true) && rb);
        if let Some(p) = proj {
            if let Some(m) = p.default_mode {
                p_mode = Some(p_mode.map_or(m, |prev| {
                    if mode_rank(m) < mode_rank(prev) {
                        m
                    } else {
                        prev
                    }
                }));
            }
            ext!(spec, p);
        }
    }
    spec.default_mode = cli.or(p_mode).unwrap_or(spec.default_mode);
    spec.bypass_ignores_deny = bypass.unwrap_or(spec.bypass_ignores_deny);
    Ok(spec)
}

fn validate(f: &PermissionsFile) -> anyhow::Result<()> {
    let mut spec = PermissionRuleSpec::default();
    ext!(spec, f);
    for p in f.presets.values() {
        ext!(spec, p);
    }
    for p in f.projects.values() {
        ext!(spec, p);
    }
    for r in f
        .remembered
        .iter()
        .chain(f.projects.values().flat_map(|p| &p.remembered))
    {
        r.selector()?;
    }
    compile(spec).map(|_| ())
}

#[derive(Debug, PartialEq)]
struct Stamp(Option<SystemTime>, [u8; 32]);
fn stamp(meta: Option<fs::Metadata>, raw: &str) -> Stamp {
    Stamp(
        meta.and_then(|m| m.modified().ok()),
        Sha256::digest(raw.as_bytes()).into(),
    )
}

#[derive(Debug)]
pub struct PermissionsStore {
    path: PathBuf,
    preset: Option<String>,
    /// Last load error; the snapshot then stays at the last valid file.
    state: Mutex<(Option<Stamp>, Arc<PermissionsFile>, Option<String>)>,
}

pub(super) fn parse_validated(
    raw: &str,
    path: &Path,
    preset: Option<&str>,
) -> anyhow::Result<PermissionsFile> {
    let f = parse(raw).with_context(|| format!("load {}", path.display()))?;
    validate(&f)
        .and_then(|()| compile_effective_policy(&f, preset, &[], None))
        .with_context(|| format!("validate {}", path.display()))?;
    Ok(f)
}

impl PermissionsStore {
    fn lock(
        &self,
    ) -> std::sync::MutexGuard<'_, (Option<Stamp>, Arc<PermissionsFile>, Option<String>)> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
    pub(super) fn preset(&self) -> Option<&str> {
        self.preset.as_deref()
    }
    pub fn open(path: PathBuf) -> anyhow::Result<Self> {
        Self::with_preset(path, None)
    }
    pub(crate) fn with_preset(path: PathBuf, preset: Option<String>) -> anyhow::Result<Self> {
        let (meta, raw) = read(&path)?;
        let snap = parse_validated(&raw, &path, preset.as_deref())?;
        Ok(Self {
            path,
            preset,
            state: Mutex::new((Some(stamp(meta, &raw)), Arc::new(snap), None)),
        })
    }
    pub fn snapshot(&self) -> Arc<PermissionsFile> {
        self.lock().1.clone()
    }
    pub(crate) fn load_error(&self) -> Option<String> {
        self.lock().2.clone()
    }
    pub(crate) fn reload_if_changed(&self) -> anyhow::Result<bool> {
        let mut st = self.lock();
        let (meta, raw) = read(&self.path).inspect_err(|e| {
            // Revalidate after a read failure even if the same contents return.
            st.0 = None;
            st.2 = Some(format!("{e:#}"));
        })?;
        let cur = stamp(meta, &raw);
        if st.0.as_ref() == Some(&cur) {
            return Ok(false);
        }
        let same = st.0.as_ref().is_some_and(|last| last.1 == cur.1);
        st.0 = Some(cur);
        if same {
            return Ok(false);
        }
        match parse_validated(&raw, &self.path, self.preset.as_deref()) {
            Ok(f) => {
                (st.1, st.2) = (Arc::new(f), None);
                Ok(true)
            }
            Err(e) => {
                st.2 = Some(format!("{e:#}"));
                Err(e)
            }
        }
    }
}

impl StoredPermissionRule {
    pub(crate) fn remove(&self, cfg: &Path) -> anyhow::Result<bool> {
        let dir = match &self.scope {
            PermissionRuleScope::Global => None,
            PermissionRuleScope::Project(d) => Some(d.as_path()),
        };
        edit_rule(
            cfg,
            dir,
            Some(self.bucket),
            &self.rule,
            self.remembered_action.as_ref(),
            true,
        )
    }
}

fn edit(
    cfg: &Path,
    f: impl FnOnce(&mut DocumentMut) -> anyhow::Result<bool>,
) -> anyhow::Result<(PathBuf, bool)> {
    let path = path_for_config(cfg)?;
    let changed = edit_at(&path, f, |_| Ok(()))?;
    Ok((path, changed))
}

pub(super) fn edit_at(
    path: &Path,
    f: impl FnOnce(&mut DocumentMut) -> anyhow::Result<bool>,
    check: impl FnOnce(&PermissionsFile) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    let _l = lock_for(path)?;
    let (_, raw) = read(path)?;
    validate(&parse(&raw)?)?;
    let mut doc: DocumentMut = raw
        .parse()
        .map_err(|_| anyhow::anyhow!("cannot edit {}", path.display()))?;
    let changed = f(&mut doc)?;
    if changed {
        let s = doc.to_string();
        let candidate = parse(&s)?;
        validate(&candidate)?;
        check(&candidate)?;
        atomic_replace(path, &s, None)?;
    }
    Ok(changed)
}

fn ensure_child<'a>(
    t: &'a mut dyn TableLike,
    key: &str,
    inline: bool,
) -> anyhow::Result<&'a mut dyn TableLike> {
    if !t.contains_key(key) {
        let item = if inline {
            Item::Value(toml_edit::InlineTable::new().into())
        } else {
            let mut tbl = toml_edit::Table::new();
            tbl.set_implicit(true);
            Item::Table(tbl)
        };
        t.insert(key, item);
    }
    t.get_mut(key)
        .and_then(Item::as_table_like_mut)
        .context("expected a permissions table")
}

fn scope_table<'a>(
    doc: &'a mut DocumentMut,
    key: Option<&str>,
) -> anyhow::Result<&'a mut dyn TableLike> {
    let root = doc.as_table_mut();
    let Some(key) = key else { return Ok(root) };
    let inline = root.get("projects").is_some_and(Item::is_inline_table);
    let ps = ensure_child(root, "projects", false)?;
    // Match `parse`: prefer the exact key, then the first alias in lexical order.
    let ex = if ps.contains_key(key) {
        None
    } else {
        ps.iter()
            .map(|(sp, _)| sp)
            .filter(|sp| project_key(Path::new(sp)).is_ok_and(|c| c == key))
            .min()
            .map(str::to_owned)
    };
    ensure_child(ps, ex.as_deref().unwrap_or(key), inline)
}

fn rule_arr(item: &mut Item) -> Option<&mut Array> {
    if item.is_array_of_tables() {
        item.make_value();
    }
    item.as_array_mut()
}

fn ensure_arr<'a>(t: &'a mut dyn TableLike, key: &str) -> anyhow::Result<&'a mut Array> {
    if !t.contains_key(key) {
        t.insert(key, toml_edit::value(Array::new()));
    }
    t.get_mut(key)
        .and_then(rule_arr)
        .context("expected a rule array")
}

fn rem_match(v: &toml_edit::Value, rule: &str, act: Option<&Action>) -> bool {
    v.as_inline_table().is_some_and(|e| {
        e.get("rule").and_then(toml_edit::Value::as_str) == Some(rule)
            && act.is_none_or(|a| {
                e.get("action")
                    .and_then(toml_edit::Value::as_str)
                    .is_some_and(|n| n.eq_ignore_ascii_case(a.as_str()))
            })
    })
}

pub fn set_project_trust(cfg: &Path, dir: &Path, trust: PT) -> anyhow::Result<PathBuf> {
    let key = project_key(dir)?;
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
    Ok(edit(cfg, |doc| {
        let t = scope_table(doc, Some(&key))?;
        super::set_value(t, "trust", trust.as_str());
        super::set_value(t, "updated_at", now.as_str());
        Ok(true)
    })?
    .0)
}

pub(crate) fn add_permission_rule(
    cfg: &Path,
    dir: Option<&Path>,
    bucket: RuleBucket,
    rule: &str,
) -> anyhow::Result<bool> {
    ParsedRule::parse(rule)?;
    let key = dir.map(project_key).transpose()?;
    Ok(edit(cfg, |doc| {
        let arr = ensure_arr(scope_table(doc, key.as_deref())?, bucket.as_str())?;
        if arr.iter().any(|v| v.as_str() == Some(rule)) {
            return Ok(false);
        }
        arr.push(rule);
        Ok(true)
    })?
    .1)
}

pub(crate) fn add_remembered_rule(
    cfg: &Path,
    dir: Option<&Path>,
    action: Action,
    rule: &str,
    pat: &str,
) -> anyhow::Result<()> {
    let key = dir.map(project_key).transpose()?;
    edit(cfg, |doc| {
        let arr = ensure_arr(scope_table(doc, key.as_deref())?, "remembered")?;
        if arr.iter().any(|v| rem_match(v, rule, Some(&action))) {
            return Ok(false);
        }
        let mut e = toml_edit::InlineTable::new();
        e.insert("rule", rule.into());
        e.insert("action", action.as_str().into());
        if rem_pat(rule).is_some_and(|(_, d)| d != pat) {
            e.insert("pattern", pat.into());
        }
        arr.push(e);
        Ok(true)
    })?;
    Ok(())
}

pub(crate) fn remove_permission_rule(
    cfg: &Path,
    dir: Option<&Path>,
    bucket: Option<RuleBucket>,
    rule: &str,
) -> anyhow::Result<bool> {
    edit_rule(cfg, dir, bucket, rule, None, false)
}

fn edit_rule(
    cfg: &Path,
    dir: Option<&Path>,
    bucket: Option<RuleBucket>,
    rule: &str,
    rem_act: Option<&Action>,
    by_id: bool,
) -> anyhow::Result<bool> {
    let key = if by_id {
        dir.map(|d| {
            d.to_str()
                .map(str::to_owned)
                .context("non-UTF-8 Project key")
        })
        .transpose()?
    } else {
        dir.map(project_key).transpose()?
    };
    let retain = |arr: &mut Array, keep: &mut dyn FnMut(&toml_edit::Value) -> bool| {
        let n = arr.len();
        arr.retain(keep);
        arr.len() != n
    };
    Ok(edit(cfg, |doc| {
        let (t, mut ch) = (scope_table(doc, key.as_deref())?, false);
        for c in BUCKETS {
            if rem_act.is_none()
                && bucket.is_none_or(|b| b == c)
                && let Some(arr) = t.get_mut(c.as_str()).and_then(Item::as_array_mut)
            {
                ch |= retain(arr, &mut |v| v.as_str() != Some(rule));
            }
        }
        if (!by_id || rem_act.is_some())
            && bucket.is_none_or(|b| b == RuleBucket::Allow)
            && let Some(arr) = t.get_mut("remembered").and_then(rule_arr)
        {
            ch |= retain(arr, &mut |v| !rem_match(v, rule, rem_act));
        }
        Ok(ch)
    })?
    .1)
}

pub(crate) fn list_permission_rules(cfg: &Path) -> anyhow::Result<Vec<StoredPermissionRule>> {
    let (f, mut out) = (parse(&read(&path_for_config(cfg)?)?.1)?, Vec::new());
    let mut push = |key: Option<&str>, lists: [Vec<String>; 3], rem: Vec<RememberedRule>| {
        let reg = BUCKETS
            .into_iter()
            .zip(lists)
            .flat_map(|(b, l)| l.into_iter().map(move |r| (b, r, None)));
        let all = reg.chain(
            rem.into_iter()
                .map(|e| (RuleBucket::Allow, e.rule, Some(e.action))),
        );
        for (bucket, rule, rem_act) in all {
            let mut h = Sha256::new();
            for s in [key.unwrap_or_default(), "\0", bucket.as_str(), "\0", &rule] {
                h.update(s);
            }
            if let Some(a) = &rem_act {
                h.update(b"\0remembered\0");
                h.update(a.as_str());
            }
            out.push(StoredPermissionRule {
                id: format!("{:x}", h.finalize()),
                scope: key.map_or(PermissionRuleScope::Global, |k| {
                    PermissionRuleScope::Project(k.into())
                }),
                bucket,
                rule,
                remembered_action: rem_act,
            });
        }
    };
    push(None, [f.deny, f.ask, f.allow], f.remembered);
    for (k, e) in f.projects {
        push(Some(&k), [e.deny, e.ask, e.allow], e.remembered);
    }
    Ok(out)
}

pub(crate) fn list_project_trusts(cfg: &Path) -> anyhow::Result<Vec<(PathBuf, PT)>> {
    Ok(parse(&read(&path_for_config(cfg)?)?.1)?
        .projects
        .into_iter()
        .filter_map(|(k, e)| Some((k.into(), e.trust?)))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trust_and_effective_policy_rules() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let canon = dir.path().canonicalize()?;
        let f = parse(&format!(
            "schema_version = 1\ndeny = ['Bash(git push *)']\nallow = ['Bash(git status *)']\n[presets.review]\ndefault_mode = 'dont_ask'\n[projects.\"{}\"]\ntrust = 'all'\n",
            canon.display()
        ))?;
        let spec = effective_permission_spec(&f, Some("review"), &[canon], None)?;
        assert_eq!(spec.default_mode, PM::DontAsk);
        assert_eq!(spec.project_trust, Some(PT::All));
        Ok(())
    }

    #[test]
    fn unresolvable_or_colliding_project_keys_keep_the_file_loadable() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        fs::write(root.join("file"), "")?;
        std::os::unix::fs::symlink(root.join("loop"), root.join("loop"))?;
        let healthy = root.join("healthy");
        fs::create_dir(&healthy)?;
        std::os::unix::fs::symlink(&healthy, root.join("alias"))?;
        let perms = root.join("permissions.toml");
        for (stale, trust) in [
            (root.join("file/sub"), "all"),
            (root.join("loop/sub"), "all"),
            (root.join("alias"), "none"),
        ] {
            fs::write(
                &perms,
                format!(
                    "schema_version = 1\n[projects.\"{}\"]\ntrust = 'all'\n[projects.\"{}\"]\ntrust = '{trust}'\n",
                    healthy.display(),
                    stale.display()
                ),
            )?;
            let f = PermissionsStore::open(perms.clone())?.snapshot();
            assert_eq!(recorded_trust(&f, &healthy), Some(PT::All));
            assert!(f.projects.contains_key(stale.to_str().unwrap_or_default()));

            let mut env = crate::app::test_env::EnvGuard::new();
            env.set(PERMS_ENV, &perms);
            set_project_trust(&root.join("config.toml"), &healthy, PT::Limited)?;
            drop(env);
            let f = PermissionsStore::open(perms.clone())?.snapshot();
            assert_eq!(recorded_trust(&f, &healthy), Some(PT::Limited));
        }
        Ok(())
    }

    #[test]
    fn unreadable_reload_reports_error_until_original_contents_return() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let perms = tmp.path().join("permissions.toml");
        let valid = "schema_version = 1\ndeny = ['Read(.env)']\n";
        fs::write(&perms, valid)?;
        let store = PermissionsStore::open(perms.clone())?;

        fs::write(&perms, b"schema_version = 1\n# caf\xe9\n")?;
        assert!(store.reload_if_changed().is_err());
        assert_eq!(store.snapshot().deny, ["Read(.env)"]);
        assert!(store.load_error().is_some_and(|e| e.contains("UTF-8")));

        fs::write(&perms, valid)?;
        store.reload_if_changed()?;
        assert_eq!(store.load_error(), None);
        assert_eq!(store.snapshot().deny, ["Read(.env)"]);
        Ok(())
    }

    #[test]
    fn invalid_reload_keeps_reporting_until_fixed() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let perms = tmp.path().join("permissions.toml");
        fs::write(&perms, "schema_version = 1\n")?;
        let store = PermissionsStore::open(perms.clone())?;
        fs::write(
            &perms,
            "schema_version = 1\ndeny = ['Bash(rm *)']\ndefualt_mode = 'ask'\n",
        )?;
        assert!(store.reload_if_changed().is_err());
        assert!(!store.reload_if_changed()?);
        assert!(
            store
                .load_error()
                .is_some_and(|e| e.contains("defualt_mode"))
        );
        assert!(store.snapshot().deny.is_empty());
        fs::write(&perms, "schema_version = 1\ndeny = ['Bash(rm *)']\n")?;
        assert!(store.reload_if_changed()?);
        assert_eq!(store.load_error(), None);
        assert_eq!(store.snapshot().deny, ["Bash(rm *)"]);
        Ok(())
    }
}
