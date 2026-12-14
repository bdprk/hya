//! Catalog scope resolution, slash-command discovery/expansion, and skill discovery.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use hya_native_v3_wire::domain::SessionId;
use serde::Deserialize;

use crate::bundle::Bundle;
use crate::core_kernel::CoreError;
use crate::engine::catalog_scope::{inert_catalog_dirs, trusted_workdir};
use crate::engine::{BundleCommandTemplate, BundleRefresh, CatalogScope, TurnBinding};
use crate::server::ServerState;
use crate::server::v2::V2Error;
use crate::tool::{SkillCatalogEntry, SkillCatalogOrigin, SkillDiagnostic};

pub(crate) const SKILL_COMMAND_PREFIX: &str = "skill:";

#[derive(Clone)]
pub(crate) struct CatalogPlace {
    scope: CatalogScope,
    workdir: Option<PathBuf>,
    trusted_roots: Option<Vec<PathBuf>>,
    binding: Option<TurnBinding>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BundleCommandsManifest {
    schema_version: u32,
    commands: Vec<BundleCommandEntry>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BundleCommandEntry {
    name: String,
    description: String,
    template: String,
    #[serde(default)]
    hints: Vec<String>,
    #[serde(default)]
    subtask: Option<bool>,
}

#[derive(Clone)]
pub(crate) struct SkillInfo {
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) location: String,
    pub(crate) dir: Option<String>,
    pub(crate) path: String,
    pub(crate) content: String,
    pub(crate) source: &'static str,
    pub(crate) disable_model_invocation: bool,
    pub(crate) bundle_id: Option<String>,
}

pub(crate) struct CommandDiagnostic {
    pub(crate) path: PathBuf,
    pub(crate) kind: &'static str,
    pub(crate) message: String,
}

#[derive(Clone)]
enum Expansion {
    None,
    Template,
    Skill {
        location: String,
        dir: Option<String>,
    },
}

pub(crate) struct CommandInfo {
    pub(crate) name: String,
    pub(crate) description: Option<String>,
    pub(crate) agent: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) source: &'static str,
    expansion: Expansion,
    pub(crate) template: String,
    pub(crate) argument_hint: Option<String>,
    pub(crate) hints: Vec<String>,
    pub(crate) subtask: Option<bool>,
    pub(crate) scope: &'static str,
}

#[derive(Default, Deserialize)]
struct Frontmatter {
    description: Option<String>,
    #[serde(rename = "argument-hint")]
    argument_hint: Option<String>,
    agent: Option<String>,
    model: Option<String>,
    subtask: Option<bool>,
}

impl CatalogPlace {
    pub(crate) fn global() -> Self {
        Self {
            scope: CatalogScope::Global,
            workdir: None,
            trusted_roots: None,
            binding: None,
        }
    }
    pub(crate) async fn for_directory(
        st: &ServerState,
        dir: Option<PathBuf>,
    ) -> Result<Self, CoreError> {
        Ok(
            match st
                .engine
                .catalog_scope_for_directory(dir.as_deref())
                .await?
            {
                CatalogScope::Global => Self::global(),
                scope => Self {
                    scope,
                    workdir: dir,
                    trusted_roots: None,
                    binding: None,
                },
            },
        )
    }
    pub(crate) async fn for_session(st: &ServerState, s: SessionId) -> Result<Self, CoreError> {
        Ok(Self::from_binding(
            st,
            st.engine.acquire_session_catalog(s).await?,
        ))
    }
    pub(crate) fn from_binding(st: &ServerState, b: TurnBinding) -> Self {
        Self {
            scope: b.scope().clone(),
            workdir: Some(b.workdir().to_path_buf()),
            trusted_roots: Self::trusted(st, &b),
            binding: Some(b),
        }
    }
    fn trusted(st: &ServerState, b: &TurnBinding) -> Option<Vec<PathBuf>> {
        b.trusted_skill_roots()
            .map(<[PathBuf]>::to_vec)
            .or_else(|| st.permissions_control.is_some().then(Vec::new))
    }
    pub(crate) fn scope(&self) -> &CatalogScope {
        &self.scope
    }
    pub(crate) fn workdir(&self) -> Option<&Path> {
        self.workdir.as_deref()
    }
    pub(crate) fn roots(&self) -> &[PathBuf] {
        self.scope.project_roots()
    }
    pub(crate) async fn with_trust(mut self, st: &ServerState) -> Result<Self, CoreError> {
        if self.workdir.is_some() {
            let b = self.bind(st).await?;
            self.trusted_roots = Self::trusted(st, &b);
            self.binding = Some(b);
        }
        Ok(self)
    }
    pub(crate) fn inert_workdir_and_roots(&self) -> (Option<&Path>, &[PathBuf]) {
        match &self.trusted_roots {
            Some(r) => (
                self.workdir()
                    .filter(|d| trusted_workdir(d, self.scope.roots(), r)),
                r,
            ),
            None => (self.workdir(), self.roots()),
        }
    }
    pub(crate) fn dirs(&self) -> Vec<&Path> {
        let (w, r) = self.inert_workdir_and_roots();
        inert_catalog_dirs(w, r)
    }
    pub(crate) async fn refresh_bundles(
        &self,
        st: &ServerState,
    ) -> Result<BundleRefresh, CoreError> {
        st.engine
            .refresh_bundles(&self.scope, self.workdir().unwrap_or(Path::new("")))
            .await
    }
    pub(crate) async fn bind(&self, st: &ServerState) -> Result<TurnBinding, CoreError> {
        if let Some(b) = &self.binding {
            return Ok(b.clone());
        }
        st.engine
            .bind_scope_runtime(&self.scope, self.workdir().unwrap_or(Path::new("")))
            .await
    }
}

pub fn commands_from_bundles<'a>(
    bundles: impl IntoIterator<Item = &'a Bundle>,
) -> Result<Vec<BundleCommandTemplate>, String> {
    let mut out = Vec::new();
    for b in bundles {
        let Some(asset) = b.extensions().iter().find(|a| a.local_id == "commands") else {
            continue;
        };
        let bid = &b.identity().id;
        let m: BundleCommandsManifest = serde_norway::from_str(&asset.content)
            .map_err(|e| format!("{bid} commands asset: {e}"))?;
        if m.schema_version != 1 {
            return Err(format!(
                "{bid}: unsupported commands schema {}",
                m.schema_version
            ));
        }
        for c in m.commands {
            let template = b
                .extensions()
                .iter()
                .find(|a| a.local_id == c.template)
                .map(|a| a.content.clone())
                .ok_or_else(|| format!("{bid}: missing `{}` template asset", c.template))?;
            out.push(BundleCommandTemplate {
                name: c.name,
                description: c.description,
                template,
                hints: c.hints,
                subtask: c.subtask,
            });
        }
    }
    Ok(out)
}

fn skill_info(s: SkillCatalogEntry, place: &CatalogPlace) -> SkillInfo {
    let path = s.path.to_string_lossy().into_owned();
    let location = if s.origin == SkillCatalogOrigin::Embedded {
        "<built-in>".into()
    } else {
        path.clone()
    };
    let in_proj = || {
        place
            .workdir()
            .into_iter()
            // Discovery returns physical paths even for an aliased directory.
            .chain(place.scope().roots().iter().map(PathBuf::as_path))
            .any(|r| s.path.starts_with(r))
    };
    let source = match s.origin {
        SkillCatalogOrigin::Embedded => "builtin",
        SkillCatalogOrigin::Virtual => "bundle",
        SkillCatalogOrigin::Filesystem => {
            if in_proj() {
                "project"
            } else {
                "user"
            }
        }
    };
    let dir = (s.origin == SkillCatalogOrigin::Filesystem && s.dir.is_absolute())
        .then(|| s.dir.to_string_lossy().into_owned());
    let bundle_id = (s.origin == SkillCatalogOrigin::Virtual)
        .then(|| {
            if let Some(rest) = path.strip_prefix("bundle:") {
                let mut p = rest.splitn(3, '/').filter(|s| !s.is_empty());
                Some(format!("{}/{}", p.next()?, p.next()?))
            } else {
                Some(format!(
                    "plugin:{}",
                    path.strip_prefix("plugin:")?
                        .split('/')
                        .next()
                        .filter(|s| !s.is_empty())?
                ))
            }
        })
        .flatten();
    SkillInfo {
        name: s.name,
        description: s.description,
        location,
        dir,
        path,
        content: s.content,
        source,
        disable_model_invocation: s.disable_model_invocation,
        bundle_id,
    }
}

pub(crate) fn skill_listing(
    st: &ServerState,
    place: &CatalogPlace,
) -> (Vec<SkillInfo>, Vec<SkillDiagnostic>) {
    let (w, r) = place.inert_workdir_and_roots();
    let d = st
        .engine
        .runtime_registry()
        .discover_skills(w.or_else(|| r.first().map(PathBuf::as_path)), r);
    (
        d.skills.into_iter().map(|s| skill_info(s, place)).collect(),
        d.diagnostics,
    )
}

pub(crate) async fn session_skill_listing(
    st: &ServerState,
    session: SessionId,
    place: &CatalogPlace,
) -> (Vec<SkillInfo>, Vec<SkillDiagnostic>) {
    let (mut skills, diags) = skill_listing(st, place);
    if let Ok(b) = place.bind(st).await
        && let Ok(entries) = st.engine.session_skills_for_binding(session, &b).await
    {
        let listed: Vec<_> = entries
            .into_iter()
            .filter(|e| {
                e.origin == SkillCatalogOrigin::Virtual && !skills.iter().any(|s| s.name == e.name)
            })
            .collect();
        // The agent policy publishes a bundle skill under its short name and its qualified
        // `bundle:` name; list the qualified one only when the short name of the same skill is listed.
        let aliased = |e: &SkillCatalogEntry| {
            e.name.starts_with("bundle:")
                && listed.iter().any(|o| {
                    !o.name.starts_with("bundle:") && o.path == e.path && o.content == e.content
                })
        };
        let shown: Vec<_> = listed.iter().filter(|e| !aliased(e)).cloned().collect();
        skills.extend(shown.into_iter().map(|e| skill_info(e, place)));
    }
    (skills, diags)
}

impl CommandInfo {
    fn builtin(name: &str, desc: &str, tpl: &str, hints: &[&str]) -> Self {
        Self {
            name: name.into(),
            description: Some(desc.into()),
            agent: None,
            model: None,
            source: "command",
            expansion: Expansion::None,
            template: tpl.into(),
            argument_hint: None,
            hints: hints.iter().map(|s| (*s).into()).collect(),
            subtask: None,
            scope: "builtin",
        }
    }
    fn expand(&self, args: &str) -> Option<String> {
        match &self.expansion {
            Expansion::None => None,
            Expansion::Template => Some(expand_template(&self.template, args)),
            Expansion::Skill { location, dir } => Some(skill_block(
                self.name
                    .strip_prefix(SKILL_COMMAND_PREFIX)
                    .unwrap_or(&self.name),
                location,
                dir.as_deref(),
                &self.template,
                args,
            )),
        }
    }
}

pub(crate) async fn command_listing(
    st: &ServerState,
    place: &CatalogPlace,
    session: Option<SessionId>,
) -> Result<(Vec<CommandInfo>, Vec<CommandDiagnostic>), V2Error> {
    let skills = match session {
        Some(s) => session_skill_listing(st, s, place).await.0,
        None => skill_listing(st, place).0,
    };
    let (templates, workdir) = (place.bind(st).await?.bundle_commands(), place.workdir());
    let mut commands: Vec<_> = templates
        .iter()
        .map(|c| {
            let tpl = workdir.map_or_else(
                || c.template.clone(),
                |w| c.template.replace("${path}", &w.to_string_lossy()),
            );
            CommandInfo {
                expansion: Expansion::Template,
                hints: c.hints.clone(),
                subtask: c.subtask,
                ..CommandInfo::builtin(&c.name, &c.description, &tpl, &[])
            }
        })
        .collect();
    commands.extend([
        CommandInfo::builtin("help", "show this help", "/help", &[]),
        CommandInfo::builtin(
            "model",
            "switch the active model",
            "/model $ARGUMENTS",
            &["$ARGUMENTS"],
        ),
        CommandInfo::builtin("clear", "start a fresh session", "/clear", &[]),
        CommandInfo::builtin("sessions", "switch to another session", "/sessions", &[]),
    ]);
    let (mut diags, mut disk) = (Vec::new(), Vec::<CommandInfo>::new());
    let proj: Vec<_> = place
        .dirs()
        .into_iter()
        .flat_map(|d| {
            let Ok(b) = d.canonicalize() else {
                return Vec::new();
            };
            commands_within(
                &[d.join(".hya/command"), d.join(".hya/commands")],
                Some(&b),
                "project",
                &mut diags,
            )
        })
        .collect();
    let user_roots = crate::version::paths::config_dir()
        .map(|d| vec![d.join("command"), d.join("commands")])
        .unwrap_or_default();
    for c in proj
        .into_iter()
        .chain(commands_within(&user_roots, None, "user", &mut diags))
    {
        if !disk.iter().any(|k| k.name == c.name) {
            disk.push(c);
        }
    }
    for c in disk {
        if let Some(ex) = commands.iter_mut().find(|k| k.name == c.name) {
            *ex = c;
        } else {
            commands.push(c);
        }
    }
    commands.extend(skills.into_iter().map(|s| CommandInfo {
        name: format!("{SKILL_COMMAND_PREFIX}{}", s.name),
        description: Some(s.description),
        agent: None,
        model: None,
        source: "skill",
        expansion: Expansion::Skill {
            location: s.path,
            dir: s.dir,
        },
        template: s.content,
        argument_hint: Some("[request]".into()),
        hints: Vec::new(),
        subtask: None,
        scope: s.source,
    }));
    Ok((commands, diags))
}

pub(crate) async fn expand_session_prompt(
    st: &ServerState,
    session: SessionId,
    place: &CatalogPlace,
    command: &str,
    arguments: &str,
) -> Result<Option<String>, V2Error> {
    let s = command.starts_with(SKILL_COMMAND_PREFIX).then_some(session);
    Ok(command_listing(st, place, s)
        .await?
        .0
        .into_iter()
        .find(|c| c.name == command)
        .and_then(|c| c.expand(arguments)))
}

fn commands_within(
    roots: &[PathBuf],
    boundary: Option<&Path>,
    scope: &'static str,
    diags: &mut Vec<CommandDiagnostic>,
) -> Vec<CommandInfo> {
    let mut files = Vec::new();
    for r in roots {
        collect_md(r, r, boundary, &mut HashSet::new(), &mut files);
    }
    files.sort_unstable_by(|a, b| a.1.cmp(&b.1));
    let mut out = Vec::new();
    for (name, path, source) in files {
        if name.starts_with(SKILL_COMMAND_PREFIX) {
            let msg = format!(
                "{}: `/{name}` is in the reserved skill namespace; skipped",
                path.display()
            );
            diags.push(CommandDiagnostic {
                path,
                kind: "reserved",
                message: msg,
            });
            continue;
        }
        let Ok(content) = std::fs::read_to_string(&source) else {
            continue;
        };
        let Some((fm, tpl)) = parse_command_file(&content) else {
            let msg = format!(
                "{}: the frontmatter does not parse; skipped",
                path.display()
            );
            diags.push(CommandDiagnostic {
                path,
                kind: "invalid",
                message: msg,
            });
            continue;
        };
        let description = fm.description.or_else(|| {
            let l = tpl.lines().map(str::trim).find(|l| !l.is_empty())?;
            Some(if l.chars().count() <= 100 {
                l.to_owned()
            } else {
                format!("{}…", l.chars().take(99).collect::<String>().trim_end())
            })
        });
        out.push(CommandInfo {
            name,
            description,
            agent: fm.agent,
            model: fm.model,
            source: "command",
            expansion: Expansion::Template,
            hints: command_hints(&tpl),
            template: tpl,
            argument_hint: fm.argument_hint.filter(|h| !h.trim().is_empty()),
            subtask: fm.subtask,
            scope,
        });
    }
    out
}

fn collect_md(
    base: &Path,
    dir: &Path,
    boundary: Option<&Path>,
    seen: &mut HashSet<PathBuf>,
    out: &mut Vec<(String, PathBuf, PathBuf)>,
) {
    let Ok(res) = dir.canonicalize() else { return };
    if boundary.is_some_and(|b| !res.starts_with(b)) || !seen.insert(res.clone()) {
        return;
    }
    if let Ok(entries) = std::fs::read_dir(&res) {
        for e in entries.flatten() {
            let path = dir.join(e.file_name());
            let Ok(src) = e.path().canonicalize() else {
                continue;
            };
            if boundary.is_some_and(|b| !src.starts_with(b)) {
                continue;
            }
            if src.is_dir() {
                collect_md(base, &path, boundary, seen, out);
            } else if src.is_file()
                && path.extension().is_some_and(|x| x == "md")
                && let Ok(rel) = path.strip_prefix(base)
                && let Some(name) = rel
                    .iter()
                    .map(|p| p.to_string_lossy())
                    .collect::<Vec<_>>()
                    .join("/")
                    .strip_suffix(".md")
                    .map(str::to_owned)
            {
                out.push((name, path, src));
            }
        }
    }
    seen.remove(&res);
}

fn parse_command_file(content: &str) -> Option<(Frontmatter, String)> {
    let rest = content
        .strip_prefix("---\n")
        .or_else(|| content.strip_prefix("---\r\n"));
    let Some((fm, body)) = rest.and_then(|r| r.split_once("\n---")) else {
        return Some((Frontmatter::default(), content.trim().to_owned()));
    };
    let fm = fm.strip_suffix('\r').unwrap_or(fm);
    let body = body
        .strip_prefix("\r\n")
        .or_else(|| body.strip_prefix('\n'))
        .unwrap_or(body);
    let meta = if fm.trim().is_empty() {
        Frontmatter::default()
    } else {
        serde_norway::from_str(fm).ok()?
    };
    Some((meta, body.trim().to_owned()))
}

fn command_hints(tpl: &str) -> Vec<String> {
    let (mut hints, b, mut i) = (Vec::new(), tpl.as_bytes(), 0);
    while i < b.len() {
        if b[i] == b'$' {
            let s = i;
            i += 1;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            if i > s + 1 && !hints.iter().any(|x| x == &tpl[s..i]) {
                hints.push(tpl[s..i].to_owned());
                continue;
            }
        }
        i += 1;
    }
    hints.sort_unstable();
    if tpl.contains("$ARGUMENTS") {
        hints.push("$ARGUMENTS".into());
    }
    hints
}

fn skill_block(name: &str, loc: &str, dir: Option<&str>, body: &str, args: &str) -> String {
    let esc = |s: &str| {
        s.replace('&', "&amp;")
            .replace('"', "&quot;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    };
    let mut out = format!("<skill name=\"{}\" location=\"{}\">\n", esc(name), esc(loc));
    if let Some(d) = dir {
        out.push_str(&format!("References are relative to {d}.\n\n"));
    }
    out.push_str(body.trim());
    out.push_str("\n</skill>");
    let req = args.trim();
    if !req.is_empty() {
        out.push_str("\n\n");
        out.push_str(req);
    }
    out
}

fn expand_template(tpl: &str, args: &str) -> String {
    let pos = split_arguments(args);
    let (mut out, mut rest) = (String::with_capacity(tpl.len() + args.len()), tpl);
    while let Some(at) = rest.find('$') {
        out.push_str(&rest[..at]);
        let tail = &rest[at..];
        if let Some(a) = tail
            .strip_prefix("$ARGUMENTS")
            .or_else(|| tail.strip_prefix("$@"))
        {
            out.push_str(args);
            rest = a;
        } else if let Some((rep, a)) = expand_braced(tail, args, &pos) {
            out.push_str(&rep);
            rest = a;
        } else {
            let d = tail[1..].bytes().take_while(u8::is_ascii_digit).count();
            if d > 0 {
                let idx = tail[1..=d].parse::<usize>().unwrap_or(usize::MAX);
                out.push_str(
                    idx.checked_sub(1)
                        .and_then(|i| pos.get(i))
                        .map_or("", String::as_str),
                );
                rest = &tail[1 + d..];
            } else {
                out.push('$');
                rest = &tail[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

fn expand_braced<'a>(tail: &'a str, args: &str, pos: &[String]) -> Option<(String, &'a str)> {
    let s = tail.strip_prefix("${")?;
    let end = s.find('}')?;
    let (body, after) = (&s[..end], &s[end + 1..]);
    if let Some((head, def)) = body.split_once(":-") {
        let v = if head == "@" {
            args.trim().to_owned()
        } else {
            pos.get(head.parse::<usize>().ok()?.checked_sub(1)?)
                .cloned()
                .unwrap_or_default()
        };
        return Some((if v.is_empty() { def.to_owned() } else { v }, after));
    }
    let range = body.strip_prefix("@:")?;
    let (start, len) = match range.split_once(':') {
        Some((st, l)) => (st, Some(l.parse::<usize>().ok()?)),
        None => (range, None),
    };
    let it = pos
        .iter()
        .skip(start.parse::<usize>().ok()?.checked_sub(1)?);
    let picked: Vec<_> = match len {
        Some(l) => it.take(l).cloned().collect(),
        None => it.cloned().collect(),
    };
    Some((picked.join(" "), after))
}

fn split_arguments(args: &str) -> Vec<String> {
    let (c, mut out, mut i) = (args.chars().collect::<Vec<_>>(), Vec::new(), 0);
    while i < c.len() {
        if c[i].is_whitespace() {
            i += 1;
            continue;
        }
        let mut cur = String::new();
        if let Some(q) = c.get(i).copied().filter(|ch| matches!(ch, '"' | '\'')) {
            let (mut j, mut tmp) = (i + 1, String::new());
            while j < c.len() && c[j] != q {
                if c[j] == '\\' && c.get(j + 1) == Some(&q) {
                    tmp.push(q);
                    j += 2;
                } else {
                    tmp.push(c[j]);
                    j += 1;
                }
            }
            if j < c.len() {
                cur = tmp;
                i = j + 1;
            }
        }
        while i < c.len() && !c[i].is_whitespace() {
            cur.push(c[i]);
            i += 1;
        }
        out.push(cur);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn template_expansion_and_skill_block() {
        assert_eq!(
            expand_template("a=$1 b=${2:-def} c=${@:2:2}", "x y z w"),
            "a=x b=y c=y z"
        );
        assert_eq!(expand_template("${@:-all}", "  "), "all");
        assert_eq!(
            split_arguments("\"hello world\" doesn't"),
            ["hello world", "doesn't"]
        );
        assert_eq!(
            skill_block("b", "embedded:x/\"q\"&<>", None, "body", "req"),
            "<skill name=\"b\" location=\"embedded:x/&quot;q&quot;&amp;&lt;&gt;\">\nbody\n</skill>\n\nreq"
        );
    }
}
