//! The kernel's eight standard tools plus `skill`.

mod bash;
pub mod blocking_mutation;
#[cfg(target_os = "macos")]
mod darwin;
mod grep;
mod job;
#[cfg(unix)]
pub mod process_group;
mod pty;
mod read;
#[cfg(unix)]
pub mod tool_owner;

pub use crate::tool::{RESERVED_KERNEL_TOOLS as RESERVED, is_reserved_kernel_tool as is_reserved};
pub use bash::with_bash_max_capture;
pub use grep::with_grep_policy;
pub use hya_native_v3_wire::domain::context::TODO_TOOL as TODO;

use crate::core_kernel::output_cap::cap_tool_output_with_policy;
use crate::tool::effects::{EffectClass, EffectsFn, Exclusivity, ToolCallEffects, WriteTracking};
use crate::tool::handle::{HandleError, HandleRef, SchemeRegistry, WriteHandleOutcome};
use crate::tool::path::{absolutize, display_path, normalize, resolve_file};
use crate::tool::tool::obj_schema;
use crate::tool::tool_host::FileWrite;
use crate::tool::{
    Action, AliasVisibility, ProjectScope, ResolvedTool, Resource, SkillCatalogOrigin, Tool,
    ToolCtx, ToolError, ToolPermission, ToolRegistry, ToolResultPolicy,
};
use futures::future::BoxFuture;
use hya_native_v3_wire::domain::{TodoItem, TodoStatus, ToolSchema};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::fs::{self, OpenOptions};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const REWRITE: &str = "rewrite";
pub const BASH: &str = "bash";
pub const JOB: &str = "job";
pub const SKILL: &str = "skill";
pub const SKILL_PROMPT: &str = "load a skill's instructions";
pub(super) const MAX_CODING_OUTPUT_BYTES: usize = 50 * 1024;
const OP_HINT: &str = r#"use add, edit, status, or remove; for example {"op":"add","content":"report.json exists and validates"}"#;

macro_rules! ensure {
    ($c:expr, $($t:tt)+) => { if !($c) { return Err(ToolError::Input(format!($($t)+))); } };
}
pub(super) use ensure;

#[derive(Clone, Copy)]
enum StdTool {
    Read,
    Write,
    Edit,
    Bash,
    Grep,
    Job,
    Todo,
    Rewrite,
    Skill,
}

impl Tool for StdTool {
    fn write_tracking(&self, effects: &ToolCallEffects) -> WriteTracking {
        use crate::tool::effects::ResourceKey;
        match self {
            Self::Write
                if effects
                    .write_set
                    .iter()
                    .any(|key| matches!(key, ResourceKey::Path(path) if path.exists())) =>
            {
                WriteTracking::Opened
            }
            Self::Edit | Self::Write => WriteTracking::Changed,
            _ => WriteTracking::Untracked,
        }
    }

    fn name(&self) -> &str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Edit => "edit",
            Self::Bash => BASH,
            Self::Grep => "grep",
            Self::Job => JOB,
            Self::Todo => TODO,
            Self::Rewrite => REWRITE,
            Self::Skill => SKILL,
        }
    }
    fn result_policy(&self) -> ToolResultPolicy {
        match self {
            Self::Edit => ToolResultPolicy::CodingWithDiff,
            Self::Read | Self::Write | Self::Bash | Self::Grep | Self::Job => {
                ToolResultPolicy::Coding
            }
            _ => ToolResultPolicy::Default,
        }
    }
    fn schema(&self) -> ToolSchema {
        let closed = |n, d, p, r: &[&str]| {
            let mut s = obj_schema(n, d, p, r);
            s.input_schema["additionalProperties"] = json!(false);
            s
        };
        match self {
            Self::Read => closed(
                "read",
                "Read a UTF-8 text file (with optional 1-based offset and limit), directory listing, or image (PNG, JPEG, GIF, WebP; attached for the next step only). `path` also accepts internal handle URIs (`artifact://`, `skill://`, `local://`, which support one projection: `?lines=N`, `?lines=N-M`, `?head=N`, `?tail=N`, `?grep=<pattern>`, or `?q=<.dotted.path>`) or registered custom URI schemes.",
                json!({"path": {"type": "string", "description": "File or directory path (relative to the working directory or absolute) or handle URI"}, "offset": {"type": "integer", "minimum": 1, "description": "Optional 1-based starting line number (or entry number for directories)"}, "limit": {"type": "integer", "minimum": 1, "description": "Optional maximum number of lines (or directory entries) to return"}}),
                &["path"],
            ),
            Self::Write => closed(
                "write",
                "Create or overwrite a file, creating parent directories.\n\n`path` also accepts `local://<name>` for agent scratch payloads or any registered writable custom URI scheme. `artifact://` and `skill://` are read-only.",
                json!({"path": {"type": "string", "description": "File path (relative to the working directory or absolute), `local://<name>`, or writable handle URI"}, "content": {"type": "string", "description": "Full new file content"}}),
                &["path", "content"],
            ),
            Self::Edit => closed(
                "edit",
                "Replace the one exact occurrence of `old` in a file (or `local://` handle) with `new`.",
                json!({"path": {"type": "string", "description": "File path (relative to the working directory or absolute) or `local://<name>` handle"}, "old": {"type": "string", "description": "Exact text to replace; must occur exactly once"}, "new": {"type": "string", "description": "Replacement text"}}),
                &["path", "old", "new"],
            ),
            Self::Bash => closed(
                BASH,
                &format!(
                    "Run `bash -c` in the workdir (`sh -c` fallback). Use these limits if other tool notes differ. A foreground timeout (default {}s) kills the process group and returns captured output. Set `timeout` higher for long commands. On Linux and macOS, leftover children stop at hya exit. Above 12,000 bytes see the first 4,000 and last 8,000 plus the full log path. Use `background: true` to overlap long commands with independent work. Check completion via notice or `job` wait before relying on results. Headless waits for finite jobs, up to the final window if budgeted. To outlive headless exit set `background: true, service: true` and check readiness separately.",
                    bash::DEFAULT_TIMEOUT_SECS
                ),
                json!({"command": {"type": "string", "description": "Shell command"}, "timeout": {"type": "integer", "minimum": 1, "maximum": 86_400, "description": format!("Seconds (foreground default {}). The run budget can shorten it. Omit with service: true.", bash::DEFAULT_TIMEOUT_SECS)}, "cwd": {"type": "string", "description": "Optional working directory relative to the session workdir or absolute"}, "background": {"type": "boolean", "description": "Return a job id and log in `.hya/jobs/` at once (default false)"}, "service": {"type": "boolean", "description": "Survive headless exit. Requires background: true. Omit tty and timeout."}, "notify": {"type": "string", "description": "Background only: regex for output lines to notify on"}, "tty": {"type": "boolean", "description": "Finite background jobs only: enable job input in a terminal (default false)"}}),
                &["command"],
            ),
            Self::Job => closed(
                JOB,
                "Manage this session's background Bash jobs. `list`: ids, status, service tags, logs. `wait`: return on finish, notify match, or timeout. Without `ids`, watch finite jobs, services with `notify`, and pending notices. Notices arrive automatically. `stop`: kill named jobs. `input`: type `text` into one `tty` job and return new output (\"\\n\" is Enter).",
                json!({"op": {"type": "string", "enum": ["list", "wait", "stop", "input"], "description": "list, wait, stop, or input"}, "ids": {"type": "array", "items": {"type": "string"}, "description": "Job ids; required for stop, one for input"}, "timeout": {"type": "integer", "minimum": 1, "maximum": job::MAX_WAIT_SECS, "description": format!("Seconds `wait` blocks (default {}) or `input` waits for output (default {})", job::DEFAULT_WAIT_SECS, job::DEFAULT_INPUT_SECS)}, "text": {"type": "string", "description": "Text for `input`"}}),
                &["op"],
            ),
            Self::Grep => closed(
                "grep",
                "Search permitted file contents with a regex or literal pattern, respecting .gitignore and .ignore files.",
                json!({"pattern": {"type": "string", "description": "Literal text when literal: true; otherwise Rust regex (no look-around or backreferences)."}, "path": {"type": "string", "description": "File or directory to search; defaults to the working directory"}, "glob": {"type": "string", "maxLength": 4096, "description": "File path filter (e.g. **/*.rs); prefix with ! to exclude"}, "ignoreCase": {"type": "boolean", "description": "Match without regard to letter case"}, "literal": {"type": "boolean", "description": "Treat the pattern as literal text"}, "context": {"type": "integer", "minimum": 0, "maximum": 5, "description": "Context lines around each match (0-5, default 0)"}, "limit": {"type": "integer", "minimum": 1, "description": "Maximum matched lines to return (1-200, default 50)"}}),
                &["pattern"],
            ),
            Self::Todo => {
                let id = json!({"type": "string", "description": "Item id from the todo list"});
                let content = json!({"type": "string", "pattern": r"\S"});
                let status = json!({"type": "string", "enum": ["pending", "in_progress", "blocked", "completed"]});
                closed(
                    TODO,
                    "Record checkable completion criteria (observable end states, e.g. \"report.json exists and validates\") and verified facts needed after earlier context is folded. Survives rewrites verbatim. Update statuses as they change and leave accurate items as written. Add takes content and optional status (pending by default). Edit and status take id and content, status, or both. Remove takes id. Operations apply atomically in order and return the full list with ids; pass empty ops to read it. Examples: {\"ops\":[{\"op\":\"add\",\"content\":\"report.json exists and validates\"}]}, {\"ops\":[{\"op\":\"status\",\"id\":\"#1\",\"status\":\"completed\"}]}, {\"ops\":[{\"op\":\"remove\",\"id\":\"#1\"}]}.",
                    json!({"ops": {"type": "array", "items": {"type": "object", "oneOf": [{"properties": {"op": {"const": "add"}, "content": content, "status": status}, "required": ["op", "content"], "additionalProperties": false}, {"properties": {"op": {"enum": ["edit", "status"]}, "id": id, "content": content, "status": status}, "required": ["op", "id"], "anyOf": [{"required": ["content"]}, {"required": ["status"]}], "additionalProperties": false}, {"properties": {"op": {"const": "remove"}, "id": id}, "required": ["op", "id"], "additionalProperties": false}]}}}),
                    &["ops"],
                )
            }
            Self::Rewrite => obj_schema(
                REWRITE,
                "Fold earlier steps before this call behind a compaction marker while keeping prior user messages, your todo list, and your summary (as your own text, not an observation).",
                json!({"summary": {"type": "string", "description": "What a later step needs to resume"}}),
                &["summary"],
            ),
            Self::Skill => obj_schema(
                SKILL,
                "Load a specialized skill listed in the system prompt.",
                json!({"name": {"type": "string", "description": "The name of the skill from available_skills"}}),
                &["name"],
            ),
        }
    }
    fn execute<'a>(
        &'a self,
        ctx: &'a ToolCtx,
        input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>> {
        let this = *self;
        Box::pin(async move {
            match this {
                Self::Read => read::exec(ctx, input).await,
                Self::Write => exec_write(ctx, input).await,
                Self::Edit => exec_edit(ctx, input).await,
                Self::Bash => bash::exec(ctx, input).await,
                Self::Grep => grep::exec(ctx, input).await,
                Self::Job => job::exec(ctx, input).await,
                Self::Skill => exec_skill(ctx, input).await,
                Self::Todo | Self::Rewrite => Err(ToolError::Other(format!(
                    "{} runs only inside the kernel loop",
                    this.name()
                ))),
            }
        })
    }
}

#[must_use]
pub fn builtin() -> Vec<Arc<dyn Tool>> {
    use StdTool::*;
    [Read, Write, Edit, Bash, Grep, Job, Todo, Rewrite]
        .into_iter()
        .map(|t| Arc::new(t) as Arc<dyn Tool>)
        .collect()
}
#[must_use]
pub fn bash_tool() -> Arc<dyn Tool> {
    Arc::new(StdTool::Bash)
}
#[must_use]
pub fn job_tool() -> Arc<dyn Tool> {
    Arc::new(StdTool::Job)
}
#[must_use]
pub fn skill_tool() -> Arc<dyn Tool> {
    Arc::new(StdTool::Skill)
}
#[must_use]
pub fn standard_registry() -> ToolRegistry {
    let reg = ToolRegistry::default();
    for t in builtin().into_iter().chain([skill_tool()]) {
        if !is_reserved(t.name()) {
            register_standard_tool(&reg, t);
        }
    }
    reg
}
pub fn register_standard_tool(registry: &ToolRegistry, tool: Arc<dyn Tool>) {
    fn p(i: &Value) -> Option<&str> {
        i.get("path").and_then(Value::as_str)
    }
    let (perm, eff): (ToolPermission, EffectsFn) = match tool.name() {
        "read" => (
            ToolPermission::ReadOnly,
            Arc::new(|i, w| ToolCallEffects::read_only().with_path(w, p(i), true, false)),
        ),
        "grep" => (
            ToolPermission::ReadOnly,
            Arc::new(crate::tool::effects::grep_effects),
        ),
        SKILL => (
            ToolPermission::ReadOnly,
            Arc::new(|_, _| ToolCallEffects::read_only()),
        ),
        "write" | "edit" => {
            let ex = tool.name() == "edit";
            (
                ToolPermission::Tool,
                Arc::new(move |i, w| {
                    ToolCallEffects::new(EffectClass::WorkspaceWrite, Exclusivity::Concurrent)
                        .with_path(w, p(i), ex, true)
                }),
            )
        }
        BASH => (
            ToolPermission::Command,
            Arc::new(crate::tool::effects::bash_effects),
        ),
        JOB => (
            ToolPermission::ReadOnly,
            Arc::new(|i, _| {
                let op = i.get("op").and_then(Value::as_str);
                if op == Some("input") {
                    ToolCallEffects::new(EffectClass::ProcessExec, Exclusivity::Exclusive)
                } else if op == Some("stop") {
                    ToolCallEffects::new(EffectClass::SessionControl, Exclusivity::Concurrent)
                } else {
                    ToolCallEffects::read_only()
                }
            }),
        ),
        n => unreachable!("no effects declaration for standard tool {n}"),
    };
    let alias = (tool.name() == BASH).then_some(("shell", AliasVisibility::Hidden));
    registry.register_resolved_builtin(
        ResolvedTool::new(tool, perm).with_effects(eff),
        alias,
        "hya/bare",
        None,
    );
}
pub fn rewrite_schema() -> ToolSchema {
    StdTool::Rewrite.schema()
}
pub fn todo_schema() -> ToolSchema {
    StdTool::Todo.schema()
}

pub(super) fn cap(v: Value) -> Result<Value, ToolError> {
    Ok(cap_tool_output_with_policy(v, ToolResultPolicy::Coding))
}
pub(super) fn args<T: DeserializeOwned>(input: Value) -> Result<T, ToolError> {
    serde_json::from_value(input).map_err(|e| ToolError::Input(e.to_string()))
}
pub(super) fn workdir_normalized(wd: &Path) -> PathBuf {
    normalize(&absolutize(wd))
}
pub(super) fn resolve(wd: &Path, path: &str) -> PathBuf {
    resolve_file(&workdir_normalized(wd), path)
}
pub(super) fn relative_title(path: &Path, wd: &Path) -> String {
    path.strip_prefix(workdir_normalized(wd))
        .map_or_else(|_| display_path(path), display_path)
}
pub(super) fn check_cancel(ctx: &ToolCtx) -> Result<(), ToolError> {
    (!ctx.cancel.is_cancelled())
        .then_some(())
        .ok_or(ToolError::Cancelled)
}
pub(super) async fn assert_external_directory(
    ctx: &ToolCtx,
    target: &Path,
    is_dir: bool,
) -> Result<(), ToolError> {
    let f = |s: &ProjectScope| {
        if is_dir {
            s.outside_directory_pattern(target)
        } else {
            s.outside_dir_pattern(target)
        }
    };
    ProjectScope::for_ctx(ctx)
        .authorize(&ctx.permission, target, f)
        .await?;
    Ok(())
}
pub(super) fn map_handle_error(e: HandleError) -> ToolError {
    match e {
        HandleError::NotFound(h) => ToolError::Other(format!("{h} does not exist")),
        HandleError::PermissionDenied(m) => ToolError::Other(format!("permission denied: {m}")),
        HandleError::Io(e) => ToolError::Io(e),
        HandleError::Handler(m) => ToolError::Other(m),
        o => ToolError::Input(o.to_string()),
    }
}
pub(in crate::core_kernel::kernel) fn check_rewrite_input(input: &Value) -> Result<(), ToolError> {
    ensure!(
        matches!(input.get("summary"), Some(Value::String(_))),
        "`summary` is required and must be a string"
    );
    Ok(())
}

async fn resolve_mut_target(ctx: &ToolCtx, path: &str) -> Result<(PathBuf, bool), ToolError> {
    let (file, is_handle) = match path.split_once("://") {
        None => (resolve(&ctx.workdir, path), false),
        Some((s, _)) if SchemeRegistry::is_internal_scheme(s) => {
            let hr = path.parse::<HandleRef>().map_err(map_handle_error)?;
            (
                ctx.handles().write_target(&hr).map_err(map_handle_error)?,
                true,
            )
        }
        Some((s, _)) if ctx.handles().has_uri_handler(s) => {
            return Err(ToolError::Input(format!(
                "{s}:// does not support in-place `edit`; use `write` instead"
            )));
        }
        Some((s, _)) => return Err(map_handle_error(HandleError::UnknownScheme(s.into()))),
    };
    if !is_handle {
        assert_external_directory(ctx, &file, false).await?;
    }
    check_cancel(ctx)?;
    ctx.permission
        .assert(Action::Edit, Resource::Path(display_path(&file)))
        .await?;
    check_cancel(ctx)?;
    Ok((file, is_handle))
}

async fn post_write_norm(
    ctx: &ToolCtx,
    file: &Path,
    is_handle: bool,
    out: &mut String,
    meta: &mut Value,
) -> Result<(Option<Vec<u8>>, bool), ToolError> {
    let Some(p) = (!is_handle)
        .then_some(ctx.post_write.as_ref())
        .flatten()
        .filter(|p| !p.is_empty())
    else {
        return Ok((None, false));
    };
    let job_running = ctx
        .session
        .is_some_and(|s| crate::tool::jobs::hub().running(s) > 0);
    let res = crate::tool::tool_host::with_post_write_cancel(
        &ctx.cancel,
        p.normalize(&ctx.workdir, file),
    )
    .await;
    if job_running && res.modified {
        write_recorder()(file.to_owned(), FileWrite::NormalizedDuringJob);
    }
    check_cancel(ctx)?;
    meta["postWriteNormalized"] = json!(true);
    if !res.warnings.is_empty() {
        for w in &res.warnings {
            out.push_str(&format!("\n\nWarning: {w}"));
        }
        meta["warnings"] = json!(res.warnings);
    }
    Ok((tokio::fs::read(file).await.ok(), res.modified))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteArgs {
    path: String,
    content: String,
}

// Truncation already changes a file, even when a later write fails.
fn write_recorder() -> impl FnOnce(PathBuf, FileWrite) {
    let written = crate::tool::tool_host::CONTEXT
        .try_with(|m| m.written.clone())
        .ok();
    move |path, state| {
        if let Some(files) = written {
            files
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(path, state);
        }
    }
}

async fn exec_write(ctx: &ToolCtx, input: Value) -> Result<Value, ToolError> {
    check_cancel(ctx)?;
    let WriteArgs { path, content } = args(input)?;
    ensure!(!path.is_empty(), "write requires a non-empty `path` string");
    if let Some((s, _)) = path.split_once("://")
        && !SchemeRegistry::is_internal_scheme(s)
    {
        let r = ctx.handles();
        let h = r
            .uri_handler(s)
            .ok_or_else(|| map_handle_error(HandleError::UnknownScheme(s.into())))?;
        if !h.writable() {
            return Err(map_handle_error(HandleError::SchemeNotWritable(s.into())));
        }
        ctx.permission
            .assert(Action::Edit, Resource::Path(path.clone()))
            .await?;
        check_cancel(ctx)?;
        let WriteHandleOutcome::Handled(reply) = r
            .write_uri(ctx.session, &path, &content)
            .await
            .map_err(map_handle_error)?
        else {
            unreachable!()
        };
        let n = content.len();
        let out = reply
            .get("output")
            .and_then(Value::as_str)
            .map_or_else(|| format!("Wrote {n} bytes to {path}."), str::to_owned);
        return cap(
            json!({"title": path, "output": out, "ok": true, "bytes": n, "metadata": {"path": path, "bytes": n}}),
        );
    }
    let (file, is_handle) = resolve_mut_target(ctx, &path).await?;
    let job_running = ctx
        .session
        .is_some_and(|s| crate::tool::jobs::hub().running(s) > 0);
    let (ef, text) = (file.clone(), content);
    let record_write = write_recorder();
    let (existed, content) = blocking_mutation::spawn(move || {
        match OpenOptions::new().write(true).truncate(true).open(&ef) {
            Ok(mut f) => {
                record_write(ef, FileWrite::Opened);
                f.write_all(text.as_bytes())?;
                Ok((true, text))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if let Some(p) = ef.parent() {
                    fs::create_dir_all(p)?;
                }
                let mut f = fs::File::create(&ef)?;
                record_write(ef, FileWrite::Opened);
                f.write_all(text.as_bytes())?;
                Ok((false, text))
            }
            Err(e) => Err(ToolError::Io(e)),
        }
    })
    .await
    .map_err(io::Error::other)??;
    let title = if is_handle {
        path
    } else {
        relative_title(&file, &ctx.workdir)
    };
    let mut meta = json!({"path": display_path(&file), "bytes": content.len(), "existed": existed, "created": !existed});
    if is_handle {
        meta["handle"] = json!(title);
    }
    let mut warn_out = String::new();
    let (raw, modified) = post_write_norm(ctx, &file, is_handle, &mut warn_out, &mut meta).await?;
    let bytes = raw.as_ref().map_or(content.len(), Vec::len);
    meta["bytes"] = json!(bytes);
    let mut out = format!("Wrote {bytes} bytes to {title}.");
    if let Some(t) = raw
        .and_then(|b| String::from_utf8(b).ok())
        .filter(|t| t != &content)
    {
        out.push_str(&format!(
            "\n\nThe file on disk differs from the content you sent:\n<content>\n{t}\n</content>"
        ));
    }
    if job_running && existed && !modified {
        write_recorder()(file, FileWrite::Overwritten(content));
    }
    out.push_str(&warn_out);
    cap(
        json!({"title": title, "output": out, "ok": true, "bytes": bytes, "created": !existed, "metadata": meta}),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EditArgs {
    path: String,
    old: String,
    new: String,
}

async fn exec_edit(ctx: &ToolCtx, input: Value) -> Result<Value, ToolError> {
    check_cancel(ctx)?;
    let EditArgs { path, old, new } = args(input)?;
    ensure!(!path.is_empty(), "edit requires a non-empty `path` string");
    ensure!(
        old != new,
        "`old` and `new` are identical. The file was not changed"
    );
    ensure!(!old.is_empty(), "`old` must be non-empty");
    let (file, is_handle) = resolve_mut_target(ctx, &path).await?;
    let (ef, ep, cancel) = (file.clone(), path.clone(), ctx.cancel.clone());
    let record_write = write_recorder();
    let (mut bytes, start, old, new) = blocking_mutation::spawn(move || {
        let mut text = fs::read_to_string(&ef)?;
        let ch = old
            .chars()
            .next()
            .ok_or_else(|| ToolError::Input("`old` must be non-empty".into()))?;
        let first = text.find(&old).ok_or_else(|| {
            ToolError::Input(format!(
                "`old` occurs 0 times in {ep}; it must occur exactly once"
            ))
        })?;
        if text[first + ch.len_utf8()..].contains(&old) {
            let n = text.matches(old.as_str()).count();
            let why = if n == 1 {
                "has overlapping matches".into()
            } else {
                format!("occurs {n} times")
            };
            return Err(ToolError::Input(format!(
                "`old` {why} in {ep}; it must occur exactly once"
            )));
        }
        let start = text[..first].bytes().filter(|&b| b == b'\n').count() + 1;
        text.replace_range(first..first + old.len(), &new);
        if cancel.is_cancelled() {
            return Err(ToolError::Cancelled);
        }
        let mut f = fs::File::create(&ef)?;
        record_write(ef, FileWrite::Opened);
        f.write_all(text.as_bytes())?;
        Ok((text.len(), start, old, new))
    })
    .await
    .map_err(io::Error::other)??;
    let title = if is_handle {
        path
    } else {
        relative_title(&file, &ctx.workdir)
    };
    let (ol, nl): (Vec<_>, Vec<_>) = (old.lines().collect(), new.lines().collect());
    let (del, add) = (
        ol.len().max(usize::from(!old.is_empty())),
        nl.len().max(usize::from(!new.is_empty())),
    );
    let mut patch = format!("--- a/{title}\n+++ b/{title}\n@@ -{start},{del} +{start},{add} @@\n");
    for (p, ls) in [('-', &ol), ('+', &nl)] {
        for l in ls {
            patch.push_str(&format!("{p}{l}\n"));
        }
    }
    let mut out = format!("Replaced 1 occurrence in {title}.");
    let disp = display_path(&file);
    let mut meta = json!({"path": disp, "bytes": bytes, "diff": patch, "filediff": {"file": disp, "patch": patch, "additions": add, "deletions": del}});
    if is_handle {
        meta["handle"] = json!(title);
    }
    if let (Some(b), _) = post_write_norm(ctx, &file, is_handle, &mut out, &mut meta).await? {
        bytes = b.len();
        meta["bytes"] = json!(bytes);
    }
    Ok(cap_tool_output_with_policy(
        json!({"title": title, "output": out, "replaced": 1, "created": false, "metadata": meta}),
        ToolResultPolicy::CodingWithDiff,
    ))
}

pub(in crate::core_kernel::kernel) fn apply_todo(
    input: Value,
    cur: &[TodoItem],
    mut last_id: u64,
) -> Result<Vec<TodoItem>, ToolError> {
    let Value::Object(mut top) = input else {
        return Err(ToolError::Input("expected object with `ops`".into()));
    };
    let Some(Value::Array(ops)) = top.remove("ops").filter(|_| top.is_empty()) else {
        return Err(ToolError::Input(
            "expected object with only `ops` array".into(),
        ));
    };
    let mut items = cur.to_vec();
    let find = |xs: &[TodoItem], id: &str| {
        let bare = id.strip_prefix('#').unwrap_or(id);
        xs.iter()
            .position(|i| i.id == bare)
            .ok_or_else(|| ToolError::Input(format!("unknown todo id `{id}`")))
    };
    let nonblank = |c: String| {
        if c.trim().is_empty() {
            Err(ToolError::Input("todo content must not be blank".into()))
        } else {
            Ok(c)
        }
    };
    for raw in ops {
        let Value::Object(mut o) = raw else {
            return Err(ToolError::Input(OP_HINT.into()));
        };
        let str_opt = |m: &mut serde_json::Map<String, Value>, k| match m.remove(k) {
            None => Ok(None),
            Some(Value::String(s)) => Ok(Some(s)),
            Some(_) => Err(ToolError::Input(OP_HINT.into())),
        };
        let (op, id, content) = (
            str_opt(&mut o, "op")?,
            str_opt(&mut o, "id")?,
            str_opt(&mut o, "content")?,
        );
        let status = o
            .remove("status")
            .map(|v| {
                serde_json::from_value::<TodoStatus>(v)
                    .map_err(|e| ToolError::Input(format!("{e}; {OP_HINT}")))
            })
            .transpose()?;
        ensure!(o.is_empty(), "{OP_HINT}");
        match (op.as_deref(), id, content, status) {
            (Some("add"), None, Some(c), s) => {
                last_id = last_id
                    .checked_add(1)
                    .ok_or_else(|| ToolError::Input("no todo ids available".into()))?;
                items.push(TodoItem {
                    id: last_id.to_string(),
                    content: nonblank(c)?,
                    status: s.unwrap_or(TodoStatus::Pending),
                });
            }
            (Some("edit" | "status"), Some(id), c, s) => {
                ensure!(
                    c.is_some() || s.is_some(),
                    "todo edit or status requires content or status; {OP_HINT}"
                );
                let i = find(&items, &id)?;
                if let Some(c) = c {
                    items[i].content = nonblank(c)?;
                }
                if let Some(s) = s {
                    items[i].status = s;
                }
            }
            (Some("remove"), Some(id), None, None) => {
                items.remove(find(&items, &id)?);
            }
            _ => return Err(ToolError::Input(OP_HINT.into())),
        }
    }
    Ok(items)
}

#[derive(Deserialize)]
struct SkillInput {
    name: String,
}

async fn exec_skill(ctx: &ToolCtx, input: Value) -> Result<Value, ToolError> {
    let SkillInput { name } = args(input)?;
    ctx.permission
        .assert(Action::Skill, Resource::Skill(name.clone()))
        .await?;
    let info = ctx
        .skills
        .require(&ctx.workdir, &name)
        .map_err(|e| ToolError::Other(e.to_string()))?;
    let (base, files) = match info.origin {
        SkillCatalogOrigin::Embedded => (
            "This skill is embedded in hya; it has no filesystem base directory or sampled files."
                .into(),
            String::new(),
        ),
        SkillCatalogOrigin::Filesystem | SkillCatalogOrigin::Virtual => {
            let dir = info.dir.as_deref().unwrap_or(Path::new(""));
            let mut sampled = Vec::new();
            collect_skill_files(dir, 10, &mut sampled);
            let list = sampled
                .iter()
                .map(|f| format!("<file>{}</file>", f.to_string_lossy()))
                .collect::<Vec<_>>()
                .join("\n");
            let b = format!(
                "Base directory for this skill: file://{}\nRelative paths in this skill (e.g., scripts/, reference/) are relative to this base directory.\nNote: file list is sampled.",
                dir.to_string_lossy()
            );
            (b, format!("\n\n<skill_files>\n{list}\n</skill_files>"))
        }
    };
    let origin = match info.origin {
        SkillCatalogOrigin::Filesystem => "filesystem",
        SkillCatalogOrigin::Embedded => "embedded",
        SkillCatalogOrigin::Virtual => "virtual",
    };
    let out = format!(
        "<skill_content name=\"{}\">\n# Skill: {}\n\n{}\n\n{}{}\n</skill_content>",
        info.name,
        info.name,
        info.content.trim(),
        base,
        files
    );
    Ok(
        json!({"title": format!("Loaded skill: {}", info.name), "output": out, "metadata": {"name": info.name, "origin": origin, "dir": info.dir}}),
    )
}

fn collect_skill_files(dir: &Path, limit: usize, out: &mut Vec<PathBuf>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    let mut ps: Vec<_> = rd.flatten().map(|e| e.path()).collect();
    ps.sort_unstable();
    for p in ps {
        if out.len() >= limit {
            return;
        }
        if p.is_dir() {
            collect_skill_files(&p, limit, out);
        } else if p.file_name().and_then(|n| n.to_str()) != Some("SKILL.md") {
            out.push(fs::canonicalize(&p).unwrap_or(p));
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::tool::{PermissionModel, PermissionPlane, PermissionPolicy};
    use tokio_util::sync::CancellationToken;

    #[test]
    fn todo_ops_apply_and_validate() {
        let items = apply_todo(
            json!({"ops": [
                {"op": "add", "content": "tests pass", "status": "in_progress"},
                {"op": "status", "id": "#1", "status": "completed"},
                {"op": "edit", "id": "1", "content": "all tests pass"},
            ]}),
            &[],
            0,
        )
        .unwrap();
        assert_eq!(items[0].content, "all tests pass");
        assert_eq!(items[0].status, TodoStatus::Completed);
        for bad in [
            json!({"op":"done","id":"#1"}),
            json!({"op":"add","id":"1","content":"x"}),
            json!({"op":"remove","id":"#1","content":"x"}),
        ] {
            assert!(
                apply_todo(json!({"ops":[bad]}), &items, 1)
                    .unwrap_err()
                    .to_string()
                    .contains(OP_HINT)
            );
        }
        assert!(matches!(
            apply_todo(json!({"ops":[{"op":"edit","id":"1"}]}), &items, 1),
            Err(ToolError::Input(_))
        ));
    }

    #[test]
    fn shell_can_overlap_file_creation_but_not_an_ambiguous_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let wd = dir.path();
        let tools = standard_registry();
        let command = crate::tool::effects::bash_effects(&json!({"command":"true"}), wd);
        let write = tools.resolve("write").unwrap();
        let input = json!({"path":"a.txt", "content":"original"});
        for exists in [false, true] {
            if exists {
                fs::write(wd.join("a.txt"), "original").unwrap();
            }
            let effect = write.call_effects(&input, wd);
            for (a, b) in [(&command, &effect), (&effect, &command)] {
                assert_eq!(ToolCallEffects::waits_for_earlier(Some(a), Some(b)), exists);
            }
        }
    }

    #[tokio::test]
    async fn read_write_edit_bash_and_rewrite_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let plane = PermissionPlane::new(PermissionPolicy::with_mode(PermissionModel::Bypass)).0;
        let ctx = ToolCtx::new(root.to_path_buf(), plane, CancellationToken::new());
        let w = StdTool::Write
            .execute(
                &ctx,
                json!({"path": "sub/a.txt", "content": "one\ntwo\nthree\n"}),
            )
            .await
            .unwrap();
        assert_eq!(w["created"], true);
        let e = StdTool::Edit
            .execute(
                &ctx,
                json!({"path": "sub/a.txt", "old": "two", "new": "TWO"}),
            )
            .await
            .unwrap();
        assert_eq!(e["replaced"], 1);
        assert!(e["metadata"]["diff"].as_str().unwrap().contains("+TWO"));
        let r = StdTool::Read
            .execute(&ctx, json!({"path": "sub/a.txt", "offset": 2, "limit": 1}))
            .await
            .unwrap();
        assert!(r["output"].as_str().unwrap().contains("TWO"));
        let b = StdTool::Bash
            .execute(&ctx, json!({"command": "echo ok"}))
            .await
            .unwrap();
        assert_eq!(b["exit_code"], 0);
        assert!(b["output"].as_str().unwrap().contains("ok"));
        assert!(check_rewrite_input(&json!({"summary": "done"})).is_ok());
        assert!(check_rewrite_input(&json!({})).is_err());
    }
}
