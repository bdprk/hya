use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

use futures::future::BoxFuture;
pub use hya_native_v3_wire::domain::tool_error::ToolError;
use hya_native_v3_wire::domain::{
    ActorClaim, OperationId, SessionId, ToolCallId, ToolName, ToolSchema,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::tool::{
    effects::{
        EffectQuery, EffectSelector, EffectsFn, Exclusivity, ToolCallEffects, WriteTracking,
    },
    handle::{ArtifactPlane, DynamicUriHandler, HandleRouter, SchemeRegistryError, UriSchemaPlane},
    interaction::InteractionPlane,
    permission::{Action, Invocation, Mode, PermissionPlane, Resource},
    skill::SkillPlane,
};

pub const RESERVED_KERNEL_TOOLS: [&str; 2] =
    ["rewrite", hya_native_v3_wire::domain::context::TODO_TOOL];
pub fn is_reserved_kernel_tool(name: &str) -> bool {
    RESERVED_KERNEL_TOOLS.contains(&name)
}

#[derive(Clone)]
pub struct ToolCtx {
    pub workdir: PathBuf,
    pub roots: Vec<PathBuf>,
    pub cancel: CancellationToken,
    pub session: Option<SessionId>,
    pub operation: ToolOperation,
    pub permission: PermissionPlane,
    pub interaction: InteractionPlane,
    pub skills: SkillPlane,
    pub artifacts: ArtifactPlane,
    pub schemas: UriSchemaPlane,
    pub nested: crate::tool::NestedToolPlane,
    pub parent_session: Option<SessionId>,
    pub agents: Option<Arc<[crate::tool::AgentDef]>>,
    pub post_write: Option<crate::tool::PostWritePlane>,
    pub guidance: Option<Arc<str>>,
    pub jobs: Option<Arc<dyn crate::tool::jobs::JobSink>>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ToolOperation {
    source_tool_call_id: ToolCallId,
    operation_id: OperationId,
    actor_claim: Option<ActorClaim>,
}
#[derive(Error, Debug, Clone, PartialEq, Eq)]
#[error("duplicate or reserved tool name: {name}")]
pub struct DuplicateName {
    pub name: String,
}
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ToolViewFlags {
    #[serde(default)]
    pub inject: Option<ToolViewInject>,
    #[serde(default)]
    pub undeniable: bool,
}
pub struct NamedTool {
    name: String,
    mcp_permission_name: Option<String>,
    inner: Arc<dyn Tool>,
}
#[derive(Clone)]
pub struct ResolvedTool {
    pub tool: Arc<dyn Tool>,
    pub permission: ToolPermission,
    effects: Option<EffectsFn>,
    pub effect_query: Option<Arc<dyn EffectQuery>>,
    pub bundle_slots: Option<Arc<tokio::sync::Semaphore>>,
    hashline_reader: bool,
    code_only: bool,
    namespace: Option<Arc<crate::tool::ToolNamespace>>,
}
#[derive(Clone, Default)]
struct ToolRegistryInner {
    tools: HashMap<String, ResolvedTool>,
    aliases: HashMap<String, ResolvedTool>,
    dispatch_identities: HashMap<String, [u8; 32]>,
    advertised_aliases: BTreeSet<String>,
    bundle_origins: HashMap<String, &'static str>,
    prompt_lines: HashMap<String, String>,
    view_flags: HashMap<String, ToolViewFlags>,
    file_operations_rules: Vec<(Vec<String>, String)>,
    protected: BTreeSet<String>,
    overrides: HashMap<String, String>,
}
#[derive(Default)]
pub struct ToolRegistry {
    inner: RwLock<ToolRegistryInner>,
}
#[derive(Clone)]
pub struct ToolRegistrySnapshot {
    inner: Arc<ToolRegistryInner>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ToolResultPolicy {
    #[default]
    Default,
    SelfBudgeted,
    Coding,
    CodingWithDiff,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Notices {
    #[default]
    Allowed,
    NotInResult,
    NotInRound,
}
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum AliasVisibility {
    Hidden,
    #[deprecated(note = "Register a canonical tool name to advertise an additional spelling")]
    Public,
}
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ToolViewInject {
    Always,
    SpawnRights,
}
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolPermission {
    ReadOnly,
    Task,
    Tool,
    Command,
    Mcp,
}

impl ToolCtx {
    pub fn new(workdir: PathBuf, permission: PermissionPlane, cancel: CancellationToken) -> Self {
        let roots = vec![workdir.clone()];
        Self {
            workdir,
            roots,
            cancel,
            session: None,
            operation: ToolOperation::from_tool_call(ToolCallId::new()),
            permission,
            interaction: InteractionPlane::new().0,
            skills: SkillPlane::default(),
            artifacts: ArtifactPlane,
            schemas: UriSchemaPlane::default(),
            nested: crate::tool::NestedToolPlane::disconnected(),
            parent_session: None,
            agents: None,
            post_write: None,
            guidance: None,
            jobs: None,
        }
    }
    pub fn handles(&self) -> HandleRouter {
        HandleRouter::new(&self.workdir)
            .with_skills(self.skills.clone())
            .with_artifacts(self.artifacts.store(&self.workdir))
            .with_actor_claim(self.operation.actor_claim())
            .with_uri_handlers(Arc::clone(self.schemas.uri_handlers()))
    }
    pub fn with_uri_handler(
        mut self,
        h: Arc<dyn DynamicUriHandler>,
    ) -> Result<Self, SchemeRegistryError> {
        self.schemas = self.schemas.with_uri_handler(h)?;
        Ok(self)
    }
}

impl ToolOperation {
    pub fn from_tool_call(id: ToolCallId) -> Self {
        Self {
            source_tool_call_id: id,
            operation_id: OperationId::from_tool_call(id),
            actor_claim: None,
        }
    }
    pub const fn with_actor_claim(mut self, c: Option<ActorClaim>) -> Self {
        self.actor_claim = c;
        self
    }
    pub fn source_tool_call_id(self) -> ToolCallId {
        self.source_tool_call_id
    }
    pub fn operation_id(self) -> OperationId {
        self.operation_id
    }
    pub const fn actor_claim(self) -> Option<ActorClaim> {
        self.actor_claim
    }
}

pub trait Tool: Send + Sync {
    fn write_tracking(&self, _effects: &ToolCallEffects) -> WriteTracking {
        WriteTracking::Untracked
    }
    fn name(&self) -> &str;
    /// MCP permissions use the original identity even when the model sees an alias.
    fn mcp_permission_name(&self) -> &str {
        self.name()
    }
    fn schema(&self) -> ToolSchema;
    fn result_policy(&self) -> ToolResultPolicy {
        ToolResultPolicy::Default
    }
    fn ends_turn(&self) -> bool {
        false
    }
    fn notices(&self, _: &Value) -> Notices {
        Notices::Allowed
    }
    fn execute<'a>(
        &'a self,
        ctx: &'a ToolCtx,
        input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>>;
}

impl NamedTool {
    pub fn new(name: impl Into<String>, inner: Arc<dyn Tool>) -> Self {
        Self {
            name: name.into(),
            mcp_permission_name: None,
            inner,
        }
    }
    withers! { with_mcp_permission_name(name: Option<String>) => mcp_permission_name; }
}
impl Tool for NamedTool {
    fn write_tracking(&self, effects: &ToolCallEffects) -> WriteTracking {
        self.inner.write_tracking(effects)
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn mcp_permission_name(&self) -> &str {
        self.mcp_permission_name.as_deref().unwrap_or(&self.name)
    }
    fn schema(&self) -> ToolSchema {
        let mut s = self.inner.schema();
        s.name = ToolName::new(self.name.clone());
        s
    }
    fn result_policy(&self) -> ToolResultPolicy {
        self.inner.result_policy()
    }
    fn ends_turn(&self) -> bool {
        self.inner.ends_turn()
    }
    fn notices(&self, o: &Value) -> Notices {
        self.inner.notices(o)
    }
    fn execute<'a>(
        &'a self,
        ctx: &'a ToolCtx,
        input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move { self.inner.execute(ctx, input).await })
    }
}

pub fn obj_schema(name: &str, desc: &str, props: Value, required: &[&str]) -> ToolSchema {
    ToolSchema {
        name: ToolName::new(name),
        description: desc.into(),
        input_schema: json!({ "type": "object", "properties": props, "required": required }),
        output_schema: None,
    }
}

impl ResolvedTool {
    pub fn new(tool: Arc<dyn Tool>, permission: ToolPermission) -> Self {
        Self {
            tool,
            permission,
            effects: None,
            effect_query: None,
            bundle_slots: None,
            hashline_reader: false,
            code_only: false,
            namespace: None,
        }
    }
    withers! { with_code_only(c: bool) => code_only; with_namespace(ns: Option<Arc<crate::tool::ToolNamespace>>) => namespace; }
    getters! {
        pub fn has_declared_effects -> bool: |s| s.effects.is_some();
        pub fn is_code_only -> bool: |s| s.code_only;
        pub fn is_hashline_reader -> bool: |s| s.hashline_reader;
        pub fn namespace -> Option<&Arc<crate::tool::ToolNamespace>>: |s| s.namespace.as_ref();
    }
    pub fn with_effects(mut self, e: EffectsFn) -> Self {
        self.effects = Some(e);
        self
    }
    pub fn with_effect_selector(self, sel: Option<EffectSelector>) -> Self {
        match sel {
            Some(s) => self.with_effects(Arc::new(move |i, w| {
                ToolCallEffects::from_selector(&s, i, w)
            })),
            None => self,
        }
    }
    #[doc(hidden)]
    pub fn with_hashline_reader(mut self) -> Self {
        self.hashline_reader = true;
        self
    }
    pub fn call_effects(&self, input: &Value, wd: &Path) -> ToolCallEffects {
        let mut eff = self.effects.as_ref().map_or_else(
            || ToolCallEffects::for_permission(self.permission),
            |f| f(input, wd),
        );
        eff.write_tracking = self.tool.write_tracking(&eff);
        if self.tool.ends_turn() || self.permission == ToolPermission::Task {
            eff.barrier = true;
            eff.exclusivity = Exclusivity::Exclusive;
        }
        eff
    }
    pub fn invocation(&self, input: &Value) -> Result<Invocation, ToolError> {
        let name = self.tool.name();
        // Typing into a background job's terminal runs commands like `bash`.
        if name == "job" && input.get("op").and_then(Value::as_str) == Some("input") {
            return input
                .get("text")
                .and_then(Value::as_str)
                .map(|t| Invocation::terminal_input(name, t))
                .ok_or_else(|| ToolError::Input("text must be a string".into()));
        }
        let fb = match self.permission {
            ToolPermission::ReadOnly | ToolPermission::Task => Mode::Allow,
            ToolPermission::Tool => Mode::Ask,
            ToolPermission::Command => {
                return input
                    .get("command")
                    .and_then(Value::as_str)
                    .map(|c| Invocation::command(name, c))
                    .ok_or_else(|| ToolError::Input("command must be a string".into()));
            }
            ToolPermission::Mcp => return Ok(Invocation::mcp(self.tool.mcp_permission_name())),
        };
        let inv = Invocation::tool(name, fb);
        let (a, f, ctor): (Action, &str, fn(String) -> Resource) = match name {
            "read" => (Action::Read, "path", Resource::Path),
            "glob" => (Action::Glob, "path", Resource::Path),
            "grep" => (Action::Grep, "path", Resource::Path),
            "edit" | "apply_patch" => (Action::Edit, "path", Resource::Path),
            "write" => (Action::custom("write"), "path", Resource::Path),
            "skill" => (Action::Skill, "name", Resource::Skill),
            "webfetch" => (Action::WebFetch, "url", Resource::Url),
            "websearch" => (Action::WebSearch, "query", Resource::WebSearch),
            _ => return Ok(inv),
        };
        Ok(match input.get(f).and_then(Value::as_str) {
            Some(v) => inv.with_resource(a, ctor(v.into())),
            None => inv,
        })
    }
}

impl ToolRegistry {
    fn write(&self) -> RwLockWriteGuard<'_, ToolRegistryInner> {
        self.inner.write().unwrap_or_else(PoisonError::into_inner)
    }
    fn read(&self) -> RwLockReadGuard<'_, ToolRegistryInner> {
        self.inner.read().unwrap_or_else(PoisonError::into_inner)
    }
    pub fn snapshot(&self) -> ToolRegistrySnapshot {
        ToolRegistrySnapshot {
            inner: Arc::new(self.read().clone()),
        }
    }
    pub fn from_snapshot(s: &ToolRegistrySnapshot) -> Self {
        Self {
            inner: RwLock::new((*s.inner).clone()),
        }
    }
    pub fn logically_matches(&self, snap: &ToolRegistrySnapshot) -> bool {
        let (a, b) = (self.read(), &*snap.inner);
        let same = |l: &HashMap<String, ResolvedTool>, r: &HashMap<String, ResolvedTool>| {
            l.len() == r.len()
                && l.iter().all(|(k, lv)| {
                    r.get(k).is_some_and(|rv| {
                        lv.permission == rv.permission
                            && Arc::ptr_eq(&lv.tool, &rv.tool)
                            && lv.hashline_reader == rv.hashline_reader
                            && match (&lv.effects, &rv.effects) {
                                (None, None) => true,
                                (Some(x), Some(y)) => Arc::ptr_eq(x, y),
                                _ => false,
                            }
                    })
                })
        };
        same(&a.tools, &b.tools)
            && same(&a.aliases, &b.aliases)
            && a.dispatch_identities == b.dispatch_identities
            && a.bundle_origins == b.bundle_origins
            && a.prompt_lines == b.prompt_lines
            && a.view_flags == b.view_flags
            && a.file_operations_rules == b.file_operations_rules
            && a.protected == b.protected
            && a.overrides == b.overrides
    }
    pub fn register(&self, t: Arc<dyn Tool>) -> Result<(), DuplicateName> {
        self.register_with_permission(t, ToolPermission::Tool)
    }
    pub fn register_with_permission(
        &self,
        t: Arc<dyn Tool>,
        p: ToolPermission,
    ) -> Result<(), DuplicateName> {
        self.register_resolved(ResolvedTool::new(t, p), &[], None)
    }
    pub fn register_resolved(
        &self,
        res: ResolvedTool,
        aliases: &[String],
        id: Option<[u8; 32]>,
    ) -> Result<(), DuplicateName> {
        let name = res.tool.name().to_string();
        let mut i = self.write();
        if is_reserved_kernel_tool(&name)
            || i.tools.contains_key(&name)
            || i.aliases.contains_key(&name)
        {
            return Err(DuplicateName { name });
        }
        let mut seen = BTreeSet::new();
        for a in aliases {
            if is_reserved_kernel_tool(a)
                || a == &name
                || !seen.insert(a.as_str())
                || i.tools.contains_key(a)
                || i.aliases.contains_key(a)
            {
                return Err(DuplicateName { name: a.clone() });
            }
        }
        i.tools.insert(name.clone(), res.clone());
        for a in aliases {
            i.aliases.insert(a.clone(), res.clone());
        }
        if let Some(id) = id {
            i.dispatch_identities.insert(name, id);
        }
        Ok(())
    }
    pub fn get(&self, n: &str) -> Option<Arc<dyn Tool>> {
        self.resolve(n).map(|r| r.tool)
    }
    pub fn builtin_bundle_origin(&self, c: &str) -> Option<&'static str> {
        self.read().bundle_origins.get(c).copied()
    }
    pub fn declared_override(&self, c: &str) -> Option<String> {
        self.read().overrides.get(c).cloned()
    }
    pub fn resolve(&self, n: &str) -> Option<ResolvedTool> {
        let i = self.read();
        i.tools.get(n).or_else(|| i.aliases.get(n)).cloned()
    }
    pub fn has_permission(&self, p: ToolPermission) -> bool {
        self.read().tools.values().any(|t| t.permission == p)
    }
    pub fn remove(&self, name: &str) {
        let mut i = self.write();
        if i.tools.remove(name).is_some() {
            i.dispatch_identities.remove(name);
            i.bundle_origins.remove(name);
            i.prompt_lines.remove(name);
            i.view_flags.remove(name);
            i.protected.remove(name);
            i.overrides.remove(name);
            for (t, _) in &mut i.file_operations_rules {
                t.retain(|x| x != name);
            }
            i.file_operations_rules.retain(|(t, _)| !t.is_empty());
        }
        i.aliases.retain(|a, r| a != name && r.tool.name() != name);
    }
    pub fn schemas(&self) -> Vec<ToolSchema> {
        let i = self.read();
        let mut out: Vec<_> = i.tools.values().map(|r| r.tool.schema()).collect();
        out.extend(i.advertised_aliases.iter().filter_map(|a| {
            let mut s = i.aliases.get(a)?.tool.schema();
            s.name = ToolName::new(a.clone());
            Some(s)
        }));
        out
    }
    #[doc(hidden)]
    #[allow(deprecated)]
    pub fn register_builtin<'a>(
        &self,
        t: Arc<dyn Tool>,
        p: ToolPermission,
        a: impl IntoIterator<Item = (&'a str, AliasVisibility)>,
        o: &'static str,
        pr: Option<&str>,
    ) {
        self.register_resolved_builtin(ResolvedTool::new(t, p), a, o, pr);
    }
    #[doc(hidden)]
    #[allow(deprecated)]
    pub fn register_resolved_builtin<'a>(
        &self,
        res: ResolvedTool,
        aliases: impl IntoIterator<Item = (&'a str, AliasVisibility)>,
        origin: &'static str,
        prompt: Option<&str>,
    ) {
        let name = res.tool.name().to_string();
        assert!(
            !is_reserved_kernel_tool(&name),
            "built-in tool `{name}` is reserved for the kernel"
        );
        let mut i = self.write();
        assert!(
            i.tools.insert(name.clone(), res.clone()).is_none(),
            "duplicate built-in tool `{name}`"
        );
        if let Ok(len) = u64::try_from(name.len()) {
            let mut b = b"hya.tool.builtin-dispatch.version-independent/v1".to_vec();
            b.extend_from_slice(&len.to_be_bytes());
            b.extend_from_slice(name.as_bytes());
            i.dispatch_identities
                .insert(name.clone(), Sha256::digest(b).into());
        }
        if let Some(p) = prompt {
            i.prompt_lines.insert(name.clone(), p.into());
        }
        i.bundle_origins.insert(name, origin);
        for (alias, vis) in aliases {
            assert!(
                !is_reserved_kernel_tool(alias),
                "built-in alias `{alias}` is reserved"
            );
            assert!(
                i.aliases.insert(alias.into(), res.clone()).is_none()
                    && !i.tools.contains_key(alias),
                "duplicate built-in alias `{alias}`"
            );
            if vis == AliasVisibility::Public {
                i.advertised_aliases.insert(alias.into());
            }
        }
    }
    #[doc(hidden)]
    pub fn set_view_flags(&self, c: &str, f: ToolViewFlags) {
        let mut i = self.write();
        if f == ToolViewFlags::default() {
            i.view_flags.remove(c);
        } else {
            i.view_flags.insert(c.into(), f);
        }
    }
    #[doc(hidden)]
    pub fn set_protected(&self, c: &str) {
        self.write().protected.insert(c.into());
    }
    #[doc(hidden)]
    pub fn set_overrides(&self, c: &str, t: &str) {
        self.write().overrides.insert(c.into(), t.into());
    }
    #[doc(hidden)]
    pub fn add_file_operations_rule(&self, t: Vec<String>, s: &str) {
        self.write().file_operations_rules.push((t, s.into()));
    }
}

impl ToolRegistrySnapshot {
    getters! {
        pub fn schemas -> Vec<ToolSchema>: |s| s.inner.tools.values().map(|r| r.tool.schema()).collect();
        pub fn canonical_tools -> Vec<(String, ResolvedTool)>: |s| s.inner.tools.iter().map(|(n, r)| (n.clone(), r.clone())).collect();
    }
    pub fn dispatch_identity_v1(&self, c: &str) -> Option<[u8; 32]> {
        self.inner.dispatch_identities.get(c).copied()
    }
    pub fn resolve(&self, n: &str) -> Option<ResolvedTool> {
        self.inner
            .tools
            .get(n)
            .or_else(|| self.inner.aliases.get(n))
            .cloned()
    }
    pub fn prompt_line(&self, c: &str) -> Option<&str> {
        self.inner.prompt_lines.get(c).map(String::as_str)
    }
    pub fn view_flags(&self, c: &str) -> ToolViewFlags {
        self.inner.view_flags.get(c).copied().unwrap_or_default()
    }
    pub fn is_protected(&self, n: &str) -> bool {
        is_reserved_kernel_tool(n) || n == "read" || self.inner.protected.contains(n)
    }
    pub fn file_operations_rule(&self, offered: impl Fn(&str) -> bool) -> Option<&str> {
        self.inner
            .file_operations_rules
            .iter()
            .find(|(t, _)| t.iter().any(|x| offered(x)))
            .map(|(_, s)| s.as_str())
    }
    pub fn aliases_for_canonical(&self, c: &str) -> Vec<String> {
        let mut v: Vec<_> = self
            .inner
            .aliases
            .iter()
            .filter(|(_, r)| r.tool.name() == c)
            .map(|(a, _)| a.clone())
            .collect();
        v.sort_unstable();
        v
    }
}
