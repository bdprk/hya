use std::{
    collections::BTreeSet,
    io::ErrorKind,
    os::unix::fs::MetadataExt as _,
    path::{Component, Path, PathBuf},
    sync::Arc,
};

use futures::future::BoxFuture;
pub use hya_native_v3_wire::domain::effects::{EffectClass, EffectSelector, Exclusivity};
use serde_json::Value;

use crate::tool::{
    ToolPermission,
    path::{PatchHeader, absolutize, patch_targets, resolve_file},
    project_scope::resolve_path,
};

pub type EffectsFn = Arc<dyn Fn(&Value, &Path) -> ToolCallEffects + Send + Sync>;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ResourceKey {
    Path(PathResource),
    Uri(String),
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PathResource {
    path: PathBuf,
    inode: Option<(u64, u64)>,
    subtree: bool,
}

impl PathResource {
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
    #[must_use]
    pub fn exists(&self) -> bool {
        self.inode.is_some()
    }
}
/// What a recorded file open tells the scheduler and the undo capture.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteTracking {
    Untracked,
    /// Track actual writes, including overwrites that may reproduce the original bytes.
    Opened,
    /// Each recorded path represents a change even alongside an unscoped process.
    Changed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ToolCallEffects {
    pub effect_class: EffectClass,
    pub read_set: BTreeSet<ResourceKey>,
    pub write_set: BTreeSet<ResourceKey>,
    pub exclusivity: Exclusivity,
    pub barrier: bool,
    pub write_tracking: WriteTracking,
}
enum BatchRole {
    Read,
    Write,
    Exec,
    Serial,
}

pub struct Candidate<'a> {
    pub input: &'a Value,
    pub raw: Option<&'a str>,
}
pub struct ReportedEffects {
    pub class: EffectClass,
    pub exclusivity: Exclusivity,
    pub reads: Vec<String>,
    pub writes: Vec<String>,
}

pub trait EffectQuery: Send + Sync {
    fn query<'a>(
        &'a self,
        wd: &'a Path,
        c: &'a [Candidate<'a>],
    ) -> BoxFuture<'a, Result<Vec<ReportedEffects>, crate::tool::ToolError>>;
}

impl ResourceKey {
    pub fn for_path(wd: &Path, path: &str) -> Option<Self> {
        if path.is_empty() || path.contains("://") {
            return None;
        }
        let path = resolve_path(&resolve_file(&absolutize(wd), path)).ok()?;
        let (inode, subtree) = match path.metadata() {
            Ok(m) => (Some((m.dev(), m.ino())), m.is_dir()),
            Err(e) if e.kind() == ErrorKind::NotFound => (None, false),
            Err(_) => return None,
        };
        Some(Self::Path(PathResource {
            path,
            inode,
            subtree,
        }))
    }
    pub fn for_target(wd: &Path, t: &str) -> Option<Self> {
        if let Some((s, r)) = t.split_once("://") {
            return (!s.is_empty() && !r.is_empty()).then(|| Self::Uri(t.into()));
        }
        Self::for_path(wd, t)
    }
    pub fn covers_file(&self, target: &Self) -> bool {
        matches!((self, target), (Self::Path(r), Self::Path(f)) if r.path == f.path || (r.subtree && f.path.starts_with(&r.path)))
    }
    pub fn overlaps(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Path(l), Self::Path(r)) => {
                l.path == r.path
                    || (l.inode.is_some() && l.inode == r.inode)
                    || ((l.subtree || l.inode.is_none()) && r.path.starts_with(&l.path))
                    || ((r.subtree || r.inode.is_none()) && l.path.starts_with(&r.path))
            }
            (Self::Uri(l), Self::Uri(r)) => l == r,
            _ => false,
        }
    }
}

impl ToolCallEffects {
    pub fn new(effect_class: EffectClass, exclusivity: Exclusivity) -> Self {
        let barrier = effect_class == EffectClass::SessionControl;
        Self {
            effect_class,
            read_set: BTreeSet::new(),
            write_set: BTreeSet::new(),
            exclusivity: if barrier || effect_class == EffectClass::Irreversible {
                Exclusivity::Exclusive
            } else {
                exclusivity
            },
            barrier,
            write_tracking: WriteTracking::Untracked,
        }
    }
    pub fn read_only() -> Self {
        Self::new(EffectClass::ReadOnly, Exclusivity::Concurrent)
    }
    pub fn for_permission(p: ToolPermission) -> Self {
        match p {
            ToolPermission::ReadOnly => Self::read_only(),
            ToolPermission::Task => Self::new(EffectClass::SessionControl, Exclusivity::Exclusive),
            ToolPermission::Mcp => Self::new(EffectClass::NetworkExternal, Exclusivity::Exclusive),
            ToolPermission::Tool | ToolPermission::Command => {
                Self::new(EffectClass::ProcessExec, Exclusivity::Exclusive)
            }
        }
    }
    pub fn is_batch_barrier(&self) -> bool {
        self.barrier
            || matches!(
                self.effect_class,
                EffectClass::SessionControl | EffectClass::Irreversible
            )
    }

    /// Whether a later call has to wait for an unfinished earlier call in its batch.
    pub fn waits_for_earlier(earlier: Option<&Self>, later: Option<&Self>) -> bool {
        use BatchRole::{Exec, Read, Serial, Write};

        let (Some(earlier), Some(later)) = (earlier, later) else {
            return true;
        };
        // When a process names no targets, a before/after diff alone cannot
        // distinguish its writes from a tool that left the contents unchanged.
        let ambiguous = |process: &Self, other: &Self| {
            process.effect_class == EffectClass::ProcessExec
                && process.read_set.is_empty()
                && process.write_set.is_empty()
                && other.write_tracking != WriteTracking::Changed
                && other
                    .write_set
                    .iter()
                    .any(|key| matches!(key, ResourceKey::Path(_)))
        };
        if ambiguous(earlier, later) || ambiguous(later, earlier) {
            return true;
        }
        match (earlier.batch_role(), later.batch_role()) {
            (Serial, _) | (_, Serial) => true,
            (Read, Read) => false,
            (Exec, _) | (_, Exec) | (Write, Write) => earlier.resource_conflicts_with(later),
            (Read, Write) => earlier.read_may_conflict(later),
            (Write, Read) => later.read_may_conflict(earlier),
        }
    }

    fn batch_role(&self) -> BatchRole {
        if self.is_batch_barrier() || self.exclusivity == Exclusivity::Exclusive {
            return BatchRole::Serial;
        }
        match self.effect_class {
            EffectClass::ProcessExec => BatchRole::Exec,
            EffectClass::ReadOnly if !self.write_set.is_empty() => BatchRole::Serial,
            _ if !self.write_set.is_empty() => BatchRole::Write,
            EffectClass::ReadOnly | EffectClass::NetworkExternal => BatchRole::Read,
            _ => BatchRole::Serial,
        }
    }

    fn read_may_conflict(&self, write: &Self) -> bool {
        if self.read_set.is_empty() {
            self.effect_class != EffectClass::NetworkExternal
        } else {
            self.resource_conflicts_with(write)
        }
    }

    pub fn resource_conflicts_with(&self, o: &Self) -> bool {
        let hit = |a: &BTreeSet<ResourceKey>, b: &BTreeSet<ResourceKey>| {
            a.iter().any(|x| b.iter().any(|y| x.overlaps(y)))
        };
        hit(&self.write_set, &o.read_set)
            || hit(&self.write_set, &o.write_set)
            || hit(&o.write_set, &self.read_set)
    }
    pub fn from_selector(sel: &EffectSelector, input: &Value, wd: &Path) -> Self {
        let excl = match (sel.exclusivity, sel.effect_class) {
            (Some(exclusivity), _) => exclusivity,
            (_, EffectClass::ReadOnly) if sel.write_set.is_empty() => Exclusivity::Concurrent,
            (_, EffectClass::WorkspaceWrite) if !sel.write_set.is_empty() => {
                Exclusivity::Concurrent
            }
            _ => Exclusivity::Exclusive,
        };
        let mut eff = Self::new(sel.effect_class, excl);
        for (set, r, w) in [(&sel.read_set, true, false), (&sel.write_set, false, true)] {
            for p in set {
                eff = eff.with_path(wd, input.pointer(p).and_then(Value::as_str), r, w);
            }
        }
        eff
    }
    pub fn with_path(mut self, wd: &Path, path: Option<&str>, read: bool, write: bool) -> Self {
        match path.and_then(|p| ResourceKey::for_path(wd, p)) {
            Some(k) => {
                if read {
                    self.read_set.insert(k.clone());
                }
                if write {
                    self.write_set.insert(k);
                }
            }
            None => self.exclusivity = Exclusivity::Exclusive,
        }
        self
    }
}

pub fn apply_patch_effects(input: &Value, wd: &Path) -> ToolCallEffects {
    let mut eff = ToolCallEffects::new(EffectClass::WorkspaceWrite, Exclusivity::Concurrent);
    let Some(targets) = patch_targets(input) else {
        eff.exclusivity = Exclusivity::Exclusive;
        return eff;
    };
    for (kind, path) in targets {
        let p = Path::new(path);
        let valid = p.components().any(|c| matches!(c, Component::Normal(_)))
            && !p.components().any(|c| c == Component::ParentDir);
        let reads = matches!(kind, PatchHeader::Update | PatchHeader::Delete);
        eff = eff.with_path(wd, valid.then_some(path), reads, true);
        if reads && wd.join(path).is_symlink() {
            eff.exclusivity = Exclusivity::Exclusive;
        }
    }
    eff
}

pub fn grep_effects(input: &Value, wd: &Path) -> ToolCallEffects {
    let mut eff = ToolCallEffects::read_only();
    match input
        .get("path")
        .map_or(Some("."), Value::as_str)
        .and_then(|p| ResourceKey::for_path(wd, p))
    {
        Some(k) => {
            eff.read_set.insert(k);
        }
        None => eff.exclusivity = Exclusivity::Exclusive,
    }
    eff
}

impl ReportedEffects {
    pub fn resolve(&self, wd: &Path) -> ToolCallEffects {
        let mut eff = ToolCallEffects::new(self.class, self.exclusivity);
        for (targets, read) in [(&self.reads, true), (&self.writes, false)] {
            for t in targets {
                match ResourceKey::for_target(wd, t) {
                    Some(k) if read => {
                        eff.read_set.insert(k);
                    }
                    Some(k) => {
                        eff.write_set.insert(k);
                    }
                    None => eff.exclusivity = Exclusivity::Exclusive,
                }
            }
        }
        eff
    }
}

pub fn bash_effects(input: &Value, wd: &Path) -> ToolCallEffects {
    let cwd_resolves = input
        .get("cwd")
        .map_or(Some("."), Value::as_str)
        .and_then(|cwd| ResourceKey::for_path(wd, cwd))
        .is_some();
    let exclusivity = if input["command"].is_string() && cwd_resolves {
        Exclusivity::Concurrent
    } else {
        Exclusivity::Exclusive
    };
    ToolCallEffects::new(EffectClass::ProcessExec, exclusivity)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn batch_dependencies_follow_declared_targets() {
        let wd = Path::new(".");
        let read = ToolCallEffects::read_only().with_path(wd, Some("a"), true, false);
        let mut write = ToolCallEffects::new(EffectClass::WorkspaceWrite, Exclusivity::Concurrent)
            .with_path(wd, Some("a"), true, true);
        let exec = bash_effects(&json!({"command": "echo hi > a"}), wd);
        assert!(ToolCallEffects::waits_for_earlier(
            Some(&write),
            Some(&exec)
        ));
        assert!(ToolCallEffects::waits_for_earlier(
            Some(&exec),
            Some(&write)
        ));
        write.write_tracking = WriteTracking::Changed;
        for (earlier, expected) in [
            (&read, [false, true, false]),
            (&write, [true, true, false]),
            (&exec, [false, false, false]),
        ] {
            assert_eq!(
                [&read, &write, &exec].map(|later| {
                    ToolCallEffects::waits_for_earlier(Some(earlier), Some(later))
                }),
                expected,
                "earlier: {earlier:?}",
            );
        }
        let declared = ToolCallEffects::from_selector(
            &EffectSelector {
                effect_class: EffectClass::ProcessExec,
                exclusivity: Some(Exclusivity::Concurrent),
                read_set: vec![],
                write_set: vec!["/out".into()],
            },
            &json!({"out":"a"}),
            wd,
        );
        for same in [&read, &write, &declared] {
            assert!(ToolCallEffects::waits_for_earlier(
                Some(same),
                Some(&declared)
            ));
            assert!(ToolCallEffects::waits_for_earlier(
                Some(&declared),
                Some(same)
            ));
        }
        let other = ToolCallEffects::new(EffectClass::WorkspaceWrite, Exclusivity::Concurrent)
            .with_path(wd, Some("b"), true, true);
        assert!(!ToolCallEffects::waits_for_earlier(
            Some(&declared),
            Some(&other)
        ));
        assert!(!ToolCallEffects::waits_for_earlier(
            Some(&write),
            Some(&other)
        ));
        assert!(!ToolCallEffects::waits_for_earlier(
            Some(&read),
            Some(&other)
        ));
        assert!(!ToolCallEffects::waits_for_earlier(
            Some(&other),
            Some(&read)
        ));
    }

    #[test]
    fn unresolved_and_barrier_calls_order_both_sides_of_the_batch() {
        let wd = Path::new(".");
        let read = ToolCallEffects::read_only();
        let exec = bash_effects(&json!({"command": "pwd"}), wd);
        let mut ends_turn = read.clone();
        ends_turn.barrier = true;
        for serial in [
            None,
            Some(ToolCallEffects::for_permission(ToolPermission::Mcp)),
            Some(ToolCallEffects::new(
                EffectClass::SessionControl,
                Exclusivity::Concurrent,
            )),
            Some(ToolCallEffects::new(
                EffectClass::Irreversible,
                Exclusivity::Concurrent,
            )),
            Some(ToolCallEffects::new(
                EffectClass::WorkspaceWrite,
                Exclusivity::Concurrent,
            )),
            Some(ToolCallEffects::read_only().with_path(wd, None, true, false)),
            Some(bash_effects(&json!({"command": "pwd", "cwd": ""}), wd)),
            Some(ends_turn),
        ] {
            for call in [&read, &exec] {
                assert!(ToolCallEffects::waits_for_earlier(
                    serial.as_ref(),
                    Some(call)
                ));
                assert!(ToolCallEffects::waits_for_earlier(
                    Some(call),
                    serial.as_ref()
                ));
            }
        }
    }
}
