//! Optional workspace revisions supplied by a native driver in the session binding.
use std::collections::{HashMap, HashSet};

use hya_native_v3_wire::domain::{
    Event, FileState, MessageId, MessageProjection, Projection, SessionId,
};
use serde_json::{Value, json};

use tokio_util::sync::CancellationToken;

use super::{SessionEngine, TurnBinding, TurnLease};
use crate::core_kernel::CoreError;
use crate::tool::host_runtime::{DriverReport, DriverRequest, NativeDriver};

// A host-owned extension key, outside the publisher/name bundle namespace.
const WORKSPACE: &str = "hya.workspace.v1";

struct Workspace<'a> {
    owner: &'a str,
    driver: &'a dyn NativeDriver,
    binding: &'a TurnBinding,
}

impl<'a> Workspace<'a> {
    fn bound(binding: &'a TurnBinding) -> Result<Option<Self>, CoreError> {
        let mut drivers = binding.drivers_named(WORKSPACE);
        let Some((owner, driver)) = drivers.next() else {
            return Ok(None);
        };
        if let Some((other, _)) = drivers.next() {
            return Err(CoreError::Invalid(format!(
                "multiple workspace drivers: {owner}, {other}"
            )));
        }
        Ok(Some(Self {
            owner,
            driver,
            binding,
        }))
    }

    async fn run(
        &self,
        session: SessionId,
        args: Value,
        cancel: &CancellationToken,
    ) -> Result<DriverReport, CoreError> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        self.driver
            .run(
                DriverRequest {
                    session,
                    agent: None,
                    model: None,
                    workdir: self.binding.workdir().to_owned(),
                    args,
                },
                cancel.child_token(),
            )
            .await
            .map_err(|e| {
                if cancel.is_cancelled() {
                    CoreError::Cancelled
                } else {
                    CoreError::bundle(e)
                }
            })
    }

    async fn state(
        &self,
        session: SessionId,
        cancel: &CancellationToken,
    ) -> Result<String, CoreError> {
        let report = self.run(session, json!({"action":"state"}), cancel).await?;
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        self.revision(report)
    }

    fn revision(&self, report: DriverReport) -> Result<String, CoreError> {
        let revision = report.stdout.trim();
        if report.exit_code != 0 {
            return Err(CoreError::Invalid(format!(
                "{} workspace driver: {}",
                self.owner, report.stderr
            )));
        }
        if revision.is_empty() {
            return Err(CoreError::Invalid(format!(
                "{} workspace driver returned an empty revision",
                self.owner
            )));
        }
        Ok(revision.to_owned())
    }
}

pub(super) async fn state(
    binding: &TurnBinding,
    session: SessionId,
    cancel: &CancellationToken,
) -> Result<Option<String>, CoreError> {
    let Some(ws) = Workspace::bound(binding)? else {
        return Ok(None);
    };
    let revision = ws.state(session, cancel).await?;
    Ok(Some(format!("{session}:{}:{revision}", ws.owner)))
}

pub(super) async fn checkpoint(
    binding: &TurnBinding,
    session: SessionId,
    message: MessageId,
    kind: &str,
    cancel: &CancellationToken,
) -> Result<Option<Event>, CoreError> {
    let Some(ws) = Workspace::bound(binding)? else {
        return Ok(None);
    };
    let revision = ws.state(session, cancel).await?;
    Ok(Some(Event::Extension {
        session,
        bundle: WORKSPACE.into(),
        kind: kind.into(),
        payload: json!({"owner":ws.owner, "message":message, "revision":revision}),
    }))
}

struct Restore<'a> {
    owner: &'a str,
    expected: &'a str,
    target: &'a str,
}

fn plan<'a>(
    events: &'a [Value],
    messages: &HashSet<MessageId>,
    redo: bool,
) -> Result<Option<Restore<'a>>, CoreError> {
    let invalid = || CoreError::Invalid("incomplete or discontinuous workspace history".into());
    let mut aliases = HashMap::new();
    let mut first = None;
    let mut last = None;
    let mut current = None;
    let mut open = None;
    for event in events {
        if event["kind"] == "restoring" || event["kind"] == "restore_refused" {
            continue;
        }
        let p = &event["payload"];
        let owner = p["owner"].as_str().ok_or_else(invalid)?;
        let rev = p["revision"].as_str().ok_or_else(invalid)?;
        // A restore may create a fresh revision with the target's contents.
        let restored = event["kind"] == "restored";
        if restored {
            let target = p["target"].as_str().ok_or_else(invalid)?;
            aliases.insert((owner, rev), target);
        }
        let logical = aliases.get(&(owner, rev)).copied().unwrap_or(rev);
        current = Some((owner, rev, logical));
        if restored {
            continue;
        }
        let message =
            serde_json::from_value::<MessageId>(p["message"].clone()).map_err(CoreError::bundle)?;
        if !messages.contains(&message) {
            continue;
        }
        match event["kind"].as_str() {
            Some("before") if open.is_none() && last.is_none_or(|s| s == (owner, logical)) => {
                open = Some((owner, message));
                first.get_or_insert((owner, logical));
            }
            Some("after") if open == Some((owner, message)) => {
                open = None;
                last = Some((owner, logical));
            }
            _ => return Err(invalid()),
        }
    }
    let Some(first) = first else { return Ok(None) };
    let last = last.ok_or_else(invalid)?;
    let (from, to) = if redo { (first, last) } else { (last, first) };
    let (owner, expected, logical) = current.ok_or_else(invalid)?;
    if open.is_some() || from != (owner, logical) {
        return Err(invalid());
    }
    Ok((from != to).then_some(Restore {
        owner,
        expected,
        target: to.1,
    }))
}

impl SessionEngine {
    pub(super) async fn restore_workspace(
        &self,
        lease: &TurnLease,
        proj: &Projection,
        messages: &[MessageProjection],
        snapshots: Option<&mut Vec<FileState>>,
    ) -> Result<Option<Event>, CoreError> {
        let redo = snapshots.is_none();
        let Some(events) = proj.extensions.get(WORKSPACE).and_then(Value::as_array) else {
            return Ok(None);
        };
        let ids = messages.iter().map(|m| m.id).collect();
        let Some(r) = plan(events, &ids, redo)? else {
            return Ok(None);
        };
        let session = lease.session();
        let cancel = lease.bind_cancel(&CancellationToken::new());
        let binding = self
            .bind_session_runtime(
                session,
                &super::projection_workdir(proj)
                    .ok_or_else(|| CoreError::Invalid("missing workspace directory".into()))?,
            )
            .await?;
        let ws = Workspace::bound(&binding)?
            .filter(|ws| ws.owner == r.owner)
            .ok_or_else(|| {
                CoreError::Invalid(format!("restore requires workspace driver {}", r.owner))
            })?;
        // A lost reply must retry the same CAS, even if the driver already advanced.
        let history = events
            .iter()
            .filter(|e| !matches!(e["kind"].as_str(), Some("restoring" | "restore_refused")))
            .count();
        let key = format!("{session}:{history}:{}:{redo}", messages[0].id);
        let mut operation = key.clone();
        // A refusal only closes its own attempt. Other targets can still be pending.
        for (i, event) in events.iter().enumerate() {
            if event["kind"] == "restore_refused" && event["payload"]["operation_id"] == operation {
                operation = format!("{key}:{i}");
            }
        }
        if let Some(saved) = snapshots.filter(|s| !s.is_empty()) {
            // A driver may also restore local paths. Keep the original redo preimages.
            if let Some(pending) = events
                .iter()
                .rev()
                .find(|e| e["kind"] == "restoring" && e["payload"]["operation_id"] == operation)
            {
                *saved = serde_json::from_value(pending["payload"]["saved"].clone())
                    .map_err(CoreError::bundle)?;
            } else {
                self.emit_for_actor(
                    None,
                    session,
                    Event::Extension {
                        session,
                        bundle: WORKSPACE.into(),
                        kind: "restoring".into(),
                        payload: json!({"operation_id":operation,"saved":saved}),
                    },
                )
                .await?;
            }
        }
        let report = ws
            .run(
                session,
                json!({"action":"restore","expected":r.expected,"target":r.target,"operation_id":operation}),
                &cancel,
            )
            .await?;
        if report.exit_code != 0 {
            // A definitive refusal leaves the workspace untouched. A subsequent
            // attempt gets a new ID and can save edits made since the refusal.
            self.emit_for_actor(
                None,
                session,
                Event::Extension {
                    session,
                    bundle: WORKSPACE.into(),
                    kind: "restore_refused".into(),
                    payload: json!({"operation_id":operation}),
                },
            )
            .await?;
        }
        let revision = ws.revision(report)?;
        Ok(Some(Event::Extension {
            session,
            bundle: WORKSPACE.into(),
            kind: "restored".into(),
            payload: json!({"owner":r.owner,"revision":revision,"target":r.target,"operation_id":operation}),
        }))
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn state_uses_only_the_bound_workspace_driver() {
        use crate::engine::{
            AgentCatalog, RuntimeRegistry, RuntimeSource, RuntimeSourceId, RuntimeSourceOwner,
        };
        use crate::tool::{
            ToolRegistry,
            host_runtime::{DriverReport, HostError},
        };
        use std::sync::Arc;
        struct Driver;
        impl NativeDriver for Driver {
            fn name(&self) -> &str {
                WORKSPACE
            }
            fn run<'a>(
                &'a self,
                r: DriverRequest,
                _: tokio_util::sync::CancellationToken,
            ) -> futures::future::BoxFuture<'a, Result<DriverReport, HostError>> {
                Box::pin(async move {
                    assert_eq!(r.args, json!({"action":"state"}));
                    Ok(DriverReport {
                        stdout: "revision-1".into(),
                        ..Default::default()
                    })
                })
            }
        }
        struct Owner(Vec<Arc<dyn NativeDriver>>);
        impl RuntimeSourceOwner for Owner {
            fn drivers(&self) -> &[Arc<dyn NativeDriver>] {
                &self.0
            }
        }
        let catalog =
            AgentCatalog::new(Arc::new(crate::bundle::BundleCatalog::default())).expect("catalog");
        let registry = RuntimeRegistry::new(ToolRegistry::default(), Arc::new(catalog));
        let bind = || {
            registry
                .bind_turn(std::path::Path::new("/project"))
                .expect("binding")
        };
        let local = bind();
        let add = |id: &str| {
            registry
                .refresh(|cand| {
                    cand.upsert_sources(vec![RuntimeSource::new(
                        RuntimeSourceId::bundle(id),
                        [1; 32],
                        Arc::new(Owner(vec![Arc::new(Driver)])),
                        vec![],
                    )])
                })
                .expect("install driver")
        };
        let session = SessionId::new();
        add("acme/files");
        let virtual_fs = bind();
        add("acme/other");
        let cancel = CancellationToken::new();
        assert!(
            state(&local, session, &cancel)
                .await
                .expect("local")
                .is_none()
        );
        assert_eq!(
            state(&virtual_fs, session, &cancel).await.expect("virtual"),
            Some(format!("{session}:acme/files:revision-1"))
        );
        assert!(state(&bind(), session, &cancel).await.is_err());
    }

    #[test]
    fn replay_uses_actual_heads_for_chained_undo_and_redo() {
        let a = MessageId::new();
        let b = MessageId::new();
        let mark = |kind, message: MessageId, revision| {
            json!({
                "kind":kind,"payload":{"message":message,"owner":"test/store","revision":revision}
            })
        };
        let restored = |revision, target| {
            json!({
                "kind":"restored","payload":{"owner":"test/store","revision":revision,"target":target}
            })
        };
        let mut events = vec![
            mark("before", a, "0"),
            mark("after", a, "1"),
            mark("before", b, "1"),
        ];
        let both = HashSet::from([a, b]);
        assert!(plan(&events, &both, false).is_err());
        events.push(mark("after", b, "2"));
        let check =
            |events: &[Value], selected: &HashSet<_>, redo, expected: &str, target: &str| {
                let Some(r) = plan(events, selected, redo).expect("continuous history") else {
                    panic!("missing restore")
                };
                assert_eq!((r.expected, r.target), (expected, target));
            };
        check(&events, &HashSet::from([b]), false, "2", "1");
        events.push(restored("3", "1"));
        check(&events, &HashSet::from([a]), false, "3", "0");
        events.push(restored("4", "0"));
        check(&events, &both, true, "4", "2");
        events.push(restored("5", "2"));
        check(&events, &both, false, "5", "0");
        events[2] = mark("before", b, "outside");
        assert!(plan(&events, &both, false).is_err());
        assert!(
            plan(&events, &HashSet::new(), false)
                .expect("local turn")
                .is_none()
        );
    }
}
