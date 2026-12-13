#![allow(clippy::unwrap_used)]

use super::{CreateSession, SessionEngine};
use crate::core_kernel::CoreError;
use crate::engine::{AgentSpec, EventBus, RuntimeCatalogRefresh, RuntimeRegistry};
use crate::provider::ProviderRouter;
use crate::provider_test_support::{FakeProvider, FakeStep};
use crate::tool::{Action, Decision, PermissionPlane, PermissionPolicy};
use futures::future::BoxFuture;
use hya_native_v3_wire::domain::{
    AgentName, Event, FinishReason, ModelRef, ProjectId, Projection, SessionId, SessionKind,
};
use serde_json::json;
use std::{path::Path, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

fn path(p: &Path) -> String {
    p.to_str().unwrap().to_owned()
}

fn spec(
    workdir: &Path,
    project: Option<ProjectId>,
    additional_roots: Vec<String>,
) -> CreateSession {
    CreateSession {
        parent: None,
        agent: AgentName::new("hya-main"),
        model: ModelRef::new("fake"),
        workdir: path(workdir),
        additional_roots,
        project,
        kind: if project.is_some() {
            SessionKind::Project
        } else {
            SessionKind::Temporary
        },
    }
}

struct Trust;
impl RuntimeCatalogRefresh for Trust {
    fn refresh_if_changed<'a>(
        &'a self,
        _: &'a RuntimeRegistry,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(async { Ok(false) })
    }
    fn validate_additional_root_trust(&self, root: &Path) -> Result<(), CoreError> {
        if root.ends_with("blocked") {
            return Err(CoreError::Invalid("blocked by test trust preflight".into()));
        }
        Ok(())
    }
}

#[tokio::test]
async fn additional_roots_validate_before_writing_and_replay_clears() {
    let engine = super::read_in_code_tests::engine()
        .await
        .with_catalog_refresh(Arc::new(Trust));
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("cwd");
    let more = dir.path().join("more");
    let blocked = dir.path().join("blocked");
    for p in [&cwd, &more, &blocked] {
        std::fs::create_dir(p).unwrap();
    }
    let alias = dir.path().join("alias");
    std::os::unix::fs::symlink(&more, &alias).unwrap();
    let project = engine
        .store
        .create_project("sample", &[path(&cwd)])
        .await
        .unwrap()
        .id;
    let forbidden = [
        "relative".into(),
        format!("{}/../more", cwd.display()),
        path(&dir.path().join("absent")),
        path(&blocked),
    ];
    for (i, bad) in forbidden.iter().enumerate() {
        let id = SessionId::new();
        let err = engine
            .create_with_options(
                Some(id),
                spec(&cwd, Some(project), vec![path(&more), bad.clone()]),
                None,
                false,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(matches!(err, CoreError::ProjectUntrusted(_)), i == 3);
        assert!(matches!(
            err,
            CoreError::ProjectUntrusted(_) | CoreError::Invalid(_)
        ));
        assert!(engine.store.replay(id).await.unwrap().is_empty());
    }
    let session = engine
        .create(spec(
            &cwd,
            Some(project),
            vec![path(&cwd), path(&more), path(&alias)],
        ))
        .await
        .unwrap();
    let stored = path(&more.canonicalize().unwrap());
    let before = engine.store.read_projection_core(session).await.unwrap();
    assert_eq!(
        before.session.additional_roots,
        std::slice::from_ref(&stored)
    );
    for bad in forbidden {
        assert!(
            engine
                .set_additional_roots(session, vec![bad])
                .await
                .is_err()
        );
        assert_eq!(
            engine
                .store
                .read_projection_core(session)
                .await
                .unwrap()
                .last_seq,
            before.last_seq
        );
    }
    engine
        .set_additional_roots(session, Vec::new())
        .await
        .unwrap();
    let mut replay = Projection::default();
    let mut lists = Vec::new();
    for env in engine.store.replay(session).await.unwrap() {
        replay.apply(&env);
        if matches!(env.event, Event::SessionRootsSet { .. }) {
            lists.push(replay.session.additional_roots.clone());
        }
    }
    assert_eq!(lists, [vec![stored], vec![]]);
    assert_eq!(
        replay.session.additional_roots,
        engine
            .store
            .read_projection_core(session)
            .await
            .unwrap()
            .session
            .additional_roots
    );
}

#[tokio::test]
async fn additional_roots_allow_file_tools_without_external_approval() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("cwd");
    let more = dir.path().join("more");
    for p in [&cwd, &more] {
        std::fs::create_dir(p).unwrap();
    }
    let file = more.join("file");
    std::fs::write(&file, "before").unwrap();
    let read = || FakeStep::ToolCall {
        name: "read".into(),
        input: json!({"path": file}),
    };
    let done = || FakeStep::Finish(FinishReason::ToolCalls);
    let provider = FakeProvider::scripted_turns(vec![
        vec![read(), done()],
        vec![
            FakeStep::ToolCall {
                name: "write".into(),
                input: json!({"path": file, "content": "after"}),
            },
            done(),
        ],
        vec![FakeStep::Finish(FinishReason::Stop)],
        vec![read(), done()],
        vec![FakeStep::Finish(FinishReason::Stop)],
        vec![read(), done()],
        vec![FakeStep::Finish(FinishReason::Stop)],
    ]);
    let (plane, mut asks) = PermissionPlane::new(PermissionPolicy::default());
    let engine = SessionEngine::new(
        crate::store::SessionStore::connect_memory().await.unwrap(),
        Arc::new(ProviderRouter::new().with(Arc::new(provider))),
        crate::engine::test_support::runtime(crate::engine::test_support::stand_in_registry()),
        plane,
        EventBus::default(),
    );
    let project = engine
        .store
        .create_project("sample", &[path(&cwd)])
        .await
        .unwrap()
        .id;
    let root = engine
        .create(spec(&cwd, Some(project), vec![path(&more)]))
        .await
        .unwrap();
    let sibling = engine
        .create(spec(&cwd, Some(project), vec![]))
        .await
        .unwrap();
    let agent = AgentSpec {
        name: AgentName::new("hya-main"),
        model: ModelRef::new("fake"),
        system_prompt: String::new(),
        workdir: cwd,
        reasoning: None,
    };
    engine
        .set_permission_mode(root, "acceptEdits")
        .await
        .unwrap();
    let mut seen = Vec::new();
    for turn in [root, sibling, root] {
        if turn == root && !seen.is_empty() {
            engine.set_additional_roots(root, vec![]).await.unwrap();
        }
        engine
            .admit_user_prompt(turn, "read or update the file".into())
            .await
            .unwrap();
        let result = engine.run_turn(turn, &agent, CancellationToken::new());
        tokio::pin!(result);
        let count = tokio::time::timeout(Duration::from_secs(5), async {
            let mut count = 0;
            loop {
                tokio::select! {
                    end = &mut result => { end.unwrap(); break count; }
                    ask = asks.recv() => {
                        let ask = ask.unwrap();
                        assert_eq!(ask.action, Action::ExternalDirectory);
                        count += 1;
                        ask.reply.send(Decision::Reject { feedback: None }).unwrap();
                    }
                }
            }
        })
        .await
        .unwrap();
        seen.push(count);
    }
    assert_eq!(seen, [0, 1, 1]);
    assert_eq!(std::fs::read_to_string(file).unwrap(), "after");
}

#[tokio::test]
async fn additional_roots_keep_grants_local_and_inherit_to_children() {
    use crate::tool::permission_batch::{ApprovalScope, BatchInvocation, ScopedGrant};
    use crate::tool::{GrantScope, Invocation, Mode, Resource, ToolPermission};
    use hya_native_v3_wire::domain::ToolCallId;

    let engine = super::read_in_code_tests::engine().await;
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().canonicalize().unwrap();
    let cwd = base.join("cwd");
    let more = base.join("more");
    for p in [&cwd, &more] {
        std::fs::create_dir(p).unwrap();
    }
    let project = engine
        .store
        .create_project("sample", &[path(&cwd)])
        .await
        .unwrap()
        .id;
    let root = engine
        .create(spec(&cwd, Some(project), vec![]))
        .await
        .unwrap();
    let sibling = engine
        .create(spec(&cwd, Some(project), vec![]))
        .await
        .unwrap();
    let mut child_spec = spec(&cwd, Some(project), vec![]);
    child_spec.parent = Some(root);
    let child = engine.create(child_spec).await.unwrap();
    engine
        .set_additional_roots(root, vec![path(&more)])
        .await
        .unwrap();
    let binding = engine.bind_root_runtime(&cwd).await.unwrap();
    let policy = async |s| {
        let projection = engine.store.read_projection_core(s).await.unwrap();
        let workspace = engine
            .session_workspace(s, &projection, &cwd)
            .await
            .unwrap();
        engine
            .tool_call_permission(
                &binding,
                s,
                &AgentName::new("hya-main"),
                &[],
                &workspace,
                None,
            )
            .await
            .unwrap()
    };
    let root_perm = policy(root).await;
    let child_perm = policy(child).await;
    let sibling_perm = policy(sibling).await;
    let call = ToolCallId::new();
    let invocation = Invocation::tool("write", Mode::Ask)
        .with_resource(Action::Edit, Resource::Path(path(&more.join("file"))));
    let decide = |snapshot: &dyn crate::tool::permission_batch::BatchSnapshot| {
        snapshot
            .decide_step(
                &[BatchInvocation {
                    call,
                    invocation: &invocation,
                    tool: "write",
                    permission: ToolPermission::Tool,
                    own_call: false,
                    input: None,
                }],
                &cwd,
            )
            .pop()
            .unwrap()
            .1
    };
    let (_, plane, snap) = root_perm.step_view();
    let (asks, _, _) = decide(&*snap).park(&plane).await.unwrap();
    let [ask] = asks.as_slice() else {
        panic!("expected one edit approval")
    };
    assert!(ask.request.remember.session_root);
    assert_eq!(ask.request.remember.scope, Some(GrantScope::Session(root)));
    let key = ask.key.clone();
    let ledger = &engine.session_permissions.grants;
    let life = Arc::new(());
    let entry = ledger
        .prepare_issue(
            root,
            ScopedGrant::new(key.clone(), ApprovalScope::Turn, None, 0),
            None,
            Arc::downgrade(&life),
            vec![cwd.clone(), more.clone()],
            None,
        )
        .unwrap();
    let turn_grant = entry.id;
    ledger.commit_issue(root, entry);
    let inherited = async |perm: &super::permissions::ToolPermission| {
        let (_, _, snapshot) = perm.step_view();
        let mut approval = decide(&*snapshot);
        perm.apply_grants(call, &mut approval, perm.live_parent_roots().await.as_ref());
        approval.grants().collect::<Vec<_>>()
    };
    assert_eq!(inherited(&child_perm).await, [turn_grant]);
    assert!(inherited(&sibling_perm).await.is_empty());
    drop(life);
    let session_grant = engine
        .issue_scoped_grant(
            root,
            ScopedGrant::new(key, ApprovalScope::Session, None, 0),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inherited(&child_perm).await, [session_grant]);
    assert!(inherited(&sibling_perm).await.is_empty());
    let projection = engine.store.read_projection_core(root).await.unwrap();
    let grant = projection
        .session
        .active_grants
        .values()
        .find_map(|g| g.binding.as_ref())
        .unwrap();
    assert_eq!(grant.project, None);
    engine.set_additional_roots(root, vec![]).await.unwrap();
    assert!(inherited(&policy(child).await).await.is_empty());
}

async fn engine_on(
    store: crate::store::SessionStore,
    provider: FakeProvider,
) -> (
    SessionEngine,
    tokio::sync::mpsc::UnboundedReceiver<crate::tool::AskRequest>,
) {
    let (plane, asks) = PermissionPlane::new(PermissionPolicy::default());
    let engine = SessionEngine::new(
        store,
        Arc::new(ProviderRouter::new().with(Arc::new(provider))),
        crate::engine::test_support::runtime(crate::engine::test_support::stand_in_registry()),
        plane,
        EventBus::default(),
    );
    (engine, asks)
}

#[tokio::test]
async fn session_roots_replaced_by_symlinks_leave_the_scope() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().canonicalize().unwrap();
    let [cwd, outer, solo, private] = ["cwd", "outer", "solo", "private"].map(|n| dir.join(n));
    let inner = outer.join("inner");
    for p in [&cwd, &outer, &inner, &solo, &private] {
        std::fs::create_dir(p).unwrap();
    }
    let secret = private.join("secret");
    std::fs::write(&secret, "SECRET").unwrap();
    let read = || {
        vec![
            FakeStep::ToolCall {
                name: "read".into(),
                input: json!({"path": secret}),
            },
            FakeStep::Finish(FinishReason::ToolCalls),
        ]
    };
    let stop = || vec![FakeStep::Finish(FinishReason::Stop)];
    let provider = FakeProvider::scripted_turns(vec![read(), stop(), read(), stop()]);
    let (engine, mut asks) = engine_on(
        crate::store::SessionStore::connect_memory().await.unwrap(),
        provider,
    )
    .await;
    let project = engine
        .store
        .create_project("sample", &[path(&cwd)])
        .await
        .unwrap()
        .id;
    let nested_roots = vec![path(&outer), path(&inner)];
    let nested = engine
        .create(spec(&cwd, Some(project), nested_roots.clone()))
        .await
        .unwrap();
    let stored = engine.store.read_projection_core(nested).await.unwrap();
    assert_eq!(stored.session.additional_roots, [path(&outer)]);
    // A log written before nested roots were dropped can still hold one.
    engine
        .emit_interactive(
            nested,
            Event::SessionRootsSet {
                session: nested,
                roots: nested_roots,
            },
        )
        .await
        .unwrap();
    let single = engine
        .create(spec(&cwd, Some(project), vec![path(&solo)]))
        .await
        .unwrap();
    for root in [&inner, &solo] {
        std::fs::remove_dir(root).unwrap();
        std::os::unix::fs::symlink(&private, root).unwrap();
    }
    let agent = AgentSpec {
        name: AgentName::new("hya-main"),
        model: ModelRef::new("fake"),
        system_prompt: String::new(),
        workdir: cwd.clone(),
        reasoning: None,
    };
    for session in [nested, single] {
        engine
            .admit_user_prompt(session, "read the file".into())
            .await
            .unwrap();
        let result = engine.run_turn(session, &agent, CancellationToken::new());
        tokio::pin!(result);
        let mut seen = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    end = &mut result => { end.unwrap(); break; }
                    ask = asks.recv() => {
                        let ask = ask.unwrap();
                        seen.push(ask.action.clone());
                        ask.reply.send(Decision::Reject { feedback: None }).unwrap();
                    }
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(seen, [Action::ExternalDirectory]);
        let projection = engine.store.read_projection_core(session).await.unwrap();
        assert!(
            !serde_json::to_string(&projection.session.messages)
                .unwrap()
                .contains("SECRET")
        );
    }
}

#[tokio::test]
async fn children_keep_inherited_grants_when_the_root_session_gains_a_root() {
    use crate::tool::permission_batch::{ApprovalScope, BatchInvocation, ScopedGrant};
    use crate::tool::{Invocation, Mode, Resource, ToolPermission};
    use hya_native_v3_wire::domain::ToolCallId;

    let engine = super::read_in_code_tests::engine().await;
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().canonicalize().unwrap();
    let (cwd, more) = (dir.join("cwd"), dir.join("more"));
    for p in [&cwd, &more] {
        std::fs::create_dir(p).unwrap();
    }
    let project = engine
        .store
        .create_project("sample", &[path(&cwd)])
        .await
        .unwrap()
        .id;
    let root = engine
        .create(spec(&cwd, Some(project), vec![]))
        .await
        .unwrap();
    let mut child_spec = spec(&cwd, Some(project), vec![]);
    child_spec.parent = Some(root);
    let child = engine.create(child_spec).await.unwrap();
    let binding = engine.bind_root_runtime(&cwd).await.unwrap();
    let policy = async |s| {
        let projection = engine.store.read_projection_core(s).await.unwrap();
        let workspace = engine
            .session_workspace(s, &projection, &cwd)
            .await
            .unwrap();
        engine
            .tool_call_permission(
                &binding,
                s,
                &AgentName::new("hya-main"),
                &[],
                &workspace,
                None,
            )
            .await
            .unwrap()
    };
    let call = ToolCallId::new();
    let edit = |file: std::path::PathBuf| {
        Invocation::tool("write", Mode::Ask)
            .with_resource(Action::Edit, Resource::Path(path(&file)))
    };
    let (in_cwd, in_more) = (edit(cwd.join("file")), edit(more.join("file")));
    let decide = |snapshot: &dyn crate::tool::permission_batch::BatchSnapshot,
                  invocation: &Invocation| {
        snapshot
            .decide_step(
                &[BatchInvocation {
                    call,
                    invocation,
                    tool: "write",
                    permission: ToolPermission::Tool,
                    own_call: false,
                    input: None,
                }],
                &cwd,
            )
            .pop()
            .unwrap()
            .1
    };
    let key = async |invocation: &Invocation| {
        let (_, plane, snapshot) = policy(root).await.step_view();
        let (asks, _, _) = decide(&*snapshot, invocation).park(&plane).await.unwrap();
        asks[0].key.clone()
    };
    let inherited = async |invocation: &Invocation| {
        let perm = policy(child).await;
        let (_, _, snapshot) = perm.step_view();
        let mut approval = decide(&*snapshot, invocation);
        perm.apply_grants(call, &mut approval, perm.live_parent_roots().await.as_ref());
        approval.grants().collect::<Vec<_>>()
    };
    let grant = engine
        .issue_scoped_grant(
            root,
            ScopedGrant::new(key(&in_cwd).await, ApprovalScope::Session, None, 0),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inherited(&in_cwd).await, [grant]);
    engine
        .set_additional_roots(root, vec![path(&more)])
        .await
        .unwrap();
    assert_eq!(inherited(&in_cwd).await, [grant]);

    // A grant issued while `more` was not a root does not cover a path there.
    let ledger = &engine.session_permissions.grants;
    let life = Arc::new(());
    let entry = ledger
        .prepare_issue(
            root,
            ScopedGrant::new(key(&in_more).await, ApprovalScope::Turn, None, 0),
            None,
            Arc::downgrade(&life),
            vec![cwd.clone()],
            None,
        )
        .unwrap();
    ledger.commit_issue(root, entry);
    assert!(inherited(&in_more).await.is_empty());
}

#[tokio::test]
async fn always_under_a_session_root_is_a_listed_revocable_replayed_session_grant() {
    use crate::tool::Resource;
    use crate::tool::permission_batch::{ApprovalGroupKey, ApprovalScope, ScopedGrant};

    let store = crate::store::SessionStore::connect_memory().await.unwrap();
    let (engine, mut asks) = engine_on(store.clone(), FakeProvider::scripted_turns(vec![])).await;
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().canonicalize().unwrap();
    let (cwd, more) = (dir.join("cwd"), dir.join("more"));
    for p in [&cwd, &more] {
        std::fs::create_dir(p).unwrap();
    }
    let project = store
        .create_project("sample", &[path(&cwd)])
        .await
        .unwrap()
        .id;
    let root = engine
        .create(spec(&cwd, Some(project), vec![path(&more)]))
        .await
        .unwrap();
    let sibling = engine
        .create(spec(&cwd, Some(project), vec![path(&more)]))
        .await
        .unwrap();
    let plane = async |engine: &SessionEngine, s| {
        let binding = engine.bind_root_runtime(&cwd).await.unwrap();
        let projection = engine.store.read_projection_core(s).await.unwrap();
        let workspace = engine
            .session_workspace(s, &projection, &cwd)
            .await
            .unwrap();
        engine
            .tool_call_permission(
                &binding,
                s,
                &AgentName::new("hya-main"),
                &[],
                &workspace,
                None,
            )
            .await
            .unwrap()
            .plane()
    };
    let resource = Resource::Path(path(&more.join("file")));
    // `Some(session_root)` when the edit asked, `None` when it was allowed without asking.
    let asked =
        async |plane: PermissionPlane,
               asks: &mut tokio::sync::mpsc::UnboundedReceiver<crate::tool::AskRequest>| {
            let check = plane.assert(Action::Edit, resource.clone());
            tokio::pin!(check);
            tokio::select! {
                biased;
                allowed = &mut check => { allowed.unwrap(); None }
                ask = asks.recv() => {
                    let ask = ask.unwrap();
                    let session_root = ask.remember.session_root;
                    ask.reply.send(Decision::Reject { feedback: None }).unwrap();
                    check.await.unwrap_err();
                    Some(session_root)
                }
            }
        };
    assert_eq!(
        asked(plane(&engine, root).await, &mut asks).await,
        Some(true)
    );

    // What the server records for an "Always" reply to that ask.
    let key = ApprovalGroupKey::exact(&Action::Edit, &resource);
    let grant = engine
        .issue_scoped_grant(
            root,
            ScopedGrant::new(key, ApprovalScope::Session, None, 0),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let listed = engine.list_session_grants(root).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        (listed[0].0, listed[0].1.scope),
        (grant, ApprovalScope::Session)
    );
    let projection = store.read_projection_core(root).await.unwrap();
    let recorded: Vec<_> = projection.session.active_grants.values().collect();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].binding.as_ref().unwrap().project, None);
    assert_eq!(asked(plane(&engine, root).await, &mut asks).await, None);
    assert_eq!(
        asked(plane(&engine, sibling).await, &mut asks).await,
        Some(true)
    );
    assert!(
        engine
            .list_session_grants(sibling)
            .await
            .unwrap()
            .is_empty()
    );

    // A new process rebuilds the grant from the event log.
    let (restarted, mut restarted_asks) =
        engine_on(store.clone(), FakeProvider::scripted_turns(vec![])).await;
    assert_eq!(
        asked(plane(&restarted, root).await, &mut restarted_asks).await,
        None
    );
    assert_eq!(
        asked(plane(&restarted, sibling).await, &mut restarted_asks).await,
        Some(true)
    );

    assert!(engine.revoke_session_grant(root, grant).await.unwrap());
    assert!(engine.list_session_grants(root).await.unwrap().is_empty());
    assert_eq!(
        asked(plane(&engine, root).await, &mut asks).await,
        Some(true)
    );
}
