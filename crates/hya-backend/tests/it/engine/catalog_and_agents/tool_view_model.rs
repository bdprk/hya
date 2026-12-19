//! A cross product of agents, spawners and children whose tool views are
//! checked against a reference model of the rules. The model shares nothing
//! with the code under test.

use super::*;
use hya_backend::tool::{ToolViewFlags, ToolViewInject};

mod model;

use model::Agent;

/// Every way an agent may refer to a fixture resource: each id form, short
/// name, alias and declared local id, one resource per line.
const REFS: &str = "
    harness:tool/read read
    harness:tool/edit edit harness:tool/alpha__edit
    harness:tool/kshell kshell bundle:acme/kit/tool/ksh ksh harness:tool/ksh
    harness:tool/net__jsfetch net__jsfetch harness:tool/jsfetch
    harness:tool/alpha__peek harness:tool/peek peek
    harness:tool/coord harness:tool/guard harness:tool/skill
    bundle:acme/kit/mcp/srv bundle:acme/full/mcp/srv srv
    harness:mcp/web__lookup web__lookup
    harness:skill/* harness:skill/proj proj";

/// Agents that combine references, one per line: id, bundle, then
/// `allow=`, `alias=<name>:<target>` and `advertise=` lists.
const COMBINED: &str = "
    kit-h kit allow=harness:tool/kshell,bundle:acme/kit/mcp/srv advertise=kshell,srv__lookup
    kit-b kit allow=bundle:acme/kit/tool/ksh,srv advertise=ksh,srv__lookup
    full-c full allow=harness:tool/net__jsfetch,harness:tool/kshell,harness:tool/edit,\
        harness:tool/peek,harness:mcp/web__lookup,srv \
        advertise=net__jsfetch,kshell,edit,alpha__peek,web__lookup,srv__lookup
    full-x1 full alias=srv__lookup:harness:mcp/web__lookup
    full-x2 full alias=srv__lookup:harness:tool/read
    full-x3 full alias=jsfetch:harness:mcp/web__lookup advertise=jsfetch
    full-x4 full alias=myedit:harness:tool/edit advertise=myedit
    kit-x1 kit allow=read alias=jsfetch:read advertise=jsfetch
    kit-x2 kit allow=read alias=web__lookup:read
    kit-x3 kit allow=read,srv alias=srv__lookup:read
    kit-x4 kit allow=srv alias=a_server_name_so_long_that_its_expanded_tool_names_overflow:srv
    full-x5 full allow=srv alias=a_server_name_so_long_that_its_expanded_tool_names_overflow:srv
    kit-x5 kit allow=read alias=ed:edit
    full-x6 full allow=read alias=ed:harness:tool/nope
    kit-x6 kit allow=read advertise=edit
    kit-x7 kit allow=edit advertise=read
    full-x7 full allow=read alias=my.read:read
    kit-x8 kit allow=read alias=todo:read
    full-x8 full alias=peek:harness:mcp/web__lookup";

/// Agents of both planes: one that refers to nothing and one per reference
/// in `allow` and in `deny`; the combined ones, among them children that
/// advertise what they select (`kit-h`, `kit-b`, `full-c`), names a spawner
/// may refuse, and one view per check of the compile that fails on its own:
/// one name with two sources (`full-x1`, `full-x2`, `kit-x3`: an MCP
/// expansion and a view alias of another server or a tool; `full-x8`: a
/// tool's alias given to an MCP tool), an MCP expansion name too long
/// (`kit-x4`, `full-x5`), a view alias of something not selected or
/// unknown (`kit-x5`, `full-x6`), an advertised name not in the view
/// (`kit-x6`; `kit-x7` has `read` only from a URI scheme), a name no
/// provider accepts or the kernel keeps (`full-x7`, `kit-x8`); the builtin
/// agent.
fn agents() -> Vec<(String, Agent)> {
    let mut out = Vec::new();
    for bundle in ["kit", "full"] {
        let open = Agent {
            bundle,
            ..Agent::default()
        };
        out.push((format!("{bundle}-open"), open.clone()));
        for (i, r) in REFS.split_whitespace().enumerate() {
            let (mut allow, mut deny) = (open.clone(), open.clone());
            (allow.allow, deny.deny) = (vec![r], vec![r]);
            out.extend([
                (format!("{bundle}-a{i}"), allow),
                (format!("{bundle}-d{i}"), deny),
            ]);
        }
    }
    for line in COMBINED.lines().filter(|l| !l.trim().is_empty()) {
        let mut words = line.split_whitespace();
        let (id, bundle) = (words.next().unwrap(), words.next().unwrap());
        let mut a = Agent {
            bundle,
            ..Agent::default()
        };
        for word in words {
            let (key, list) = word.split_once('=').unwrap();
            let items = list.split(',');
            match key {
                "allow" => a.allow.extend(items),
                "alias" => a.aliases.extend(items.map(|i| i.split_once(':').unwrap())),
                _ => a.advertise.extend(items),
            }
        }
        out.push((id.to_owned(), a));
    }
    let bare = Agent {
        bundle: "bare",
        ..Agent::default()
    };
    out.push((hya_backend::engine::BARE_AGENT_ID.to_owned(), bare));
    out
}

/// Serves the scheme `doc://`, which gives a view without file read a
/// `read` for URIs only.
struct DocUris;

impl hya_backend::tool::handle::DynamicUriHandler for DocUris {
    fn scheme(&self) -> &str {
        "doc"
    }
    fn read<'a>(
        &'a self,
        _: hya_backend::tool::handle::DynamicUriCtx<'a>,
        uri: &'a str,
    ) -> BoxFuture<
        'a,
        Result<
            hya_backend::tool::handle::DynamicUriContent,
            hya_backend::tool::handle::HandleError,
        >,
    > {
        Box::pin(async move { Err(hya_backend::tool::handle::HandleError::NotFound(uri.into())) })
    }
}

/// What a session is offered follows the model: on its own, as a child of
/// every spawner that names it in `can_spawn` or does not, and as a
/// grandchild, without and with a registered URI scheme. A spawner refuses
/// a child what it runs, not the id either names it by, and a refusal never
/// makes a child's compile fail or hides why its own view does not compile.
pub(super) fn inherited_refusals_follow_the_executable() {
    let (mut rows, mut bad) = (0, Vec::new());
    for uri in [false, true] {
        product(uri, &mut rows, &mut bad);
    }
    assert!(
        bad.is_empty(),
        "{} of {rows} rows differ from the model, first:\n{}",
        bad.len(),
        bad[..bad.len().min(40)].join("\n")
    );
}

fn product(uri: bool, rows: &mut usize, bad: &mut Vec<String>) {
    let dir = TestDir::new("tool-view-model");
    dir.write_skill("proj");
    let agents = agents();
    let children: Vec<String> = agents.iter().map(|(id, _)| id.clone()).collect();
    // Every agent that compiles is also a spawner, once with `can_spawn:
    // ["*"]` and once, as `<id>-n`, naming every child.
    let spawners: Vec<&(String, Agent)> = agents
        .iter()
        .filter(|(_, a)| a.bundle != "bare" && model::own(a, uri).is_ok())
        .collect();
    let prepared = |id: &str, a: &Agent, spawns: &[String]| {
        let mut p = prep_agent(id);
        p.prompt = Some(id.into());
        p.resource_view.allow = a.allow.iter().map(|r| (*r).into()).collect();
        p.resource_view.deny = a.deny.iter().map(|r| (*r).into()).collect();
        p.resource_view.aliases = a
            .aliases
            .iter()
            .map(|(n, t)| ((*n).into(), (*t).into()))
            .collect();
        p.advertise = a.advertise.iter().map(|n| (*n).into()).collect();
        p.can_spawn = spawns.iter().map(|c| AgentName::new(c.as_str())).collect();
        p
    };
    let mut lists: BTreeMap<&str, Vec<PreparedAgent>> = BTreeMap::new();
    for (id, a) in agents.iter().filter(|(_, a)| a.bundle != "bare") {
        let list = lists.entry(a.bundle).or_default();
        list.push(prepared(id, a, &["*".into()]));
        if spawners.iter().any(|(s, _)| s == id) {
            list.push(prepared(&format!("{id}-n"), a, &children));
        }
    }
    let resource = |b: &str, kind: &str, local: &str| PreparedResource {
        local_id: local.into(),
        stable_id: format!("bundle:acme/{b}/{kind}/{local}"),
        source_path: format!("resources/{kind}/{local}.json"),
        digest: "test-only".into(),
        content: String::new(),
        binary_base64: None,
        aliases: Vec::new(),
        overrides: None,
    };
    let mut bundle = |b: &str| {
        let mut list = lists.remove(b).unwrap();
        let mut bundle = make_bundle(&format!("acme/{b}"), list.remove(0), vec![]);
        bundle.agents.extend(list);
        bundle.mcp = vec![resource(b, "mcp", "srv")];
        bundle
    };
    let mut kit = bundle("kit");
    kit.tools = vec![resource("kit", "tool", "ksh")];
    let mut full = bundle("full");
    full.tool_plane = hya_backend::bundle::BundleToolPlane::Full;
    let (local, official) = (
        hya_backend::bundle::TrustTier::Local,
        hya_backend::bundle::TrustTier::Official,
    );
    let catalogs = [(kit, local), (full, official)].map(|(b, tier)| {
        PreparedCatalog::from_verified_manifest_bundle(b, "test-only".into(), tier).unwrap()
    });
    let bundles = BundleCatalog::from_verified_catalogs(&[&catalogs[0], &catalogs[1]]).unwrap();
    let catalog = Arc::new(AgentCatalog::new(Arc::new(bundles)).unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let tool = |name: &'static str| Arc::new(CountingTool(name, calls.clone()));
    let builtins = ToolRegistry::default();
    for name in ["read", "edit", "skill", "coord", "guard"] {
        builtins.register(tool(name)).unwrap();
    }
    let flags = |inject, undeniable| ToolViewFlags { inject, undeniable };
    builtins.set_view_flags("coord", flags(Some(ToolViewInject::Always), false));
    builtins.set_view_flags("guard", flags(None, true));
    let runtime = local_runtime(builtins, catalog);
    // `acme/kit` ships its native `kshell` as the local tool `ksh`.
    let native = ToolRegistry::default();
    native
        .register_resolved(
            ResolvedTool::new(tool("kshell"), ToolPermission::Tool),
            &["ksh".into()],
            None,
        )
        .unwrap();
    let export = |local: &str, name: &'static str, aliases: &[&str], permission| {
        let aliases = aliases.iter().map(|a| (*a).into()).collect();
        RuntimeSourceExport::tool(local, name, aliases, tool(name), permission)
    };
    let source = |id: RuntimeSourceId, owner: Arc<dyn RuntimeSourceOwner>, exports| {
        RuntimeSource::new(id, [7; 32], owner, exports)
    };
    let mcp = ToolPermission::Mcp;
    let mut sources = vec![
        source(
            RuntimeSourceId::bundle("acme/kit"),
            Arc::new(Native(native.snapshot())),
            vec![export("mcp/srv/lookup", "kit__mcp__srv__lookup", &[], mcp)],
        ),
        source(
            RuntimeSourceId::bundle("acme/full"),
            Arc::new(()),
            vec![export("mcp/srv/lookup", "full__mcp__srv__lookup", &[], mcp)],
        ),
        source(
            RuntimeSourceId::plugin("alpha"),
            Arc::new(()),
            vec![
                export("edit", "alpha__edit", &["edit"], ToolPermission::Tool),
                export("peek", "alpha__peek", &["peek"], ToolPermission::Tool),
            ],
        ),
        source(
            RuntimeSourceId::plugin("net"),
            Arc::new(()),
            vec![export("jsfetch", "net__jsfetch", &[], ToolPermission::Tool)],
        ),
        source(
            RuntimeSourceId::plugin("web"),
            Arc::new(()),
            vec![export("lookup", "web__lookup", &[], mcp)],
        ),
    ];
    if uri {
        let docs = source(RuntimeSourceId::plugin("docs"), Arc::new(()), vec![]);
        let handler: Arc<dyn hya_backend::tool::handle::DynamicUriHandler> = Arc::new(DocUris);
        let handlers = vec![("doc resources".into(), handler)];
        sources.push(docs.with_native_integrations(vec![], vec![], vec![], handlers));
    }
    runtime.refresh(|c| c.upsert_sources(sources)).unwrap();
    runtime.set_known_bundle_tools(BTreeSet::from(["jsfetch".into()]));
    let binding = runtime.bind_turn(dir.path()).unwrap();

    let compile = |id: &str, denied: BTreeSet<String>| -> Result<model::Offer, String> {
        let policy = binding
            .agent_resource_policy(id)
            .map_err(|e| e.to_string())?
            .with_inherited_denials(denied);
        let view = binding
            .compile_agent_resources(&policy)
            .map_err(|e| e.to_string())?;
        let names = view
            .tool_schemas()
            .into_iter()
            .map(|s| {
                let runs = match s.description.strip_prefix("Read a URI resource") {
                    Some(_) => "uri-read",
                    None => s.description.trim_end_matches(" tool"),
                };
                (s.name.as_str().to_owned(), runs.to_owned())
            })
            .collect();
        let skills = view
            .skills()
            .iter()
            .map(|s| s.name.clone())
            .filter(|n| !n.contains(':'))
            .collect();
        Ok((names, skills))
    };
    let withheld = |s: &str, c: &str| {
        let policy = binding
            .agent_resource_policy(s)
            .map_err(|e| e.to_string())?;
        binding
            .withheld_tools(&policy, c)
            .map_err(|e| e.to_string())
    };
    let twin = |id: &str, named: bool| {
        if named {
            format!("{id}-n")
        } else {
            id.to_owned()
        }
    };
    let mut check =
        |row: String, want: Result<model::Offer, ()>, got: Result<model::Offer, String>| {
            *rows += 1;
            if got.clone().map_err(|_| ()) != want {
                let row = if uri { format!("uri {row}") } else { row };
                bad.push(format!("{row}\n  model: {want:?}\n  code:  {got:?}"));
            }
        };
    for (id, a) in &agents {
        check(id.clone(), model::own(a, uri), compile(id, BTreeSet::new()));
    }
    for (s, sa) in &spawners {
        for named in [false, true] {
            let (sid, refused) = (twin(s, named), model::passes(sa, named));
            for (c, ca) in &agents {
                let got = withheld(&sid, c).and_then(|d| compile(c, d));
                check(
                    format!("{sid} -> {c}"),
                    model::child(ca, &refused, uri),
                    got,
                );
            }
        }
    }
    // Each session above passes on what it refuses its own child, as the
    // engine collects them for a grandchild.
    let parents = ["kit-h", "kit-b", "full-c", "full-open"];
    let grandchildren = [
        "kit-h", "kit-b", "full-c", "full-x3", "full-x4", "kit-x1", "kit-x2", "kit-x4", "full-x5",
        "kit-x7",
    ];
    let find = |id: &str| &agents.iter().find(|(a, _)| a == id).unwrap().1;
    for (g, ga) in &spawners {
        for (gn, pn) in [(false, false), (false, true), (true, false), (true, true)] {
            for p in parents {
                let refused = model::passes(ga, gn).join(model::passes(find(p), pn));
                let (gid, pid) = (twin(g, gn), twin(p, pn));
                for c in grandchildren {
                    let got = withheld(&gid, p).and_then(|mut d| {
                        d.extend(withheld(&pid, c)?);
                        compile(c, d)
                    });
                    check(
                        format!("{gid} -> {pid} -> {c}"),
                        model::child(find(c), &refused, uri),
                        got,
                    );
                }
            }
        }
    }
}
