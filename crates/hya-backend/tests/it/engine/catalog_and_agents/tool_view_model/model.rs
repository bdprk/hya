//! The rules of agent tool views (docs/developers/bundles.md, "Agent tool
//! views") as a decision procedure over plain data: which names an agent is
//! offered, what each runs, whether its view compiles, and what a spawner
//! refuses the sessions below it.

use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Tool,
    Mcp,
    Skill,
}

/// One way a plane offers something to run.
#[derive(Clone, Copy)]
pub struct Cand {
    pub id: &'static str,
    pub kind: Kind,
    /// The name a bare reference and the model use.
    pub short: &'static str,
    pub aliases: &'static [&'static str],
    /// What runs.
    pub runs: &'static str,
    /// The local id of the export it runs.
    pub declared: Option<&'static str>,
    /// A bundle's MCP server: the tool it offers as `<name>__<tool>`.
    pub expands: Option<&'static str>,
    pub inject: bool,
    pub undeniable: bool,
    pub local: bool,
}

fn tool(id: &'static str, short: &'static str, runs: &'static str) -> Cand {
    Cand {
        id,
        kind: Kind::Tool,
        short,
        aliases: &[],
        runs,
        declared: None,
        expands: None,
        inject: false,
        undeniable: false,
        local: false,
    }
}

/// A plugin export `<ns>__<local>`, which declares `<local>`.
fn export(id: &'static str, short: &'static str, declared: &'static str) -> Cand {
    let mut c = tool(id, short, id.strip_prefix("harness:tool/").unwrap());
    c.declared = Some(declared);
    c
}

/// A bundle's MCP server `srv`, offering `lookup`.
fn server(id: &'static str, runs: &'static str) -> Cand {
    let mut c = tool(id, "srv", runs);
    (c.kind, c.expands, c.local) = (Kind::Mcp, Some("lookup"), true);
    c
}

/// Tool names a known bundle declares.
const KNOWN: [&str; 2] = ["jsfetch", "ksh"];

/// What an agent of `bundle` can be offered: `kit` is on the internal
/// plane, `full` and the builtin agent `bare` on the full plane. There
/// the export `alpha__edit` takes over the builtin `edit`'s name.
pub fn plane(bundle: &str) -> Vec<Cand> {
    let mut coord = tool("harness:tool/coord", "coord", "coord");
    coord.inject = true;
    let mut guard = tool("harness:tool/guard", "guard", "guard");
    guard.undeniable = true;
    let mut ksh = tool("bundle:acme/kit/tool/ksh", "ksh", "kshell");
    ksh.local = true;
    let mut peek = export("harness:tool/alpha__peek", "alpha__peek", "peek");
    peek.aliases = &["peek"];
    let mut web = tool("harness:mcp/web__lookup", "web__lookup", "web__lookup");
    web.kind = Kind::Mcp;
    let mut proj = tool("harness:skill/proj", "proj", "proj");
    proj.kind = Kind::Skill;
    let mut p = vec![
        tool("harness:tool/read", "read", "read"),
        tool("harness:tool/skill", "skill", "skill"),
        coord,
        guard,
        // The native tool `acme/kit` also offers its agents as `ksh`.
        tool("harness:tool/kshell", "kshell", "kshell"),
    ];
    if bundle == "kit" {
        let srv = server("bundle:acme/kit/mcp/srv", "kit__mcp__srv__lookup");
        p.extend([ksh, tool("harness:tool/edit", "edit", "edit"), srv]);
        return p;
    }
    let jsfetch = export("harness:tool/net__jsfetch", "net__jsfetch", "jsfetch");
    let edit = export("harness:tool/alpha__edit", "edit", "edit");
    p.extend([edit, peek, jsfetch, web, proj]);
    if bundle == "full" {
        p.push(server("bundle:acme/full/mcp/srv", "full__mcp__srv__lookup"));
    }
    p
}

#[derive(Clone, Default)]
pub struct Agent {
    pub bundle: &'static str,
    pub allow: Vec<&'static str>,
    pub deny: Vec<&'static str>,
    pub aliases: Vec<(&'static str, &'static str)>,
    pub advertise: Vec<&'static str>,
}

/// Each offered name with what it runs, and the skills.
pub type Offer = (BTreeMap<String, String>, BTreeSet<String>);

/// What `r` means in the agent's plane; `None` when nothing answers to it.
fn resolve(a: &Agent, p: &[Cand], r: &str) -> Result<Option<usize>, ()> {
    let first = |f: &dyn Fn(&Cand) -> bool| p.iter().position(f);
    if let Some((kind, n)) = r.strip_prefix("harness:").and_then(|s| s.split_once('/')) {
        if a.bundle == "kit" && kind != "tool" {
            return Err(());
        }
        // `harness:tool/<n>` means the tool that answers to `n` here,
        // such as an export that takes over a builtin's name.
        let answers = |c: &Cand| {
            kind == "tool"
                && c.id.starts_with("harness:tool/")
                && (c.short == n || c.aliases.contains(&n))
        };
        return Ok(first(&|c| c.id == r).or_else(|| first(&answers)));
    }
    if r.starts_with("bundle:") {
        return Ok(first(&|c| c.id == r));
    }
    // A bare name is a short name, never an alias.
    match p.iter().filter(|c| c.short == r).count() {
        0 | 1 => Ok(first(&|c| c.short == r)),
        _ => Err(()),
    }
}

fn select(a: &Agent, p: &[Cand]) -> Result<BTreeSet<usize>, ()> {
    let all = 0..p.len();
    let mut sel = BTreeSet::new();
    if a.allow.is_empty() {
        sel.extend(all.clone());
    }
    let mut wild = BTreeSet::new();
    for &r in &a.allow {
        if r == "harness:skill/*" {
            wild.extend(all.clone().filter(|&i| p[i].kind == Kind::Skill));
            continue;
        }
        match resolve(a, p, r)? {
            Some(i) => {
                sel.insert(i);
            }
            // Not installed here: nothing to allow.
            None if r.starts_with("harness:tool/") => {}
            None => return Err(()),
        }
    }
    wild.retain(|i| !sel.contains(i));
    sel.extend(&wild);
    // Coordination tools join unless something else answers to the name.
    for i in all.filter(|&i| p[i].inject) {
        let n = p[i].short;
        let claimed = sel
            .iter()
            .any(|&j| p[j].short == n || p[j].aliases.contains(&n))
            || a.aliases.iter().any(|(alias, _)| *alias == n);
        if !claimed {
            sel.insert(i);
        }
    }
    for &r in &a.deny {
        match resolve(a, p, r)? {
            Some(i) if p[i].undeniable => return Err(()),
            Some(i) => {
                sel.remove(&i);
            }
            // Named exception (settled): skipped even when the tool is
            // installed here as `<ns>__<n>`, which the agent then keeps.
            None if r
                .strip_prefix("harness:tool/")
                .is_some_and(|n| KNOWN.contains(&n)) => {}
            None => return Err(()),
        }
    }
    if !sel.iter().any(|&i| p[i].id == "harness:tool/skill") {
        // Without the skill tool the wildcard selects only own skills.
        sel.retain(|i| !wild.contains(i) || p[*i].local);
        // Named exception: other harness skills are an error, also those
        // a view without `allow` gets when it denies the skill tool.
        if sel.iter().any(|&i| p[i].kind == Kind::Skill && !p[i].local) {
            return Err(());
        }
    }
    Ok(sel)
}

/// The view aliases of `a`, by the candidate each names.
fn view_aliases(
    a: &Agent,
    p: &[Cand],
    sel: &BTreeSet<usize>,
) -> Result<BTreeMap<usize, Vec<&'static str>>, ()> {
    let mut out: BTreeMap<usize, Vec<_>> = BTreeMap::new();
    for &(name, target) in &a.aliases {
        let i = resolve(a, p, target)?
            .filter(|i| sel.contains(i))
            .ok_or(())?;
        if p.iter()
            .any(|c| c.id == name || c.short == name || c.aliases.contains(&name))
        {
            return Err(());
        }
        out.entry(i).or_default().push(name);
    }
    Ok(out)
}

/// A name a model provider accepts and the kernel does not keep for its
/// own tools.
fn model_name(n: &str) -> bool {
    n.len() <= 64
        && n.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        && !["rewrite", "todo"].contains(&n)
}

/// The names `sel` is offered under. With `uri`, a registered URI scheme,
/// a view that reads no files gets a `read` serving only URI schemes.
fn offer(
    p: &[Cand],
    sel: &BTreeSet<usize>,
    aliases: &BTreeMap<usize, Vec<&'static str>>,
    uri: bool,
) -> Result<Offer, ()> {
    let (mut names, mut skills) = (BTreeMap::new(), BTreeSet::new());
    for &i in sel {
        let c = p[i];
        if c.kind == Kind::Skill {
            skills.insert(c.short.to_owned());
            continue;
        }
        for n in aliases.get(&i).cloned().unwrap_or_else(|| vec![c.short]) {
            let n = c
                .expands
                .map_or_else(|| n.to_owned(), |t| format!("{n}__{t}"));
            // One name means one thing.
            if !model_name(&n) || names.insert(n, c.runs.to_owned()).is_some() {
                return Err(());
            }
        }
    }
    if uri
        && p.iter().any(|c| c.id == "harness:tool/read")
        && !names.contains_key("read")
        && !names.values().any(|r| r == "read")
    {
        names.insert("read".into(), "uri-read".into());
    }
    Ok((names, skills))
}

/// What an agent is offered on its own; `uri` as for [`offer`].
pub fn own(a: &Agent, uri: bool) -> Result<Offer, ()> {
    let p = plane(a.bundle);
    let sel = select(a, &p)?;
    let offered = offer(&p, &sel, &view_aliases(a, &p, &sel)?, uri)?;
    if a.advertise.iter().any(|n| !offered.0.contains_key(*n)) {
        return Err(());
    }
    Ok(offered)
}

/// What a session refuses the sessions below it: what runs (an MCP
/// server by its id), and tool names.
#[derive(Clone, Default)]
pub struct Refused {
    runs: BTreeSet<&'static str>,
    names: BTreeSet<&'static str>,
}

impl Refused {
    pub fn join(mut self, o: Refused) -> Refused {
        self.runs.extend(o.runs);
        self.names.extend(o.names);
        self
    }
}

/// What a refusal names: what a tool runs, an MCP server's id.
fn key(c: &Cand) -> &'static str {
    if c.kind == Kind::Mcp { c.id } else { c.runs }
}

/// The names a candidate goes by in its plane.
fn names_of(c: &Cand) -> impl Iterator<Item = &'static str> {
    std::iter::once(c.short)
        .chain(c.aliases.iter().copied())
        .chain(c.declared)
}

/// What spawner `s` refuses a child it names in `can_spawn` or does not.
pub fn passes(s: &Agent, named: bool) -> Refused {
    let p = plane(s.bundle);
    let sel = select(s, &p).unwrap_or_else(|()| panic!("a spawner compiles"));
    let mut out = Refused::default();
    for &r in &s.deny {
        match resolve(s, &p, r).unwrap() {
            Some(i) => match p[i].kind {
                Kind::Skill => {}
                Kind::Mcp => {
                    out.runs.insert(key(&p[i]));
                }
                Kind::Tool => {
                    out.runs.insert(key(&p[i]));
                    out.names.extend(names_of(&p[i]));
                }
            },
            // A known bundle's tool, missing here: whatever the name
            // means below.
            None => {
                out.names.insert(r.strip_prefix("harness:tool/").unwrap());
            }
        }
    }
    if !named {
        // Whatever else it could have taken and did not, unless it holds
        // the same thing under another id. Coordination tools and skills
        // do not count.
        let held: BTreeSet<_> = sel.iter().map(|&i| key(&p[i])).collect();
        out.runs.extend(
            p.iter()
                .enumerate()
                .filter(|(i, c)| {
                    !sel.contains(i) && !c.inject && c.kind != Kind::Skill && !held.contains(key(c))
                })
                .map(|(_, c)| key(c)),
        );
    }
    out
}

/// What child `c` is offered under `refused`: its own view less every
/// refused thing it runs or knows by a refused name. Never an error its
/// own view does not have, and always one it has.
pub fn child(c: &Agent, refused: &Refused, uri: bool) -> Result<Offer, ()> {
    own(c, uri)?;
    let p = plane(c.bundle);
    let mut sel = select(c, &p)?;
    let aliases = view_aliases(c, &p, &sel)?;
    let gone: BTreeSet<usize> = sel
        .iter()
        .copied()
        .filter(|&i| {
            let x = &p[i];
            let mut known = names_of(x).chain(aliases.get(&i).into_iter().flatten().copied());
            match x.kind {
                Kind::Skill => false,
                // Carve-out (MCP handling unchanged): by id only.
                Kind::Mcp => refused.runs.contains(key(x)),
                Kind::Tool => {
                    !x.undeniable
                        && (refused.runs.contains(key(x))
                            || known.any(|n| refused.names.contains(n)))
                }
            }
        })
        .collect();
    sel.retain(|i| !gone.contains(i));
    if gone.iter().any(|&i| p[i].id == "harness:tool/skill") {
        sel.retain(|&i| p[i].kind != Kind::Skill || p[i].local);
    }
    // What depends on the whole view, such as the URI-only `read`, follows
    // from what is left.
    offer(&p, &sel, &aliases, uri)
}
