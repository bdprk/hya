//! `gen-api` and `gen-relay` — regenerate the hya v2 and relay protobuf contracts.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use serde_json::{Map, Value, json};

const HTTP_METHODS: [&str; 5] = ["GET", "POST", "PUT", "PATCH", "DELETE"];
const DIRECT_RPCS: [&str; 7] = [
    "StreamSessionEvents",
    "StreamGlobalEvents",
    "OpenMcpSession",
    "StreamPty",
    "InvokeSessionBundleApi",
    "InvokeGlobalBundleApi",
    "WaitTurn",
];

#[cfg(test)]
pub(crate) fn workspace_root() -> Result<PathBuf> {
    Ok(crate::root())
}

fn proto_files(proto_sub: &Path) -> Result<Vec<PathBuf>> {
    let protos = crate::files_with_ext(proto_sub, "proto")?;
    ensure!(
        !protos.is_empty(),
        "no .proto files under {}",
        proto_sub.display()
    );
    Ok(protos)
}

fn sync_rs_dir(staged: &Path, gen_dir: &Path) -> Result<usize> {
    fs::create_dir_all(gen_dir)?;
    let staged_files = crate::files_with_ext(staged, "rs")?;
    let keep: std::collections::BTreeSet<_> = staged_files
        .iter()
        .filter_map(|p| p.file_name().map(std::ffi::OsStr::to_os_string))
        .collect();
    for existing in crate::files_with_ext(gen_dir, "rs")? {
        if existing.file_name().is_none_or(|name| !keep.contains(name)) {
            fs::remove_file(existing)?;
        }
    }
    for src in &staged_files {
        let name = src.file_name().context("staged file name")?;
        crate::write_file(&gen_dir.join(name), fs::read(src)?)?;
    }
    Ok(staged_files.len())
}

pub fn run(_args: Vec<String>) -> Result<()> {
    let root = crate::root();
    let (proto_dir, gen_dir) = (root.join("proto"), root.join("crates/hya-api/src/gen"));
    let protos = proto_files(&proto_dir.join("hya/v2"))?;
    let desc_path = root.join("target/xtask/hya-v2-descriptor.bin");
    fs::create_dir_all(desc_path.parent().context("desc dir")?)?;
    let desc = crate::protoc_fds(&proto_dir, &protos, &desc_path, false)?;
    let fds = prost_types::FileDescriptorSet::decode(desc.as_slice())?;
    let plan = crate::protojson_gen::plan(&fds, "hya.v2", "crate::v2", true, false)?;
    let stage = tempfile::tempdir()?;
    let mut b = tonic_build::configure()
        .build_client(true)
        .client_mod_attribute(".", "#[cfg(feature = \"client\")]")
        .build_server(false)
        .compile_well_known_types(true)
        .extern_path(".google.protobuf", "crate::protobuf")
        .out_dir(stage.path());
    for (p, a) in &plan.type_attrs {
        b = b.type_attribute(p, a);
    }
    for (p, a) in &plan.field_attrs {
        b = b.field_attribute(p, a);
    }
    b.compile_fds(fds)?;
    for (pkg, src) in &plan.serde_files {
        fs::write(stage.path().join(format!("{pkg}.serde.rs")), src)?;
    }
    let emitted = sync_rs_dir(stage.path(), &gen_dir)?;

    let c = parse_contract(&protos)?;
    write_grpc_routes(
        &root.join("crates/hya-backend/src/server/v2/grpc_generated.rs"),
        &c,
    )?;
    let docs = root.join("docs/protocol");
    write_api_reference(&docs.join("api-reference.md"), &c)?;
    let tui_ops = root.join("packages/hya-tui/src/operations.json");
    write_openapi_and_tui_ops(&docs.join("openapi.json"), &tui_ops, &c)?;
    let rpcs: usize = c.services.iter().map(|s| s.rpcs.len()).sum();
    println!(
        "gen-api: emitted {emitted} gen files\ngen-api: {} services, {rpcs} rpcs, {} messages",
        c.services.len(),
        c.messages.len()
    );
    Ok(())
}

pub fn run_relay(_args: Vec<String>) -> Result<()> {
    let root = crate::root();
    let (proto_dir, gen_dir) = (
        root.join("proto"),
        root.join("crates/hya-relay-net/src/relay_net/gen"),
    );
    let protos = proto_files(&proto_dir.join("hya/relay/v1"))?;
    let scratch = tempfile::tempdir()?;
    let stage = scratch.path().join("gen");
    fs::create_dir_all(&stage)?;
    let desc = crate::protoc_fds(&proto_dir, &protos, &scratch.path().join("desc.bin"), false)?;
    let fds =
        prost_types::FileDescriptorSet::decode(desc.as_slice()).context("decode descriptor set")?;
    tonic_build::configure()
        .build_client(true)
        .build_server(true)
        .out_dir(&stage)
        .compile_fds(fds)?;
    sync_rs_dir(&stage, &gen_dir)?;
    println!("gen-relay: regenerated {}", gen_dir.display());
    Ok(())
}

#[derive(Default)]
struct Contract {
    services: Vec<Svc>,
    messages: Vec<Named<Fld>>,
    enums: Vec<Named<(String, String, Vec<String>)>>,
}
struct Svc {
    name: String,
    doc: Vec<String>,
    rpcs: Vec<Rpc>,
}
struct Named<T> {
    name: String,
    doc: Vec<String>,
    items: Vec<T>,
}
struct Rpc {
    name: String,
    doc: Vec<String>,
    method: String,
    path: String,
    input: String,
    output: String,
    streaming: bool,
}
struct Fld {
    name: String,
    number: String,
    kind: String,
    label: String,
    oneof: Option<String>,
    doc: Vec<String>,
}

fn expand(m: &str) -> Vec<&str> {
    if m == "ANY" {
        HTTP_METHODS.to_vec()
    } else {
        vec![m]
    }
}

fn block_name(line: &str, kw: &str) -> Option<String> {
    line.strip_prefix(kw)?
        .strip_suffix('{')
        .map(|s| s.trim().to_owned())
}

fn parse_contract(protos: &[PathBuf]) -> Result<Contract> {
    enum Scope {
        Msg(usize),
        Enum(usize),
        Oneof(String),
    }
    let (mut c, mut seen) = (
        Contract::default(),
        BTreeMap::<(String, String), String>::new(),
    );
    for proto in protos {
        let (mut doc, mut http, mut depth, mut stack) = (Vec::new(), None, 0usize, Vec::new());
        for line in fs::read_to_string(proto)?.lines().map(str::trim) {
            if let Some(body) = line
                .strip_prefix("//")
                .map(|s| s.trim_start_matches('/').trim())
            {
                if let Some(m) = body.strip_prefix("hya.http:").map(str::trim) {
                    let (meth, path) = m
                        .split_once(' ')
                        .with_context(|| format!("malformed hya.http: {m}"))?;
                    ensure!(
                        meth == "ANY" || HTTP_METHODS.contains(&meth),
                        "unsupported hya.http method `{meth}`"
                    );
                    http = Some((meth.to_owned(), path.to_owned()));
                } else {
                    doc.push(body.to_owned());
                }
            } else if line.starts_with("syntax")
                || line.starts_with("package")
                || line.starts_with("import")
            {
                doc.clear();
                http = None;
            } else if let Some(name) = block_name(line, "service ") {
                c.services.push(Svc {
                    name,
                    doc: std::mem::take(&mut doc),
                    rpcs: Vec::new(),
                });
                depth += 1;
            } else if let Some(rest) = line.trim_end_matches(';').trim().strip_prefix("rpc ") {
                let (head, rest) = rest.split_once('(').context("rpc (")?;
                let (input, tail) = rest.split_once(')').context("rpc )")?;
                let ret = tail.split_once("returns").context("returns")?.1.trim();
                let out = ret.trim_start_matches('(').trim_end_matches(')').trim();
                let (streaming, output) = out
                    .strip_prefix("stream ")
                    .map_or((false, out), |s| (true, s.trim()));
                let svc = c.services.last_mut().context("rpc outside service")?;
                let name = head.trim().to_owned();
                let (method, path) = http
                    .take()
                    .with_context(|| format!("rpc {}.{name} missing hya.http", svc.name))?;
                for bound in expand(&method) {
                    if let Some(prev) =
                        seen.insert((bound.into(), path.clone()), format!("{}.{name}", svc.name))
                    {
                        bail!(
                            "duplicate HTTP mapping {bound} {path}: {prev} and {}.{name}",
                            svc.name
                        );
                    }
                }
                svc.rpcs.push(Rpc {
                    name,
                    doc: std::mem::take(&mut doc),
                    method,
                    path,
                    input: input.trim().into(),
                    output: output.into(),
                    streaming,
                });
            } else if let Some(name) = block_name(line.trim_end_matches('}'), "message ") {
                c.messages.push(Named {
                    name,
                    doc: std::mem::take(&mut doc),
                    items: Vec::new(),
                });
                if !line.ends_with('}') {
                    stack.push((depth, Scope::Msg(c.messages.len() - 1)));
                    depth += 1;
                }
            } else if let Some(name) = block_name(line, "enum ") {
                c.enums.push(Named {
                    name,
                    doc: std::mem::take(&mut doc),
                    items: Vec::new(),
                });
                stack.push((depth, Scope::Enum(c.enums.len() - 1)));
                depth += 1;
            } else if let Some(name) = block_name(line, "oneof ") {
                stack.push((depth, Scope::Oneof(name)));
                depth += 1;
            } else if line == "}" || line == "};" {
                depth = depth.saturating_sub(1);
                while stack.last().is_some_and(|(d, _)| *d == depth) {
                    stack.pop();
                }
                doc.clear();
            } else if let Some((left, num)) = line.trim_end_matches(';').trim().rsplit_once('=')
                && let num = num.trim()
                && !num.is_empty()
                && num.chars().all(|ch| ch.is_ascii_digit())
            {
                let oneof = stack.iter().rev().find_map(|(_, s)| match s {
                    Scope::Oneof(n) => Some(n.clone()),
                    _ => None,
                });
                let owner = stack.iter().rev().find_map(|(_, s)| match s {
                    Scope::Msg(i) => Some(Ok(*i)),
                    Scope::Enum(i) => Some(Err(*i)),
                    Scope::Oneof(_) => None,
                });
                match owner {
                    Some(Ok(i)) => {
                        let lt = left.trim();
                        let (label, body) = ["optional ", "repeated "]
                            .into_iter()
                            .find_map(|p| lt.strip_prefix(p).map(|r| (p.trim(), r.trim())))
                            .unwrap_or(("", lt));
                        if let Some((kind, name)) = body.rsplit_once(' ')
                            && let name = name.trim()
                            && name.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_')
                        {
                            c.messages[i].items.push(Fld {
                                name: name.into(),
                                number: num.into(),
                                kind: kind.trim().into(),
                                label: label.into(),
                                oneof,
                                doc: std::mem::take(&mut doc),
                            });
                        }
                    }
                    Some(Err(i))
                        if left.trim().starts_with(|ch: char| ch.is_ascii_alphabetic()) =>
                    {
                        c.enums[i].items.push((
                            left.trim().into(),
                            num.into(),
                            std::mem::take(&mut doc),
                        ));
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(c)
}

fn push_doc(out: &mut String, doc: &[String]) {
    for l in doc {
        let _ = writeln!(out, "{l}");
    }
}

fn write_api_reference(path: &Path, c: &Contract) -> Result<()> {
    let mut out = String::from(
        "# hya API v2 Reference\n\n\
         Generated from `proto/hya/v2` by `cargo run -p xtask -- gen-api`; do not edit by hand.\n\
         The same contract is served over HTTP/JSON+SSE and gRPC. Every rpc lists its\n\
         HTTP binding (`method path`) and its fully-qualified gRPC method\n\
         (`hya.v2.<Service>.<Rpc>`).\n\n\
         Conventions: pagination uses opaque cursors; errors use the stable code\n\
         table (`hya_api::error`); timestamps are RFC 3339 strings in JSON. An `ANY`\n\
         binding accepts GET, POST, PUT, PATCH, and DELETE on one path (the request\n\
         message names the method), and its trailing `{path}` spans every remaining\n\
         path segment.\n\n## Contents\n\n",
    );
    for s in &c.services {
        writeln!(
            out,
            "- [{} service](#service-{})",
            s.name,
            s.name.to_lowercase()
        )?;
    }
    out.push_str("- [Messages](#messages)\n- [Enums](#enums)\n\n---\n\n");
    for s in &c.services {
        writeln!(out, "## Service `{}`\n", s.name)?;
        push_doc(&mut out, &s.doc);
        out.push_str("\n| RPC | HTTP | gRPC | Request | Response |\n|---|---|---|---|---|\n");
        for r in &s.rpcs {
            let st = if r.streaming { " (stream)" } else { "" };
            let (inp, outp) = (
                r.input.trim_start_matches("hya.v2."),
                r.output.trim_start_matches("hya.v2."),
            );
            writeln!(
                out,
                "| `{}` | `{} {}{st}` | `hya.v2.{}.{}` | `{inp}` | `{outp}` |",
                r.name, r.method, r.path, s.name, r.name
            )?;
        }
        out.push('\n');
        for r in s.rpcs.iter().filter(|r| !r.doc.is_empty()) {
            writeln!(out, "### `{}.{}`\n", s.name, r.name)?;
            push_doc(&mut out, &r.doc);
            out.push('\n');
        }
    }
    out.push_str("## Messages\n\n");
    for m in &c.messages {
        writeln!(out, "### `{}`\n", m.name)?;
        push_doc(&mut out, &m.doc);
        out.push_str("\n| Field | Type | Description |\n|---|---|---|\n");
        for f in &m.items {
            let mut k = if f.label.is_empty() {
                f.kind.clone()
            } else {
                format!("{} {}", f.label, f.kind)
            };
            if let Some(o) = &f.oneof {
                k = format!("oneof `{o}`: {k}");
            }
            writeln!(
                out,
                "| `{}` ({}) | `{k}` | {} |",
                f.name,
                f.number,
                f.doc.join(" ")
            )?;
        }
        out.push('\n');
    }
    out.push_str("## Enums\n\n");
    for e in &c.enums {
        writeln!(out, "### `{}`\n", e.name)?;
        push_doc(&mut out, &e.doc);
        out.push_str("\n| Value | Number | Description |\n|---|---|---|\n");
        for (n, num, com) in &e.items {
            writeln!(out, "| `{n}` | {num} | {} |", com.join(" "))?;
        }
        out.push('\n');
    }
    crate::write_file(path, out)
}

fn write_openapi_and_tui_ops(openapi: &Path, tui_ops: &Path, c: &Contract) -> Result<()> {
    let (mut paths, mut ops) = (BTreeMap::<String, Map<String, Value>>::new(), Vec::new());
    for s in &c.services {
        for r in &s.rpcs {
            let any = r.method == "ANY";
            for m in expand(&r.method) {
                let (ml, mu) = (m.to_lowercase(), m.to_uppercase());
                let op_id = if any {
                    format!("{}.{}.{ml}", s.name, r.name)
                } else {
                    format!("{}.{}", s.name, r.name)
                };
                let mut op = json!({
                    "operationId": op_id,
                    "summary": r.doc.first().cloned().unwrap_or_default(),
                    "tags": [s.name],
                    "x-grpc-method": format!("hya.v2.{}.{}", s.name, r.name),
                    "x-server-streaming": r.streaming
                });
                if any && let Some(o) = op.as_object_mut() {
                    o.insert("x-hya-any-method".into(), Value::Bool(true));
                }
                paths.entry(r.path.clone()).or_default().insert(ml, op);
                let row = json!({"method": mu, "path": r.path, "operationId": op_id, "streaming": r.streaming});
                ops.push((r.path.clone(), mu, row));
            }
        }
    }
    let mut schemas = Map::new();
    for m in &c.messages {
        let props: Map<_, _> = m
            .items
            .iter()
            .map(|f| {
                (
                    heck::AsLowerCamelCase(&f.name).to_string(),
                    json_schema_type(f),
                )
            })
            .collect();
        schemas.insert(
            m.name.clone(),
            json!({"type": "object", "description": m.doc.join(" "), "properties": props}),
        );
    }
    for e in &c.enums {
        let vals: Vec<_> = e.items.iter().map(|(v, _, _)| v.clone()).collect();
        schemas.insert(
            e.name.clone(),
            json!({"type": "string", "description": e.doc.join(" "), "enum": vals}),
        );
    }
    let doc = json!({
        "openapi": "3.1.0",
        "info": {"title": "hya API v2", "summary": "Generated from proto/hya/v2 by cargo run -p xtask -- gen-api; do not edit by hand.", "version": "2.0.0"},
        "paths": Value::Object(paths.into_iter().map(|(k, v)| (k, Value::Object(v))).collect()),
        "components": {"schemas": Value::Object(schemas)},
    });
    crate::write_file(openapi, serde_json::to_string_pretty(&doc)?)?;
    ops.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    let body = ops
        .into_iter()
        .map(|(_, _, v)| Ok(format!("  {}", serde_json::to_string(&v)?)))
        .collect::<Result<Vec<_>>>()?
        .join(",\n");
    crate::write_file(tui_ops, format!("[\n{body}\n]\n"))
}

fn json_schema_type(f: &Fld) -> Value {
    let prim = |k: &str| match k {
        "bool" => Some(json!({"type": "boolean"})),
        "uint32" | "uint64" | "int32" | "int64" => {
            Some(json!({"type": "integer", "format": "int64"}))
        }
        _ => None,
    };
    let base = prim(&f.kind).unwrap_or_else(|| match f.kind.as_str() {
        "string" => json!({"type": "string"}),
        "bytes" => json!({"type": "string", "contentEncoding": "base64"}),
        "float" | "double" => json!({"type": "number"}),
        "google.protobuf.Timestamp" => json!({"type": "string", "format": "date-time"}),
        "google.protobuf.Struct" => json!({"type": "object"}),
        "google.protobuf.Value" => json!({}),
        other => other
            .strip_prefix("map<")
            .and_then(|s| s.strip_suffix('>'))
            .and_then(|s| s.split_once(','))
            .map_or_else(
                || json!({"$ref": format!("#/components/schemas/{other}")}),
                |(k, v)| json!({
                    "type": "object",
                    "additionalProperties": prim(v.trim()).unwrap_or_else(|| json!({"type": "string"})),
                    "x-map-key": if k.trim().is_empty() { "string" } else { k.trim() }
                }),
            ),
    });
    if f.label == "repeated" {
        json!({"type": "array", "items": base})
    } else {
        base
    }
}

fn write_grpc_routes(path: &Path, c: &Contract) -> Result<()> {
    let mut out = String::from(
        "// @generated by xtask gen-api; do not edit.\n\
         // gRPC path, HTTP method, HTTP path, request, and response of each\n\
         // unary rpc the gRPC binding answers through its HTTP route.\nroutes! {\n",
    );
    for s in &c.services {
        for r in s
            .rpcs
            .iter()
            .filter(|r| !DIRECT_RPCS.contains(&r.name.as_str()))
        {
            ensure!(
                !r.streaming && r.method != "ANY",
                "{} needs a direct gRPC implementation",
                r.name
            );
            let (mut http, mut rest) = (String::new(), r.path.as_str());
            while let Some(st) = rest.find('{') {
                let end = rest[st..].find('}').context("unclosed route parameter")? + st;
                write!(
                    http,
                    "{}{{{}}}",
                    &rest[..st],
                    heck::AsLowerCamelCase(&rest[st + 1..end])
                )?;
                rest = &rest[end + 1..];
            }
            http.push_str(rest);
            writeln!(
                out,
                "    \"/hya.v2.{}/{}\" {} {http:?} {} {};",
                s.name, r.name, r.method, r.input, r.output
            )?;
        }
    }
    out.push_str("}\n");
    crate::write_file(path, out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn openapi_uses_json_field_names_and_keeps_map_fields() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let proto = dir.path().join("field.proto");
        fs::write(
            &proto,
            "syntax = \"proto3\";\npackage hya.v2;\nmessage Marker {}\nmessage Fields {\n  map<string, string> form_values = 1;\n  Marker marker = 2;\n}\n",
        )?;
        let out = dir.path().join("openapi.json");
        write_openapi_and_tui_ops(
            &out,
            &dir.path().join("ops.json"),
            &parse_contract(&[proto])?,
        )?;
        let doc: Value = serde_json::from_slice(&fs::read(out)?)?;
        assert_eq!(doc["components"]["schemas"]["Marker"]["type"], "object");
        let field = &doc["components"]["schemas"]["Fields"]["properties"]["formValues"];
        assert_eq!(field["additionalProperties"]["type"], "string");
        Ok(())
    }

    #[test]
    fn any_mapping_binds_every_method_and_collides_with_explicit_ones() -> Result<()> {
        let parse = |body| -> Result<Contract> {
            let dir = tempfile::tempdir()?;
            let proto = dir.path().join("demo.proto");
            fs::write(
                &proto,
                format!("syntax = \"proto3\";\npackage hya.v2;\n{body}"),
            )?;
            parse_contract(&[proto])
        };
        let ok = parse(
            "service Demo {\n  // hya.http: ANY /v2/demo/{path}\n  rpc Invoke(A) returns (B);\n  // hya.http: GET /v2/demo\n  rpc List(A) returns (B);\n}\n",
        )?;
        assert_eq!(ok.services[0].rpcs[0].method, "ANY");
        let Err(err) = parse(
            "service Demo {\n  // hya.http: ANY /v2/demo/{path}\n  rpc Invoke(A) returns (B);\n  // hya.http: PATCH /v2/demo/{path}\n  rpc Patch(A) returns (B);\n}\n",
        ) else {
            bail!("expected collision");
        };
        assert!(err.to_string().contains("duplicate HTTP mapping PATCH"));
        assert!(
            parse("service Demo {\n  // hya.http: HEAD /v2/demo\n  rpc Head(A) returns (B);\n}\n")
                .is_err()
        );
        Ok(())
    }
}
