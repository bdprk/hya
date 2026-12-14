#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::future::pending;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::tool::{
    NestedAgentRunOutcome, NestedAgentRunRequest, NestedToolPlane, NestedTools, PermissionPlane,
    PermissionPolicy, ToolOperation,
};
use async_trait::async_trait;
use futures::{FutureExt, future::BoxFuture};
use hya_native_v3_wire::domain::SessionId;
use tempfile::TempDir;
use tokio::sync::{Notify, oneshot};

use super::*;
use crate::code_mode::{check::Diagnostic, host::truncate};

fn schema(name: &str, keys: &[&str], required: &[&str], closed: bool) -> ToolSchema {
    let props = keys
        .iter()
        .map(|&k| (k.to_owned(), json!({"type":"string"})))
        .collect::<serde_json::Map<_, _>>();
    let mut is = json!({"type":"object", "properties": props, "required": required});
    if closed {
        is["additionalProperties"] = json!(false);
    }
    ToolSchema {
        name: ToolName::new(name),
        description: name.into(),
        input_schema: is,
        output_schema: None,
    }
}
fn echo_schemas() -> Vec<ToolSchema> {
    vec![
        schema("echo", &["value"], &["value"], true),
        schema("mcp__srv__read-file", &["path"], &["path"], false),
    ]
}
fn check_schemas() -> Vec<ToolSchema> {
    vec![
        schema("read", &["path", "offset", "limit"], &["path"], false),
        schema("bash", &["command", "timeout"], &["command"], true),
        schema("ext__check-file", &["path"], &["path"], false),
    ]
}
fn agent_outcome(h: &str, s: &str, r: impl Into<String>) -> NestedAgentRunOutcome {
    NestedAgentRunOutcome {
        handle: h.into(),
        session: s.into(),
        status: "done".into(),
        report: r.into(),
    }
}

type AgentCall = dyn Fn(NestedAgentRunRequest) -> BoxFuture<'static, Result<NestedAgentRunOutcome, ToolError>>
    + Send
    + Sync;
type ToolCall = dyn Fn(String, Value) -> BoxFuture<'static, Result<Value, ToolError>> + Send + Sync;

struct Host {
    methods: Mutex<Vec<String>>,
    schemas: Vec<ToolSchema>,
    namespaces: Vec<crate::tool::ToolNamespace>,
    agent: Box<AgentCall>,
    call: Box<ToolCall>,
}
impl Default for Host {
    fn default() -> Self {
        Self {
            methods: Mutex::default(),
            schemas: echo_schemas(),
            namespaces: Vec::new(),
            call: Box::new(|_, input| async move { Ok(json!({"echoed": input})) }.boxed()),
            agent: Box::new(|p| {
                async move {
                    Ok(agent_outcome(
                        &format!("h_{}", p.agent),
                        &format!("ses_{}", p.agent),
                        format!("ran {}: {}", p.agent, p.prompt),
                    ))
                }
                .boxed()
            }),
        }
    }
}
impl Host {
    fn methods(&self) -> Vec<String> {
        self.methods.lock().unwrap().clone()
    }
}
impl NestedTools for Host {
    fn list(&self) -> Vec<ToolSchema> {
        self.methods.lock().unwrap().push("tools.list".into());
        self.schemas.clone()
    }
    fn namespaces(&self) -> Vec<crate::tool::ToolNamespace> {
        self.namespaces.clone()
    }
    fn call<'a>(&'a self, name: &'a str, input: Value) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move {
            self.methods.lock().unwrap().push(name.into());
            (self.call)(name.into(), input).await
        })
    }
    fn workspace_state<'a>(&'a self) -> BoxFuture<'a, Result<Option<String>, ToolError>> {
        Box::pin(async move {
            self.methods.lock().unwrap().push("workspace.state".into());
            Ok(Some("rev-1".into()))
        })
    }
    fn run_agent<'a>(
        &'a self,
        p: NestedAgentRunRequest,
    ) -> BoxFuture<'a, Result<NestedAgentRunOutcome, ToolError>> {
        Box::pin(async move {
            self.methods.lock().unwrap().push("agent.run".into());
            (self.agent)(p).await
        })
    }
}

struct Fixture {
    dir: TempDir,
    host: Arc<Host>,
    tool: CodeModeTool,
    ctx: ToolCtx,
}
impl Fixture {
    fn new(agent_run: bool) -> Self {
        Self::with_host(agent_run, Host::default())
    }
    fn with_host(agent_run: bool, host: Host) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().to_owned();
        let tool = CodeModeTool::new(CodeModeConfig {
            config_dir: cfg.clone(),
            agent_run,
            ..Default::default()
        });
        let mut ctx = ToolCtx::new(
            cfg,
            PermissionPlane::new(PermissionPolicy::default()).0,
            CancellationToken::new(),
        );
        let host = Arc::new(host);
        ctx.nested = NestedToolPlane::new(host.clone());
        ctx.session = Some(SessionId::new());
        Self {
            dir,
            host,
            tool,
            ctx,
        }
    }
    fn judge(mut self, t: impl JudgeTransport + 'static) -> Self {
        self.tool.config.judge = Some(Arc::new(|| Ok(Some(judge_config()))));
        self.tool = self.tool.with_judge_transport(Arc::new(t));
        self
    }
    async fn input(&self, v: Value) -> Result<Value, ToolError> {
        self.tool.execute(&self.ctx, v).await
    }
    async fn script(&self, s: &str) -> Result<Value, ToolError> {
        self.input(json!({"script": s})).await
    }
    fn trace_file(&self) -> PathBuf {
        let s = self
            .ctx
            .session
            .map_or_else(|| "no-session".into(), |id| id.to_string());
        self.dir
            .path()
            .join("traces")
            .join(host::component(&s))
            .join(format!(
                "{}.jsonl",
                host::component(&self.ctx.operation.source_tool_call_id().to_string())
            ))
    }
    fn records(&self) -> Vec<Value> {
        std::fs::read_to_string(self.trace_file())
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }
    fn new_call(&mut self) {
        self.ctx.operation =
            ToolOperation::from_tool_call(hya_native_v3_wire::domain::ToolCallId::new());
    }
}

fn output(r: Result<Value, ToolError>) -> String {
    r.unwrap().as_str().unwrap().to_owned()
}
fn failure(r: Result<Value, ToolError>) -> String {
    match r.unwrap_err() {
        ToolError::Other(s) => s,
        e => panic!("{e:?}"),
    }
}
fn contains(t: &str, e: &str) {
    assert!(t.contains(e), "expected {e:?} in {t:?}");
}
fn judge_config() -> JudgeConfig {
    JudgeConfig {
        endpoint: JudgeConfig::DEFAULT_ENDPOINT.into(),
        model: JudgeConfig::DEFAULT_MODEL.into(),
        api_key: secrecy::SecretString::new("test-key".into()),
        timeout_ms: JudgeConfig::DEFAULT_TIMEOUT_MS,
    }
}
fn questions() -> Value {
    json!({"ready": {"type":"bool", "instructions":"Ready?"}, "kind": {"type":"choice", "instructions":"Next?", "criteria":{"repair":"Fix","accept":"Ship"}}, "quality": {"type":"score", "instructions":"Score?", "criteria":["poor","good"]}})
}
fn jev_answers() -> Value {
    json!({"ready": {"type":"noul","noul":0.9}, "kind": {"type":"choice","choice":"repair","probabilities":{"repair":0.97,"accept":0.03},"confidence":0.97}, "quality": {"type":"score","score":1,"confidence":0.88}})
}
struct Tx<F>(F);
#[async_trait]
impl<F, Fut> JudgeTransport for Tx<F>
where
    F: Fn(JudgeConfig, Value, CancellationToken) -> Fut + Send + Sync,
    Fut: Future<Output = Result<(u16, String), String>> + Send,
{
    async fn post(
        &self,
        c: &JudgeConfig,
        b: Value,
        k: CancellationToken,
    ) -> Result<(u16, String), String> {
        (self.0)(c.clone(), b, k).await
    }
}
fn diags(s: &str, agent_run: bool) -> Vec<Diagnostic> {
    check::check(s, check_schemas, agent_run)
        .err()
        .unwrap_or_default()
}

#[tokio::test]
async fn options_truncation_and_input_validation() {
    assert_eq!(
        (
            Options::default().timeout_ms,
            Options::default().max_output_chars
        ),
        (1_800_000, 3000)
    );
    assert_eq!(
        Options::parse("// @options: {\"timeout_ms\":3000000,\"max_output_chars\":3600}").unwrap(),
        Options {
            timeout_ms: 3_000_000,
            max_output_chars: 3600
        }
    );
    for bad in [
        "// @options: {\"timeout_ms\":0}",
        "// @options: {\"timeout_ms\":3000001}",
        "// @options: {\"max_output_chars\":3601}",
        "// @options: {\"extra\":1}",
        "const a=1;\n// @options: {\"timeout_ms\":10}",
    ] {
        assert!(Options::parse(bad).is_err(), "{bad}");
    }
    assert_eq!(truncate("abcdefghij", 10), "abcdefghij");
    for max in 0..=20 {
        assert!(
            truncate("0123456789abcdefghij😀", max)
                .encode_utf16()
                .count()
                <= max
        );
    }

    let f = Fixture::new(false);
    for bad in [
        json!({}),
        json!({"script":"1","run":"a"}),
        json!({"script":"1","args":[]}),
        json!({"script":"1","save_as":"Bad!"}),
        json!({"run":"-a"}),
        json!({"show":"../x"}),
        json!({"list":false}),
    ] {
        assert!(matches!(f.input(bad).await, Err(ToolError::Input(_))));
    }
    let bad_opt = failure(f.script("// @options: {\"timeout_ms\":0}\nreturn 1;").await);
    contains(&bad_opt, "timeout_ms");
    assert_eq!(f.records().last().unwrap()["status"], "failed");
}

#[tokio::test]
async fn sandbox_globals_concurrent_calls_errors_and_abandonment() {
    let f = Fixture::with_host(
        false,
        Host {
            call: Box::new(|name, input| {
                async move {
                    if input["value"] == "fail" {
                        return Err(ToolError::Other("boom".into()));
                    }
                    if input["value"] == "slow" {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Ok(json!({"name": name, "v": input}))
                }
                .boxed()
            }),
            ..Host::default()
        },
    );
    let out = output(
        f.script(
            r#"
const [a, b, c] = await Promise.allSettled([
  tools.echo({ value: "slow" }),
  tools.mcp__srv__read_file({ path: "p" }),
  tools.echo({ value: "fail" }),
]);
tools.echo({ value: "slow" });
console.log("hi", typeof process, typeof fetch);
text({ a: a.status, b: b.status, c: c.status === "rejected" ? c.reason.message : "" });
return "done";
"#,
        )
        .await,
    );
    contains(&out, "Script completed");
    contains(
        &out,
        "<console_output>\nhi undefined undefined\n</console_output>",
    );
    contains(&out, "boom");
    contains(&out, "abandoned");
    contains(&out, "done");
    let recs = f.records();
    assert_eq!(recs[4]["abandoned"], true);
}

#[tokio::test]
async fn uncaught_errors_overloads_and_truncation_keep_traces() {
    let mut f = Fixture::with_host(
        false,
        Host {
            call: Box::new(|_, input| {
                async move {
                    if input["value"] == "ov" {
                        return Err(ToolError::Overloaded("busy".into()));
                    }
                    Ok(json!({"x": input["value"]}))
                }
                .boxed()
            }),
            ..Host::default()
        },
    );
    let err = failure(
        f.script("text('before');\nawait tools.echo({value:'a'});\nthrow new Error('kaboom');")
            .await,
    );
    contains(&err, "before");
    contains(&err, "kaboom (line 3)");
    assert!(
        matches!(f.script("await tools.echo({value:'ov'});").await, Err(ToolError::Overloaded(s)) if s.contains("busy"))
    );
    f.new_call();
    let big = output(f.script("// @options: {\"max_output_chars\": 40}\ntext('START' + 'x'.repeat(200) + 'END');\nfor (let i=0;i<30;i++) await tools.echo({value:String(i)});").await);
    contains(&big, "START");
    contains(&big, "END");
    contains(&big, "… [truncated] …");
    assert_eq!(f.records().len(), 32);
}

#[tokio::test]
async fn deadlines_cancellation_and_quickjs_limits() {
    let f = Fixture::new(false);
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&dropped);
    struct Guard(Arc<AtomicBool>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let f2 = Fixture::with_host(
        false,
        Host {
            call: Box::new(move |_, _| {
                let g = Guard(Arc::clone(&flag));
                async move {
                    let _g = g;
                    pending::<Result<Value, ToolError>>().await
                }
                .boxed()
            }),
            ..Host::default()
        },
    );
    let to = failure(
        f2.script(
            "// @options: {\"timeout_ms\": 40}\ntext('partial');\nawait tools.echo({value:'x'});",
        )
        .await,
    );
    contains(&to, "timed out after 40 ms");
    contains(&to, "partial");
    assert!(dropped.load(Ordering::SeqCst));

    let cpu = failure(
        f.script(
            "// @options: {\"timeout_ms\": 40}\nawait tools.echo({value:'ok'});\nwhile(true){}",
        )
        .await,
    );
    contains(&cpu, "timed out after 40 ms");

    let cancel_f = Fixture::new(false);
    let tok = cancel_f.ctx.cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        tok.cancel();
    });
    assert!(matches!(
        cancel_f.script("while(true){}").await,
        Err(ToolError::Cancelled)
    ));

    let mut mem_f = Fixture::new(false);
    mem_f.tool.config.memory_limit_bytes = 2 * 1024 * 1024;
    // Exercise the heap and stack limits separately. On Darwin a debug
    // QuickJS build can exhaust a 64 KiB stack before the first text call.
    let oom = failure(
        mem_f
            .script("text('ok'); let a=[]; while(true) a.push('x'.repeat(4096));")
            .await,
    );
    contains(&oom, "ok");
    mem_f.tool.config.max_stack_bytes = 64 * 1024;
    let stk = failure(mem_f.script("function r(){return r()+1;} r();").await);
    contains(&stk, "Script error:");
}

#[tokio::test]
async fn stored_scripts_save_list_show_and_rerun() {
    let mut f = Fixture::new(false);
    assert_eq!(
        output(f.input(json!({"list": true})).await),
        "Stored scripts:\n[]"
    );
    let out = output(f.input(json!({"script": "// Greet user\nreturn 'hi ' + args.who;", "args": {"who":"a"}, "save_as": "greet"})).await);
    contains(&out, "saved as greet");
    contains(&out, "hi a");
    f.new_call();
    let rerun = output(f.input(json!({"run": "greet", "args": {"who":"b"}})).await);
    contains(&rerun, "Script greet completed");
    contains(&rerun, "hi b");
    let shown: Value =
        serde_json::from_str(&output(f.input(json!({"show": "greet"})).await)).unwrap();
    assert_eq!(shown["metadata"]["runs"], 2);
    assert_eq!(shown["metadata"]["description"], "Greet user");
    let _ = failure(
        f.input(json!({"script": "throw new Error('bad');", "save_as": "broken"}))
            .await,
    );
    contains(&output(f.input(json!({"list": true})).await), "broken");
    let e1 = failure(f.input(json!({"show": "missing"})).await);
    let e2 = failure(f.input(json!({"run": "missing"})).await);
    assert_eq!(e1, e2);
    contains(&e1, "Unknown script: missing");
}

#[tokio::test]
async fn judge_classify_protocol_errors_and_cancellation() {
    let no_judge = Fixture::new(false);
    let msg = failure(
        no_judge
            .script(&format!(
                "await models.classify({{state:'s', questions:{}}});",
                questions()
            ))
            .await,
    );
    contains(&msg, "No judge configured");

    let seen = Arc::new(Mutex::new(None::<Value>));
    let seen2 = Arc::clone(&seen);
    let f = Fixture::new(false).judge(Tx(move |_, body, _| {
        *seen2.lock().unwrap() = Some(body);
        async { Ok((200, json!({"answers": jev_answers()}).to_string())) }
    }));
    let out = output(
        f.script(&format!(
            "return await models.classify({{state:'s', questions:{}}});",
            questions()
        ))
        .await,
    );
    contains(&out, r#""probability":0.9"#);
    contains(&out, r#""choice":"repair""#);
    contains(&out, r#""score":1"#);
    assert_eq!(
        seen.lock().unwrap().as_ref().unwrap()["questions"]["ready"]["type"],
        "noul"
    );

    let bad_http = Fixture::new(false).judge(Tx(|_, _, _| async { Ok((503, String::new())) }));
    contains(
        &failure(
            bad_http
                .script(&format!(
                    "await models.classify({{state:'s', questions:{}}});",
                    questions()
                ))
                .await,
        ),
        "HTTP 503",
    );

    let bad_ans = Fixture::new(false).judge(Tx(|_, _, _| async {
        Ok((
            200,
            json!({"answers":{"ready":{"type":"bool"}}}).to_string(),
        ))
    }));
    contains(
        &failure(
            bad_ans
                .script(&format!(
                    "await models.classify({{state:'s', questions:{}}});",
                    questions()
                ))
                .await,
        ),
        "must be noul",
    );

    let seen_tok = Arc::new(Mutex::new(None::<CancellationToken>));
    let st2 = Arc::clone(&seen_tok);
    let slow = Fixture::new(false).judge(Tx(move |_, _, tok: CancellationToken| {
        *st2.lock().unwrap() = Some(tok.clone());
        async move {
            tok.cancelled().await;
            Err("cancelled".into())
        }
    }));
    let _ = failure(slow.script(&format!("// @options: {{\"timeout_ms\": 40}}\nawait models.classify({{state:'s', questions:{}}});", questions())).await);
    assert!(seen_tok.lock().unwrap().as_ref().unwrap().is_cancelled());
}

#[tokio::test]
async fn agent_helper_gating_prompt_and_result_parsing() {
    let off = Fixture::new(false);
    assert!(!off.tool.schema().description.contains("agents.run"));
    contains(
        &failure(off.script("await agent({agent:'a', prompt:'p'});").await),
        "child agent execution is not enabled",
    );

    let seen = Arc::new(Mutex::new(None::<NestedAgentRunRequest>));
    let seen2 = Arc::clone(&seen);
    let on = Fixture::with_host(
        true,
        Host {
            agent: Box::new(move |p| {
                *seen2.lock().unwrap() = Some(p);
                async {
                    Ok(agent_outcome(
                        "h1",
                        "s1",
                        "notes\n[tag] RESULT: {\"ok\":true}",
                    ))
                }
                .boxed()
            }),
            ..Host::default()
        },
    );
    assert!(on.tool.schema().description.contains("agents.run"));
    let out = output(on.script("return await agent({agent:'worker', prompt:'check', result:{ok:'status'}, timeout_secs:12});").await);
    contains(&out, r#""handle":"h1""#);
    contains(&out, r#""result":{"ok":true}"#);
    let req = seen.lock().unwrap().clone().unwrap();
    assert_eq!((req.agent.as_str(), req.timeout_secs), ("worker", Some(12)));
    contains(&req.prompt, "RESULT: {...}");
    assert_eq!(
        on.host.methods(),
        vec![
            "tools.list",
            "workspace.state",
            "agent.run",
            "workspace.state"
        ]
    );
}

#[test]
fn static_checker_syntax_tools_scopes_and_ts_erasure() {
    assert_eq!(diags("const =", false)[0].column, Some(6));
    assert!(!diags("})(); (async function() {", false).is_empty());
    let unknown = diags("await tools.reed({ path: 'a' });", false);
    contains(&unknown[0].message, "tools.reed does not exist");
    contains(&unknown[0].message, "tools.read");
    let args = diags("await tools.bash({ cmd: 'ls' });", false);
    assert!(
        args.iter()
            .any(|d| d.message.contains("unknown argument `cmd`"))
    );
    assert!(
        args.iter()
            .any(|d| d.message.contains("missing required argument `command`"))
    );
    assert!(diags("const fetch = 1; fetch; typeof process;", false).is_empty());
    assert!(!diags("fetch('x'); import('y');", false).is_empty());
    assert!(
        diags(
            "function f() { return x; } const x = 1; const a = { [x]: 1, ...{} };",
            false
        )
        .is_empty()
    );
    assert!(
        check::render(
            "fetch(1);fetch(2);fetch(3);fetch(4);fetch(5);fetch(6);",
            &diags(
                "fetch(1);fetch(2);fetch(3);fetch(4);fetch(5);fetch(6);",
                false
            )
        )
        .contains("… 1 more")
    );

    let ok_ts = "interface R { x: number }\ntype S = string;\nconst f = <T>(v: T): T => v;\nconst a: R = { x: f<number>(1) } as R;\nreturn (a.x satisfies number)!;";
    let checked = check::check(ok_ts, check_schemas, true).unwrap();
    assert_eq!(checked.javascript.lines().count(), ok_ts.lines().count());
    for (bad, exp) in [
        ("enum C { A }", "`enum` creates a runtime object"),
        ("namespace N { export const a = 1; }", "namespace"),
        ("class A { private x = 1 }", "TypeScript class modifiers"),
        ("abstract class A {}", "TypeScript class modifiers"),
        ("class A { @d m() {} }", "decorators are not supported"),
    ] {
        assert!(
            diags(bad, true).iter().any(|d| d.message.contains(exp)),
            "{bad}"
        );
    }
}

#[tokio::test]
async fn host_calls_start_while_js_runs_synchronously_and_ts_lines_match() {
    let started = Arc::new(Notify::new());
    let s2 = Arc::clone(&started);
    let (tx, rx) = oneshot::channel();
    let rx = Arc::new(Mutex::new(Some(rx)));
    let f = Fixture::with_host(
        false,
        Host {
            call: Box::new(move |_, _| {
                s2.notify_one();
                let rx = rx.lock().unwrap().take().unwrap();
                async move {
                    let _ = rx.await;
                    Ok(json!("ok"))
                }
                .boxed()
            }),
            ..Host::default()
        },
    );
    let fut = f.script("interface X { v: string }\nconst p = tools.echo({ value: 'go' as string });\nreturn await p;");
    tokio::pin!(fut);
    tokio::select! {
        _ = started.notified() => { let _ = tx.send(()); }
        r = &mut fut => panic!("finished early: {r:?}"),
    }
    let out = output(fut.await);
    contains(&out, "#1 L2 tools.echo");
}

#[tokio::test]
async fn search_tools_and_describe_namespace_and_register_effects() {
    let schemas = vec![
        ToolSchema {
            name: ToolName::new("bash"),
            description: "Run shell command.".into(),
            input_schema: json!({"type":"object","properties":{"command":{"type":"string"}}}),
            output_schema: None,
        },
        ToolSchema {
            name: ToolName::new("mcp__github__search_code"),
            description: "Search GitHub.\n\nMore.".into(),
            input_schema: json!({"type":"object","properties":{"q":{"type":"string"}}}),
            output_schema: None,
        },
        ToolSchema {
            name: ToolName::new("mcp__github__get_issue"),
            description: "Get issue.".into(),
            input_schema: json!({"type":"object","properties":{"issue_number":{"type":"integer"}}}),
            output_schema: None,
        },
    ];
    let f = Fixture::with_host(
        false,
        Host {
            schemas,
            namespaces: vec![crate::tool::ToolNamespace {
                name: "mcp__github".into(),
                description: Some("GH".into()),
                instructions: Some("Use search.".into()),
            }],
            ..Host::default()
        },
    );
    let out = output(f.script("return { h: searchTools('search github code', {limit: 2}), exact: searchTools('search code get_issue', {limit: 1}), filt: searchTools('search', {namespace: 'github'}), d: describeTool('bash')?.declaration, ns: describeNamespace('github'), none: describeNamespace('x') ?? null };").await);
    contains(&out, "mcp__github__search_code");
    contains(&out, r#""exact":[{"name":"mcp__github__get_issue""#);
    contains(&out, "Use search.");
    contains(&out, r#""none":null"#);

    let reg = crate::tool::ToolRegistry::default();
    register(&reg, Arc::new(f.tool.clone())).unwrap();
    let resolved = reg.resolve(TOOL_NAME).unwrap();
    assert_eq!(
        resolved
            .call_effects(&json!({}), Path::new("."))
            .exclusivity,
        crate::tool::effects::Exclusivity::Exclusive
    );
}
