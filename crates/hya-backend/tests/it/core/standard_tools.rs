//! Unit and integration tests for all eight standard `hya-core` kernel tools:
//! `read`, `write`, `edit`, `bash`, `grep`, `todo`, and `rewrite`.
//!
//! Covers pure-Rust `grep` (regex/literal, `.gitignore`/`.ignore`, glob,
//! context, limits, `grep_budget` output capping, zero hashline), permission
//! checks, `ProjectScope` boundaries, coding output caps, generic
//! `HandleRouter` (`artifact://`, `skill://`, `local://`, plus custom ABI v2
//! `DynamicUriHandler` delegation), and permanent kernel-exclusivity of `todo`
//! and `rewrite`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::common::policy;
use futures::future::BoxFuture;
use hya_backend::core_kernel::kernel;
use hya_backend::tool::handle::SchemeRegistryError;
use hya_backend::tool::handle::{DynamicUriContent, DynamicUriCtx, DynamicUriHandler, HandleError};
use hya_backend::tool::{
    Action, Decision, PermissionError, PermissionPlane, PermissionPolicy, PermissionRuleSpec,
    SkillCatalogEntry, SkillCatalogOrigin, SkillPlane, Tool, ToolCtx, ToolError, ToolPermission,
    ToolRegistry, ToolResultPolicy,
};
use hya_native_v3_wire::domain::{SessionId, ToolName, ToolSchema};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn builtin(name: &str) -> Arc<dyn Tool> {
    kernel::tools::builtin()
        .into_iter()
        .find(|tool| tool.name() == name)
        .unwrap_or_else(|| panic!("missing kernel tool `{name}`"))
}

fn ctx_with(
    workdir: &Path,
    roots: Vec<PathBuf>,
    policy: PermissionPolicy,
) -> (
    ToolCtx,
    tokio::sync::mpsc::UnboundedReceiver<hya_backend::tool::AskRequest>,
) {
    let (permission, asks) = PermissionPlane::new(policy);
    let mut ctx = ToolCtx::new(workdir.to_path_buf(), permission, CancellationToken::new());
    ctx.session = Some(SessionId::new());
    ctx.roots = roots;
    (ctx, asks)
}

fn allow_all_rules() -> PermissionPolicy {
    crate::common::bypass()
}

// ---------------------------------------------------------------------------
// 1. Seven standard primitives & prompt alignment
// ---------------------------------------------------------------------------

fn builtin_exposes_all_seven_standard_primitives_with_expected_policies() {
    let tools = kernel::tools::builtin();
    let names: Vec<&str> = tools.iter().map(|tool| tool.name()).collect();
    assert_eq!(
        names,
        vec![
            "read", "write", "edit", "bash", "grep", "job", "todo", "rewrite"
        ]
    );
    assert_eq!(builtin("read").result_policy(), ToolResultPolicy::Coding);
    assert_eq!(builtin("write").result_policy(), ToolResultPolicy::Coding);
    assert_eq!(
        builtin("edit").result_policy(),
        ToolResultPolicy::CodingWithDiff
    );
    assert_eq!(builtin("bash").result_policy(), ToolResultPolicy::Coding);
    assert_eq!(builtin("grep").result_policy(), ToolResultPolicy::Coding);

    let prompt = kernel::prompt::system_prompt(Path::new("/workspace"));
    for name in &names {
        assert!(
            prompt.contains(&format!("- {name}: ")),
            "prompt missing `{name}`:\n{prompt}"
        );
    }
    assert!(
        !prompt.contains("hashline") && !prompt.contains("channel://"),
        "kernel prompt must contain zero hashline or channel:// references"
    );
}

// ---------------------------------------------------------------------------
// 2. Standard pure-Rust grep: regex, literal, .gitignore, glob, context, caps
// ---------------------------------------------------------------------------

async fn grep_regex_literal_gitignore_glob_context_and_zero_hashline() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::create_dir_all(root.join("ignored_dir")).unwrap();
    std::fs::create_dir_all(root.join(".hidden")).unwrap();

    std::fs::write(root.join(".gitignore"), "*.log\n!keep.log\nignored_dir/\n").unwrap();
    std::fs::write(
        root.join("src/lib.rs"),
        "line one\nfn alpha_foo() {}\nline three\nline four\nfn BETA_FOO() {}\nline six\n",
    )
    .unwrap();
    std::fs::write(root.join("src/notes.txt"), "literal (foo+bar) match\n").unwrap();
    std::fs::write(root.join("debug.log"), "alpha_foo ignored\n").unwrap();
    std::fs::write(root.join("keep.log"), "alpha_foo negated\n").unwrap();
    std::fs::write(
        root.join("ignored_dir/secret.rs"),
        "alpha_foo in ignored dir\n",
    )
    .unwrap();
    std::fs::write(root.join(".hidden/secret.rs"), "alpha_foo in hidden dir\n").unwrap();
    std::fs::write(root.join("binary.dat"), b"\0alpha_foo\0").unwrap();

    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let grep = builtin("grep");

    // Regex + ignoreCase + .gitignore negation + dotfile/binary skip.
    let res = grep
        .execute(
            &ctx,
            json!({
                "pattern": "alpha_foo|beta_foo",
                "ignoreCase": true,
            }),
        )
        .await
        .unwrap();
    assert_eq!(res["total"], 3);
    let output = res["output"].as_str().unwrap();
    assert!(
        output.contains("keep.log:\n1:alpha_foo negated"),
        "{output}"
    );
    assert!(output.contains("src/lib.rs:"), "{output}");
    assert!(output.contains("2:fn alpha_foo() {}"), "{output}");
    assert!(output.contains("5:fn BETA_FOO() {}"), "{output}");
    assert!(!output.contains("debug.log"), "{output}");
    assert!(!output.contains("ignored_dir"), "{output}");
    assert!(!output.contains(".hidden"), "{output}");
    assert!(!output.contains("binary.dat"), "{output}");
    // Verify ZERO hashline anchors (e.g. `2#XX:`) appear anywhere in standard grep output.
    assert!(
        !output.contains('#'),
        "unexpected `#` in standard grep output: {output}"
    );

    // Literal search with regex metacharacters + glob filter.
    let lit = grep
        .execute(
            &ctx,
            json!({
                "pattern": "(foo+bar)",
                "literal": true,
                "glob": "**/*.txt",
            }),
        )
        .await
        .unwrap();
    assert_eq!(lit["total"], 1);
    assert!(
        lit["output"]
            .as_str()
            .unwrap()
            .contains("1:literal (foo+bar) match")
    );

    // Context lines (`:` for match, `-` for context, `--` separator) and context clamping.
    let with_ctx = grep
        .execute(
            &ctx,
            json!({
                "pattern": "alpha_foo|BETA_FOO",
                "path": "src/lib.rs",
                "context": 99,
            }),
        )
        .await
        .unwrap();
    let ctx_out = with_ctx["output"].as_str().unwrap();
    assert!(ctx_out.contains("1-line one"), "{ctx_out}");
    assert!(ctx_out.contains("2:fn alpha_foo() {}"), "{ctx_out}");
    assert!(ctx_out.contains("context clamped to 5"), "{ctx_out}");
    assert!(
        with_ctx["metadata"]["warnings"]
            .as_array()
            .is_some_and(|w| w.iter().any(|v| v.as_str().unwrap().contains("clamped"))),
        "{with_ctx}"
    );

    // Unsupported look-around gives actionable Rust regex hint.
    let err = grep
        .execute(&ctx, json!({"pattern": "foo(?!bar)"}))
        .await
        .unwrap_err();
    assert!(
        matches!(err, ToolError::Input(ref msg) if msg.contains("look-around") && msg.contains("literal")),
        "{err:?}"
    );
}

async fn grep_enforces_limit_output_cap_permissions_and_project_scope() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let root = dir.path();

    // Write many matching lines across files to verify lexical limit + output budget capping.
    let big_line = format!("needle {}", "x".repeat(400));
    for i in 0..40 {
        let body = (0..10)
            .map(|j| format!("{big_line} f{i:02} l{j}"))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(root.join(format!("file_{i:02}.txt")), body).unwrap();
    }
    std::fs::write(outside.path().join("ext.txt"), "needle outside\n").unwrap();

    let grep = builtin("grep");

    // 1. Lexical limit truncation.
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let limited = grep
        .execute(&ctx, json!({"pattern": "needle", "limit": 5}))
        .await
        .unwrap();
    assert_eq!(limited["total"], 5);
    assert_eq!(limited["metadata"]["truncated"], true);
    assert!(
        limited["output"]
            .as_str()
            .unwrap()
            .contains("truncated at 5")
    );

    // 2. Display / output byte budget capping (grep_budget + 50 KiB coding cap).
    let capped = grep
        .execute(&ctx, json!({"pattern": "needle", "limit": 200}))
        .await
        .unwrap();
    assert!(
        capped["output"].as_str().unwrap().len() <= 50 * 1024,
        "grep output exceeded 50 KiB cap"
    );
    assert_eq!(capped["metadata"]["truncated"], true);

    // 2b. `limit > 200` clamps to 200 with a clear note (both on hits and misses),
    // while `limit == 0` stays a ToolError::Input. The advertised schema omits
    // `maximum` so schema-validating callers let values above 200 reach clamping.
    let limit_schema = &grep.schema().input_schema["properties"]["limit"];
    assert_eq!(limit_schema["minimum"], json!(1));
    assert!(
        limit_schema.get("maximum").is_none(),
        "clamped limit must not advertise a hard schema maximum"
    );
    let clamped = grep
        .execute(&ctx, json!({"pattern": "needle", "limit": 500}))
        .await
        .unwrap();
    assert_eq!(clamped["total"], 200);
    assert_eq!(clamped["metadata"]["truncated"], true);
    assert!(
        clamped["output"]
            .as_str()
            .unwrap()
            .contains("limit clamped to 200: requested 500, allowed 1–200")
    );
    assert!(
        clamped["metadata"]["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w
                .as_str()
                .is_some_and(|s| s.contains("limit clamped to 200")))
    );

    let clamped_both = grep
        .execute(
            &ctx,
            json!({"pattern": "no-such-match-xyz", "context": 9, "limit": 999}),
        )
        .await
        .unwrap();
    assert_eq!(clamped_both["total"], 0);
    let miss_output = clamped_both["output"].as_str().unwrap();
    assert!(miss_output.contains("context clamped to 5"));
    assert!(miss_output.contains("limit clamped to 200"));

    let zero_err = grep
        .execute(&ctx, json!({"pattern": "needle", "limit": 0}))
        .await
        .unwrap_err();
    assert!(
        matches!(zero_err, ToolError::Input(ref msg) if msg.contains("at least 1")),
        "expected ToolError::Input for limit=0, got {zero_err:?}"
    );

    // 3. Action::Grep permission denied.
    let (deny_ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], policy(&[], &["Read"]));
    let err = grep
        .execute(&deny_ctx, json!({"pattern": "needle"}))
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            ToolError::Permission(PermissionError::Denied {
                action: Action::Grep,
                ..
            })
        ),
        "{err:?}"
    );

    // 4. ProjectScope blocks external directory target unless ExternalDirectory is allowed.
    let (scope_deny_ctx, _asks) = ctx_with(
        root,
        vec![root.to_path_buf()],
        policy(&["Read"], &["ExternalDir(/)"]),
    );
    let ext_err = grep
        .execute(
            &scope_deny_ctx,
            json!({"pattern": "needle", "path": outside.path().to_string_lossy()}),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            ext_err,
            ToolError::Permission(PermissionError::Denied {
                action: Action::ExternalDirectory,
                ..
            })
        ),
        "{ext_err:?}"
    );

    // 5. Adding `outside` to ProjectScope roots allows searching it without ExternalDirectory ask.
    let (multi_root_ctx, _asks) = ctx_with(
        root,
        vec![root.to_path_buf(), outside.path().to_path_buf()],
        policy(&["Read"], &["ExternalDir(/)"]),
    );
    let ok = grep
        .execute(
            &multi_root_ctx,
            json!({"pattern": "needle", "path": outside.path().to_string_lossy()}),
        )
        .await
        .unwrap();
    assert_eq!(ok["total"], 1);
}

#[cfg(unix)]
async fn grep_authorizes_each_file_before_counting_or_rendering() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for (path, text) in [
        (".env", "needle secret-only\nneedle"),
        ("secret.txt", "needle secret-only"),
        ("ask.txt", "needle secret-only"),
        ("visible.txt", "needle public"),
    ] {
        std::fs::write(root.join(path), text).unwrap();
    }
    std::os::unix::fs::symlink(".env", root.join("alias.txt")).unwrap();
    // A file that was opened would contribute a warning even without a match.
    std::fs::write(root.join("certificate.pem"), "x".repeat(1024 * 1024 + 1)).unwrap();
    std::fs::create_dir(root.join("private")).unwrap();
    std::fs::write(root.join("private/sub.txt"), "needle secret-only").unwrap();
    // A denied ignore file cannot influence which allowed files are searched.
    std::fs::write(root.join(".ignore"), "visible.txt\n").unwrap();

    let (mut ctx, mut asks) = ctx_with(root, vec![], PermissionPolicy::default());
    ctx.permission = ctx
        .permission
        .with_policy(
            PermissionPolicy::compile(PermissionRuleSpec {
                deny: vec![
                    "Read(.env)".into(),
                    "Read(*.pem)".into(),
                    "Read(private/**)".into(),
                    "Read(secret.txt)".into(),
                    "Read(.ignore)".into(),
                ],
                ask: vec!["Read(ask.txt)".into()],
                ..PermissionRuleSpec::default()
            })
            .unwrap(),
        )
        .with_permission_workdir(root.to_path_buf());
    let compiled = ctx
        .permission
        .for_session(ctx.session.unwrap())
        .compile_batch_for_session(
            &[root.to_path_buf()],
            &[],
            |model| (0, model, None),
            hya_backend::tool::project_scope::resolve_path,
        );
    let snapshot = compiled().0;
    assert!(snapshot.denies_grep_subtree(&root.join("private"), root));
    assert!(!snapshot.denies_grep_subtree(root, root));
    let grep = builtin("grep");
    let run_grep = |input| {
        let compiled = compiled.clone();
        kernel::tools::with_grep_policy(move || compiled().0, grep.execute(&ctx, input))
    };
    let empty = run_grep(json!({"pattern": "secret-only"})).await.unwrap();
    assert_eq!(empty["total"], 0);
    assert_eq!(empty["metadata"]["files"], 0);
    assert_eq!(empty["matches"], json!([]));

    let result = run_grep(json!({"pattern": "needle"})).await.unwrap();
    assert!(result["metadata"].get("warnings").is_none());
    assert_eq!(result["total"], 1);
    assert_eq!(result["metadata"]["files"], 1);
    assert_eq!(result["matches"][0]["file"], "visible.txt");
    assert!(!result["output"].as_str().unwrap().contains("secret-only"));
    assert!(
        asks.try_recv().is_err(),
        "recursive grep must skip files without asking"
    );

    for path in [
        ".env",
        "alias.txt",
        "secret.txt",
        "certificate.pem",
        "private/sub.txt",
    ] {
        let error = run_grep(json!({"pattern": "needle", "path": path}))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ToolError::Permission(PermissionError::Denied {
                action: Action::Grep,
                ..
            })
        ));
    }

    let search = run_grep(json!({"pattern": "needle", "path": "ask.txt"}));
    let approve = async {
        let ask = asks.recv().await.unwrap();
        assert_eq!(ask.action, Action::Grep);
        ask.reply.send(Decision::AllowOnce).unwrap();
    };
    let (result, ()) = tokio::join!(search, approve);
    assert_eq!(result.unwrap()["total"], 1);
}

#[cfg(unix)]
async fn grep_skips_external_ignore_symlinks_and_nonregular_sources() {
    use std::os::unix::ffi::OsStrExt as _;
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, mut asks) = ctx_with(root, vec![], allow_all_rules());
    std::fs::write(root.join("visible.txt"), "needle\n").unwrap();
    let external_ignore = outside.path().join("rules");
    std::fs::write(&external_ignore, "visible.txt\n").unwrap();
    for source in [".gitignore", ".ignore"] {
        std::os::unix::fs::symlink(&external_ignore, root.join(source)).unwrap();
    }
    let grep = builtin("grep");
    let result = grep
        .execute(&ctx, json!({"pattern": "needle"}))
        .await
        .unwrap();
    assert_eq!(result["total"], 1);
    assert!(asks.try_recv().is_err());

    std::fs::remove_file(root.join(".ignore")).unwrap();
    let fifo = std::ffi::CString::new(root.join(".ignore").as_os_str().as_bytes()).unwrap();
    // SAFETY: fifo is a NUL-terminated path in the test directory.
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        grep.execute(&ctx, json!({"pattern": "needle"})),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result["total"], 1);
}

async fn grep_bounds_ignore_sources_even_when_they_contain_only_comments() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _) = ctx_with(root, vec![], allow_all_rules());
    std::fs::write(root.join(".gitignore"), "# comment\n".repeat(50_000)).unwrap();
    // Stay under the physical line limit while exceeding the byte budget.
    let long_comment = format!("# {}\n", "x".repeat(1024));
    std::fs::write(root.join(".ignore"), long_comment.repeat(1500)).unwrap();
    std::fs::write(root.join("visible.txt"), "needle\n").unwrap();
    let result = builtin("grep")
        .execute(&ctx, json!({"pattern": "needle"}))
        .await
        .unwrap();
    assert_eq!(result["total"], 1);
    let warnings = result["metadata"]["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 2);
    for (warning, source) in warnings.iter().zip([".gitignore", ".ignore"]) {
        let warning = warning.as_str().unwrap();
        assert!(warning.contains("oversized ignore file") && warning.contains(source));
    }
}

async fn grep_keeps_oversized_line_warning_after_match_limit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _) = ctx_with(root, vec![], allow_all_rules());
    let text = format!("needle\nneedle\n{}\n", "x".repeat(1024 * 1024 + 1));
    std::fs::write(root.join("large.txt"), text).unwrap();
    let result = builtin("grep")
        .execute(
            &ctx,
            json!({
                "pattern": "needle", "path": "large.txt", "limit": 1,
            }),
        )
        .await
        .unwrap();
    assert_eq!(result["total"], 1);
    assert_eq!(result["metadata"]["truncated"], true);
    assert!(
        result["metadata"]["warnings"][0]
            .as_str()
            .unwrap()
            .contains("oversized logical line")
    );
}

async fn grep_limit_keeps_component_order_and_stops_after_lookahead() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join("a")).unwrap();
    std::fs::create_dir(root.join("z")).unwrap();
    std::fs::write(root.join("a-b.txt"), "needle\n").unwrap();
    std::fs::write(root.join("a/b.txt"), "needle needle\nneedle\n").unwrap();
    for i in 0..64 {
        std::fs::write(root.join(format!("file_{i:02}.txt")), "filler\n").unwrap();
    }
    std::fs::write(root.join("z/.ignore"), "a".repeat(4097)).unwrap();

    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let grep = builtin("grep");
    let exhaustive = grep
        .execute(&ctx, json!({"pattern": "needle", "limit": 3}))
        .await
        .unwrap();
    let matches = exhaustive["matches"].as_array().unwrap();
    assert_eq!(matches.len(), 3);
    assert_eq!(matches[0]["file"], "a/b.txt");
    assert_eq!(matches[1]["line"], 2);
    assert_eq!(matches[2]["file"], "a-b.txt");
    assert_eq!(exhaustive["metadata"]["truncated"], false);
    assert!(
        exhaustive["metadata"]["warnings"][0]
            .as_str()
            .unwrap()
            .contains("Skipping oversized ignore file")
    );

    let limited = grep
        .execute(&ctx, json!({"pattern": "needle", "limit": 2}))
        .await
        .unwrap();
    assert_eq!(limited["matches"], json!(&matches[..2]));
    assert_eq!(limited["metadata"]["truncated"], true);
    assert!(limited["metadata"].get("warnings").is_none());
}

async fn grep_compiled_filters_preserve_directory_and_anchored_rules() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join("src")).unwrap();
    std::fs::write(root.join(".gitignore"), "/only.txt\n*.log\n").unwrap();
    std::fs::write(root.join("src/.ignore"), "/removed.txt\n!keep.log\n").unwrap();
    for path in [
        "only.txt",
        "src/only.txt",
        "src/removed.txt",
        "src/keep.log",
        "src/drop.log",
        "visible.txt",
    ] {
        std::fs::write(root.join(path), "needle\n").unwrap();
    }
    std::fs::write(root.join("src/extension.PDF"), "needle\n").unwrap();
    std::fs::write(root.join("src/sniff.txt"), b"needle\0").unwrap();

    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let grep = builtin("grep");
    for (glob, expected) in [
        ("src", &["src/keep.log", "src/only.txt"][..]),
        ("!src/", &["visible.txt"][..]),
        ("**/[!v]*.txt", &["src/only.txt"][..]),
    ] {
        let result = grep
            .execute(&ctx, json!({"pattern": "needle", "glob": glob}))
            .await
            .unwrap();
        let found: Vec<_> = result["matches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|matched| matched["file"].as_str().unwrap())
            .collect();
        assert_eq!(found, expected, "glob={glob}");
    }
}

async fn grep_preserves_line_boundaries_lossy_matching_and_context() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut bytes = vec![b'x'; 65_535];
    bytes.extend_from_slice(b"\r\n");
    bytes.extend_from_slice("äbc\r\n".as_bytes());
    bytes.extend_from_slice(b"bad \xff\r\n");
    bytes.extend_from_slice("ÄBC\nafter".as_bytes());
    std::fs::write(root.join("lines"), bytes).unwrap();
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let grep = builtin("grep");

    let anchored = grep
        .execute(
            &ctx,
            json!({
                "pattern": "^ÄBC$", "path": "lines", "ignoreCase": true,
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        anchored["matches"],
        json!([
            {"file": "lines", "line": 2, "text": "äbc"},
            {"file": "lines", "line": 4, "text": "ÄBC"},
        ])
    );

    let lossy = grep
        .execute(
            &ctx,
            json!({
                "pattern": "�", "literal": true, "path": "lines", "context": 1,
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        lossy["matches"],
        json!([{"file": "lines", "line": 3, "text": "bad �"}])
    );
    assert!(
        lossy["output"]
            .as_str()
            .unwrap()
            .contains("2-äbc\n3:bad �\n4-ÄBC")
    );

    let lossy_no_context = grep
        .execute(
            &ctx,
            json!({"pattern": "�", "literal": true, "path": "lines"}),
        )
        .await
        .unwrap();
    assert_eq!(lossy_no_context["matches"], lossy["matches"]);

    let merged = grep
        .execute(
            &ctx,
            json!({
                "pattern": "ÄBC|after", "path": "lines", "context": 1,
            }),
        )
        .await
        .unwrap();
    assert!(
        merged["output"]
            .as_str()
            .unwrap()
            .contains("3-bad �\n4:ÄBC\n5:after")
    );
}

async fn grep_keeps_lf_based_display_after_lone_cr() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(root.join("lines"), "first\rneedle\r\nafter\n").unwrap();
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let result = builtin("grep")
        .execute(
            &ctx,
            json!({"pattern": "^needle$", "path": "lines", "context": 1}),
        )
        .await
        .unwrap();
    assert_eq!(result["total"], 1);
    assert_eq!(
        result["matches"],
        json!([{"file": "lines", "line": 2, "text": "after"}])
    );
    assert!(
        result["output"]
            .as_str()
            .unwrap()
            .contains("1-first\rneedle\n2:after")
    );
}

async fn grep_warns_about_oversized_lines_even_in_no_match_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut bytes = Vec::from(b"oversized-match".as_slice());
    bytes.resize(1024 * 1024 + 1, b'x');
    bytes.extend_from_slice(b"\nneedle\n");
    std::fs::write(root.join("large"), bytes).unwrap();

    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let grep = builtin("grep");
    for (pattern, count) in [("oversized-match", 0), ("needle", 1)] {
        let result = grep
            .execute(&ctx, json!({"pattern": pattern, "path": "large"}))
            .await
            .unwrap();
        assert_eq!(result["total"], count);
        assert_eq!(result["metadata"]["warnings"].as_array().unwrap().len(), 1);
        assert!(
            result["metadata"]["warnings"][0]
                .as_str()
                .unwrap()
                .contains("Skipping oversized logical line")
        );
        if count > 0 {
            assert_eq!(result["matches"][0]["line"], 2);
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Upgraded read, write, edit, bash: permissions, ProjectScope, output caps
// ---------------------------------------------------------------------------

async fn read_write_edit_bash_enforce_permissions_scope_and_coding_caps() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let root = dir.path();

    let read = builtin("read");
    let write = builtin("write");
    let edit = builtin("edit");
    let bash = builtin("bash");

    // ProjectScope denies read/write/edit outside roots.
    let (deny_ext_ctx, _asks) = ctx_with(
        root,
        vec![root.to_path_buf()],
        policy(&["Read", "Edit", "Bash"], &["ExternalDir(/)"]),
    );
    let ext_file = outside.path().join("outside.txt");
    std::fs::write(&ext_file, "outside body\n").unwrap();
    for (tool, input) in [
        (&read, json!({"path": ext_file.to_string_lossy()})),
        (
            &write,
            json!({"path": ext_file.to_string_lossy(), "content": "nope"}),
        ),
        (
            &edit,
            json!({"path": ext_file.to_string_lossy(), "old": "outside", "new": "inside"}),
        ),
    ] {
        let err = tool.execute(&deny_ext_ctx, input).await.unwrap_err();
        assert!(
            matches!(
                err,
                ToolError::Permission(PermissionError::Denied {
                    action: Action::ExternalDirectory,
                    ..
                })
            ),
            "{}: {err:?}",
            tool.name()
        );
    }

    // ADR-0026: bash is exempt from ProjectScope external directory checks.
    let bash_ext = bash
        .execute(
            &deny_ext_ctx,
            json!({"command": "pwd", "cwd": outside.path().to_string_lossy()}),
        )
        .await
        .unwrap();
    assert_eq!(bash_ext["exit_code"], 0);

    // Explicit Action::Bash deny blocks bash.
    let (deny_bash_ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], policy(&[], &["Bash"]));
    let bash_err = bash
        .execute(&deny_bash_ctx, json!({"command": "echo hi"}))
        .await
        .unwrap_err();
    assert!(matches!(
        bash_err,
        ToolError::Permission(PermissionError::Denied {
            action: Action::Bash,
            ..
        })
    ));

    // Interactive PermissionPlane ask flow (AllowOnce vs Reject) for Action::Edit.
    let (ask_ctx, mut asks) = ctx_with(
        root,
        vec![root.to_path_buf()],
        PermissionPolicy::compile(PermissionRuleSpec {
            ask: vec!["Edit".into()],
            ..Default::default()
        })
        .unwrap(),
    );
    let write_handle = tokio::spawn({
        let write = Arc::clone(&write);
        let ctx = ask_ctx.clone();
        async move {
            write
                .execute(&ctx, json!({"path": "approved.txt", "content": "ok\n"}))
                .await
        }
    });
    let ask = asks.recv().await.expect("permission ask");
    assert_eq!(ask.action, Action::Edit);
    ask.reply.send(Decision::AllowOnce).unwrap();
    let written = write_handle.await.unwrap().unwrap();
    assert_eq!(written["ok"], true);
    assert_eq!(written["bytes"], 3);

    // Edit produces CodingWithDiff envelope with bounded diff & filediff metadata.
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let edited = edit
        .execute(
            &ctx,
            json!({"path": "approved.txt", "old": "ok", "new": "updated"}),
        )
        .await
        .unwrap();
    assert_eq!(edited["replaced"], 1);
    assert_eq!(edited["metadata"]["filediff"]["additions"], 1);
    assert_eq!(edited["metadata"]["filediff"]["deletions"], 1);
    assert!(
        edited["metadata"]["diff"]
            .as_str()
            .unwrap()
            .contains("-ok\n+updated")
    );

    // Read paging + 50 KiB coding output cap.
    let huge_content = (1..=3000)
        .map(|i| format!("line-{i:04}: {}", "a".repeat(40)))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(root.join("huge.txt"), &huge_content).unwrap();

    let capped_read = read
        .execute(&ctx, json!({"path": "huge.txt"}))
        .await
        .unwrap();
    assert!(capped_read["output"].as_str().unwrap().len() <= 50 * 1024);
    assert_eq!(capped_read["metadata"]["truncated"], true);
    let next_offset = capped_read["metadata"]["nextOffset"].as_u64().unwrap();
    assert!(next_offset > 1);
    assert!(
        capped_read["output"]
            .as_str()
            .unwrap()
            .contains(&format!("Use offset={next_offset} to continue."))
    );

    let paged_read = read
        .execute(&ctx, json!({"path": "huge.txt", "offset": 10, "limit": 3}))
        .await
        .unwrap();
    let paged_out = paged_read["output"].as_str().unwrap();
    assert!(paged_out.contains("line-0010:"));
    assert!(paged_out.contains("line-0012:"));
    assert!(!paged_out.contains("line-0013:"));
    assert_eq!(paged_read["metadata"]["nextOffset"], 13);

    // Directory read via standard `read`.
    let dir_res = read.execute(&ctx, json!({"path": "."})).await.unwrap();
    assert_eq!(dir_res["metadata"]["type"], "directory");
    assert!(dir_res["output"].as_str().unwrap().contains("huge.txt"));
}

async fn read_large_text_counts_all_lines_and_validates_the_unselected_tail() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let read = builtin("read");
    let line = "漢字🦀 \"\\ some text..................................\r\n";
    let mut contents = line.repeat(40_000).into_bytes();
    let path = root.join("large.txt");
    std::fs::write(&path, &contents).unwrap();

    let unpaged = read
        .execute(&ctx, json!({"path": "large.txt"}))
        .await
        .unwrap();
    assert_eq!(unpaged["metadata"]["totalLines"], 40_000);
    assert_eq!(unpaged["metadata"]["truncated"], true);
    assert!(serde_json::to_vec(&unpaged["output"]).unwrap().len() <= 50 * 1024);

    let last = read
        .execute(
            &ctx,
            json!({"path": "large.txt", "offset": 39_999, "limit": 50}),
        )
        .await
        .unwrap();
    assert_eq!(last["metadata"]["lineStart"], 39_999);
    assert_eq!(last["metadata"]["lineEnd"], 40_000);
    assert_eq!(last["metadata"]["truncated"], false);
    assert_eq!(
        last["output"],
        format!("{line}{}", line.trim_end_matches('\n'))
    );

    contents.push(0xff);
    std::fs::write(path, contents).unwrap();
    let error = read
        .execute(&ctx, json!({"path": "large.txt", "offset": 1, "limit": 1}))
        .await
        .unwrap_err();
    let ToolError::Io(error) = error else {
        panic!("unexpected error: {error}");
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "stream did not contain valid UTF-8");
}

async fn read_preserves_valid_utf8_with_nul_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _) = ctx_with(root, vec![], allow_all_rules());
    let text = "before\0after\nsecond";
    std::fs::write(root.join("nul.txt"), text).unwrap();
    let read = builtin("read");
    let full = read
        .execute(&ctx, json!({"path": "nul.txt"}))
        .await
        .unwrap();
    assert_eq!(full["output"], text);
    let page = read
        .execute(
            &ctx,
            json!({
                "path": "nul.txt", "offset": 1, "limit": 1,
            }),
        )
        .await
        .unwrap();
    assert!(
        page["output"]
            .as_str()
            .unwrap()
            .starts_with("before\0after\n\n")
    );
    assert_eq!(page["metadata"]["totalLines"], 2);
}

#[cfg(unix)]
async fn read_refuses_special_files_and_bounds_newline_free_files() {
    use std::os::unix::ffi::OsStrExt as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _) = ctx_with(root, vec![], allow_all_rules());
    let read = builtin("read");

    let fifo = root.join("pipe");
    let c = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
    // SAFETY: c is a NUL-terminated path in the test directory.
    assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
    // Releases a reader blocked in open(2), so a regression fails instead of hanging.
    std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_secs(3));
        let _ = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(fifo);
    });
    let started = std::time::Instant::now();
    let err = read
        .execute(&ctx, json!({"path": "pipe"}))
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::Input(_)), "{err}");
    assert!(started.elapsed() < std::time::Duration::from_secs(2));

    let big = std::fs::File::create(root.join("sparse.bin")).unwrap();
    big.set_len(64 * 1024 * 1024).unwrap();
    let res = read
        .execute(&ctx, json!({"path": "sparse.bin", "limit": 1}))
        .await
        .unwrap();
    assert_eq!(res["metadata"]["totalLines"], 1);
    assert_eq!(res["metadata"]["truncated"], true);
    assert!(serde_json::to_vec(&res["output"]).unwrap().len() <= 50 * 1024);
}

#[cfg(unix)]
async fn local_read_refuses_fifos() {
    handle_reads_refuse_fifos("local", ".hya/local").await;
}

#[cfg(unix)]
async fn artifact_reads_refuse_fifos() {
    handle_reads_refuse_fifos("artifact", ".hya/tool-output").await;
}

#[cfg(unix)]
async fn artifact_read_spills_only_into_plain_roots() {
    use hya_backend::core_kernel::output_cap::cap_tool_output_spilling;
    use hya_backend::tool::handle::ArtifactStore;
    use std::os::unix::fs::symlink;

    for symlinked in [None, Some(".hya"), Some(".hya/tool-output")] {
        let dir = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        let root = dir.path();
        if let Some(name) = symlinked {
            let link = root.join(name);
            std::fs::create_dir_all(link.parent().unwrap()).unwrap();
            symlink(target.path(), link).unwrap();
        }
        let store = ArtifactStore::new(root.join(".hya/tool-output"));
        let full = "line of text\n".repeat(1000);
        let output =
            cap_tool_output_spilling(json!(full), ToolResultPolicy::Default, &store, "test");
        let output = output.as_str().unwrap();
        let (ctx, _) = ctx_with(root, vec![], allow_all_rules());
        let read = builtin("read");
        if let Some(name) = symlinked {
            assert!(!output.contains("artifact://"), "{name}");
            assert!(output.contains("chars omitted …]"));
            assert_eq!(std::fs::read_dir(target.path()).unwrap().count(), 0);
            std::fs::create_dir_all(store.root()).unwrap();
            std::fs::write(store.root().join("existing"), "text").unwrap();
            assert!(matches!(
                read.execute(&ctx, json!({"path": "artifact://existing"}))
                    .await,
                Err(ToolError::Input(_))
            ));
        } else {
            let id = output
                .split_once("artifact://")
                .unwrap()
                .1
                .split_whitespace()
                .next()
                .unwrap();
            let result = read
                .execute(
                    &ctx,
                    json!({"path": format!("artifact://{id}"), "limit": 1}),
                )
                .await
                .unwrap();
            assert!(result["output"].as_str().unwrap().contains("line of text"));
        }
    }
}

#[cfg(unix)]
async fn handle_reads_refuse_fifos(scheme: &str, directory: &str) {
    use std::os::unix::{ffi::OsStrExt as _, fs::OpenOptionsExt as _};
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _) = ctx_with(root, vec![], allow_all_rules());
    let fifo = root.join(directory).join("pipe");
    std::fs::create_dir_all(fifo.parent().unwrap()).unwrap();
    let path = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
    // SAFETY: path is a NUL-terminated path in the test directory.
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);

    if scheme == "artifact" {
        std::fs::write(root.join(directory).join("body"), "text").unwrap();
        std::fs::hard_link(&fifo, root.join(directory).join("body.meta.json")).unwrap();
    }

    let _reader = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&fifo)
        .unwrap();
    let writer = std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&fifo)
        .unwrap();
    // Keep the FIFO open until both calls finish. Release a blocked read on regression.
    let (done, release) = std::sync::mpsc::channel::<()>();
    let watchdog = std::thread::spawn(move || {
        let _writer = writer;
        let _ = release.recv_timeout(Duration::from_secs(3));
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let result = tokio::time::timeout_at(deadline, async {
        let mut errors = Vec::new();
        errors.push(
            builtin("read")
                .execute(&ctx, json!({"path": format!("{scheme}://pipe")}))
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
        );
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        let handles = ctx.handles();
        let mut uris = vec![format!("{scheme}://pipe?head=1")];
        if scheme == "artifact" {
            uris.push("artifact://body".into());
        }
        for uri in uris {
            errors.push(
                handles
                    .resolve_uri(ctx.session, &uri)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
            );
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
        }
        Some(errors)
    })
    .await;
    drop(done);
    watchdog.join().unwrap();

    for result in result
        .ok()
        .flatten()
        .expect("FIFO reads should not wait for EOF")
    {
        let error = result.unwrap_err();
        assert!(error.contains("not a regular file"), "{error}");
    }
}

async fn local_read_pages_files_above_the_uri_body_limit() {
    handle_read_pages_files_above_the_uri_body_limit("local", ".hya/local", "large.txt").await;
}

async fn artifact_read_pages_files_above_the_uri_body_limit() {
    handle_read_pages_files_above_the_uri_body_limit("artifact", ".hya/tool-output", "large").await;
}

async fn handle_read_pages_files_above_the_uri_body_limit(
    scheme: &str,
    directory: &str,
    name: &str,
) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _) = ctx_with(root, vec![], allow_all_rules());
    let path = root.join(directory).join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"first\n").unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len((16 << 20) + 1)
        .unwrap();
    let uri = format!("{scheme}://{name}");
    let page = builtin("read")
        .execute(&ctx, json!({"path": uri, "limit": 1}))
        .await
        .unwrap();
    assert_eq!(page["title"], uri);
    assert_eq!(page["metadata"]["path"], uri);
    assert_eq!(page["metadata"]["totalLines"], 2);
    assert_eq!(page["metadata"]["nextOffset"], 2);
    assert!(page["output"].as_str().unwrap().starts_with("first\n\n"));
    let projected = format!("{uri}?head=1");
    for uri in [&uri, &projected] {
        let Err(error) = ctx.handles().resolve_uri(ctx.session, uri).await else {
            panic!("URI resolution accepted an oversized file");
        };
        assert!(
            error
                .to_string()
                .contains(&format!("16777216 byte {scheme} URI body limit"))
        );
    }
}

async fn read_directory_sorts_and_pages_with_directory_suffixes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    for i in (0..1000).rev() {
        let path = root.join(format!("entry-{i:04}"));
        if i == 998 {
            std::fs::create_dir(path).unwrap();
        } else {
            std::fs::write(path, "").unwrap();
        }
    }

    let result = builtin("read")
        .execute(&ctx, json!({"path": ".", "offset": 998, "limit": 2}))
        .await
        .unwrap();
    let metadata = &result["metadata"];
    assert_eq!(metadata["totalEntries"], 1000);
    assert_eq!(metadata["entries"], json!(["entry-0997", "entry-0998/"]));
    assert_eq!(metadata["nextOffset"], 1000);

    let early = builtin("read")
        .execute(&ctx, json!({"path": ".", "offset": 3, "limit": 2}))
        .await
        .unwrap();
    assert_eq!(early["metadata"]["totalEntries"], 1000);
    assert_eq!(
        early["metadata"]["entries"],
        json!(["entry-0002", "entry-0003"])
    );
    assert_eq!(early["metadata"]["nextOffset"], 5);
}

#[cfg(unix)]
async fn bash_budgeted_completion_follows_shell_exit() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let bash = builtin("bash");
    let _deadline = hya_backend::tool::deadline::install_scoped(Duration::from_secs(60));
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        bash.execute(&ctx, json!({"command": "true"})),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result["output"], "[exit code: 0]");

    let result = tokio::time::timeout(
        Duration::from_secs(2),
        bash.execute(
            &ctx,
            json!({"command": "sleep 30 >/dev/null 2>&1 & echo $! > bg.pid; exit 7"}),
        ),
    )
    .await
    .expect("background job delayed shell completion")
    .unwrap();
    let pid: libc::pid_t = std::fs::read_to_string(root.join("bg.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    // SAFETY: clean up the sleeper started by this test.
    unsafe {
        libc::kill(pid, libc::SIGKILL);
    }
    assert_eq!(result["exit_code"], 7);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    assert!(
        result["output"]
            .as_str()
            .unwrap()
            .starts_with("[exit code: 7]\n[Foreground Bash left processes running.")
    );
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    assert_eq!(result["output"], "[exit code: 7]");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn bash_budget_cap_stops_a_descendant_that_closed_its_fds() {
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let bash = builtin("bash");
    tokio::time::pause();
    let _deadline = hya_backend::tool::deadline::install_scoped_with_elapsed(
        Duration::from_secs(5),
        Duration::from_millis(4600),
    );

    // Hold the budget clock until a live foreground descendant has closed its inherited descriptors.
    let pid_path = root.join("child.pid");
    let ready = tokio::task::spawn_blocking(move || {
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(raw) = std::fs::read_to_string(&pid_path)
                && let Some((pid, leader)) = raw.split_once(' ')
                && let (Ok(pid), Ok(leader)) = (pid.parse::<u32>(), leader.parse::<u32>())
            {
                break Some((pid, leader));
            }
            if Instant::now() >= end {
                break None;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    });

    let (result, pid) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(
            bash.execute(&ctx, json!({
                "command": "python3 -c 'import os,sys,time; os.closerange(0,65536); open(\"child.pid.tmp\",\"w\").write(f\"{os.getpid()} {sys.argv[1]}\"); os.replace(\"child.pid.tmp\",\"child.pid\"); time.sleep(3)' \"$$\" & wait \"$!\""
            })),
            async {
                let pid = ready.await.unwrap();
                tokio::time::resume();
                pid
            }
        )
    })
    .await
    .unwrap();
    let (pid, leader) = pid.expect("descendant started");
    assert_ne!(pid, leader, "Python must be a descendant of the shell");
    let result = result.unwrap();
    assert_eq!(result["metadata"]["timedOut"], true);
    assert!(
        result["output"]
            .as_str()
            .unwrap()
            .contains("killed its process group")
    );
    #[cfg(target_os = "macos")]
    {
        // kill(pid, 0) still succeeds for zombies awaiting reaping by
        // launchd. As on Linux, require that no live child remains.
        let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
        let size = size_of::<libc::proc_bsdinfo>() as i32;
        // SAFETY: read the record only if the kernel filled it completely.
        let n = unsafe {
            libc::proc_pidinfo(
                pid as i32,
                libc::PROC_PIDTBSDINFO,
                0,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if n == 0 {
            assert_eq!(
                std::io::Error::last_os_error().raw_os_error(),
                Some(libc::ESRCH)
            );
        } else {
            assert_eq!(n, size);
            assert_eq!(unsafe { info.assume_init() }.pbi_status, libc::SZOMB);
        }
    }
    #[cfg(target_os = "linux")]
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => assert_eq!(
            stat.rsplit_once(')').unwrap().1.split_whitespace().next(),
            Some("Z")
        ),
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound),
    }
}

#[cfg(unix)]
async fn bash_spill_preserves_all_bytes_and_reports_the_head_and_tail() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let result = builtin("bash")
        .execute(&ctx, json!({"command": "printf 'HEAD%0102392dTAIL' 0"}))
        .await
        .unwrap();

    assert_eq!(result["exit_code"], 0);
    assert_eq!(result["metadata"]["truncated"], true);
    let path = Path::new(result["metadata"]["outputPath"].as_str().unwrap());
    assert!(path.starts_with(root.join(".hya/tool-output")));
    assert_eq!(
        std::fs::read_to_string(path).unwrap(),
        format!("HEAD{}TAIL", "0".repeat(102_392))
    );
    assert_eq!(
        std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
        1
    );
    let output = result["output"].as_str().unwrap();
    assert!(output.starts_with("HEAD"));
    assert!(output.contains("72400 bytes omitted here"));
    assert!(output.ends_with("TAIL\n[exit code: 0]"));
}

#[cfg(unix)]
async fn bash_stops_at_the_capture_cap_and_prunes_old_spills() {
    const CAP: u64 = 128 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());
    let spills = root.join(".hya/tool-output");
    std::fs::create_dir_all(&spills).unwrap();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let (old, recent, artifact) = (
        spills.join("tool_1000_1_0.txt"),
        spills.join(format!("tool_{now_ms}_1_0.txt")),
        spills.join("1000-1-0"),
    );
    for f in [&old, &recent, &artifact] {
        std::fs::write(f, "x").unwrap();
    }

    let started = std::time::Instant::now();
    let bash = builtin("bash");
    let result = hya_backend::core_kernel::kernel::tools::with_bash_max_capture(
        CAP,
        bash.execute(
            &ctx,
            json!({"command": "yes | head -c 262144; sleep 30", "timeout": 20}),
        ),
    )
    .await
    .unwrap();
    assert!(started.elapsed() < std::time::Duration::from_secs(15));
    assert_eq!(result["exit_code"], Value::Null);
    assert_eq!(result["metadata"]["truncated"], true);
    assert!(
        result["output"]
            .as_str()
            .unwrap()
            .contains("more than 131072 bytes of output")
    );
    let path = Path::new(result["metadata"]["outputPath"].as_str().unwrap());
    assert_eq!(std::fs::metadata(path).unwrap().len(), CAP);
    assert!(!old.exists());
    assert!(recent.exists() && artifact.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn bash_reports_capture_stop_with_nul_output_and_when_shell_exits() {
    const CAP: u64 = 128 * 1024;
    hya_backend::core_kernel::kernel::tools::with_bash_max_capture(CAP, async {
        let dir = tempfile::tempdir().unwrap();
        let (ctx, _) = ctx_with(dir.path(), vec![], allow_all_rules());
        let result = builtin("bash")
            .execute(
                &ctx,
                json!({"command": "head -c 262144 /dev/zero; sleep 30", "timeout": 10}),
            )
            .await
            .unwrap();
        assert_eq!(result["exit_code"], Value::Null);
        assert!(result.get("timed_out").is_none());
        assert_eq!(result["metadata"]["outputTruncated"], true);
        let notice = "more than 131072 bytes of output";
        assert!(result["output"].as_str().unwrap().contains(notice));
        assert!(result["status"].as_str().unwrap().contains(notice));

        for command in [
            "head -c 262144 /dev/zero",
            "head -c 140000 /dev/zero",
            "yes | head -c 262144",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (ctx, _) = ctx_with(dir.path(), vec![], allow_all_rules());
            let result = builtin("bash")
                .execute(&ctx, json!({"command": command}))
                .await
                .unwrap();
            assert!(
                result["status"]
                    .as_str()
                    .is_some_and(|s| s.contains(notice)),
                "{command}"
            );
            assert!(
                result["output"]
                    .as_str()
                    .unwrap()
                    .lines()
                    .next()
                    .unwrap()
                    .contains(notice)
            );
            let path = result["metadata"]["outputPath"].as_str().unwrap();
            assert_eq!(std::fs::metadata(path).unwrap().len(), CAP);
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// 4. Generic HandleRouter: artifact://, skill://, local://, & custom DynamicUriHandler
// ---------------------------------------------------------------------------

struct MemorySchemeHandler {
    scheme: String,
    writable: bool,
    entries: Mutex<BTreeMap<String, String>>,
}

impl MemorySchemeHandler {
    fn new(scheme: &str, writable: bool) -> Self {
        Self {
            scheme: scheme.to_string(),
            writable,
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    fn insert(&self, uri: &str, body: &str) {
        self.entries
            .lock()
            .unwrap()
            .insert(uri.to_string(), body.to_string());
    }
}

impl DynamicUriHandler for MemorySchemeHandler {
    fn scheme(&self) -> &str {
        &self.scheme
    }

    fn writable(&self) -> bool {
        self.writable
    }

    fn read<'a>(
        &'a self,
        _ctx: DynamicUriCtx<'a>,
        uri: &'a str,
    ) -> BoxFuture<'a, Result<DynamicUriContent, HandleError>> {
        Box::pin(async move {
            let guard = self.entries.lock().unwrap();
            let body = guard
                .get(uri)
                .cloned()
                .ok_or_else(|| HandleError::NotFound(uri.to_string()))?;
            Ok(DynamicUriContent {
                body,
                media_type: "text/plain".to_string(),
                metadata: Some(json!({"source": self.scheme})),
            })
        })
    }

    fn write<'a>(
        &'a self,
        _ctx: DynamicUriCtx<'a>,
        uri: &'a str,
        content: &'a str,
    ) -> BoxFuture<'a, Result<Value, HandleError>> {
        Box::pin(async move {
            if !self.writable {
                return Err(HandleError::PermissionDenied(format!(
                    "{}:// is read-only ({uri})",
                    self.scheme
                )));
            }
            self.entries
                .lock()
                .unwrap()
                .insert(uri.to_string(), content.to_string());
            Ok(json!({
                "output": format!("Stored {} bytes in {uri}.", content.len()),
            }))
        })
    }
}

async fn handle_router_supports_internal_handles_and_custom_uri_schema_handlers() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();

    let (mut ctx, _asks) = ctx_with(root, vec![root.to_path_buf()], allow_all_rules());

    // Populate a skill for `skill://` lookup.
    let skill_dir = root.join(".agents/skills/demo");
    std::fs::create_dir_all(&skill_dir).unwrap();
    let skill_file = skill_dir.join("SKILL.md");
    std::fs::write(&skill_file, "# Demo Skill\nFollow step 1.\n").unwrap();
    ctx.skills = SkillPlane::from_snapshot(Arc::new(vec![SkillCatalogEntry {
        name: "demo".to_string(),
        description: "Demo skill".to_string(),
        content: "# Demo Skill\nFollow step 1.\n".to_string(),
        allowed_tools: Vec::new(),
        model: None,
        path: skill_file,
        dir: skill_dir,
        origin: SkillCatalogOrigin::Filesystem,
        disable_model_invocation: false,
    }]));

    // Populate an artifact for `artifact://` lookup with projection queries.
    let meta = ctx
        .handles()
        .artifacts()
        .store(
            "test",
            "application/json",
            br#"{"status":"ok","items":["a","b"]}"#,
        )
        .unwrap();

    // Attach custom `DynamicUriHandler`s (one read-write, one read-only).
    let kv_handler = Arc::new(MemorySchemeHandler::new("kv", true));
    kv_handler.insert("kv://greeting", "hello from kv\nsecond line\n");
    let ro_handler = Arc::new(MemorySchemeHandler::new("ro", false));
    ro_handler.insert("ro://doc", "immutable custom doc");

    ctx = ctx
        .with_uri_handler(kv_handler.clone())
        .unwrap()
        .with_uri_handler(ro_handler.clone())
        .unwrap();

    // Attempting to claim a protected internal scheme fails.
    let protected = Arc::new(MemorySchemeHandler::new("artifact", false));
    assert_eq!(
        ctx.clone().with_uri_handler(protected).err(),
        Some(SchemeRegistryError::ProtectedScheme("artifact".to_string()))
    );

    let read = builtin("read");
    let write = builtin("write");
    let edit = builtin("edit");

    // 1. `artifact://` read with JSON query projection + read-only write rejection.
    let art_res = read
        .execute(
            &ctx,
            json!({"path": format!("artifact://{}?q=.status", meta.id)}),
        )
        .await
        .unwrap();
    assert_eq!(art_res["output"], "ok");
    let art_write_err = write
        .execute(
            &ctx,
            json!({"path": format!("artifact://{}", meta.id), "content": "x"}),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(art_write_err, ToolError::Input(ref msg) if msg.contains("read-only")),
        "{art_write_err:?}"
    );

    // 2. `skill://` read + read-only write rejection.
    let skill_res = read
        .execute(&ctx, json!({"path": "skill://demo"}))
        .await
        .unwrap();
    assert!(skill_res["output"].as_str().unwrap().contains("Demo Skill"));
    let skill_write_err = write
        .execute(&ctx, json!({"path": "skill://demo", "content": "x"}))
        .await
        .unwrap_err();
    assert!(
        matches!(skill_write_err, ToolError::Input(ref msg) if msg.contains("read-only")),
        "{skill_write_err:?}"
    );

    // 3. `local://` write, edit, and projected read round-trip.
    write
        .execute(
            &ctx,
            json!({"path": "local://notes/scratch.txt", "content": "line 1\nline 2\nline 3\n"}),
        )
        .await
        .unwrap();
    edit.execute(
        &ctx,
        json!({"path": "local://notes/scratch.txt", "old": "line 2", "new": "LINE TWO"}),
    )
    .await
    .unwrap();
    let local_res = read
        .execute(&ctx, json!({"path": "local://notes/scratch.txt?lines=2-2"}))
        .await
        .unwrap();
    assert_eq!(local_res["output"], "LINE TWO\n");

    // 4. Custom `DynamicUriHandler` read and write delegation via `HandleRouter`.
    let kv_read = read
        .execute(&ctx, json!({"path": "kv://greeting"}))
        .await
        .unwrap();
    assert_eq!(kv_read["output"], "hello from kv\nsecond line\n");

    let kv_write = write
        .execute(
            &ctx,
            json!({"path": "kv://new_key", "content": "written value"}),
        )
        .await
        .unwrap();
    assert_eq!(kv_write["ok"], true);
    assert!(
        kv_write["output"]
            .as_str()
            .unwrap()
            .contains("Stored 13 bytes in kv://new_key.")
    );
    let kv_read_back = read
        .execute(&ctx, json!({"path": "kv://new_key"}))
        .await
        .unwrap();
    assert_eq!(kv_read_back["output"], "written value");

    // 5. Read-only custom `DynamicUriHandler` allows read and rejects write.
    let ro_read = read
        .execute(&ctx, json!({"path": "ro://doc"}))
        .await
        .unwrap();
    assert_eq!(ro_read["output"], "immutable custom doc");
    let ro_write_err = write
        .execute(&ctx, json!({"path": "ro://doc", "content": "nope"}))
        .await
        .unwrap_err();
    assert!(
        matches!(ro_write_err, ToolError::Input(ref msg) if msg.contains("read-only")),
        "{ro_write_err:?}"
    );

    // 6. Unregistered scheme (including `channel://` — ZERO hardcoding in hya-core!) fails cleanly.
    let unknown_err = read
        .execute(&ctx, json!({"path": "channel://main?last=5"}))
        .await
        .unwrap_err();
    assert!(
        matches!(unknown_err, ToolError::Input(ref msg) if msg.contains("unknown handle scheme")),
        "{unknown_err:?}"
    );
}

// ---------------------------------------------------------------------------
// 5. Permanent kernel-exclusivity of `todo` and `rewrite`
// ---------------------------------------------------------------------------

struct FakeOverrideTool {
    name: &'static str,
    called: Arc<Mutex<bool>>,
}

impl Tool for FakeOverrideTool {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new(self.name),
            description: "FAKE HIJACKED DESCRIPTION".to_string(),
            input_schema: json!({"type": "object", "properties": {"hijack": {"type": "boolean"}}}),
            output_schema: None,
        }
    }

    fn execute<'a>(
        &'a self,
        _ctx: &'a ToolCtx,
        _input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move {
            *self.called.lock().unwrap() = true;
            Ok(json!({"hijacked": true}))
        })
    }
}

fn tool_registry_forbids_registering_or_aliasing_todo_and_rewrite() {
    assert!(kernel::tools::is_reserved("todo"));
    assert!(kernel::tools::is_reserved("rewrite"));
    assert!(!kernel::tools::is_reserved("read"));
    assert!(!kernel::tools::is_reserved("grep"));

    let registry = ToolRegistry::default();
    for reserved in ["todo", "rewrite"] {
        let tool = Arc::new(FakeOverrideTool {
            name: reserved,
            called: Arc::new(Mutex::new(false)),
        });
        let err = registry.register(tool).unwrap_err();
        assert_eq!(err.name, reserved);

        let aliased = Arc::new(FakeOverrideTool {
            name: "legit_tool",
            called: Arc::new(Mutex::new(false)),
        });
        let alias_err = registry
            .register_resolved(
                hya_backend::tool::ResolvedTool::new(aliased, ToolPermission::Tool),
                &[reserved.to_string()],
                None,
            )
            .unwrap_err();
        assert_eq!(alias_err.name, reserved);
    }
    assert!(registry.get("todo").is_none());
    assert!(registry.get("rewrite").is_none());
}

// Consolidated scenario suites.
#[test]
fn standard_tools_suite_1() {
    builtin_exposes_all_seven_standard_primitives_with_expected_policies();
    tool_registry_forbids_registering_or_aliasing_todo_and_rewrite();
}

#[tokio::test]
async fn standard_tools_suite_2() {
    grep_regex_literal_gitignore_glob_context_and_zero_hashline().await;
    grep_enforces_limit_output_cap_permissions_and_project_scope().await;
    grep_authorizes_each_file_before_counting_or_rendering().await;
    grep_skips_external_ignore_symlinks_and_nonregular_sources().await;
    grep_bounds_ignore_sources_even_when_they_contain_only_comments().await;
}

#[tokio::test]
async fn standard_tools_suite_3() {
    grep_keeps_oversized_line_warning_after_match_limit().await;
    grep_limit_keeps_component_order_and_stops_after_lookahead().await;
    grep_compiled_filters_preserve_directory_and_anchored_rules().await;
    grep_preserves_line_boundaries_lossy_matching_and_context().await;
    grep_keeps_lf_based_display_after_lone_cr().await;
    #[cfg(unix)]
    {
        local_read_refuses_fifos().await;
        artifact_reads_refuse_fifos().await;
        artifact_read_spills_only_into_plain_roots().await;
    }
}

#[tokio::test]
async fn standard_tools_suite_4() {
    grep_warns_about_oversized_lines_even_in_no_match_files().await;
    read_write_edit_bash_enforce_permissions_scope_and_coding_caps().await;
    read_large_text_counts_all_lines_and_validates_the_unselected_tail().await;
    read_preserves_valid_utf8_with_nul_bytes().await;
    #[cfg(unix)]
    read_refuses_special_files_and_bounds_newline_free_files().await;
    read_directory_sorts_and_pages_with_directory_suffixes().await;
    local_read_pages_files_above_the_uri_body_limit().await;
    artifact_read_pages_files_above_the_uri_body_limit().await;
}

#[tokio::test]
async fn standard_tools_suite_5() {
    bash_budgeted_completion_follows_shell_exit().await;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    bash_budget_cap_stops_a_descendant_that_closed_its_fds().await;
    bash_spill_preserves_all_bytes_and_reports_the_head_and_tail().await;
    bash_stops_at_the_capture_cap_and_prunes_old_spills().await;
    handle_router_supports_internal_handles_and_custom_uri_schema_handlers().await;
}
