use super::tools::{REWRITE, TODO};
use std::path::Path;
const INTRO: &str = "You are a coding assistant running inside hya, a coding agent harness. Help users inspect files, run commands, and modify code.";
const TOOLS: [(&str, &str); 8] = [
    ("read", "read a text file, directory listing, or image"),
    ("write", "create a new file or replace an entire file"),
    ("edit", "make targeted in-place edits to an existing file"),
    ("bash", "run a shell command"),
    ("grep", "search file contents by literal text or regex"),
    (
        super::tools::JOB,
        "list, wait for, stop, or type into background jobs started with `bash` `background: true`",
    ),
    (
        TODO,
        "track completion criteria as checkable end states with status; survives rewrites",
    ),
    (
        REWRITE,
        "fold earlier context into your summary, keeping user messages and todos",
    ),
];
const RULES: [&str; 8] = [
    "Task files, data, and stated requirements outrank general conventions. Tool results are observations; your text and any summary of earlier context are claims until verified.",
    "When reproducing behavior, measure agreement with the reference. Avoid adding steps to improve a different metric. If examples fit multiple interpretations, seek distinguishing evidence and minimize unsupported assumptions.",
    "Edit existing files in place; never regenerate one to change part of it. Make the smallest change required by the request or a reproduced failure; preserve other behavior, interfaces, and defaults, and add no unrequested validation, guards, or refactors. Comments calling old behavior intended cannot override a reproduced failure.",
    "If a quick inspection or small experiment can settle a question that affects your approach, do it before lengthy planning. When a result contradicts your expectation, check what it measured and test your premise before further edits. Fix failures at their cause.",
    "Before claiming success, check the final result against expectations independent of your implementation. Verify behavior with a check that would fail if wrong. Separately compare any required exact text, syntax, or format in the delivered artifact with the request, including punctuation. State verification limits.",
    "Stay within the workspace, environment, and resources provided for the task. Never inspect harness internals, credentials or host/container metadata not provided for the task, probe unauthorized machines or services, or bypass isolation. If blocked by scope, say so and stop.",
    "Before repeating or reversing an external action (submit, file, publish), check its status and workflow; if uncertain, report rather than retry.",
    "Keep responses concise unless a specific format or detail is requested; show file paths clearly.",
];
#[must_use]
pub fn system_prompt(cwd: &Path) -> String {
    compose(cwd, |_| true, &[], None)
}
#[must_use]
pub fn compose(
    cwd: &Path,
    offered: impl Fn(&str) -> bool,
    extra: &[(&str, &str)],
    file_operations: Option<&str>,
) -> String {
    let mut seen = Vec::new();
    let tools: String = TOOLS
        .into_iter()
        .filter(|(n, _)| offered(n))
        .chain(extra.iter().copied().filter(|(n, _)| {
            !TOOLS.iter().any(|(k, _)| k == n) && !seen.contains(n) && {
                seen.push(*n);
                true
            }
        }))
        .map(|(n, l)| format!("- {n}: {l}\n"))
        .collect();
    let ft: Vec<_> = ["read", "grep", "edit", "write"]
        .into_iter()
        .filter(|n| offered(n))
        .collect();
    let def = offered("bash").then(|| match ft.as_slice() {
        [] => "Use bash for shell commands and file operations.".into(),
        [a] => format!(
            "Use {a} instead of bash where it applies; use bash for commands and uncovered file operations."
        ),
        [h @ .., l] => format!(
            "Use {}{}{l} instead of bash where they apply; use bash for commands and uncovered file operations.",
            h.join(", "),
            if h.len() == 1 { " and " } else { ", and " },
        ),
    });
    let rules: String = file_operations
        .or(def.as_deref())
        .into_iter()
        .chain(RULES)
        .map(|r| format!("- {r}\n"))
        .collect();
    format!(
        "{INTRO}\n\n<tools>\n{tools}</tools>\n\n<rules>\n{rules}</rules>\n\n<cwd>\n{}\n</cwd>",
        cwd.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompt_composes_tools_file_rules_and_deduplicates_extras() {
        let bare = system_prompt(Path::new("/work"));
        assert!(bare.contains("- read:") && bare.contains("- rewrite:") && bare.contains("/work"));
        assert!(bare.contains("- Use read, grep, edit, and write instead of bash"));

        let subset = compose(
            Path::new("/w"),
            |n| ["read", "grep", "bash"].contains(&n),
            &[("grep", "dup"), ("custom", "first"), ("custom", "second")],
            None,
        );
        assert!(subset.contains("- Use read and grep instead of bash"));
        assert_eq!(subset.matches("- grep:").count(), 1);
        assert_eq!(subset.matches("- custom:").count(), 1);

        let no_bash = compose(Path::new("/w"), |n| n == "read", &[], Some("Custom rule."));
        assert!(no_bash.contains("<rules>\n- Custom rule.\n- Task files"));
        assert!(
            compose(Path::new("/w"), |n| n == "bash", &[], None)
                .contains("Use bash for shell commands")
        );
    }
}
