//! Headless lead continuation loop (`exec`).

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context as _;
use hya_native_v3_wire::domain::{
    FinishReason, MessageId, PartProjection, Projection, Role, SessionId,
};
use tokio_util::sync::CancellationToken;

use crate::core_kernel::CoreError;
use crate::engine::{AdmittedTurn, AgentSpec, SessionEngine};
use crate::tool::deadline::{RunDeadline, Stage};
use crate::tool::host_runtime::{HeadlessRunPhase, TurnStart};

const MAX_IGNORED_NOTICES: u32 = 2;
const MAX_NOTICES_WITHOUT_BUDGET: u32 = 12;
const MAX_ANNOUNCEMENT_CHARS: usize = 400;
const QUOTE_CHARS: usize = 200;
const LEADS: &str = "now let me|now i'll|now i will|now verify|now check|now run|now write|now test|\
    next, let me|next let me|next i'll|let me |i'll now|i will now|i'll start by |i will start by |\
    i'll begin by |i will begin by |i'll first |i will first |first, i'll |first i'll |\
    first, i will |first i will |first, let me |first let me |next i will |next, i'll |\
    next, i will |let's start by |let's begin by |先让我|我先来|我先看|我先查|我先检查|我先读|\
    我先运行|现在我来|现在我|现在来|接下来我|接下来|下面我|我来|我现在|然后我";
const NOT_LEADS: &[&str] = &["let me know", "如需", "如果需要"];

pub(crate) async fn run_headless_lead(
    engine: &SessionEngine,
    session: SessionId,
    agent: &AgentSpec,
    cancel: CancellationToken,
    prompt: String,
) -> anyhow::Result<FinishReason> {
    if let Some(sink) = engine.job_sink() {
        sink.set_auto_wake(false);
    }
    let gate = match crate::tool::deadline::current() {
        Some(_) => absent_request_paths(&prompt),
        None => Vec::new(),
    };
    let Some(prompt) = engine
        .admit_turn(session, TurnStart::Always, &cancel, async {
            engine.admit_user_prompt(session, prompt).await.map(Some)
        })
        .await
        .context("admit prompt")?
    else {
        return Ok(FinishReason::Cancelled);
    };
    if let Some(d) = crate::tool::deadline::current() {
        engine
            .inject_system_message(session, d.opening())
            .await
            .context("announce the time budget")?;
    }
    engine
        .headless_run_lines(session, HeadlessRunPhase::Start)
        .await;
    let finish = run_lead(engine, session, agent, cancel, prompt, &gate).await;
    engine
        .headless_run_lines(session, HeadlessRunPhase::End)
        .await;
    finish.context("run turn")
}

/// Deliver pending notices and wait for the lead's finite jobs until they
/// finish, the run is cancelled, or the budget's final window begins.
async fn await_root_jobs(
    session: SessionId,
    deadline: Option<&RunDeadline>,
    cancel: &CancellationToken,
) -> Option<String> {
    let hub = crate::tool::jobs::hub();
    loop {
        // Check before taking notices so an exit between the two cannot
        // leave a finite job's completion notice behind.
        let running = hub.has_running_finite(session);
        if let Some(n) = hub.take_notices(session).await {
            return Some(n);
        }
        if !running || cancel.is_cancelled() {
            return None;
        }
        let left = deadline.map_or(Duration::from_secs(1), |d| {
            d.remaining().saturating_sub(d.final_window())
        });
        if left.is_zero() {
            return None;
        }
        tokio::select! {
            () = cancel.cancelled() => return None,
            () = hub.changed(left.min(Duration::from_secs(1))) => {}
        }
    }
}

async fn run_lead(
    engine: &SessionEngine,
    session: SessionId,
    agent: &AgentSpec,
    cancel: CancellationToken,
    initial_prompt: AdmittedTurn,
    gate: &[PathBuf],
) -> Result<FinishReason, CoreError> {
    let (mut ignored, mut notices, mut last_notice) = (0u32, 0u32, None::<MessageId>);
    let (mut initial_prompt, mut completion_checked, mut ran_known_tool) =
        (Some(initial_prompt), false, false);
    let deadline = crate::tool::deadline::current();
    loop {
        let finish = engine
            .run_headless_lead_turn(
                session,
                agent,
                cancel.clone(),
                initial_prompt.take(),
                &mut ran_known_tool,
            )
            .await?;
        let stage = deadline.map_or(Stage::Normal, RunDeadline::stage);
        if !matches!(finish, FinishReason::Stop | FinishReason::Length) || stage == Stage::Over {
            return Ok(finish);
        }
        let mut work = engine
            .headless_run_lines(session, HeadlessRunPhase::TurnEnded { finish })
            .await;
        work.extend(missing_deliverables(gate));
        let proj = engine.read_projection_shared(session).await?;
        let narr = narration(&proj, finish).or_else(|| {
            if ran_known_tool || notices != 0 {
                return None;
            }
            let offline = proj
                .session
                .messages
                .iter()
                .rev()
                .find(|m| m.role == Role::Assistant)
                .and_then(|m| m.served_model())
                .is_some_and(|model| model.as_str() == "hya/offline");
            (!offline).then_some(Narration::NoToolRan)
        });
        if work.is_empty()
            && narr.is_none()
            && let Some(n) = await_root_jobs(session, deadline, &cancel).await
        {
            engine.inject_system_message(session, n).await?;
            ignored = 0;
            last_notice = None;
            continue;
        }
        if work.is_empty() && narr.is_none() {
            let has_check = proj.session.messages.iter().any(|m| {
                m.role == Role::System
                    && m.parts.iter().any(|p| {
                        matches!(
                            p,
                            PartProjection::Text { text, .. }
                                if crate::core_kernel::kernel::is_completion_check(text)
                        )
                    })
            });
            if !completion_checked
                && deadline.is_some_and(|d| d.remaining() > 2 * d.final_window())
                && ran_known_tool
                && !has_check
                && !cancel.is_cancelled()
            {
                completion_checked = true;
                engine
                    .inject_system_message(
                        session,
                        crate::core_kernel::kernel::COMPLETION_CHECK.into(),
                    )
                    .await?;
                ignored = 0;
                last_notice = None;
                continue;
            }
            return Ok(finish);
        }
        let mut notices_exhausted = deadline.is_none() && notices >= MAX_NOTICES_WITHOUT_BUDGET;
        if let Some(since) = last_notice {
            ignored = if called_any_tool(&proj, since) {
                0
            } else {
                ignored + 1
            };
            let limit = if stage == Stage::Final {
                1
            } else {
                MAX_IGNORED_NOTICES
            };
            notices_exhausted |= ignored >= limit;
        }
        if notices_exhausted {
            let Some(n) = await_root_jobs(session, deadline, &cancel).await else {
                return Ok(finish);
            };
            engine.inject_system_message(session, n).await?;
            ignored = 0;
            last_notice = None;
            continue;
        }
        notices += 1;
        let time = deadline.and_then(|d| d.take_notice(session).map(|s| d.notice(s, None)));
        let msg = format_notice(time.as_deref(), &work, narr.as_ref());
        drop(proj);
        last_notice = Some(engine.inject_system_message(session, msg).await?);
    }
}

/// Deliverable gate (on with `--time-budget`): absolute paths the request names that
/// do not exist when the run starts. The run does not end while one is still missing.
/// One-segment paths are skipped: in requests they are mostly URL routes (`/health`).
fn absent_request_paths(request: &str) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for (i, _) in request.match_indices('/') {
        if request[..i]
            .chars()
            .next_back()
            .is_some_and(|c| !c.is_whitespace() && !"`'\"(<[".contains(c))
        {
            continue;
        }
        let rest = &request[i..];
        let end = rest
            .find(|c: char| !(c.is_alphanumeric() || "/._-".contains(c)))
            .unwrap_or(rest.len());
        let path = rest[..end].trim_end_matches(['.', '/']);
        if path.matches('/').count() > 1 && !path.contains("//") && !Path::new(path).exists() {
            let path = PathBuf::from(path);
            if !out.contains(&path) {
                out.push(path);
            }
        }
    }
    out
}

fn missing_deliverables(gate: &[PathBuf]) -> Option<String> {
    let missing: Vec<_> = gate
        .iter()
        .filter(|p| !p.exists())
        .map(|p| format!("`{}`", p.display()))
        .collect();
    (!missing.is_empty()).then(|| {
        format!(
            "The request names paths that did not exist when the run started and still do not: \
             {}.\n  → Create each one the request asks for; if the request does not ask for one, \
             say so in your final message.",
            missing.join(", ")
        )
    })
}

#[derive(Debug, PartialEq, Eq)]
enum Narration {
    Truncated,
    Announces(String),
    MalformedToolMarkup(String),
    SpuriousSummary,
    Empty,
    NoToolRan,
}

fn format_notice(time: Option<&str>, work: &[String], narr: Option<&Narration>) -> String {
    let mut out = time.map_or_else(String::new, |t| format!("{t}\n\n"));
    out.push_str("HEADLESS RUN — your turn ended, but the run is not finished:\n");
    for line in work {
        out.push_str(line);
        out.push('\n');
    }
    match narr {
        Some(Narration::Announces(q)) => out.push_str(&format!(
            "Your last message announced a next step without taking it: \"{q}\"\n  → Take that step now with a tool call.\n"
        )),
        Some(Narration::Truncated) => out.push_str(
            "Your last message was cut off at the output limit.\n  → Continue with a tool call.\n",
        ),
        Some(Narration::MalformedToolMarkup(m)) => out.push_str(&format!(
            "Your last message emitted raw tool-call markup ({m}) in plain text instead of a structured tool call, so no tool was executed.\n  → Re-issue the intended tool call now using the tool-calling interface (do not write XML/DSML tags in text).\n"
        )),
        Some(Narration::SpuriousSummary) => out.push_str(
            "Your last message emitted an internal <summary> block instead of executing the next step or delivering a user-facing completion report.\n  → Continue any remaining work with a tool call, or deliver your normal final answer.\n",
        ),
        Some(Narration::Empty) => out.push_str(
            "Your last response was empty: no text and no tool call.\n  → Continue the remaining work with a tool call, or deliver your final answer.\n",
        ),
        Some(Narration::NoToolRan) => out.push_str(
            "No tool has run in this run yet.\n  → If the request needs work, start it now with a tool call.\n",
        ),
        None => {}
    }
    out.push_str("The process exits when a turn ends with none of the above. If the task is complete, say so in one final message and end your turn.");
    out
}

fn narration(proj: &Projection, finish: FinishReason) -> Option<Narration> {
    if finish == FinishReason::Length {
        return Some(Narration::Truncated);
    }
    let msg = proj
        .session
        .messages
        .iter()
        .rev()
        .find(|m| m.role == Role::Assistant)?;
    let parts = &msg.parts[msg.last_step_start.unwrap_or(0)..];
    if parts
        .iter()
        .any(|p| matches!(p, PartProjection::Tool { .. }))
    {
        return None;
    }
    let text = parts
        .iter()
        .filter_map(|p| match p {
            PartProjection::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    if text.trim().is_empty() {
        return Some(Narration::Empty);
    }
    if let Some(m) = malformed_tool_markup(&text) {
        return Some(Narration::MalformedToolMarkup(m));
    }
    if text.trim_end().ends_with("</summary>")
        && text.contains("<analysis>")
        && text.contains("<summary>")
    {
        return Some(Narration::SpuriousSummary);
    }
    announces_next_step(&text).then(|| {
        let p = last_paragraph(text.trim_end());
        let mut q: String = p.chars().take(QUOTE_CHARS).collect();
        if p.chars().count() > QUOTE_CHARS {
            q.push('…');
        }
        Narration::Announces(q)
    })
}

fn malformed_tool_markup(text: &str) -> Option<String> {
    let outside = outside_closed_code(text).to_lowercase();
    if outside.contains("｜dsml｜") {
        return Some("DSML".into());
    }
    let tail: String = outside
        .trim_end()
        .chars()
        .rev()
        .take(400)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    if let Some(m) = ["</invoke>", "</tool_call>", "</function_calls>"]
        .into_iter()
        .find(|m| tail.ends_with(m))
    {
        return Some(m.into());
    }
    if let Some(pre) = tail.strip_suffix("calls>")
        && pre
            .strip_suffix('<')
            .unwrap_or(pre)
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_alphanumeric())
    {
        return Some("calls>".into());
    }
    (outside.contains("<parameter ") && tail.ends_with("</result>"))
        .then(|| "<parameter …></result>".into())
}

fn outside_closed_code(text: &str) -> String {
    let (mut out, mut open, mut off) = (text.to_string(), None, 0);
    for line in text.split_inclusive('\n') {
        let tr = line.trim_start();
        let d = tr.chars().next().unwrap_or(' ');
        if matches!(d, '`' | '~') {
            let w = tr.chars().take_while(|c| *c == d).count();
            if w >= 3 {
                match open {
                    None if d != '`' || !tr[w..].contains('`') => open = Some((off, d, w)),
                    Some((s, f, ow)) if d == f && w >= ow && tr[w..].trim().is_empty() => {
                        let e = off + line.len();
                        out.replace_range(s..e, &" ".repeat(e - s));
                        open = None;
                    }
                    _ => {}
                }
            }
        }
        off += line.len();
    }
    let run_len = |bs: &[u8], i: usize| bs[i..].iter().take_while(|c| **c == b'`').count();
    let (limit, mut at) = (open.map_or(text.len(), |(s, _, _)| s), 0);
    while at < limit {
        if out.as_bytes()[at] != b'`' {
            at += 1;
            continue;
        }
        let w = run_len(&out.as_bytes()[..limit], at);
        let (mut end, mut close) = (at + w, None);
        while end < limit {
            if out.as_bytes()[end] == b'`' {
                let cw = run_len(&out.as_bytes()[..limit], end);
                if cw == w {
                    close = Some(end + w);
                    break;
                }
                end += cw;
            } else {
                end += 1;
            }
        }
        if let Some(e) = close {
            out.replace_range(at..e, &" ".repeat(e - at));
            at = e;
        } else {
            at += w;
        }
    }
    out
}

fn announces_next_step(text: &str) -> bool {
    let p = last_paragraph(text.trim_end());
    if p.ends_with(':') || p.ends_with('：') {
        return true;
    }
    let Some(sent) = (p.chars().count() <= MAX_ANNOUNCEMENT_CHARS)
        .then(|| last_sentence(p))
        .flatten()
    else {
        return false;
    };
    sent.split("**")
        .flat_map(|part| {
            std::iter::once(part).chain(
                part.match_indices(['，', ',', '；', ';', '…', '—'])
                    .map(|(i, d)| &part[i + d.len()..]),
            )
        })
        .any(|c| {
            let c = c.trim_start().to_lowercase().replace('\u{2019}', "'");
            LEADS.split('|').any(|l| c.starts_with(l))
                && !NOT_LEADS.iter().any(|n| c.starts_with(n))
        })
}

fn last_paragraph(text: &str) -> &str {
    text.rsplit("\n\n")
        .map(str::trim)
        .find(|p| {
            !p.is_empty()
                && !p
                    .chars()
                    .all(|c| c.is_whitespace() || matches!(c, '-' | '_' | '*' | '─' | '━'))
        })
        .unwrap_or("")
}

fn last_sentence(p: &str) -> Option<&str> {
    let (mut out, mut start, mut chars) = (Vec::new(), 0, p.char_indices().peekable());
    while let Some((i, c)) = chars.next() {
        let is_end = matches!(c, '。' | '！' | '？')
            || (matches!(c, '.' | '!' | '?')
                && chars.peek().is_none_or(|(_, n)| n.is_whitespace()));
        if is_end {
            let next = i + c.len_utf8();
            out.push(&p[start..next]);
            start = next;
        }
    }
    out.push(&p[start..]);
    out.into_iter().rev().map(str::trim).find(|s| {
        !s.trim_end_matches(['.', '!', '?', '。', '！', '？'])
            .is_empty()
    })
}

fn called_any_tool(proj: &Projection, since: MessageId) -> bool {
    let msgs = &proj.session.messages;
    msgs.iter().position(|m| m.id == since).is_some_and(|i| {
        msgs[i + 1..].iter().any(|m| {
            m.parts
                .iter()
                .any(|p| matches!(p, PartProjection::Tool { .. }))
        })
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn announces_and_malformed_markup_detection() {
        assert!(announces_next_step(
            "All edits are in, **now let me** run the checks."
        ));
        assert!(announces_next_step("下一步："));
        assert!(!announces_next_step(
            "Done. Let me know if you need anything else."
        ));
        assert_eq!(
            malformed_tool_markup("<invoke name=\"x\"></invoke>").as_deref(),
            Some("</invoke>")
        );
        assert_eq!(
            malformed_tool_markup("```xml\n</invoke>\n```\nAll good."),
            None
        );
    }

    #[test]
    fn no_tool_notice_has_no_time_header_and_allows_completion() {
        let notice = format_notice(None, &[], Some(&Narration::NoToolRan));
        assert!(notice.starts_with("HEADLESS RUN — your turn ended"));
        assert!(notice.contains("No tool has run in this run yet."));
        assert!(notice.ends_with("say so in one final message and end your turn."));
    }

    #[test]
    fn deliverable_gate_tracks_request_paths_absent_at_start() {
        let dir = tempfile::tempdir().unwrap();
        let (have, out) = (dir.path().join("in.xml"), dir.path().join("out.xml"));
        std::fs::write(&have, "").unwrap();
        let (have, out) = (have.display(), out.display());
        let gate = absent_request_paths(&format!(
            "Tune {have} and save it as {out}. Then write `{out}/` (see \
             https://example.com{out}), serve /health and keep rel{out} too."
        ));
        assert_eq!(gate, [PathBuf::from(out.to_string())]);
        let line = missing_deliverables(&gate).unwrap();
        assert!(line.contains(&format!("`{out}`")), "{line}");
        std::fs::write(out.to_string(), "").unwrap();
        assert_eq!(missing_deliverables(&gate), None);
    }

    #[tokio::test(start_paused = true)]
    async fn finite_job_wait_uses_final_window_or_waits_for_completion() {
        use crate::tool::jobs::{NewJob, hub};
        use hya_native_v3_wire::domain::JobEndReason;

        let session = SessionId::new();
        let hub = hub();
        let id = hub.reserve_id(session).unwrap();
        let (finish, done) = tokio::sync::oneshot::channel();
        let dir = tempfile::tempdir().unwrap();
        let output_path = dir.path().join("job.log");
        std::fs::write(&output_path, "done\n").unwrap();
        hub.register(NewJob {
            session,
            root: true,
            service: false,
            id: id.clone(),
            call: None,
            command: "build".into(),
            cwd: dir.path().display().to_string(),
            pgid: 0,
            output_path,
            stop: CancellationToken::new(),
            done,
            sink: None,
            input: None,
            notify: None,
        })
        .await;

        let cancel = CancellationToken::new();
        let budget = RunDeadline::new(tokio::time::Instant::now(), Duration::from_secs(93));
        assert_eq!(await_root_jobs(session, Some(&budget), &cancel).await, None);
        assert_eq!(budget.remaining(), budget.final_window());
        assert!(hub.has_running_finite(session));

        let waiting = await_root_jobs(session, None, &cancel);
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        tokio::time::advance(Duration::from_secs(605)).await;
        assert!(futures::poll!(&mut waiting).is_pending());

        finish.send((Some(0), JobEndReason::Exited)).unwrap();
        let notice = waiting.await.unwrap();
        assert!(notice.contains(&format!("[BACKGROUND JOB {id} FINISHED · exited 0")));
    }
}
