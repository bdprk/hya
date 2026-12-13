//! Standard `bash` tool for `hya-core`.

use super::process_group::{BudgetGroup, CaptureSummary, GroupOutcome};
use super::pty::Pty;
use super::{args, cap, check_cancel, ensure, resolve, workdir_normalized};
use crate::tool::jobs;
use crate::tool::{Action, Resource, ToolCtx, ToolError, deadline, path::display_path};
use serde::Deserialize;
use serde_json::{Value, json};
use std::ffi::{CStr, CString};
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::{self, Read as _, Seek as _, SeekFrom};
use std::os::fd::{AsRawFd as _, FromRawFd as _};
use std::os::unix::{
    fs::{OpenOptionsExt as _, PermissionsExt as _},
    process::ExitStatusExt as _,
};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{
    LazyLock,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::process::Command;

pub(super) const DEFAULT_TIMEOUT_SECS: u64 = 120;
const MAX_OUT: u64 = 12_000;
const HEAD_OUT: u64 = 4_000;
const TAIL_OUT: u64 = MAX_OUT - HEAD_OUT;
/// Foreground output kept on disk; a command that writes more is stopped.
const MAX_CAPTURE: u64 = 64 << 20;
/// Spill files older than this are removed when a new one is written.
const SPILL_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);
static SHELL: LazyLock<PathBuf> = LazyLock::new(|| {
    std::env::var_os("PATH")
        .and_then(|p| {
            std::env::split_paths(&p)
                .map(|d| d.join("bash"))
                .find(|b| b.is_file())
        })
        .unwrap_or_else(|| PathBuf::from("sh"))
});
static NEXT_SPILL: AtomicU64 = AtomicU64::new(0);
tokio::task_local! { static TEST_MAX_CAPTURE: u64; }

#[doc(hidden)]
pub async fn with_bash_max_capture<T, F: std::future::Future<Output = T>>(limit: u64, fut: F) -> T {
    TEST_MAX_CAPTURE.scope(limit, fut).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Args {
    command: String,
    timeout: Option<u64>,
    cwd: Option<String>,
    #[serde(default)]
    background: bool,
    #[serde(default)]
    service: bool,
    #[serde(default)]
    tty: bool,
    notify: Option<String>,
}

pub(super) async fn exec(ctx: &ToolCtx, input: Value) -> Result<Value, ToolError> {
    check_cancel(ctx)?;
    let Args {
        command,
        timeout,
        cwd: req_cwd,
        background,
        service,
        tty,
        notify,
    } = args(input)?;
    // An empty `notify` means none: models that fill every tool property send
    // `"notify": ""` with a foreground command.
    let notify = notify.filter(|n| !n.is_empty());
    ensure!(
        timeout.is_none_or(|s| (1..=86_400).contains(&s)),
        "timeout must be between 1 and 86400 seconds"
    );
    ensure!(
        background || (!tty && notify.is_none()),
        "`tty` and `notify` apply only with `background: true`"
    );
    ensure!(
        background || !service,
        "`service` requires `background: true`"
    );
    ensure!(
        !service || !tty,
        "`tty` cannot be combined with `service: true`"
    );
    ensure!(
        !service || timeout.is_none(),
        "`timeout` cannot be combined with `service: true`"
    );
    let notify = match notify.as_deref() {
        Some(n) => Some(
            regex::RegexBuilder::new(n)
                .size_limit(1 << 20)
                .build()
                .map_err(|e| ToolError::Input(format!("invalid `notify` regex: {e}")))?,
        ),
        None => None,
    };
    tokio::select! {
        biased;
        () = ctx.cancel.cancelled() => return Err(ToolError::Cancelled),
        r = ctx.permission.assert(Action::Bash, Resource::Command(command.clone())) => r?,
    }
    check_cancel(ctx)?;
    let wd = workdir_normalized(&ctx.workdir);
    let cwd = req_cwd
        .as_deref()
        .map_or_else(|| wd.clone(), |p| resolve(&ctx.workdir, p));
    let cwd_s = display_path(&cwd);
    let requested = Duration::from_secs(timeout.unwrap_or(DEFAULT_TIMEOUT_SECS));
    let dl = deadline::current();
    let limit = match dl {
        Some(d) => {
            let bcap = (d.budget() / 5) * if timeout.is_some() { 2 } else { 1 };
            let (c, _) = d.cap(Some(requested.min(bcap)));
            c.min(d.remaining())
        }
        None => requested,
    };
    if limit.is_zero() {
        let note = "The command was not started: the run's time budget has no time left.";
        return cap(
            json!({"title": command, "exit_code": null, "output": format!("[not started: {note}]"), "timed_out": note, "metadata": {"timedOut": true, "cwd": cwd_s, "truncated": false}}),
        );
    }
    if background {
        let opts = Background {
            service,
            timeout,
            tty,
            notify,
        };
        return start_background(ctx, command, &cwd, &wd, opts, dl).await;
    }
    let mut proc = Command::new(SHELL.as_path());
    proc.arg("-c")
        .arg(&command)
        .current_dir(&cwd)
        .env("PYTHONUNBUFFERED", "1")
        .stdin(Stdio::null());
    let cancel = ctx.cancel.child_token();
    let guard = cancel.clone().drop_guard();
    let max_capture = TEST_MAX_CAPTURE.try_with(|&v| v).unwrap_or(MAX_CAPTURE);
    let (
        outcome,
        CaptureSummary {
            len,
            capped,
            leftover,
        },
        output,
    ) = BudgetGroup::run_foreground(
        proc,
        dl,
        &cancel,
        tokio::time::sleep(limit),
        (Output::Inline(Vec::new()), max_capture),
    )
    .await?;
    let (mut output, spilled) = match output {
        Output::Inline(bytes) => (String::from_utf8_lossy(&bytes).into_owned(), None),
        Output::Spill(tmp, file) => tokio::task::spawn_blocking(move || {
            drop(file);
            let path = tmp.path().join("output");
            let sp = spill_output(&path, &wd, len).unwrap_or_else(|_| {
                let _ = tmp.keep();
                path
            });
            Ok::<_, io::Error>((read_output(&sp, len, capped)?, Some(sp)))
        })
        .await
        .map_err(io::Error::other)??,
        _ => unreachable!("foreground Bash owns its captured output"),
    };
    guard.disarm();
    let fmt_out = |mut o: String, st: &str| {
        if !o.is_empty() && !o.ends_with('\n') {
            o.push('\n');
        }
        format!("{o}[{st}]")
    };
    let mut meta = json!({"cwd": cwd_s, "truncated": spilled.is_some()});
    if let Some(sp) = spilled {
        meta["outputPath"] = json!(display_path(&sp));
    }
    let capture_stopped = matches!(outcome, GroupOutcome::CaptureLimit);
    let status = capped.then(|| {
        let mut note = format!(
            "The command wrote more than {max_capture} bytes of output. Only the first {max_capture} bytes were kept."
        );
        let prefix = if capture_stopped {
            note.push_str(" Bash stopped the process group and closed the capture pipe. Redirect large output to a file and search it with `grep`.");
            "stopped: "
        } else {
            ""
        };
        output.insert_str(0, &format!("[{prefix}{note}]\n"));
        note
    });
    let mut result = match outcome {
        GroupOutcome::Finished(st) => {
            let code = json!(st.code().or_else(|| st.signal().map(|s| 128 + s)));
            meta["exit"] = code.clone();
            let mut output = fmt_out(output, &format!("exit code: {code}"));
            if leftover {
                output.push_str("\n[Foreground Bash left processes running. They stop when hya exits. Use `background: true, service: true` for processes that must survive the run.]");
            }
            json!({"title": command, "exit_code": code, "output": output, "metadata": meta})
        }
        GroupOutcome::CaptureLimit => {
            json!({"title": command, "exit_code": null, "output": output, "metadata": meta})
        }
        GroupOutcome::Stopped => {
            let note = if limit < requested {
                format!(
                    "The command timed out after {limit:?} because the run's time budget capped the timeout. Bash killed its process group and closed the capture pipe."
                )
            } else {
                format!(
                    "The command timed out after {limit:?}. Bash killed its process group and closed the capture pipe. If the command needs longer, rerun it with a larger explicit `timeout` in seconds."
                )
            };
            meta["timedOut"] = json!(true);
            json!({"title": command, "exit_code": null, "output": fmt_out(output, &format!("stopped: {note}")), "timed_out": note, "metadata": meta})
        }
    };
    if let Some(note) = status {
        result["status"] = json!(note);
    }
    cap(result)
}

struct Background {
    service: bool,
    timeout: Option<u64>,
    tty: bool,
    notify: Option<regex::Regex>,
}

async fn start_background(
    ctx: &ToolCtx,
    command: String,
    cwd: &Path,
    wd: &Path,
    Background {
        service,
        timeout,
        tty,
        notify,
    }: Background,
    dl: Option<&'static deadline::RunDeadline>,
) -> Result<Value, ToolError> {
    let session = ctx.session.ok_or_else(|| {
        ToolError::Input("background jobs need a session; run the command in the foreground".into())
    })?;
    let hub = jobs::hub();
    let id = hub.reserve_id(session).map_err(ToolError::Input)?;
    let (log, file) = {
        let (wd, name) = (wd.to_path_buf(), format!("{id}.log"));
        tokio::task::spawn_blocking(move || open_background_log(&wd, &name))
            .await
            .map_err(io::Error::other)??
    };
    let mut proc = Command::new(SHELL.as_path());
    proc.arg("-c")
        .arg(&command)
        .current_dir(cwd)
        .env("PYTHONUNBUFFERED", "1")
        .env("HYA_JOB_ID", &id);
    let pty = if tty {
        drop(file);
        Some(Pty::attach(&mut proc)?)
    } else {
        if service {
            // SAFETY: setsid is async-signal-safe between fork and exec.
            unsafe {
                proc.pre_exec(|| {
                    cvt(libc::setsid())?;
                    Ok(())
                });
            }
        } else {
            proc.process_group(0);
        }
        proc.stdin(Stdio::null())
            .stdout(file.try_clone()?)
            .stderr(file);
        None
    };
    let stop = tokio_util::sync::CancellationToken::new();
    let lifetime = timeout.map(Duration::from_secs);
    let (pgid, done) = BudgetGroup::spawn_background(proc, dl, stop.clone(), lifetime, service)?;
    let input = pty.map(|p| p.pump(&log)).transpose()?;
    let pattern = notify.as_ref().map(|r| r.as_str().to_owned());
    let cwd_s = display_path(cwd);
    let info = hub
        .register(jobs::NewJob {
            session,
            root: ctx.parent_session.is_none(),
            service,
            id: id.clone(),
            call: Some(ctx.operation.source_tool_call_id()),
            command: command.clone(),
            cwd: cwd_s.clone(),
            pgid,
            output_path: log.clone(),
            stop,
            done,
            sink: ctx.jobs.clone(),
            input,
            notify,
        })
        .await;
    let limit = match lifetime {
        Some(l) => format!("it is stopped after {l:?}"),
        None => "it runs until it exits or is stopped".into(),
    };
    let wake = if service {
        "it survives headless exit; check readiness in a separate foreground call"
    } else if ctx.parent_session.is_none() {
        "a notice with its exit code and last output lines reaches you when it finishes, even after this turn ends"
    } else {
        "a notice with its exit code and last output lines reaches you when it finishes; jobs of a subagent are stopped when its turn ends"
    };
    let lp = display_path(&log);
    let kind = if service { "service" } else { "background" };
    let mut note = format!(
        "[{kind} job {id} started · process group {pgid} · output: {lp}]\nThe command runs in the background and {limit}; {wake}. Do not poll it. Read or grep its output file when you need it, call `job` with op `wait` only when you cannot continue without the result, and `job` with op `stop` when it is no longer needed."
    );
    if let Some(p) = &pattern {
        let _ = write!(
            note,
            "\nOutput lines matching `{p}` also reach you as notices while it runs."
        );
    }
    if tty {
        note.push_str(
            "\nIt runs in a terminal (TERM=dumb); send it keystrokes with `job` op `input`.",
        );
    }
    cap(json!({
        "title": command,
        "exit_code": null,
        "job_id": info.id,
        "output": note,
        "metadata": {"cwd": cwd_s, "truncated": false, "background": true, "jobId": id, "pgid": pgid, "logPath": lp, "tty": tty, "service": service, "notify": pattern},
    }))
}

/// Creates `.hya/jobs/<name>` without following a symlink at any level. When
/// `.hya` or `.hya/jobs` cannot be opened that way, the log goes to a kept
/// owner-only temporary directory instead.
fn open_background_log(wd: &Path, name: &str) -> io::Result<(PathBuf, File)> {
    let jobs = File::open(wd).and_then(|wd| open_dir_at(&open_dir_at(&wd, c".hya")?, c"jobs"));
    let Ok(dir) = jobs else {
        let tmp = private_tempdir("hya-bash-job-")?;
        let path = tmp.path().join(name);
        let file = OpenOptions::new()
            .append(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        let _ = tmp.keep();
        return Ok((path, file));
    };
    let c_name = CString::new(name)?;
    let fd = cvt(unsafe {
        libc::openat(
            dir.as_raw_fd(),
            c_name.as_ptr(),
            libc::O_WRONLY
                | libc::O_APPEND
                | libc::O_CREAT
                | libc::O_EXCL
                | libc::O_NOFOLLOW
                | libc::O_CLOEXEC,
            0o600 as libc::c_uint,
        )
    })?;
    // SAFETY: `fd` was just opened and is owned by nothing else.
    Ok((wd.join(".hya/jobs").join(name), unsafe {
        File::from_raw_fd(fd)
    }))
}

/// Stage output on disk only once a foreground command needs an outputPath.
#[derive(Default)]
pub(super) enum Output {
    Inline(Vec<u8>),
    Spill(tempfile::TempDir, File),
    File(File),
    #[default]
    Discard,
}

impl Output {
    pub(super) fn record(&mut self, bytes: &[u8]) -> io::Result<()> {
        use std::io::Write as _;
        match self {
            Self::Discard => Ok(()),
            Self::File(file) | Self::Spill(_, file) => file.write_all(bytes),
            Self::Inline(buf) if buf.len() + bytes.len() <= MAX_OUT as usize => {
                buf.extend_from_slice(bytes);
                Ok(())
            }
            Self::Inline(buf) => {
                let tmp = private_tempdir("hya-bash-")?;
                let mut file = OpenOptions::new()
                    .append(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(tmp.path().join("output"))?;
                file.write_all(buf)?;
                file.write_all(bytes)?;
                *self = Self::Spill(tmp, file);
                Ok(())
            }
        }
    }
}

/// A temporary directory only its owner can enter, whatever the umask.
fn private_tempdir(prefix: &str) -> io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .prefix(prefix)
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
}

#[test]
fn spills_only_past_the_inline_boundary_and_keeps_the_prefix() -> io::Result<()> {
    let mut output = Output::Inline(Vec::new());
    let mut expected = vec![0xff; MAX_OUT as usize];
    output.record(&expected[..1])?;
    output.record(&expected[1..])?;
    assert!(matches!(&output, Output::Inline(bytes) if bytes == &expected));
    output.record(b"\0")?;
    output.record(b"end")?;
    expected.extend_from_slice(b"\0end");
    let Output::Spill(dir, file) = output else {
        return Err(io::Error::other("expected a spill file"));
    };
    drop(file);
    assert_eq!(std::fs::read(dir.path().join("output"))?, expected);
    Ok(())
}

fn quoted(p: &Path) -> String {
    format!("'{}'", p.display().to_string().replace('\'', r"'\''"))
}

/// `capped`: the command wrote more than the `len` bytes kept.
fn read_output(path: &Path, len: u64, capped: bool) -> io::Result<String> {
    let (mut f, mut buf) = (File::open(path)?, Vec::new());
    debug_assert!(len > MAX_OUT);
    (&mut f).take(HEAD_OUT).read_to_end(&mut buf)?;
    let head = String::from_utf8_lossy(&buf).into_owned();
    buf.clear();
    f.seek(SeekFrom::Start(len - TAIL_OUT))?;
    f.take(TAIL_OUT).read_to_end(&mut buf)?;
    let omitted = len - MAX_OUT;
    Ok(format!(
        "{head}\n[… {omitted} byte{} omitted here. {} {len} bytes are in {}. Search it with `grep`, or print a part with `sed -n` or `tail -c`.]\n{}",
        if omitted == 1 { "" } else { "s" },
        if capped { "The first" } else { "All" },
        quoted(path),
        String::from_utf8_lossy(&buf)
    ))
}

fn spill_output(src: &Path, wd: &Path, len: u64) -> io::Result<PathBuf> {
    // Step through `.hya/tool-output` by descriptor so a symlink at either level
    // cannot redirect the write or the pruning.
    let mut dir = File::open(wd)?;
    for name in [c".hya", c"tool-output"] {
        dir = open_dir_at(&dir, name)?;
    }
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let name = format!(
        "tool_{ms}_{}_{}.txt",
        std::process::id(),
        NEXT_SPILL.fetch_add(1, Ordering::Relaxed)
    );
    let (pub_c, tmp_c) = (
        CString::new(name.as_str())?,
        CString::new(format!(".{name}.tmp"))?,
    );
    let fd = cvt(unsafe {
        libc::openat(
            dir.as_raw_fd(),
            tmp_c.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o600 as libc::c_uint,
        )
    })?;
    // SAFETY: `fd` was just opened and is owned by nothing else.
    let mut dst = unsafe { File::from_raw_fd(fd) };
    if let Err(e) = io::copy(&mut File::open(src)?.take(len), &mut dst).and_then(|_| {
        drop(dst);
        cvt(unsafe {
            libc::renameat(
                dir.as_raw_fd(),
                tmp_c.as_ptr(),
                dir.as_raw_fd(),
                pub_c.as_ptr(),
            )
        })
    }) {
        unsafe { libc::unlinkat(dir.as_raw_fd(), tmp_c.as_ptr(), 0) };
        return Err(e);
    }
    let root = wd.join(".hya/tool-output");
    if let Err(e) = prune_spills(&dir, ms) {
        tracing::warn!("removing old bash output in {}: {e}", root.display());
    }
    Ok(root.join(name))
}

/// Opens directory `name` in `parent`, creating it if missing. Refuses a symlink.
fn open_dir_at(parent: &File, name: &CStr) -> io::Result<File> {
    let open = || {
        cvt(unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        })
    };
    let fd = match open() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if let Err(e) = cvt(unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o777) })
                && e.kind() != io::ErrorKind::AlreadyExists
            {
                return Err(e);
            }
            open()?
        }
        r => r?,
    };
    // SAFETY: `fd` was just opened and is owned by nothing else.
    Ok(unsafe { File::from_raw_fd(fd) })
}

fn cvt(r: libc::c_int) -> io::Result<libc::c_int> {
    if r < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(r)
    }
}

/// Removes `tool_<ms>_*.txt` spill files in `dir` older than `SPILL_RETENTION`.
fn prune_spills(dir: &File, now_ms: u128) -> io::Result<()> {
    let cutoff = now_ms.saturating_sub(SPILL_RETENTION.as_millis());
    let fd = cvt(unsafe { libc::fcntl(dir.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) })?;
    // SAFETY: `fdopendir` takes ownership of `fd`; `closedir` below releases both.
    let stream = unsafe { libc::fdopendir(fd) };
    if stream.is_null() {
        let e = io::Error::last_os_error();
        unsafe { libc::close(fd) };
        return Err(e);
    }
    let mut old = Vec::new();
    loop {
        let entry = unsafe { libc::readdir(stream) };
        if entry.is_null() {
            break;
        }
        // SAFETY: `d_name` is NUL-terminated and valid until the next `readdir`.
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        let ms = name.to_str().ok().and_then(|n| {
            n.strip_prefix("tool_")?
                .strip_suffix(".txt")?
                .split('_')
                .next()?
                .parse::<u128>()
                .ok()
        });
        if ms.is_some_and(|ms| ms < cutoff) {
            old.push(name.to_owned());
        }
    }
    unsafe { libc::closedir(stream) };
    for name in old {
        cvt(unsafe { libc::unlinkat(dir.as_raw_fd(), name.as_ptr(), 0) })?;
    }
    Ok(())
}
