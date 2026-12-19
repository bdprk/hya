//! Synchronous working-tree adapters. Projects handles policy and dispatches
//! these operations to blocking workers before calling the adapter.
use super::control::ApiError;
use hya_api::error::Code;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

pub struct Status {
    pub branch: String,
    pub head: String,
    pub files: Vec<FileChange>,
}

pub struct FileChange {
    pub path: String,
    pub status: Change,
}

pub enum Change {
    Added,
    Modified,
    Deleted,
}

/// A host can supply a different view of its working trees. Unimplemented
/// operations report unavailability without falling back to a local process.
pub trait VersionControl: Send + Sync + 'static {
    fn init_git(&self, _root: &Path) -> Result<bool, ApiError> {
        Err(ApiError::unavailable("git initialization is unavailable"))
    }
    fn status(&self, _workdir: &Path) -> Result<Status, ApiError> {
        Err(ApiError::unavailable("VCS status is unavailable"))
    }
    fn diff(&self, _workdir: &Path, _paths: &[String]) -> Result<String, ApiError> {
        Err(ApiError::unavailable("VCS diff is unavailable"))
    }
    fn apply_patch(&self, _workdir: &Path, _patch: &str) -> Result<(), ApiError> {
        Err(ApiError::unavailable("applying patches is unavailable"))
    }
}

/// The standard local implementation.
pub struct Git;

/// Host-side git with hooks, optional index writes, and remote transfers disabled.
fn git_cmd(w: &Path) -> Command {
    let mut c = Command::new("git");
    c.args([
        "-c",
        "core.fsmonitor=false",
        "-c",
        "core.hooksPath=/dev/null",
        // Inline submodule diffs omit --no-ext-diff and --no-textconv.
        "-c",
        "diff.submodule=short",
        // Git diff can refresh the index even with optional locks disabled.
        "-c",
        "diff.autoRefreshIndex=false",
        "-C",
    ])
    .arg(w)
    .env("GIT_OPTIONAL_LOCKS", "0")
    .env("GIT_NO_LAZY_FETCH", "1")
    // Older Git needs a nonempty entry that cannot name a remote alias.
    .env("GIT_ALLOW_PROTOCOL", "!");
    c
}
fn git_run(w: &Path, args: &[&str]) -> Result<String, ApiError> {
    let out = git_cmd(w)
        .args(args)
        .output()
        .map_err(|e| ApiError::internal(format!("git spawn failed: {e}")))?;
    if !out.status.success() {
        let d = String::from_utf8_lossy(&out.stderr);
        let d = d.trim();
        return Err(ApiError::internal(if d.is_empty() {
            format!("git {args:?} failed")
        } else {
            format!("git {args:?} failed: {d}")
        }));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}
fn git_is_repo(w: &Path) -> bool {
    w.exists()
        && git_run(w, &["rev-parse", "--is-inside-work-tree"])
            .ok()
            .is_some_and(|s| s.trim() == "true")
}
fn git_status_items(w: &Path, paths: &[String]) -> Result<Vec<(String, String)>, ApiError> {
    let mut args = vec![
        "status",
        "--porcelain=v1",
        "-uall",
        "--no-renames",
        "-z",
        "--",
    ];
    args.extend(paths.iter().map(String::as_str));
    let mut items: Vec<_> = git_run(w, &args)?
        .split('\0')
        .filter(|l| l.len() >= 4)
        .map(|l| (l[3..].to_owned(), l[..2].to_owned()))
        .collect();
    items.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    Ok(items)
}

impl VersionControl for Git {
    fn init_git(&self, root: &Path) -> Result<bool, ApiError> {
        if git_is_repo(root) {
            return Ok(false);
        }
        git_run(root, &["init"]).map(|_| true)
    }

    fn status(&self, w: &Path) -> Result<Status, ApiError> {
        // One scan reports branch, HEAD and changes; --no-ahead-behind skips the upstream walk.
        let out = match git_run(
            w,
            &[
                "status",
                "--porcelain=v2",
                "--branch",
                "--no-ahead-behind",
                "-uall",
                "--no-renames",
                "-z",
                "--",
                ".",
            ],
        ) {
            Ok(out) => out,
            Err(_) if !git_is_repo(w) => {
                return Ok(Status {
                    branch: String::new(),
                    head: String::new(),
                    files: Vec::new(),
                });
            }
            Err(e) => return Err(e),
        };
        let (mut branch, mut head, mut files) = (String::new(), String::new(), Vec::new());
        for rec in out.split('\0') {
            let (code, path) = if let Some(oid) = rec.strip_prefix("# branch.oid ") {
                if oid != "(initial)" {
                    head = oid.to_owned();
                }
                continue;
            } else if let Some(name) = rec.strip_prefix("# branch.head ") {
                if name != "(detached)" {
                    branch = name.to_owned();
                }
                continue;
            } else if let Some(path) = rec.strip_prefix("? ") {
                ("??", path)
            } else if let Some(rest) = rec.strip_prefix("1 ") {
                // XY sub mH mI mW hH hI path
                match rest.splitn(8, ' ').collect::<Vec<_>>()[..] {
                    [xy, _, _, _, _, _, _, path] => (xy, path),
                    _ => continue,
                }
            } else if let Some(rest) = rec.strip_prefix("u ") {
                // XY sub m1 m2 m3 mW h1 h2 h3 path
                match rest.splitn(10, ' ').collect::<Vec<_>>()[..] {
                    [xy, _, _, _, _, _, _, _, _, path] => (xy, path),
                    _ => continue,
                }
            } else {
                continue;
            };
            let status = if code.contains('D') {
                Change::Deleted
            } else if code.contains('A') || code == "??" {
                Change::Added
            } else {
                Change::Modified
            };
            files.push(FileChange {
                path: path.to_owned(),
                status,
            });
        }
        files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok(Status {
            branch,
            head,
            files,
        })
    }

    fn diff(&self, w: &Path, paths: &[String]) -> Result<String, ApiError> {
        Ok(if !git_is_repo(w) {
            String::new()
        } else {
            let dot = [".".to_owned()];
            let specs = if paths.is_empty() { &dot[..] } else { paths };
            let mut chunks = Vec::new();
            if git_run(w, &["rev-parse", "--verify", "HEAD"]).is_ok() {
                let mut args = vec!["diff", "--no-ext-diff", "--no-textconv", "HEAD", "--"];
                args.extend(specs.iter().map(String::as_str));
                let t = git_run(w, &args)?;
                if !t.is_empty() {
                    chunks.push(t);
                }
            }
            for (file, code) in git_status_items(w, specs)? {
                // Lossy decoding mangles a non-UTF-8 name; such a file cannot be named here.
                if code != "??" || w.join(&file).symlink_metadata().is_err() {
                    continue;
                }
                let out = git_cmd(w)
                    .args([
                        "diff",
                        "--no-index",
                        "--no-ext-diff",
                        "--no-textconv",
                        "--",
                        "/dev/null",
                    ])
                    .arg(w.join(&file))
                    .output()
                    .map_err(|e| ApiError::internal(e.to_string()))?;
                if !matches!(out.status.code(), Some(0 | 1)) {
                    return Err(ApiError::internal("git diff --no-index failed"));
                }
                chunks.push(String::from_utf8_lossy(&out.stdout).into_owned());
            }
            chunks.join("\n")
        })
    }

    fn apply_patch(&self, w: &Path, patch: &str) -> Result<(), ApiError> {
        if !git_is_repo(w) {
            return Err(ApiError::invalid_argument(
                "patch cannot be applied: the directory is not a git repository",
            ));
        }
        let applied = (|| -> std::io::Result<bool> {
            let mut child = git_cmd(w)
                .args(["apply", "--whitespace=nowarn"])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()?;
            if let Some(mut stdin) = child.stdin.take() {
                stdin.write_all(patch.as_bytes())?;
            }
            Ok(child.wait_with_output()?.status.success())
        })()
        .unwrap_or(false);
        if applied {
            Ok(())
        } else {
            Err(ApiError::new(
                Code::Conflict,
                "patch cannot be applied to the current working tree",
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git(w: &Path, args: &[&str]) -> anyhow::Result<String> {
        let out = Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@t", "-C"])
            .arg(w)
            .args(args)
            .output()?;
        anyhow::ensure!(out.status.success(), "git {args:?}: {out:?}");
        Ok(String::from_utf8(out.stdout)?.trim().to_owned())
    }

    fn status(w: &Path) -> anyhow::Result<Status> {
        Git.status(w).map_err(|e| anyhow::anyhow!("{e:?}"))
    }

    fn summary(s: &Status) -> Vec<(&str, &str)> {
        s.files
            .iter()
            .map(|f| {
                let c = match f.status {
                    Change::Added => "A",
                    Change::Modified => "M",
                    Change::Deleted => "D",
                };
                (f.path.as_str(), c)
            })
            .collect()
    }

    #[test]
    fn status_reports_branch_head_and_changes_from_one_scan() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let w = dir.path();
        let none = status(w)?;
        assert_eq!(
            (none.branch.as_str(), none.head.as_str(), none.files.len()),
            ("", "", 0)
        );

        git(w, &["init", "-q", "-b", "main"])?;
        std::fs::write(w.join("a b.txt"), "x")?;
        let unborn = status(w)?;
        assert_eq!((unborn.branch.as_str(), unborn.head.as_str()), ("main", ""));
        assert_eq!(summary(&unborn), [("a b.txt", "A")]);

        std::fs::write(w.join("gone"), "x")?;
        git(w, &["add", "."])?;
        git(w, &["commit", "-qm", "init"])?;
        let head = git(w, &["rev-parse", "HEAD"])?;
        std::fs::write(w.join("a b.txt"), "y")?;
        std::fs::remove_file(w.join("gone"))?;
        std::fs::create_dir(w.join("d"))?;
        std::fs::write(w.join("d/new"), "x")?;
        std::fs::write(w.join("staged"), "x")?;
        git(w, &["add", "staged"])?;
        let s = status(w)?;
        assert_eq!(
            (s.branch.as_str(), s.head.as_str()),
            ("main", head.as_str())
        );
        assert_eq!(
            summary(&s),
            [
                ("a b.txt", "M"),
                ("d/new", "A"),
                ("gone", "D"),
                ("staged", "A")
            ]
        );

        git(w, &["checkout", "-q", "--detach"])?;
        let detached = status(w)?;
        assert_eq!(
            (detached.branch.as_str(), detached.head.as_str()),
            ("", head.as_str())
        );
        Ok(())
    }
}
