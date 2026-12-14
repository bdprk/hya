//! How a sign-in flow reaches the person signing in.
//!
//! A flow (a bundle's OAuth or device-code login) decides *what* the person
//! must do; a [`LoginInteraction`] decides *how* they are told and how their
//! answer comes back. The CLI prints to the terminal and reads stdin
//! ([`TerminalLoginInteraction`]); the server hands each step to its client
//! over the API instead, so a GUI can show it.

use std::fmt;
use std::io::{self, Read as _, Write as _};
use std::os::fd::{AsFd as _, AsRawFd as _};
use std::time::Instant;

use futures::future::BoxFuture;
use secrecy::{ExposeSecret as _, SecretString};

use crate::provider::OAuthError;

/// How a sign-in step waits for the person.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoginWait {
    /// The browser comes back to hya's loopback listener by itself.
    Callback,
    /// The flow polls the provider until the person approves (device code).
    Poll,
    /// The person pastes `code#state` or the full callback URL.
    Paste {
        /// Extra instructions from the flow, shown above the paste field.
        prompt: Option<String>,
    },
}

/// One step of a sign-in flow that needs the person.
#[derive(Clone, Debug)]
pub struct LoginPrompt {
    /// The page to open, without secret query parameters.
    pub url: String,
    /// The page to open in a browser on this machine; differs from `url`
    /// only by a secret hint (`id_token_hint`) that must not be shown or
    /// sent elsewhere.
    pub browser_url: Option<SecretString>,
    /// A code the person types on that page (device-code flows).
    pub verification_code: Option<String>,
    /// How the flow waits after showing the page.
    pub wait: LoginWait,
    /// Whether the flow wants the page opened in a browser right away.
    pub open_browser: bool,
}

/// Shows sign-in steps to the person and collects pasted answers.
pub trait LoginInteraction: Send + Sync + fmt::Debug {
    /// Shows one step. For [`LoginWait::Paste`] it resolves to the pasted
    /// text; for the other waits it resolves to `None` once the step is
    /// shown, and the flow then waits on its own.
    ///
    /// * `prompt` - the step.
    /// * `deadline` - when the whole sign-in times out.
    fn prompt<'a>(
        &'a self,
        prompt: LoginPrompt,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<Option<String>, OAuthError>>;
}

/// The CLI's interaction: prints to stderr, opens the system browser, and
/// reads a pasted answer from stdin.
#[derive(Debug, Default, Clone, Copy)]
pub struct TerminalLoginInteraction;

impl LoginInteraction for TerminalLoginInteraction {
    fn prompt<'a>(
        &'a self,
        prompt: LoginPrompt,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<Option<String>, OAuthError>> {
        Box::pin(async move {
            eprintln!("Open {}", prompt.url);
            if let Some(code) = &prompt.verification_code {
                eprintln!("Enter code {code}");
            }
            if prompt.open_browser {
                let target = prompt
                    .browser_url
                    .as_ref()
                    .map_or_else(|| prompt.url.clone(), |u| u.expose_secret().to_owned());
                open_in_browser(target);
            }
            match prompt.wait {
                LoginWait::Callback | LoginWait::Poll => Ok(None),
                LoginWait::Paste { prompt: extra } => {
                    if let Some(extra) = extra {
                        eprintln!("{extra}");
                    }
                    eprint!("Paste code#state or the full callback URL: ");
                    let _ = io::stderr().flush();
                    let input = std::fs::File::from(io::stdin().as_fd().try_clone_to_owned()?);
                    read_line_until(input, deadline).await.map(Some)
                }
            }
        })
    }
}

/// Opens `url` in the system browser without waiting for it.
///
/// * `url` - the page.
fn open_in_browser(url: String) {
    let cmd = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    tokio::spawn(async move {
        // A missing opener is not an error: the URL is printed above.
        let _ = tokio::process::Command::new(cmd)
            .arg(url)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .await;
    });
}

/// Reads one line from `input`, giving up at `deadline`.
///
/// * `input` - a readable descriptor (stdin).
/// * `deadline` - when to stop waiting.
async fn read_line_until(
    mut input: std::fs::File,
    deadline: Instant,
) -> Result<String, OAuthError> {
    tokio::task::spawn_blocking(move || {
        let mut line = Vec::new();
        let mut byte = [0];
        let mut fd = libc::pollfd {
            fd: input.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(OAuthError::Timeout("OAuth login".into()));
            }
            let timeout_ms = i32::try_from(remaining.as_millis().max(1)).unwrap_or(i32::MAX);
            // Poll before each read, including when a pipe supplies only part of a line.
            // The owned file keeps the descriptor valid for the whole poll.
            let ready = unsafe { libc::poll(&mut fd, 1, timeout_ms) };
            if ready == 0 {
                continue;
            }
            if ready < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err.into());
            }
            match input.read(&mut byte) {
                Ok(0) => break,
                Ok(_) if byte[0] == b'\n' => break,
                Ok(_) => line.push(byte[0]),
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                    ) => {}
                Err(err) => return Err(err.into()),
            }
        }
        String::from_utf8(line)
            .map_err(|_| OAuthError::Protocol("authorization input must be UTF-8".into()))
    })
    .await
    .map_err(|e| OAuthError::Protocol(format!("failed reading authorization code: {e}")))?
}
