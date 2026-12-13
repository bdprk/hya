//! Interactive provider sign-in driven over the API.
//!
//! The CLI's `hya auth login` talks to the person on its terminal. A GUI
//! client cannot read that terminal, so the server runs the same flow
//! ([`oauth::login`]) with an interaction that publishes each step as data
//! and waits for the client's answer. A client starts a sign-in, polls its
//! state (the API long-polls on a revision number), opens the page itself,
//! and answers a step's form when the flow asks for a pasted code.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::app::oauth::{self, OAuthLoginOptions};
use crate::app::provider_control::ProviderManager;
use crate::app::provider_kinds::ProviderKinds;
use crate::provider::OAuthError;
use crate::provider::login::{LoginInteraction, LoginPrompt, LoginWait};

/// Key of the single field a "paste the code" step asks for.
pub(crate) const CODE_FIELD: &str = "code";

/// How long a sign-in may take from start to finish.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(600);

/// How long a finished sign-in stays readable before it is dropped.
const KEEP_FINISHED: Duration = Duration::from_secs(600);

/// A step the person has to act on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LoginStep {
    /// Page to open, without secret query parameters.
    pub(crate) url: String,
    /// Code to type on that page (device-code flows).
    pub(crate) verification_code: Option<String>,
    /// How the flow waits after showing the page.
    pub(crate) wait: LoginWait,
    /// Whether the flow wants the page opened right away.
    pub(crate) open_browser: bool,
}

/// What a finished sign-in saved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LoginOutcome {
    /// Account id under the provider.
    pub(crate) account: u32,
    /// Endpoint the account uses.
    pub(crate) endpoint: String,
    /// Models listed right after sign-in.
    pub(crate) models: Vec<String>,
}

/// Where a sign-in is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LoginPhase {
    /// The flow is working without the person.
    Working,
    /// Past the cancellation point, including catalog discovery and refresh.
    Saving,
    /// The person has to act on the step.
    Waiting(LoginStep),
    /// Signed in.
    Succeeded(LoginOutcome),
    /// Stopped with an error; nothing was saved.
    Failed(String),
    /// Cancelled; nothing was saved.
    Cancelled,
}

impl LoginPhase {
    /// Whether the sign-in has ended.
    fn finished(&self) -> bool {
        matches!(self, Self::Succeeded(_) | Self::Failed(_) | Self::Cancelled)
    }
}

/// One sign-in's state as a client reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LoginSnapshot {
    /// Sign-in id.
    pub(crate) id: String,
    /// Provider the account is saved under.
    pub(crate) provider: String,
    /// Flow in use.
    pub(crate) oauth_type: String,
    /// Grows with every change.
    pub(crate) revision: u64,
    /// Where the sign-in is.
    pub(crate) phase: LoginPhase,
}

/// What a client asks for when it starts a sign-in.
#[derive(Clone, Debug)]
pub(crate) struct LoginStart {
    /// Provider id to save the account under.
    pub(crate) provider: String,
    /// Sign-in flow.
    pub(crate) oauth_type: String,
    /// The client shares the server's machine (its browser reaches the
    /// loopback listener).
    pub(crate) local: bool,
    /// Optional account label.
    pub(crate) label: Option<String>,
    /// Add another account instead of replacing the active one.
    pub(crate) new_account: bool,
    /// Sign in again to this account.
    pub(crate) account: Option<u32>,
    /// Endpoint override for the account.
    pub(crate) base_url: Option<String>,
    /// Proxy to save on the provider and use for the sign-in's HTTP. Secret
    /// because the URL may carry credentials.
    pub(crate) proxy: Option<crate::provider::SecretString>,
}

/// Errors the login calls report to the API.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LoginError {
    /// The request is malformed or names an unknown flow.
    #[error("{0}")]
    Invalid(String),
    /// No sign-in has that id (or it was dropped after finishing).
    #[error("no sign-in `{0}`; it may have finished more than ten minutes ago")]
    NotFound(String),
    /// The sign-in is not waiting for an answer.
    #[error("{0}")]
    Conflict(String),
}

/// Runs once a sign-in has saved its account, with the provider id.
type AfterLogin = Box<dyn FnOnce(String) -> BoxFuture<'static, ()> + Send>;

/// Where a sign-in writes; `None` means hya's usual files.
#[derive(Clone, Debug, Default)]
struct LoginPaths {
    auth_dir: Option<std::path::PathBuf>,
    config_path: Option<std::path::PathBuf>,
}

/// A running or finished sign-in.
struct Login {
    state: watch::Sender<LoginSnapshot>,
    answers: mpsc::Sender<BTreeMap<String, String>>,
    task: Mutex<Option<JoinHandle<()>>>,
    finished_at: Mutex<Option<Instant>>,
}

impl Login {
    /// Replaces the phase and bumps the revision, unless the sign-in has
    /// already ended (a late flow step must not undo a cancel).
    fn set(&self, phase: LoginPhase) -> bool {
        let ended = phase.finished();
        let changed = self.state.send_if_modified(|s| {
            if s.phase.finished()
                || (s.phase == LoginPhase::Saving
                    && !matches!(phase, LoginPhase::Succeeded(_) | LoginPhase::Failed(_)))
            {
                return false;
            }
            s.phase = phase;
            s.revision += 1;
            true
        });
        if changed && ended {
            *lock(&self.finished_at) = Some(Instant::now());
        }
        changed
    }
}

/// The server's sign-ins.
#[derive(Default)]
pub(crate) struct ProviderLogins {
    logins: Mutex<HashMap<String, Arc<Login>>>,
    // An aborted task releases its loopback socket only when Tokio drops its future.
    flow: Arc<tokio::sync::Mutex<()>>,
}

impl std::fmt::Debug for ProviderLogins {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderLogins")
            .field("logins", &lock(&self.logins).len())
            .finish()
    }
}

impl ProviderLogins {
    /// Starts a sign-in and returns its first state.
    ///
    /// Stop the previous interactive flow before reusing its loopback port.
    /// A sign-in that has already started saving runs to completion.
    ///
    /// * `manager` - provider control, for the flows and the live rebuild.
    /// * `start` - what to sign in to.
    /// * `on_refresh` - publishes the updated catalog to connected clients.
    pub(crate) fn start(
        &self,
        manager: &ProviderManager,
        start: LoginStart,
        on_refresh: impl FnOnce() + Send + 'static,
    ) -> Result<LoginSnapshot, LoginError> {
        let kinds = manager.shared_kinds().load_full();
        let manager = manager.clone();
        let after: AfterLogin = Box::new(move |provider: String| {
            Box::pin(async move {
                // The account is saved either way; a failed rebuild only
                // delays when its models show up.
                match manager.refresh_provider(&provider).await {
                    Ok(_) => on_refresh(),
                    Err(e) => tracing::warn!(%provider, "rebuild after sign-in failed: {e:?}"),
                }
            })
        });
        self.launch(kinds, start, LoginPaths::default(), after)
    }

    /// Starts a sign-in with explicit flows, files and follow-up.
    ///
    /// * `kinds` - registered flows.
    /// * `start` - what to sign in to.
    /// * `paths` - where the account and provider entry are written.
    /// * `after` - runs with the provider id once the account is saved.
    fn launch(
        &self,
        kinds: Arc<ProviderKinds>,
        start: LoginStart,
        paths: LoginPaths,
        after: AfterLogin,
    ) -> Result<LoginSnapshot, LoginError> {
        let provider = start.provider.trim().to_owned();
        crate::app::auth::validate_provider_id(&provider)
            .map_err(|e| LoginError::Invalid(e.to_string()))?;
        let Some(kind) = kinds.oauth_kind(start.oauth_type.trim()) else {
            let known = kinds.oauth_types().collect::<Vec<_>>().join(", ");
            return Err(LoginError::Invalid(format!(
                "unknown sign-in flow `{}`; available: {}",
                start.oauth_type,
                if known.is_empty() { "none" } else { &known }
            )));
        };
        if !start.local && kind.flow.requires_loopback() {
            return Err(LoginError::Invalid(format!(
                "sign-in flow `{}` requires a browser on the server's machine",
                kind.flow.oauth_type()
            )));
        }
        let loopback = start.local && kind.flow.supports_loopback();
        let oauth_type = kind.flow.oauth_type().to_owned();
        let mut logins = lock(&self.logins);
        for login in logins.values() {
            cancel(login);
        }
        logins.retain(|_, l| lock(&l.finished_at).is_none_or(|at| at.elapsed() < KEEP_FINISHED));

        let id = uuid::Uuid::new_v4().simple().to_string();
        let (state, _) = watch::channel(LoginSnapshot {
            id: id.clone(),
            provider: provider.clone(),
            oauth_type: oauth_type.clone(),
            revision: 1,
            phase: LoginPhase::Working,
        });
        let (answers, answer_rx) = mpsc::channel(1);
        let login = Arc::new(Login {
            state,
            answers,
            task: Mutex::new(None),
            finished_at: Mutex::new(None),
        });
        let interaction = Arc::new(ApiInteraction {
            login: Arc::downgrade(&login),
            answers: tokio::sync::Mutex::new(answer_rx),
        });
        let opts = OAuthLoginOptions {
            provider,
            oauth_type,
            account: start.account,
            new_account: start.new_account,
            label: start.label.filter(|l| !l.trim().is_empty()),
            loopback,
            // A remote client's browser cannot reach this machine, so a flow
            // that offers a pasted code must use it.
            browser: Some(start.local),
            model: None,
            base_url: start.base_url.filter(|u| !u.trim().is_empty()),
            proxy: start.proxy,
            auth_dir: paths.auth_dir,
            config_path: paths.config_path,
            timeout: LOGIN_TIMEOUT,
            interaction,
        };
        let weak = Arc::downgrade(&login);
        let flow = Arc::clone(&self.flow);
        let task = tokio::spawn(async move {
            let guard = flow.lock().await;
            let result = oauth::login_if_active(opts, &kinds, || {
                weak.upgrade()
                    .is_some_and(|login| login.set(LoginPhase::Saving))
            })
            .await;
            drop(guard);
            let Some(login) = weak.upgrade() else {
                return;
            };
            match result {
                Ok(done) => {
                    after(done.provider.clone()).await;
                    login.set(LoginPhase::Succeeded(LoginOutcome {
                        account: done.account,
                        endpoint: done.endpoint,
                        models: done.models,
                    }));
                }
                Err(e) => {
                    login.set(LoginPhase::Failed(e.to_string()));
                }
            }
        });
        *lock(&login.task) = Some(task);
        let first = login.state.borrow().clone();
        logins.insert(id, login);
        Ok(first)
    }

    /// Returns a sign-in's state, first waiting up to `wait` for a revision
    /// newer than `after`.
    ///
    /// * `id` - sign-in id.
    /// * `after` - the revision the client already has.
    /// * `wait` - longest wait.
    pub(crate) async fn get(
        &self,
        id: &str,
        after: u64,
        wait: Duration,
    ) -> Result<LoginSnapshot, LoginError> {
        let mut rx = self.find(id)?.state.subscribe();
        if !wait.is_zero() {
            // A timeout is the normal end of a long poll, not an error.
            let _ = tokio::time::timeout(wait, rx.wait_for(|s| s.revision > after)).await;
        }
        Ok(rx.borrow().clone())
    }

    /// Answers the current step's form.
    ///
    /// * `id` - sign-in id.
    /// * `values` - field values by key.
    pub(crate) fn answer(
        &self,
        id: &str,
        values: BTreeMap<String, String>,
    ) -> Result<LoginSnapshot, LoginError> {
        let login = self.find(id)?;
        if values.get(CODE_FIELD).is_none_or(|v| v.trim().is_empty()) {
            return Err(LoginError::Invalid(format!("`{CODE_FIELD}` is required")));
        }
        let accepted = login.state.send_if_modified(|s| {
            if !matches!(
                &s.phase,
                LoginPhase::Waiting(LoginStep {
                    wait: LoginWait::Paste { .. },
                    ..
                })
            ) || login.answers.try_send(values).is_err()
            {
                return false;
            }
            s.phase = LoginPhase::Working;
            s.revision += 1;
            true
        });
        if !accepted {
            return Err(LoginError::Conflict(
                "the sign-in is not waiting for an answer".into(),
            ));
        }
        Ok(login.state.borrow().clone())
    }

    /// Cancels a sign-in before it starts saving.
    ///
    /// * `id` - sign-in id.
    pub(crate) fn cancel(&self, id: &str) -> Result<LoginSnapshot, LoginError> {
        let login = self.find(id)?;
        cancel(&login);
        Ok(login.state.borrow().clone())
    }

    /// Looks a sign-in up.
    fn find(&self, id: &str) -> Result<Arc<Login>, LoginError> {
        lock(&self.logins)
            .get(id)
            .cloned()
            .ok_or_else(|| LoginError::NotFound(id.to_owned()))
    }
}

/// Cancellation and the transition to Saving compete under the same state lock.
fn cancel(login: &Login) {
    if login.set(LoginPhase::Cancelled)
        && let Some(task) = lock(&login.task).take()
    {
        task.abort();
    }
}

/// Locks a mutex, recovering the data if a panicking holder poisoned it.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Publishes a flow's steps as the sign-in's state and waits for answers
/// sent through [`ProviderLogins::answer`].
struct ApiInteraction {
    login: std::sync::Weak<Login>,
    answers: tokio::sync::Mutex<mpsc::Receiver<BTreeMap<String, String>>>,
}

impl std::fmt::Debug for ApiInteraction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ApiInteraction")
    }
}

impl LoginInteraction for ApiInteraction {
    fn prompt<'a>(
        &'a self,
        prompt: LoginPrompt,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<Option<String>, OAuthError>> {
        Box::pin(async move {
            let login = self
                .login
                .upgrade()
                .ok_or_else(|| OAuthError::Protocol("the sign-in was dropped".into()))?;
            // `browser_url` carries a secret hint for a browser on this
            // machine; a client gets only the plain page.
            let paste = matches!(prompt.wait, LoginWait::Paste { .. });
            login.set(LoginPhase::Waiting(LoginStep {
                url: prompt.url,
                verification_code: prompt.verification_code,
                wait: prompt.wait,
                open_browser: prompt.open_browser,
            }));
            if !paste {
                return Ok(None);
            }
            drop(login);
            let mut rx = self.answers.lock().await;
            let values = tokio::time::timeout_at(deadline.into(), rx.recv())
                .await
                .map_err(|_| OAuthError::Timeout("OAuth login".into()))?
                .ok_or_else(|| OAuthError::Protocol("the sign-in was cancelled".into()))?;
            Ok(values.get(CODE_FIELD).cloned())
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::provider::{
        CompletionRequest, Decoder, OAuthCredential, OAuthHttpClient, OAuthLoginRequest, Protocol,
        ProviderError, ProviderKindEntry, ReasoningEffort, oauth::ProviderAuthFlow,
    };
    use hya_native_v3_wire::domain::{MessageId, SessionId};

    /// A flow that asks for a pasted code and accepts only `good#state`.
    struct TestFlow {
        local_only: bool,
    }

    impl ProviderAuthFlow for TestFlow {
        fn oauth_type(&self) -> &'static str {
            "test-plan"
        }
        fn default_base_url(&self) -> &'static str {
            "https://api.example.test/v1"
        }
        fn default_model(&self) -> &'static str {
            "model"
        }
        fn supports_loopback(&self) -> bool {
            self.local_only
        }
        fn requires_loopback(&self) -> bool {
            self.local_only
        }
        fn login(
            &self,
            request: OAuthLoginRequest,
            _http: Arc<dyn OAuthHttpClient>,
        ) -> BoxFuture<'static, Result<OAuthCredential, OAuthError>> {
            Box::pin(async move {
                let pasted = request
                    .interaction
                    .prompt(
                        LoginPrompt {
                            url: "https://example.test/authorize".into(),
                            browser_url: None,
                            verification_code: None,
                            wait: LoginWait::Paste {
                                prompt: Some("Copy the code from the page.".into()),
                            },
                            open_browser: false,
                        },
                        Instant::now() + request.timeout,
                    )
                    .await?;
                if pasted.as_deref() != Some("good#state") {
                    return Err(OAuthError::Protocol("wrong code".into()));
                }
                Ok(OAuthCredential {
                    oauth_type: "test-plan".into(),
                    client_id: None,
                    access_token: "access".into(),
                    refresh_token: "refresh".into(),
                    expires_at: "2099-01-01T00:00:00Z".into(),
                    account_id: Some("acct".into()),
                    id_token: None,
                })
            })
        }
        fn refresh(
            &self,
            _cred: &OAuthCredential,
            _http: Arc<dyn OAuthHttpClient>,
        ) -> BoxFuture<'static, Result<OAuthCredential, OAuthError>> {
            Box::pin(async { Err(OAuthError::Protocol("unused".into())) })
        }
    }

    impl Protocol for TestFlow {
        fn kind(&self) -> &str {
            "test-oauth"
        }
        fn description(&self) -> &str {
            "Test sign-in provider"
        }
        fn models_url(&self, _base: &str) -> Result<String, crate::provider::CatalogFailure> {
            // No catalog: the sign-in saves the account without models.
            Err(crate::provider::CatalogFailure::InvalidUrl)
        }
        fn encode(&self, _: &CompletionRequest) -> Result<serde_json::Value, ProviderError> {
            unreachable!("sign-in test does not run inference")
        }
        fn decoder(
            &self,
            _: SessionId,
            _: MessageId,
            _: Option<ReasoningEffort>,
        ) -> Box<dyn Decoder> {
            unreachable!("sign-in test does not run inference")
        }
    }

    /// Flows with [`TestFlow`] registered.
    fn kinds(local_only: bool) -> Arc<ProviderKinds> {
        let mut k = ProviderKinds::core();
        k.register(
            "test",
            ProviderKindEntry {
                protocol: Arc::new(TestFlow { local_only }),
                auth_flow: Some(Arc::new(TestFlow { local_only })),
            },
        )
        .unwrap();
        Arc::new(k)
    }

    /// Starts a test sign-in writing under `dir`; `after` records the
    /// providers it ran for.
    fn launch(
        logins: &ProviderLogins,
        dir: &std::path::Path,
        after: Arc<Mutex<Vec<String>>>,
    ) -> Result<LoginSnapshot, LoginError> {
        launch_with_after(
            logins,
            dir,
            Box::new(move |p| {
                lock(&after).push(p);
                Box::pin(async {})
            }),
        )
    }

    fn launch_with_after(
        logins: &ProviderLogins,
        dir: &std::path::Path,
        after: AfterLogin,
    ) -> Result<LoginSnapshot, LoginError> {
        logins.launch(
            kinds(false),
            LoginStart {
                provider: "acme".into(),
                oauth_type: "test-plan".into(),
                local: false,
                label: None,
                new_account: false,
                account: None,
                base_url: None,
                proxy: None,
            },
            LoginPaths {
                auth_dir: Some(dir.into()),
                config_path: Some(dir.join("config.toml")),
            },
            after,
        )
    }

    /// Long-polls until the sign-in leaves `Working`.
    async fn next(logins: &ProviderLogins, s: &LoginSnapshot) -> LoginSnapshot {
        let mut cur = s.clone();
        for _ in 0..50 {
            cur = logins
                .get(&s.id, cur.revision, Duration::from_millis(200))
                .await
                .unwrap();
            if !matches!(cur.phase, LoginPhase::Working | LoginPhase::Saving) {
                return cur;
            }
        }
        panic!("sign-in stayed working: {cur:?}");
    }

    #[tokio::test]
    async fn pasted_code_signs_in_and_saves_the_account() {
        let dir = tempfile::tempdir().unwrap();
        let after = Arc::new(Mutex::new(Vec::new()));
        let logins = ProviderLogins::default();
        let first = launch(&logins, dir.path(), Arc::clone(&after)).unwrap();
        assert_eq!(first.phase, LoginPhase::Working);

        let waiting = next(&logins, &first).await;
        let LoginPhase::Waiting(step) = &waiting.phase else {
            panic!("expected a step, got {waiting:?}");
        };
        assert_eq!(step.url, "https://example.test/authorize");
        assert_eq!(
            step.wait,
            LoginWait::Paste {
                prompt: Some("Copy the code from the page.".into())
            }
        );

        let empty = logins.answer(&first.id, BTreeMap::new());
        assert!(matches!(empty, Err(LoginError::Invalid(_))), "{empty:?}");
        let answered = logins
            .answer(
                &first.id,
                BTreeMap::from([(CODE_FIELD.into(), "good#state".into())]),
            )
            .unwrap();
        let done = if answered.phase.finished() {
            answered
        } else {
            next(&logins, &answered).await
        };
        let done = if done.phase == LoginPhase::Working {
            next(&logins, &done).await
        } else {
            done
        };
        let LoginPhase::Succeeded(outcome) = &done.phase else {
            panic!("expected success, got {done:?}");
        };
        assert_eq!(outcome.endpoint, "https://api.example.test/v1");
        assert_eq!(*lock(&after), ["acme"]);
        let models = std::fs::read_to_string(dir.path().join("models.toml")).unwrap();
        assert!(models.contains("[providers.acme]"), "{models}");
    }

    #[tokio::test]
    async fn answering_once_and_cancelling_during_refresh_preserves_the_saved_result() {
        let dir = tempfile::tempdir().unwrap();
        let logins = ProviderLogins::default();
        let refreshing = Arc::new(tokio::sync::Notify::new());
        let finish = Arc::new(tokio::sync::Notify::new());
        let first = launch_with_after(&logins, dir.path(), {
            let refreshing = Arc::clone(&refreshing);
            let finish = Arc::clone(&finish);
            Box::new(move |_| {
                refreshing.notify_one();
                Box::pin(finish.notified_owned())
            })
        })
        .unwrap();
        let waiting = next(&logins, &first).await;
        let answer = || {
            logins.answer(
                &first.id,
                BTreeMap::from([(CODE_FIELD.into(), "good#state".into())]),
            )
        };
        let accepted = answer().unwrap();
        assert!(accepted.revision > waiting.revision);
        assert!(matches!(answer(), Err(LoginError::Conflict(_))));
        tokio::time::timeout(Duration::from_secs(5), refreshing.notified())
            .await
            .unwrap();
        assert!(dir.path().join("models.toml").exists());
        let saving = logins.cancel(&first.id).unwrap();
        assert_eq!(saving.phase, LoginPhase::Saving);
        finish.notify_one();
        assert!(matches!(
            next(&logins, &saving).await.phase,
            LoginPhase::Succeeded(_)
        ));
    }

    #[tokio::test]
    async fn wrong_code_fails_without_running_the_follow_up() {
        let dir = tempfile::tempdir().unwrap();
        let after = Arc::new(Mutex::new(Vec::new()));
        let logins = ProviderLogins::default();
        let first = launch(&logins, dir.path(), Arc::clone(&after)).unwrap();
        next(&logins, &first).await;
        logins
            .answer(
                &first.id,
                BTreeMap::from([(CODE_FIELD.into(), "bad#state".into())]),
            )
            .unwrap();
        let mut cur = logins.get(&first.id, 0, Duration::ZERO).await.unwrap();
        while !cur.phase.finished() {
            cur = next(&logins, &cur).await;
        }
        assert_eq!(
            cur.phase,
            LoginPhase::Failed("OAuth protocol error: wrong code".into())
        );
        assert!(lock(&after).is_empty());
    }

    #[tokio::test]
    async fn cancel_ends_a_waiting_sign_in_and_refuses_answers() {
        let dir = tempfile::tempdir().unwrap();
        let logins = ProviderLogins::default();
        let first = launch(&logins, dir.path(), Arc::default()).unwrap();
        next(&logins, &first).await;
        let cancelled = logins.cancel(&first.id).unwrap();
        assert_eq!(cancelled.phase, LoginPhase::Cancelled);
        let late = logins.answer(
            &first.id,
            BTreeMap::from([(CODE_FIELD.into(), "good#state".into())]),
        );
        assert!(matches!(late, Err(LoginError::Conflict(_))), "{late:?}");
        assert!(!dir.path().join("models.toml").exists());
    }

    #[tokio::test]
    async fn a_new_sign_in_cancels_the_unfinished_one() {
        let dir = tempfile::tempdir().unwrap();
        let logins = ProviderLogins::default();
        let first = launch(&logins, dir.path(), Arc::default()).unwrap();
        next(&logins, &first).await;
        launch(&logins, dir.path(), Arc::default()).unwrap();
        let old = logins.get(&first.id, 0, Duration::ZERO).await.unwrap();
        assert_eq!(old.phase, LoginPhase::Cancelled);
    }

    #[test]
    fn invalid_or_local_only_flow_is_refused_before_starting() {
        let logins = ProviderLogins::default();
        for (oauth_type, expected) in [
            ("nope", "test-plan"),
            ("test-plan", "browser on the server"),
        ] {
            let err = logins
                .launch(
                    kinds(true),
                    LoginStart {
                        provider: "acme".into(),
                        oauth_type: oauth_type.into(),
                        local: false,
                        label: None,
                        new_account: false,
                        account: None,
                        base_url: None,
                        proxy: None,
                    },
                    LoginPaths::default(),
                    Box::new(|_| Box::pin(async {})),
                )
                .unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
        }
    }
}
