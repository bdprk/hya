//! Launch boundary for the optional offline benchmark package. The catalog
//! profile installs it, but only a fresh local exec can activate it.
use crate::tool::deadline::RunDeadline;
use std::sync::Arc;

pub const BUNDLE: &str = "hya-extra/oneshot";

tokio::task_local! {
    static OFFLINE: Arc<RunDeadline>;
}

/// Scope the opt-in to one exec future, including its catalog construction.
/// Never read the mode from project settings, the prompt, or the environment.
pub async fn run<T>(clock: Arc<RunDeadline>, future: impl Future<Output = T>) -> T {
    OFFLINE.scope(clock, future).await
}

pub(crate) fn selectable(id: &str) -> bool {
    id != BUNDLE || OFFLINE.try_with(|_| ()).is_ok()
}

pub(crate) fn configure(id: &str, command: &mut Vec<String>) {
    if id == BUNDLE {
        // Arguments go to this process alone. The budget already includes
        // host startup, and is never restarted or deducted twice.
        let _ = OFFLINE.try_with(|clock| {
            command.extend([
                "--offline-run".to_owned(),
                clock.budget().as_secs().to_string(),
                clock.elapsed().as_millis().to_string(),
            ]);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool::deadline::{self, RunContext};
    use std::time::Duration;

    #[tokio::test]
    async fn opt_in_is_local_even_with_a_deadline() {
        RunContext::new(Some(Duration::from_secs(60)))
            .scope(async {
                assert!(!selectable(BUNDLE));
                let mut args = Vec::new();
                configure(BUNDLE, &mut args);
                assert!(args.is_empty());
                run(deadline::current().unwrap(), async {
                    assert!(selectable(BUNDLE));
                    configure("hya/network", &mut args);
                    assert!(args.is_empty());
                    configure(BUNDLE, &mut args);
                    assert_eq!(&args[..2], ["--offline-run", "60"]);
                    assert!(!tokio::spawn(async { selectable(BUNDLE) }).await.unwrap());
                })
                .await;
                assert!(!selectable(BUNDLE));
                assert!(selectable("hya/network"));
            })
            .await;
    }
}
