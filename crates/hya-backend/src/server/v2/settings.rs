//! `/v2/settings`: the user's `config.toml` and `permissions.toml` for
//! settings UIs (see `proto/hya/v2/settings.proto`).

use std::sync::atomic::Ordering;

use hya_api::v2 as pb;

use crate::app::config::user_settings::{self as us, Edit, FileSnapshot, UserFile};
use crate::server::ServerState;
use crate::server::v2::{V2Error, ep};

ep!(get get_settings(st) -> pb::SettingsState {
    state(&st).await?
});

ep!(json update_settings(st, req: pb::UpdateSettingsRequest) -> pb::SettingsState {
    let file = match pb::SettingsFile::try_from(req.file) {
        Ok(pb::SettingsFile::Config) => UserFile::Config,
        Ok(pb::SettingsFile::Permissions) => UserFile::Permissions,
        _ => return Err(V2Error::invalid_argument("`file` must be CONFIG or PERMISSIONS")),
    };
    let edits: Vec<Edit> = req
        .edits
        .into_iter()
        .map(|e| {
            let value = e.value.map(serde_json::to_value).transpose()
                .map_err(|e| V2Error::invalid_argument(e.to_string()))?;
            Ok((e.path, value.filter(|v| !v.is_null())))
        })
        .collect::<Result<_, V2Error>>()?;
    let needs_restart = file == UserFile::Config && (st.reload_control().is_none()
        || edits.iter().any(|(path, _)| !live_setting(path)));
    let settings = st.user_settings.clone();
    let projects: Vec<Vec<std::path::PathBuf>> = st.store().list_projects().await?.into_iter()
        .map(|row| row.project.roots.into_iter().map(Into::into).collect())
        .collect();
    let changed = tokio::task::spawn_blocking(move || us::update_user_file(context(&settings), file, &edits, &projects))
        .await
        .map_err(|e| V2Error::internal(format!("settings update task: {e}")))?
        .map_err(|e| V2Error::invalid_argument(format!("{e:#}")))?;
    if changed && needs_restart {
        st.settings_edited.store(true, Ordering::Relaxed);
    }
    state(&st).await?
});

// Only edits wholly covered by ServerReloader::validated can skip a restart.
fn live_setting(path: &[String]) -> bool {
    match path {
        [key] => matches!(key.as_str(), "default_agent" | "reasoning"),
        [section, key] => matches!(
            (section.as_str(), key.as_str()),
            ("context", "compact_max_context") | ("bundles", "session_idle_secs")
        ),
        _ => false,
    }
}

// Embedded routers built without the daemon capture their context on first access.
fn context(cell: &std::sync::OnceLock<us::SettingsContext>) -> &us::SettingsContext {
    cell.get_or_init(|| us::SettingsContext::capture(None, &Default::default()))
}

/// Reads both user files off the async runtime.
async fn state(st: &ServerState) -> Result<pb::SettingsState, V2Error> {
    let settings = st.user_settings.clone();
    let (config, permissions, overrides, profile) = tokio::task::spawn_blocking(move || {
        let ctx = context(&settings);
        (
            ctx.read(UserFile::Config),
            ctx.read(UserFile::Permissions),
            ctx.overrides.clone(),
            ctx.profile.clone(),
        )
    })
    .await
    .map_err(|e| V2Error::internal(format!("settings read task: {e}")))?;
    Ok(pb::SettingsState {
        config: Some(file_state(pb::SettingsFile::Config, config)),
        permissions: Some(file_state(pb::SettingsFile::Permissions, permissions)),
        overrides: overrides
            .into_iter()
            .map(|o| pb::SettingsOverride {
                path: o.path,
                source: o.source,
                value: serde_json::from_value(o.value).ok(),
            })
            .collect(),
        profile,
        restart_required: st.settings_edited.load(Ordering::Relaxed),
    })
}

fn file_state(file: pb::SettingsFile, s: FileSnapshot) -> pb::SettingsFileState {
    let (values, error) = match serde_json::from_value(s.values) {
        Ok(values) => (values, s.error.unwrap_or_default()),
        Err(e) => (
            Default::default(),
            format!("cannot represent settings as protobuf: {e}"),
        ),
    };
    pb::SettingsFileState {
        file: file as i32,
        path: s.path.to_string_lossy().into_owned(),
        exists: s.exists,
        values: Some(values),
        error,
    }
}
