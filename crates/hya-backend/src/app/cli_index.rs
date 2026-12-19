//! Resolve installed CLI commands and hints from the durable profile index.
use crate::app::bundle_registry::{
    BundleCliCacheEntry, BundleProfileOverrides, BundleRegistry, bundle_registry_path,
};
use crate::bundle::CliCommand;
use anyhow::Context as _;
use hya_app::app::installed_bundle_refresh::{
    PrerequisiteFailures, UnmetPrerequisites, partition_prerequisites,
};
use std::collections::BTreeSet;

#[derive(Clone, Debug)]
pub struct CliContribution {
    pub bundle: String,
    pub command: CliCommand,
}
#[derive(Default)]
pub struct CliResolution {
    pub active: Vec<CliContribution>,
    pub inactive: Vec<(BundleCliCacheEntry, UnmetPrerequisites)>,
    profile_lookup: Option<ProfileLookup>,
}
struct ProfileLookup {
    registry: BundleRegistry,
    selection_override: Option<crate::bundle::BuiltinBundleSelection>,
    current: String,
    entries: Vec<BundleCliCacheEntry>,
}

impl CliResolution {
    pub async fn profile_hints(
        &self,
        parent: &[String],
        name: &str,
    ) -> anyhow::Result<Vec<(String, String)>> {
        let Some(lookup) = &self.profile_lookup else {
            return Ok(Vec::new());
        };
        let config = hya_app::app::config::active_config_path();
        let matches = |entry: &BundleCliCacheEntry| {
            entry
                .cli
                .iter()
                .any(|cmd| cmd.parent == parent && cmd.name == name)
        };
        let profiles: BTreeSet<_> = lookup
            .entries
            .iter()
            .filter(|e| matches(e))
            .filter_map(|e| e.dedicated_profile.as_deref())
            .filter(|profile| {
                *profile != lookup.current
                    && hya_app::app::config::profile_path(&config, profile)
                        .is_ok_and(|p| p.is_file())
            })
            .collect();
        let mut hints = Vec::new();
        for profile in profiles {
            let configured;
            let selection = match &lookup.selection_override {
                Some(selection) => selection,
                None => {
                    configured = hya_app::app::config::configured_builtin_bundles_for_profile(
                        &config, profile,
                    )
                    .with_context(|| format!("load bundle selection for profile {profile}"))?;
                    &configured
                }
            };
            let overrides = lookup.registry.profile_overrides(profile).await?;
            let (active, _) = resolve_cli_entries(&lookup.entries, selection, profile, &overrides);
            hints.extend(
                active
                    .into_iter()
                    .filter(|e| e.dedicated_profile.as_deref() == Some(profile) && matches(e))
                    .map(|e| (e.bundle_id.clone(), profile.to_owned())),
            );
        }
        Ok(hints)
    }
}

pub async fn cli_contributions_for(
    bare: bool,
    bundles: Option<&str>,
    pure: bool,
) -> anyhow::Result<Vec<CliContribution>> {
    Ok(cli_resolution_for(bare, bundles, pure).await?.active)
}

pub async fn cli_resolution_for(
    bare: bool,
    bundles: Option<&str>,
    pure: bool,
) -> anyhow::Result<CliResolution> {
    if bare && bundles.is_some() {
        return Ok(CliResolution::default());
    }
    let selection_override = hya_app::app::config::selection_override(bare, bundles)?;
    let path = bundle_registry_path();
    let configured;
    let selection = match &selection_override {
        Some(selection) => selection,
        None => {
            configured = hya_app::app::config::configured_builtin_bundles()?;
            &configured
        }
    };
    if pure || selection_override.as_ref().is_some_and(|s| s.is_bare()) || !path.is_file() {
        return Ok(CliResolution::default());
    }
    let reg = BundleRegistry::connect(&path.to_string_lossy())
        .await
        .context("open bundle registry")?;
    let profile = crate::app::config::state_profile()?;
    let (overrides, all) = (
        reg.profile_overrides(&profile)
            .await
            .context("read bundle profile overrides")?,
        reg.cli_entries()
            .await
            .context("read bundle CLI contributions")?,
    );
    let (active, inactive) = resolve_cli_entries(&all, selection, &profile, &overrides);
    Ok(CliResolution {
        active: active
            .into_iter()
            .flat_map(|e| {
                e.cli.iter().map(|c| CliContribution {
                    bundle: e.bundle_id.clone(),
                    command: c.clone(),
                })
            })
            .collect(),
        inactive: inactive
            .into_iter()
            .map(|(e, unmet)| (e.clone(), unmet))
            .collect(),
        profile_lookup: Some(ProfileLookup {
            registry: reg,
            selection_override,
            current: profile,
            entries: all,
        }),
    })
}

fn resolve_cli_entries<'a>(
    entries: &'a [BundleCliCacheEntry],
    selection: &crate::bundle::BuiltinBundleSelection,
    profile: &str,
    overrides: &BundleProfileOverrides,
) -> (
    Vec<&'a BundleCliCacheEntry>,
    Vec<(&'a BundleCliCacheEntry, UnmetPrerequisites)>,
) {
    let (enabled, off): (Vec<_>, Vec<_>) = entries.iter().partition(|e| {
        selection.is_enabled(&e.bundle_id)
            && overrides.allows(profile, &e.bundle_id, e.dedicated_profile.as_deref())
    });
    fn requirements(
        e: &BundleCliCacheEntry,
    ) -> crate::app::installed_bundle_refresh::Requirements<'_> {
        (&e.bundle_id, e.overrides.as_deref(), &e.requires)
    }
    let mut blocked = PrerequisiteFailures::default();
    blocked.add_disabled(off, requirements);
    partition_prerequisites(enabled, &blocked, requirements)
}
