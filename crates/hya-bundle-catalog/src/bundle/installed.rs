//! Verified installed bundles and per-profile selection, independent of storage.
use super::{Bundle, PreparedCatalog};
use std::{collections::BTreeSet, sync::Arc};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnreadableBundleRegistryRecord {
    pub bundle_id: String,
    pub version: String,
    pub publisher: String,
    pub error: String,
}

/// One consistent read of the catalog and its profile selection. The generation
/// belongs to this snapshot, even if installation continues during verification.
#[derive(Debug)]
pub struct VerifiedRegistrySnapshot<T = Arc<PreparedCatalog>> {
    pub generation: u64,
    pub bundles: Vec<T>,
    pub unreadable: Vec<UnreadableBundleRegistryRecord>,
    pub profile_overrides: BundleProfileOverrides,
}

#[derive(Clone, Debug, Default)]
pub struct BundleProfileOverrides {
    pub enabled: BTreeSet<String>,
    pub disabled: BTreeSet<String>,
}
impl BundleProfileOverrides {
    pub fn allows(&self, profile: &str, id: &str, dedicated: Option<&str>) -> bool {
        // Temporarily retired in every scope: an existing installation must not override
        // the core file tools while large stale-anchor edits exceed turn deadlines.
        id != "hya/hashline"
            && !self.disabled.contains(id)
            && (dedicated.is_none_or(|name| name == profile) || self.enabled.contains(id))
    }
    pub fn allows_bundle(&self, profile: &str, bundle: &Bundle) -> bool {
        self.allows(
            profile,
            &bundle.identity().id,
            bundle.profile().map(|p| p.name.as_str()),
        )
    }
}
