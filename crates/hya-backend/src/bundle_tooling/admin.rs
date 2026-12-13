//! Bundle administration shared by `hya bundle` and server routes.

use crate::app::installed_bundle_refresh::{
    PrerequisiteFailures, UnmetPrerequisites, bundle_requirements, partition_prerequisites,
};

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use crate::app::bundle_registry::{
    BundleInstallAction, BundleInstallCandidate, BundleInstallOutcome, BundleInstallProvenance,
    BundleRegistry, BundleRegistryError, BundleUninstallOutcome, NamespaceInstallPolicy,
    RequiredUnchangedBundle, VerifiedInstallCandidate,
};
use crate::app::project_bundles::ProjectBundleError;
use crate::bundle::{BuiltinBundleSelection, Bundle, PreparedCatalog};
use crate::bundle_tooling::package::inspect_public_package_bytes_with_digest;
use crate::bundle_tooling::project_install::{
    ProjectBundle, find_project_bundle, install_project_bundle, project_bundles,
    remove_project_bundle,
};
use crate::bundle_tooling::registry::{
    BundleSpec, RegistryConfig, RegistryEntry, RegistryError, RegistryIndexEntry,
};
use crate::bundle_tooling::{PublicPackageInspection, cleanup_orphaned_staging, stage_package};
use crate::server::{
    BUNDLE_CONFLICT, BUNDLE_CONTROL_FAILURE, BUNDLE_INVALID_REQUEST, BUNDLE_NOT_FOUND,
    BundleControlError, BundleListing, BundleListingComponents,
};
use tokio::io::{AsyncRead, AsyncReadExt as _};

pub(crate) const SCOPE_USER: &str = "user";
pub(crate) const SCOPE_PROJECT: &str = "project";
const CHECK_MAX_CAPTURE: usize = 64 * 1024;
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SelfCheck {
    None,
    Passed(String),
}
pub(crate) struct Installed {
    pub action: BundleInstallAction,
    pub generation: u64,
}
pub(crate) enum Removed {
    User {
        generation: u64,
        profile: Option<crate::bundle::PreparedBundleProfile>,
    },
    Project {
        path: PathBuf,
    },
}
#[derive(Clone, Debug)]
pub(crate) struct BundleManager {
    builtin_selection: BuiltinBundleSelection,
    /// The configuration profile whose enable state this server reads and writes.
    profile: String,
    /// This server's database, which tells its own discovery apart from other profiles'.
    db: String,
}

fn err(code: &'static str, msg: impl std::fmt::Display) -> BundleControlError {
    BundleControlError::new(code, msg.to_string())
}
fn invalid(m: impl std::fmt::Display) -> BundleControlError {
    err(BUNDLE_INVALID_REQUEST, m)
}
fn failure(m: impl std::fmt::Display) -> BundleControlError {
    err(BUNDLE_CONTROL_FAILURE, m)
}
pub(crate) fn store_error(e: BundleRegistryError) -> BundleControlError {
    match e {
        BundleRegistryError::NamespaceConflict {
            namespace,
            existing_bundle_id,
            incoming_bundle_id,
        } => err(
            BUNDLE_CONFLICT,
            format!(
                "NAMESPACE_CONFLICT: {namespace} owned by {existing_bundle_id}; use --overwrite for {incoming_bundle_id}"
            ),
        ),
        BundleRegistryError::BundleDowngradeRequired {
            bundle_id,
            installed_version,
            incoming_version,
        } => err(
            BUNDLE_CONFLICT,
            format!(
                "BUNDLE_DOWNGRADE_REQUIRED: {bundle_id} at {installed_version}; use --overwrite for {incoming_version}"
            ),
        ),
        // A user-scope version names one content, so `--overwrite` cannot replace it.
        BundleRegistryError::BundleContentConflict { bundle_id, version } => err(
            BUNDLE_CONFLICT,
            format!(
                "BUNDLE_CONTENT_CONFLICT: {bundle_id} {version} is installed with different content; bump the version, or run `hya bundle remove {bundle_id}` first"
            ),
        ),
        e @ BundleRegistryError::BundleNotFound { .. } => err(BUNDLE_NOT_FOUND, e),
        e @ BundleRegistryError::BundleAgentIdReserved { .. } => invalid(e),
        e => failure(e),
    }
}
pub(crate) fn project_error(e: ProjectBundleError) -> BundleControlError {
    match e {
        ProjectBundleError::Registry(BundleRegistryError::BundleContentConflict {
            bundle_id,
            version,
        }) => err(
            BUNDLE_CONFLICT,
            format!(
                "BUNDLE_CONTENT_CONFLICT: {bundle_id} {version} differs; bump the version or use --overwrite"
            ),
        ),
        ProjectBundleError::Registry(e) => store_error(e),
        ProjectBundleError::Bundle(e) => invalid(e),
        e @ ProjectBundleError::DirectoryOccupied { .. } => err(BUNDLE_CONFLICT, e),
        e => failure(e),
    }
}
pub(crate) fn validate_package_path(p: &Path) -> Result<(), BundleControlError> {
    if p.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.ends_with(".hyabundle"))
    {
        Ok(())
    } else {
        Err(invalid(format!(
            "{}: needs exact lowercase .hyabundle suffix",
            p.display()
        )))
    }
}
pub(crate) fn inspect_installable(p: &Path) -> Result<PublicPackageInspection, BundleControlError> {
    validate_package_path(p)?;
    let root = crate::app::bundle_registry_path()
        .parent()
        .ok_or_else(|| failure("no registry parent"))?
        .join("staging");
    cleanup_orphaned_staging(&root).map_err(|e| failure(format!("clean staging: {e}")))?;
    stage_package(p, &root)
        .map_err(|e| invalid(format!("stage {}: {e}", p.display())))?
        .inspect()
        .map_err(|e| invalid(format!("inspect {}: {e}", p.display())))
}
pub(crate) fn stage_and_inspect(bytes: &[u8]) -> anyhow::Result<PublicPackageInspection> {
    stage_and_inspect_with_digest(bytes, None)
}
pub(crate) fn stage_and_inspect_with_digest(
    bytes: &[u8],
    known_sha256: Option<[u8; 32]>,
) -> anyhow::Result<PublicPackageInspection> {
    inspect_public_package_bytes_with_digest(bytes, known_sha256)
        .map_err(|e| invalid(format!("inspect package: {e}")).into())
}
fn write_private_file(p: &Path, bytes: &[u8]) -> Result<(), BundleControlError> {
    if let Some(par) = p.parent() {
        let mut db = DirBuilder::new();
        db.recursive(true);
        #[cfg(unix)]
        db.mode(0o700);
        db.create(par)
            .map_err(|e| failure(format!("create {}: {e}", par.display())))?;
    }
    let mut o = OpenOptions::new();
    o.create_new(true).write(true);
    #[cfg(unix)]
    o.mode(0o600);
    let mut f = o
        .open(p)
        .map_err(|e| failure(format!("write {}: {e}", p.display())))?;
    #[cfg(unix)]
    f.set_permissions(fs::Permissions::from_mode(0o600))
        .map_err(|e| failure(format!("chmod {}: {e}", p.display())))?;
    f.write_all(bytes)
        .map_err(|e| failure(format!("write {}: {e}", p.display())))
}
pub(crate) fn reserved_agent_ids() -> Vec<&'static str> {
    vec![crate::engine::BARE_AGENT_ID]
}
pub(crate) fn verify_install_provenance(
    pkg: &Path,
    sidecar: &Path,
    public: &PublicPackageInspection,
) -> anyhow::Result<BundleInstallProvenance> {
    use {anyhow::Context as _, std::io::Read as _};
    let mut arch = Vec::new();
    fs::File::open(pkg)
        .with_context(|| format!("open {}", pkg.display()))?
        .take(crate::bundle::PUBLIC_PACKAGE_MAX_BYTES as u64 + 1)
        .read_to_end(&mut arch)?;
    let sig = fs::read_to_string(sidecar)
        .with_context(|| format!("read Sigstore bundle {}", sidecar.display()))?;
    let proof = BundleInstallProvenance::verify(arch, sig)
        .with_context(|| format!("verify Sigstore bundle {}", sidecar.display()))?;
    anyhow::ensure!(
        proof.archive_sha256() == public.source_digest,
        "signed archive changed after inspection"
    );
    Ok(proof.with_verified_prepared_digest(public.prepared.digest().into()))
}
pub(crate) fn install_candidate(p: &PublicPackageInspection) -> BundleInstallCandidate {
    BundleInstallCandidate {
        source_digest: p.source_digest,
        prepared_digest: p.prepared.digest().into(),
        prepared_bytes: p.prepared.bytes().to_vec(),
        installed_at: hya_native_v3_wire::domain::now_millis(),
    }
}
pub(crate) fn verified_install_candidate(
    p: &PublicPackageInspection,
) -> Result<VerifiedInstallCandidate, BundleControlError> {
    VerifiedInstallCandidate::from_prepared(
        p.source_digest,
        &p.prepared,
        hya_native_v3_wire::domain::now_millis(),
    )
    .map_err(store_error)
}
pub(crate) fn project_bundle(dir: &Path, id: &str) -> Result<ProjectBundle, BundleControlError> {
    find_project_bundle(dir, id).map_err(project_error)
}
fn make_listing(
    prep: &PreparedCatalog,
    b: &Bundle,
    scope: &str,
    state: &str,
    enabled: bool,
) -> BundleListing {
    let (id, ids) = (
        &b.identity().id,
        |rs: &[crate::bundle::PreparedResource]| rs.iter().map(|r| r.stable_id.clone()).collect(),
    );
    BundleListing {
        id: id.clone(),
        version: b.identity().version.clone(),
        publisher: b.identity().publisher.clone(),
        scope: scope.into(),
        kind: b.kind().as_str().into(),
        state: state.into(),
        enabled,
        removable: true,
        description: String::new(),
        prepared_digest: b.digest().into(),
        error: String::new(),
        components: BundleListingComponents {
            agents: b.agents().iter().map(|a| a.id.as_str().into()).collect(),
            skills: ids(b.skills()),
            tools: ids(b.tools()),
            mcp_servers: ids(b.mcp()),
            permission_modes: prep
                .bundle_permission_modes(id)
                .iter()
                .map(|m| format!("{id}/{}", m.id))
                .collect(),
            apis: prep
                .bundle_apis(id)
                .iter()
                .map(|a| format!("{} {}", a.method, a.path))
                .collect(),
            hooks: u32::try_from(b.hooks().len()).unwrap_or(u32::MAX),
            tui: b.tui().is_some(),
            tui_permissions: b.tui().map(|t| t.permissions.clone()).unwrap_or_default(),
        },
    }
}

async fn connect_registry(create: bool) -> Result<Option<BundleRegistry>, BundleControlError> {
    let path = crate::app::bundle_registry_path();
    if create {
        let par = path
            .parent()
            .ok_or_else(|| failure("bundle registry path has no parent"))?;
        fs::create_dir_all(par).map_err(|e| failure(format!("create {}: {e}", par.display())))?;
    } else if !path
        .try_exists()
        .map_err(|e| failure(format!("inspect {}: {e}", path.display())))?
    {
        return Ok(None);
    }
    let s = path
        .to_str()
        .ok_or_else(|| failure("bundle registry path is not UTF-8"))?;
    BundleRegistry::connect(s)
        .await
        .map(Some)
        .map_err(|e| failure(format!("open bundle registry: {e}")))
}
pub(crate) async fn open_registry() -> Result<BundleRegistry, BundleControlError> {
    connect_registry(true)
        .await?
        .ok_or_else(|| failure("bundle registry unavailable"))
}
pub(crate) async fn existing_registry() -> Result<Option<BundleRegistry>, BundleControlError> {
    connect_registry(false).await
}
async fn read_tail(r: Option<impl AsyncRead + Unpin>, cap: usize) -> std::io::Result<Vec<u8>> {
    let Some(mut r) = r else {
        return Ok(Vec::new());
    };
    let (mut out, mut buf) = (Vec::new(), [0_u8; 8192]);
    loop {
        let n = r.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if cap == 0 {
            continue;
        }
        out.extend_from_slice(&buf[..n]);
        if out.len() > cap {
            out.drain(..out.len() - cap);
        }
    }
    Ok(out)
}
pub(crate) async fn run_install_check(
    public: &PublicPackageInspection,
) -> anyhow::Result<SelfCheck> {
    let [b] = public.prepared.bundles() else {
        return Err(invalid("package must contain one bundle").into());
    };
    crate::tool_loader::check_bundle_v3_compatibility(b)?;
    if b.check().is_none() {
        return Ok(SelfCheck::None);
    }
    let root = tempfile::Builder::new()
        .prefix("hya-bundle-check-")
        .tempdir()
        .map_err(failure)?;
    #[cfg(unix)]
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).map_err(failure)?;
    for f in &public.files {
        write_private_file(&root.path().join(f.path()), f.bytes())?;
    }
    Ok(run_check(root.path(), b).await?)
}
pub(crate) async fn run_check(root: &Path, b: &Bundle) -> Result<SelfCheck, BundleControlError> {
    let Some(chk) = b.check() else {
        return Ok(SelfCheck::None);
    };
    let (program, args) = chk
        .command
        .split_first()
        .ok_or_else(|| invalid("check.command is empty"))?;
    let shown = chk.command.join(" ");
    let prog = match program.as_str() {
        "bun" => crate::app::plugins::bun_program().map_err(|e| {
            invalid(format!(
                "run self-check `{shown}`: resolve BUN against the invoking directory: {e}"
            ))
        })?,
        p => PathBuf::from(p),
    };
    let mut child = tokio::process::Command::new(&prog)
        .args(args)
        .current_dir(root)
        .env("HYA_BUNDLE_ID", &b.identity().id)
        .env("HYA_BUNDLE_VERSION", &b.identity().version)
        .env("HYA_BUNDLE_ROOT", root)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| match program.as_str() {
            "bun" if prog == Path::new("bun") && e.kind() == std::io::ErrorKind::NotFound => {
                invalid(format!(
                    "run self-check `{shown}`: could not start `bun` from PATH: {e}"
                ))
            }
            "bun" => invalid(format!(
                "run self-check `{shown}` with `{}`: {e}",
                prog.display()
            )),
            _ => invalid(format!("run self-check `{shown}`: {e}")),
        })?;
    let (op, ep) = (child.stdout.take(), child.stderr.take());
    let run = async {
        let (s, o, e) = tokio::join!(
            child.wait(),
            read_tail(op, CHECK_MAX_CAPTURE),
            read_tail(ep, CHECK_MAX_CAPTURE)
        );
        Ok::<_, std::io::Error>((s?, o?, e?))
    };
    let (status, out, err_b) =
        tokio::time::timeout(std::time::Duration::from_secs(chk.timeout_secs), run)
            .await
            .map_err(|_| {
                invalid(format!(
                    "self-check `{shown}` timed out after {} s; nothing was installed",
                    chk.timeout_secs
                ))
            })?
            .map_err(|e| invalid(format!("run self-check `{shown}`: {e}")))?;
    if !status.success() {
        let txt = format!(
            "{}{}",
            String::from_utf8_lossy(&out),
            String::from_utf8_lossy(&err_b)
        );
        let lines: Vec<_> = txt.lines().collect();
        return Err(invalid(format!(
            "self-check `{shown}` failed ({status}); nothing was installed\n{}",
            lines[lines.len().saturating_sub(40)..].join("\n")
        )));
    }
    Ok(SelfCheck::Passed(shown))
}
fn outcome_to_installed(out: BundleInstallOutcome) -> Installed {
    let (action, g) = match out {
        BundleInstallOutcome::Installed { generation } => {
            (BundleInstallAction::Install, generation)
        }
        BundleInstallOutcome::Replaced { generation } => (
            BundleInstallAction::Replace {
                installed_version: String::new(),
            },
            generation,
        ),
        BundleInstallOutcome::Unchanged { generation } => {
            (BundleInstallAction::Unchanged, generation)
        }
    };
    Installed {
        action,
        generation: g,
    }
}
pub(crate) async fn install_user_batch(
    reg: &BundleRegistry,
    policy: NamespaceInstallPolicy,
    items: Vec<(VerifiedInstallCandidate, Option<BundleInstallProvenance>)>,
    required_unchanged: &[RequiredUnchangedBundle],
) -> Result<Vec<Installed>, BundleControlError> {
    let reserved = reserved_agent_ids();
    let may_publish_archives =
        reg.archive_cache_dir().is_some() && items.iter().any(|(_, prov)| prov.is_some());
    let outcomes = reg
        .install_batch_with_provenance_and_unchanged(
            &reserved,
            policy,
            items,
            required_unchanged,
            true,
        )
        .await;
    // A failed transaction can leave archives published by its disk worker.
    if outcomes.is_err()
        && may_publish_archives
        && let Err(error) = reg.reclaim_unreferenced_archives().await
    {
        tracing::warn!(%error, "archive reclamation failed after bundle install error");
    }
    Ok(outcomes
        .map_err(store_error)?
        .into_iter()
        .map(outcome_to_installed)
        .collect())
}
pub(crate) async fn remove(
    id: &str,
    project_dir: Option<&Path>,
) -> Result<Removed, BundleControlError> {
    if let Some(dir) = project_dir {
        let removed = remove_project_bundle(dir, id).map_err(project_error)?;
        return Ok(Removed::Project {
            path: removed.dir().into(),
        });
    }
    let reg = match existing_registry().await? {
        Some(r) => {
            let s = r.snapshot().await.map_err(store_error)?;
            (s.bundles.iter().any(|b| b.bundle_id == id)
                || s.unreadable.iter().any(|b| b.bundle_id == id))
            .then_some(r)
        }
        None => None,
    }
    .ok_or_else(|| {
        store_error(BundleRegistryError::BundleNotFound {
            bundle_id: id.into(),
        })
    })?;
    let BundleUninstallOutcome::Removed {
        generation,
        profile,
    } = reg.uninstall(id).await.map_err(store_error)?;
    Ok(Removed::User {
        generation,
        profile,
    })
}
pub(crate) async fn set_enabled(
    profile: &str,
    id: &str,
    enabled: bool,
) -> Result<(), BundleControlError> {
    open_registry()
        .await?
        .set_bundle_enabled(profile, id, enabled)
        .await
        .map_err(store_error)?;
    Ok(())
}
pub(crate) async fn listings(
    profile: &str,
    project_dir: Option<&Path>,
    sel: Option<&BuiltinBundleSelection>,
) -> Result<Vec<BundleListing>, BundleControlError> {
    Ok(inventory(profile, project_dir, sel).await?.listings)
}

pub(crate) struct BundleInventory {
    pub(crate) listings: Vec<BundleListing>,
    pub(crate) inactive: BTreeMap<(String, String), UnmetPrerequisites>,
}

pub(crate) async fn inventory(
    profile: &str,
    project_dir: Option<&Path>,
    sel: Option<&BuiltinBundleSelection>,
) -> Result<BundleInventory, BundleControlError> {
    let def_sel;
    let sel = match sel {
        Some(s) => s,
        None => {
            def_sel = crate::app::builtin_selection_for(false, None).map_err(failure)?;
            &def_sel
        }
    };
    let (overrides, installed, unreadable) = match existing_registry().await? {
        Some(r) => {
            let (cats, unread) = r.listing_catalogs().await.map_err(store_error)?;
            (
                r.profile_overrides(profile).await.map_err(store_error)?,
                cats,
                unread,
            )
        }
        None => (Default::default(), Vec::new(), Vec::new()),
    };
    let (mut hi_ids, mut hi_ns, mut rows) = (BTreeSet::new(), BTreeSet::new(), Vec::new());
    let (mut candidates, mut off) = (Vec::new(), Vec::new());
    let mut user_candidates = Vec::new();
    let mut project = project_dir.map(project_bundles).unwrap_or_default();
    project.sort_by_cached_key(|entry| match entry {
        Ok(b) => b.dir().to_path_buf(),
        Err(u) => u.dir.clone(),
    });
    for entry in &project {
        match entry {
            Ok(b) => {
                let id = b.bundle_id();
                let ns = b.bundle().namespace();
                let en = !sel.is_bare() && overrides.allows_bundle(profile, b.bundle());
                let state = if !en {
                    off.push((rows.len(), b.bundle()));
                    "disabled"
                } else if hi_ids.contains(id) || hi_ns.contains(ns) {
                    "shadowed"
                } else {
                    hi_ids.insert(id);
                    hi_ns.insert(ns);
                    candidates.push((rows.len(), b.bundle()));
                    "active"
                };
                rows.push(make_listing(
                    b.prepared(),
                    b.bundle(),
                    SCOPE_PROJECT,
                    state,
                    en,
                ));
            }
            Err(u) => {
                let id = crate::bundle::prepare::read_bundle_identity(&u.dir)
                    .map(|(i, _)| i)
                    .unwrap_or_else(|_| u.dir.display().to_string());
                rows.push(BundleListing {
                    enabled: !overrides.disabled.contains(&id),
                    id,
                    scope: SCOPE_PROJECT.into(),
                    state: "unreadable".into(),
                    error: u.error.to_string(),
                    ..BundleListing::default()
                });
            }
        }
    }
    for rec in unreadable {
        rows.push(BundleListing {
            enabled: !overrides.disabled.contains(&rec.bundle_id),
            id: rec.bundle_id,
            version: rec.version,
            publisher: rec.publisher,
            scope: SCOPE_USER.into(),
            state: "unreadable".into(),
            removable: true,
            error: rec.error,
            ..BundleListing::default()
        });
    }
    for prep in &installed {
        let (b, id) = (&prep.bundles()[0], &prep.bundles()[0].identity().id);
        let en = sel.is_enabled(id) && overrides.allows_bundle(profile, b);
        let state = if !en {
            off.push((rows.len(), b));
            "disabled"
        } else {
            user_candidates.push((rows.len(), b));
            if hi_ids.contains(id.as_str()) || hi_ns.contains(b.namespace()) {
                "shadowed"
            } else {
                "active"
            }
        };
        rows.push(make_listing(prep, b, SCOPE_USER, state, en));
    }
    // Project scopes overlay the published user catalog. A user bundle must
    // first satisfy its requirements in user scope before it can be overlaid.
    let (user_off, project_off): (Vec<_>, Vec<_>) =
        off.iter().partition(|(i, _)| rows[*i].scope == SCOPE_USER);
    let mut blocked = PrerequisiteFailures::default();
    blocked.add_disabled(user_off, |(_, b)| bundle_requirements(b));
    let (user_kept, user_unmet) =
        partition_prerequisites(user_candidates.iter().collect(), &blocked, |(_, b)| {
            bundle_requirements(b)
        });
    blocked.add_disabled(project_off, |(_, b)| bundle_requirements(b));
    for ((i, b), reasons) in &user_unmet {
        if rows[*i].state != "shadowed" {
            blocked.record(bundle_requirements(b), reasons);
        }
    }
    let scoped = candidates
        .iter()
        .chain(
            user_kept
                .into_iter()
                .filter(|(i, _)| rows[*i].state == "active"),
        )
        .collect();
    let (_, unmet) = partition_prerequisites(scoped, &blocked, |(_, b)| bundle_requirements(b));
    let mut inactive = BTreeMap::new();
    for ((idx, _), reasons) in user_unmet.into_iter().chain(unmet) {
        let row = &mut rows[*idx];
        if row.state == "shadowed" {
            continue;
        }
        row.state = "inactive".into();
        row.error = reasons.to_string();
        inactive.insert((row.scope.clone(), row.id.clone()), reasons);
    }
    let rank = |s: &str| match s {
        SCOPE_PROJECT => 0,
        SCOPE_USER => 1,
        _ => 2,
    };
    rows.sort_unstable_by(|l, r| {
        (l.id.as_str(), rank(&l.scope)).cmp(&(r.id.as_str(), rank(&r.scope)))
    });
    Ok(BundleInventory {
        listings: rows,
        inactive,
    })
}

impl BundleManager {
    pub(crate) fn new(
        builtin_selection: BuiltinBundleSelection,
        profile: String,
        db: String,
    ) -> Self {
        Self {
            builtin_selection,
            profile,
            db,
        }
    }
    /// After a user-scope install or uninstall, refresh the other profiles' running servers in
    /// the background, as the CLI does; this server refreshes itself in the request.
    pub(crate) fn refresh_other_profiles(&self) {
        let db = self.db.clone();
        tokio::spawn(async move {
            crate::bundle_tooling::cli::refresh_other_profiles(&db, &crate::daemon::find_backend)
                .await;
        });
    }
    pub(crate) async fn list(
        &self,
        dir: Option<&Path>,
    ) -> Result<Vec<BundleListing>, BundleControlError> {
        listings(&self.profile, dir, Some(&self.builtin_selection)).await
    }
    pub(crate) async fn install(
        &self,
        pkg: &Path,
        dir: Option<&Path>,
        overwrite: bool,
    ) -> Result<String, BundleControlError> {
        let public = inspect_installable(pkg)?;
        run_install_check(&public)
            .await
            .map_err(|e| e.downcast::<BundleControlError>().unwrap_or_else(invalid))?;
        let id = public
            .prepared
            .bundles()
            .first()
            .map(|b| b.identity().id.clone())
            .unwrap_or_default();
        let pol = if overwrite {
            NamespaceInstallPolicy::OverwriteConflicts
        } else {
            NamespaceInstallPolicy::DenyConflicts
        };
        match dir {
            Some(d) => {
                install_project_bundle(d, public.files, &reserved_agent_ids(), pol)
                    .map_err(project_error)?;
            }
            None => {
                let r = open_registry().await?;
                let candidate = verified_install_candidate(&public)?;
                r.install_batch_verified(&reserved_agent_ids(), pol, vec![(candidate, None)])
                    .await
                    .map_err(store_error)?;
            }
        }
        Ok(id)
    }
    pub(crate) async fn uninstall(
        &self,
        id: &str,
        dir: Option<&Path>,
    ) -> Result<(), BundleControlError> {
        remove(id, dir).await.map(|_| ())
    }
    pub(crate) async fn set_enabled(&self, id: &str, en: bool) -> Result<(), BundleControlError> {
        set_enabled(&self.profile, id, en).await
    }

    /// Installs a bundle from the bundle registries into the user registry.
    ///
    /// * `spec` - `publisher/name`, optionally `@version`.
    /// * `registry` - registry name; `None` tries every registry in order.
    /// * `overwrite` - replace installed bundles that claim its namespace.
    ///
    /// Returns the installed bundle's id.
    pub(crate) async fn install_from_registry(
        &self,
        spec: &str,
        registry: Option<&str>,
        overwrite: bool,
    ) -> Result<String, BundleControlError> {
        let spec = spec.trim();
        spec.parse::<BundleSpec>()
            .map_err(|e| invalid(format!("invalid bundle `{spec}`: {e:#}")))?;
        self.check_registry_known(registry).await?;
        let pol = if overwrite {
            NamespaceInstallPolicy::OverwriteConflicts
        } else {
            NamespaceInstallPolicy::DenyConflicts
        };
        crate::bundle_tooling::cli::install::install_from_registry(spec, registry, pol)
            .await
            .map_err(registry_install_error)
    }

    /// Installs or updates bundles from the registries in one batch.
    /// every release installs, or none does.
    ///
    /// * `specs` - releases as `publisher/name@version` (or `publisher/name`
    ///   for the newest), at most one per bundle.
    /// * `registry` - registry name; `None` tries every registry in order.
    ///
    /// Returns the bundles' ids in `specs` order.
    pub(crate) async fn update_from_registry(
        &self,
        specs: &[String],
        registry: Option<&str>,
    ) -> Result<Vec<String>, BundleControlError> {
        if specs.is_empty() {
            return Err(invalid("an update needs at least one bundle"));
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut trimmed = Vec::with_capacity(specs.len());
        for spec in specs {
            let spec = spec.trim();
            let parsed = spec
                .parse::<BundleSpec>()
                .map_err(|e| invalid(format!("invalid bundle `{spec}`: {e:#}")))?;
            if !seen.insert(parsed.id.clone()) {
                return Err(invalid(format!("bundle {} is listed twice", parsed.id)));
            }
            trimmed.push(spec);
        }
        self.check_registry_known(registry).await?;
        // `hya bundle upgrade`'s policy: namespace conflicts are refused,
        // and a native bundle may move to ABI v3 at the same version.
        crate::bundle_tooling::cli::install::install_many_from_registry(
            &trimmed,
            registry,
            NamespaceInstallPolicy::UpgradeNativeAbi,
        )
        .await
        .map_err(registry_install_error)
    }

    /// Fails with `BUNDLE_NOT_FOUND` when `registry` names no configured
    /// registry, which the install would otherwise report deep inside as a
    /// bare "unknown registry".
    ///
    /// * `registry` - registry name, or `None` for every registry.
    async fn check_registry_known(&self, registry: Option<&str>) -> Result<(), BundleControlError> {
        if let Some(name) = registry {
            let known = self.registries().await?;
            if !known.iter().any(|r| r.name == name) {
                return Err(err(
                    BUNDLE_NOT_FOUND,
                    format!("unknown bundle registry `{name}`"),
                ));
            }
        }
        Ok(())
    }

    /// Returns the bundle registries in the order installs try them.
    pub(crate) async fn registries(&self) -> Result<Vec<RegistryView>, BundleControlError> {
        let cfg = blocking(RegistryConfig::load).await?;
        Ok(cfg.entries().into_iter().map(RegistryView::from).collect())
    }

    /// Adds a bundle registry, or points an existing name at a new URL.
    ///
    /// * `name` - registry name.
    /// * `url` - registry root URL.
    ///
    /// Returns the saved entry.
    pub(crate) async fn add_registry(
        &self,
        name: String,
        url: String,
    ) -> Result<RegistryView, BundleControlError> {
        let entry = RegistryEntry {
            name: name.trim().to_owned(),
            url: url.trim().to_owned(),
        };
        // Check before writing so a bad entry is a request error, not a
        // failure of the file write.
        entry
            .validate()
            .map_err(|e| invalid(format!("invalid bundle registry: {e:#}")))?;
        let saved = entry.clone();
        blocking(move || RegistryConfig::upsert(entry)).await?;
        Ok(saved.into())
    }

    /// Removes a bundle registry.
    ///
    /// * `name` - registry name; `official` turns hya's registry off.
    ///
    /// Returns the registries left.
    pub(crate) async fn remove_registry(
        &self,
        name: String,
    ) -> Result<Vec<RegistryView>, BundleControlError> {
        let key = name.clone();
        let entries = blocking(move || RegistryConfig::remove(&key))
            .await?
            .ok_or_else(|| {
                err(
                    BUNDLE_NOT_FOUND,
                    format!("unknown bundle registry `{name}`"),
                )
            })?;
        Ok(entries.into_iter().map(RegistryView::from).collect())
    }

    /// Lists what the registries offer, matched against `query`.
    ///
    /// * `query` - case-insensitive text matched against id, summary, tags
    ///   and capabilities; empty matches everything.
    /// * `registry` - only this registry; `None` reads every one.
    ///
    /// Returns the offers in registry order, then by id, and the registries
    /// that could not be read with why.
    pub(crate) async fn search_registries(
        &self,
        query: &str,
        registry: Option<&str>,
    ) -> Result<RegistrySearch, BundleControlError> {
        let cfg = blocking(RegistryConfig::load).await?;
        let clients = match registry {
            Some(name) if !cfg.entries().iter().any(|r| r.name == name) => {
                return Err(err(
                    BUNDLE_NOT_FOUND,
                    format!("unknown bundle registry `{name}`"),
                ));
            }
            sel => cfg.clients(sel).map_err(failure)?,
        };
        let installed: BTreeMap<String, String> = self
            .list(None)
            .await?
            .into_iter()
            .filter(|l| l.scope == SCOPE_USER)
            .map(|l| (l.id, l.version))
            .collect();
        let needle = query.trim().to_lowercase();
        let indexes =
            futures::future::join_all(clients.iter().map(|c| async move { c.index().await })).await;
        let mut out = RegistrySearch::default();
        for (client, index) in clients.iter().zip(indexes) {
            let mut entries = match index {
                Ok(i) => i.bundles,
                Err(e) => {
                    out.errors
                        .push((client.name().to_owned(), format!("{e:#}")));
                    continue;
                }
            };
            entries.retain(|e| {
                needle.is_empty()
                    || [&e.id, &e.summary]
                        .into_iter()
                        .chain(&e.tags)
                        .chain(&e.capabilities)
                        .any(|v| v.to_lowercase().contains(&needle))
            });
            entries.sort_by(|a, b| a.id.cmp(&b.id));
            out.offers
                .extend(entries.into_iter().map(|entry| RegistryOffer {
                    registry: client.name().to_owned(),
                    installed_version: installed.get(&entry.id).cloned(),
                    entry,
                }));
        }
        Ok(out)
    }
}

/// A bundle registry as installs see it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegistryView {
    pub name: String,
    pub url: String,
    /// hya's own registry, whose artifacts must be signed.
    pub official: bool,
}

impl From<RegistryEntry> for RegistryView {
    fn from(e: RegistryEntry) -> Self {
        Self {
            official: e.name == "official",
            name: e.name,
            url: e.url,
        }
    }
}

/// One bundle a registry's index lists.
#[derive(Clone, Debug)]
pub(crate) struct RegistryOffer {
    /// Name of the registry that lists it.
    pub registry: String,
    pub entry: RegistryIndexEntry,
    /// Version in the user registry, if installed there.
    pub installed_version: Option<String>,
}

/// What [`BundleManager::search_registries`] found.
#[derive(Debug, Default)]
pub(crate) struct RegistrySearch {
    pub offers: Vec<RegistryOffer>,
    /// Registries that could not be read, with why.
    pub errors: Vec<(String, String)>,
}

/// Runs a registry config file operation off the async workers.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> Result<T, BundleControlError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| failure(format!("bundle registry task failed: {e}")))?
        .map_err(|e| failure(format!("bundle registry list: {e:#}")))
}

/// Maps a failed registry install to the error a client can act on.
fn registry_install_error(e: anyhow::Error) -> BundleControlError {
    let e = match e.downcast::<BundleControlError>() {
        Ok(control) => return control,
        Err(e) => e,
    };
    match e.downcast_ref::<RegistryError>() {
        Some(RegistryError::BundleNotFound(_)) => err(BUNDLE_NOT_FOUND, format!("{e:#}")),
        Some(RegistryError::NoMatchingNativeArtifact { .. }) => invalid(format!("{e:#}")),
        _ => failure(format!("{e:#}")),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]
    use super::*;
    use sha2::{Digest as _, Sha256};
    #[test]
    fn content_conflict_hint_offers_overwrite_only_in_project_scope() {
        let conflict = || BundleRegistryError::BundleContentConflict {
            bundle_id: "acme/same".into(),
            version: "1.0.0".into(),
        };
        let user = store_error(conflict()).to_string();
        assert!(user.contains("hya bundle remove acme/same"), "{user}");
        assert!(!user.contains("--overwrite"), "{user}");
        let project = project_error(ProjectBundleError::Registry(conflict())).to_string();
        assert!(project.contains("use --overwrite"), "{project}");
    }

    #[tokio::test]
    async fn self_check_bounded_tail_and_private_permissions() {
        let mut payload = vec![b'A'; CHECK_MAX_CAPTURE * 3];
        payload.extend_from_slice(b"FINAL_MARKER\n");
        let captured = read_tail(Some(payload.as_slice()), 64)
            .await
            .expect("bounded read");
        assert_eq!(captured.len(), 64);
        assert!(captured.ends_with(b"FINAL_MARKER\n"));
        #[cfg(unix)]
        {
            let root = tempfile::Builder::new()
                .prefix("hya-bundle-check-")
                .tempdir()
                .unwrap();
            fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
            assert_eq!(
                fs::metadata(root.path()).unwrap().permissions().mode() & 0o777,
                0o700
            );
            let fp = root.path().join("nested/file.txt");
            write_private_file(&fp, b"secret").unwrap();
            assert_eq!(
                fs::metadata(&fp).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
    #[cfg(unix)]
    mod bun_self_checks {
        use super::*;
        use std::process::Command;

        fn script(path: &Path, contents: &str, mode: u32) {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, contents).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        }

        const WORKING_BUN: &str = "#!/bin/sh\n[ \"$1\" = from-check ]\n";
        const FAILING_BUN: &str = "#!/bin/sh\nexit 1\n";

        struct Fixture {
            prefix: tempfile::TempDir,
            exe: PathBuf,
        }

        impl Fixture {
            fn new() -> Self {
                let current_exe = std::env::current_exe().unwrap();
                let prefix = tempfile::tempdir_in(current_exe.parent().unwrap()).unwrap();
                let exe = prefix.path().join("bin/test");
                fs::create_dir(exe.parent().unwrap()).unwrap();
                // Give the test process an isolated installation without copying the binary.
                fs::hard_link(current_exe, &exe).unwrap();
                fs::create_dir(prefix.path().join("bundle")).unwrap();
                Self { prefix, exe }
            }

            fn path(&self) -> &Path {
                self.prefix.path()
            }

            fn check(&self, entries: &[&Path], bun: Option<&Path>) {
                let (_, module) = module_path!().split_once("::").unwrap();
                let mut cmd = Command::new(&self.exe);
                cmd.args([
                    "--ignored",
                    "--exact",
                    &format!("{module}::run_bun_self_check"),
                ])
                .current_dir(self.path())
                .env("PATH", std::env::join_paths(entries).unwrap())
                .env_remove("BUN");
                if let Some(bun) = bun {
                    cmd.env("BUN", bun);
                }
                let output = cmd.output().unwrap();
                let stdout = String::from_utf8_lossy(&output.stdout);
                assert!(
                    output.status.success() && stdout.contains("1 passed"),
                    "{stdout}{}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }

        #[tokio::test]
        #[ignore = "run in a subprocess with an isolated Bun installation"]
        async fn run_bun_self_check() {
            use crate::bundle::{BundleSource, SourceFile, prepare};

            let manifest = "schema_version: 2\nkind: Bundle\nidentity: { id: acme/bun-check, version: 1.0.0, publisher: acme }\ncheck: { command: [bun, from-check] }\n";
            let prepared = prepare::prepare_package(BundleSource::new(
                "bun-check",
                vec![SourceFile::new("bundle.yaml", manifest.as_bytes())],
            ))
            .unwrap();
            let root = std::env::current_dir().unwrap().join("bundle");
            let got = run_check(&root, &prepared.bundles()[0]).await.unwrap();
            assert!(matches!(got, SelfCheck::Passed(s) if s == "bun from-check"));
        }

        #[test]
        fn relative_path_uses_bundle_working_directory() {
            let f = Fixture::new();
            let second = f.path().join("second");
            script(&f.path().join("first/bun"), FAILING_BUN, 0o755);
            script(&second.join("bun"), WORKING_BUN, 0o755);
            f.check(&[Path::new("first"), &second], None);
        }

        #[test]
        fn missing_shebang_interpreter_uses_next_path_entry() {
            let f = Fixture::new();
            let first = f.path().join("first");
            let second = f.path().join("second");
            script(
                &first.join("bun"),
                &format!("#!{}\n", f.path().join("absent").display()),
                0o755,
            );
            script(&second.join("bun"), WORKING_BUN, 0o755);
            f.check(&[&first, &second], None);
        }

        #[test]
        fn skips_path_entries_without_effective_execute_access() {
            let f = Fixture::new();
            let first = f.path().join("first");
            let second = f.path().join("second");
            script(&second.join("bun"), WORKING_BUN, 0o755);
            script(&first.join("bun"), FAILING_BUN, 0o644);
            f.check(&[&first, &second], None);

            // Root can execute a file with any execute bit set.
            // SAFETY: geteuid has no arguments or preconditions.
            if unsafe { libc::geteuid() } != 0 {
                script(&first.join("bun"), FAILING_BUN, 0o655);
                f.check(&[&first, &second], None);
            }
        }

        #[test]
        fn prefers_override_then_managed_bun() {
            let f = Fixture::new();
            let managed = f.path().join("lib/hya/bin/bun");
            let path = f.path().join("path");
            script(&managed, WORKING_BUN, 0o755);
            script(&path.join("bun"), FAILING_BUN, 0o755);
            f.check(&[&path], Some(Path::new("")));

            script(&managed, FAILING_BUN, 0o755);
            let override_bun = f.path().join("tools/bun");
            script(&override_bun, WORKING_BUN, 0o755);
            script(&path.join("bun-alt"), WORKING_BUN, 0o755);
            f.check(&[&path], Some(&override_bun));
            f.check(&[&path], Some(Path::new("bun-alt")));
            f.check(&[&path], Some(Path::new("./tools/bun")));
        }
    }

    #[test]
    fn stage_and_inspect_in_memory_matches_digest_and_validates() {
        let src = crate::bundle::BundleSource::new(
            "mem-inspect",
            vec![crate::bundle::SourceFile::new(
                "bundle.yaml",
                b"schema_version: 2\nkind: Bundle\nidentity: { id: acme/mem, version: 1.0.0, publisher: acme }\n"
                    .to_vec(),
            )],
        );
        let bytes = crate::bundle_tooling::write_public_package(&src).unwrap();
        let expected: [u8; 32] = Sha256::digest(&bytes).into();
        let ins = stage_and_inspect(&bytes).unwrap();
        assert_eq!(ins.source_digest, expected);
        assert_eq!(ins.prepared.bundles()[0].identity().id, "acme/mem");
        let ins2 = stage_and_inspect_with_digest(&bytes, Some(expected)).unwrap();
        assert_eq!(ins2.source_digest, expected);
        assert_eq!(ins2.prepared.digest(), ins.prepared.digest());
        assert!(stage_and_inspect(b"not a 7z archive").is_err());
    }

    #[test]
    fn install_inspection_rejects_prepared_check_missing_from_source() {
        use crate::bundle::{BundleError, BundleSource, SourceFile, prepare, read_public_package};
        use crate::bundle_tooling::{inspect_public_package_bytes, package::encode_public_package};

        let manifest = "schema_version: 2\nkind: Bundle\nidentity: { id: acme/check, version: 1.0.0, publisher: acme }\n";
        let with_check = SourceFile::new(
            "bundle.yaml",
            format!("{manifest}check: {{ command: [echo, ok] }}\n").into_bytes(),
        );
        let prepared =
            prepare::prepare_package(BundleSource::new("with-check", vec![with_check])).unwrap();
        let source = SourceFile::new("bundle.yaml", manifest.as_bytes());
        let bytes = encode_public_package(&prepared, &[source]).unwrap();

        let err = read_public_package(&bytes).unwrap_err();
        assert!(matches!(err, BundleError::PreparedDigestMismatch { .. }));
        assert_eq!(
            inspect_public_package_bytes(&bytes)
                .unwrap_err()
                .to_string(),
            err.to_string()
        );
        let digest = Sha256::digest(&bytes).into();
        let expected = invalid(format!("inspect package: {err}"));
        for result in [
            stage_and_inspect(&bytes),
            stage_and_inspect_with_digest(&bytes, Some(digest)),
        ] {
            assert_eq!(
                result
                    .unwrap_err()
                    .downcast::<BundleControlError>()
                    .unwrap(),
                expected
            );
        }
    }
}
