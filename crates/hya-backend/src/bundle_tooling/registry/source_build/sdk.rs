//! Validate the source SDK before Cargo sees it, then verify the graph it resolved.
//! Layout versions describe a directory structure, independent of ABI revisions.
use std::fs;
use std::path::Path;

use anyhow::{Context as _, Result, bail, ensure};
use toml::Value;

use super::paths::inside;
use crate::tool_loader::ABI_VERSION_V3 as V3;

const SDK: &str = "hya-bundle-sdk";
const WIRE: &str = "hya-native-v3-wire";
const DOMAIN: &str = "hya-domain";
const PROTOJSON: &str = "hya-protojson";
const PROTO_BUILD: &str = "hya-proto-build";
const BUS: &str = "hya-bus";
const PATCH_CRATES: &[&str] = &[SDK, WIRE];
const CURRENT: &[&str] = &[SDK, WIRE, DOMAIN, PROTOJSON, PROTO_BUILD, BUS];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SdkLayout {
    Legacy,
    WithDomain,
    WithProtocolSupport,
    WithBus,
}

fn read_toml(root: &Path, path: &str) -> Result<Value> {
    Ok(toml::from_str(&fs::read_to_string(inside(root, path)?)?)?)
}

impl SdkLayout {
    fn crates(self) -> &'static [&'static str] {
        match self {
            Self::Legacy => PATCH_CRATES,
            Self::WithDomain => &[SDK, WIRE, DOMAIN],
            Self::WithProtocolSupport => &[SDK, WIRE, DOMAIN, PROTOJSON, PROTO_BUILD],
            Self::WithBus => CURRENT,
        }
    }

    pub(super) fn patch_crates(self) -> &'static [&'static str] {
        match self {
            Self::WithBus => &[SDK, WIRE, BUS],
            _ => PATCH_CRATES,
        }
    }

    // Layout 3 branches at the wire crate. Code generation is a build dependency.
    fn dependencies(self, name: &str) -> &'static [(&'static str, &'static str)] {
        match (name, self) {
            (SDK, _) => &[("dependencies", WIRE)],
            (WIRE, Self::WithDomain) => &[("dependencies", DOMAIN)],
            (BUS, Self::WithBus) => &[("dependencies", SDK)],
            (WIRE, Self::WithProtocolSupport | Self::WithBus) => &[
                ("dependencies", DOMAIN),
                ("dependencies", PROTOJSON),
                ("build-dependencies", PROTO_BUILD),
            ],
            _ => &[],
        }
    }

    pub(super) fn read(root: &Path, target: &str) -> Result<Self> {
        Ok(Self::read_version(root, target)?.0)
    }

    pub(super) fn read_version(root: &Path, target: &str) -> Result<(Self, String)> {
        let root = root.canonicalize()?;
        let info: serde_json::Value =
            serde_json::from_slice(&fs::read(inside(&root, "abi-manifest.json")?)?)?;
        ensure!(
            info["target"] == target && info["abi_major"] == V3,
            "SDK manifest mismatch"
        );
        let sdk_version = info["sdk_version"]
            .as_str()
            .context("missing SDK version")?
            .to_owned();
        let layout = match info.get("sdk_layout") {
            None => Self::Legacy,
            Some(v) if v == 1 => Self::Legacy,
            Some(v) if v == 2 => Self::WithDomain,
            Some(v) if v == 3 => Self::WithProtocolSupport,
            Some(v) if v == 4 => Self::WithBus,
            Some(v) => bail!("unsupported SDK layout {v}"),
        };
        let workspace = read_toml(&root, "Cargo.toml")?;
        let members = workspace
            .get("workspace")
            .and_then(|ws| ws.get("members"))
            .and_then(Value::as_array)
            .context("missing SDK workspace members")?;
        let packages = read_toml(&root, "Cargo.lock.abi")?;
        let locked = packages
            .get("package")
            .and_then(Value::as_array)
            .context("missing SDK lock packages")?;
        let names = layout.crates();
        let dirs = fs::read_dir(inside(&root, "crates")?)?;
        for entry in dirs {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                ensure!(
                    names.iter().any(|&name| entry.file_name() == name),
                    "unexpected SDK crate directory {}",
                    entry.path().display()
                );
            }
        }
        ensure!(
            members.len() == names.len(),
            "SDK workspace layout mismatch"
        );
        for (index, &name) in names.iter().enumerate() {
            let dir = format!("crates/{name}");
            ensure!(
                members.iter().any(|value| value.as_str() == Some(&dir)),
                "missing SDK member {name}"
            );
            let manifest = read_toml(&root, &format!("{dir}/Cargo.toml"))?;
            let package = manifest.get("package").context("missing SDK package")?;
            ensure!(
                package.get("name").and_then(Value::as_str) == Some(name),
                "invalid SDK crate {name}"
            );
            let version = package
                .get("version")
                .and_then(Value::as_str)
                .context("missing SDK version")?;
            if index == 0 || name == BUS {
                ensure!(info["sdk_version"] == version, "SDK version mismatch");
            }
            let mut matching = locked
                .iter()
                .filter(|p| p.get("name").and_then(Value::as_str) == Some(name));
            let entry = matching
                .next()
                .with_context(|| format!("missing SDK lock entry {name}"))?;
            ensure!(
                matching.next().is_none()
                    && entry.get("source").is_none()
                    && entry.get("version").and_then(Value::as_str) == Some(version),
                "SDK lock mismatch for {name}"
            );
            for &(section, next) in layout.dependencies(name) {
                let path = manifest
                    .get(section)
                    .and_then(|d| d.get(next))
                    .and_then(|d| d.get("path"))
                    .and_then(Value::as_str);
                ensure!(
                    path == Some(format!("../{next}").as_str()),
                    "SDK {name} must reference its sibling {next}"
                );
                ensure!(
                    entry
                        .get("dependencies")
                        .and_then(Value::as_array)
                        .is_some_and(|deps| deps.iter().any(|d| d.as_str() == Some(next))),
                    "missing SDK lock edge {name} -> {next}"
                );
            }
            if name == WIRE && layout == Self::Legacy {
                ensure!(
                    manifest
                        .get("dependencies")
                        .and_then(|d| d.get(DOMAIN))
                        .is_none()
                        && !root.join("crates").join(DOMAIN).exists()
                        && !locked
                            .iter()
                            .any(|p| p.get("name").and_then(Value::as_str) == Some(DOMAIN)),
                    "undeclared domain crate in legacy SDK"
                );
            }
        }
        Ok((layout, sdk_version))
    }

    // A matching first line cannot rule out a second copy from another source.
    pub(super) fn check_tree(self, root: &Path, tree: &str) -> Result<()> {
        for &name in CURRENT {
            let prefix = format!("{name} v");
            let path = format!(" ({})|", root.join("crates").join(name).display());
            let mut found = false;
            for line in tree.lines().filter(|line| line.starts_with(&prefix)) {
                ensure!(
                    self.crates().contains(&name) && line.contains(&path),
                    "unexpected source for SDK crate {name}"
                );
                found = true;
            }
            ensure!(
                // Existing SDK consumers need not depend on the optional facade.
                found || name == BUS || !self.crates().contains(&name),
                "must use SDK crate {name}"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture(layout: SdkLayout) -> Result<tempfile::TempDir> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let mut info = json!({"target": "native", "abi_major": 3, "sdk_version": "0.1.0"});
        match layout {
            SdkLayout::Legacy => {}
            SdkLayout::WithDomain => info["sdk_layout"] = json!(2),
            SdkLayout::WithProtocolSupport => info["sdk_layout"] = json!(3),
            SdkLayout::WithBus => info["sdk_layout"] = json!(4),
        }
        fs::write(root.join("abi-manifest.json"), info.to_string())?;
        let names = layout.crates();
        let members: Vec<_> = names.iter().map(|n| format!("crates/{n}")).collect();
        fs::write(
            root.join("Cargo.toml"),
            format!("[workspace]\nmembers={members:?}\n"),
        )?;
        let mut lock = String::from("version=4\n");
        for (i, name) in names.iter().enumerate() {
            let path = root.join(&members[i]);
            fs::create_dir_all(&path)?;
            let package = format!("name='{name}'\nversion='0.1.0'\n");
            let mut manifest = format!("[package]\n{package}");
            lock.push_str(&format!("[[package]]\n{package}"));
            let mut edges = Vec::new();
            for &(section, next) in layout.dependencies(name) {
                manifest.push_str(&format!("[{section}.{next}]\npath='../{next}'\n"));
                edges.push(format!("'{next}'"));
            }
            if !edges.is_empty() {
                lock.push_str(&format!("dependencies=[{}]\n", edges.join(",")));
            }
            fs::write(path.join("Cargo.toml"), manifest)?;
        }
        fs::write(root.join("Cargo.lock.abi"), lock)?;
        Ok(tmp)
    }

    #[test]
    fn sdk_layout_checks_every_resolved_source() -> Result<()> {
        for layout in [
            SdkLayout::Legacy,
            SdkLayout::WithDomain,
            SdkLayout::WithProtocolSupport,
            SdkLayout::WithBus,
        ] {
            let sdk = fixture(layout)?;
            let root = sdk.path();
            assert_eq!(SdkLayout::read(root, "native")?, layout);
            assert!(SdkLayout::read(root, "wrong-target").is_err());
            let mut tree = String::new();
            for name in layout.crates() {
                assert_eq!(
                    layout.check_tree(root, &tree).is_ok(),
                    *name == BUS,
                    "missing {name}"
                );
                tree.push_str(&format!(
                    "{name} v0.1.0 ({}/crates/{name})|default\n",
                    root.display()
                ));
            }
            layout.check_tree(root, &tree)?;
            layout.check_tree(root, &tree.repeat(2))?;
            for name in CURRENT {
                let other = format!("{tree}{name} v0.1.1 (/elsewhere/crates/{name})|default\n");
                assert!(layout.check_tree(root, &other).is_err());
            }
        }
        Ok(())
    }

    #[test]
    fn facade_requires_its_sdk_sibling_and_layout_four() -> Result<()> {
        let sdk = fixture(SdkLayout::WithBus)?;
        let manifest = sdk.path().join("abi-manifest.json");
        let bytes = fs::read(&manifest)?;
        let mut info: serde_json::Value = serde_json::from_slice(&bytes)?;
        info["sdk_layout"] = json!(3);
        fs::write(&manifest, info.to_string())?;
        assert!(SdkLayout::read(sdk.path(), "native").is_err());
        fs::write(&manifest, bytes)?;
        let path = sdk.path().join("crates/hya-bus/Cargo.toml");
        let text = fs::read_to_string(&path)?;
        fs::write(path, text.replace("../hya-bundle-sdk", "../other"))?;
        assert!(SdkLayout::read(sdk.path(), "native").is_err());
        Ok(())
    }

    #[test]
    fn sdk_layout_requires_the_protocol_helpers_in_their_declared_roles() -> Result<()> {
        let wire = "crates/hya-native-v3-wire/Cargo.toml";
        for (file, original, wrong) in [
            (wire, "../hya-protojson", "../other"),
            (
                wire,
                "build-dependencies.hya-proto-build",
                "dependencies.hya-proto-build",
            ),
            ("Cargo.lock.abi", ",'hya-proto-build'", ""),
            ("Cargo.lock.abi", ",'hya-protojson'", ""),
        ] {
            let sdk = fixture(SdkLayout::WithProtocolSupport)?;
            let path = sdk.path().join(file);
            let text = fs::read_to_string(&path)?;
            assert!(text.contains(original));
            fs::write(path, text.replace(original, wrong))?;
            assert!(
                SdkLayout::read(sdk.path(), "native").is_err(),
                "{file}: {original}"
            );
        }
        Ok(())
    }

    #[test]
    fn sdk_layout_rejects_unknown_and_inconsistent_archives() -> Result<()> {
        let tmp = fixture(SdkLayout::Legacy)?;
        let manifest = tmp.path().join("abi-manifest.json");
        let mut info: serde_json::Value = serde_json::from_slice(&fs::read(&manifest)?)?;
        for value in [
            json!(1),
            json!(2),
            json!(3),
            json!(4),
            json!(null),
            json!("1"),
        ] {
            info["sdk_layout"] = value.clone();
            fs::write(&manifest, info.to_string())?;
            assert_eq!(SdkLayout::read(tmp.path(), "native").is_ok(), value == 1);
        }
        info["sdk_layout"] = json!(1);
        info["abi_major"] = json!(2);
        fs::write(&manifest, info.to_string())?;
        assert!(SdkLayout::read(tmp.path(), "native").is_err());
        let undeclared = fixture(SdkLayout::WithDomain)?;
        info["abi_major"] = json!(3);
        info.as_object_mut()
            .context("manifest must be an object")?
            .remove("sdk_layout");
        fs::write(
            undeclared.path().join("abi-manifest.json"),
            info.to_string(),
        )?;
        assert!(SdkLayout::read(undeclared.path(), "native").is_err());
        for (file, before, after) in [
            ("Cargo.toml", "crates/hya-domain", "crates/other"),
            ("Cargo.lock.abi", "name='hya-domain'", "name='other'"),
            (
                "Cargo.lock.abi",
                "dependencies=['hya-domain']",
                "dependencies=[]",
            ),
            (
                "crates/hya-native-v3-wire/Cargo.toml",
                "../hya-domain",
                "../../other",
            ),
        ] {
            let sdk = fixture(SdkLayout::WithDomain)?;
            let path = sdk.path().join(file);
            let original = fs::read_to_string(&path)?;
            assert!(original.contains(before));
            fs::write(&path, original.replace(before, after))?;
            assert!(
                SdkLayout::read(sdk.path(), "native").is_err(),
                "{file}: {before}"
            );
        }
        let sdk = fixture(SdkLayout::WithDomain)?;
        fs::remove_dir_all(sdk.path().join("crates/hya-domain"))?;
        assert!(SdkLayout::read(sdk.path(), "native").is_err());
        Ok(())
    }
}
