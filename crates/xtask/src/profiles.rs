#[cfg(test)]
use std::fs;
use std::path::Path;

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RegistryProfile {
    schema_version: u32,
    name: String,
    version: String,
    description: String,
    bundles: Vec<String>,
}

const DEFAULT: &[&str] = &[
    "hya/core-agents",
    "hya/core-skills",
    "hya/core-commands",
    "hya/basic-tui-components",
    "hya/provider-anthropic",
    "hya/provider-google",
    "hya/provider-openai",
    "hya/provider-grok",
    "hya/coding-extras",
    "hya/workspace-files",
    "hya/multi-agent",
    "hya/network",
    "hya/agent-channels",
    "hya/goal",
    "hya/loop",
    "hya/workflow",
    "hya/plan",
    "hya/compaction",
    "hya/session-title",
    "hya/direct-shell",
];

pub fn run(args: Vec<String>) -> Result<()> {
    let [flag, out] = args.as_slice() else {
        anyhow::bail!("usage: generate-profiles --out <DIR>");
    };
    ensure!(
        flag == "--out" && !out.is_empty(),
        "usage: generate-profiles --out <DIR>"
    );
    let out = Path::new(out);
    for (name, desc, bundles) in [
        ("default", "All first-party bundles", DEFAULT),
        ("minimal", "Lightweight coding setup", &DEFAULT[..10]),
        ("providers", "Model providers", &DEFAULT[4..8]),
        (
            "tui",
            "Terminal UI components and static presets",
            &DEFAULT[..4],
        ),
    ] {
        let p = RegistryProfile {
            schema_version: 1,
            name: name.into(),
            version: "1.0.0".into(),
            description: desc.into(),
            bundles: bundles.iter().map(|&s| s.into()).collect(),
        };
        crate::workspace::write_file(
            &out.join(format!("{name}.json")),
            serde_json::to_string_pretty(&p)? + "\n",
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn generates_deterministic_registry_profiles() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let (first, second) = (temp.path().join("first"), temp.path().join("second"));
        for dir in [&first, &second] {
            run(vec!["--out".into(), dir.display().to_string()])?;
        }
        let first_party: BTreeSet<_> = DEFAULT.iter().copied().collect();
        assert_eq!(first_party.len(), 20);
        assert!(!first_party.contains("hya/hashline"));
        assert_eq!(fs::read_dir(&first)?.count(), 4);
        for (name, count) in [
            ("default", 20),
            ("minimal", 10),
            ("providers", 4),
            ("tui", 4),
        ] {
            let json = fs::read(first.join(format!("{name}.json")))?;
            assert_eq!(json, fs::read(second.join(format!("{name}.json")))?);
            let p: RegistryProfile = serde_json::from_slice(&json)?;
            let ids: BTreeSet<_> = p.bundles.iter().map(String::as_str).collect();
            assert_eq!(
                (
                    p.schema_version,
                    p.name.as_str(),
                    p.version.as_str(),
                    ids.len()
                ),
                (1, name, "1.0.0", count)
            );
            assert!(!p.description.is_empty() && ids.is_subset(&first_party));
        }
        Ok(())
    }
}
