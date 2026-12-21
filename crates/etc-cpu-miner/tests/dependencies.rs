//! The CPU miner reaches the node only through `etc-mining`'s public API.

use std::collections::BTreeSet;

/// Workspace crates named by any dependency section, by key or by `package = "..."`.
fn workspace_dependencies(manifest: &str) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut in_deps = false;
    for line in manifest.lines() {
        let line = line.split('#').next().unwrap_or("").trim();
        if let Some(header) = line.strip_prefix('[') {
            let header = header.trim_end_matches(']').trim();
            let segments: Vec<&str> =
                header.split('.').map(|s| s.trim().trim_matches('"')).collect();
            let section = segments.iter().position(|s| s.ends_with("dependencies"));
            in_deps = section.is_some();
            // `[dependencies.etc-node]` names the crate in the header itself.
            if let Some(name) = section.and_then(|i| segments.get(i + 1)) {
                found.insert(name.replace('_', "-"));
            }
        } else if let Some((key, value)) = line.split_once('=') {
            let key = key.trim().trim_matches('"');
            if in_deps {
                found.insert(key.split('.').next().unwrap_or(key).trim().replace('_', "-"));
            }
            // A renamed dependency (`package = "etc-node"`), inline or as its own key.
            if key == "package" || (in_deps && value.contains("package")) {
                let rest = value.split("package").nth(1).unwrap_or(value);
                found.insert(rest.split('"').nth(1).unwrap_or("").replace('_', "-"));
            }
        }
    }
    found.into_iter().filter(|n| n.starts_with("etc-")).collect()
}

#[test]
fn cpu_miner_depends_only_on_etc_mining_and_etc_etchash() {
    let manifest = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))
        .expect("manifest is readable");
    let found = workspace_dependencies(&manifest);
    let allowed: BTreeSet<String> =
        ["etc-etchash", "etc-mining"].into_iter().map(String::from).collect();
    assert_eq!(found, allowed, "the CPU miner may name only these workspace crates");
}

#[test]
fn the_parser_sees_renames_table_headers_and_target_sections() {
    let manifest = r#"
[dependencies]
node = { package = "etc-node", workspace = true }
etc_sync.workspace = true

[dependencies.etc-engine]
workspace = true

[target.'cfg(unix)'.dev-dependencies]
etc-network = { workspace = true }

[package]
name = "etc-cpu-miner"
"#;
    let found = workspace_dependencies(manifest);
    let expected: BTreeSet<String> = ["etc-node", "etc-sync", "etc-engine", "etc-network"]
        .into_iter()
        .map(String::from)
        .collect();
    assert_eq!(found, expected);
}
