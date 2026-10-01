//! Assets written outside sewers, definition files, and the inputs a run
//! consumed.
//!
//! A file with only `assets:` declares assets that other systems write
//! (they report materializations through the API). `serve` loads such
//! files next to DAG files:
//!
//! ```yaml
//! assets:
//!   - key: lake/fx_rates
//!     partitions: { daily: { start: 2026-01-01 } }
//!     description: Pushed by the treasury export.
//! ```

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::dag::{Dag, DagError, is_valid_asset_key};
use crate::partition::{Partitions, PartitionsDef};
use crate::runner::RunnerRegistry;

/// An asset written outside sewers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetDef {
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitions: Option<PartitionsDef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Where it lives (see [`crate::location`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AssetsFile {
    assets: Vec<AssetDef>,
}

/// What a definition file holds.
#[derive(Debug, Clone)]
pub enum Definition {
    Dag(Box<Dag>),
    /// External assets (a file with only `assets:`).
    Assets(Vec<AssetDef>),
}

impl Definition {
    /// Loads a DAG file (or program) or an assets file (see
    /// [`Dag::from_yaml_file`]).
    pub fn from_yaml_file(
        path: impl AsRef<Path>,
        runners: &RunnerRegistry,
    ) -> Result<Self, DagError> {
        let path = path.as_ref();
        let text = crate::source::read(path)?;
        let base = path
            .parent()
            .map(Path::to_owned)
            .unwrap_or_else(|| PathBuf::from("."));
        let base = std::path::absolute(&base).unwrap_or(base);
        Self::from_yaml_str(&text, &base, runners)
    }

    pub fn from_yaml_str(
        text: &str,
        base_dir: &Path,
        runners: &RunnerRegistry,
    ) -> Result<Self, DagError> {
        let value: serde_yaml_ng::Value = serde_yaml_ng::from_str(text).map_err(DagError::Yaml)?;
        let is_assets = value
            .as_mapping()
            .is_some_and(|m| m.contains_key("assets") && !m.contains_key("name"));
        if is_assets {
            let file: AssetsFile = serde_yaml_ng::from_value(value).map_err(DagError::Yaml)?;
            check_assets(&file.assets)?;
            Ok(Self::Assets(file.assets))
        } else {
            Ok(Self::Dag(Box::new(Dag::from_yaml_str(
                text, base_dir, runners,
            )?)))
        }
    }
}

/// Validates external asset definitions.
pub fn check_assets(defs: &[AssetDef]) -> Result<(), DagError> {
    let invalid = |key: &str, reason: String| DagError::InvalidAsset {
        key: key.to_owned(),
        reason,
    };
    if defs.is_empty() {
        return Err(invalid(
            "",
            "an assets file needs at least one asset".into(),
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for def in defs {
        if !is_valid_asset_key(&def.key) {
            return Err(invalid(
                &def.key,
                "keys are `/`-separated parts of lowercase letters, digits, `_`, `-` and `.`"
                    .into(),
            ));
        }
        if !seen.insert(&def.key) {
            return Err(invalid(&def.key, "defined twice".into()));
        }
        if let Some(p) = &def.partitions {
            Partitions::new(p).map_err(|e| invalid(&def.key, e.to_string()))?;
        }
        if let Some(location) = &def.location {
            crate::location::check(location, def.partitions.is_some())
                .map_err(|reason| invalid(&def.key, reason))?;
        }
    }
    for (i, a) in defs.iter().enumerate() {
        let Some(la) = &a.location else { continue };
        for b in &defs[i + 1..] {
            if b.location
                .as_deref()
                .is_some_and(|lb| crate::location::overlap(la, lb))
            {
                return Err(DagError::OverlappingLocations {
                    first: a.key.clone(),
                    second: b.key.clone(),
                });
            }
        }
    }
    Ok(())
}

/// One input a run consumed: which materialization of which partition of
/// which asset.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ConsumedInput {
    pub asset: String,
    pub partition: Option<String>,
    /// The [`crate::store::Materialization::id`].
    pub materialization: u64,
}

/// A short, stable hash of a set of consumed inputs (order doesn't matter),
/// for naming the run that consumes them.
pub fn inputs_hash(inputs: &[ConsumedInput]) -> String {
    use sha2::{Digest, Sha256};
    let mut sorted: Vec<&ConsumedInput> = inputs.iter().collect();
    sorted.sort();
    let mut h = Sha256::new();
    // Length-prefixed fields, so no key can mimic a separator.
    for i in sorted {
        h.update((i.asset.len() as u64).to_le_bytes());
        h.update(i.asset.as_bytes());
        match &i.partition {
            None => h.update([0]),
            Some(p) => {
                h.update([1]);
                h.update((p.len() as u64).to_le_bytes());
                h.update(p.as_bytes());
            }
        }
        h.update(i.materialization.to_le_bytes());
    }
    h.finalize()[..6]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(yaml: &str) -> Result<Definition, DagError> {
        Definition::from_yaml_str(yaml, Path::new("/"), &RunnerRegistry::new())
    }

    #[test]
    fn loads_dag_and_asset_files() {
        match load("name: d\ntasks:\n  - { id: a, run: { type: empty } }\n").unwrap() {
            Definition::Dag(dag) => assert_eq!(dag.name(), "d"),
            other => panic!("expected a DAG, got {other:?}"),
        }
        let assets = match load(
            "assets:\n  - key: lake/fx_rates\n    partitions: { daily: { start: 2026-01-01 } }\n    description: From treasury.\n  - { key: ref/countries }\n",
        )
        .unwrap()
        {
            Definition::Assets(a) => a,
            other => panic!("expected assets, got {other:?}"),
        };
        assert_eq!(assets.len(), 2);
        assert_eq!(assets[0].key, "lake/fx_rates");
        assert!(assets[0].partitions.is_some());
        assert_eq!(assets[0].description.as_deref(), Some("From treasury."));
        assert_eq!(assets[1].partitions, None);
    }

    #[test]
    fn asset_files_may_say_where_assets_live() {
        match load(
            "assets:\n  - { key: lake/fx, partitions: { daily: { start: 2026-01-01 } }, location: \"s3://treasury/fx/{partition}/\" }\n",
        )
        .unwrap()
        {
            Definition::Assets(defs) => {
                assert_eq!(defs[0].location.as_deref(), Some("s3://treasury/fx/{partition}/"));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn rejects_bad_asset_files() {
        for bad in [
            "assets:\n  - { key: Bad Key }\n",
            "assets:\n  - { key: a }\n  - { key: a }\n",
            "assets:\n  - { key: a, partitions: { daily: { start: someday } } }\n",
            "assets:\n  - { key: a, owner: me }\n",
            "assets: []\n",
            "assets:\n  - { key: a, location: \"relative/path\" }\n",
            "assets:\n  - { key: a, location: \"s3://x/{partition}/\" }\n",
            "assets:\n  - { key: a, location: \"s3://x/\" }\n  - { key: b, location: \"s3://x/b/\" }\n",
        ] {
            assert!(load(bad).is_err(), "{bad} was accepted");
        }
    }

    fn input(asset: &str, partition: Option<&str>, id: u64) -> ConsumedInput {
        ConsumedInput {
            asset: asset.into(),
            partition: partition.map(Into::into),
            materialization: id,
        }
    }

    #[test]
    fn hashes_inputs_regardless_of_order() {
        let a = [input("x", Some("p"), 1), input("y", None, 2)];
        let b = [input("y", None, 2), input("x", Some("p"), 1)];
        assert_eq!(inputs_hash(&a), inputs_hash(&b));
        assert_eq!(inputs_hash(&a).len(), 12);
        // Any difference changes it.
        for other in [
            [input("x", Some("p"), 3), input("y", None, 2)],
            [input("x", Some("q"), 1), input("y", None, 2)],
            [input("x", None, 1), input("y", None, 2)],
            [input("z", Some("p"), 1), input("y", None, 2)],
        ] {
            assert_ne!(inputs_hash(&a), inputs_hash(&other));
        }
        // A partition key that looks like a separator can't collide.
        assert_ne!(
            inputs_hash(&[input("a", Some("b"), 1)]),
            inputs_hash(&[input("a\0b", None, 1)])
        );
    }
}
