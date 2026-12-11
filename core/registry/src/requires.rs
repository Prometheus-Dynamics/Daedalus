//! What a graph needs of a host: the packages its nodes come from. A host writes this into a
//! document it stores, and checks it when it loads one, so a graph that needs a package the host
//! lacks, or a newer one than it has, is refused by the package's name before anything is planned.

#![cfg(feature = "std")]

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use daedalus_graph::{GraphBody, GraphDoc, GroupDef, NodeKindDoc, Requirement};

use crate::Registry;

/// Why a document's `requires` is not met by a registry.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequireError {
    /// No node here comes from the provider.
    Missing { id: String, version: Option<String> },
    /// The host has the provider at a version the requirement doesn't accept.
    Version {
        id: String,
        required: String,
        has: String,
    },
    /// The provider's nodes carry no version to compare: a plugin's do not.
    NoVersion { id: String, required: String },
    /// The requirement's version isn't a version such as `1.4.2` or `1.4.2-rc.1`.
    Unreadable { id: String, version: String },
}

impl fmt::Display for RequireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RequireError::Missing { id, version: None } => {
                write!(f, "requires `{id}`, and no node from it is registered")
            }
            RequireError::Missing {
                id,
                version: Some(version),
            } => write!(
                f,
                "requires `{id}` {version}, and no node from it is registered"
            ),
            RequireError::Version { id, required, has } => {
                write!(f, "requires `{id}` {required}, and the host has {has}")
            }
            RequireError::NoVersion { id, required } => write!(
                f,
                "requires `{id}` {required}, and the host's `{id}` has no version to compare"
            ),
            RequireError::Unreadable { id, version } => write!(
                f,
                "requires `{id}` at `{version}`, which is not a version such as 1.4.2 or 1.4.2-rc.1"
            ),
        }
    }
}

impl std::error::Error for RequireError {}

/// A version as semver writes it: three numbers, and after a `-` the identifiers of a
/// pre-release (none for a release). Build metadata, after a `+`, is read and set aside: it
/// never orders two versions.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Version<'a> {
    numbers: [u64; 3],
    pre: Vec<&'a str>,
}

/// Whether `text` is dot-separated identifiers of ASCII letters, digits and `-`, none empty.
fn identifiers(text: &str) -> Option<Vec<&str>> {
    let ids: Vec<&str> = text.split('.').collect();
    let good = |id: &&str| {
        !id.is_empty()
            && id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    };
    ids.iter().all(good).then_some(ids)
}

fn numeric(id: &str) -> bool {
    id.bytes().all(|byte| byte.is_ascii_digit())
}

/// `1.4.2`, `1.4`, `1`, `3.0.1-dev`, `2.0.0-rc.1+build.5`. One, two or three numbers, a missing one
/// zero; a pre-release only after all three. A pre-release's numeric identifier has no leading
/// zero, as semver says.
fn version(text: &str) -> Option<Version<'_>> {
    let text = match text.split_once('+') {
        Some((text, build)) => {
            identifiers(build)?;
            text
        }
        None => text,
    };
    let (release, pre) = match text.split_once('-') {
        Some((release, pre)) => (release, Some(pre)),
        None => (text, None),
    };
    let mut numbers = [0u64; 3];
    let mut count = 0;
    for part in release.split('.') {
        if part.is_empty() || !numeric(part) {
            return None;
        }
        *numbers.get_mut(count)? = part.parse().ok()?;
        count += 1;
    }
    let pre = match pre {
        None => Vec::new(),
        Some(pre) => {
            let ids = identifiers(pre)?;
            let leading_zero = |id: &&str| id.len() > 1 && numeric(id) && id.starts_with('0');
            if count != 3 || ids.iter().any(leading_zero) {
                return None;
            }
            ids
        }
    };
    (count > 0).then_some(Version { numbers, pre })
}

/// Semver's order of two pre-releases of one version: identifier by identifier, numbers by value
/// and before words, words by their bytes; where one runs out first, it is the older.
fn pre_order(a: &[&str], b: &[&str]) -> Ordering {
    for (a, b) in a.iter().zip(b) {
        let order = match (numeric(a), numeric(b)) {
            (true, true) => a.len().cmp(&b.len()).then_with(|| a.cmp(b)),
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => a.cmp(b),
        };
        if order != Ordering::Equal {
            return order;
        }
    }
    a.len().cmp(&b.len())
}

/// Whether a host at `has` meets a requirement of `required`.
///
/// - A release meets a release, or a pre-release, on the same major version (the same minor while
///   the major is 0) that is not newer than it: `1.4.2` meets `1.2`, `1.4.2-rc.1` and `1.3.0-dev`.
/// - A pre-release meets only a pre-release of its own three numbers that is not newer than it:
///   `3.0.1-dev` meets `3.0.1-dev`, and `2.0.0-rc.2` meets `2.0.0-rc.1`. It never meets a
///   release, not even an older one, since what it holds is not yet any release.
fn meets(has: &Version<'_>, required: &Version<'_>) -> bool {
    let (has_numbers, wanted) = (has.numbers, required.numbers);
    if !has.pre.is_empty() {
        return !required.pre.is_empty()
            && has_numbers == wanted
            && pre_order(&has.pre, &required.pre) != Ordering::Less;
    }
    let same_line = match wanted[0] {
        0 => has_numbers[0] == 0 && has_numbers[1] == wanted[1],
        major => has_numbers[0] == major,
    };
    same_line && has_numbers >= wanted
}

impl Registry {
    /// Each provider here with its version: the packages the registered nodes come from.
    fn providers(&self) -> BTreeMap<&'static str, &'static str> {
        self.entries()
            .map(|entry| (entry.decl.provider.name, entry.decl.provider.version))
            .filter(|(name, _)| !name.is_empty())
            .collect()
    }

    /// The node ids a registered group is made of, and the groups inside it.
    fn stage_ids(&self, group: &GroupDef, into: &mut BTreeSet<String>) {
        for (_, id) in group.stages {
            if into.insert(id.to_string())
                && let Some(inner) = self.entry(id).and_then(|entry| entry.decl.group)
            {
                self.stage_ids(inner, into);
            }
        }
    }

    /// What `graph` needs of a host: the provider of every node it uses, a stage of a group
    /// included, each once with its version. A host writes this into the document it stores.
    /// A node that isn't registered contributes nothing: planning the graph refuses it by id.
    pub fn requirements(&self, graph: &GraphBody) -> Vec<Requirement> {
        let mut ids = BTreeSet::new();
        for node in &graph.nodes {
            if node.kind != NodeKindDoc::HostBridge {
                ids.insert(node.id.clone());
            }
        }
        for group in &graph.groups {
            ids.extend(group.stages.values().cloned());
        }
        for id in ids.clone() {
            if let Some(group) = self.entry(&id).and_then(|entry| entry.decl.group) {
                self.stage_ids(group, &mut ids);
            }
        }
        let mut found: BTreeMap<&str, &str> = BTreeMap::new();
        for id in &ids {
            if let Some(entry) = self.entry(id) {
                let provider = entry.decl.provider;
                if !provider.name.is_empty() {
                    found.insert(provider.name, provider.version);
                }
            }
        }
        found
            .into_iter()
            .map(|(name, version)| Requirement {
                id: name.to_string(),
                version: (!version.is_empty()).then(|| version.to_string()),
            })
            .collect()
    }

    /// Checks a document's `requires` against what is registered, and gives every requirement
    /// that isn't met. A requirement names a provider and may give a version. With no version,
    /// any version of the provider will do. With one, the host's must meet it as `meets` says:
    /// compatible and at least as new, a pre-release meeting only a pre-release of its own
    /// version. A host calls this when it is given a document, before it stores or plans it.
    pub fn check_requires(&self, doc: &GraphDoc) -> Result<(), Vec<RequireError>> {
        let providers = self.providers();
        let mut errors = Vec::new();
        for requirement in &doc.requires {
            let id = requirement.id.clone();
            let Some(&has) = providers.get(id.as_str()) else {
                errors.push(RequireError::Missing {
                    id,
                    version: requirement.version.clone(),
                });
                continue;
            };
            let Some(required) = &requirement.version else {
                continue;
            };
            let Some(wanted) = version(required) else {
                errors.push(RequireError::Unreadable {
                    id,
                    version: required.clone(),
                });
                continue;
            };
            match version(has) {
                Some(has) if meets(&has, &wanted) => {}
                Some(_) => errors.push(RequireError::Version {
                    id,
                    required: required.clone(),
                    has: has.to_string(),
                }),
                None => errors.push(RequireError::NoVersion {
                    id,
                    required: required.clone(),
                }),
            }
        }
        match errors.is_empty() {
            true => Ok(()),
            false => Err(errors),
        }
    }
}
