//! The plugins a host holds, by name: what joins a plugin into a host's registry and backend list,
//! and what takes it out again. The set keeps no plugin open itself: the backends it adds hold
//! their plugin, so a plugin taken out closes once nothing else holds a value of it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use daedalus_backend::Backend;
use daedalus_registry::{RegError, Registry};
use daedalus_types::TypeKey;

use crate::{Generation, Plugin, PluginBackend};

/// One plugin the set holds.
struct Held {
    path: PathBuf,
    generation: u64,
    backends: Vec<String>,
    /// Foreign-handle type keys this plugin declared in its declarations.
    foreign: Vec<TypeKey>,
    /// Every generation of the name loaded and not yet seen closed: an older one stays open while
    /// a value of it is held.
    probes: Vec<Weak<Generation>>,
}

/// What taking a plugin out took.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct TakenPlugin {
    pub name: String,
    /// The generation taken out.
    pub generation: u64,
    /// The file it was loaded from.
    pub path: PathBuf,
    /// The nodes that left the registry, conversions among them, sorted by id.
    pub nodes: Vec<String>,
    /// The backends that left the host's list.
    pub backends: Vec<String>,
    /// True when no generation of the plugin is open any more, read once the host's list let go
    /// of its backends. False while a value of it (bytes it made, a handle it made, a step) is
    /// still held somewhere: the library closes when the last one is dropped.
    pub library_closed: bool,
}

/// The plugins a host holds, by name. See the module.
#[derive(Default)]
pub struct PluginSet {
    held: BTreeMap<String, Held>,
    /// Foreign-handle type keys explicitly registered on the set by the host.
    explicit_foreign: Vec<TypeKey>,
    /// Deduplicated union of `explicit_foreign` and every held plugin's declared foreign types,
    /// shared with every [`PluginBackend`] added through this set so load order never matters.
    shared_foreign: Arc<Mutex<Vec<TypeKey>>>,
}

impl PluginSet {
    pub fn new() -> PluginSet {
        PluginSet::default()
    }

    /// Lists `key` as a type whose values cross plugins as foreign handles (`OWNER_FOREIGN`).
    /// Applies to plugins already in the set and plugins added later.
    #[must_use]
    pub fn with_foreign(mut self, key: TypeKey) -> PluginSet {
        self.add_foreign(key);
        self
    }

    /// Lists `key` as a foreign-handle type on this set (see [`PluginSet::with_foreign`]).
    pub fn add_foreign(&mut self, key: TypeKey) {
        if !self.explicit_foreign.contains(&key) {
            self.explicit_foreign.push(key);
            self.refresh_foreign();
        }
    }

    /// All foreign-handle type keys currently known to this set: those added via
    /// [`PluginSet::with_foreign`] / [`PluginSet::add_foreign`] plus those declared by loaded
    /// plugins.
    pub fn foreign_types(&self) -> Vec<TypeKey> {
        self.shared_foreign
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn refresh_foreign(&self) {
        let mut all = self.explicit_foreign.clone();
        for held in self.held.values() {
            for key in &held.foreign {
                if !all.contains(key) {
                    all.push(key.clone());
                }
            }
        }
        *self
            .shared_foreign
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = all;
    }

    /// Joins `plugin` into `registry` and `backends`, and holds it by name. A node an earlier
    /// generation of it already registered is the same node, whose body now runs from the new
    /// library; anything else that does not join is an error, with nothing of the plugin added.
    /// Its codecs' conversions and copy-refused type rules join too: without them the planner has
    /// nothing to place between the plugin's own types and the rest, or would miss refused copies.
    /// Any foreign-handle types the plugin declares are propagated across every backend in the
    /// set regardless of load order. Each backend replaces one of the same id, whose library stays
    /// open until the last step compiled from it is released.
    pub fn add(
        &mut self,
        plugin: Plugin,
        registry: &mut Registry,
        backends: &mut Vec<Arc<dyn Backend>>,
    ) -> Result<Arc<Plugin>, String> {
        let path = plugin.generation().path().clone();
        let mut joined = registry.clone();
        for key in plugin.refused() {
            let key = TypeKey::shared(key)
                .map_err(|_| format!("{}: invalid type rule key `{key}`", path.display()))?;
            joined
                .refuse_copy(key)
                .map_err(|error| format!("{}: type rule: {error}", path.display()))?;
        }
        for decl in plugin.nodes().iter().chain(plugin.conversions()) {
            match joined.register_owned(decl.clone()) {
                Ok(()) | Err(RegError::DuplicateBody { .. }) => {}
                Err(error) => {
                    return Err(format!("{}: node `{}`: {error}", path.display(), decl.id));
                }
            }
        }
        *registry = joined;
        let plugin = Arc::new(plugin);
        let ids: Vec<String> = plugin
            .backends()
            .iter()
            .map(|backend| backend.id().to_owned())
            .collect();
        for index in 0..ids.len() {
            let backend = PluginBackend::new(Arc::clone(&plugin), index);
            #[cfg(not(daedalus_abi_baseline))]
            let backend = backend.with_shared_foreign(Arc::clone(&self.shared_foreign));
            let wrapped: Arc<dyn Backend> = Arc::new(backend);
            backends.retain(|known| known.id() != wrapped.id());
            backends.push(wrapped);
        }
        // A backend this plugin brought is no longer another plugin's to take out.
        for other in self.held.values_mut() {
            other.backends.retain(|id| !ids.contains(id));
        }
        let name = plugin.name().to_owned();
        let mut probes = self
            .held
            .remove(&name)
            .map(|held| held.probes)
            .unwrap_or_default();
        probes.retain(|probe| probe.strong_count() > 0);
        probes.push(plugin.generation_probe());
        let foreign = plugin.foreign_types().to_vec();
        self.held.insert(
            name,
            Held {
                path,
                generation: plugin.generation().number(),
                backends: ids,
                foreign,
                probes,
            },
        );
        self.refresh_foreign();
        Ok(plugin)
    }

    /// The names held, in order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.held.keys().map(String::as_str)
    }

    /// The backends the plugin `name` brought, or `None` when no plugin of that name is held.
    pub fn backends_of(&self, name: &str) -> Option<&[String]> {
        self.held.get(name).map(|held| held.backends.as_slice())
    }

    /// The file the plugin `name` was last loaded from.
    pub fn path_of(&self, name: &str) -> Option<&Path> {
        self.held.get(name).map(|held| held.path.as_path())
    }

    /// Takes the plugin `name` out: its bodies and every node left with no body leave
    /// `registry`, its backends leave `backends`, and the set lets go of it. `None` when no plugin
    /// of that name is held. The caller checks first that nothing it runs uses the plugin: this
    /// takes it out whatever holds its steps, and a step still held keeps its library open.
    pub fn take_out(
        &mut self,
        name: &str,
        registry: &mut Registry,
        backends: &mut Vec<Arc<dyn Backend>>,
    ) -> Option<TakenPlugin> {
        let held = self.held.remove(name)?;
        self.refresh_foreign();
        let ids: Vec<&str> = held.backends.iter().map(String::as_str).collect();
        let taken = registry.take_out(&ids);
        backends.retain(|backend| !ids.contains(&backend.id()));
        // Read after the list let go of the backends, so only what is held elsewhere keeps it.
        let library_closed = held.probes.iter().all(|probe| probe.strong_count() == 0);
        Some(TakenPlugin {
            name: name.to_owned(),
            generation: held.generation,
            path: held.path,
            nodes: taken.nodes.iter().map(|id| (*id).to_owned()).collect(),
            backends: held.backends,
            library_closed,
        })
    }
}
