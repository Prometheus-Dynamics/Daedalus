//! Taking a plugin out: refused while a run holds steps of it, and otherwise its nodes, its
//! backends and the plans made with them leave the host, under the lock planning takes.

use std::string::String;
use std::vec::Vec;

use daedalus_made::Bound;
use daedalus_wire::service::{ErrorCode, PluginOut, ServiceError};

use super::{Engine, ServiceHost, lock};

/// The backends a bound plan's steps were compiled by, sorted: what a run of it holds.
pub(crate) fn uses(bound: &Bound) -> Vec<String> {
    let mut used: Vec<String> = bound
        .facts
        .nodes
        .iter()
        .filter_map(|node| bound.backend(node.backend?))
        .map(|(id, _)| String::from(id))
        .collect();
    used.sort_unstable();
    used.dedup();
    used
}

/// `a`, `a and b`, `a, b and c`.
fn listed(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => std::format!("{} and {last}", rest.join(", ")),
    }
}

impl ServiceHost {
    /// Takes the plugin `name` out, as the `take_out_plugin` op does: its nodes leave the
    /// registry, its backends leave the host, and the plans the cache made with them go too.
    /// Refused, naming each run and its state, while a run, going or cancelled and still loaded,
    /// holds steps of it: take-out never pulls a body out from under a graph. A host that loads no
    /// plugins refuses it as it refuses a load.
    pub fn take_out_plugin(&self, name: &str) -> Result<PluginOut, ServiceError> {
        let mut engine = lock(&self.engine);
        let Engine {
            registry,
            backends,
            plugins,
            loaded,
            taken_out,
            ..
        } = &mut *engine;
        let loader = super::loader(plugins)?;
        let Some(brought) = loader.plugin_backends(name) else {
            let why = match taken_out.contains(name) {
                true => std::format!("plugin `{name}` is not loaded: it was taken out already"),
                false if loaded.is_empty() => {
                    std::format!("plugin `{name}` is not loaded: no plugin is")
                }
                false => std::format!(
                    "plugin `{name}` is not loaded: loaded are `{}`",
                    loaded.join("`, `")
                ),
            };
            return Err(ServiceError::new(ErrorCode::PluginError, why));
        };
        let users: Vec<String> = super::read_lock(&self.runs)
            .values()
            .filter(|run| lock(&run.uses).iter().any(|id| brought.contains(id)))
            .map(|run| run.named())
            .collect();
        if !users.is_empty() {
            let (graphs, them) = match users.len() {
                1 => ("graph", "it"),
                _ => ("graphs", "them"),
            };
            return Err(ServiceError::new(
                ErrorCode::Busy,
                std::format!(
                    "plugin `{name}` is in use by {graphs} {}: stop {them} first",
                    listed(&users)
                ),
            ));
        }
        let Some(taken) = loader.take_out(name, registry, backends) else {
            return Err(ServiceError::new(
                ErrorCode::Unsupported,
                std::format!("this host's loader cannot take plugin `{name}` out"),
            ));
        };
        loaded.retain(|known| known != name);
        taken_out.insert(String::from(name));
        engine.env_epoch = engine.env_epoch.wrapping_add(1);
        #[cfg(feature = "planner")]
        engine
            .cache
            .retain(|plan| !plan.backends.iter().any(|id| brought.contains(id)));
        Ok(taken)
    }
}
