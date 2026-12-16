//! Made plans on the listener: stored by name, bound when a run starts on one, and the answers a
//! host built without the planner gives to the ops that need it.

use std::collections::BTreeSet;
use std::string::String;
use std::sync::Arc;
use std::vec::Vec;

use daedalus_backend::{Backend, PortRef};
use daedalus_made::{Bound, bind_with_wire_outputs, decode};
use daedalus_wire::service::{ErrorCode, Reply, ServiceError, StartConfig};

use super::{Engine, ServiceHost, lock};

fn refuse(code: ErrorCode, message: impl Into<String>) -> ServiceError {
    ServiceError::new(code, message)
}

impl Engine {
    pub(crate) fn backends(&self) -> Vec<&dyn Backend> {
        self.backends.iter().map(|backend| &**backend).collect()
    }

    /// The bound plan a run of `name` starts on, along with its served plan explanation JSON
    /// when planned from a stored graph on this host. With the planner, a stored graph is planned
    /// now; otherwise a stored made plan is bound to this host's backends and registry. A made
    /// plan was planned with its merging and priority already, so a run can't ask for other ones.
    pub(crate) fn bound_explained(
        &self,
        session: &str,
        name: &str,
        config: &StartConfig,
    ) -> Result<(Bound, Option<String>), ServiceError> {
        self.bound_explained_tapped(session, name, config, &[])
    }

    pub(crate) fn bound_explained_tapped(
        &self,
        session: &str,
        name: &str,
        config: &StartConfig,
        wire_outputs: &[PortRef],
    ) -> Result<(Bound, Option<String>), ServiceError> {
        if let Some(builtin) = &self.builtin_backend {
            builtin.set_active_graph(name);
        }
        #[cfg(feature = "planner")]
        if self
            .graphs
            .get(session)
            .is_some_and(|graphs| graphs.contains_key(name))
        {
            let planned = self.plan_steps_tapped(session, name, config, wire_outputs)?;
            let explain = daedalus_planner::explain::json::to_json(
                &daedalus_planner::explain::explain_served_plan(&planned),
            )
            .ok();
            return Ok((Bound::from(planned), explain));
        }
        let Some(made) = self.plans.get(session).and_then(|plans| plans.get(name)) else {
            return Err(refuse(
                ErrorCode::UnknownGraph,
                std::format!("session `{session}` has no graph or plan `{name}`"),
            ));
        };
        if config.unmerged || !config.priority.is_empty() {
            return Err(refuse(
                ErrorCode::Unsupported,
                "a made plan has its merging and priority fixed when it is made; make it again \
                 with the options a run needs",
            ));
        }
        let bound = bind_with_wire_outputs(made, &self.registry, &self.backends(), wire_outputs)
            .map_err(|error| {
                let why = match &error {
                    daedalus_made::BindError::NoBackend { backend } => self
                        .plugins
                        .as_ref()
                        .and_then(|plugins| plugins.missing_backend(backend)),
                    _ => None,
                };
                let text = self.planning_text(error.to_string());
                ServiceError::planning(
                    match why {
                        Some(why) => format!("{text}; {why}"),
                        None => text,
                    },
                    Vec::new(),
                )
            })?;
        Ok((bound, None))
    }

    /// The sessions that hold a graph or a plan.
    pub(crate) fn stored_sessions(&self) -> Vec<String> {
        let held = self.plans.keys().cloned();
        #[cfg(feature = "planner")]
        let held = held.chain(self.graphs.keys().cloned());
        let sessions: BTreeSet<String> = held.collect();
        sessions.into_iter().collect()
    }

    /// The names of the graphs and plans a session holds.
    pub(crate) fn stored_names(&self, session: &str) -> Vec<String> {
        let held = self
            .plans
            .get(session)
            .into_iter()
            .flat_map(|plans| plans.keys().cloned());
        #[cfg(feature = "planner")]
        let held = held.chain(
            self.graphs
                .get(session)
                .into_iter()
                .flat_map(|graphs| graphs.keys().cloned()),
        );
        let names: BTreeSet<String> = held.collect();
        names.into_iter().collect()
    }
}

impl ServiceHost {
    /// Stores a made plan under `name` in `session`, as the `put_plan` op does. A graph of the same
    /// name is replaced by it. The bytes are read again when a run starts on the plan.
    pub fn put_plan(&self, session: &str, name: &str, bytes: &[u8]) -> Result<(), ServiceError> {
        if name.is_empty() {
            return Err(refuse(ErrorCode::InvalidRequest, "a plan needs a name"));
        }
        let made =
            decode(bytes).map_err(|error| refuse(ErrorCode::InvalidRequest, error.to_string()))?;
        let mut engine = lock(&self.engine);
        #[cfg(feature = "planner")]
        if let Some(graphs) = engine.graphs.get_mut(session) {
            graphs.remove(name);
        }
        engine
            .plans
            .entry(String::from(session))
            .or_default()
            .insert(String::from(name), Arc::new(made));
        Ok(())
    }

    pub(super) fn delete_graph(&self, session: &str, name: &str) -> Result<Reply, ServiceError> {
        if name.is_empty() {
            return Err(refuse(ErrorCode::InvalidRequest, "a graph needs a name"));
        }
        let mut engine = lock(&self.engine);
        let mut removed = false;
        #[cfg(feature = "planner")]
        if let Some(graphs) = engine.graphs.get_mut(session) {
            if graphs.remove(name).is_some() {
                removed = true;
            }
            if graphs.is_empty() {
                engine.graphs.remove(session);
            }
        }
        if let Some(plans) = engine.plans.get_mut(session) {
            if plans.remove(name).is_some() {
                removed = true;
            }
            if plans.is_empty() {
                engine.plans.remove(session);
            }
        }
        if !removed {
            return Err(refuse(
                ErrorCode::UnknownGraph,
                std::format!("session `{session}` has no graph or plan `{name}`"),
            ));
        }
        Ok(Reply::Ack)
    }

    pub(super) fn rename_graph(
        &self,
        session: &str,
        from: &str,
        to: &str,
    ) -> Result<Reply, ServiceError> {
        if from.is_empty() || to.is_empty() {
            return Err(refuse(ErrorCode::InvalidRequest, "a graph needs a name"));
        }
        let mut engine = lock(&self.engine);
        #[cfg(feature = "planner")]
        let in_graphs = engine
            .graphs
            .get(session)
            .is_some_and(|graphs| graphs.contains_key(from));
        #[cfg(not(feature = "planner"))]
        let in_graphs = false;
        let in_plans = engine
            .plans
            .get(session)
            .is_some_and(|plans| plans.contains_key(from));
        if !in_graphs && !in_plans {
            return Err(refuse(
                ErrorCode::UnknownGraph,
                std::format!("session `{session}` has no graph or plan `{from}`"),
            ));
        }
        if from == to {
            return Ok(Reply::Ack);
        }
        #[cfg(feature = "planner")]
        let target_in_graphs = engine
            .graphs
            .get(session)
            .is_some_and(|graphs| graphs.contains_key(to));
        #[cfg(not(feature = "planner"))]
        let target_in_graphs = false;
        let target_in_plans = engine
            .plans
            .get(session)
            .is_some_and(|plans| plans.contains_key(to));
        if target_in_graphs || target_in_plans {
            return Err(refuse(
                ErrorCode::InvalidRequest,
                std::format!("session `{session}` already has a graph or plan `{to}`"),
            ));
        }
        #[cfg(feature = "planner")]
        if in_graphs
            && let Some(graphs) = engine.graphs.get_mut(session)
            && let Some(graph) = graphs.remove(from)
        {
            graphs.insert(String::from(to), graph);
        }
        if in_plans
            && let Some(plans) = engine.plans.get_mut(session)
            && let Some(plan) = plans.remove(from)
        {
            plans.insert(String::from(to), plan);
        }
        Ok(Reply::Ack)
    }
}

/// The answer a host built without the planner gives to an op that needs it.
#[cfg(not(feature = "planner"))]
fn no_planner() -> ServiceError {
    refuse(
        ErrorCode::Unsupported,
        "this host was built without the planner; store a made plan with put_plan",
    )
}

#[cfg(not(feature = "planner"))]
impl ServiceHost {
    pub(super) fn put_graph(
        &self,
        _session: &str,
        _name: &str,
        _json: &str,
    ) -> Result<daedalus_wire::service::Reply, ServiceError> {
        Err(no_planner())
    }

    pub(super) fn patch_graph(
        &self,
        _session: &str,
        _name: &str,
        _patch: &str,
    ) -> Result<daedalus_wire::service::Reply, ServiceError> {
        Err(no_planner())
    }

    pub(super) fn plan(
        &self,
        _session: &str,
        _name: &str,
        _options: &daedalus_wire::service::PlanOptions,
    ) -> Result<daedalus_wire::service::Reply, ServiceError> {
        Err(no_planner())
    }

    pub(super) fn make_plan(
        &self,
        _session: &str,
        _name: &str,
        _config: &StartConfig,
    ) -> Result<daedalus_wire::service::Reply, ServiceError> {
        Err(no_planner())
    }

    pub(super) fn clear_cache(&self) -> Result<daedalus_wire::service::Reply, ServiceError> {
        Err(no_planner())
    }

    pub(super) fn inspect_graph(
        &self,
        _session: &str,
        _name: &str,
    ) -> Result<daedalus_wire::service::Inspection, ServiceError> {
        Err(no_planner())
    }

    pub(super) fn inspect_cache(&self) -> Result<daedalus_wire::service::Inspection, ServiceError> {
        Err(no_planner())
    }
}
