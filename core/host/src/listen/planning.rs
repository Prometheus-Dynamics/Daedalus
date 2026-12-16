//! Planning on the listener: the ops that store a graph, plan it and make a plan from it. Built
//! only with the planner; a host without it answers these ops with `unsupported` (see `made.rs`).

use std::string::{String, ToString};
use std::sync::Arc;
use std::vec::Vec;

use daedalus_graph::{GraphBody, GraphDoc, GraphPatch};
use daedalus_made::encode;
use daedalus_planner::cache::PlanKey;
use daedalus_planner::edit::patch::apply_patch;
use daedalus_planner::explain::{explain_served_plan, json::to_json};
use daedalus_planner::hash::{graph_bytes, plan_hash, settings_bytes};
use daedalus_planner::lint::lint;
use daedalus_planner::{Config, Form, Planned, plan, solve};
use daedalus_types::fnv1a64;
use daedalus_wire::service::{
    CacheInfo, Diagnostic, ErrorCode, Inspection, PlanForm, PlanOptions, PlanSummary, Reply,
    ServiceError, Severity, StartConfig,
};

use super::{CachedPlan, CachedSettings, Engine, ServiceHost, StoredGraph, lock};

type Answer = Result<Reply, ServiceError>;

fn refuse(code: ErrorCode, message: impl Into<String>) -> ServiceError {
    ServiceError::new(code, message)
}

fn diagnostics(found: &[daedalus_planner::diagnostic::Diagnostic]) -> Vec<Diagnostic> {
    found
        .iter()
        .map(|item| Diagnostic {
            severity: match item.severity {
                daedalus_planner::diagnostic::Severity::Error => Severity::Error,
                daedalus_planner::diagnostic::Severity::Warning => Severity::Warning,
            },
            // The planner's code as it names it in JSON: snake case.
            code: serde_json::to_value(item.code)
                .ok()
                .and_then(|code| code.as_str().map(String::from))
                .unwrap_or_default(),
            message: item.message.clone(),
            node: item.node.clone(),
            port: item.port.clone(),
        })
        .collect()
}

fn form(form: PlanForm) -> Form {
    match form {
        PlanForm::Steps => Form::Steps,
        PlanForm::Blob => Form::Blob,
        PlanForm::Source => Form::Source,
    }
}

/// The code of a diagnostic for a node the registry has no declaration of.
const NODE_MISSING: &str = "node_missing";

impl Engine {
    pub(super) fn stored_graph(
        &self,
        session: &str,
        name: &str,
    ) -> Result<&StoredGraph, ServiceError> {
        self.graphs
            .get(session)
            .and_then(|graphs| graphs.get(name))
            .ok_or_else(|| {
                refuse(
                    ErrorCode::UnknownGraph,
                    std::format!("session `{session}` has no graph `{name}`"),
                )
            })
    }

    pub(super) fn graph(&self, session: &str, name: &str) -> Result<&GraphBody, ServiceError> {
        Ok(&self.stored_graph(session, name)?.graph)
    }

    /// What solving and linting `graph` finds, without planning it.
    pub(super) fn check(&self, graph: &GraphBody) -> Vec<Diagnostic> {
        let config = Config {
            lints: true,
            ..Config::default()
        };
        match solve(graph, &self.registry, &config) {
            Ok(solved) => diagnostics(&lint(&solved, &self.registry)),
            Err(errors) => {
                let found: Vec<_> = errors.iter().map(Into::into).collect();
                diagnostics(&found)
            }
        }
    }

    /// The graph's diagnostics after `found`, when it may be stored: a graph with an error of its
    /// own (a type that doesn't fit, a port its node doesn't have, a constant that breaks its
    /// port's rule) is refused as `planning_failed` with every diagnostic, and whatever is stored
    /// under the name stays as it was. A node the host has no declaration of is not the graph's
    /// error but the host's state: a graph is stored before its plugin is loaded and stays
    /// across the plugin's take-out, so `node_missing` is answered and stored, and checked again
    /// when the graph is planned. Warnings are stored with it.
    fn storable(
        &self,
        name: &str,
        graph: &GraphBody,
        mut found: Vec<Diagnostic>,
    ) -> Result<Vec<Diagnostic>, ServiceError> {
        found.extend(self.check(graph));
        let errors: Vec<&str> = found
            .iter()
            .filter(|found| found.severity == Severity::Error && found.code != NODE_MISSING)
            .map(|found| found.message.as_str())
            .collect();
        if errors.is_empty() {
            return Ok(found);
        }
        let text = std::format!("graph `{name}` was not stored: {}", errors.join("; "));
        Err(ServiceError::planning(self.planning_text(text), found))
    }

    /// Plans a stored graph in the steps form, ready to load.
    pub(super) fn plan_steps(
        &self,
        session: &str,
        name: &str,
        config: &StartConfig,
    ) -> Result<Planned, ServiceError> {
        self.plan_steps_tapped(session, name, config, &[])
    }

    /// Plans a stored graph in the steps form, forcing every output in `wire_outputs` to emit wire
    /// form so active stage taps can inspect plugin-internal edges.
    pub(super) fn plan_steps_tapped(
        &self,
        session: &str,
        name: &str,
        config: &StartConfig,
        wire_outputs: &[daedalus_backend::PortRef],
    ) -> Result<Planned, ServiceError> {
        let planning = Config {
            priority: config.priority.clone(),
            merge: !config.unmerged,
            wire_outputs: wire_outputs.to_vec(),
            ..Config::default()
        };
        if let Some(builtin) = &self.builtin_backend {
            builtin.set_active_graph(name);
        }
        let graph = self.graph(session, name)?;
        plan(graph, &self.registry, &self.backends(), &planning).map_err(|error| {
            ServiceError::planning(
                self.planning_text(error.to_string()),
                diagnostics(&error.diagnostics()),
            )
        })
    }
}

impl ServiceHost {
    pub(super) fn put_graph(&self, session: &str, name: &str, json: &str) -> Answer {
        if name.is_empty() {
            return Err(refuse(ErrorCode::InvalidRequest, "a graph needs a name"));
        }
        let doc = GraphDoc::parse(json)
            .map_err(|error| refuse(ErrorCode::InvalidRequest, error.to_string()))?;
        let mut engine = lock(&self.engine);
        // What the document needs of this host, checked before anything is stored: a package it
        // lacks is refused here by name, not later at plan time by node id.
        if let Err(unmet) = engine.registry.check_requires(&doc) {
            let found: Vec<Diagnostic> = unmet
                .iter()
                .map(|error| Diagnostic {
                    severity: Severity::Error,
                    code: String::from("requires_unmet"),
                    message: error.to_string(),
                    node: None,
                    port: None,
                })
                .collect();
            let reasons: Vec<&str> = found.iter().map(|found| found.message.as_str()).collect();
            let text = std::format!(
                "graph `{name}` was not stored: it {}",
                reasons.join("; it ")
            );
            return Err(ServiceError::planning(engine.planning_text(text), found));
        }
        let diagnostics = engine.storable(name, &doc.graph, Vec::new())?;
        let raw_graph = graph_bytes(&doc.graph);
        let graph_hash = fnv1a64(&raw_graph);
        engine
            .graphs
            .entry(String::from(session))
            .or_default()
            .insert(
                String::from(name),
                StoredGraph {
                    graph: doc.graph,
                    metadata: doc.metadata,
                    graph_bytes: Arc::from(raw_graph),
                    graph_hash,
                },
            );
        if let Some(plans) = engine.plans.get_mut(session) {
            plans.remove(name);
        }
        Ok(Reply::Graph {
            name: String::from(name),
            diagnostics,
        })
    }

    pub(super) fn patch_graph(&self, session: &str, name: &str, patch: &str) -> Answer {
        let patch = GraphPatch::parse(patch)
            .map_err(|error| refuse(ErrorCode::InvalidRequest, error.to_string()))?;
        let mut engine = lock(&self.engine);
        let mut graph = engine.graph(session, name)?.clone();
        let report = apply_patch(&mut graph, &patch)
            .map_err(|error| refuse(ErrorCode::InvalidRequest, std::format!("{error:?}")))?;
        let diagnostics: Vec<Diagnostic> = report
            .not_found
            .iter()
            .map(|missing| Diagnostic {
                severity: Severity::Warning,
                code: String::from("selector_not_found"),
                message: std::format!(
                    "op {} selects a node the graph does not have: {:?}",
                    missing.op,
                    missing.selector
                ),
                node: missing.selector.id.clone(),
                port: None,
            })
            .collect();
        let diagnostics = engine.storable(name, &graph, diagnostics)?;
        let raw_graph = graph_bytes(&graph);
        let graph_hash = fnv1a64(&raw_graph);
        if let Some(stored) = engine
            .graphs
            .get_mut(session)
            .and_then(|graphs| graphs.get_mut(name))
        {
            stored.graph = graph;
            stored.graph_bytes = Arc::from(raw_graph);
            stored.graph_hash = graph_hash;
        }
        Ok(Reply::Graph {
            name: String::from(name),
            diagnostics,
        })
    }

    pub(super) fn plan(&self, session: &str, name: &str, options: &PlanOptions) -> Answer {
        let mut engine = lock(&self.engine);
        let (graph_bytes_arc, graph_hash) = {
            let stored = engine.stored_graph(session, name)?;
            (Arc::clone(&stored.graph_bytes), stored.graph_hash)
        };
        let (settings_bytes_arc, settings_hash) = match &engine.settings_cache {
            Some(cached)
                if cached.env_epoch == engine.env_epoch
                    && cached.form == options.form
                    && cached.priority == options.priority =>
            {
                (Arc::clone(&cached.bytes), cached.hash)
            }
            _ => {
                let config = Config {
                    priority: options.priority.clone(),
                    lints: true,
                    form: form(options.form),
                    ..Config::default()
                };
                let raw = settings_bytes(&config, &engine.registry, &engine.backends());
                let hash = fnv1a64(&raw);
                let bytes: Arc<[u8]> = Arc::from(raw);
                engine.settings_cache = Some(CachedSettings {
                    env_epoch: engine.env_epoch,
                    priority: options.priority.clone(),
                    form: options.form,
                    bytes: Arc::clone(&bytes),
                    hash,
                });
                (bytes, hash)
            }
        };
        if let Some(cached) = engine.cache.get_by_parts(
            graph_hash,
            settings_hash,
            &graph_bytes_arc,
            &settings_bytes_arc,
        ) {
            if !options.inspect {
                let mut summary = cached.summary.clone();
                summary.graph = String::from(name);
                summary.cached = true;
                return Ok(Reply::Plan(summary));
            }
            if let Some(explain) = &cached.explain {
                let mut summary = cached.summary.clone();
                summary.graph = String::from(name);
                summary.cached = true;
                summary.explain = Some(String::from(&**explain));
                return Ok(Reply::Plan(summary));
            }
        }
        let config = Config {
            priority: options.priority.clone(),
            lints: true,
            form: form(options.form),
            ..Config::default()
        };
        if let Some(builtin) = &engine.builtin_backend {
            builtin.set_active_graph(name);
        }
        let graph = engine.graph(session, name)?;
        let backends = engine.backends();
        let planned = plan(graph, &engine.registry, &backends, &config).map_err(|error| {
            ServiceError::planning(
                engine.planning_text(error.to_string()),
                diagnostics(&error.diagnostics()),
            )
        })?;
        let explain_text = match options.inspect {
            // The service's own wire copies each host port's value, so its record names them.
            true => Some(
                to_json(&explain_served_plan(&planned))
                    .map_err(|error| refuse(ErrorCode::InvalidRequest, error.to_string()))?,
            ),
            false => None,
        };
        let cached_explain = explain_text.as_deref().map(Arc::<str>::from);
        let summary = PlanSummary {
            graph: String::from(name),
            // A plan with no stored encoding is named by what it was made from.
            hash: plan_hash(&planned, &config, &backends)
                .unwrap_or(graph_hash ^ settings_hash.rotate_left(1)),
            form: options.form,
            nodes: planned.graph.nodes.len() as u32,
            edges: planned.graph.edges.len() as u32,
            regions: planned.regions.regions.len() as u32,
            steps: planned.stitched.layout.len() as u32,
            cached: false,
            diagnostics: diagnostics(&planned.warnings),
            explain: explain_text,
        };
        let mut used: Vec<String> = planned
            .regions
            .regions
            .iter()
            .filter_map(|region| planned.backend(region.formed.backend))
            .map(|(id, _)| String::from(id))
            .collect();
        used.sort_unstable();
        used.dedup();
        drop(planned);
        let mut stored = summary.clone();
        stored.explain = None;
        let key = PlanKey::from_parts(
            graph_hash,
            settings_hash,
            graph_bytes_arc.to_vec(),
            settings_bytes_arc.to_vec(),
        );
        engine.cache.insert(
            key,
            CachedPlan {
                summary: stored,
                explain: cached_explain,
                backends: used,
            },
        );
        Ok(Reply::Plan(summary))
    }

    pub(super) fn make_plan(&self, session: &str, name: &str, config: &StartConfig) -> Answer {
        // Under the lock to the end, so a plugin is never taken out from under the steps
        // planning compiled.
        let engine = lock(&self.engine);
        let planned = engine.plan_steps(session, name, config)?;
        let made = planned.made().map_err(|error| {
            ServiceError::planning(
                engine.planning_text(error.to_string()),
                diagnostics(&error.diagnostics()),
            )
        })?;
        drop(planned);
        drop(engine);
        let bytes =
            encode(&made).map_err(|error| refuse(ErrorCode::InvalidRequest, error.to_string()))?;
        Ok(Reply::Made {
            hash: daedalus_types::fnv1a64(&bytes),
            bytes,
        })
    }

    pub(super) fn clear_cache(&self) -> Answer {
        let mut engine = lock(&self.engine);
        let capacity = self.options().plan_cache.max(1);
        engine.cache = daedalus_planner::cache::PlanCache::new(capacity);
        Ok(Reply::Ack)
    }

    pub(super) fn inspect_graph(
        &self,
        session: &str,
        name: &str,
    ) -> Result<Inspection, ServiceError> {
        let engine = lock(&self.engine);
        let stored = engine.stored_graph(session, name)?;
        // The document carries what the graph needs of a host, filled here from what this
        // host's nodes come from: a document given back can be stored anywhere and checked.
        let mut doc = GraphDoc::new(stored.graph.clone());
        doc.metadata = stored.metadata.clone();
        doc.requires = engine.registry.requirements(&stored.graph);
        Ok(Inspection::Graph {
            name: String::from(name),
            json: doc
                .to_json()
                .map_err(|error| refuse(ErrorCode::InvalidRequest, error.to_string()))?,
        })
    }

    pub(super) fn inspect_cache(&self) -> Result<Inspection, ServiceError> {
        let engine = lock(&self.engine);
        Ok(Inspection::Cache(CacheInfo {
            entries: engine.cache.len() as u32,
            hits: engine.cache.hits(),
            misses: engine.cache.misses(),
        }))
    }
}
