//! Channel bus and stage tap dispatch handlers for [`ServiceHost`].
//!
//! Kept in its own module so `dispatch.rs` stays concise and well under the file-size limit.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::string::String;
use std::sync::Arc;
use std::time::Instant;
use std::vec::Vec;

use daedalus_backend::PortRef;
use daedalus_types::{NodeIndex, PortIndex, TypeExpr};
use daedalus_wire::service::{
    ChannelInfo, ChannelSample, ErrorCode, Reply, ServiceError, TypedValue,
};

use super::runs::RunEntry;
use super::{ServiceHost, lock};
use crate::channel_bus::ChannelReadLookup;

type Answer = Result<Reply, ServiceError>;

fn refuse(code: ErrorCode, message: impl Into<String>) -> ServiceError {
    ServiceError::new(code, message)
}

impl ServiceHost {
    pub(super) fn list_channels(&self) -> Vec<ChannelInfo> {
        self.channel_bus
            .list()
            .into_iter()
            .map(|ch| ChannelInfo {
                graph: ch.graph,
                channel: ch.channel,
                full_name: ch.full_name,
                type_name: ch.type_name,
                seq: ch.seq,
                age_ms: ch.age_ms,
                rate_hz: ch.rate_hz,
                topic: ch.topic,
                peer: ch.peer,
                type_expr: ch.type_expr,
            })
            .collect()
    }

    pub(super) fn push_channel(
        &self,
        topic: &str,
        peer: &str,
        type_expr: &str,
        value: &TypedValue,
    ) -> Answer {
        if topic.is_empty() {
            return Err(refuse(ErrorCode::InvalidRequest, "a channel needs a topic"));
        }
        let Some(forward) = crate::builtins::json::typed_value_to_forward(value) else {
            return Err(refuse(
                ErrorCode::ValueType,
                std::format!("could not encode value for channel `{topic}`"),
            ));
        };
        let effective_type: Cow<'_, str> = if type_expr.is_empty() {
            Cow::Owned(crate::listen::values::shape_text(&value.ty))
        } else {
            Cow::Borrowed(type_expr)
        };
        self.channel_bus
            .push_external_typed(topic, peer, &effective_type, &value.ty, forward);
        Ok(Reply::Ack)
    }

    pub(super) fn read_channel(&self, topic: &str, peer: &str) -> Option<ChannelSample> {
        let slot = self.channel_bus.find_slot(topic, peer)?;
        let reading = match slot.read_channel_cached()? {
            ChannelReadLookup::Cached(sample) => return Some(sample),
            ChannelReadLookup::Miss(reading) => reading,
        };
        let value = reading.value.to_value();
        let json = match reading.json_hint {
            Some(cached) => Some(cached),
            None => value.as_ref().map(|v| {
                let j = reading
                    .wire_type
                    .as_ref()
                    .and_then(|wt| crate::builtins::json::value_with_wire_type_to_json(v, wt))
                    .unwrap_or_else(|| {
                        crate::builtins::json::value_to_json(
                            v,
                            reading.parsed_expr.as_ref(),
                            &self.codecs,
                        )
                    });
                serde_json::to_string(&j).unwrap_or_else(|_| String::from("null"))
            }),
        };
        let bytes = value
            .as_ref()
            .and_then(|v| v.bytes().map(<[u8]>::to_vec))
            .or_else(|| json.as_ref().map(|s| s.as_bytes().to_vec()))
            .unwrap_or_default();
        slot.store_cached_payload(reading.seq, json.clone(), bytes.clone());
        Some(ChannelSample {
            topic: reading.topic,
            peer: reading.peer,
            seq: reading.seq,
            timestamp_ns: reading.timestamp_ns,
            type_expr: reading.type_expr,
            json,
            bytes,
        })
    }

    pub(super) fn tap(&self, entry: &Arc<RunEntry>, node: u32, port: &str) -> Answer {
        let mut run = entry.lock_run();
        let Some(meta) = run.host.tap_port_meta(node, port).cloned() else {
            return Err(refuse(
                ErrorCode::UnknownPort,
                std::format!("run {} has no tappable output port {node}.{port}", entry.id),
            ));
        };
        let key = (node, String::from(port));
        let (mut active_set, mut wire_set) = {
            let taps = lock(&entry.taps);
            (taps.active.clone(), taps.wire_ports.clone())
        };
        active_set.insert(key);

        let needs_wire = meta.plugin_inner
            && (self.codecs.get(&meta.type_key).is_some()
                || !matches!(meta.type_expr, TypeExpr::Opaque(_)));
        let port_ref = PortRef {
            node: NodeIndex(node),
            port: PortIndex(meta.port_index),
        };
        let mut wire_changed = false;
        if needs_wire && wire_set.insert(port_ref) {
            wire_changed = true;
        }

        if wire_changed {
            let reloaded = self.reload_for_taps(entry, &mut run, &active_set, &wire_set);
            if !reloaded {
                // Fall back to direct tap attach if graph was deleted or copy-refused.
                wire_set.remove(&port_ref);
                let _ = run.host.tap(node, port);
            }
        } else {
            let _ = run.host.tap(node, port);
        }

        let ports = run.host.tap_ports().clone();
        let table = run.host.tap_table.clone();
        drop(run);
        {
            let mut taps = lock(&entry.taps);
            taps.ports = ports;
            taps.table = table;
            taps.active = active_set;
            taps.wire_ports = wire_set;
            taps.cached.remove(&meta.tap_index);
            if wire_changed {
                taps.cached.clear();
            }
        }
        if entry.auto_step {
            entry.wake();
        }
        Ok(Reply::Ack)
    }

    pub(super) fn untap(&self, entry: &Arc<RunEntry>, node: u32, port: &str) -> Answer {
        let mut run = entry.lock_run();
        let Some(meta) = run.host.tap_port_meta(node, port).cloned() else {
            return Err(refuse(
                ErrorCode::UnknownPort,
                std::format!("run {} has no tappable output port {node}.{port}", entry.id),
            ));
        };
        let key = (node, String::from(port));
        let (mut active_set, mut wire_set) = {
            let taps = lock(&entry.taps);
            (taps.active.clone(), taps.wire_ports.clone())
        };
        active_set.remove(&key);
        let port_ref = PortRef {
            node: NodeIndex(node),
            port: PortIndex(meta.port_index),
        };
        let wire_changed = wire_set.remove(&port_ref);

        if wire_changed {
            let reloaded = self.reload_for_taps(entry, &mut run, &active_set, &wire_set);
            if !reloaded {
                let _ = run.host.untap(node, port);
            }
        } else {
            let _ = run.host.untap(node, port);
        }

        let ports = run.host.tap_ports().clone();
        let table = run.host.tap_table.clone();
        drop(run);
        {
            let mut taps = lock(&entry.taps);
            taps.ports = ports;
            taps.table = table;
            taps.active = active_set;
            taps.wire_ports = wire_set;
            taps.cached.remove(&meta.tap_index);
            if wire_changed {
                taps.cached.clear();
            }
        }
        if entry.auto_step {
            entry.wake();
        }
        Ok(Reply::Ack)
    }

    /// Hot-reloads `entry` with `wire_set` forced to wire form, preserving state of all unchanged
    /// steps and re-enabling every active tap on the reloaded runner.
    fn reload_for_taps(
        &self,
        entry: &Arc<RunEntry>,
        run: &mut super::runs::Run,
        active_set: &BTreeSet<(u32, String)>,
        wire_set: &BTreeSet<PortRef>,
    ) -> bool {
        let config = run.config.clone();
        let graph_name = lock(&entry.graph).clone();
        let wire_outputs: Vec<PortRef> = wire_set.iter().copied().collect();
        // Lock order: `run` first, then `engine` (matching `ServiceHost::reload`).
        let engine = lock(&self.engine);
        let Ok((bound, plan_explain)) =
            engine.bound_explained_tapped(&entry.session, &graph_name, &config, &wire_outputs)
        else {
            return false;
        };
        let uses = super::take_out::uses(&bound);
        if run.host.reload(bound).is_err() {
            return false;
        }
        run.started = Instant::now();
        self.codecs.learn_loaded(&engine.registry, &run.host);
        entry.refresh_after_reload(run, &self.codecs, plan_explain);
        for (n, p) in active_set {
            let _ = run.host.tap(*n, p);
        }
        *lock(&entry.uses) = uses;
        true
    }

    pub(super) fn tap_read(&self, entry: &Arc<RunEntry>, node: u32, port: &str) -> Answer {
        let (meta, capture, cached) = {
            let taps = lock(&entry.taps);
            let Some(meta) = taps.ports.get(&(node, String::from(port))).cloned() else {
                return Err(refuse(
                    ErrorCode::UnknownPort,
                    std::format!("run {} has no tappable output port {node}.{port}", entry.id),
                ));
            };
            let capture = taps
                .table
                .as_ref()
                .and_then(|table| table.read(meta.tap_index));
            let cached = capture.as_ref().and_then(|c| {
                taps.cached
                    .get(&meta.tap_index)
                    .filter(|(seq, _)| *seq == c.seq)
                    .map(|(_, sample)| sample.clone())
            });
            (meta, capture, cached)
        };
        if let Some(sample) = cached {
            return Ok(Reply::TapSample(Some(sample)));
        }
        let sample = capture.as_ref().map(|c| {
            let encoded =
                super::tap::encode_tap_sample(c, &meta, &self.codecs, &self.tap_foreign_decoders);
            let mut taps = lock(&entry.taps);
            if taps.table.is_some() {
                taps.cached.insert(meta.tap_index, (c.seq, encoded.clone()));
            }
            encoded
        });
        Ok(Reply::TapSample(sample))
    }
}
