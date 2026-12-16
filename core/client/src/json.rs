//! The JSON of the service's values: what a command prints with `--json`, and what the C client
//! surface hands out. Each function writes one result, event or inspection as a JSON value with
//! the same field names everywhere. Values are the wire's, so a field of a wire value is written
//! by its type.
//!
//! The shapes are the contract of `daedalus-ctl --json` and of the watch events the C surface
//! returns, so changing a name here changes both.

use serde_json::{Value, json};

use crate::protocol::{
    CarryReport, ChannelInfo, ChannelSample, Diagnostic, ErrorCode, Event, EventBody, Inspection,
    Lit, Names, NodeInfo, PlanSummary, PluginInfo, PluginOut, RunState, Severity, StepSummary,
    TapKind, TapSample, TelemetryInfo, TraceEntry, TypedValue, nodes,
};
use crate::{HeatmapRow, WireType, WireValue};
use daedalus_types::Scalar;

pub fn type_name(ty: &WireType) -> String {
    match ty {
        WireType::Scalar(scalar) => scalar_name(*scalar).to_owned(),
        WireType::Opaque(key) => format!("opaque({key})"),
        WireType::Optional(inner) => format!("optional<{}>", type_name(inner)),
        WireType::List(inner) => format!("list<{}>", type_name(inner)),
        WireType::Map(key, value) => format!("map<{}, {}>", type_name(key), type_name(value)),
        WireType::Tuple(items) => {
            let items: Vec<String> = items.iter().map(type_name).collect();
            format!("tuple<{}>", items.join(", "))
        }
        WireType::Struct(_) => "struct".to_owned(),
        WireType::Enum(_) => "enum".to_owned(),
    }
}

pub const SCALAR_NAMES: [(&str, Scalar); 16] = [
    ("unit", Scalar::Unit),
    ("bool", Scalar::Bool),
    ("i8", Scalar::I8),
    ("i16", Scalar::I16),
    ("i32", Scalar::I32),
    ("i64", Scalar::Int),
    ("isize", Scalar::ISize),
    ("u8", Scalar::U8),
    ("u16", Scalar::U16),
    ("u32", Scalar::U32),
    ("u64", Scalar::U64),
    ("usize", Scalar::USize),
    ("f32", Scalar::F32),
    ("f64", Scalar::Float),
    ("string", Scalar::String),
    ("bytes", Scalar::Bytes),
];

fn scalar_name(scalar: Scalar) -> &'static str {
    SCALAR_NAMES
        .iter()
        .find(|(_, known)| *known == scalar)
        .map_or("scalar", |(name, _)| name)
}

pub fn hex(bytes: &[u8]) -> String {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let mut out = vec![0u8; bytes.len().saturating_mul(2)];
    for (pair, &byte) in out.as_chunks_mut::<2>().0.iter_mut().zip(bytes) {
        pair[0] = LUT[(byte >> 4) as usize];
        pair[1] = LUT[(byte & 0x0f) as usize];
    }
    // Every byte written from `LUT` is ASCII.
    String::from_utf8(out).unwrap_or_default()
}

/// A wire value as JSON. Bytes are hex text, a struct is an object by field name, an enum is
/// its variant's name with its payload, and a map is a list of pairs.
pub fn value_json(ty: &WireType, value: &WireValue) -> Value {
    match (ty, value) {
        (_, WireValue::Unit) => Value::Null,
        (_, WireValue::Bool(v)) => json!(v),
        (_, WireValue::I8(v)) => json!(v),
        (_, WireValue::I16(v)) => json!(v),
        (_, WireValue::I32(v)) => json!(v),
        (_, WireValue::I64(v) | WireValue::ISize(v)) => json!(v),
        (_, WireValue::U8(v)) => json!(v),
        (_, WireValue::U16(v)) => json!(v),
        (_, WireValue::U32(v)) => json!(v),
        (_, WireValue::U64(v) | WireValue::USize(v)) => json!(v),
        (_, WireValue::F32(v)) => json!(v),
        (_, WireValue::F64(v)) => json!(v),
        (_, WireValue::String(v)) => json!(v),
        (_, WireValue::Bytes(v) | WireValue::Opaque(v)) => json!(hex(v)),
        (WireType::Optional(_), WireValue::Optional(None)) => Value::Null,
        (WireType::Optional(inner), WireValue::Optional(Some(item))) => value_json(inner, item),
        (WireType::List(inner), WireValue::List(items)) => {
            Value::Array(items.iter().map(|item| value_json(inner, item)).collect())
        }
        (WireType::Map(key_ty, value_ty), WireValue::Map(pairs)) => Value::Array(
            pairs
                .iter()
                .map(|(key, item)| json!([value_json(key_ty, key), value_json(value_ty, item)]))
                .collect(),
        ),
        (WireType::Tuple(types), WireValue::Tuple(items)) => Value::Array(
            types
                .iter()
                .zip(items)
                .map(|(ty, item)| value_json(ty, item))
                .collect(),
        ),
        (WireType::Struct(fields), WireValue::Struct(items)) => Value::Object(
            fields
                .iter()
                .zip(items)
                .map(|((name, ty), item)| (name.clone(), value_json(ty, item)))
                .collect(),
        ),
        (WireType::Enum(variants), WireValue::Enum { variant, payload }) => {
            let (name, payload_ty) = variants
                .get(*variant as usize)
                .map_or(("?", None), |(name, ty)| (name.as_str(), ty.as_ref()));
            match (payload_ty, payload) {
                (Some(ty), Some(item)) => {
                    json!({ "variant": name, "payload": value_json(ty, item) })
                }
                _ => json!({ "variant": name }),
            }
        }
        // A value that does not have the shape of its type was refused before it got here.
        _ => Value::Null,
    }
}

pub fn typed(value: &Option<TypedValue>) -> Value {
    match value {
        None => json!({ "value": null }),
        Some(typed) => json!({
            "value": { "type": type_name(&typed.ty), "value": value_json(&typed.ty, &typed.value) }
        }),
    }
}

pub fn diagnostics(found: &[Diagnostic]) -> Value {
    Value::Array(
        found
            .iter()
            .map(|item| {
                json!({
                    "severity": match item.severity {
                        Severity::Error => "error",
                        Severity::Warning => "warning",
                    },
                    "code": item.code,
                    "message": item.message,
                    "node": item.node,
                    "port": item.port,
                })
            })
            .collect(),
    )
}

pub fn plugin(info: &PluginInfo) -> Value {
    json!({
        "name": info.name,
        "generation": info.generation,
        "nodes": info.nodes,
        "backends": info.backends,
    })
}

pub fn plugin_out(taken: &PluginOut) -> Value {
    json!({
        "name": taken.name,
        "generation": taken.generation,
        "nodes": taken.nodes,
        "backends": taken.backends,
        "library_closed": taken.library_closed,
    })
}

pub fn plan(summary: &PlanSummary) -> Value {
    // The explanation is the planner's JSON. It is shown as JSON, not as text inside text.
    let explain = summary
        .explain
        .as_ref()
        .map(|text| serde_json::from_str(text).unwrap_or_else(|_| json!(text)));
    json!({
        "graph": summary.graph,
        "hash": format!("{:#018x}", summary.hash),
        "form": summary.form.name(),
        "nodes": summary.nodes,
        "edges": summary.edges,
        "regions": summary.regions,
        "steps": summary.steps,
        "cached": summary.cached,
        "diagnostics": diagnostics(&summary.diagnostics),
        "explain": explain,
    })
}

pub fn stepped(summary: &StepSummary) -> Value {
    json!({
        "ticks": summary.ticks,
        "tick": summary.tick,
        "step_calls": summary.step_calls,
        "faults": summary.faults,
        "skipped": summary.skipped,
        "idle": summary.idle,
    })
}

fn names(list: &Names) -> Value {
    json!({ "names": list.names, "total": list.total })
}

pub fn carry(report: &CarryReport) -> Value {
    json!({
        "carried": names(&report.carried),
        "fresh": names(&report.fresh),
        "added": names(&report.added),
        "removed": names(&report.removed),
        "removed_ports": names(&report.removed_ports),
        "dropped_values": report.dropped_values,
    })
}

fn state(state: RunState) -> &'static str {
    state.name()
}

fn heatmap_row(row: &HeatmapRow) -> Value {
    json!({
        "node_id": row.node_id,
        "step": row.step,
        "nodes": row.nodes,
        "calls": row.calls,
        "timed_runs": row.timed_runs,
        "avg_us": row.avg_us,
        "p50_us": row.p50_us,
        "p90_us": row.p90_us,
        "p99_us": row.p99_us,
        "max_us": row.max_us,
        "pct_of_tick": row.pct_of_tick,
        "runs_per_sec": row.runs_per_sec,
    })
}

/// Per-step timing heatmap derived from a telemetry snapshot, as a JSON array.
pub fn heatmap(info: &TelemetryInfo) -> Value {
    Value::Array(crate::heatmap(info).iter().map(heatmap_row).collect())
}

pub fn inspection(found: &Inspection) -> Value {
    match found {
        Inspection::Run(info) => {
            let mut out = json!({
                "run": info.run,
                "session": info.session,
                "graph": info.graph,
                "state": state(info.state),
                "tick": info.tick,
                "faults": info.faults,
                "ports": info.ports.iter().map(|port| json!({
                    "name": port.name,
                    "input": port.input,
                    "type": port.type_key,
                })).collect::<Vec<_>>(),
                "nodes": info.nodes,
            });
            if info.auto_step {
                out["auto_step"] = json!(true);
            }
            if let Some(text) = &info.plan_explain {
                out["plan_explain"] =
                    serde_json::from_str::<Value>(text).unwrap_or_else(|_| json!(text));
            }
            out
        }
        Inspection::Graph { name, json } => json!({
            "name": name,
            "graph": serde_json::from_str::<Value>(json).unwrap_or_else(|_| json!(json)),
        }),
        Inspection::Cache(info) => json!({
            "entries": info.entries,
            "hits": info.hits,
            "misses": info.misses,
        }),
        Inspection::Telemetry(info) => {
            let mut out = json!({
                "run": info.run,
                "level": info.level.name(),
                "tick": info.tick,
                "step_calls": info.step_calls,
                "faults": info.faults,
                "skipped": info.skipped,
                "rows": info.rows.iter().map(|row| {
                    let mut obj = json!({
                        "step": row.step,
                        "nodes": row.nodes,
                        "calls": row.calls,
                        "failures": row.failures,
                        "backing_off": row.backing_off,
                        "disabled": row.disabled,
                        "auto_off": row.auto_off,
                        "timed_runs": row.timed_runs,
                        "time_ns": row.time_ns,
                        "bytes": row.bytes,
                    });
                    if row.p50_ns > 0 || row.p90_ns > 0 || row.p99_ns > 0 || row.max_ns > 0 {
                        obj["p50_ns"] = row.p50_ns.into();
                        obj["p90_ns"] = row.p90_ns.into();
                        obj["p99_ns"] = row.p99_ns.into();
                        obj["max_ns"] = row.max_ns.into();
                    }
                    obj
                }).collect::<Vec<_>>(),
            });
            if info.elapsed_ns > 0
                || info.timed_tick_ns > 0
                || info.rows.iter().any(|row| row.max_ns > 0)
            {
                out["elapsed_ns"] = info.elapsed_ns.into();
                out["timed_tick_ns"] = info.timed_tick_ns.into();
                out["heatmap"] = heatmap(info);
            }
            // The metric keys come only when a reply has metrics or left some out, so a reply
            // without them is the same JSON it was before metrics.
            if !info.metrics.is_empty() || info.metrics_omitted > 0 {
                out["metrics"] = info
                    .metrics
                    .iter()
                    .map(|row| {
                        json!({
                            "node": row.node,
                            "name": row.name,
                            "unit": row.unit,
                            "sum": row.sum,
                            "count": row.count,
                            "max": row.max,
                        })
                    })
                    .collect::<Vec<_>>()
                    .into();
                out["metrics_omitted"] = info.metrics_omitted.into();
            }
            out
        }
        Inspection::Host(info) => json!({
            "sessions": info.sessions,
            "graphs": info.graphs,
            "runs": info.runs.iter().map(|run| {
                let mut obj = json!({
                    "run": run.run,
                    "session": run.session,
                    "graph": run.graph,
                    "state": state(run.state),
                });
                if run.auto_step {
                    obj["auto_step"] = json!(true);
                }
                obj
            }).collect::<Vec<_>>(),
            "plugins": info.plugins,
        }),
        Inspection::Nodes { nodes, next } => json!({
            "nodes": nodes.iter().map(node).collect::<Vec<_>>(),
            "next": next,
        }),
        // An inspection a newer server has: shown by its debug form, not dropped.
        other => json!({ "unknown": format!("{other:?}") }),
    }
}

/// A declared constant as JSON, written as a value of its kind is: bytes as hex text, a struct
/// as an object by field name, an enum as its variant's name with its payload.
pub fn lit(value: &Lit) -> Value {
    match value {
        Lit::Unit => Value::Null,
        Lit::Bool(value) => json!(value),
        Lit::Int(value) => json!(value),
        Lit::Float(value) => json!(value),
        Lit::Str(text) => json!(text),
        Lit::Bytes(bytes) => json!(hex(bytes)),
        Lit::List(items) => Value::Array(items.iter().map(lit).collect()),
        Lit::Struct(fields) => Value::Object(
            fields
                .iter()
                .map(|(name, value)| (name.clone(), lit(value)))
                .collect(),
        ),
        Lit::Enum(name, None) => json!({ "variant": name }),
        Lit::Enum(name, Some(payload)) => json!({ "variant": name, "payload": lit(payload) }),
        _ => Value::Null,
    }
}

fn port(port: &nodes::PortInfo) -> Value {
    json!({
        "name": port.name,
        "type": port.type_key,
        "optional": port.optional,
        "label": port.label,
        "unit": port.unit,
        "description": port.description,
        "default": port.default.as_ref().map(lit),
        "min": port.min.as_ref().map(lit),
        "max": port.max.as_ref().map(lit),
        "step": port.step.as_ref().map(lit),
        "odd": port.odd,
        "options": port.options,
    })
}

/// One node of a listing: its declaration, its backends and its plugin.
pub fn node(info: &NodeInfo) -> Value {
    json!({
        "id": info.id,
        "label": info.label,
        "summary": info.summary,
        "description": info.description,
        "provider": info.provider,
        "version": info.version,
        "plugin": info.plugin,
        "backends": info.backends,
        "inputs": info.inputs.iter().map(port).collect::<Vec<_>>(),
        "outputs": info.outputs.iter().map(port).collect::<Vec<_>>(),
        "config": info.config.iter().map(|config| json!({
            "name": config.name,
            "type": config.type_key,
            "fields": config.fields.iter().map(port).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "metrics": info.metrics.iter().map(|metric| json!({
            "name": metric.name,
            "unit": metric.unit,
        })).collect::<Vec<_>>(),
        "ports_only": info.ports_only,
    })
}

pub fn trace(entries: &[TraceEntry]) -> Value {
    json!({
        "entries": entries.iter().map(|entry| json!({
            "seq": entry.seq,
            "id": entry.id,
            "session": entry.session,
            "op": entry.op.name(),
            "target": entry.target,
            "error": entry.error.map(ErrorCode::name),
        })).collect::<Vec<_>>(),
    })
}

/// One watch event. Every kind has `event`, `sub` and `run`.
pub fn event(event: &Event) -> Value {
    let sub = event.sub;
    match &event.body {
        EventBody::Fault(fault) => json!({
            "event": "fault",
            "sub": sub,
            "run": fault.run,
            "tick": fault.tick,
            "step": fault.step,
            "node": fault.node,
            "covers": fault.covers,
            "consecutive": fault.consecutive,
            "reason": fault.reason,
            "reason_cut": fault.reason_cut,
            "detail": fault.detail,
            "detail_cut": fault.detail_cut,
            "code": fault.code,
            "own_code": fault.own_code,
        }),
        EventBody::Telemetry(telemetry) => json!({
            "event": "telemetry",
            "sub": sub,
            "run": telemetry.run,
            "tick": telemetry.tick,
            "step_calls": telemetry.step_calls,
            "faults": telemetry.faults,
            "skipped": telemetry.skipped,
        }),
        EventBody::Lagged { dropped } => json!({
            "event": "lagged",
            "sub": sub,
            "run": null,
            "dropped": dropped,
        }),
        EventBody::Ended { run, reason } => json!({
            "event": "ended",
            "sub": sub,
            "run": run,
            "reason": reason.name(),
        }),
        // A value, or the words of why its codec read nothing of it: never a null for nothing.
        EventBody::Output(output) => {
            let (value, unread) = match &output.value {
                Ok(typed) => (
                    json!({ "type": type_name(&typed.ty), "value": value_json(&typed.ty, &typed.value) }),
                    Value::Null,
                ),
                Err(words) => (Value::Null, json!(words)),
            };
            json!({
                "event": "output",
                "sub": sub,
                "run": output.run,
                "tick": output.tick,
                "port": output.port,
                "value": value,
                "unread": unread,
            })
        }
        // From a newer daemon. It is printed as what it is, so nothing is taken for another event.
        EventBody::Unknown { kind } => json!({
            "event": "unknown",
            "sub": sub,
            "run": null,
            "kind": kind,
        }),
    }
}

/// Currently published inter-pipeline channels as a JSON array.
pub fn channels(items: &[ChannelInfo]) -> Value {
    Value::Array(
        items
            .iter()
            .map(|ch| {
                json!({
                    "graph": ch.graph,
                    "channel": ch.channel,
                    "full_name": ch.full_name,
                    "topic": ch.topic,
                    "peer": ch.peer,
                    "type_name": ch.type_name,
                    "type_expr": ch.type_expr,
                    "seq": ch.seq,
                    "age_ms": ch.age_ms,
                    "rate_hz": ch.rate_hz,
                    "publish_hz": ch.rate_hz,
                })
            })
            .collect(),
    )
}

/// Latest sample read from a bus channel as JSON.
pub fn channel_sample(sample: &Option<ChannelSample>) -> Value {
    let Some(sample) = sample else {
        return Value::Null;
    };
    let parsed = sample
        .json
        .as_deref()
        .and_then(|text| serde_json::from_str::<Value>(text).ok());
    json!({
        "topic": sample.topic,
        "peer": sample.peer,
        "seq": sample.seq,
        "timestamp_ns": sample.timestamp_ns,
        "type_expr": sample.type_expr,
        "json": parsed,
        "bytes_hex": hex(&sample.bytes),
    })
}

/// One stage tap sample as JSON (`kind: "json"` or `kind: "image"`).
pub fn tap_sample(sample: &Option<TapSample>) -> Value {
    let Some(sample) = sample else {
        return Value::Null;
    };
    match sample.kind {
        TapKind::Json => {
            let value = sample
                .value_json
                .as_deref()
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .unwrap_or(Value::Null);
            json!({
                "kind": sample.kind.as_str(),
                "seq": sample.seq,
                "timestamp_ns": sample.timestamp_ns,
                "value": value,
            })
        }
        TapKind::Preview => json!({
            "kind": sample.kind.as_str(),
            "mime": sample.mime.as_deref().unwrap_or("image/png"),
            "width": sample.width,
            "height": sample.height,
            "seq": sample.seq,
            "timestamp_ns": sample.timestamp_ns,
            "data_b64": sample.data_b64.as_deref().unwrap_or(""),
        }),
    }
}
