//! The messages the service tests round trip: one of every op, reply, inspection, event and error.

#![allow(dead_code)] // Each test uses part of this module.

use daedalus_types::Scalar;
use daedalus_wire::service::{
    CacheAction, CacheInfo, Capabilities, CarryReport, ChannelInfo, ChannelSample, ClientMsg,
    DEFAULT_SESSION, Diagnostic, EndReason, ErrorCode, Event, EventBody, EventKinds, FaultEvent,
    HostInfo, InspectTarget, Inspection, Names, Op, OpKind, OutputEvent, PlanForm, PlanOptions,
    PlanSummary, PluginInfo, PluginOut, PortInfo, Reply, Request, Response, RunBrief, RunInfo,
    RunState, SERVICE_VERSION, ServerMsg, ServiceError, ServiceHello, Severity, StartConfig,
    StepSummary, StopMode, TapKind, TapSample, TelemetryEvent, TelemetryInfo, TelemetryLevel,
    TelemetryRow, TraceEntry, TypedValue, WatchTarget,
};
use daedalus_wire::service::{ConfigInfo, Lit, MetricInfo, MetricRow, NodeInfo, nodes};
use daedalus_wire::{WireType, WireValue};

pub fn value() -> TypedValue {
    TypedValue::new(
        WireType::Struct(vec![
            ("name".to_owned(), WireType::Scalar(Scalar::String)),
            (
                "samples".to_owned(),
                WireType::List(Box::new(WireType::Scalar(Scalar::U64))),
            ),
        ]),
        WireValue::Struct(vec![
            WireValue::String("héllo".to_owned()),
            WireValue::List(vec![WireValue::U64(u64::MAX), WireValue::U64(0)]),
        ]),
    )
}

pub fn ops() -> Vec<Op> {
    vec![
        Op::LoadPlugin {
            path: "/usr/lib/daedalusd/plugins/libdemo.so".to_owned(),
        },
        Op::PutGraph {
            name: "g".to_owned(),
            json: "{\"nodes\":[]}".to_owned(),
        },
        Op::PatchGraph {
            graph: "g".to_owned(),
            patch: "{\"ops\":[]}".to_owned(),
        },
        Op::Plan {
            graph: "g".to_owned(),
            options: PlanOptions {
                form: PlanForm::Source,
                inspect: true,
                priority: vec!["cpu".to_owned(), "sim".to_owned()],
            },
        },
        Op::Start {
            graph: "g".to_owned(),
            config: StartConfig {
                fifo_capacity: 8,
                fault_reports: 16,
                telemetry: TelemetryLevel::Trace,
                unmerged: true,
                priority: vec!["cpu".to_owned()],
                // The first version sent neither: the samples keep them at their defaults, and
                // a test of their own sends them set (see service_additive).
                node_metrics: false,
                overhead_window: 0,
                auto_step: false,
            },
        },
        Op::Feed {
            run: 7,
            port: "in".to_owned(),
            value: value(),
        },
        Op::Step { run: 7, count: 3 },
        Op::Take {
            run: 7,
            port: "out".to_owned(),
        },
        Op::Watch {
            target: WatchTarget::All,
            kinds: EventKinds::ALL,
        },
        Op::Watch {
            target: WatchTarget::Run(7),
            kinds: EventKinds::FAULT,
        },
        Op::Unwatch { sub: 2 },
        Op::Reload {
            run: 7,
            graph: "g2".to_owned(),
        },
        Op::Cancel { run: 7 },
        Op::Stop {
            run: 7,
            mode: StopMode::Drain,
        },
        Op::Stop {
            run: u64::MAX,
            mode: StopMode::Immediate,
        },
        Op::Inspect {
            target: InspectTarget::Run(7),
        },
        Op::Inspect {
            target: InspectTarget::Graph("g".to_owned()),
        },
        Op::Inspect {
            target: InspectTarget::Cache,
        },
        Op::Inspect {
            target: InspectTarget::Telemetry(7),
        },
        Op::Inspect {
            target: InspectTarget::Host,
        },
        Op::Cache {
            action: CacheAction::Clear,
        },
        Op::Trace { limit: 10 },
        Op::Ping,
        Op::MakePlan {
            graph: "g".to_owned(),
            options: StartConfig {
                unmerged: true,
                priority: vec!["cpu".to_owned()],
                ..StartConfig::default()
            },
        },
        Op::PutPlan {
            name: "g".to_owned(),
            bytes: vec![0, 1, 254, 255],
        },
        Op::TakeOutPlugin {
            name: "np".to_owned(),
        },
        // Added after the first version's samples, so their positions in the corpus stay put.
        Op::Inspect {
            target: InspectTarget::Nodes {
                plugin: Some("node-plugin".to_owned()),
                prefix: Some("np.".to_owned()),
                after: Some("np.counted".to_owned()),
                limit: 2,
            },
        },
        Op::Inspect {
            target: InspectTarget::Nodes {
                plugin: None,
                prefix: None,
                after: None,
                limit: 0,
            },
        },
        Op::DeleteGraph {
            name: "g".to_owned(),
        },
        Op::RenameGraph {
            from: "g".to_owned(),
            to: "g2".to_owned(),
        },
        Op::Peek {
            run: 7,
            port: "out".to_owned(),
        },
        Op::ListChannels,
        Op::Tap {
            run: 7,
            node: 2,
            port: "out".to_owned(),
        },
        Op::Untap {
            run: 7,
            node: 2,
            port: "out".to_owned(),
        },
        Op::TapRead {
            run: 7,
            node: 2,
            port: "out".to_owned(),
        },
        Op::PushChannel {
            topic: "nav/pose".to_owned(),
            peer: "raze-2".to_owned(),
            type_expr: "string".to_owned(),
            value: value(),
        },
        Op::ReadChannel {
            topic: "nav/pose".to_owned(),
            peer: "raze-2".to_owned(),
        },
    ]
}

/// A node with something in every field: a default of every kind of constant, a config and a
/// metric.
pub fn node() -> NodeInfo {
    let mut x = nodes::PortInfo::new("x", "u32");
    x.optional = true;
    x.label = "X".to_owned();
    x.unit = "px".to_owned();
    x.description = "how far along".to_owned();
    x.default = Some(Lit::Struct(vec![
        ("unit".to_owned(), Lit::Unit),
        ("on".to_owned(), Lit::Bool(true)),
        ("at".to_owned(), Lit::Int(i64::MIN)),
        ("gain".to_owned(), Lit::Float(-1.5)),
        ("name".to_owned(), Lit::Str("héllo".to_owned())),
        ("raw".to_owned(), Lit::Bytes(vec![0, 255])),
        ("list".to_owned(), Lit::List(vec![Lit::Int(1), Lit::Int(2)])),
        (
            "mode".to_owned(),
            Lit::Enum("fast".to_owned(), Some(Box::new(Lit::Int(3)))),
        ),
        ("off".to_owned(), Lit::Enum("off".to_owned(), None)),
    ]));
    let mut by = nodes::PortInfo::new("by", "u32");
    by.default = Some(Lit::Int(1));
    by.min = Some(Lit::Int(1));
    by.max = Some(Lit::Int(31));
    by.step = Some(Lit::Int(2));
    by.odd = true;
    by.options = vec!["sgbm".to_owned(), "bm".to_owned()];
    let mut info = NodeInfo::new("np.dressed");
    info.label = "Scale".to_owned();
    info.summary = "Scales a number.".to_owned();
    info.description = "Every field of a declaration.".to_owned();
    info.provider = "daedalus-node-plugin".to_owned();
    info.version = "1.2.3".to_owned();
    info.plugin = Some("node-plugin".to_owned());
    info.backends = vec!["cpu-plugin".to_owned(), "sim".to_owned()];
    info.inputs = vec![x];
    info.outputs = vec![nodes::PortInfo::new("y", "list<f32>")];
    info.config = vec![ConfigInfo::new("shift", "np.Shift", vec![by])];
    info.metrics = vec![MetricInfo::new("seen", "count")];
    info
}

pub fn diagnostic() -> Diagnostic {
    Diagnostic {
        severity: Severity::Warning,
        code: "unused_output".to_owned(),
        message: "output `spare` of `demo.split` goes nowhere".to_owned(),
        node: Some("demo.split".to_owned()),
        port: None,
    }
}

pub fn names(items: &[&str], total: u32) -> Names {
    Names {
        names: items.iter().map(|item| (*item).to_owned()).collect(),
        total,
    }
}

pub fn inspections() -> Vec<Inspection> {
    vec![
        Inspection::Run(RunInfo {
            run: 7,
            session: "s".to_owned(),
            graph: "g".to_owned(),
            state: RunState::Cancelled,
            tick: 99,
            faults: 2,
            ports: vec![PortInfo {
                name: "in".to_owned(),
                input: true,
                type_key: "u32".to_owned(),
            }],
            nodes: vec!["demo.add#0".to_owned()],
            plan_explain: Some("{\"edges\":[]}".to_owned()),
            auto_step: true,
        }),
        Inspection::Graph {
            name: "g".to_owned(),
            json: "{}".to_owned(),
        },
        Inspection::Cache(CacheInfo {
            entries: 3,
            hits: 10,
            misses: 4,
        }),
        Inspection::Telemetry(TelemetryInfo {
            run: 7,
            level: TelemetryLevel::Detailed,
            tick: 12,
            step_calls: 36,
            faults: 1,
            skipped: 2,
            rows: vec![TelemetryRow {
                step: 0,
                nodes: vec!["a".to_owned(), "b".to_owned()],
                calls: 12,
                failures: 1,
                backing_off: true,
                disabled: false,
                auto_off: false,
                timed_runs: 12,
                time_ns: 3400,
                bytes: 4096,
                p50_ns: 250,
                p90_ns: 320,
                p99_ns: 400,
                max_ns: 450,
            }],
            metrics: vec![
                MetricRow::new("work", "threshold", "ns", 3_400, 2, 2_000),
                MetricRow::new("work", "candidates", "count", u64::MAX, u64::MAX, 9),
            ],
            metrics_omitted: 3,
            elapsed_ns: 1_000_000,
            timed_tick_ns: 4_000,
        }),
        Inspection::Host(HostInfo {
            sessions: vec![DEFAULT_SESSION.to_owned()],
            graphs: vec!["g".to_owned()],
            runs: vec![RunBrief {
                run: 7,
                session: "s".to_owned(),
                graph: "g".to_owned(),
                state: RunState::Running,
                auto_step: true,
            }],
            plugins: vec!["demo".to_owned()],
        }),
    ]
}

pub fn replies() -> Vec<Reply> {
    let mut replies = vec![
        Reply::Pong {
            version: SERVICE_VERSION,
        },
        Reply::Ack,
        Reply::Plugin(PluginInfo {
            name: "demo".to_owned(),
            generation: 2,
            nodes: vec!["demo.pass".to_owned()],
            backends: vec!["demo.cpu".to_owned()],
        }),
        Reply::Graph {
            name: "g".to_owned(),
            diagnostics: vec![diagnostic()],
        },
        Reply::Plan(PlanSummary {
            graph: "g".to_owned(),
            hash: u64::MAX,
            form: PlanForm::Blob,
            nodes: 4,
            edges: 3,
            regions: 2,
            steps: 5,
            cached: true,
            diagnostics: vec![diagnostic()],
            explain: Some("region 0: cpu".to_owned()),
        }),
        Reply::Started { run: 7 },
        Reply::Fed {
            woke: 2,
            dropped: true,
        },
        Reply::Stepped(StepSummary {
            ticks: 3,
            tick: 12,
            step_calls: 9,
            faults: 1,
            skipped: 0,
            idle: true,
        }),
        Reply::Value(None),
        Reply::Value(Some(value())),
        Reply::Watching { sub: 2 },
        Reply::Reloaded(CarryReport {
            carried: names(&["a"], 1),
            fresh: names(&["b"], 40),
            added: names(&[], 0),
            removed: names(&["c", "d"], 2),
            removed_ports: names(&["old"], 1),
            dropped_values: 5,
        }),
        Reply::Stopped {
            run: 7,
            tick: 12,
            dropped: 1,
            timed_out: true,
        },
        Reply::Trace(vec![TraceEntry {
            seq: 4,
            id: 9,
            session: "s".to_owned(),
            op: OpKind::Feed,
            target: "7:in".to_owned(),
            error: Some(ErrorCode::UnknownPort),
        }]),
    ];
    replies.extend(inspections().into_iter().map(Reply::Inspection));
    replies
}

pub fn events() -> Vec<EventBody> {
    vec![
        EventBody::Fault(FaultEvent {
            run: 7,
            tick: 3,
            step: 1,
            node: Some("demo.boom".to_owned()),
            covers: vec!["demo.pass".to_owned(), "demo.boom".to_owned()],
            consecutive: 2,
            reason: "boom".to_owned(),
            reason_cut: true,
            detail: "boom, and the three lines that led to it".to_owned(),
            detail_cut: false,
            code: 9,
            own_code: true,
        }),
        EventBody::Telemetry(TelemetryEvent {
            run: 7,
            tick: 3,
            step_calls: 4,
            faults: 1,
            skipped: 0,
        }),
        EventBody::Lagged { dropped: 12 },
        EventBody::Ended {
            run: 7,
            reason: EndReason::Stopped,
        },
        EventBody::Ended {
            run: 0,
            reason: EndReason::Shutdown,
        },
        EventBody::Output(OutputEvent {
            run: 7,
            tick: 40,
            port: "out".to_string(),
            value: Ok(value()),
        }),
        EventBody::Output(OutputEvent {
            run: 7,
            tick: 41,
            port: "out".to_string(),
            value: Err("the value in `out` is not held as a `t.k`".to_string()),
        }),
    ]
}

pub fn server_messages() -> Vec<ServerMsg> {
    let mut messages = vec![ServerMsg::Hello(ServiceHello::server(Capabilities {
        ops: OpKind::ALL.to_vec(),
        codecs: vec!["acme.blob".to_owned()],
        max_runs: 16,
    }))];
    for (at, reply) in replies().into_iter().enumerate() {
        messages.push(ServerMsg::Response(Response {
            id: at as u64,
            result: Ok(reply),
        }));
    }
    for code in ErrorCode::ALL {
        let error = match code {
            ErrorCode::PlanningFailed => ServiceError::planning("no backend", vec![diagnostic()]),
            code => ServiceError::new(code, format!("refused: {code}")),
        };
        messages.push(ServerMsg::Response(Response {
            id: u64::from(code.code()),
            result: Err(error),
        }));
    }
    for (sub, body) in events().into_iter().enumerate() {
        messages.push(ServerMsg::Event(Event {
            sub: sub as u64,
            body,
        }));
    }
    // Added after the first version's samples, so their positions in the corpus stay put.
    messages.push(ServerMsg::Response(Response {
        id: 19,
        result: Ok(Reply::Made {
            hash: 0xdead_beef,
            bytes: vec![7, 8, 9],
        }),
    }));
    let mut taken = PluginOut::new("np", 2);
    taken.nodes = vec!["np.triple".to_owned()];
    taken.backends = vec!["cpu-plugin".to_owned()];
    taken.library_closed = true;
    messages.push(ServerMsg::Response(Response {
        id: 20,
        result: Ok(Reply::PluginOut(taken)),
    }));
    let mut bare = NodeInfo::new("np.old");
    bare.backends = vec!["cpu-plugin".to_owned()];
    bare.inputs = vec![nodes::PortInfo::new("x", "u32")];
    bare.ports_only = true;
    messages.push(ServerMsg::Response(Response {
        id: 21,
        result: Ok(Reply::Inspection(Inspection::Nodes {
            nodes: vec![node(), bare],
            next: Some("np.old".to_owned()),
        })),
    }));
    messages.push(ServerMsg::Response(Response {
        id: 22,
        result: Ok(Reply::Inspection(Inspection::Nodes {
            nodes: Vec::new(),
            next: None,
        })),
    }));
    messages.push(ServerMsg::Response(Response {
        id: 23,
        result: Ok(Reply::Channels(vec![ChannelInfo {
            graph: "cam".to_owned(),
            channel: "out".to_owned(),
            full_name: "cam.out".to_owned(),
            type_name: "i64".to_owned(),
            seq: 42,
            age_ms: 1.25,
            rate_hz: 60.0,
            topic: "vision.cam.out".to_owned(),
            peer: String::new(),
            type_expr: "i64".to_owned(),
        }])),
    }));
    messages.push(ServerMsg::Response(Response {
        id: 24,
        result: Ok(Reply::TapSample(None)),
    }));
    messages.push(ServerMsg::Response(Response {
        id: 25,
        result: Ok(Reply::TapSample(Some(TapSample {
            kind: TapKind::Json,
            seq: 5,
            timestamp_ns: 123456,
            value_json: Some("{\"x\":1}".to_owned()),
            mime: None,
            width: 0,
            height: 0,
            data_b64: None,
        }))),
    }));
    messages.push(ServerMsg::Response(Response {
        id: 26,
        result: Ok(Reply::TapSample(Some(TapSample {
            kind: TapKind::Preview,
            seq: 6,
            timestamp_ns: 234567,
            value_json: None,
            mime: Some("image/png".to_owned()),
            width: 2,
            height: 2,
            data_b64: Some("AAAA".to_owned()),
        }))),
    }));
    messages.push(ServerMsg::Response(Response {
        id: 27,
        result: Ok(Reply::ChannelSample(None)),
    }));
    messages.push(ServerMsg::Response(Response {
        id: 28,
        result: Ok(Reply::ChannelSample(Some(ChannelSample {
            topic: "vision.cam.out".to_owned(),
            peer: String::new(),
            seq: 42,
            timestamp_ns: 999999,
            type_expr: "u32".to_owned(),
            json: Some("42".to_owned()),
            bytes: vec![42, 0, 0, 0],
        }))),
    }));
    messages
}

pub fn client_messages() -> Vec<ClientMsg> {
    let mut messages = vec![ClientMsg::Hello(ServiceHello::client())];
    for (id, op) in ops().into_iter().enumerate() {
        messages.push(ClientMsg::Request(Request {
            id: id as u64,
            session: "tools".to_owned(),
            op,
        }));
    }
    messages
}

/// A server's message as a side built at the first version sent it: every field added since at
/// its default. Added since: a fault event's `code` and `own_code`, and a telemetry row's
/// `timed_runs`, `time_ns` and `bytes`.
#[allow(dead_code)] // each test binary uses the helpers it needs
pub fn as_first_sent(mut message: ServerMsg) -> ServerMsg {
    match &mut message {
        ServerMsg::Event(daedalus_wire::service::Event {
            body: EventBody::Fault(fault),
            ..
        }) => {
            fault.code = 0;
            fault.own_code = false;
        }
        // The first version's hello offers no made-plan ops, take-out, graph CRUD or peek.
        ServerMsg::Hello(hello) => {
            hello.capabilities.ops.retain(|op| {
                !matches!(
                    op,
                    OpKind::MakePlan
                        | OpKind::PutPlan
                        | OpKind::TakeOutPlugin
                        | OpKind::DeleteGraph
                        | OpKind::RenameGraph
                        | OpKind::Peek
                        | OpKind::ListChannels
                        | OpKind::Tap
                        | OpKind::Untap
                        | OpKind::TapRead
                        | OpKind::PushChannel
                        | OpKind::ReadChannel
                )
            });
        }
        ServerMsg::Response(Response {
            result: Ok(Reply::Inspection(Inspection::Run(info))),
            ..
        }) => {
            info.plan_explain = None;
            info.auto_step = false;
        }
        // The first version's stop never ran out of time.
        ServerMsg::Response(Response {
            result: Ok(Reply::Stopped { timed_out, .. }),
            ..
        }) => *timed_out = false,
        ServerMsg::Response(Response {
            result: Ok(Reply::Inspection(Inspection::Host(info))),
            ..
        }) => {
            for run in &mut info.runs {
                run.auto_step = false;
            }
        }
        ServerMsg::Response(Response {
            result: Ok(Reply::Inspection(Inspection::Telemetry(info))),
            ..
        }) => {
            for row in &mut info.rows {
                row.timed_runs = 0;
                row.time_ns = 0;
                row.bytes = 0;
                row.p50_ns = 0;
                row.p90_ns = 0;
                row.p99_ns = 0;
                row.max_ns = 0;
            }
            // Metric rows, their omitted count and timing totals came after the first version.
            info.metrics.clear();
            info.metrics_omitted = 0;
            info.elapsed_ns = 0;
            info.timed_tick_ns = 0;
        }
        _ => {}
    }
    message
}
