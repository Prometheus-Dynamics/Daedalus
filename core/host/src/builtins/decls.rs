//! Declarations for the seven built-in runtime nodes.

use std::string::String;
use std::vec;

use daedalus_graph::Lit;
use daedalus_registry::{OwnedBody, OwnedDecl, OwnedPort, OwnedRule, Registry, TypeRef};
use daedalus_types::{Scalar, TypeKey};

use super::BUILTIN_BACKEND_ID;

pub const NODE_PIPELINE_PUBLISH: &str = "daedalus:pipeline.publish";
pub const NODE_PIPELINE_SUBSCRIBE: &str = "daedalus:pipeline.subscribe";
pub const NODE_DATA_TO_JSON: &str = "daedalus:data.to_json";
pub const NODE_LOGIC_SWITCH: &str = "daedalus:logic.switch";
pub const NODE_LOGIC_GATE: &str = "daedalus:logic.gate";
pub const NODE_LOGIC_COALESCE: &str = "daedalus:logic.coalesce";
pub const NODE_LOGIC_COMPARE: &str = "daedalus:logic.compare";

pub const ALL_BUILTIN_NODES: [&str; 7] = [
    NODE_PIPELINE_PUBLISH,
    NODE_PIPELINE_SUBSCRIBE,
    NODE_DATA_TO_JSON,
    NODE_LOGIC_SWITCH,
    NODE_LOGIC_GATE,
    NODE_LOGIC_COALESCE,
    NODE_LOGIC_COMPARE,
];

fn generic_t() -> TypeRef {
    TypeRef::Key(TypeKey::new("generic:t"))
}

fn generic_any() -> TypeRef {
    TypeRef::Key(TypeKey::new("generic"))
}

fn scalar(s: Scalar) -> TypeRef {
    TypeRef::Key(s.key())
}

fn port(name: &str, ty: TypeRef, label: &str, desc: &str) -> OwnedPort {
    let mut p = OwnedPort::new(name, ty);
    p.label = String::from(label);
    p.description = String::from(desc);
    p
}

fn config_port(name: &str, ty: TypeRef, default: Lit, label: &str, desc: &str) -> OwnedPort {
    let mut p = port(name, ty, label, desc);
    p.optional = true;
    p.default = Some(default);
    p
}

fn decl(
    id: &str,
    label: &str,
    summary: &str,
    inputs: vec::Vec<OwnedPort>,
    outputs: vec::Vec<OwnedPort>,
) -> OwnedDecl {
    let mut d = OwnedDecl::new(
        id,
        BUILTIN_BACKEND_ID,
        inputs,
        outputs,
        OwnedBody::text(BUILTIN_BACKEND_ID, ""),
    );
    d.label = String::from(label);
    d.summary = String::from(summary);
    d
}

fn publish_decl(id: &str, label: &str, summary: &str, topic_primary: bool) -> OwnedDecl {
    let inputs = if topic_primary {
        let mut channel = config_port(
            "channel",
            scalar(Scalar::String),
            Lit::Str(String::new()),
            "Channel (Alias)",
            "Optional alias for topic when topic is left at default",
        );
        channel.advanced = true;
        vec![
            port(
                "value",
                generic_t(),
                "Value",
                "Value to publish and forward",
            ),
            config_port(
                "topic",
                scalar(Scalar::String),
                Lit::Str(String::from("out")),
                "Topic",
                "Topic name (verbatim if containing '/' or '.', else prefixed with vision.<graph>.)",
            ),
            channel,
        ]
    } else {
        let mut topic = config_port(
            "topic",
            scalar(Scalar::String),
            Lit::Str(String::new()),
            "Topic",
            "Optional topic name override (verbatim if containing '/' or '.')",
        );
        topic.advanced = true;
        vec![
            port(
                "value",
                generic_t(),
                "Value",
                "Value to publish and forward",
            ),
            config_port(
                "channel",
                scalar(Scalar::String),
                Lit::Str(String::from("out")),
                "Channel",
                "Channel name within this graph",
            ),
            topic,
        ]
    };
    decl(
        id,
        label,
        summary,
        inputs,
        vec![port("out", generic_t(), "Out", "Pass-through output")],
    )
}

fn subscribe_decl(id: &str, label: &str, summary: &str, topic_primary: bool) -> OwnedDecl {
    let mut fallback = port(
        "fallback",
        generic_t(),
        "Fallback",
        "Optional fallback value when the channel has no fresh data",
    );
    fallback.optional = true;
    let mut wait_ms = config_port(
        "wait_ms",
        scalar(Scalar::U32),
        Lit::Int(0),
        "Wait (ms)",
        "Wait up to N ms for a fresh sample on this topic before skipping the tick (0 = non-blocking)",
    );
    wait_ms.rule = OwnedRule {
        min: Some(Lit::Int(0)),
        max: Some(Lit::Int(5000)),
        ..OwnedRule::default()
    };
    let inputs = if topic_primary {
        let mut source_pipeline = config_port(
            "source_pipeline",
            scalar(Scalar::String),
            Lit::Str(String::new()),
            "Source Pipeline",
            "Legacy pipeline name when topic is empty",
        );
        source_pipeline.advanced = true;
        let mut channel = config_port(
            "channel",
            scalar(Scalar::String),
            Lit::Str(String::from("out")),
            "Channel",
            "Legacy channel name when topic is empty",
        );
        channel.advanced = true;
        vec![
            fallback,
            config_port(
                "topic",
                scalar(Scalar::String),
                Lit::Str(String::new()),
                "Topic",
                "Topic name to subscribe to",
            ),
            config_port(
                "peer",
                scalar(Scalar::String),
                Lit::Str(String::new()),
                "Peer",
                "Remote peer identifier (empty for local board)",
            ),
            config_port(
                "max_age_ms",
                scalar(Scalar::U32),
                Lit::Int(500),
                "Max Age (ms)",
                "Maximum acceptable age in milliseconds before falling back",
            ),
            wait_ms,
            source_pipeline,
            channel,
        ]
    } else {
        let mut topic = config_port(
            "topic",
            scalar(Scalar::String),
            Lit::Str(String::new()),
            "Topic",
            "Optional topic override",
        );
        topic.advanced = true;
        let mut peer = config_port(
            "peer",
            scalar(Scalar::String),
            Lit::Str(String::new()),
            "Peer",
            "Optional remote peer identifier",
        );
        peer.advanced = true;
        vec![
            fallback,
            config_port(
                "source_pipeline",
                scalar(Scalar::String),
                Lit::Str(String::new()),
                "Source Pipeline",
                "Name of the publishing graph",
            ),
            config_port(
                "channel",
                scalar(Scalar::String),
                Lit::Str(String::from("out")),
                "Channel",
                "Channel name within the source pipeline",
            ),
            config_port(
                "max_age_ms",
                scalar(Scalar::U32),
                Lit::Int(500),
                "Max Age (ms)",
                "Maximum acceptable age in milliseconds before falling back",
            ),
            wait_ms,
            topic,
            peer,
        ]
    };
    decl(
        id,
        label,
        summary,
        inputs,
        vec![
            port(
                "value",
                generic_t(),
                "Value",
                "Latest published value or fallback",
            ),
            port(
                "available",
                scalar(Scalar::Bool),
                "Available",
                "True when a fresh value was read from the channel bus",
            ),
            port(
                "age_ms",
                scalar(Scalar::Float),
                "Age (ms)",
                "Milliseconds since the last publish (-1 when never published)",
            ),
        ],
    )
}

/// Registers a pair of generic topic pub/sub nodes under `publish_id` and `subscribe_id`.
pub fn register_topic_nodes(registry: &mut Registry, publish_id: &str, subscribe_id: &str) {
    let _ = registry.register_owned(publish_decl(
        publish_id,
        "Topic Publish",
        "Publishes the latest value onto a bus topic and passes it through.",
        true,
    ));
    let _ = registry.register_owned(subscribe_decl(
        subscribe_id,
        "Topic Subscribe",
        "Subscribes to the latest value published on a local or peer topic with zero recomputation.",
        true,
    ));
}

/// Registers all built-in pipeline, serialization, and routing nodes into `registry`.
pub fn register_builtins(registry: &mut Registry) {
    let decls = [
        // 1. daedalus:pipeline.publish
        publish_decl(
            NODE_PIPELINE_PUBLISH,
            "Pipeline Publish",
            "Publishes the latest value onto the host channel bus under <graph>.<channel> and passes it through.",
            false,
        ),
        // 2. daedalus:pipeline.subscribe
        subscribe_decl(
            NODE_PIPELINE_SUBSCRIBE,
            "Pipeline Subscribe",
            "Reads the latest published value from another graph's channel with zero recomputation.",
            false,
        ),
        // 3. daedalus:data.to_json
        decl(
            NODE_DATA_TO_JSON,
            "To JSON",
            "Serializes any typed runtime value to a JSON string.",
            vec![
                port("value", generic_any(), "Value", "Any typed runtime payload"),
                config_port(
                    "pretty",
                    scalar(Scalar::Bool),
                    Lit::Bool(false),
                    "Pretty",
                    "Format output with indentation and newlines",
                ),
            ],
            vec![port(
                "json",
                scalar(Scalar::String),
                "JSON",
                "Serialized JSON text",
            )],
        ),
        // 4. daedalus:logic.switch
        {
            let mut when_true = port(
                "when_true",
                generic_t(),
                "When True",
                "Value forwarded when cond is true",
            );
            when_true.optional = true;
            let mut when_false = port(
                "when_false",
                generic_t(),
                "When False",
                "Value forwarded when cond is false",
            );
            when_false.optional = true;
            decl(
                NODE_LOGIC_SWITCH,
                "Switch",
                "Routes either when_true or when_false to out based on cond.",
                vec![
                    port(
                        "cond",
                        scalar(Scalar::Bool),
                        "Condition",
                        "Selector boolean",
                    ),
                    when_true,
                    when_false,
                ],
                vec![port("out", generic_t(), "Out", "Selected value")],
            )
        },
        // 5. daedalus:logic.gate
        {
            let mut out = port(
                "out",
                generic_t(),
                "Out",
                "Value forwarded only when allow is true",
            );
            out.conditional = true;
            decl(
                NODE_LOGIC_GATE,
                "Gate",
                "Forwards value to out only when allow is true; otherwise skips downstream.",
                vec![
                    port("value", generic_t(), "Value", "Input value"),
                    port("allow", scalar(Scalar::Bool), "Allow", "Forward when true"),
                ],
                vec![out],
            )
        },
        // 6. daedalus:logic.coalesce
        {
            let mut primary = port(
                "primary",
                generic_t(),
                "Primary",
                "Preferred value when present",
            );
            primary.optional = true;
            let mut fallback = port(
                "fallback",
                generic_t(),
                "Fallback",
                "Fallback value when primary is absent",
            );
            fallback.optional = true;
            decl(
                NODE_LOGIC_COALESCE,
                "Coalesce",
                "Outputs primary when present, otherwise fallback.",
                vec![primary, fallback],
                vec![
                    port("out", generic_t(), "Out", "Chosen value"),
                    port(
                        "used_primary",
                        scalar(Scalar::Bool),
                        "Used Primary",
                        "True when primary was selected",
                    ),
                ],
            )
        },
        // 7. daedalus:logic.compare
        {
            let mut op = config_port(
                "op",
                scalar(Scalar::String),
                Lit::Str(String::from("eq")),
                "Operator",
                "Comparison operator",
            );
            op.rule = OwnedRule {
                options: vec![
                    String::from("eq"),
                    String::from("ne"),
                    String::from("gt"),
                    String::from("ge"),
                    String::from("lt"),
                    String::from("le"),
                ],
                ..OwnedRule::default()
            };
            decl(
                NODE_LOGIC_COMPARE,
                "Compare",
                "Compares two values according to op and emits a boolean.",
                vec![
                    port("a", generic_t(), "A", "Left-hand value"),
                    port("b", generic_t(), "B", "Right-hand value"),
                    op,
                ],
                vec![port(
                    "out",
                    scalar(Scalar::Bool),
                    "Out",
                    "Comparison result",
                )],
            )
        },
    ];
    for item in decls {
        let _ = registry.register_owned(item);
    }
}
