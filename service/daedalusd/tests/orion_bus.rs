//! Verifies `daedalusd` registers `orion.publish` / `orion.subscribe` and bridges external
//! Orion topics via `push_channel` / `read_channel` / `list_channels`.

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use daedalus_client::protocol::{StartConfig, StopMode, TypedValue};
use daedalus_client::{Client, Endpoint, NodeFilter, Options, WireType, WireValue};
use daedalus_graph::{
    EdgeDoc, EdgePolicyDoc, GraphBody, GraphDoc, Lit, NodeDoc, NodeKindDoc, PortRefDoc,
};
use daedalus_types::Scalar;

struct DaemonChild(Child);

impl Drop for DaemonChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn bridge(id: &str, ports: &[(&str, &str)]) -> NodeDoc {
    let mut node = NodeDoc::new(id);
    node.kind = NodeKindDoc::HostBridge;
    for (name, ty) in ports {
        node.port_types.insert((*name).to_owned(), (*ty).to_owned());
    }
    node
}

fn node_with_consts(id: &str, consts: &[(&str, Lit)]) -> NodeDoc {
    let mut node = NodeDoc::new(id);
    for (k, v) in consts {
        node.consts.insert((*k).to_owned(), v.clone());
    }
    node
}

fn edge(from_node: u32, from_port: &str, to_node: u32, to_port: &str) -> EdgeDoc {
    EdgeDoc {
        from: PortRefDoc {
            node: from_node,
            port: from_port.to_owned(),
        },
        to: PortRefDoc {
            node: to_node,
            port: to_port.to_owned(),
        },
        policy: EdgePolicyDoc::Fifo,
    }
}

fn doc_json(nodes: Vec<NodeDoc>, edges: Vec<EdgeDoc>) -> String {
    GraphDoc::new(GraphBody {
        nodes,
        edges,
        ..GraphBody::default()
    })
    .to_json()
    .expect("graph json")
}

#[test]
fn daedalusd_serves_orion_pub_sub_and_external_bridge_ops() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("daedalusd-orion-bus");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    let sock = dir.join("daemon.sock");
    let cfg = dir.join("daedalusd.toml");
    std::fs::write(&cfg, format!("listen = [\"unix:{}\"]\n", sock.display())).unwrap();

    let child = DaemonChild(
        Command::new(env!("CARGO_BIN_EXE_daedalusd"))
            .arg("--config")
            .arg(&cfg)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn daedalusd"),
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let client = loop {
        if let Ok(c) = Client::connect(Endpoint::unix(&sock), Options::default()) {
            break c;
        }
        assert!(
            Instant::now() < deadline,
            "daedalusd did not listen in time"
        );
        std::thread::sleep(Duration::from_millis(20));
    };

    // 1. Both `orion.publish` and `orion.subscribe` appear in inspect nodes, and `orion.subscribe`
    //    exposes the `wait_ms` config port (default 0, 0..=5000).
    let listed = client.nodes(&NodeFilter::default()).unwrap();
    assert!(listed.iter().any(|n| n.id == "orion.publish"), "{listed:?}");
    let sub_decl = listed
        .iter()
        .find(|n| n.id == "orion.subscribe")
        .expect("orion.subscribe registered");
    let wait_port = sub_decl
        .inputs
        .iter()
        .find(|p| p.name == "wait_ms")
        .expect("orion.subscribe exposes wait_ms");
    assert_eq!(
        wait_port.default,
        Some(daedalus_client::protocol::Lit::Int(0))
    );
    assert_eq!(wait_port.min, Some(daedalus_client::protocol::Lit::Int(0)));
    assert_eq!(
        wait_port.max,
        Some(daedalus_client::protocol::Lit::Int(5000))
    );

    // 2. Graph A publishes via `orion.publish(topic="tags")` -> `vision.cam.tags`.
    let pub_g = doc_json(
        vec![
            bridge("in_b", &[("x", "u32")]),
            node_with_consts("orion.publish", &[("topic", Lit::Str("tags".to_owned()))]),
            bridge("out_b", &[("y", "u32")]),
        ],
        vec![edge(0, "x", 1, "value"), edge(1, "out", 2, "y")],
    );
    assert!(client.put_graph("cam", &pub_g).unwrap().is_empty());

    // 3. Graph B subscribes to local `vision.cam.tags` and remote peer `raze-2|nav/pose`.
    let sub_g = doc_json(
        vec![
            node_with_consts(
                "orion.subscribe",
                &[
                    ("topic", Lit::Str("vision.cam.tags".to_owned())),
                    ("max_age_ms", Lit::Int(5000)),
                ],
            ),
            node_with_consts(
                "orion.subscribe",
                &[
                    ("topic", Lit::Str("nav/pose".to_owned())),
                    ("peer", Lit::Str("raze-2".to_owned())),
                    ("max_age_ms", Lit::Int(5000)),
                ],
            ),
            bridge("out_b", &[("local", "u32"), ("remote", "u32")]),
        ],
        vec![edge(0, "value", 2, "local"), edge(1, "value", 2, "remote")],
    );
    let diags = client.put_graph("sub", &sub_g).unwrap();
    assert!(
        diags
            .iter()
            .all(|d| d.severity != daedalus_client::protocol::Severity::Error),
        "{diags:?}"
    );

    let run_pub = client.start("cam", StartConfig::default()).unwrap();
    let run_sub = client.start("sub", StartConfig::default()).unwrap();

    client
        .feed(
            run_pub,
            "x",
            TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(55)),
        )
        .unwrap();
    client.step(run_pub, 1).unwrap();
    assert_eq!(
        client.take(run_pub, "y").unwrap().unwrap().value,
        WireValue::U32(55)
    );

    // Bridge reads out local `vision.cam.tags` and pushes external `raze-2|nav/pose`.
    let sample = client
        .read_channel("vision.cam.tags", "")
        .unwrap()
        .expect("local sample");
    assert_eq!(sample.json.as_deref(), Some("55"));
    assert_eq!(sample.type_expr, "u32");

    client
        .push_channel(
            "nav/pose",
            "raze-2",
            "u32",
            TypedValue::new(WireType::Scalar(Scalar::U32), WireValue::U32(888)),
        )
        .unwrap();

    client.step(run_sub, 1).unwrap();
    assert_eq!(
        client.take(run_sub, "local").unwrap().unwrap().value,
        WireValue::U32(55)
    );
    assert_eq!(
        client.take(run_sub, "remote").unwrap().unwrap().value,
        WireValue::U32(888)
    );

    client.stop(run_pub, StopMode::Immediate).unwrap();
    client.stop(run_sub, StopMode::Immediate).unwrap();

    // 4. Zero-HostBridge, zero-To-JSON event-driven graph on `daedalusd`:
    //    `orion.subscribe(wait_ms=500) -> daedalus:logic.compare(op="gt", b=100) -> orion.publish`.
    let relay_g = doc_json(
        vec![
            node_with_consts(
                "orion.subscribe",
                &[
                    ("topic", Lit::Str("vision.live.in".to_owned())),
                    ("max_age_ms", Lit::Int(5000)),
                    ("wait_ms", Lit::Int(500)),
                ],
            ),
            node_with_consts(
                "daedalus:logic.compare",
                &[("op", Lit::Str("gt".to_owned())), ("b", Lit::Int(100))],
            ),
            node_with_consts("orion.publish", &[("topic", Lit::Str("out".to_owned()))]),
        ],
        vec![edge(0, "value", 1, "a"), edge(1, "out", 2, "value")],
    );
    let diags = client.put_graph("relay", &relay_g).unwrap();
    assert!(
        diags
            .iter()
            .all(|d| d.severity != daedalus_client::protocol::Severity::Error),
        "{diags:?}"
    );
    let run_relay = client
        .start(
            "relay",
            StartConfig {
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();

    std::thread::sleep(Duration::from_millis(30));
    assert!(
        client
            .read_channel("vision.relay.out", "")
            .unwrap()
            .is_none()
    );

    let t0 = Instant::now();
    client
        .push_channel(
            "vision.live.in",
            "",
            "i64",
            TypedValue::new(WireType::Scalar(Scalar::Int), WireValue::I64(999)),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let relayed = loop {
        if let Some(s) = client.read_channel("vision.relay.out", "").unwrap() {
            break s;
        }
        assert!(Instant::now() < deadline, "event-driven relay did not fire");
        std::thread::sleep(Duration::from_millis(2));
    };
    assert!(t0.elapsed() < Duration::from_millis(200));
    assert_eq!(relayed.json.as_deref(), Some("true"));
    assert_eq!(relayed.seq, 1);

    let t_stop = Instant::now();
    client.stop(run_relay, StopMode::Immediate).unwrap();
    assert!(
        t_stop.elapsed() < Duration::from_millis(150),
        "StopMode::Immediate stalled: {:?}",
        t_stop.elapsed()
    );

    drop(client);
    drop(child);
    let _ = std::fs::remove_dir_all(&dir);
}
