//! Taking a plugin out over the service: its nodes, backends and cached plans go, a run on it
//! refuses the take-out by name and state, a start racing a take-out ends one of two ways, and a
//! host that loads no plugins refuses it as it refuses a load. Part of the `listen_made` binary.

use std::net::SocketAddr;
use std::sync::{Arc, Barrier};
use std::thread;

use daedalus_client::{Client, ClientError, Endpoint, Options};
use daedalus_host::listen::ServiceHost;
use daedalus_wire::service::{
    ErrorCode, InspectTarget, Inspection, OpKind, PlanOptions, ServiceError, StartConfig, StopMode,
};

use crate::listen_support::{graph, registry, serving_plugins, u32_value};

fn connect(addr: SocketAddr) -> Client {
    Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).expect("connect")
}

fn refused<T: std::fmt::Debug>(result: Result<T, ClientError>) -> ServiceError {
    match result {
        Err(ClientError::Service(error)) => error,
        other => panic!("expected a service error, got {other:?}"),
    }
}

fn plugins(client: &Client) -> Vec<String> {
    let Inspection::Host(info) = client.inspect(InspectTarget::Host).unwrap() else {
        panic!("expected the host");
    };
    info.plugins
}

fn entries(client: &Client) -> u32 {
    client.cache_inspect().unwrap().entries
}

#[test]
fn a_plugin_taken_out_takes_its_nodes_backends_and_cached_plans_and_loads_again() {
    let (_host, addr) = serving_plugins();
    let client = connect(addr);
    assert_eq!(client.load_plugin("p").unwrap().generation, 1);
    client.put_graph("g", &graph("p.double")).unwrap();
    client.put_graph("h", &graph("t.double")).unwrap();
    for name in ["g", "h"] {
        assert!(!client.plan(name, PlanOptions::default()).unwrap().cached);
    }
    assert!(client.plan("g", PlanOptions::default()).unwrap().cached);
    assert_eq!(entries(&client), 2);
    assert_eq!(plugins(&client), ["p"]);

    let taken = client.take_out_plugin("p").unwrap();
    assert_eq!(
        (
            &taken.name[..],
            taken.generation,
            &taken.nodes[..],
            &taken.backends[..]
        ),
        (
            "p",
            1,
            &["p.double".to_string()][..],
            &["p".to_string()][..]
        )
    );
    assert!(taken.library_closed, "nothing held the plugin");
    assert!(plugins(&client).is_empty(), "the host no longer lists it");
    // The plan made with its backend left the cache, and the other stayed. (A cache key covers
    // the host's backends, so the one that stayed is not found again either: it ages out.)
    assert_eq!(entries(&client), 1);
    client.plan("h", PlanOptions::default()).unwrap();
    let error = refused(client.plan("g", PlanOptions::default()));
    assert_eq!(error.code, ErrorCode::PlanningFailed);
    assert!(error.message.contains("p.double"), "{}", error.message);
    let error = refused(client.start("g", StartConfig::default()));
    assert!(error.message.contains("p.double"), "{}", error.message);

    // A second take-out, and a name never loaded, are refused in words.
    let again = refused(client.take_out_plugin("p"));
    assert_eq!(again.code, ErrorCode::PluginError);
    assert_eq!(
        again.message,
        "plugin `p` is not loaded: it was taken out already"
    );
    let unknown = refused(client.take_out_plugin("q"));
    assert_eq!(unknown.code, ErrorCode::PluginError);
    assert_eq!(unknown.message, "plugin `q` is not loaded: no plugin is");

    // It loads again, as a new generation, and its graph plans afresh.
    assert_eq!(client.load_plugin("p").unwrap().generation, 2);
    assert_eq!(plugins(&client), ["p"]);
    assert!(!client.plan("g", PlanOptions::default()).unwrap().cached);
    let unknown = refused(client.take_out_plugin("q"));
    assert_eq!(unknown.message, "plugin `q` is not loaded: loaded are `p`");
}

#[test]
fn a_run_on_the_plugin_refuses_its_take_out_naming_each_graph_and_its_state() {
    let (_host, addr) = serving_plugins();
    let client = connect(addr);
    client.load_plugin("p").unwrap();
    client.put_graph("a", &graph("p.double")).unwrap();
    client.put_graph("b", &graph("p.double")).unwrap();
    client.put_graph("other", &graph("t.double")).unwrap();
    let a = client.start("a", StartConfig::default()).unwrap();
    let b = client.start("b", StartConfig::default()).unwrap();
    let other = client.start("other", StartConfig::default()).unwrap();
    client.cancel(b).unwrap();

    let error = refused(client.take_out_plugin("p"));
    assert_eq!(error.code, ErrorCode::Busy);
    assert_eq!(
        error.message,
        format!(
            "plugin `p` is in use by graphs `a` (run {a}, running) and `b` (run {b}, cancelled \
             and still loaded): stop them first"
        )
    );
    // Nothing was taken: the running graph's body still runs.
    client.feed(a, "in", u32_value(21)).unwrap();
    client.step(a, 1).unwrap();
    assert!(client.take(a, "out").unwrap().is_some());

    client.stop(a, StopMode::Immediate).unwrap();
    let error = refused(client.take_out_plugin("p"));
    assert_eq!(
        error.message,
        format!(
            "plugin `p` is in use by graph `b` (run {b}, cancelled and still loaded): stop it first"
        )
    );
    client.stop(b, StopMode::Immediate).unwrap();
    // A run on another backend does not hold it.
    assert!(client.take_out_plugin("p").unwrap().library_closed);
    client.step(other, 1).unwrap();
}

#[test]
fn a_reload_onto_the_plugin_holds_it_and_one_off_it_lets_it_go() {
    let (_host, addr) = serving_plugins();
    let client = connect(addr);
    client.load_plugin("p").unwrap();
    client.put_graph("on", &graph("p.double")).unwrap();
    client.put_graph("off", &graph("t.double")).unwrap();
    let run = client.start("off", StartConfig::default()).unwrap();
    client.reload(run, "on").unwrap();
    let error = refused(client.take_out_plugin("p"));
    assert!(
        error
            .message
            .contains(&format!("`on` (run {run}, running)")),
        "{}",
        error.message
    );
    client.reload(run, "off").unwrap();
    client.take_out_plugin("p").unwrap();
    client.step(run, 1).unwrap();
}

/// Pin: a start naming the plugin's node, racing its take-out, either wins (the take-out is
/// refused naming the run) or loses (the start is refused naming the node). Never a run on a
/// body that was taken out.
#[test]
fn a_start_racing_a_take_out_ends_one_of_two_ways() {
    const ROUNDS: u32 = 200;
    let (_host, addr) = serving_plugins();
    let (starter, taker) = (connect(addr), connect(addr));
    starter.put_graph("g", &graph("p.double")).unwrap();
    let (mut started_first, mut taken_first) = (0u32, 0u32);
    for round in 0..ROUNDS {
        starter.load_plugin("p").unwrap();
        let gate = Arc::new(Barrier::new(2));
        let start = thread::scope(|scope| {
            let starting = scope.spawn(|| {
                gate.wait();
                starter.start("g", StartConfig::default())
            });
            gate.wait();
            let taking = taker.take_out_plugin("p");
            (starting.join().unwrap(), taking)
        });
        match start {
            (Ok(run), Err(ClientError::Service(error))) => {
                started_first += 1;
                assert_eq!(error.code, ErrorCode::Busy, "round {round}");
                assert!(
                    error.message.contains(&format!("`g` (run {run}, running)")),
                    "round {round}: {}",
                    error.message
                );
                // The body is there and runs.
                starter.feed(run, "in", u32_value(21)).unwrap();
                starter.step(run, 1).unwrap();
                assert!(starter.take(run, "out").unwrap().is_some(), "round {round}");
                starter.stop(run, StopMode::Immediate).unwrap();
                taker.take_out_plugin("p").unwrap();
            }
            (Err(ClientError::Service(error)), Ok(_taken)) => {
                taken_first += 1;
                assert_eq!(error.code, ErrorCode::PlanningFailed, "round {round}");
                assert!(
                    error.message.contains("p.double"),
                    "round {round}: {}",
                    error.message
                );
            }
            other => panic!("round {round}: neither way: {other:?}"),
        }
    }
    assert_eq!(started_first + taken_first, ROUNDS);
}

/// Pin: a take-out needs what a load needs and nothing else: a host with a plugin loader. One
/// without leaves both out of its hello and refuses both in the same words.
#[test]
fn a_host_that_loads_no_plugins_refuses_a_take_out_as_it_refuses_a_load() {
    let bare = ServiceHost::builder(registry()).build();
    let ops = bare.hello().capabilities;
    assert!(!ops.serves(OpKind::LoadPlugin));
    assert!(!ops.serves(OpKind::TakeOutPlugin));
    let load = bare.load_plugin("p").unwrap_err();
    let take = bare.take_out_plugin("p").unwrap_err();
    assert_eq!(load.code, ErrorCode::Unsupported);
    assert_eq!((take.code, &take.message), (load.code, &load.message));

    let (host, addr) = serving_plugins();
    let ops = host.hello().capabilities;
    assert!(ops.serves(OpKind::LoadPlugin) && ops.serves(OpKind::TakeOutPlugin));
    // The client sees the same in the hello it read.
    let client = connect(addr);
    let server = client.server().expect("a hello");
    assert!(server.capabilities.serves(OpKind::TakeOutPlugin));
}
