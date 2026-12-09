//! A draining stop has a time limit. A run whose tick never ends, as a source blocked on a peer
//! that went away is in, is cancelled once the limit runs out, and the answer says so.

mod listen_support;

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use daedalus_client::{Client, Endpoint, Options};
use daedalus_host::listen::ListenOptions;
use daedalus_wire::service::{EventKinds, StartConfig, StopMode, WatchTarget};
use listen_support::{PROBES, WAITING, graph, graph_source, serving, u32_value, until};

const LIMIT: Duration = Duration::from_millis(200);

fn connect(addr: SocketAddr) -> Client {
    Client::connect(Endpoint::tcp(addr).unwrap(), Options::default()).expect("connect")
}

fn stepping_itself(client: &Client, node: &str) -> u64 {
    client.put_graph("g", &graph(node)).unwrap();
    let run = client
        .start(
            "g",
            StartConfig {
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();
    client.feed(run, "in", u32_value(1)).unwrap();
    run
}

#[test]
fn a_draining_stop_of_a_run_stuck_in_its_tick_cancels_it_at_the_limit_and_says_so() {
    let (_host, addr) = serving(ListenOptions {
        drain_limit: LIMIT,
        ..ListenOptions::default()
    });
    let client = connect(addr);
    let run = stepping_itself(&client, "t.wait");
    until("the body to be running", || WAITING.load(Ordering::SeqCst));

    let started = Instant::now();
    let (tx, rx) = mpsc::channel();
    let stopping = client.clone();
    thread::spawn(move || tx.send(stopping.stop(run, StopMode::Drain)));
    let stopped = rx
        .recv_timeout(Duration::from_secs(60))
        .expect("the stop answers")
        .expect("the stop is not refused");
    assert!(stopped.timed_out, "{stopped:?}");
    assert!(started.elapsed() >= LIMIT, "{:?}", started.elapsed());
    // The run is gone, as after any stop.
    assert!(client.stop(run, StopMode::Immediate).is_err());
}

#[test]
fn a_draining_stop_that_ends_in_time_does_not_say_it_ran_out() {
    let (_host, addr) = serving(ListenOptions {
        drain_limit: Duration::from_secs(60),
        ..ListenOptions::default()
    });
    let client = connect(addr);
    let run = stepping_itself(&client, "t.double");
    let stopped = client.stop(run, StopMode::Drain).unwrap();
    assert!(!stopped.timed_out, "{stopped:?}");
}

/// A stopped run holds nothing: its nodes are dropped when the stop answers, whether the run
/// stepped itself or was stepped, whether the stop drained or not, and while a client still
/// watches it. A node that holds a device lets it go then.
#[test]
fn a_stopped_run_drops_its_nodes_however_it_ran_and_stopped() {
    let live = || PROBES.load(Ordering::SeqCst);
    let (_host, addr) = serving(ListenOptions::default());
    let client = connect(addr);
    client.put_graph("p", &graph("t.probe")).unwrap();
    for auto_step in [false, true] {
        for mode in [StopMode::Drain, StopMode::Immediate] {
            let case = format!("auto_step {auto_step}, {mode:?}");
            let run = client
                .start(
                    "p",
                    StartConfig {
                        auto_step,
                        ..StartConfig::default()
                    },
                )
                .unwrap();
            assert_eq!(live(), 1, "{case}");
            let watch = client
                .watch(WatchTarget::Run(run), EventKinds::KNOWN)
                .unwrap();
            client.feed(run, "in", u32_value(2)).unwrap();
            if !auto_step {
                client.step(run, 1).unwrap();
            }
            until("the output", || client.peek(run, "out").unwrap().is_some());
            client.stop(run, mode).unwrap();
            assert_eq!(live(), 0, "a stopped run holds nothing: {case}");
            drop(watch);
        }
    }
}

/// A run that never goes idle, as a camera's source graph doesn't, drains what is waiting and
/// stops: a step that runs every tick leaves nothing waiting, so it doesn't hold the stop until
/// the drain's tick bound or its time limit.
#[test]
fn a_draining_stop_of_a_source_that_never_idles_ends_once_nothing_waits() {
    let (_host, addr) = serving(ListenOptions {
        drain_limit: Duration::from_secs(3),
        ..ListenOptions::default()
    });
    let client = connect(addr);
    client.put_graph("s", &graph_source()).unwrap();
    let run = client
        .start(
            "s",
            StartConfig {
                auto_step: true,
                ..StartConfig::default()
            },
        )
        .unwrap();
    thread::sleep(Duration::from_millis(100));
    let started = Instant::now();
    let stopped = client.stop(run, StopMode::Drain).unwrap();
    assert!(!stopped.timed_out, "{stopped:?}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
}
