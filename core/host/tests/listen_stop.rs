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
use daedalus_wire::service::{StartConfig, StopMode};
use listen_support::{WAITING, graph, serving, u32_value, until};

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
