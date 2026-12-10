//! The performance campaign: latency percentiles and steady-state allocations across Daedalus's
//! hot paths (`campaign.rs` says which). It serves over a Unix socket and hands values through
//! Linux shared memory, so it runs on Unix only; elsewhere it says so and exits.

#[cfg(unix)]
mod campaign;

#[cfg(unix)]
fn main() {
    campaign::main();
}

#[cfg(not(unix))]
fn main() {
    #[allow(clippy::print_stderr)]
    {
        eprintln!("daedalus-perf-campaign runs on Unix only: it serves over a Unix socket");
    }
    std::process::exit(2);
}
