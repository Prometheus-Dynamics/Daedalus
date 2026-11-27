//! Zero-dependency live fleet telemetry HTTP + SSE dashboard launcher.
//!
//! Launches [`FleetWebServer`] serving the dark-mode live SSE web dashboard (`GET /`),
//! live status JSON (`GET /api/status`), OpenMetrics 1.0 (`GET /metrics`), live anomaly
//! detection (`GET /api/anomalies`), baseline diffs (`GET /api/diff`, `GET /api/diff.md`),
//! and report exports (`GET /api/export/{md,csv,report.html}`).
//!
//! Usage:
//! ```text
//! cargo run -p daedalus-cpu --features chip-params --example fleet_web_live -- \
//!   --bind 127.0.0.1:8080 [--capture-dir <dir>] [--baseline-dir <dir>] [--stdin]
//! ```

#![forbid(unsafe_code)]

use std::io::{self, BufRead, BufReader, Write as _};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::thread;
use std::time::Duration;

use daedalus_cpu::param_host::{FleetTelemetry, FleetWebServer, FleetWebServerConfig};

struct CliArgs {
    bind: SocketAddr,
    capture_dir: Option<PathBuf>,
    baseline_dir: Option<PathBuf>,
    board_id: String,
    stale_ms: u64,
    stdin: bool,
    exit_after_eof: bool,
    help: bool,
}

fn usage() -> &'static str {
    "Usage: fleet_web_live [OPTIONS]\n\n\
     Options:\n\
       --bind <addr>          Socket address to bind (default: 127.0.0.1:8080)\n\
       --capture-dir <dir>    Pre-load a multi-board capture directory into the live fleet\n\
       --baseline-dir <dir>   Load a baseline capture directory for /api/diff & /api/diff.md\n\
       --stdin                Stream live serial JSONL or structured telemetry lines from stdin\n\
       --board-id <id>        Default board identifier for raw stdin lines (default: auto)\n\
       --stale-ms <ms>        Staleness window in milliseconds (default: 10000)\n\
       --exit-after-eof       Exit cleanly after stdin EOF instead of keeping the server open\n\
       -h, --help             Print this usage text\n"
}

fn parse_args<I: IntoIterator<Item = String>>(args: I) -> Result<CliArgs, String> {
    let mut bind: SocketAddr = "127.0.0.1:8080"
        .parse()
        .map_err(|e| format!("invalid default bind address: {e}"))?;
    let mut capture_dir = None;
    let mut baseline_dir = None;
    let mut board_id = String::new();
    let mut stale_ms = 10_000u64;
    let mut stdin = false;
    let mut exit_after_eof = false;
    let mut help = false;

    let mut it = args.into_iter().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                help = true;
            }
            "--bind" => {
                let raw = it
                    .next()
                    .ok_or_else(|| String::from("--bind requires <addr>"))?;
                bind = raw
                    .parse()
                    .map_err(|e| format!("invalid --bind address `{raw}`: {e}"))?;
            }
            "--capture-dir" => {
                let raw = it
                    .next()
                    .ok_or_else(|| String::from("--capture-dir requires <dir>"))?;
                capture_dir = Some(PathBuf::from(raw));
            }
            "--baseline-dir" => {
                let raw = it
                    .next()
                    .ok_or_else(|| String::from("--baseline-dir requires <dir>"))?;
                baseline_dir = Some(PathBuf::from(raw));
            }
            "--board-id" => {
                board_id = it
                    .next()
                    .ok_or_else(|| String::from("--board-id requires <id>"))?;
            }
            "--stale-ms" => {
                let raw = it
                    .next()
                    .ok_or_else(|| String::from("--stale-ms requires <ms>"))?;
                stale_ms = raw
                    .parse()
                    .map_err(|e| format!("invalid --stale-ms `{raw}`: {e}"))?;
            }
            "--stdin" => {
                stdin = true;
            }
            "--exit-after-eof" => {
                exit_after_eof = true;
            }
            other => {
                return Err(format!("unknown argument `{other}`"));
            }
        }
    }

    Ok(CliArgs {
        bind,
        capture_dir,
        baseline_dir,
        board_id,
        stale_ms,
        stdin,
        exit_after_eof,
        help,
    })
}

fn main() -> ExitCode {
    let mut out = io::stdout();
    let mut err_out = io::stderr();
    let cli = match parse_args(std::env::args()) {
        Ok(c) => c,
        Err(err) => {
            let _ = writeln!(err_out, "error: {err}\n\n{}", usage());
            return ExitCode::from(2);
        }
    };
    if cli.help {
        let _ = write!(out, "{}", usage());
        return ExitCode::SUCCESS;
    }

    let mut cfg = FleetWebServerConfig::loopback(0).with_param_handler(|cmd| {
        let _ = writeln!(io::stderr(), "[param] id={} val={}", cmd.id, cmd.value);
        Ok(())
    });
    cfg.bind_addr = cli.bind;
    cfg.stale_after_ms = cli.stale_ms;

    let server = match FleetWebServer::start_with_config(FleetTelemetry::new(), cfg) {
        Ok(s) => s,
        Err(err) => {
            let _ = writeln!(err_out, "error: failed to bind {}: {err}", cli.bind);
            return ExitCode::FAILURE;
        }
    };

    if let Some(dir) = cli.capture_dir.as_deref() {
        match server.load_capture_dir(dir) {
            Ok(ingest) => {
                let _ = writeln!(
                    err_out,
                    "[capture] loaded {} files ({} boards, {} entries) from {}",
                    ingest.files.len(),
                    ingest.fleet.len(),
                    ingest.entries.len(),
                    dir.display()
                );
            }
            Err(err) => {
                let _ = writeln!(
                    err_out,
                    "error: failed to load --capture-dir {}: {err}",
                    dir.display()
                );
                server.shutdown();
                return ExitCode::FAILURE;
            }
        }
    }

    if let Some(dir) = cli.baseline_dir.as_deref() {
        match server.load_baseline_capture_dir(dir) {
            Ok(ingest) => {
                let _ = writeln!(
                    err_out,
                    "[baseline] loaded {} files ({} boards) from {}",
                    ingest.files.len(),
                    ingest.fleet.len(),
                    dir.display()
                );
            }
            Err(err) => {
                let _ = writeln!(
                    err_out,
                    "error: failed to load --baseline-dir {}: {err}",
                    dir.display()
                );
                server.shutdown();
                return ExitCode::FAILURE;
            }
        }
    }

    let base_url = server.url();
    let _ = writeln!(out, "Fleet live dashboard: {base_url}/");
    let _ = writeln!(out, "  SSE stream : {base_url}/events");
    let _ = writeln!(out, "  Status JSON: {base_url}/api/status");
    let _ = writeln!(out, "  OpenMetrics: {base_url}/metrics");
    let _ = writeln!(out, "  Anomalies  : {base_url}/api/anomalies");
    let _ = writeln!(out, "  Diff JSON  : {base_url}/api/diff");
    let _ = writeln!(out, "  Diff MD    : {base_url}/api/diff.md");
    let _ = writeln!(
        out,
        "  Exports    : {base_url}/api/export/{{md,csv,report.html}}"
    );
    let _ = out.flush();

    if cli.stdin {
        let stdin = io::stdin();
        let reader = BufReader::new(stdin.lock());
        let mut ingested_frames = 0usize;
        for line_res in reader.lines() {
            match line_res {
                Ok(line) => match server.ingest_jsonl_line(&cli.board_id, &line) {
                    Ok(n) => ingested_frames += n,
                    Err(err) => {
                        let _ = writeln!(err_out, "[stdin] skipped malformed line: {err}");
                    }
                },
                Err(err) => {
                    let _ = writeln!(err_out, "[stdin] read error: {err}");
                    break;
                }
            }
        }
        let _ = writeln!(
            err_out,
            "[stdin] EOF after ingesting {ingested_frames} telemetry frames"
        );
        if cli.exit_after_eof {
            server.shutdown();
            return ExitCode::SUCCESS;
        }
    }

    loop {
        thread::sleep(Duration::from_secs(60));
    }
}
