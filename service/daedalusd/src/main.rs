//! `daedalusd`: one Daedalus host in its own process. Clients reach it over a unix socket, TCP
//! on the loopback interface, or its own stdin and stdout. It loads the plugins in its plugin
//! directory, and SIGTERM or SIGINT stops it: listeners close, runs are cancelled and dropped,
//! and each plugin's library is closed once nothing compiled from it is left.

#![forbid(unsafe_code)]

mod config;
mod logging;
mod plugins;
mod retry;
mod signals;
#[cfg(feature = "workers")]
mod workers;

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use daedalus_host::listen::{ListenOptions, Listener, ServiceHost, WireCodecs};
use daedalus_registry::Registry;

use config::{Config, DEFAULT_CONFIG, Listen};
use logging::{error, info, warning};
use plugins::{Plugins, Probes};
use retry::{Attempt, Note};
use signals::Stop;

const USAGE: &str = "\
usage: daedalusd [--config FILE] [--check-config] [--stdio]

  --config FILE    read FILE (default /etc/daedalusd/daedalusd.toml, if it exists)
  --check-config   check the config, print what it resolves to, and exit
  --stdio          serve one session on stdin and stdout, and exit when stdin closes
";

/// How long a stopping daemon waits for sessions to close and plugins to be released.
const GRACE: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(20);

struct Args {
    config: Option<PathBuf>,
    check: bool,
    stdio: bool,
}

fn parse_args(args: impl Iterator<Item = String>) -> Result<Args, String> {
    let mut parsed = Args {
        config: None,
        check: false,
        stdio: false,
    };
    let mut args = args;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" => {
                let path = args.next().ok_or("--config needs a file")?;
                parsed.config = Some(PathBuf::from(path));
            }
            "--check-config" => parsed.check = true,
            "--stdio" => parsed.stdio = true,
            "--help" | "-h" => return Err(String::new()),
            other => return Err(format!("unknown argument `{other}`")),
        }
    }
    Ok(parsed)
}

fn out(text: &str) {
    let _ = std::io::stdout().lock().write_all(text.as_bytes());
}

fn err(text: &str) {
    let _ = std::io::stderr().lock().write_all(text.as_bytes());
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// The config: the named file, or the default one if it is there, or every default.
fn load_config(path: Option<&Path>) -> Result<(Config, String), config::ConfigError> {
    match path {
        Some(path) => Ok((Config::load(path)?, path.display().to_string())),
        None if Path::new(DEFAULT_CONFIG).exists() => Ok((
            Config::load(Path::new(DEFAULT_CONFIG))?,
            DEFAULT_CONFIG.to_owned(),
        )),
        None => Ok((Config::default(), "(defaults)".to_owned())),
    }
}

/// The sockets a service manager passed in, if it passed any.
#[cfg(unix)]
fn adopted(host: &Arc<ServiceHost>) -> Vec<Listener> {
    let mut passed = listenfd::ListenFd::from_env();
    let mut listeners = Vec::new();
    for index in 0..passed.len() {
        match passed.take_unix_listener(index) {
            Ok(Some(listener)) => listeners.push(host.listen_unix_adopted(listener)),
            Ok(None) => {}
            Err(error) => warning!("passed socket {index} is not a unix listener: {error}"),
        }
    }
    listeners
}

#[cfg(not(unix))]
fn adopted(_: &Arc<ServiceHost>) -> Vec<Listener> {
    Vec::new()
}

fn open(host: &Arc<ServiceHost>, listen: &Listen) -> std::io::Result<Listener> {
    match listen {
        #[cfg(unix)]
        Listen::Unix(path) => {
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            host.listen_unix(path)
        }
        #[cfg(not(unix))]
        Listen::Unix(path) => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            format!("{}: this platform has no unix sockets", path.display()),
        )),
        Listen::Tcp(addr) => host.listen_tcp(*addr).map(|(listener, _)| listener),
    }
}

/// Waits for `done`, for at most the grace period.
fn within_grace(mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + GRACE;
    while !done() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(POLL);
    }
    true
}

/// Stores each `*.plan` file in `dir` under its file stem, in the default session.
fn store_plans(host: &ServiceHost, dir: &std::path::Path) {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) => {
            warning!("plan_dir {}: {error}", dir.display());
            return;
        }
    };
    let mut paths: Vec<_> = entries
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.extension().is_some_and(|ext| ext == "plan"))
        .collect();
    paths.sort();
    for path in paths {
        let Some(name) = path.file_stem().and_then(|stem| stem.to_str()) else {
            warning!("plan {}: its name is not text", path.display());
            continue;
        };
        let stored = std::fs::read(&path)
            .map_err(|error| error.to_string())
            .and_then(|bytes| {
                host.put_plan(daedalus_wire::service::DEFAULT_SESSION, name, &bytes)
                    .map_err(|error| error.message)
            });
        match stored {
            Ok(()) => info!("plan {name} stored"),
            Err(error) => warning!("plan {}: {error}", path.display()),
        }
    }
}

/// Warns when the lock, or the directory it is in, can be written by someone other than its owner:
/// then anyone who can write it can approve a file.
#[cfg(unix)]
fn warn_if_open(lock: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let dir = match lock.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    for (what, path) in [("lock", lock), ("lock directory", dir)] {
        if let Ok(meta) = std::fs::metadata(path)
            && meta.permissions().mode() & 0o022 != 0
        {
            warning!(
                "{what} {} is writable by its group or others",
                path.display()
            );
        }
    }
}

#[cfg(not(unix))]
fn warn_if_open(_: &Path) {}

fn run(args: &Args, config: &Config) -> Result<bool, String> {
    let stop = Stop::install().map_err(|error| format!("signal handlers: {error}"))?;
    let probes: Probes = Arc::new(Mutex::new(Vec::new()));
    let integrity = config.integrity().map_err(|error| error.to_string())?;
    if let Some(lock) = integrity.lock_path() {
        info!(
            "integrity: checking plugins and workers against {}",
            lock.display()
        );
        warn_if_open(lock);
    }
    // The workers, when the config names any: their backend is the host's, and the plugins list them.
    #[cfg(feature = "workers")]
    let workers = (!config.workers.is_empty())
        .then(|| workers::Workers::new(integrity.clone(), &config.workers));
    let (notes_tx, notes_rx) = std::sync::mpsc::channel::<Note>();
    let options = ListenOptions {
        max_runs: config.max_runs,
        connections: match config.connections {
            0 => ListenOptions::default().connections,
            limit => limit,
        },
        ..ListenOptions::default()
    };
    let builder = ServiceHost::builder(Registry::new())
        .with_builtins()
        .with_topic_nodes("orion.publish", "orion.subscribe");
    #[cfg(target_os = "linux")]
    let builder = builder.with_tap_foreign_decoder(linux_foreign_tap_decoder());
    #[cfg(feature = "workers")]
    let builder = match &workers {
        Some(workers) => builder.backend(workers.backend()),
        None => builder,
    };
    let plugins = Plugins::new(Arc::clone(&probes), integrity, notes_tx.clone());
    #[cfg(feature = "workers")]
    let plugins = match &workers {
        Some(workers) => plugins.with_workers(Arc::clone(workers)),
        None => plugins,
    };
    let host = builder
        .plugins(Box::new(plugins))
        // Every backend here is a plugin's or a worker's, and each reads a cell's bytes.
        .codecs(WireCodecs::byte_form())
        .options(options)
        .build();

    // Plugins first, so a client that connects finds them. One that fails is tried again in the
    // background and does not hold the daemon up. Workers are started on that same thread.
    let failed: Vec<Box<dyn Attempt>> = match &config.plugin_dir {
        Some(dir) => plugins::load_all(&host, plugins::scan(dir)),
        None => Vec::new(),
    };
    // The workers are started by the retry thread, at once, so the listeners open without waiting
    // for any worker's hello.
    #[cfg(feature = "workers")]
    let starting: Vec<Box<dyn Attempt>> = workers
        .as_ref()
        .map_or_else(Vec::new, |workers| workers.attempts());
    #[cfg(not(feature = "workers"))]
    let starting: Vec<Box<dyn Attempt>> = Vec::new();
    let retrying = retry::retry_in_background(Arc::clone(&host), failed, starting, notes_rx);

    // Made plans next. A file that doesn't read or bind is logged and skipped; nothing starts.
    if let Some(dir) = &config.plan_dir {
        store_plans(&host, dir);
    }

    let mut listeners = adopted(&host);
    if listeners.is_empty() && !args.stdio {
        for listen in config.listeners(env).map_err(|error| error.to_string())? {
            let listener = open(&host, &listen).map_err(|error| format!("{listen}: {error}"))?;
            listeners.push(listener);
        }
    }
    for listener in &listeners {
        info!("listening on {}", listener.address());
    }
    if args.stdio {
        // One session on stdin and stdout. When stdin closes the daemon stops, as on a signal.
        let (host, stop) = (Arc::clone(&host), stop.clone());
        std::thread::Builder::new()
            .name("daedalusd-stdio".to_owned())
            .spawn(move || {
                host.serve_stdio();
                stop.ask();
            })
            .map_err(|error| format!("stdio session: {error}"))?;
    }

    while !stop.asked() {
        std::thread::sleep(POLL);
    }
    info!("stopping");
    let runs = host.shutdown();
    let drained = within_grace(|| host.connections() == 0);
    if !drained {
        warning!("{} connections did not close in time", host.connections());
    }
    for listener in listeners {
        listener.join();
    }
    let _ = notes_tx.send(Note::Stop);
    if let Some(retrying) = retrying {
        let _ = retrying.join();
    }
    // The host holds the plugins' backends. With it gone, a library stays open only while a
    // step compiled from it is still held, and none should be.
    drop(host);
    #[cfg(feature = "workers")]
    if let Some(workers) = &workers {
        workers.shutdown();
    }
    let retired = within_grace(|| plugins::still_open(&probes).is_empty());
    for name in plugins::still_open(&probes) {
        warning!("plugin {name} was not released");
    }
    info!("stopped: {runs} runs dropped");
    Ok(drained && retired)
}

/// Decodes `styx:frame` v2 and `daedalus:bytes` foreign handles during `run.tap_read` (never on
/// the hot tick path) so tapping any live camera/ISP/vision frame port returns a real preview.
#[cfg(target_os = "linux")]
fn linux_foreign_tap_decoder() -> daedalus_host::listen::TapForeignDecoder {
    use daedalus_host::listen::{TapDecoded, TapRasterPlane};
    Arc::new(|shared, _type_key| {
        let handle = shared.handle();
        if let Some(view) = daedalus_dma_sys::read_styx_frame(handle) {
            let count = (view.entry.planes as usize).min(daedalus_dma_sys::STYX_MAX_PLANES);
            let mut planes = Vec::with_capacity(count);
            for plane in &view.entry.plane[..count] {
                planes.push(TapRasterPlane {
                    offset: usize::try_from(plane.offset).unwrap_or(0),
                    stride: usize::try_from(plane.stride).unwrap_or(0),
                    len: usize::try_from(plane.len).unwrap_or(0),
                });
            }
            return Some(TapDecoded::Raster {
                width: view.entry.width,
                height: view.entry.height,
                fourcc: view.entry.fourcc,
                planes,
                bytes: view.bytes.to_vec(),
            });
        }
        if let Some(bytes) = daedalus_dma_sys::lent_bytes(handle) {
            if bytes.len() >= 24 && &bytes[..8] == b"\x89PNG\r\n\x1a\n" && &bytes[12..16] == b"IHDR"
            {
                let width = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
                let height = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
                return Some(TapDecoded::Encoded {
                    mime: "image/png",
                    width,
                    height,
                    bytes: bytes.to_vec(),
                });
            }
            if bytes.len() >= 4 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
                return Some(TapDecoded::Encoded {
                    mime: "image/jpeg",
                    width: 0,
                    height: 0,
                    bytes: bytes.to_vec(),
                });
            }
        }
        None
    })
}

fn main() -> ExitCode {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(message) if message.is_empty() => {
            out(USAGE);
            return ExitCode::SUCCESS;
        }
        Err(message) => {
            err(&format!("daedalusd: {message}\n{USAGE}"));
            return ExitCode::from(2);
        }
    };
    let (config, source) = match load_config(args.config.as_deref()) {
        Ok(loaded) => loaded,
        Err(error) => {
            err(&format!("daedalusd: config: {error}\n"));
            return ExitCode::FAILURE;
        }
    };
    let level = config.level().unwrap_or(logging::Level::Info);
    if args.check {
        return match config.listeners(env) {
            Ok(listeners) => {
                let addresses: Vec<String> = listeners.iter().map(Listen::to_string).collect();
                let plugins = config
                    .plugin_dir
                    .as_ref()
                    .map_or("(none)".to_owned(), |dir| dir.display().to_string());
                let integrity = match (
                    config.integrity.as_deref().unwrap_or("off"),
                    &config.lock_file,
                ) {
                    ("off", _) => "off".to_owned(),
                    (mode, Some(lock)) => format!("{mode} ({})", lock.display()),
                    (mode, None) => mode.to_owned(),
                };
                out(&format!(
                    "config ok: {source}\nlisten: {}\nplugin_dir: {plugins}\nworkers: {}\nintegrity: {integrity}\nmax_runs: {}\nlog_level: {}\n",
                    addresses.join(", "),
                    config.workers_text(),
                    config.max_runs,
                    logging::Level::NAMES[level as usize],
                ));
                ExitCode::SUCCESS
            }
            Err(error) => {
                err(&format!("daedalusd: config: {source}: {error}\n"));
                ExitCode::FAILURE
            }
        };
    }
    logging::set_level(level);
    match run(&args, &config) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(message) => {
            error!("{message}");
            ExitCode::FAILURE
        }
    }
}
