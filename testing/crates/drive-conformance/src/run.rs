//! Runs a driver against each scenario through a live host, and checks what it printed against the
//! golden transcripts. Also the codec check, and the fixture build.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::{Duration, Instant};

use crate::scenario::{self, Proxy, Scenario};
use crate::serve::{Serving, Transport, library_under, tcp_addr};
use crate::{Failure, corpus, proxy};

/// Transcripts run side by side, at most this many at once. Each runs its own host, and a host
/// that loads plugins loads its own copy of the fixture library (`PrivateLibrary`), so the
/// library's statics (the gated node's poll count) are never shared between two transcripts.
const AT_ONCE: usize = 4;

/// How long a driver may take to answer one scenario before it is stopped.
const LIMIT: Duration = Duration::from_secs(30);
/// How long a driver's pipes have to close once it has ended. They close as it exits unless a
/// process it started holds them, so this only bounds that case.
const GRACE: Duration = Duration::from_secs(5);

/// Runs `cmd` over every scenario and every transport. Each answer is compared with the golden
/// transcript of its scenario. `fixture` is the built plugin library (`build_fixture`).
pub fn run_driver(cmd: Command, fixture: &Path) -> Vec<Failure> {
    let scenarios = match scenario::load_all() {
        Ok(scenarios) => scenarios,
        Err(error) => return vec![Failure::plain("scenarios", error)],
    };
    let mut failures = Vec::new();
    let mut runs = Vec::new();
    for scenario in &scenarios {
        match golden(&scenario.name) {
            Ok(golden) => {
                let golden = std::sync::Arc::new(golden);
                for transport in transports_for(scenario) {
                    runs.push((scenario, transport, golden.clone()));
                }
            }
            Err(error) => failures.push(Failure::plain(&scenario.name, error)),
        }
    }
    // Each run's failures in its own place, so the list reads in scenario order however the
    // runs interleave.
    let found: Vec<std::sync::Mutex<Vec<Failure>>> = runs
        .iter()
        .map(|_| std::sync::Mutex::new(Vec::new()))
        .collect();
    let next = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..AT_ONCE.min(runs.len()) {
            scope.spawn(|| {
                loop {
                    let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some((scenario, transport, golden)) = runs.get(index) else {
                        break;
                    };
                    let mut mine = Vec::new();
                    match transcript(&cmd, scenario, *transport, fixture) {
                        Ok(got) => compare(scenario, *transport, golden, &got, &mut mine),
                        Err(error) => mine.push(Failure {
                            scenario: scenario.name.clone(),
                            transport: label(scenario, *transport),
                            line: None,
                            expected: "a transcript".to_owned(),
                            got: error,
                        }),
                    }
                    *found[index]
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = mine;
                }
            });
        }
    });
    for slot in found {
        failures.extend(
            slot.into_inner()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
    }
    failures
}

/// What `run_driver` compares: the number of transcripts (a scenario over one transport) and of
/// answer lines in them.
pub fn coverage() -> Result<(usize, usize), String> {
    let scenarios = scenario::load_all()?;
    Ok(scenarios.iter().fold((0, 0), |(runs, lines), scenario| {
        let transports = transports_for(scenario).len();
        (
            runs + transports,
            lines + transports * scenario.commands.len(),
        )
    }))
}

/// The transports a scenario runs over. A scenario behind the proxy runs over TCP only.
fn transports_for(scenario: &Scenario) -> Vec<Transport> {
    if scenario.proxy != Proxy::None {
        vec![Transport::Tcp]
    } else {
        Transport::all()
    }
}

fn label(scenario: &Scenario, transport: Transport) -> String {
    match scenario.proxy {
        Proxy::None => transport.name().to_owned(),
        Proxy::Newer => format!("{}+newer", transport.name()),
        Proxy::Frames(cap) => format!("{}+frames={cap}", transport.name()),
    }
}

fn golden(name: &str) -> Result<String, String> {
    let path = scenario::golden_dir().join(format!("{name}.out"));
    std::fs::read_to_string(&path).map_err(|error| {
        format!(
            "{}: {error} (write it with BLESS=1 once the reference driver is right)",
            path.display()
        )
    })
}

fn compare(
    scenario: &Scenario,
    transport: Transport,
    golden: &str,
    got: &str,
    failures: &mut Vec<Failure>,
) {
    let expected: Vec<&str> = golden.lines().collect();
    let answers: Vec<&str> = got.lines().collect();
    for (index, (line, _)) in scenario.commands.iter().enumerate() {
        let want = expected.get(index).copied().unwrap_or("<no line>");
        let have = answers.get(index).copied().unwrap_or("<no line>");
        if want != have {
            failures.push(Failure {
                scenario: scenario.name.clone(),
                transport: label(scenario, transport),
                line: Some(*line),
                expected: want.to_owned(),
                got: have.to_owned(),
            });
        }
    }
    if answers.len() > scenario.commands.len() {
        failures.push(Failure {
            scenario: scenario.name.clone(),
            transport: label(scenario, transport),
            line: None,
            expected: format!("{} answer lines", scenario.commands.len()),
            got: format!("{} answer lines", answers.len()),
        });
    }
}

/// The transcript a driver gives for one scenario over one transport: one line per command.
pub fn transcript(
    cmd: &Command,
    scenario: &Scenario,
    transport: Transport,
    fixture: &Path,
) -> Result<String, String> {
    let library = PrivateLibrary::copy(fixture, scenario.plugins)?;
    let fixture = library.path();
    let mut lines = Vec::new();
    for (_, line) in &scenario.commands {
        lines.push(scenario::expand(line, fixture, &scenario::graphs_dir())?);
    }
    let mut input = lines.join("\n");
    input.push('\n');
    let serving = Serving::start(
        transport,
        scenario.plugins,
        scenario.metrics,
        scenario.structured,
    )?;
    let mode = match scenario.proxy {
        Proxy::None => None,
        Proxy::Newer => Some(proxy::Mode::Newer),
        Proxy::Frames(cap) => Some(proxy::Mode::SmallFrames(cap)),
    };
    let endpoint = match mode {
        Some(mode) => {
            let upstream = tcp_addr(&serving.address).ok_or("no TCP address to proxy")?;
            let front = proxy::start(upstream, mode).map_err(|error| format!("proxy: {error}"))?;
            format!("tcp:{front}")
        }
        None => serving.address.clone(),
    };
    let result = run_child(cmd, vec![endpoint], &input);
    serving.finish();
    // The answers name the fixture and the graphs by their paths, which differ per machine.
    result.map(|text| normalize(&text, fixture))
}

/// The fixture library a transcript's host loads: a copy of its own, in a directory of its own,
/// under the same file name. A library loaded from another path is another load, with statics of
/// its own. The directory is removed when the transcript ends. A host that loads no plugins uses
/// the fixture's path as it is, and nothing is copied.
struct PrivateLibrary {
    path: PathBuf,
    dir: Option<PathBuf>,
}

impl PrivateLibrary {
    fn copy(fixture: &Path, plugins: bool) -> Result<PrivateLibrary, String> {
        if !plugins {
            return Ok(PrivateLibrary {
                path: fixture.to_path_buf(),
                dir: None,
            });
        }
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "dd-drive-lib-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let name = fixture.file_name().ok_or("the fixture has no file name")?;
        std::fs::create_dir_all(&dir).map_err(|error| format!("{}: {error}", dir.display()))?;
        let library = PrivateLibrary {
            path: dir.join(name),
            dir: Some(dir),
        };
        std::fs::copy(fixture, &library.path)
            .map_err(|error| format!("copy {}: {error}", fixture.display()))?;
        Ok(library)
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for PrivateLibrary {
    fn drop(&mut self) {
        if let Some(dir) = &self.dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// The answers with the fixture's path as `{plugin}` and the graph directory as `{graphs}`. A path
/// can appear as it is or inside a JSON string, where each `\` of a Windows path is written `\\`.
fn normalize(text: &str, fixture: &Path) -> String {
    let mut text = text.to_owned();
    for (path, name) in [
        (fixture.display().to_string(), "{plugin}"),
        (scenario::graphs_dir().display().to_string(), "{graphs}"),
    ] {
        text = text
            .replace(&path.replace('\\', "\\\\"), name)
            .replace(&path, name);
    }
    text
}

/// Runs the driver once with `input` on stdin and `args` after its own arguments. Its stdout is
/// returned when it exits cleanly. A driver that outlives `LIMIT` is stopped. Once it has ended,
/// its pipes have `GRACE` to close: one a process it started still holds fails the run, naming the
/// pipe and with what was read, rather than waiting on that process.
fn run_child(cmd: &Command, args: Vec<String>, input: &str) -> Result<String, String> {
    let mut child_cmd = fresh(cmd);
    child_cmd.args(args);
    child_cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = child_cmd
        .spawn()
        .map_err(|error| format!("cannot start the driver: {error}"))?;
    let mut stdin = child.stdin.take().ok_or("no stdin")?;
    let writer_input = input.to_owned();
    let (wrote, writer) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = stdin.write_all(writer_input.as_bytes());
        let _ = wrote.send(());
    });
    let out = Pipe::read(child.stdout.take().ok_or("no stdout")?);
    let err = Pipe::read(child.stderr.take().ok_or("no stderr")?);
    let deadline = Instant::now() + LIMIT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
            Ok(None) => {
                // This child is ours: it is the process started above, and only it is stopped.
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("no end within {} s", LIMIT.as_secs()));
            }
            Err(error) => return Err(format!("waiting for the driver: {error}")),
        }
    };
    // Every wait from here shares one deadline. A thread still blocked on a pipe past it is left:
    // the process holding the pipe isn't this one's to stop, and the thread ends when it does.
    let closed = Instant::now() + GRACE;
    let left = || closed.saturating_duration_since(Instant::now());
    let stdin_open = writer.recv_timeout(left()).is_err();
    let stdout_open = !out.wait(left());
    let stderr_open = !err.wait(left());
    let open: Vec<&str> = [
        ("stdin", stdin_open),
        ("stdout", stdout_open),
        ("stderr", stderr_open),
    ]
    .into_iter()
    .filter_map(|(name, open)| open.then_some(name))
    .collect();
    let text = out.text();
    let stderr_text = err.text();
    if !open.is_empty() {
        return Err(format!(
            "the driver ended ({status}) but its {} stayed open {} s later, held by a process it \
             started; stdout so far: {:?}; stderr so far: {:?}",
            open.join(" and "),
            GRACE.as_secs(),
            text,
            stderr_text.trim_end()
        ));
    }
    if !status.success() {
        return Err(format!(
            "exit {status}: {}",
            stderr_text.trim_end().replace('\n', " / ")
        ));
    }
    Ok(text)
}

/// One of the driver's output pipes, read on a thread of its own into a buffer that can be read
/// at any time, so what came before a pipe that never closes is still there to report.
struct Pipe {
    read: Arc<Mutex<Vec<u8>>>,
    ended: mpsc::Receiver<()>,
}

impl Pipe {
    fn read(mut from: impl Read + Send + 'static) -> Pipe {
        let read = Arc::new(Mutex::new(Vec::new()));
        let (done, ended) = mpsc::channel();
        let into = Arc::clone(&read);
        std::thread::spawn(move || {
            let mut chunk = [0u8; 4096];
            loop {
                match from.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => into
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .extend_from_slice(&chunk[..n]),
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
            let _ = done.send(());
        });
        Pipe { read, ended }
    }

    /// Whether the pipe closed within `timeout`.
    fn wait(&self, timeout: Duration) -> bool {
        self.ended.recv_timeout(timeout).is_ok()
    }

    fn text(&self) -> String {
        let bytes = self.read.lock().unwrap_or_else(PoisonError::into_inner);
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

/// A new command with the same program, arguments, environment and directory.
fn fresh(cmd: &Command) -> Command {
    let mut out = Command::new(cmd.get_program());
    out.args(cmd.get_args());
    for (key, value) in cmd.get_envs() {
        match value {
            Some(value) => out.env(key, value),
            None => out.env_remove(key),
        };
    }
    if let Some(dir) = cmd.get_current_dir() {
        out.current_dir(dir);
    }
    out
}

/// Writes the golden transcripts from `cmd`, over TCP. Used with `BLESS=1` once the reference
/// driver is right. A scenario that the driver fails is reported, and its file is left alone.
pub fn bless(cmd: &Command, fixture: &Path) -> Vec<Failure> {
    let mut failures = Vec::new();
    let scenarios = match scenario::load_all() {
        Ok(scenarios) => scenarios,
        Err(error) => return vec![Failure::plain("scenarios", error)],
    };
    for scenario in &scenarios {
        match transcript(cmd, scenario, Transport::Tcp, fixture) {
            Ok(text) => {
                let path = scenario::golden_dir().join(format!("{}.out", scenario.name));
                if let Err(error) = std::fs::write(&path, text) {
                    failures.push(Failure::plain(&scenario.name, error.to_string()));
                }
            }
            Err(error) => failures.push(Failure::plain(&scenario.name, error)),
        }
    }
    bless_codec(cmd, &mut failures);
    failures
}

/// The golden file of the codec check for `kind`: the reference driver's re-encoding of each body
/// of the corpus file, one hex line each.
pub fn codec_golden(kind: &str) -> PathBuf {
    crate::scenario::golden_dir().join(format!("codec-{kind}.out"))
}

/// The codec check. `cmd` is run in recode mode on each corpus file, and each line it prints must
/// equal the golden line for that body (the reference's re-encoding). A driver that prints too few
/// lines fails, and so does one that prints a line that is not the golden one.
///
/// The golden is not the input body. The corpus holds the bytes the first version sent, and a
/// field added since is encoded at its default, so a re-encoding can be longer than its body.
pub fn run_codec_check(cmd: &Command) -> Vec<Failure> {
    let mut failures = Vec::new();
    for kind in ["client", "server"] {
        let file = format!("{kind}.bin");
        let expected = match std::fs::read_to_string(codec_golden(kind)) {
            Ok(text) => text,
            Err(error) => {
                failures.push(Failure::plain(
                    &file,
                    format!("{error} (write it with BLESS=1)"),
                ));
                continue;
            }
        };
        let args = vec![
            "--recode".to_owned(),
            kind.to_owned(),
            corpus::path(kind).display().to_string(),
        ];
        let got = match run_child(cmd, args, "") {
            Ok(text) => text,
            Err(error) => {
                failures.push(Failure {
                    scenario: file,
                    transport: "codec".to_owned(),
                    line: None,
                    expected: format!("{} lines", expected.lines().count()),
                    got: error,
                });
                continue;
            }
        };
        let answers: Vec<&str> = got.lines().collect();
        for (index, want) in expected.lines().enumerate() {
            let have = answers.get(index).copied().unwrap_or("<no line>");
            if have != want {
                failures.push(Failure {
                    scenario: file.clone(),
                    transport: "codec".to_owned(),
                    line: Some(index + 1),
                    expected: want.to_owned(),
                    got: have.to_owned(),
                });
            }
        }
        if answers.len() > expected.lines().count() {
            failures.push(Failure {
                scenario: file,
                transport: "codec".to_owned(),
                line: None,
                expected: format!("{} lines", expected.lines().count()),
                got: format!("{} lines", answers.len()),
            });
        }
    }
    failures
}

/// Writes the codec goldens from `cmd`, with the same args as the codec check.
fn bless_codec(cmd: &Command, failures: &mut Vec<Failure>) {
    for kind in ["client", "server"] {
        let args = vec![
            "--recode".to_owned(),
            kind.to_owned(),
            corpus::path(kind).display().to_string(),
        ];
        match run_child(cmd, args, "") {
            Ok(text) => {
                if let Err(error) = std::fs::write(codec_golden(kind), text) {
                    failures.push(Failure::plain(kind, error.to_string()));
                }
            }
            Err(error) => failures.push(Failure::plain(kind, error)),
        }
    }
}

/// Builds the dylib fixture into `target`, and returns the library's path. The build is a
/// separate workspace, as the loader tests build it.
pub fn build_fixture(target: &Path) -> Result<PathBuf, String> {
    let manifest =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/dylib/Cargo.toml");
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
    let status = Command::new(cargo)
        .args(["build", "-q", "--manifest-path"])
        .arg(&manifest)
        .arg("--target-dir")
        .arg(target)
        .status()
        .map_err(|error| format!("cannot run cargo: {error}"))?;
    if !status.success() {
        return Err("the dylib fixture does not build".to_owned());
    }
    Ok(library_under(target))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_windows_path_is_replaced_as_it_is_and_inside_a_json_string() {
        let fixture = Path::new(r"D:\a\target\fixture.dll");
        let text =
            r#"load D:\a\target\fixture.dll ["2|load_plugin|D:\\a\\target\\fixture.dll|none"]"#;
        assert_eq!(
            normalize(text, fixture),
            r#"load {plugin} ["2|load_plugin|{plugin}|none"]"#
        );
    }

    /// The pid the driver's child wrote to `file`.
    #[cfg(unix)]
    fn read_pid(file: &Path) -> u32 {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok(text) = std::fs::read_to_string(file)
                && let Ok(pid) = text.trim().parse::<u32>()
            {
                return pid;
            }
            assert!(Instant::now() < deadline, "no pid in {}", file.display());
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Whether process `pid` runs: its /proc entry is there and it isn't a zombie.
    #[cfg(unix)]
    fn alive(pid: u32) -> bool {
        std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
            stat.rsplit_once(')')
                .and_then(|(_, rest)| rest.split_whitespace().next())
                .is_some_and(|state| state != "Z" && state != "X")
        })
    }

    /// Stops the driver's child, by the pid it wrote itself, and waits for it to be gone, so the
    /// test leaves nothing running and waits out none of its sleep.
    #[cfg(unix)]
    fn stop(pid: u32) {
        let _ = Command::new("kill").arg(pid.to_string()).status();
        let deadline = Instant::now() + Duration::from_secs(30);
        while alive(pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !alive(pid),
            "the driver's child {pid} still runs after it was stopped"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_driver_whose_output_stays_open_after_it_ends_fails_by_name_with_what_it_wrote() {
        let dir = std::env::temp_dir().join(format!("dd-run-child-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pidfile = dir.join("pid");
        // The driver starts a process that keeps its stdout and stderr, writes, and ends.
        let script = format!(
            "sleep 10 & echo $! > '{}'; echo partial; echo noted >&2",
            pidfile.display()
        );
        let mut cmd = Command::new("sh");
        cmd.arg("-c").arg(script).arg("sh");
        let started = Instant::now();
        let result = run_child(&cmd, Vec::new(), "");
        let took = started.elapsed();
        // When the run returned, the child holding the outputs still ran: the run didn't wait for it.
        let pid = read_pid(&pidfile);
        let running = alive(pid);
        stop(pid);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            took < Duration::from_secs(9),
            "it waited {took:?} for the pipe"
        );
        assert!(
            running,
            "the driver's child {pid} had ended when the run returned"
        );
        let error = result.expect_err("an output left open must fail the run");
        assert!(error.contains("stdout"), "{error}");
        assert!(error.contains("partial"), "{error}");
        assert!(error.contains("noted"), "{error}");
    }
}
