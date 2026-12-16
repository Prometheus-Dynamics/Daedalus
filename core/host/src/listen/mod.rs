//! The service listener: one host shared by every client that connects. Clients reach it over a
//! unix socket, over TCP on the loopback interface, or over stdio. Nothing listens on the network.
//!
//! Graphs and runs belong to the host, not to a connection. A client that disconnects leaves its
//! runs running, and another client can step them, read them and stop them. Only its watches end.
//!
//! A step never waits on a client. Answers and events are queued per session and written by that
//! session's own thread. A client that stops reading is disconnected once its queue is full, or
//! once a write to it has blocked for longer than the write timeout.

mod channels;
mod dispatch;
mod drain;
mod made;
mod nodes;
#[cfg(feature = "planner")]
mod planning;
mod probe;
mod run_info;
mod runs;
mod session;
mod stdio;
mod take_out;
mod tap;
mod tap_png;
mod tap_raster;
mod tcp;
#[cfg(unix)]
mod unix;
mod values;
mod watch;

use std::boxed::Box;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::Path;
use std::string::String;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use std::vec::Vec;

use daedalus_backend::Backend;
#[cfg(feature = "planner")]
use daedalus_graph::GraphBody;
use daedalus_made::MadePlan;
#[cfg(feature = "planner")]
use daedalus_planner::cache::PlanCache;
use daedalus_registry::Registry;
#[cfg(target_os = "linux")]
use daedalus_runner::event_fd::{EventFd, poll_readable};
use daedalus_wire::Schema;
#[cfg(feature = "planner")]
use daedalus_wire::service::PlanSummary;
use daedalus_wire::service::{
    Capabilities, EndReason, ErrorCode, OpKind, PluginInfo, PluginOut, RunId, ServiceError,
    ServiceHello, TraceRing,
};

pub use nodes::NODE_PAGE_BYTES;
pub use probe::SocketAllocations;
pub use runs::{OVERHEAD_WINDOW_CAP, TELEMETRY_BYTES};
pub use session::{Channel, FIRST_PACKET_BYTES, KEPT_PACKET_BYTES, SPARE_PACKETS};
pub use tap::{TapDecoded, TapForeignDecoder, TapRasterPlane};
pub use tcp::TcpAcceptor;
#[cfg(unix)]
pub use unix::UnixAcceptor;
pub use values::{FeedRefusal, WireCodec, WireCodecs};

use runs::RunEntry;
use session::Session;
use watch::Watchers;

/// The longest wait between two attempts to accept.
pub const ACCEPT_BACKOFF_CAP: Duration = Duration::from_secs(8);
/// The first wait after a failed accept.
pub(crate) const ACCEPT_BACKOFF_START: Duration = Duration::from_millis(50);
/// The stack of a session's writer and of the acceptor. They move bytes and call nothing deep,
/// where Rust's default is 2 MiB of address space a thread. A session's own thread keeps the
/// default: a run's ticks, and so its nodes' code, run on it (docs/weak-hardware.md, Thread
/// stacks).
pub(crate) const SMALL_STACK: usize = 64 * 1024;
/// How many connections a host serves at once, unless its options say otherwise.
pub(crate) const DEFAULT_CONNECTION_LIMIT: usize = 64;

/// The wait after `failures` failed accepts in a row. It doubles and stops growing at 8 s.
pub fn accept_backoff(failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(16);
    (ACCEPT_BACKOFF_START * (1 << doublings)).min(ACCEPT_BACKOFF_CAP)
}

/// What a listening host is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListenOptions {
    /// Most connections served at once. One more is told the host is busy, and closed.
    pub connections: usize,
    /// Most runs held at once. Zero is no limit.
    pub max_runs: u32,
    /// Most answers that may wait for one client to read. A client past this is disconnected.
    pub outbound_queue: usize,
    /// How long a write to a client may block before the client is disconnected.
    pub write_timeout: Duration,
    /// How many plans the cache keeps.
    pub plan_cache: usize,
    /// Most ticks a draining stop runs while it waits for the run to go idle.
    pub drain_ticks: u32,
    /// Longest a draining stop waits, for the tick in progress and its own drain ticks together.
    /// When it runs out the run is cancelled, as an immediate stop does, and the answer says so.
    pub drain_limit: Duration,
}

impl Default for ListenOptions {
    fn default() -> ListenOptions {
        ListenOptions {
            connections: DEFAULT_CONNECTION_LIMIT,
            max_runs: 0,
            outbound_queue: 256,
            write_timeout: Duration::from_secs(10),
            plan_cache: 32,
            drain_ticks: 10_000,
            drain_limit: Duration::from_secs(5),
        }
    }
}

/// Loads a plugin for a host. The daemon supplies one over the loader. A host without one
/// answers `load_plugin` with `unsupported`.
pub trait PluginLoader: Send {
    /// Loads the library at `path`, joins its nodes into `registry` and adds its backends.
    fn load(
        &mut self,
        path: &str,
        registry: &mut Registry,
        backends: &mut Vec<Arc<dyn Backend>>,
    ) -> Result<PluginInfo, String>;

    /// The lines `inspect host` lists after the loaded plugins, for what the loader holds that a
    /// plugin's name does not say (the state of each worker, for one). None by default.
    fn listing(&self) -> Vec<String> {
        Vec::new()
    }

    /// What the loader has that is not running yet, named. A planning error appends it, so the
    /// answer says which worker a graph is waiting for. None by default.
    fn not_running(&self) -> Vec<String> {
        Vec::new()
    }

    /// Why a backend a made plan needs is missing, when the loader knows the reason. None by default.
    fn missing_backend(&self, backend: &str) -> Option<String> {
        let _ = backend;
        None
    }

    /// The backends the plugin `name` brought, or `None` when the loader holds no plugin of that
    /// name. The host refuses a take-out while a run uses one of them. None by default.
    fn plugin_backends(&self, name: &str) -> Option<Vec<String>> {
        let _ = name;
        None
    }

    /// Takes the plugin `name` out: its nodes leave `registry`, its backends leave `backends`, and
    /// the loader lets go of it, then reads whether its library closed. The host has checked that
    /// no run uses it, and holds nothing else of it. `None` when the loader holds no plugin of that
    /// name, which is every name by default.
    fn take_out(
        &mut self,
        name: &str,
        registry: &mut Registry,
        backends: &mut Vec<Arc<dyn Backend>>,
    ) -> Option<PluginOut> {
        let _ = (name, registry, backends);
        None
    }
}

/// Waits until `acceptor` has a connection waiting (true) or `stop` is signalled (false).
#[cfg(target_os = "linux")]
fn until_readable(acceptor: &impl Acceptor, stop: &EventFd) -> io::Result<bool> {
    let Some(listener) = acceptor.readable() else {
        return Ok(true);
    };
    let ready = poll_readable(&[listener, stop.as_fd()], -1)?;
    Ok(!ready[1])
}

/// Where connections come from. The unix and TCP transports implement it, and a test can too.
pub trait Acceptor: Send + 'static {
    /// Waits for the next connection.
    fn accept(&mut self) -> io::Result<Channel>;
    /// Something that makes a blocked `accept` return, by connecting to it. On Linux it is used
    /// only by an acceptor that gives no [`readable`](Acceptor::readable) descriptor.
    fn waker(&self) -> Box<dyn Fn() + Send + Sync>;
    /// The descriptor that turns readable when a connection waits, with the listener set
    /// nonblocking. Given one, the accept loop waits on it together with a stop signal of its
    /// own and calls `accept` only once it is readable, so a stopping host never depends on
    /// reaching its own address: a unix socket whose file was removed still stops.
    #[cfg(target_os = "linux")]
    fn readable(&self) -> Option<std::os::fd::BorrowedFd<'_>> {
        None
    }
    /// The address, for logs.
    fn describe(&self) -> String;
}

/// A stored graph, its document-level metadata (`GraphDoc::metadata`), and pre-serialized
/// canonical bytes + hash for zero-allocation `PlanCache` lookups.
#[cfg(feature = "planner")]
#[derive(Clone)]
pub(crate) struct StoredGraph {
    pub(crate) graph: GraphBody,
    pub(crate) metadata: BTreeMap<String, serde_json::Value>,
    pub(crate) graph_bytes: Arc<[u8]>,
    pub(crate) graph_hash: u64,
}

/// Cached canonical settings bytes + hash for `(env_epoch, priority, form)` so repeated `plan`
/// calls on an unchanged registry/backend set avoid re-serializing every declaration.
#[cfg(feature = "planner")]
pub(crate) struct CachedSettings {
    pub(crate) env_epoch: u64,
    pub(crate) priority: Vec<String>,
    pub(crate) form: daedalus_wire::service::PlanForm,
    pub(crate) bytes: Arc<[u8]>,
    pub(crate) hash: u64,
}

/// What planning needs, and what it stores.
pub(crate) struct Engine {
    pub(crate) registry: Registry,
    pub(crate) backends: Vec<Arc<dyn Backend>>,
    pub(crate) builtin_backend: Option<Arc<crate::builtins::BuiltinBackend>>,
    pub(crate) plugins: Option<Box<dyn PluginLoader>>,
    pub(crate) loaded: Vec<String>,
    /// The plugins taken out and not loaded again since, so a second take-out says so.
    pub(crate) taken_out: BTreeSet<String>,
    /// Bumped whenever `registry` or `backends` changes, invalidating `settings_cache`.
    pub(crate) env_epoch: u64,
    /// Made plans, by session and then by name. A name is a graph or a plan, never both.
    pub(crate) plans: BTreeMap<String, BTreeMap<String, Arc<MadePlan>>>,
    /// Stored graphs, by session and then by name.
    #[cfg(feature = "planner")]
    pub(crate) graphs: BTreeMap<String, BTreeMap<String, StoredGraph>>,
    #[cfg(feature = "planner")]
    pub(crate) cache: PlanCache<CachedPlan>,
    #[cfg(feature = "planner")]
    pub(crate) settings_cache: Option<CachedSettings>,
}

/// A plan the cache keeps: its summary, optional cached served-plan explanation JSON, and the
/// backends it was made with, so a plugin taken out takes the plans made with its backends out
/// with it.
#[cfg(feature = "planner")]
pub(crate) struct CachedPlan {
    pub(crate) summary: PlanSummary,
    pub(crate) explain: Option<Arc<str>>,
    pub(crate) backends: Vec<String>,
}

/// Whether an op needs a plugin loader: a host without one doesn't offer it, and refuses it with
/// the same words. Loading a plugin and taking one out need the same thing.
pub(crate) fn plugin_op(op: OpKind) -> bool {
    matches!(op, OpKind::LoadPlugin | OpKind::TakeOutPlugin)
}

/// The host's plugin loader, for the ops that need one: [`plugin_op`]. A host without one
/// refuses each of them here, in the same words.
pub(crate) fn loader(
    plugins: &mut Option<Box<dyn PluginLoader>>,
) -> Result<&mut Box<dyn PluginLoader>, ServiceError> {
    plugins
        .as_mut()
        .ok_or_else(|| ServiceError::new(ErrorCode::Unsupported, "this host loads no plugins"))
}

/// Whether a host answers an op that needs the planner. One built without it doesn't offer them.
fn planner_op(op: OpKind) -> bool {
    cfg!(feature = "planner")
        || !matches!(
            op,
            OpKind::PutGraph | OpKind::PatchGraph | OpKind::Plan | OpKind::MakePlan | OpKind::Cache
        )
}

/// One host, shared by every session of every listener opened on it.
pub struct ServiceHost {
    pub(crate) engine: Mutex<Engine>,
    pub(crate) runs: RwLock<BTreeMap<RunId, Arc<RunEntry>>>,
    pub(crate) watchers: Mutex<Watchers>,
    watcher_total: Arc<AtomicUsize>,
    watcher_all_outputs: Arc<AtomicUsize>,
    pub(crate) trace: Mutex<TraceRing>,
    sessions: Mutex<BTreeMap<u64, Arc<Session>>>,
    wakers: Mutex<Vec<Box<dyn Fn() + Send + Sync>>>,
    next_run: AtomicU64,
    next_session: AtomicU64,
    stopping: AtomicBool,
    options: ListenOptions,
    pub(crate) codecs: Arc<WireCodecs>,
    pub(crate) channel_bus: Arc<crate::channel_bus::ChannelBus>,
    pub(crate) tap_foreign_decoders: Vec<TapForeignDecoder>,
    serves_plugins: bool,
    started: Instant,
    pub(crate) probe: probe::SocketProbe,
    /// Most bytes a page of `inspect nodes` takes as a packet.
    pub(crate) node_page_bytes: usize,
    /// Most bytes a telemetry answer takes as a packet, before the client's own cap.
    pub(crate) telemetry_bytes: usize,
}

/// Collects what a host is made of.
pub struct ServiceHostBuilder {
    registry: Registry,
    backends: Vec<Arc<dyn Backend>>,
    plugins: Option<Box<dyn PluginLoader>>,
    codecs: WireCodecs,
    options: ListenOptions,
    node_page_bytes: usize,
    telemetry_bytes: usize,
    enable_builtins: bool,
    topic_aliases: Vec<(String, String)>,
    tap_foreign_decoders: Vec<TapForeignDecoder>,
}

impl ServiceHostBuilder {
    /// Registers a decoder callback invoked only during `run.tap_read` (never on the hot tick
    /// path) to turn foreign-handle values into preview rasters or JSON.
    pub fn with_tap_foreign_decoder(mut self, decoder: TapForeignDecoder) -> ServiceHostBuilder {
        self.tap_foreign_decoders.push(decoder);
        self
    }
    /// Registers the seven built-in runtime nodes (`daedalus:pipeline.{publish,subscribe}`,
    /// `daedalus:data.to_json`, `daedalus:logic.{switch,gate,coalesce,compare}`) and attaches
    /// their in-process backend backed by the host's [`ChannelBus`](crate::channel_bus::ChannelBus).
    pub fn with_builtins(mut self) -> ServiceHostBuilder {
        self.enable_builtins = true;
        self
    }

    /// Registers an additional pair of generic topic pub/sub node IDs backed by the host's
    /// [`ChannelBus`](crate::channel_bus::ChannelBus) (implies [`with_builtins`](Self::with_builtins)).
    pub fn with_topic_nodes(
        mut self,
        publish_id: impl Into<String>,
        subscribe_id: impl Into<String>,
    ) -> ServiceHostBuilder {
        self.enable_builtins = true;
        self.topic_aliases
            .push((publish_id.into(), subscribe_id.into()));
        self
    }

    /// Adds a backend. Backends are tried in the order they are added, unless a request names a
    /// priority.
    pub fn backend(mut self, backend: Arc<dyn Backend>) -> ServiceHostBuilder {
        self.backends.push(backend);
        self
    }

    pub fn plugins(mut self, loader: Box<dyn PluginLoader>) -> ServiceHostBuilder {
        self.plugins = Some(loader);
        self
    }

    /// Replaces the value codecs. The default is every scalar.
    pub fn codecs(mut self, codecs: WireCodecs) -> ServiceHostBuilder {
        self.codecs = codecs;
        self
    }

    pub fn options(mut self, options: ListenOptions) -> ServiceHostBuilder {
        self.options = options;
        self
    }

    /// Bounds a page of `inspect nodes` to `bytes` as a packet, in place of [`NODE_PAGE_BYTES`].
    /// A page is also kept under the packet cap of the client that asks. A test pages a few
    /// nodes with a small bound.
    pub fn node_page_bytes(mut self, bytes: usize) -> ServiceHostBuilder {
        self.node_page_bytes = bytes;
        self
    }

    /// Bounds a telemetry answer to `bytes` as a packet, in place of [`TELEMETRY_BYTES`]. The
    /// metric rows fill up to it, and the rest are counted in `metrics_omitted`. A test fills a
    /// few rows with a small bound.
    pub fn telemetry_bytes(mut self, bytes: usize) -> ServiceHostBuilder {
        self.telemetry_bytes = bytes;
        self
    }

    pub fn build(mut self) -> Arc<ServiceHost> {
        let watcher_total = Arc::new(AtomicUsize::new(0));
        let watcher_all_outputs = Arc::new(AtomicUsize::new(0));
        let codecs = Arc::new(self.codecs);
        let channel_bus = crate::channel_bus::ChannelBus::new();
        let builtin_backend = if self.enable_builtins {
            crate::builtins::register_builtins(&mut self.registry);
            let mut pub_ids = Vec::with_capacity(self.topic_aliases.len());
            let mut sub_ids = Vec::with_capacity(self.topic_aliases.len());
            for (pub_id, sub_id) in self.topic_aliases {
                crate::builtins::register_topic_nodes(&mut self.registry, &pub_id, &sub_id);
                pub_ids.push(pub_id);
                sub_ids.push(sub_id);
            }
            let backend = crate::builtins::BuiltinBackend::with_topic_aliases(
                Arc::clone(&channel_bus),
                Arc::clone(&codecs),
                pub_ids,
                sub_ids,
            );
            self.backends.push(Arc::clone(&backend) as Arc<dyn Backend>);
            Some(backend)
        } else {
            None
        };
        Arc::new(ServiceHost {
            serves_plugins: self.plugins.is_some(),
            engine: Mutex::new(Engine {
                registry: self.registry,
                backends: self.backends,
                builtin_backend,
                plugins: self.plugins,
                loaded: Vec::new(),
                taken_out: BTreeSet::new(),
                env_epoch: 0,
                plans: BTreeMap::new(),
                #[cfg(feature = "planner")]
                graphs: BTreeMap::new(),
                #[cfg(feature = "planner")]
                cache: PlanCache::new(self.options.plan_cache.max(1)),
                #[cfg(feature = "planner")]
                settings_cache: None,
            }),
            runs: RwLock::new(BTreeMap::new()),
            watchers: Mutex::new(Watchers::with_counters(
                Arc::clone(&watcher_total),
                Arc::clone(&watcher_all_outputs),
            )),
            watcher_total,
            watcher_all_outputs,
            trace: Mutex::new(TraceRing::new()),
            sessions: Mutex::new(BTreeMap::new()),
            wakers: Mutex::new(Vec::new()),
            next_run: AtomicU64::new(1),
            next_session: AtomicU64::new(1),
            stopping: AtomicBool::new(false),
            options: self.options,
            codecs,
            channel_bus,
            tap_foreign_decoders: self.tap_foreign_decoders,
            started: Instant::now(),
            probe: probe::SocketProbe::new(),
            node_page_bytes: self.node_page_bytes,
            telemetry_bytes: self.telemetry_bytes,
        })
    }
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A dispatch that panicked is answered with an error, and the host goes on: what it held
    // is used as it was left.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) fn read_lock<T>(rw: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    rw.read().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) fn write_lock<T>(rw: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    rw.write().unwrap_or_else(PoisonError::into_inner)
}

/// An open listener. Dropping it does not close it: the host does, when it shuts down.
pub struct Listener {
    address: String,
    thread: Option<JoinHandle<()>>,
}

impl Listener {
    /// Where it listens, as `unix:<path>` or `tcp:<address>`.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Waits for the accept loop to end, which it does when the host shuts down.
    pub fn join(mut self) {
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Engine {
    /// A planning error's text, with what the loader has not got running named after it.
    pub(crate) fn planning_text(&self, text: String) -> String {
        let waiting = self
            .plugins
            .as_ref()
            .map(|plugins| plugins.not_running())
            .unwrap_or_default();
        if waiting.is_empty() {
            text
        } else {
            format!("{text}; not running: {}", waiting.join(", "))
        }
    }
}

impl ServiceHost {
    /// Runs `f` with the host's registry and backends, under the lock planning takes. An embedder
    /// that adds nodes or backends outside a plugin's load uses this; nothing else is locked then.
    pub fn with_engine<T>(
        &self,
        f: impl FnOnce(&mut Registry, &mut Vec<Arc<dyn Backend>>) -> T,
    ) -> T {
        let mut engine = lock(&self.engine);
        engine.env_epoch = engine.env_epoch.wrapping_add(1);
        let Engine {
            registry, backends, ..
        } = &mut *engine;
        f(registry, backends)
    }

    /// A host that plans against `registry`.
    pub fn builder(registry: Registry) -> ServiceHostBuilder {
        ServiceHostBuilder {
            registry,
            backends: Vec::new(),
            plugins: None,
            codecs: WireCodecs::scalars(),
            options: ListenOptions::default(),
            node_page_bytes: NODE_PAGE_BYTES,
            telemetry_bytes: TELEMETRY_BYTES,
            enable_builtins: false,
            topic_aliases: Vec::new(),
            tap_foreign_decoders: Vec::new(),
        }
    }

    /// The host's in-process inter-pipeline channel bus.
    pub fn channel_bus(&self) -> &Arc<crate::channel_bus::ChannelBus> {
        &self.channel_bus
    }

    /// What the socket path has allocated: see [`SocketAllocations`].
    pub fn socket_allocations(&self) -> SocketAllocations {
        self.probe.snapshot()
    }

    /// The bytes every open connection keeps in written packets' buffers for its next answers:
    /// at most `SPARE_PACKETS` buffers of `KEPT_PACKET_BYTES` each.
    pub fn retained_packet_bytes(&self) -> usize {
        lock(&self.sessions)
            .values()
            .map(|session| session.retained_bytes())
            .sum()
    }

    pub fn options(&self) -> &ListenOptions {
        &self.options
    }

    /// The hello this host sends: every op it answers, its codec keys and its run limit.
    pub fn hello(&self) -> ServiceHello {
        let ops = OpKind::ALL
            .into_iter()
            .filter(|op| self.serves_plugins || !plugin_op(*op))
            .filter(|op| planner_op(*op))
            .collect();
        ServiceHello::server(Capabilities {
            ops,
            codecs: self.codecs.opaque_keys(),
            max_runs: self.options.max_runs,
        })
    }

    pub(crate) fn codec_schema(&self) -> Schema {
        self.hello().codecs()
    }

    pub(crate) fn next_session(&self) -> u64 {
        self.next_session.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn next_run(&self) -> RunId {
        self.next_run.fetch_add(1, Ordering::Relaxed)
    }

    /// Nanoseconds since the host was made: the clock runs measure backoff against.
    pub(crate) fn now_ns(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    pub(crate) fn session_opened(&self, session: &Arc<Session>) {
        lock(&self.sessions).insert(session.id, Arc::clone(session));
    }

    pub(crate) fn session_closed(&self, session: &Session) {
        lock(&self.sessions).remove(&session.id);
        lock(&self.watchers).drop_session(session.id);
    }

    /// How many clients are connected.
    pub fn connections(&self) -> usize {
        lock(&self.sessions).len()
    }

    /// How many runs the host holds.
    pub fn run_count(&self) -> usize {
        read_lock(&self.runs).len()
    }

    /// How many requests are waiting for run `run`, or `None` for a run the host doesn't hold. A
    /// run that steps itself starts no tick while one is waiting.
    pub fn requests_waiting(&self, run: RunId) -> Option<usize> {
        read_lock(&self.runs)
            .get(&run)
            .map(|entry| entry.requests_waiting())
    }

    /// How many watches are subscribed.
    pub fn watch_count(&self) -> usize {
        lock(&self.watchers).len()
    }

    /// Lock-free check for whether any watch exists at all.
    pub(crate) fn has_watchers(&self) -> bool {
        self.watcher_total.load(Ordering::Acquire) != 0
    }

    /// Lock-free check for whether any `WatchTarget::All` watch asks for `EventKinds::OUTPUT`.
    pub(crate) fn has_all_output_watchers(&self) -> bool {
        self.watcher_all_outputs.load(Ordering::Acquire) != 0
    }

    /// True once [`shutdown`](ServiceHost::shutdown) has been called.
    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    /// Listens on a unix socket at `path`.
    #[cfg(unix)]
    pub fn listen_unix(self: &Arc<Self>, path: impl AsRef<Path>) -> io::Result<Listener> {
        let acceptor = UnixAcceptor::bind(path.as_ref(), Some(self.options.write_timeout))?;
        Ok(self.listen_on(acceptor, std::thread::sleep))
    }

    /// Listens on a unix socket that is already bound, as socket activation hands one over.
    #[cfg(unix)]
    pub fn listen_unix_adopted(
        self: &Arc<Self>,
        listener: std::os::unix::net::UnixListener,
    ) -> Listener {
        let acceptor = UnixAcceptor::adopt(listener, Some(self.options.write_timeout));
        self.listen_on(acceptor, std::thread::sleep)
    }

    /// Listens on a loopback TCP address. Any other address is refused.
    pub fn listen_tcp(self: &Arc<Self>, addr: SocketAddr) -> io::Result<(Listener, SocketAddr)> {
        let acceptor = TcpAcceptor::bind(addr, Some(self.options.write_timeout))?;
        let bound = acceptor.local_addr();
        Ok((self.listen_on(acceptor, std::thread::sleep), bound))
    }

    /// Listens on any acceptor. `pause` is what the loop waits with after a failed accept: the
    /// wait doubles up to 8 s, and the loop never gives up.
    pub fn listen_on(
        self: &Arc<Self>,
        mut acceptor: impl Acceptor,
        pause: impl Fn(Duration) + Send + 'static,
    ) -> Listener {
        let address = acceptor.describe();
        #[cfg(target_os = "linux")]
        let stop = acceptor
            .readable()
            .and_then(|_| EventFd::new().ok())
            .map(Arc::new);
        #[cfg(target_os = "linux")]
        let wake: Box<dyn Fn() + Send + Sync> = match &stop {
            Some(stop) => {
                let stop = Arc::clone(stop);
                Box::new(move || stop.signal())
            }
            None => acceptor.waker(),
        };
        #[cfg(not(target_os = "linux"))]
        let wake = acceptor.waker();
        lock(&self.wakers).push(wake);
        let host = Arc::clone(self);
        let thread = std::thread::Builder::new()
            .name("daedalus-accept".into())
            .stack_size(SMALL_STACK)
            .spawn(move || {
                let mut failures = 0u32;
                while !host.is_stopping() {
                    #[cfg(target_os = "linux")]
                    if let Some(stop) = &stop {
                        match until_readable(&acceptor, stop) {
                            Ok(true) => {}
                            Ok(false) => break,
                            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                            Err(_) => {
                                failures = failures.saturating_add(1);
                                pause(accept_backoff(failures));
                                continue;
                            }
                        }
                    }
                    match acceptor.accept() {
                        Ok(channel) => {
                            failures = 0;
                            if host.is_stopping() {
                                (channel.close)();
                                break;
                            }
                            host.admit(channel);
                        }
                        // Readable, then taken by the time `accept` ran: wait again.
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                        Err(_) => {
                            failures = failures.saturating_add(1);
                            pause(accept_backoff(failures));
                        }
                    }
                }
            })
            .ok();
        Listener { address, thread }
    }

    /// Starts a session for a new connection, or turns it away at the connection limit.
    fn admit(self: &Arc<Self>, channel: Channel) {
        let refuse = (self.connections() >= self.options.connections).then(|| {
            ServiceError::new(
                ErrorCode::Busy,
                std::format!(
                    "the host serves {} connections at once",
                    self.options.connections
                ),
            )
        });
        let host = Arc::clone(self);
        let spawned = std::thread::Builder::new()
            .name("daedalus-session".into())
            .spawn(move || session::serve(&host, channel, refuse));
        // A thread that could not start drops the channel, which closes the connection.
        drop(spawned);
    }

    /// Stops the host: listeners stop accepting, every run is cancelled and dropped, every watch
    /// is told, and every session is closed once what it is owed is written. Returns how many
    /// runs were dropped.
    pub fn shutdown(&self) -> usize {
        self.stopping.store(true, Ordering::Release);
        for wake in lock(&self.wakers).drain(..) {
            wake();
        }
        let runs = std::mem::take(&mut *write_lock(&self.runs));
        for entry in runs.values() {
            entry.cancel();
        }
        self.channel_bus.wake_all();
        for entry in runs.values() {
            entry.join_driver();
            entry.clear_latest();
        }
        lock(&self.watchers).end_all(EndReason::Shutdown);
        let sessions = std::mem::take(&mut *lock(&self.sessions));
        for session in sessions.values() {
            session.finish();
        }
        // A run still inside a tick is dropped by whoever holds it, once that tick returns.
        runs.len()
    }
}
