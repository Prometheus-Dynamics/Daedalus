//! The connection: the hello, the reader thread, the pending requests, and what happens to them
//! when the connection drops.

use std::collections::HashMap;
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
#[cfg(unix)]
use std::os::unix::net::UnixStream;
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use daedalus_wire::codec::Writer;
use daedalus_wire::service::{
    ClientMsg, DEFAULT_SESSION, EndReason, ErrorCode, Event, EventBody, EventKinds, Op, OpRef,
    Reply, Response, ServerMsg, ServiceError, ServiceHello, WatchTarget,
};
use daedalus_wire::{
    DEFAULT_CAP, PacketError, Schema, read_packet, write_framed_packet, write_packet,
};

pub use crate::error::ClientError;
use crate::reconnect::{Backoff, Clock, SystemClock};
use crate::waiter::{InlinePort, ReplyTarget, Resend, ResendOp, Waiter, return_slot, take_slot};
use crate::watch::{Feed, Watch};

/// Where the server listens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Endpoint {
    /// A unix socket. The default kind.
    #[cfg(unix)]
    Unix(PathBuf),
    /// TCP on the loopback interface. No other address is accepted.
    Tcp(SocketAddr),
}

impl Endpoint {
    /// A TCP endpoint. An address that is not loopback is refused: the service does not listen on
    /// the network, and the client does not reach across it.
    pub fn tcp(addr: SocketAddr) -> Result<Endpoint, ClientError> {
        if !addr.ip().is_loopback() {
            return Err(ClientError::NotLoopback(addr));
        }
        Ok(Endpoint::Tcp(addr))
    }

    #[cfg(unix)]
    pub fn unix(path: impl Into<PathBuf>) -> Endpoint {
        Endpoint::Unix(path.into())
    }

    fn open(&self) -> io::Result<Channel> {
        match self {
            #[cfg(unix)]
            Endpoint::Unix(path) => {
                let stream = UnixStream::connect(path)?;
                let (reader, closer) = (stream.try_clone()?, stream.try_clone()?);
                Ok(Channel {
                    reader: Box::new(reader),
                    writer: Box::new(stream),
                    close: Box::new(move || {
                        let _ = closer.shutdown(Shutdown::Both);
                    }),
                })
            }
            Endpoint::Tcp(addr) => {
                let stream = TcpStream::connect(addr)?;
                let _ = stream.set_nodelay(true);
                let (reader, closer) = (stream.try_clone()?, stream.try_clone()?);
                Ok(Channel {
                    reader: Box::new(reader),
                    writer: Box::new(stream),
                    close: Box::new(move || {
                        let _ = closer.shutdown(Shutdown::Both);
                    }),
                })
            }
        }
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            #[cfg(unix)]
            Endpoint::Unix(path) => write!(f, "unix:{}", path.display()),
            Endpoint::Tcp(addr) => write!(f, "tcp:{addr}"),
        }
    }
}

struct Channel {
    reader: Box<dyn Read + Send>,
    writer: Box<dyn Write + Send>,
    close: Box<dyn Fn() + Send>,
}

/// How a client behaves.
#[derive(Clone)]
pub struct Options {
    /// Keep trying to reconnect after a disconnect. Off by default: a command line tool wants the
    /// error, and a long-lived client turns this on.
    pub reconnect: bool,
    /// What the client waits on between attempts.
    pub clock: Arc<dyn Clock>,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            reconnect: false,
            clock: Arc::new(SystemClock),
        }
    }
}

impl Options {
    /// Options for a client that reconnects.
    pub fn reconnecting() -> Options {
        Options {
            reconnect: true,
            ..Options::default()
        }
    }
}

pub(crate) type Answer = Result<Reply, ClientError>;

/// Largest reusable outgoing write buffer kept on the connection between requests.
const KEPT_WRITE_BUF: usize = 64 * 1024;
/// Initial capacity for the connection's reusable outgoing write buffer.
const FIRST_WRITE_BUF: usize = 512;

/// A watch the client holds, so it can subscribe it again.
struct WatchEntry {
    target: WatchTarget,
    kinds: EventKinds,
    session: Arc<str>,
    events: Feed,
    /// The server's number for the subscription on this connection.
    sub: Option<u64>,
}

/// Outgoing socket state kept under its own lock so socket writes never block the reader thread
/// from settling pending answers or delivering watch events.
struct WriterState {
    link: Option<Link>,
    codecs: Schema,
    cap: u32,
    buf: Vec<u8>,
}

struct State {
    hello: Option<ServiceHello>,
    pending: HashMap<u64, Waiter>,
    watches: HashMap<u64, WatchEntry>,
    /// Server subscription numbers to client watch numbers, for this connection.
    subs: HashMap<u64, u64>,
    connects: u64,
}

struct Link {
    writer: Box<dyn Write + Send>,
    close: Box<dyn Fn() + Send>,
}

struct Inner {
    endpoint: Endpoint,
    options: Options,
    /// Lock ordering: always acquire `writer` before `state` whenever both are needed.
    writer: Mutex<WriterState>,
    state: Mutex<State>,
    next_id: AtomicU64,
    closing: AtomicBool,
    reconnect: AtomicBool,
    connected: AtomicBool,
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn lock_writer(&self) -> MutexGuard<'_, WriterState> {
        self.writer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn keeps_trying(&self) -> bool {
        self.reconnect.load(Ordering::Relaxed) && !self.closing.load(Ordering::Relaxed)
    }
}

/// Closes the connection when the last client handle goes.
struct Handle {
    inner: Arc<Inner>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.inner.closing.store(true, Ordering::Relaxed);
        self.inner.connected.store(false, Ordering::Release);
        let link = self.inner.lock_writer().link.take();
        if let Some(link) = link {
            (link.close)();
        }
    }
}

/// A connection to a server. Cloning it gives another handle to the same connection, and the
/// connection closes when the last handle is dropped.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
    _handle: Arc<Handle>,
    session: Arc<str>,
}

/// Runs the hello on a fresh channel. Returns the server's hello.
fn hello(channel: &mut Channel) -> Result<ServiceHello, ClientError> {
    let body = ClientMsg::Hello(ServiceHello::client())
        .encode(&Schema::new())
        .map_err(ClientError::Wire)?;
    write_packet(&mut channel.writer, &body, DEFAULT_CAP).map_err(packet_error)?;
    let mut buf = Vec::new();
    read_packet(&mut channel.reader, DEFAULT_CAP, &mut buf).map_err(packet_error)?;
    match ServerMsg::decode(&buf, &Schema::new()).map_err(ClientError::Wire)? {
        ServerMsg::Hello(hello) => {
            hello.check().map_err(ClientError::Refused)?;
            Ok(hello)
        }
        // A server that will not take the connection says why in place of its hello.
        ServerMsg::Response(Response {
            result: Err(error), ..
        }) => Err(ClientError::Service(error)),
        other => Err(ClientError::Unexpected {
            op: "hello",
            reply: format!("{other:?}"),
        }),
    }
}

fn packet_error(error: PacketError) -> ClientError {
    match error {
        PacketError::Closed | PacketError::Truncated => ClientError::Disconnected,
        PacketError::TooLarge { len, cap } => ClientError::TooLarge {
            len: len as usize,
            cap,
        },
        PacketError::Io(error) => ClientError::Io(error),
    }
}

impl Client {
    /// Connects and runs the hello. A server with another protocol version or layout is refused.
    pub fn connect(endpoint: Endpoint, options: Options) -> Result<Client, ClientError> {
        let mut channel = endpoint.open().map_err(ClientError::Io)?;
        let server = hello(&mut channel)?;
        let inner = Arc::new(Inner {
            endpoint,
            reconnect: AtomicBool::new(options.reconnect),
            options,
            writer: Mutex::new(WriterState {
                link: None,
                codecs: Schema::new(),
                cap: DEFAULT_CAP,
                buf: Vec::with_capacity(FIRST_WRITE_BUF),
            }),
            state: Mutex::new(State {
                hello: None,
                pending: HashMap::new(),
                watches: HashMap::new(),
                subs: HashMap::new(),
                connects: 0,
            }),
            next_id: AtomicU64::new(1),
            closing: AtomicBool::new(false),
            connected: AtomicBool::new(false),
        });
        let (reader, codecs) = adopt(&inner, channel, server);
        let thread = Arc::clone(&inner);
        std::thread::Builder::new()
            .name("daedalus-client".to_owned())
            // It reads and decodes the host's answers; Rust's default of 2 MiB is far more.
            .stack_size(128 * 1024)
            .spawn(move || read_loop(&thread, reader, codecs))
            .map_err(ClientError::Io)?;
        Ok(Client {
            _handle: Arc::new(Handle {
                inner: Arc::clone(&inner),
            }),
            inner,
            session: Arc::from(DEFAULT_SESSION),
        })
    }

    pub(crate) fn with_session(&self, name: &str) -> Client {
        Client {
            inner: Arc::clone(&self.inner),
            _handle: Arc::clone(&self._handle),
            session: Arc::from(name),
        }
    }

    /// The session this handle's requests are in.
    pub fn session(&self) -> &str {
        &self.session
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.inner.endpoint
    }

    pub fn is_connected(&self) -> bool {
        self.inner.connected.load(Ordering::Acquire)
    }

    /// How many times the client has connected: one, plus one per reconnect.
    pub fn connects(&self) -> u64 {
        self.inner.lock().connects
    }

    /// The hello of the server on the current or last connection.
    pub fn server(&self) -> Option<ServiceHello> {
        self.inner.lock().hello.clone()
    }

    /// Turns reconnecting on or off by hand. Off stops the attempts after the one in progress.
    pub fn set_reconnect(&self, on: bool) {
        self.inner.reconnect.store(on, Ordering::Relaxed);
    }

    /// Closes the connection now, for every handle. Calls after this fail with `disconnected`,
    /// every watch stream ends, and the client does not reconnect.
    pub fn close(&self) {
        self.inner.closing.store(true, Ordering::Relaxed);
        self.inner.connected.store(false, Ordering::Release);
        let link = self.inner.lock_writer().link.take();
        if let Some(link) = link {
            (link.close)();
        }
    }

    /// Sends a request without waiting for its answer, so several can be in flight at once.
    pub fn send(&self, op: Op) -> Result<Pending, ClientError> {
        let (answer, wait) = channel();
        let waiter = Waiter {
            answer: Some(ReplyTarget::Channel(answer)),
            resend: None,
            watch: None,
        };
        self.send_ref_with(OpRef::Owned(op), waiter)?;
        Ok(Pending { answer: wait })
    }

    /// Sends a request and waits for its answer.
    pub fn call(&self, op: Op) -> Result<Reply, ClientError> {
        self.call_ref(OpRef::Owned(op))
    }

    /// Sends a borrowed hot-path request and waits for its answer using a pooled oneshot slot.
    pub(crate) fn call_ref(&self, op: OpRef<'_>) -> Result<Reply, ClientError> {
        let slot = take_slot();
        let waiter = Waiter {
            answer: Some(ReplyTarget::Slot(Arc::clone(&slot))),
            resend: None,
            watch: None,
        };
        if let Err(error) = self.send_ref_with(op, waiter) {
            return_slot(slot);
            return Err(error);
        }
        let result = slot.wait();
        return_slot(slot);
        result
    }

    fn send_ref_with(&self, op: OpRef<'_>, mut waiter: Waiter) -> Result<u64, ClientError> {
        let id = self.inner.id();
        let idempotent = op.kind().idempotent();
        let mut w = self.inner.lock_writer();
        if w.link.is_none() {
            return Err(ClientError::Disconnected);
        }
        let mut out = Writer::reusing_framed(std::mem::take(&mut w.buf));
        let encoded =
            ClientMsg::encode_request_ref_into(id, &self.session, &op, &mut out, &w.codecs);
        if let Err(error) = encoded {
            if out.buf.capacity() <= KEPT_WRITE_BUF {
                w.buf = out.buf;
            }
            return Err(ClientError::Wire(error));
        }
        let body_len = out.buf.len().saturating_sub(4);
        if body_len > w.cap as usize {
            let cap = w.cap;
            if out.buf.capacity() <= KEPT_WRITE_BUF {
                w.buf = out.buf;
            }
            return Err(ClientError::TooLarge { len: body_len, cap });
        }
        if idempotent {
            let resend_op = match op {
                OpRef::Peek { run, port } => ResendOp::Peek {
                    run,
                    port: InlinePort::new(port),
                },
                OpRef::TapRead { run, node, port } => ResendOp::Owned(Op::TapRead {
                    run,
                    node,
                    port: port.to_owned(),
                }),
                OpRef::ReadChannel { topic, peer } => ResendOp::Owned(Op::ReadChannel {
                    topic: topic.to_owned(),
                    peer: peer.to_owned(),
                }),
                OpRef::Owned(owned) => ResendOp::Owned(owned),
                // Feed, Step, Take, PushChannel are non-idempotent.
                OpRef::Feed { .. }
                | OpRef::Step { .. }
                | OpRef::Take { .. }
                | OpRef::PushChannel { .. } => unreachable!(),
            };
            waiter.resend = Some(Resend {
                id,
                session: Arc::clone(&self.session),
                op: resend_op,
            });
        }
        {
            self.inner.lock().pending.insert(id, waiter);
        }
        let cap = w.cap;
        let write_result = match w.link.as_mut() {
            Some(link) => write_framed_packet(&mut link.writer, &mut out.buf, cap),
            None => {
                if out.buf.capacity() <= KEPT_WRITE_BUF {
                    w.buf = out.buf;
                }
                drop(w);
                self.inner.lock().pending.remove(&id);
                return Err(ClientError::Disconnected);
            }
        };
        if out.buf.capacity() <= KEPT_WRITE_BUF {
            w.buf = out.buf;
        }
        if write_result.is_err() {
            // The reader sees the closed connection and settles whatever else is pending. This
            // request is settled here: part of it may have reached the server.
            if let Some(link) = w.link.as_ref() {
                (link.close)();
            }
            drop(w);
            self.inner.lock().pending.remove(&id);
            return Err(match idempotent {
                true => ClientError::Disconnected,
                false => ClientError::UnknownDelivery,
            });
        }
        Ok(id)
    }

    pub(crate) fn subscribe(
        &self,
        target: WatchTarget,
        kinds: EventKinds,
    ) -> Result<Watch, ClientError> {
        let (answer, wait) = channel();
        let watch = self.inner.id();
        let (events, stream) = crate::watch::stream(watch);
        self.inner.lock().watches.insert(
            watch,
            WatchEntry {
                target,
                kinds,
                session: Arc::clone(&self.session),
                events,
                sub: None,
            },
        );
        let waiter = Waiter {
            answer: Some(ReplyTarget::Channel(answer)),
            resend: None,
            watch: Some(watch),
        };
        let sent = self
            .send_ref_with(OpRef::Owned(Op::Watch { target, kinds }), waiter)
            .and_then(|_| Pending { answer: wait }.wait());
        match sent {
            Ok(Reply::Watching { .. }) => Ok(Watch {
                id: watch,
                events: stream,
                client: self.clone(),
            }),
            Ok(other) => {
                self.inner.lock().watches.remove(&watch);
                Err(ClientError::Unexpected {
                    op: "watch",
                    reply: format!("{other:?}"),
                })
            }
            Err(error) => {
                self.inner.lock().watches.remove(&watch);
                Err(error)
            }
        }
    }

    /// Ends a watch: forgets it here, and tells the server if there is a connection. The answer
    /// is not waited for.
    pub(crate) fn unwatch(&self, watch: u64) {
        let sub = {
            let mut state = self.inner.lock();
            let Some(entry) = state.watches.remove(&watch) else {
                return;
            };
            if let Some(sub) = entry.sub {
                state.subs.remove(&sub);
            }
            entry.sub
        };
        if let Some(sub) = sub {
            let waiter = Waiter {
                answer: None,
                resend: None,
                watch: None,
            };
            let _ = self.send_ref_with(OpRef::Owned(Op::Unwatch { sub }), waiter);
        }
    }
}

/// A request that was sent and not yet answered.
pub struct Pending {
    answer: Receiver<Answer>,
}

impl Pending {
    /// Waits for the answer.
    pub fn wait(self) -> Result<Reply, ClientError> {
        self.answer.recv().unwrap_or(Err(ClientError::Disconnected))
    }

    /// Waits up to `timeout`. Gives the request back when nothing arrived in time.
    pub fn wait_timeout(self, timeout: Duration) -> Result<Result<Reply, ClientError>, Pending> {
        match self.answer.recv_timeout(timeout) {
            Ok(answer) => Ok(answer),
            Err(RecvTimeoutError::Disconnected) => Ok(Err(ClientError::Disconnected)),
            Err(RecvTimeoutError::Timeout) => Err(self),
        }
    }
}

/// Makes `channel` the client's connection: subscribes its watches again and resends what may be
/// resent. Returns the half the reader thread reads and its codec schema.
fn adopt(inner: &Inner, channel: Channel, server: ServiceHello) -> (Box<dyn Read + Send>, Schema) {
    let codecs = server.codecs();
    let cap = server.packet_cap.min(DEFAULT_CAP);
    let mut w = inner.lock_writer();
    w.codecs = codecs.clone();
    w.cap = cap;
    let mut link = Link {
        writer: channel.writer,
        close: channel.close,
    };
    let mut outgoing = Vec::new();
    {
        let mut state = inner.lock();
        state.hello = Some(server);
        state.connects += 1;
        state.subs.clear();
        // Every watch the client still holds is subscribed again, under a new request id.
        let watches: Vec<u64> = state.watches.keys().copied().collect();
        for watch in watches {
            let Some(entry) = state.watches.get_mut(&watch) else {
                continue;
            };
            entry.sub = None;
            let id = inner.id();
            let resend = Resend {
                id,
                session: Arc::clone(&entry.session),
                op: ResendOp::Owned(Op::Watch {
                    target: entry.target,
                    kinds: entry.kinds,
                }),
            };
            state.pending.insert(
                id,
                Waiter {
                    answer: None,
                    resend: None,
                    watch: Some(watch),
                },
            );
            outgoing.push(resend);
        }
        // What was in flight and may be sent twice goes out again, under its old id.
        outgoing.extend(
            state
                .pending
                .values()
                .filter_map(|waiter| waiter.resend.clone()),
        );
    }
    let mut out = Writer::reusing_framed(std::mem::take(&mut w.buf));
    for request in outgoing {
        out.buf.clear();
        out.buf.extend_from_slice(&[0u8; 4]);
        let sent = request.encode_into(&mut out, &w.codecs).is_ok()
            && write_framed_packet(&mut link.writer, &mut out.buf, cap).is_ok();
        if !sent {
            // The reader finds the connection closed and starts over.
            (link.close)();
            break;
        }
    }
    if out.buf.capacity() <= KEPT_WRITE_BUF {
        w.buf = out.buf;
    }
    w.link = Some(link);
    inner.connected.store(true, Ordering::Release);
    (channel.reader, codecs)
}

/// The reader thread: delivers answers and events, and reconnects for as long as it is asked to.
fn read_loop(inner: &Arc<Inner>, mut reader: Box<dyn Read + Send>, mut codecs: Schema) {
    let mut buf = Vec::new();
    let mut backoff = Backoff::new();
    loop {
        // Set when the server refuses the connection itself: see `CONNECTION`.
        let mut refusal = None;
        while read_packet(&mut reader, DEFAULT_CAP, &mut buf).is_ok() {
            match ServerMsg::decode(&buf, &codecs) {
                Ok(ServerMsg::Response(Response {
                    id: CONNECTION,
                    result: Err(error),
                })) if error.code == ErrorCode::FrameTooLarge => {
                    refusal = Some(error);
                    break;
                }
                Ok(ServerMsg::Response(response)) => answer(inner, response),
                Ok(ServerMsg::Event(event)) => deliver(inner, event),
                // A second hello or a body that does not decode: the connection cannot be
                // trusted to stay in step, so it is dropped.
                Ok(ServerMsg::Hello(_)) | Err(_) => break,
            }
        }
        drop_link(inner, refusal);
        loop {
            if !inner.keeps_trying() {
                end(inner);
                return;
            }
            inner.options.clock.sleep(backoff.failed());
            if !inner.keeps_trying() {
                end(inner);
                return;
            }
            let Ok(mut channel) = inner.endpoint.open() else {
                continue;
            };
            // A server that is refused may be replaced by one that is not: keep trying.
            let Ok(server) = hello(&mut channel) else {
                (channel.close)();
                continue;
            };
            backoff.succeeded();
            (reader, codecs) = adopt(inner, channel, server);
            break;
        }
    }
}

/// The connection is gone: closes it and settles every request that cannot be sent again. A
/// refusal of the connection is the error for every request in flight: none is sent again, since
/// the server would refuse it again.
fn drop_link(inner: &Inner, refusal: Option<ServiceError>) {
    let keep = inner.keeps_trying() && refusal.is_none();
    inner.connected.store(false, Ordering::Release);
    let link = inner.lock_writer().link.take();
    if let Some(link) = link {
        (link.close)();
    }
    let mut settled = Vec::new();
    {
        let mut state = inner.lock();
        state.subs.clear();
        state.pending.retain(|_, waiter| {
            if keep && waiter.resend.is_some() {
                return true;
            }
            if let Some(answer) = waiter.answer.take() {
                let error = match (&refusal, &waiter.resend) {
                    (Some(refused), _) => ClientError::Service(refused.clone()),
                    (None, Some(_)) => ClientError::Disconnected,
                    (None, None) => ClientError::UnknownDelivery,
                };
                settled.push((answer, error));
            }
            false
        });
    }
    for (target, error) in settled {
        target.deliver(Err(error));
    }
}

/// The client stops for good: every watch stream ends and nothing stays pending.
fn end(inner: &Inner) {
    let mut settled = Vec::new();
    {
        let mut state = inner.lock();
        state.watches.clear();
        state.subs.clear();
        for (_, mut waiter) in state.pending.drain() {
            if let Some(answer) = waiter.answer.take() {
                settled.push(answer);
            }
        }
    }
    for target in settled {
        target.deliver(Err(ClientError::Disconnected));
    }
}

/// The id of an answer about the connection, not about a request: the server uses it when it
/// refuses a request it could not read, so the id is not known. Request ids start at 1.
const CONNECTION: u64 = 0;

fn answer(inner: &Inner, response: Response) {
    let target = {
        let mut state = inner.lock();
        let Some(mut waiter) = state.pending.remove(&response.id) else {
            return;
        };
        if let Some(watch) = waiter.watch {
            match &response.result {
                Ok(Reply::Watching { sub }) => {
                    // Recorded before the caller hears of it, and before the next packet is read, so
                    // no event of this subscription can arrive unknown.
                    if let Some(entry) = state.watches.get_mut(&watch) {
                        entry.sub = Some(*sub);
                        state.subs.insert(*sub, watch);
                    }
                }
                // The server no longer has what the watch followed. Its stream ends.
                _ => {
                    state.watches.remove(&watch);
                }
            }
        }
        waiter.answer.take()
    };
    if let Some(target) = target {
        target.deliver(response.result.map_err(ClientError::Service));
    }
}

fn deliver(inner: &Inner, event: Event) {
    let mut state = inner.lock();
    let Some(&watch) = state.subs.get(&event.sub) else {
        return;
    };
    let Some(entry) = state.watches.get(&watch) else {
        return;
    };
    // The last event of a subscription: the run a single-run watch follows ended, or the watch
    // itself did.
    let last = match (&event.body, entry.target) {
        (EventBody::Ended { .. }, WatchTarget::Run(_)) => true,
        (EventBody::Ended { run: 0, .. }, WatchTarget::All) => true,
        (EventBody::Ended { reason, .. }, WatchTarget::All) => {
            matches!(reason, EndReason::Unwatched | EndReason::Shutdown)
        }
        _ => false,
    };
    let gone = !entry.events.push(event.body);
    if last || gone {
        state.watches.remove(&watch);
        state.subs.remove(&event.sub);
    }
}
