//! Thread-safe in-process inter-pipeline channel bus with per-topic fine-grained locking,
//! per-topic condition variables, and lazy per-sequence JSON/sample caching.
//!
//! Graphs resolve their [`TopicSlot`] handles once at compile time and publish/subscribe directly
//! against their own slot with zero global lock contention, zero per-tick heap allocations, and
//! zero cross-topic wakeup storms. External bridges can push remote/local topic values in or read
//! local publications out without forcing JSON serialization on the publish hot path.

#![cfg(feature = "std")]

use std::collections::BTreeMap;
use std::string::String;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::vec::Vec;

use daedalus_runner::Forward;
use daedalus_types::TypeExpr;

/// Exponential moving average smoothing factor for publish rate estimation.
const RATE_EMA_ALPHA: f32 = 0.25;

/// Parameters for publishing a value onto a topic in [`ChannelBus`].
pub struct PublishTopic<'a> {
    pub source_graph: &'a str,
    pub channel: &'a str,
    pub topic: &'a str,
    pub peer: &'a str,
    pub type_name: &'a str,
    pub type_expr: &'a str,
    pub parsed_expr: Option<TypeExpr>,
    pub json_hint: Option<String>,
}

/// Lazily cached wire sample representation for an unchanged `seq`.
#[cfg(feature = "listen")]
#[derive(Clone)]
struct CachedChannelPayload {
    json: Option<String>,
    bytes: Vec<u8>,
}

/// Latest state stored inside one [`TopicSlot`].
struct TopicData {
    value: Forward,
    seq: u64,
    timestamp_ns: u64,
    updated_at: Instant,
    source_graph: String,
    channel: String,
    type_name: String,
    type_expr: String,
    parsed_expr: Option<TypeExpr>,
    #[cfg(feature = "listen")]
    wire_type: Option<daedalus_wire::WireType>,
    /// Lazily populated JSON representation for `seq`, invalidated on every publish.
    cached_json: Option<Arc<str>>,
    /// Lazily populated `(json, bytes)` payload for `read_channel` on unchanged `seq`.
    #[cfg(feature = "listen")]
    cached_payload: Option<CachedChannelPayload>,
    rate_hz: f32,
}

/// Zero-metadata fast reading for hot in-process `SubscribeStep` ticks (zero `String`, `Arc`,
/// or `TypeExpr` allocations).
pub struct FastReading {
    pub value: Forward,
    pub seq: u64,
    pub age_ms: f64,
}

/// A full reading pulled from [`ChannelBus::subscribe`] or [`ChannelBus::read_latest`].
pub struct ChannelReading {
    pub value: Forward,
    pub seq: u64,
    pub timestamp_ns: u64,
    pub age_ms: f64,
    pub topic: String,
    pub peer: String,
    pub type_name: String,
    pub type_expr: String,
    pub parsed_expr: Option<TypeExpr>,
    #[cfg(feature = "listen")]
    pub wire_type: Option<daedalus_wire::WireType>,
    pub json_hint: Option<String>,
}

/// Result of a cached `read_channel` lookup: either a direct hit (avoiding `Value` decoding and
/// `TypeExpr`/`WireType` cloning) or a miss carrying the full [`ChannelReading`] to render once.
#[cfg(feature = "listen")]
pub(crate) enum ChannelReadLookup {
    Cached(daedalus_wire::service::ChannelSample),
    Miss(ChannelReading),
}

/// Metadata snapshot of one published channel for `channels.list`.
#[derive(Clone, Debug, PartialEq)]
pub struct ChannelSnapshot {
    pub graph: String,
    pub channel: String,
    pub full_name: String,
    pub topic: String,
    pub peer: String,
    pub type_name: String,
    pub type_expr: String,
    pub seq: u64,
    pub age_ms: f64,
    pub rate_hz: f32,
}

/// Inner mutex-protected state of one [`TopicSlot`], holding both the latest published payload
/// and the exact active waiter count under the same lock so wakeup notifications need no `SeqCst`
/// fences and can never miss a blocked waiter.
#[derive(Default)]
struct TopicInner {
    data: Option<TopicData>,
    waiters: usize,
}

/// Per-topic state, lock, and condition variable.
///
/// Resolved once at compile time by publish/subscribe steps so steady-state ticks never touch the
/// global topic map, allocate keys, allocate `Arc`s, issue `SeqCst` barriers, or wake subscribers
/// of unrelated topics.
#[repr(align(64))]
pub struct TopicSlot {
    full_name: String,
    topic: String,
    peer: String,
    seq: AtomicU64,
    /// Advisory flag mirrored under `state` so `wake_all()` skips locking idle topics.
    has_waiters: AtomicBool,
    state: Mutex<TopicInner>,
    notify_cv: Condvar,
}

impl TopicSlot {
    fn new(full_name: String, topic: String, peer: String) -> TopicSlot {
        TopicSlot {
            full_name,
            topic,
            peer,
            seq: AtomicU64::new(0),
            has_waiters: AtomicBool::new(false),
            state: Mutex::new(TopicInner::default()),
            notify_cv: Condvar::new(),
        }
    }

    /// Publishes `value` directly into this topic slot without touching any global lock or
    /// allocating on steady-state ticks. Skips `Condvar::notify_all` when no subscriber is parked.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_fast(
        &self,
        source_graph: &str,
        channel: &str,
        type_name: &str,
        type_expr: &str,
        parsed_expr: Option<&TypeExpr>,
        json_hint: Option<String>,
        value: Forward,
    ) -> u64 {
        let now = Instant::now();
        let timestamp_ns = unix_ns_at(now);
        let (new_seq, notify, _dropped_value) = {
            let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let (seq, old_val) = if let Some(entry) = inner.data.as_mut() {
                let dt_ns = now.saturating_duration_since(entry.updated_at).as_nanos();
                if dt_ns >= 1_000 {
                    let inst_hz = (1e9 / dt_ns as f64) as f32;
                    entry.rate_hz = if entry.rate_hz <= 0.0 {
                        inst_hz
                    } else {
                        entry.rate_hz * (1.0 - RATE_EMA_ALPHA) + inst_hz * RATE_EMA_ALPHA
                    };
                }
                let prev = std::mem::replace(&mut entry.value, value);
                entry.seq = entry.seq.saturating_add(1);
                entry.timestamp_ns = timestamp_ns;
                entry.updated_at = now;
                if entry.source_graph != source_graph {
                    entry.source_graph.clear();
                    entry.source_graph.push_str(source_graph);
                }
                if entry.channel != channel {
                    entry.channel.clear();
                    entry.channel.push_str(channel);
                }
                let type_changed = !type_name.is_empty() && entry.type_name != type_name;
                if type_changed {
                    entry.type_name.clear();
                    entry.type_name.push_str(type_name);
                }
                if !type_expr.is_empty() && entry.type_expr != type_expr {
                    entry.type_expr.clear();
                    entry.type_expr.push_str(type_expr);
                }
                if let Some(expr) = parsed_expr
                    && (type_changed || entry.parsed_expr.is_none())
                {
                    entry.parsed_expr = Some(expr.clone());
                }
                #[cfg(feature = "listen")]
                {
                    entry.wire_type = None;
                    entry.cached_payload = None;
                }
                entry.cached_json = json_hint.map(Arc::from);
                (entry.seq, Some(prev))
            } else {
                let seq = 1;
                inner.data = Some(TopicData {
                    value,
                    seq,
                    timestamp_ns,
                    updated_at: now,
                    source_graph: String::from(source_graph),
                    channel: String::from(channel),
                    type_name: String::from(type_name),
                    type_expr: String::from(type_expr),
                    parsed_expr: parsed_expr.cloned(),
                    #[cfg(feature = "listen")]
                    wire_type: None,
                    cached_json: json_hint.map(Arc::from),
                    #[cfg(feature = "listen")]
                    cached_payload: None,
                    rate_hz: 0.0,
                });
                (seq, None)
            };
            (seq, inner.waiters > 0, old_val)
        };
        self.seq.store(new_seq, Ordering::Release);
        if notify {
            self.notify_cv.notify_all();
        }
        new_seq
    }

    /// Publishes an externally pushed value with its [`daedalus_wire::WireType`] so JSON
    /// rendering can be deferred lazily until a `read_channel` caller actually asks for it.
    #[cfg(feature = "listen")]
    pub fn publish_external_typed(
        &self,
        source_graph: &str,
        channel: &str,
        type_expr: &str,
        wire_type: &daedalus_wire::WireType,
        value: Forward,
    ) -> u64 {
        let now = Instant::now();
        let timestamp_ns = unix_ns_at(now);
        let (new_seq, notify, _dropped_value) = {
            let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let (seq, old_val) = if let Some(entry) = inner.data.as_mut() {
                let dt_ns = now.saturating_duration_since(entry.updated_at).as_nanos();
                if dt_ns >= 1_000 {
                    let inst_hz = (1e9 / dt_ns as f64) as f32;
                    entry.rate_hz = if entry.rate_hz <= 0.0 {
                        inst_hz
                    } else {
                        entry.rate_hz * (1.0 - RATE_EMA_ALPHA) + inst_hz * RATE_EMA_ALPHA
                    };
                }
                let prev = std::mem::replace(&mut entry.value, value);
                entry.seq = entry.seq.saturating_add(1);
                entry.timestamp_ns = timestamp_ns;
                entry.updated_at = now;
                if entry.source_graph != source_graph {
                    entry.source_graph.clear();
                    entry.source_graph.push_str(source_graph);
                }
                if entry.channel != channel {
                    entry.channel.clear();
                    entry.channel.push_str(channel);
                }
                let expr_changed = !type_expr.is_empty() && entry.type_expr != type_expr;
                if expr_changed {
                    entry.type_name.clear();
                    entry.type_name.push_str(type_expr);
                    entry.type_expr.clear();
                    entry.type_expr.push_str(type_expr);
                    entry.wire_type = Some(wire_type.clone());
                } else if entry.wire_type.is_none()
                    || (type_expr.is_empty() && entry.wire_type.as_ref() != Some(wire_type))
                {
                    entry.wire_type = Some(wire_type.clone());
                }
                entry.cached_json = None;
                entry.cached_payload = None;
                (entry.seq, Some(prev))
            } else {
                let seq = 1;
                inner.data = Some(TopicData {
                    value,
                    seq,
                    timestamp_ns,
                    updated_at: now,
                    source_graph: String::from(source_graph),
                    channel: String::from(channel),
                    type_name: String::from(type_expr),
                    type_expr: String::from(type_expr),
                    parsed_expr: None,
                    wire_type: Some(wire_type.clone()),
                    cached_json: None,
                    cached_payload: None,
                    rate_hz: 0.0,
                });
                (seq, None)
            };
            (seq, inner.waiters > 0, old_val)
        };
        self.seq.store(new_seq, Ordering::Release);
        if notify {
            self.notify_cv.notify_all();
        }
        new_seq
    }

    /// Reads `(value, seq, age_ms)` directly from this topic slot with zero heap allocations.
    pub fn read_fast(&self) -> Option<FastReading> {
        if self.seq.load(Ordering::Acquire) == 0 {
            return None;
        }
        let (value, seq, updated_at) = {
            let inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let entry = inner.data.as_ref()?;
            (entry.value.share(), entry.seq, entry.updated_at)
        };
        Some(FastReading {
            value,
            seq,
            age_ms: updated_at.elapsed().as_secs_f64() * 1000.0,
        })
    }

    /// Waits on this topic's own `Condvar` up to `timeout` for a fresh sample whose sequence
    /// number is strictly greater than `after_seq` and whose age does not exceed `max_age_ms`.
    pub fn wait_for_fresh(
        &self,
        after_seq: u64,
        max_age_ms: u32,
        timeout: Duration,
        mut is_cancelled: impl FnMut() -> bool,
    ) -> Option<FastReading> {
        let max_age = f64::from(max_age_ms);
        // Fast path: sample is already newer than `after_seq`.
        if self.seq.load(Ordering::Acquire) > after_seq
            && let Some(r) = self.read_fast()
            && r.seq > after_seq
            && r.age_ms <= max_age
        {
            return Some(r);
        }
        let deadline = Instant::now() + timeout;
        let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        inner.waiters += 1;
        self.has_waiters.store(true, Ordering::Release);
        let result = loop {
            if is_cancelled() {
                break None;
            }
            if let Some(entry) = inner.data.as_ref()
                && entry.seq > after_seq
            {
                let age_ms = entry.updated_at.elapsed().as_secs_f64() * 1000.0;
                if age_ms <= max_age {
                    break Some(FastReading {
                        value: entry.value.share(),
                        seq: entry.seq,
                        age_ms,
                    });
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break None;
            }
            let slice = remaining.min(Duration::from_millis(5));
            let (next, _) = self
                .notify_cv
                .wait_timeout(inner, slice)
                .unwrap_or_else(PoisonError::into_inner);
            inner = next;
        };
        inner.waiters = inner.waiters.saturating_sub(1);
        if inner.waiters == 0 {
            self.has_waiters.store(false, Ordering::Release);
        }
        result
    }

    /// Reads the full [`ChannelReading`] snapshot (including cached JSON when already serialized).
    pub fn read_full(&self) -> Option<ChannelReading> {
        if self.seq.load(Ordering::Acquire) == 0 {
            return None;
        }
        let inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = inner.data.as_ref()?;
        Some(ChannelReading {
            value: entry.value.share(),
            seq: entry.seq,
            timestamp_ns: entry.timestamp_ns,
            age_ms: entry.updated_at.elapsed().as_secs_f64() * 1000.0,
            topic: self.topic.clone(),
            peer: self.peer.clone(),
            type_name: entry.type_name.clone(),
            type_expr: entry.type_expr.clone(),
            parsed_expr: entry.parsed_expr.clone(),
            #[cfg(feature = "listen")]
            wire_type: entry.wire_type.clone(),
            json_hint: entry.cached_json.as_deref().map(String::from),
        })
    }

    /// Returns a cached [`daedalus_wire::service::ChannelSample`] directly when this `seq` has
    /// already been rendered, avoiding `Value` conversion and `TypeExpr`/`WireType` cloning.
    #[cfg(feature = "listen")]
    pub(crate) fn read_channel_cached(&self) -> Option<ChannelReadLookup> {
        if self.seq.load(Ordering::Acquire) == 0 {
            return None;
        }
        let inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = inner.data.as_ref()?;
        if let Some(payload) = &entry.cached_payload {
            return Some(ChannelReadLookup::Cached(
                daedalus_wire::service::ChannelSample {
                    topic: self.topic.clone(),
                    peer: self.peer.clone(),
                    seq: entry.seq,
                    timestamp_ns: entry.timestamp_ns,
                    type_expr: entry.type_expr.clone(),
                    json: payload.json.clone(),
                    bytes: payload.bytes.clone(),
                },
            ));
        }
        Some(ChannelReadLookup::Miss(ChannelReading {
            value: entry.value.share(),
            seq: entry.seq,
            timestamp_ns: entry.timestamp_ns,
            age_ms: entry.updated_at.elapsed().as_secs_f64() * 1000.0,
            topic: self.topic.clone(),
            peer: self.peer.clone(),
            type_name: entry.type_name.clone(),
            type_expr: entry.type_expr.clone(),
            parsed_expr: entry.parsed_expr.clone(),
            wire_type: entry.wire_type.clone(),
            json_hint: entry.cached_json.as_deref().map(String::from),
        }))
    }

    /// Caches a lazily rendered `(json, bytes)` payload for `seq` so repeated `read_channel` polls
    /// for an unchanged sequence number skip decoding, formatting, and byte extraction completely.
    #[cfg(feature = "listen")]
    pub(crate) fn store_cached_payload(&self, seq: u64, json: Option<String>, bytes: Vec<u8>) {
        if self.seq.load(Ordering::Acquire) != seq {
            return;
        }
        let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = inner.data.as_mut()
            && entry.seq == seq
            && entry.cached_payload.is_none()
        {
            if entry.cached_json.is_none()
                && let Some(ref text) = json
            {
                entry.cached_json = Some(Arc::from(text.as_str()));
            }
            entry.cached_payload = Some(CachedChannelPayload { json, bytes });
        }
    }

    /// Caches a lazily serialized JSON string for `seq` so repeated `read_channel` polls for an
    /// unchanged sequence number skip decoding and formatting completely.
    pub fn store_cached_json(&self, seq: u64, json: Arc<str>) {
        if self.seq.load(Ordering::Acquire) != seq {
            return;
        }
        let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = inner.data.as_mut()
            && entry.seq == seq
            && entry.cached_json.is_none()
        {
            entry.cached_json = Some(json);
        }
    }

    /// Wakes any subscriber currently parked on this topic's condition variable.
    pub fn wake(&self) {
        if self.has_waiters.load(Ordering::Acquire) {
            let _guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            self.notify_cv.notify_all();
        }
    }

    fn snapshot(&self) -> Option<ChannelSnapshot> {
        if self.seq.load(Ordering::Acquire) == 0 {
            return None;
        }
        let inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = inner.data.as_ref()?;
        Some(ChannelSnapshot {
            graph: entry.source_graph.clone(),
            channel: entry.channel.clone(),
            full_name: self.full_name.clone(),
            topic: self.topic.clone(),
            peer: self.peer.clone(),
            type_name: entry.type_name.clone(),
            type_expr: entry.type_expr.clone(),
            seq: entry.seq,
            age_ms: entry.updated_at.elapsed().as_secs_f64() * 1000.0,
            rate_hz: entry.rate_hz,
        })
    }

    fn belongs_to_graph(&self, source_graph: &str) -> bool {
        let inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        inner
            .data
            .as_ref()
            .is_some_and(|entry| entry.source_graph == source_graph)
    }
}

/// Shared, thread-safe inter-pipeline channel bus inside one host process.
#[derive(Default)]
pub struct ChannelBus {
    slots: RwLock<BTreeMap<String, Arc<TopicSlot>>>,
}

/// Derives wall-clock Unix nanoseconds from an already-sampled `Instant` using a one-time
/// `(Instant, unix_ns)` anchor, avoiding a second clock syscall (`SystemTime::now()`) per publish.
#[inline]
fn unix_ns_at(now: Instant) -> u64 {
    static ANCHOR: OnceLock<(Instant, u64)> = OnceLock::new();
    let &(base_instant, base_unix) = ANCHOR.get_or_init(|| {
        let anchor_now = Instant::now();
        let unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos().min(u128::from(u64::MAX)) as u64);
        (anchor_now, unix)
    });
    let delta = now
        .saturating_duration_since(base_instant)
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64;
    base_unix.saturating_add(delta)
}

fn full_channel_name(graph: &str, channel: &str) -> String {
    if graph.is_empty() {
        String::from(channel)
    } else {
        std::format!("{graph}.{channel}")
    }
}

/// Canonical bus key for `(topic, peer)`: `topic` when `peer` is empty, else `<peer>|<topic>`.
pub fn bus_key(topic: &str, peer: &str) -> String {
    if peer.is_empty() {
        String::from(topic)
    } else {
        std::format!("{peer}|{topic}")
    }
}

impl ChannelBus {
    /// Creates an empty channel bus.
    pub fn new() -> Arc<ChannelBus> {
        Arc::new(ChannelBus::default())
    }

    /// Looks up an existing [`TopicSlot`] without allocating when `peer` is empty.
    pub fn find_slot(&self, topic: &str, peer: &str) -> Option<Arc<TopicSlot>> {
        let map = self.slots.read().unwrap_or_else(PoisonError::into_inner);
        if peer.is_empty() {
            map.get(topic).cloned()
        } else {
            let key = bus_key(topic, peer);
            map.get(&key).cloned()
        }
    }

    /// Returns (creating if absent) the [`TopicSlot`] for `(topic, peer)`. Steps resolve this
    /// once at compile time so steady-state ticks never lock the global slot map.
    pub fn slot(&self, topic: &str, peer: &str) -> Arc<TopicSlot> {
        if let Some(existing) = self.find_slot(topic, peer) {
            return existing;
        }
        let key = bus_key(topic, peer);
        let mut map = self.slots.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(map.entry(key.clone()).or_insert_with(|| {
            Arc::new(TopicSlot::new(key, String::from(topic), String::from(peer)))
        }))
    }

    /// Publishes `value` onto `<source_graph>.<channel>`, updating its monotonic sequence number,
    /// timestamp, and estimated publish rate. Returns the new sequence number.
    pub fn publish(
        &self,
        source_graph: &str,
        channel: &str,
        type_name: &str,
        value: Forward,
    ) -> u64 {
        let topic = full_channel_name(source_graph, channel);
        self.publish_topic(
            PublishTopic {
                source_graph,
                channel,
                topic: &topic,
                peer: "",
                type_name,
                type_expr: type_name,
                parsed_expr: None,
                json_hint: None,
            },
            value,
        )
    }

    /// Publishes `value` onto `(params.topic, params.peer)` with full topic/type metadata.
    pub fn publish_topic(&self, params: PublishTopic<'_>, value: Forward) -> u64 {
        let slot = self.slot(params.topic, params.peer);
        slot.publish_fast(
            params.source_graph,
            params.channel,
            params.type_name,
            params.type_expr,
            params.parsed_expr.as_ref(),
            params.json_hint,
            value,
        )
    }

    /// Pushes an externally sourced value (e.g. from an external transport or remote peer) onto
    /// the bus under `(topic, peer)`.
    pub fn push_external(
        &self,
        topic: &str,
        peer: &str,
        type_expr: &str,
        json_hint: Option<String>,
        value: Forward,
    ) -> u64 {
        let source_graph = if peer.is_empty() { "external" } else { peer };
        self.publish_topic(
            PublishTopic {
                source_graph,
                channel: topic,
                topic,
                peer,
                type_name: type_expr,
                type_expr,
                parsed_expr: None,
                json_hint,
            },
            value,
        )
    }

    /// Pushes an externally sourced value with its wire type and defers JSON formatting lazily
    /// until a `read_channel` caller requests it.
    #[cfg(feature = "listen")]
    pub fn push_external_typed(
        &self,
        topic: &str,
        peer: &str,
        type_expr: &str,
        wire_type: &daedalus_wire::WireType,
        value: Forward,
    ) -> u64 {
        let source_graph = if peer.is_empty() { "external" } else { peer };
        let slot = self.slot(topic, peer);
        slot.publish_external_typed(source_graph, topic, type_expr, wire_type, value)
    }

    /// Wakes every subscriber currently blocked in `wait_for_fresh` across all topics (used on
    /// run stop/cancel/shutdown).
    pub fn wake_all(&self) {
        let slots: Vec<Arc<TopicSlot>> = {
            let map = self.slots.read().unwrap_or_else(PoisonError::into_inner);
            map.values().cloned().collect()
        };
        for slot in slots {
            slot.wake();
        }
    }

    /// Monotonic sum of sequence numbers published across all topics.
    pub fn publish_gen(&self) -> u64 {
        let map = self.slots.read().unwrap_or_else(PoisonError::into_inner);
        map.values().map(|s| s.seq.load(Ordering::Relaxed)).sum()
    }

    /// Waits up to `timeout` for a fresh reading on `(topic, peer)` whose sequence number is
    /// strictly greater than `after_seq` and whose age does not exceed `max_age_ms`.
    pub fn wait_for_fresh(
        &self,
        topic: &str,
        peer: &str,
        after_seq: u64,
        max_age_ms: u32,
        timeout: Duration,
        is_cancelled: impl FnMut() -> bool,
    ) -> Option<ChannelReading> {
        let slot = self.slot(topic, peer);
        let _fast = slot.wait_for_fresh(after_seq, max_age_ms, timeout, is_cancelled)?;
        slot.read_full()
    }

    /// Reads the latest published value for `<source_pipeline>.<channel>`, if any.
    pub fn subscribe(&self, source_pipeline: &str, channel: &str) -> Option<ChannelReading> {
        let topic = full_channel_name(source_pipeline, channel);
        self.read_latest(&topic, "")
    }

    /// Reads the latest published value for `(topic, peer)`, if any.
    pub fn subscribe_topic(&self, topic: &str, peer: &str) -> Option<ChannelReading> {
        self.read_latest(topic, peer)
    }

    /// Reads the latest published value for `(topic, peer)`.
    pub fn read_latest(&self, topic: &str, peer: &str) -> Option<ChannelReading> {
        self.find_slot(topic, peer)?.read_full()
    }

    /// Lists every currently published channel with live age and rate estimates.
    pub fn list(&self) -> Vec<ChannelSnapshot> {
        let slots: Vec<Arc<TopicSlot>> = {
            let map = self.slots.read().unwrap_or_else(PoisonError::into_inner);
            map.values().cloned().collect()
        };
        slots.iter().filter_map(|s| s.snapshot()).collect()
    }

    /// Removes all channels belonging to `source_graph`.
    pub fn remove_graph(&self, source_graph: &str) {
        let mut map = self.slots.write().unwrap_or_else(PoisonError::into_inner);
        map.retain(|_, slot| !slot.belongs_to_graph(source_graph));
    }
}
