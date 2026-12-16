//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]` compact
//! on-chip multi-MCU fleet peer health, role, transport, and RTT registry
//! ([`McuFleetPeerTable`]).
//!
//! Tracks up to `MAX_PEERS` concurrent fleet peers with wrap-safe `u32` staleness pruning
//! (`prune_stale`), deterministic coordinator lookup (`active_coordinator`), degraded peer
//! bitmask (`degraded_peer_mask`), fleet-wide `AVG / P50 / P90 / P99 / MAX` peer `rtt_us` and
//! signed `temp_c_x10` (strictly omitting `min` everywhere), and compact zero-`core::fmt` JSON
//! export with dotted IPv4 formatting and sanitized ASCII tags via [`write_fleet_peers_json`].

use super::mcu_link_health::LinkTransportKind;
use super::mcu_pipeline::write_window_stats_json;
use super::stage_window_profiler::{StageWindow, StageWindowStats};
use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum number of tracked peers (`8`).
pub const DEFAULT_MAX_FLEET_PEERS: usize = 8;
/// Default peer staleness timeout in milliseconds (`5_000 ms`).
pub const DEFAULT_STALE_TIMEOUT_MS: u32 = 5_000;

const TEMP_BIAS: i32 = 32_768;

/// Role advertised by a peer node in the multi-MCU fleet.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FleetPeerRole {
    Coordinator = 0,
    #[default]
    Follower = 1,
    Candidate = 2,
}

impl FleetPeerRole {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Coordinator => "coordinator",
            Self::Follower => "follower",
            Self::Candidate => "candidate",
        }
    }
}

/// Result returned by [`McuFleetPeerTable::upsert_peer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum PeerUpsertOutcome {
    Inserted { slot: u8 },
    Updated { slot: u8 },
    TableFull,
}

/// Incoming heartbeat/telemetry update for one fleet peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerUpdate {
    pub peer_id: u32,
    pub name_tag: [u8; 8],
    pub ipv4: [u8; 4],
    pub transport: LinkTransportKind,
    pub role: FleetPeerRole,
    pub alert_bitmask: u32,
    pub highest_severity: u8,
    pub temp_c_x10: i16,
    pub fps_x10: u16,
    pub rtt_us: u32,
}

impl PeerUpdate {
    /// Copies up to 8 bytes of `name` into a NUL-padded 8-byte ASCII tag (`const fn`).
    pub const fn name_tag_from_str(name: &str) -> [u8; 8] {
        let mut tag = [0u8; 8];
        let src = name.as_bytes();
        let mut i = 0;
        while i < src.len() && i < 8 {
            tag[i] = src[i];
            i += 1;
        }
        tag
    }
}

/// Stored state for one online peer inside [`McuFleetPeerTable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerEntry {
    pub peer_id: u32,
    pub name_tag: [u8; 8],
    pub ipv4: [u8; 4],
    pub transport: LinkTransportKind,
    pub role: FleetPeerRole,
    pub alert_bitmask: u32,
    pub highest_severity: u8,
    pub temp_c_x10: i16,
    pub fps_x10: u16,
    pub rtt_us: u32,
    pub last_seen_ms: u32,
    pub updates: u32,
}

impl PeerEntry {
    const EMPTY: Self = Self {
        peer_id: 0,
        name_tag: [0; 8],
        ipv4: [0; 4],
        transport: LinkTransportKind::Ethernet,
        role: FleetPeerRole::Follower,
        alert_bitmask: 0,
        highest_severity: 0,
        temp_c_x10: 0,
        fps_x10: 0,
        rtt_us: 0,
        last_seen_ms: 0,
        updates: 0,
    };

    /// Returns `true` if this peer reports any active alert bits or non-zero severity.
    #[inline]
    pub const fn is_degraded(&self) -> bool {
        self.alert_bitmask != 0 || self.highest_severity > 0
    }
}

/// Fleet-wide signed temperature summary across online peers (`AVG / P50 / P90 / P99 / MAX`,
/// strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetTempStats {
    pub samples: u32,
    pub avg_c_x10: i16,
    pub p50_c_x10: i16,
    pub p90_c_x10: i16,
    pub p99_c_x10: i16,
    pub max_c_x10: i16,
}

impl FleetTempStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        avg_c_x10: 0,
        p50_c_x10: 0,
        p90_c_x10: 0,
        p99_c_x10: 0,
        max_c_x10: 0,
    };

    #[inline]
    const fn decode(biased: u32) -> i16 {
        (biased as i32 - TEMP_BIAS) as i16
    }

    #[inline]
    const fn from_biased(s: StageWindowStats) -> Self {
        if s.samples == 0 {
            return Self::EMPTY;
        }
        Self {
            samples: s.samples,
            avg_c_x10: Self::decode(s.avg_us),
            p50_c_x10: Self::decode(s.p50_us),
            p90_c_x10: Self::decode(s.p90_us),
            p99_c_x10: Self::decode(s.p99_us),
            max_c_x10: Self::decode(s.max_us),
        }
    }
}

/// Aggregate fleet health snapshot returned by [`McuFleetPeerTable::snapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetPeersSnapshot {
    pub capacity: u16,
    pub online_peers: u16,
    pub degraded_peers: u16,
    pub degraded_mask: u32,
    pub stale_evicted: u32,
    pub dropped_full: u32,
    pub coordinator_id: Option<u32>,
    pub rtt_us: StageWindowStats,
    pub temp_c_x10: FleetTempStats,
}

/// Zero-alloc iterator over online [`PeerEntry`] references in slot order.
#[derive(Clone, Copy, Debug)]
pub struct FleetPeerIter<'a, const MAX_PEERS: usize> {
    table: &'a McuFleetPeerTable<MAX_PEERS>,
    idx: usize,
}

impl<'a, const MAX_PEERS: usize> Iterator for FleetPeerIter<'a, MAX_PEERS> {
    type Item = (usize, &'a PeerEntry);

    fn next(&mut self) -> Option<Self::Item> {
        while self.idx < MAX_PEERS {
            let slot = self.idx;
            self.idx += 1;
            if self.table.occupied[slot] {
                return Some((slot, &self.table.entries[slot]));
            }
        }
        None
    }
}

/// Wrap-safe monotonic elapsed ms (`u32` wrap safe up to `2^31 - 1` ms; slight negative skew -> 0).
#[inline]
const fn wrap_elapsed_ms(now_ms: u32, since_ms: u32) -> u32 {
    let delta = now_ms.wrapping_sub(since_ms);
    if (delta as i32) < 0 { 0 } else { delta }
}

/// Zero-alloc `#![no_std]` fixed-capacity multi-MCU fleet peer health, role, and RTT registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McuFleetPeerTable<const MAX_PEERS: usize = DEFAULT_MAX_FLEET_PEERS> {
    entries: [PeerEntry; MAX_PEERS],
    occupied: [bool; MAX_PEERS],
    online_count: usize,
    stale_evicted: u32,
    dropped_full: u32,
}

impl<const MAX_PEERS: usize> Default for McuFleetPeerTable<MAX_PEERS> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const MAX_PEERS: usize> McuFleetPeerTable<MAX_PEERS> {
    /// Creates an empty fleet peer table (`const fn`).
    pub const fn new() -> Self {
        Self {
            entries: [PeerEntry::EMPTY; MAX_PEERS],
            occupied: [false; MAX_PEERS],
            online_count: 0,
            stale_evicted: 0,
            dropped_full: 0,
        }
    }

    #[inline]
    pub const fn capacity(&self) -> usize {
        MAX_PEERS
    }

    #[inline]
    pub const fn online_count(&self) -> usize {
        self.online_count
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.online_count == 0
    }

    #[inline]
    pub const fn stale_evicted(&self) -> u32 {
        self.stale_evicted
    }

    #[inline]
    pub const fn dropped_full(&self) -> u32 {
        self.dropped_full
    }

    /// Clears all peers and eviction/drop counters.
    pub fn reset(&mut self) {
        *self = Self::new();
    }

    /// Inserts a new peer or updates an existing peer matching `update.peer_id` at `now_ms`.
    pub fn upsert_peer(&mut self, now_ms: u32, update: PeerUpdate) -> PeerUpsertOutcome {
        let mut first_free: Option<usize> = None;
        let mut i = 0;
        while i < MAX_PEERS {
            if self.occupied[i] {
                if self.entries[i].peer_id == update.peer_id {
                    let prev_updates = self.entries[i].updates;
                    self.entries[i] = PeerEntry {
                        peer_id: update.peer_id,
                        name_tag: update.name_tag,
                        ipv4: update.ipv4,
                        transport: update.transport,
                        role: update.role,
                        alert_bitmask: update.alert_bitmask,
                        highest_severity: update.highest_severity,
                        temp_c_x10: update.temp_c_x10,
                        fps_x10: update.fps_x10,
                        rtt_us: update.rtt_us,
                        last_seen_ms: now_ms,
                        updates: prev_updates.saturating_add(1),
                    };
                    return PeerUpsertOutcome::Updated { slot: i as u8 };
                }
            } else if first_free.is_none() {
                first_free = Some(i);
            }
            i += 1;
        }

        match first_free {
            Some(slot) => {
                self.occupied[slot] = true;
                self.entries[slot] = PeerEntry {
                    peer_id: update.peer_id,
                    name_tag: update.name_tag,
                    ipv4: update.ipv4,
                    transport: update.transport,
                    role: update.role,
                    alert_bitmask: update.alert_bitmask,
                    highest_severity: update.highest_severity,
                    temp_c_x10: update.temp_c_x10,
                    fps_x10: update.fps_x10,
                    rtt_us: update.rtt_us,
                    last_seen_ms: now_ms,
                    updates: 1,
                };
                self.online_count += 1;
                PeerUpsertOutcome::Inserted { slot: slot as u8 }
            }
            None => {
                self.dropped_full = self.dropped_full.saturating_add(1);
                PeerUpsertOutcome::TableFull
            }
        }
    }

    /// Removes the peer matching `peer_id`, returning `true` if found and removed.
    pub fn remove_peer(&mut self, peer_id: u32) -> bool {
        let mut i = 0;
        while i < MAX_PEERS {
            if self.occupied[i] && self.entries[i].peer_id == peer_id {
                self.occupied[i] = false;
                self.entries[i] = PeerEntry::EMPTY;
                self.online_count = self.online_count.saturating_sub(1);
                return true;
            }
            i += 1;
        }
        false
    }

    /// Looks up an online peer by `peer_id`.
    pub fn get_peer(&self, peer_id: u32) -> Option<&PeerEntry> {
        let mut i = 0;
        while i < MAX_PEERS {
            if self.occupied[i] && self.entries[i].peer_id == peer_id {
                return Some(&self.entries[i]);
            }
            i += 1;
        }
        None
    }

    /// Evicts every online peer whose wrap-safe silence exceeds `stale_timeout_ms` at `now_ms`.
    /// Returns the number of peers evicted in this pass.
    pub fn prune_stale(&mut self, now_ms: u32, stale_timeout_ms: u32) -> u8 {
        let mut evicted = 0u8;
        let mut i = 0;
        while i < MAX_PEERS {
            if self.occupied[i] {
                let age = wrap_elapsed_ms(now_ms, self.entries[i].last_seen_ms);
                if age > stale_timeout_ms {
                    self.occupied[i] = false;
                    self.entries[i] = PeerEntry::EMPTY;
                    self.online_count = self.online_count.saturating_sub(1);
                    self.stale_evicted = self.stale_evicted.saturating_add(1);
                    evicted = evicted.saturating_add(1);
                }
            }
            i += 1;
        }
        evicted
    }

    /// Returns the active [`FleetPeerRole::Coordinator`] (lowest `peer_id` breaks ties).
    pub fn active_coordinator(&self) -> Option<&PeerEntry> {
        let mut best: Option<&PeerEntry> = None;
        let mut i = 0;
        while i < MAX_PEERS {
            if self.occupied[i] && matches!(self.entries[i].role, FleetPeerRole::Coordinator) {
                let cand = &self.entries[i];
                let replace = match best {
                    None => true,
                    Some(cur) => cand.peer_id < cur.peer_id,
                };
                if replace {
                    best = Some(cand);
                }
            }
            i += 1;
        }
        best
    }

    /// Bitmask (`1u32 << slot`) of all online peers reporting active alerts or non-zero severity.
    pub fn degraded_peer_mask(&self) -> u32 {
        let mut mask = 0u32;
        let mut i = 0;
        while i < MAX_PEERS {
            if self.occupied[i] && self.entries[i].is_degraded() && i < 32 {
                mask |= 1u32 << i;
            }
            i += 1;
        }
        mask
    }

    /// Iterates online `(slot, &PeerEntry)` pairs with zero allocation.
    #[inline]
    pub fn iter_online(&self) -> FleetPeerIter<'_, MAX_PEERS> {
        FleetPeerIter {
            table: self,
            idx: 0,
        }
    }

    /// Computes a fleet-wide health snapshot with `AVG / P50 / P90 / P99 / MAX` peer `rtt_us` and
    /// signed `temp_c_x10` (strictly omitting `min`).
    pub fn snapshot(&self) -> FleetPeersSnapshot {
        let mut rtt_win = StageWindow::<MAX_PEERS>::new();
        let mut temp_win = StageWindow::<MAX_PEERS>::new();
        let mut degraded_peers = 0u16;
        let mut degraded_mask = 0u32;

        let mut i = 0;
        while i < MAX_PEERS {
            if self.occupied[i] {
                let p = &self.entries[i];
                rtt_win.record(p.rtt_us);
                temp_win.record((p.temp_c_x10 as i32 + TEMP_BIAS) as u32);
                if p.is_degraded() {
                    degraded_peers = degraded_peers.saturating_add(1);
                    if i < 32 {
                        degraded_mask |= 1u32 << i;
                    }
                }
            }
            i += 1;
        }

        FleetPeersSnapshot {
            capacity: MAX_PEERS.min(u16::MAX as usize) as u16,
            online_peers: self.online_count.min(u16::MAX as usize) as u16,
            degraded_peers,
            degraded_mask,
            stale_evicted: self.stale_evicted,
            dropped_full: self.dropped_full,
            coordinator_id: self.active_coordinator().map(|p| p.peer_id),
            rtt_us: rtt_win.summary(),
            temp_c_x10: FleetTempStats::from_biased(temp_win.summary()),
        }
    }
}

fn write_sanitized_tag(w: &mut ByteWriter<'_>, tag: &[u8; 8]) -> Result<(), WebFrameError> {
    let mut i = 0;
    while i < tag.len() && tag[i] != 0 {
        let b = tag[i];
        let safe = if (0x20..=0x7E).contains(&b) && b != b'"' && b != b'\\' {
            b
        } else {
            b'_'
        };
        w.byte(safe)?;
        i += 1;
    }
    Ok(())
}

fn write_ipv4(w: &mut ByteWriter<'_>, ip: [u8; 4]) -> Result<(), WebFrameError> {
    w.u32(ip[0] as u32)?;
    w.byte(b'.')?;
    w.u32(ip[1] as u32)?;
    w.byte(b'.')?;
    w.u32(ip[2] as u32)?;
    w.byte(b'.')?;
    w.u32(ip[3] as u32)
}

#[inline]
fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

#[inline]
fn kv_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

fn write_fleet_temp_json(w: &mut ByteWriter<'_>, s: &FleetTempStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", s.samples)?;
    kv_i32(w, b",\"avg\":", s.avg_c_x10 as i32)?;
    kv_i32(w, b",\"p50\":", s.p50_c_x10 as i32)?;
    kv_i32(w, b",\"p90\":", s.p90_c_x10 as i32)?;
    kv_i32(w, b",\"p99\":", s.p99_c_x10 as i32)?;
    kv_i32(w, b",\"max\":", s.max_c_x10 as i32)?;
    w.byte(b'}')
}

/// Serializes [`McuFleetPeerTable`] summary, fleet-wide `AVG / P50 / P90 / P99 / MAX` `rtt_us`
/// & signed `temp_c_x10`, and online peers with dotted IPv4 & sanitized ASCII tags (strictly
/// omitting any `min` keys) with zero `core::fmt`, zero floats, zero `div64`, and zero heap.
pub fn write_fleet_peers_json<const MAX_PEERS: usize>(
    table: &McuFleetPeerTable<MAX_PEERS>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let snap = table.snapshot();
    let mut w = ByteWriter::new(out);

    kv_u32(&mut w, b"{\"capacity\":", snap.capacity as u32)?;
    kv_u32(&mut w, b",\"online_peers\":", snap.online_peers as u32)?;
    kv_u32(&mut w, b",\"degraded_peers\":", snap.degraded_peers as u32)?;
    kv_u32(&mut w, b",\"degraded_mask\":", snap.degraded_mask)?;
    kv_u32(&mut w, b",\"stale_evicted\":", snap.stale_evicted)?;
    kv_u32(&mut w, b",\"dropped_full\":", snap.dropped_full)?;
    w.bytes(b",\"coordinator_id\":")?;
    match snap.coordinator_id {
        Some(id) => w.u32(id)?,
        None => w.bytes(b"null")?,
    }
    w.bytes(b",\"rtt_us\":")?;
    write_window_stats_json(&mut w, &snap.rtt_us)?;
    w.bytes(b",\"temp_c_x10\":")?;
    write_fleet_temp_json(&mut w, &snap.temp_c_x10)?;
    w.bytes(b",\"peers\":[")?;

    for (emitted, (slot, p)) in table.iter_online().enumerate() {
        if emitted > 0 {
            w.byte(b',')?;
        }
        kv_u32(&mut w, b"{\"slot\":", slot as u32)?;
        kv_u32(&mut w, b",\"peer_id\":", p.peer_id)?;
        w.bytes(b",\"name\":\"")?;
        write_sanitized_tag(&mut w, &p.name_tag)?;
        w.bytes(b"\",\"ipv4\":\"")?;
        write_ipv4(&mut w, p.ipv4)?;
        w.bytes(b"\",\"transport\":\"")?;
        w.bytes(p.transport.as_str().as_bytes())?;
        w.bytes(b"\",\"role\":\"")?;
        w.bytes(p.role.as_str().as_bytes())?;
        w.bytes(b"\",\"degraded\":")?;
        w.bool_lit(p.is_degraded())?;
        kv_u32(&mut w, b",\"alert_bitmask\":", p.alert_bitmask)?;
        kv_u32(&mut w, b",\"highest_severity\":", p.highest_severity as u32)?;
        kv_i32(&mut w, b",\"temp_c_x10\":", p.temp_c_x10 as i32)?;
        kv_u32(&mut w, b",\"fps_x10\":", p.fps_x10 as u32)?;
        kv_u32(&mut w, b",\"rtt_us\":", p.rtt_us)?;
        kv_u32(&mut w, b",\"last_seen_ms\":", p.last_seen_ms)?;
        kv_u32(&mut w, b",\"updates\":", p.updates)?;
        w.byte(b'}')?;
    }

    w.bytes(b"]}")?;
    Ok(w.len())
}
