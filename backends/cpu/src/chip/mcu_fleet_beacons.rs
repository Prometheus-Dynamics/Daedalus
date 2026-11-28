//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! fleet compact health beacon aggregator ([`McuFleetBeaconAggregator`]).
//!
//! Ingests raw 64-byte `"DHB1"` CRC-32C [`McuCompactHealthBeacon`] frames from up to `MAX_NODES`
//! peer nodes via [`McuFleetBeaconAggregator::ingest_raw`], tracks per-node latest beacon,
//! wrap-safe `last_seen_ms`, RFC-1982-style sequence-gap packet loss, out-of-order/reboot packets,
//! and stale eviction ([`McuFleetBeaconAggregator::prune_stale`]), computes fleet-wide health
//! counts (`online_nodes`, `degraded_nodes`, `critical_nodes`, `worst_node_hash`,
//! `worst_loop_max_us`, `worst_det_max_us`, `fleet_health_score_permille`) plus exact sorted
//! `AVG / P50 / P90 / P99 / MAX` distributions (strictly omitting `min`) for `loop_max_us` and
//! `temp_c_x10`, and exports compact zero-`core::fmt` JSON via [`write_fleet_beacons_json`].

use super::mcu_health_beacon::{BEACON_TEMP_NA, HealthBeaconError, McuCompactHealthBeacon};
use super::mcu_health_rollup::SubsystemVerdict;
use super::web_frame::{ByteWriter, WebFrameError};

/// Default maximum number of peer nodes tracked by [`McuFleetBeaconAggregator`] (`16`).
pub const DEFAULT_FLEET_BEACON_NODES: usize = 16;
/// Default stale timeout in milliseconds before a silent node is treated as stale (`5_000 ms`).
pub const DEFAULT_BEACON_STALE_TIMEOUT_MS: u32 = 5_000;

/// Error returned by [`McuFleetBeaconAggregator::ingest_raw`] or
/// [`McuFleetBeaconAggregator::ingest_beacon`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum BeaconDecodeError {
    /// Fail-closed 64-byte `"DHB1"` wire validation error.
    Wire(HealthBeaconError),
    /// All `MAX_NODES` slots are occupied by non-stale peers.
    TableFull,
}

impl From<HealthBeaconError> for BeaconDecodeError {
    #[inline]
    fn from(err: HealthBeaconError) -> Self {
        Self::Wire(err)
    }
}

/// Classification of how an ingested beacon updated the node table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum BeaconIngestKind {
    Inserted = 0,
    Updated = 1,
    ReplacedStale = 2,
}

/// Event returned when a valid 64-byte `"DHB1"` beacon is ingested.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BeaconIngestEvent {
    pub slot_idx: u8,
    pub node_id_hash: u32,
    pub kind: BeaconIngestKind,
    pub seq_gap_delta: u32,
    pub out_of_order: bool,
    pub overall: SubsystemVerdict,
}

/// Per-node state tracked inside [`McuFleetBeaconAggregator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetBeaconNodeEntry {
    pub occupied: bool,
    pub node_id_hash: u32,
    pub beacon: McuCompactHealthBeacon,
    pub first_seen_ms: u32,
    pub last_seen_ms: u32,
    pub beacons_received: u32,
    pub seq_gaps: u32,
    pub out_of_order: u32,
}

impl Default for FleetBeaconNodeEntry {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl FleetBeaconNodeEntry {
    pub const EMPTY: Self = Self {
        occupied: false,
        node_id_hash: 0,
        beacon: McuCompactHealthBeacon::EMPTY,
        first_seen_ms: 0,
        last_seen_ms: 0,
        beacons_received: 0,
        seq_gaps: 0,
        out_of_order: 0,
    };

    /// Wrap-safe age in milliseconds since the most recent beacon from this node.
    #[inline]
    pub const fn age_ms(&self, now_ms: u32) -> u32 {
        now_ms.wrapping_sub(self.last_seen_ms)
    }

    /// Returns `true` if `stale_timeout_ms > 0` and this node has been silent for at least
    /// `stale_timeout_ms` milliseconds.
    #[inline]
    pub const fn is_stale(&self, now_ms: u32, stale_timeout_ms: u32) -> bool {
        stale_timeout_ms > 0 && self.age_ms(now_ms) >= stale_timeout_ms
    }
}

/// Fleet-wide exact `AVG / P50 / P90 / P99 / MAX` unsigned distribution (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetU32DistStats {
    pub samples: u8,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
}

impl FleetU32DistStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        avg: 0,
        p50: 0,
        p90: 0,
        p99: 0,
        max: 0,
    };
}

/// Fleet-wide exact `AVG / P50 / P90 / P99 / MAX` signed temperature (`0.1 C`) distribution
/// (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetTempDistStats {
    pub samples: u8,
    pub avg: i16,
    pub p50: i16,
    pub p90: i16,
    pub p99: i16,
    pub max: i16,
}

impl FleetTempDistStats {
    pub const EMPTY: Self = Self {
        samples: 0,
        avg: BEACON_TEMP_NA,
        p50: BEACON_TEMP_NA,
        p90: BEACON_TEMP_NA,
        p99: BEACON_TEMP_NA,
        max: BEACON_TEMP_NA,
    };
}

/// Point-in-time fleet-wide summary returned by [`McuFleetBeaconAggregator::snapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetBeaconsSnapshot {
    pub online_nodes: u8,
    pub stale_nodes: u8,
    pub ok_nodes: u8,
    pub warn_nodes: u8,
    pub degraded_nodes: u8,
    pub critical_nodes: u8,
    pub worst_overall: SubsystemVerdict,
    pub worst_node_hash: u32,
    pub worst_loop_max_us: u32,
    pub worst_det_max_us: u32,
    pub fleet_health_score_permille: u16,
    pub total_beacons_ingested: u32,
    pub total_seq_gaps: u32,
    pub total_out_of_order: u32,
    pub decode_errors: u32,
    pub stale_evictions: u32,
    pub loop_max_us: FleetU32DistStats,
    pub temp_c_x10: FleetTempDistStats,
}

/// Zero-alloc `#![no_std]` coordinator-side aggregator for 64-byte `"DHB1"` fleet health beacons.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuFleetBeaconAggregator<const MAX_NODES: usize = DEFAULT_FLEET_BEACON_NODES> {
    nodes: [FleetBeaconNodeEntry; MAX_NODES],
    stale_timeout_ms: u32,
    total_beacons_ingested: u32,
    total_seq_gaps: u32,
    total_out_of_order: u32,
    decode_errors: u32,
    stale_evictions: u32,
    rejected_full: u32,
}

impl Default for McuFleetBeaconAggregator<DEFAULT_FLEET_BEACON_NODES> {
    fn default() -> Self {
        Self::new(DEFAULT_BEACON_STALE_TIMEOUT_MS)
    }
}

impl<const MAX_NODES: usize> McuFleetBeaconAggregator<MAX_NODES> {
    /// Creates an empty aggregator with `stale_timeout_ms` (`0` disables automatic staleness).
    pub const fn new(stale_timeout_ms: u32) -> Self {
        Self {
            nodes: [FleetBeaconNodeEntry::EMPTY; MAX_NODES],
            stale_timeout_ms,
            total_beacons_ingested: 0,
            total_seq_gaps: 0,
            total_out_of_order: 0,
            decode_errors: 0,
            stale_evictions: 0,
            rejected_full: 0,
        }
    }

    #[inline]
    pub const fn stale_timeout_ms(&self) -> u32 {
        self.stale_timeout_ms
    }

    #[inline]
    pub fn set_stale_timeout_ms(&mut self, stale_timeout_ms: u32) {
        self.stale_timeout_ms = stale_timeout_ms;
    }

    #[inline]
    pub const fn rejected_full(&self) -> u32 {
        self.rejected_full
    }

    /// Decodes a raw 64-byte `"DHB1"` CRC-32C beacon and ingests it at `now_ms`.
    pub fn ingest_raw(
        &mut self,
        bytes: &[u8],
        now_ms: u32,
    ) -> Result<BeaconIngestEvent, BeaconDecodeError> {
        let beacon = match McuCompactHealthBeacon::decode(bytes) {
            Ok(b) => b,
            Err(err) => {
                self.decode_errors = self.decode_errors.saturating_add(1);
                return Err(BeaconDecodeError::Wire(err));
            }
        };
        self.ingest_beacon(beacon, now_ms)
    }

    /// Ingests an already-decoded [`McuCompactHealthBeacon`] at `now_ms`.
    pub fn ingest_beacon(
        &mut self,
        beacon: McuCompactHealthBeacon,
        now_ms: u32,
    ) -> Result<BeaconIngestEvent, BeaconDecodeError> {
        let mut existing: Option<usize> = None;
        let mut free_slot: Option<usize> = None;
        let mut oldest_stale: Option<(usize, u32)> = None;

        for (i, entry) in self.nodes.iter().enumerate() {
            if !entry.occupied {
                if free_slot.is_none() {
                    free_slot = Some(i);
                }
                continue;
            }
            if entry.node_id_hash == beacon.node_id_hash {
                existing = Some(i);
                break;
            }
            if entry.is_stale(now_ms, self.stale_timeout_ms) {
                let age = entry.age_ms(now_ms);
                if oldest_stale.is_none_or(|(_, best_age)| age > best_age) {
                    oldest_stale = Some((i, age));
                }
            }
        }

        if let Some(idx) = existing {
            let entry = &mut self.nodes[idx];
            let prev_seq = entry.beacon.seq;
            let diff = beacon.seq.wrapping_sub(prev_seq);
            let mut seq_gap_delta = 0u32;
            let mut ooo = false;
            if diff == 1 {
                // Normal consecutive beacon.
            } else if diff > 1 && diff < 0x8000_0000 {
                seq_gap_delta = diff - 1;
                entry.seq_gaps = entry.seq_gaps.saturating_add(seq_gap_delta);
                self.total_seq_gaps = self.total_seq_gaps.saturating_add(seq_gap_delta);
            } else {
                ooo = true;
                entry.out_of_order = entry.out_of_order.saturating_add(1);
                self.total_out_of_order = self.total_out_of_order.saturating_add(1);
            }
            entry.beacon = beacon;
            entry.last_seen_ms = now_ms;
            entry.beacons_received = entry.beacons_received.saturating_add(1);
            self.total_beacons_ingested = self.total_beacons_ingested.saturating_add(1);
            return Ok(BeaconIngestEvent {
                slot_idx: idx as u8,
                node_id_hash: beacon.node_id_hash,
                kind: BeaconIngestKind::Updated,
                seq_gap_delta,
                out_of_order: ooo,
                overall: beacon.overall(),
            });
        }

        let (idx, kind) = if let Some(idx) = free_slot {
            (idx, BeaconIngestKind::Inserted)
        } else if let Some((idx, _)) = oldest_stale {
            self.stale_evictions = self.stale_evictions.saturating_add(1);
            (idx, BeaconIngestKind::ReplacedStale)
        } else {
            self.rejected_full = self.rejected_full.saturating_add(1);
            return Err(BeaconDecodeError::TableFull);
        };

        self.nodes[idx] = FleetBeaconNodeEntry {
            occupied: true,
            node_id_hash: beacon.node_id_hash,
            beacon,
            first_seen_ms: now_ms,
            last_seen_ms: now_ms,
            beacons_received: 1,
            seq_gaps: 0,
            out_of_order: 0,
        };
        self.total_beacons_ingested = self.total_beacons_ingested.saturating_add(1);
        Ok(BeaconIngestEvent {
            slot_idx: idx as u8,
            node_id_hash: beacon.node_id_hash,
            kind,
            seq_gap_delta: 0,
            out_of_order: false,
            overall: beacon.overall(),
        })
    }

    /// Evicts all occupied nodes silent for at least `stale_timeout_ms` (`0` evicts nothing) and
    /// returns the number of evicted slots.
    pub fn prune_stale(&mut self, now_ms: u32, stale_timeout_ms: u32) -> usize {
        if stale_timeout_ms == 0 {
            return 0;
        }
        let mut evicted = 0usize;
        for entry in &mut self.nodes {
            if entry.occupied && entry.is_stale(now_ms, stale_timeout_ms) {
                *entry = FleetBeaconNodeEntry::EMPTY;
                evicted += 1;
                self.stale_evictions = self.stale_evictions.saturating_add(1);
            }
        }
        evicted
    }

    /// Looks up a tracked node entry by its `node_id_hash`.
    pub fn get_node(&self, node_id_hash: u32) -> Option<&FleetBeaconNodeEntry> {
        self.nodes
            .iter()
            .find(|entry| entry.occupied && entry.node_id_hash == node_id_hash)
    }

    /// Returns a slice over the raw fixed slot array.
    #[inline]
    pub const fn slots(&self) -> &[FleetBeaconNodeEntry; MAX_NODES] {
        &self.nodes
    }

    /// Computes a deterministic fleet-wide [`FleetBeaconsSnapshot`] at `now_ms`.
    pub fn snapshot(&self, now_ms: u32) -> FleetBeaconsSnapshot {
        let mut online_nodes = 0u8;
        let mut stale_nodes = 0u8;
        let mut ok_nodes = 0u8;
        let mut warn_nodes = 0u8;
        let mut degraded_nodes = 0u8;
        let mut critical_nodes = 0u8;
        let mut worst_overall = SubsystemVerdict::Ok;
        let mut worst_node_hash = 0u32;
        let mut worst_node_score = u16::MAX;
        let mut worst_node_loop = 0u32;
        let mut worst_loop_max_us = 0u32;
        let mut worst_det_max_us = 0u32;
        let mut score_sum = 0u32;

        let mut loop_vals = [0u32; MAX_NODES];
        let mut loop_n = 0usize;
        let mut temp_vals = [0i16; MAX_NODES];
        let mut temp_n = 0usize;

        for entry in &self.nodes {
            if !entry.occupied {
                continue;
            }
            if entry.is_stale(now_ms, self.stale_timeout_ms) {
                stale_nodes = stale_nodes.saturating_add(1);
                continue;
            }
            online_nodes = online_nodes.saturating_add(1);
            let b = &entry.beacon;
            let ov = b.overall();
            match ov {
                SubsystemVerdict::Ok => ok_nodes = ok_nodes.saturating_add(1),
                SubsystemVerdict::Warn => warn_nodes = warn_nodes.saturating_add(1),
                SubsystemVerdict::Degraded => degraded_nodes = degraded_nodes.saturating_add(1),
                SubsystemVerdict::Critical => critical_nodes = critical_nodes.saturating_add(1),
            }
            score_sum = score_sum.saturating_add(u32::from(b.health_score_permille));
            if b.loop_max_us > worst_loop_max_us {
                worst_loop_max_us = b.loop_max_us;
            }
            if b.det_max_us > worst_det_max_us {
                worst_det_max_us = b.det_max_us;
            }
            let is_worse = if online_nodes == 1 {
                true
            } else if ov != worst_overall {
                ov > worst_overall
            } else if b.health_score_permille != worst_node_score {
                b.health_score_permille < worst_node_score
            } else if b.loop_max_us != worst_node_loop {
                b.loop_max_us > worst_node_loop
            } else {
                b.node_id_hash < worst_node_hash
            };
            if is_worse {
                worst_overall = ov;
                worst_node_hash = b.node_id_hash;
                worst_node_score = b.health_score_permille;
                worst_node_loop = b.loop_max_us;
            }

            loop_vals[loop_n] = b.loop_max_us;
            loop_n += 1;
            if b.temp_c_x10 != BEACON_TEMP_NA {
                temp_vals[temp_n] = b.temp_c_x10;
                temp_n += 1;
            }
        }

        let fleet_health_score_permille = if online_nodes == 0 {
            1_000
        } else {
            let n = u32::from(online_nodes);
            ((score_sum.saturating_add(n / 2)) / n) as u16
        };

        FleetBeaconsSnapshot {
            online_nodes,
            stale_nodes,
            ok_nodes,
            warn_nodes,
            degraded_nodes,
            critical_nodes,
            worst_overall,
            worst_node_hash,
            worst_loop_max_us,
            worst_det_max_us,
            fleet_health_score_permille,
            total_beacons_ingested: self.total_beacons_ingested,
            total_seq_gaps: self.total_seq_gaps,
            total_out_of_order: self.total_out_of_order,
            decode_errors: self.decode_errors,
            stale_evictions: self.stale_evictions,
            loop_max_us: compute_u32_dist(&mut loop_vals[..loop_n]),
            temp_c_x10: compute_temp_dist(&mut temp_vals[..temp_n]),
        }
    }

    /// Clears all tracked nodes and counters while preserving `stale_timeout_ms`.
    pub fn reset(&mut self) {
        *self = Self::new(self.stale_timeout_ms);
    }

    /// Serializes fleet summary and per-node table into compact zero-`core::fmt` JSON (zero `min`
    /// keys).
    #[inline]
    pub fn write_json(&self, now_ms: u32, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_fleet_beacons_json(self, now_ms, out)
    }
}

#[inline]
fn percentile_idx(n: usize, pct: usize) -> usize {
    let rank = (n * pct).div_ceil(100);
    let idx = rank.saturating_sub(1);
    if idx >= n { n - 1 } else { idx }
}

fn compute_u32_dist(vals: &mut [u32]) -> FleetU32DistStats {
    let n = vals.len();
    if n == 0 {
        return FleetU32DistStats::EMPTY;
    }
    // Insertion sort in place (small fixed N <= MAX_NODES).
    let mut i = 1;
    while i < n {
        let key = vals[i];
        let mut j = i;
        while j > 0 && vals[j - 1] > key {
            vals[j] = vals[j - 1];
            j -= 1;
        }
        vals[j] = key;
        i += 1;
    }
    // Overflow-proof pure 32-bit rounded average (zero u64 / zero div64).
    let n_u32 = n as u32;
    let mut q_sum = 0u32;
    let mut r_sum = 0u32;
    for &v in vals.iter() {
        q_sum = q_sum.saturating_add(v / n_u32);
        r_sum += v % n_u32;
        if r_sum >= n_u32 {
            q_sum = q_sum.saturating_add(1);
            r_sum -= n_u32;
        }
    }
    if r_sum.saturating_mul(2) >= n_u32 {
        q_sum = q_sum.saturating_add(1);
    }
    FleetU32DistStats {
        samples: if n > usize::from(u8::MAX) {
            u8::MAX
        } else {
            n as u8
        },
        avg: q_sum,
        p50: vals[percentile_idx(n, 50)],
        p90: vals[percentile_idx(n, 90)],
        p99: vals[percentile_idx(n, 99)],
        max: vals[n - 1],
    }
}

fn compute_temp_dist(vals: &mut [i16]) -> FleetTempDistStats {
    let n = vals.len();
    if n == 0 {
        return FleetTempDistStats::EMPTY;
    }
    let mut i = 1;
    while i < n {
        let key = vals[i];
        let mut j = i;
        while j > 0 && vals[j - 1] > key {
            vals[j] = vals[j - 1];
            j -= 1;
        }
        vals[j] = key;
        i += 1;
    }
    let mut sum = 0i32;
    for &v in vals.iter() {
        sum = sum.saturating_add(i32::from(v));
    }
    let n_u32 = n as u32;
    let mag = (sum.unsigned_abs().saturating_add(n_u32 / 2)) / n_u32;
    let avg_i32 = if sum < 0 { -(mag as i32) } else { mag as i32 };
    let avg = if avg_i32 > i32::from(i16::MAX) {
        i16::MAX
    } else if avg_i32 < i32::from(i16::MIN) {
        i16::MIN
    } else {
        avg_i32 as i16
    };
    FleetTempDistStats {
        samples: if n > usize::from(u8::MAX) {
            u8::MAX
        } else {
            n as u8
        },
        avg,
        p50: vals[percentile_idx(n, 50)],
        p90: vals[percentile_idx(n, 90)],
        p99: vals[percentile_idx(n, 99)],
        max: vals[n - 1],
    }
}

fn kv_u32(w: &mut ByteWriter<'_>, key: &[u8], val: u32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.u32(val)
}

fn kv_i32(w: &mut ByteWriter<'_>, key: &[u8], val: i32) -> Result<(), WebFrameError> {
    w.bytes(key)?;
    w.i32(val)
}

fn write_u32_dist(w: &mut ByteWriter<'_>, d: &FleetU32DistStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", u32::from(d.samples))?;
    kv_u32(w, b",\"avg\":", d.avg)?;
    kv_u32(w, b",\"p50\":", d.p50)?;
    kv_u32(w, b",\"p90\":", d.p90)?;
    kv_u32(w, b",\"p99\":", d.p99)?;
    kv_u32(w, b",\"max\":", d.max)?;
    w.byte(b'}')
}

fn write_temp_dist(w: &mut ByteWriter<'_>, d: &FleetTempDistStats) -> Result<(), WebFrameError> {
    kv_u32(w, b"{\"samples\":", u32::from(d.samples))?;
    kv_i32(w, b",\"avg\":", i32::from(d.avg))?;
    kv_i32(w, b",\"p50\":", i32::from(d.p50))?;
    kv_i32(w, b",\"p90\":", i32::from(d.p90))?;
    kv_i32(w, b",\"p99\":", i32::from(d.p99))?;
    kv_i32(w, b",\"max\":", i32::from(d.max))?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`McuFleetBeaconAggregator`] (strictly omitting any `min` keys).
pub fn write_fleet_beacons_json<const MAX_NODES: usize>(
    agg: &McuFleetBeaconAggregator<MAX_NODES>,
    now_ms: u32,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let snap = agg.snapshot(now_ms);
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;

    kv_u32(w, b"{\"online_nodes\":", u32::from(snap.online_nodes))?;
    kv_u32(w, b",\"stale_nodes\":", u32::from(snap.stale_nodes))?;
    kv_u32(w, b",\"ok_nodes\":", u32::from(snap.ok_nodes))?;
    kv_u32(w, b",\"warn_nodes\":", u32::from(snap.warn_nodes))?;
    kv_u32(w, b",\"degraded_nodes\":", u32::from(snap.degraded_nodes))?;
    kv_u32(w, b",\"critical_nodes\":", u32::from(snap.critical_nodes))?;
    w.bytes(b",\"worst_overall\":\"")?;
    w.bytes(snap.worst_overall.as_str().as_bytes())?;
    kv_u32(w, b"\",\"worst_node_hash\":", snap.worst_node_hash)?;
    kv_u32(w, b",\"worst_loop_max_us\":", snap.worst_loop_max_us)?;
    kv_u32(w, b",\"worst_det_max_us\":", snap.worst_det_max_us)?;
    kv_u32(
        w,
        b",\"fleet_health_score_permille\":",
        u32::from(snap.fleet_health_score_permille),
    )?;
    kv_u32(
        w,
        b",\"total_beacons_ingested\":",
        snap.total_beacons_ingested,
    )?;
    kv_u32(w, b",\"total_seq_gaps\":", snap.total_seq_gaps)?;
    kv_u32(w, b",\"total_out_of_order\":", snap.total_out_of_order)?;
    kv_u32(w, b",\"decode_errors\":", snap.decode_errors)?;
    kv_u32(w, b",\"stale_evictions\":", snap.stale_evictions)?;
    w.bytes(b",\"loop_max_us\":")?;
    write_u32_dist(w, &snap.loop_max_us)?;
    w.bytes(b",\"temp_c_x10\":")?;
    write_temp_dist(w, &snap.temp_c_x10)?;
    w.bytes(b",\"nodes\":[")?;

    let mut first = true;
    for entry in agg.slots() {
        if !entry.occupied {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        let b = &entry.beacon;
        kv_u32(w, b"{\"node_id_hash\":", entry.node_id_hash)?;
        w.bytes(b",\"stale\":")?;
        w.bool_lit(entry.is_stale(now_ms, agg.stale_timeout_ms()))?;
        kv_u32(w, b",\"age_ms\":", entry.age_ms(now_ms))?;
        kv_u32(w, b",\"seq\":", b.seq)?;
        kv_u32(w, b",\"beacons_received\":", entry.beacons_received)?;
        kv_u32(w, b",\"seq_gaps\":", entry.seq_gaps)?;
        kv_u32(w, b",\"out_of_order\":", entry.out_of_order)?;
        w.bytes(b",\"overall_verdict\":\"")?;
        w.bytes(b.overall().as_str().as_bytes())?;
        kv_u32(
            w,
            b"\",\"health_score_permille\":",
            u32::from(b.health_score_permille),
        )?;
        kv_u32(
            w,
            b",\"active_subsystem_mask\":",
            u32::from(b.active_subsystem_mask),
        )?;
        kv_u32(w, b",\"verdict_packed\":", b.verdict_packed)?;
        kv_u32(w, b",\"fps_x10\":", u32::from(b.fps_x10))?;
        kv_u32(w, b",\"det_p50_us\":", b.det_p50_us)?;
        kv_u32(w, b",\"det_max_us\":", b.det_max_us)?;
        kv_u32(w, b",\"loop_p50_us\":", b.loop_p50_us)?;
        kv_u32(w, b",\"loop_p99_us\":", b.loop_p99_us)?;
        kv_u32(w, b",\"loop_max_us\":", b.loop_max_us)?;
        kv_i32(w, b",\"temp_c_x10\":", i32::from(b.temp_c_x10))?;
        kv_u32(
            w,
            b",\"sram_util_permille\":",
            u32::from(b.sram_util_permille),
        )?;
        kv_u32(w, b",\"active_tags\":", u32::from(b.active_tags))?;
        w.byte(b'}')?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
