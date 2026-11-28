//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! 48-byte `"DEX1"` Castagnoli CRC-32C executive beacon codec + multi-node fleet aggregator
//! ([`McuFleetExecutiveRollup`]).
//!
//! Encodes/decodes a [`NodeExecutiveReceipt`] + `node_id: [u8; 8]` + `seq: u32` + `uptime_ms: u32`
//! into a deterministic 48-byte little-endian `"DEX1"` frame with Castagnoli CRC-32C (fail-closed
//! on bad magic/version/CRC/verdict/mask/score/counts); aggregates up to `NODES` fleet nodes with
//! stale expiry, out-of-order rejection, rolling `worst_latency_us` `AVG/P50/P90/P99/MAX` +
//! `lifetime_max` (strictly omitting `min`), non-latching [`FleetExecutiveVerdict`], and
//! `/v1/fleet/executive` JSON via [`write_fleet_executive_rollup_json`].

use super::log_linear_hist::LogLinearHist;
use super::mcu_node_executive_receipt::{ExecutiveDomain, ExecutiveVerdict, NodeExecutiveReceipt};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

pub const EXEC_BEACON_MAGIC: [u8; 4] = *b"DEX1";
pub const EXEC_BEACON_VERSION: u8 = 1;
pub const EXEC_BEACON_LEN: usize = 48;
pub const DEFAULT_FLEET_EXEC_NODES: usize = 8;
pub const DEFAULT_FLEET_EXEC_OCTAVES: usize = 16;
pub const DEFAULT_FLEET_EXEC_WINDOW: u32 = 120;
pub const DEFAULT_FLEET_EXEC_STALE_MS: u32 = 5_000;

/// Fail-closed decode/encode errors for the 48-byte `"DEX1"` executive beacon wire format.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum ExecBeaconError {
    BufferTooShort,
    BadMagic,
    UnsupportedVersion,
    BadCrc,
    InvalidVerdict,
    InvalidMask,
    InvalidScore,
    InvalidCounts,
}

/// Non-latching fleet-wide executive readiness verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum FleetExecutiveVerdict {
    #[default]
    Ready = 0,
    Degraded = 1,
    Blocked = 2,
}

impl FleetExecutiveVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Degraded => "degraded",
            Self::Blocked => "blocked",
        }
    }
}

/// Outcome of ingesting one executive beacon into [`McuFleetExecutiveRollup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum FleetIngestOutcome {
    Accepted {
        slot: u8,
        verdict: FleetExecutiveVerdict,
    },
    RejectedOutOfOrder {
        slot: u8,
    },
    RejectedTableFull,
}

/// Decoded 48-byte `"DEX1"` executive beacon payload.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExecutiveBeacon {
    pub node_id: [u8; 8],
    pub seq: u32,
    pub uptime_ms: u32,
    pub overall: ExecutiveVerdict,
    pub active_domain_mask: u8,
    pub domain_verdicts: [ExecutiveVerdict; 4],
    pub executive_score_permille: u16,
    pub ready_count: u8,
    pub degraded_count: u8,
    pub blocked_count: u8,
    pub worst_domain_idx: u8,
    pub worst_sub_tag: [u8; 8],
    pub worst_latency_us: u32,
    pub total_fault_events: u32,
}

impl ExecutiveBeacon {
    pub const EMPTY: Self = Self {
        node_id: [0u8; 8],
        seq: 0,
        uptime_ms: 0,
        overall: ExecutiveVerdict::Ready,
        active_domain_mask: 0,
        domain_verdicts: [ExecutiveVerdict::Ready; 4],
        executive_score_permille: 0,
        ready_count: 0,
        degraded_count: 0,
        blocked_count: 0,
        worst_domain_idx: u8::MAX,
        worst_sub_tag: [0u8; 8],
        worst_latency_us: 0,
        total_fault_events: 0,
    };

    pub const fn from_receipt(
        r: &NodeExecutiveReceipt,
        node_id: [u8; 8],
        seq: u32,
        uptime_ms: u32,
    ) -> Self {
        Self {
            node_id: sanitize_tag8(node_id),
            seq,
            uptime_ms,
            overall: r.overall,
            active_domain_mask: r.active_domain_mask & 0x0F,
            domain_verdicts: [
                r.domains[0].verdict,
                r.domains[1].verdict,
                r.domains[2].verdict,
                r.domains[3].verdict,
            ],
            executive_score_permille: r.executive_score_permille,
            ready_count: r.ready_count,
            degraded_count: r.degraded_count,
            blocked_count: r.blocked_count,
            worst_domain_idx: domain_idx_from_tag(&r.worst_domain_tag),
            worst_sub_tag: sanitize_tag8(r.worst_sub_tag),
            worst_latency_us: r.worst_latency_us,
            total_fault_events: r.total_fault_events,
        }
    }

    pub fn node_id_str(&self) -> &str {
        tag8_as_str(&self.node_id)
    }

    pub fn worst_sub_str(&self) -> &str {
        tag8_as_str(&self.worst_sub_tag)
    }

    pub const fn worst_domain_str(&self) -> &'static str {
        match self.worst_domain_idx {
            0 => ExecutiveDomain::VisionCompliance.as_str(),
            1 => ExecutiveDomain::MediaPipeline.as_str(),
            2 => ExecutiveDomain::RuntimeAudit.as_str(),
            3 => ExecutiveDomain::PlatformHealth.as_str(),
            _ => "none",
        }
    }

    pub fn encode(&self, out: &mut [u8]) -> Result<usize, ExecBeaconError> {
        encode_executive_beacon(self, out)
    }

    pub fn decode(wire: &[u8]) -> Result<Self, ExecBeaconError> {
        decode_executive_beacon(wire)
    }
}

/// Encodes `b` into `out[..48]` using element-wise writes (zero range-slice panics).
pub fn encode_executive_beacon(
    b: &ExecutiveBeacon,
    out: &mut [u8],
) -> Result<usize, ExecBeaconError> {
    if out.len() < EXEC_BEACON_LEN {
        return Err(ExecBeaconError::BufferTooShort);
    }
    let pv = (b.domain_verdicts[0] as u8)
        | ((b.domain_verdicts[1] as u8) << 2)
        | ((b.domain_verdicts[2] as u8) << 4)
        | ((b.domain_verdicts[3] as u8) << 6);
    let score = b.executive_score_permille.min(1_000).to_le_bytes();
    let wd = if b.worst_domain_idx < 4 {
        b.worst_domain_idx
    } else {
        0x0F
    };
    let mut f = [0u8; EXEC_BEACON_LEN];
    let mut i = 0;
    while i < 4 {
        f[i] = EXEC_BEACON_MAGIC[i];
        i += 1;
    }
    f[4] = EXEC_BEACON_VERSION;
    f[5] = b.overall as u8;
    f[6] = b.active_domain_mask & 0x0F;
    f[7] = pv;
    let (nid, sub) = (sanitize_tag8(b.node_id), sanitize_tag8(b.worst_sub_tag));
    i = 0;
    while i < 8 {
        f[8 + i] = nid[i];
        f[28 + i] = sub[i];
        i += 1;
    }
    put_u32_le(&mut f, 16, b.seq);
    put_u32_le(&mut f, 20, b.uptime_ms);
    f[24] = score[0];
    f[25] = score[1];
    f[26] = (b.ready_count & 0x0F) | ((b.degraded_count & 0x0F) << 4);
    f[27] = (b.blocked_count & 0x0F) | (wd << 4);
    put_u32_le(&mut f, 36, b.worst_latency_us);
    put_u32_le(&mut f, 40, b.total_fault_events);
    let crc = crc32c(&f[..44]);
    put_u32_le(&mut f, 44, crc);
    for (dst, &src) in out.iter_mut().zip(f.iter()) {
        *dst = src;
    }
    Ok(EXEC_BEACON_LEN)
}

/// Decodes and fail-closed validates a 48-byte `"DEX1"` executive beacon frame.
pub fn decode_executive_beacon(w: &[u8]) -> Result<ExecutiveBeacon, ExecBeaconError> {
    if w.len() < EXEC_BEACON_LEN {
        return Err(ExecBeaconError::BufferTooShort);
    }
    if (0..4).any(|i| w[i] != EXEC_BEACON_MAGIC[i]) {
        return Err(ExecBeaconError::BadMagic);
    }
    if w[4] != EXEC_BEACON_VERSION {
        return Err(ExecBeaconError::UnsupportedVersion);
    }
    if crc32c(&w[..44]) != get_u32_le(w, 44) {
        return Err(ExecBeaconError::BadCrc);
    }
    let overall = verdict_from_u8(w[5]).ok_or(ExecBeaconError::InvalidVerdict)?;
    if w[6] > 0x0F {
        return Err(ExecBeaconError::InvalidMask);
    }
    let mut domain_verdicts = [ExecutiveVerdict::Ready; 4];
    for (i, dv) in domain_verdicts.iter_mut().enumerate() {
        *dv = verdict_from_u8((w[7] >> (i * 2)) & 3).ok_or(ExecBeaconError::InvalidVerdict)?;
    }
    let score = u16::from_le_bytes([w[24], w[25]]);
    if score > 1_000 {
        return Err(ExecBeaconError::InvalidScore);
    }
    let (rc, dc, bc, wd) = (w[26] & 0x0F, (w[26] >> 4) & 0x0F, w[27] & 0x0F, w[27] >> 4);
    if rc.saturating_add(dc).saturating_add(bc) > 4 || (wd > 3 && wd != 0x0F) {
        return Err(ExecBeaconError::InvalidCounts);
    }
    let (mut nid, mut sub, mut i) = ([0u8; 8], [0u8; 8], 0);
    while i < 8 {
        nid[i] = w[8 + i];
        sub[i] = w[28 + i];
        i += 1;
    }
    Ok(ExecutiveBeacon {
        node_id: sanitize_tag8(nid),
        seq: get_u32_le(w, 16),
        uptime_ms: get_u32_le(w, 20),
        overall,
        active_domain_mask: w[6],
        domain_verdicts,
        executive_score_permille: score,
        ready_count: rc,
        degraded_count: dc,
        blocked_count: bc,
        worst_domain_idx: if wd == 0x0F { u8::MAX } else { wd },
        worst_sub_tag: sanitize_tag8(sub),
        worst_latency_us: get_u32_le(w, 36),
        total_fault_events: get_u32_le(w, 40),
    })
}

/// Configuration for [`McuFleetExecutiveRollup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetExecutiveConfig {
    pub stale_timeout_ms: u32,
    pub window_samples: u32,
    pub base_shift: u8,
}

impl Default for FleetExecutiveConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl FleetExecutiveConfig {
    pub const fn new() -> Self {
        Self {
            stale_timeout_ms: DEFAULT_FLEET_EXEC_STALE_MS,
            window_samples: DEFAULT_FLEET_EXEC_WINDOW,
            base_shift: 0,
        }
    }
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` latency summary (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetLatencyDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl FleetLatencyDistStats {
    fn from_hist<const OCTAVES: usize>(hist: &LogLinearHist<OCTAVES>, lifetime_max: u32) -> Self {
        Self {
            samples: hist.count(),
            avg: hist.avg_us(),
            p50: hist.p50_us(),
            p90: hist.p90_us(),
            p99: hist.p99_us(),
            max: hist.max_us(),
            lifetime_max,
        }
    }
}

/// Point-in-time snapshot of one tracked fleet node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FleetExecNodeSnapshot {
    pub occupied: bool,
    pub stale: bool,
    pub last_rx_ms: u32,
    pub rx_count: u32,
    pub beacon: ExecutiveBeacon,
}

impl FleetExecNodeSnapshot {
    const EMPTY: Self = Self {
        occupied: false,
        stale: false,
        last_rx_ms: 0,
        rx_count: 0,
        beacon: ExecutiveBeacon::EMPTY,
    };
}

/// Complete point-in-time snapshot of [`McuFleetExecutiveRollup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetExecutiveRollupSnapshot<const NODES: usize = DEFAULT_FLEET_EXEC_NODES> {
    pub verdict: FleetExecutiveVerdict,
    pub now_ms: u32,
    pub stale_timeout_ms: u32,
    pub active_nodes: u8,
    pub ready_nodes: u8,
    pub degraded_nodes: u8,
    pub blocked_nodes: u8,
    pub stale_nodes: u8,
    pub fleet_score_permille: u16,
    pub worst_node_id: [u8; 8],
    pub worst_latency_us: u32,
    pub total_fault_events: u32,
    pub ingested_beacons: u32,
    pub rejected_out_of_order: u32,
    pub rejected_bad_beacons: u32,
    pub rejected_table_full: u32,
    pub latency_us: FleetLatencyDistStats,
    pub nodes: [FleetExecNodeSnapshot; NODES],
}

impl<const NODES: usize> FleetExecutiveRollupSnapshot<NODES> {
    pub fn worst_node_str(&self) -> &str {
        tag8_as_str(&self.worst_node_id)
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_fleet_executive_rollup_json(self, out)
    }
}

/// Zero-alloc `#![no_std]` multi-node fleet executive rollup aggregator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuFleetExecutiveRollup<
    const NODES: usize = DEFAULT_FLEET_EXEC_NODES,
    const OCTAVES: usize = DEFAULT_FLEET_EXEC_OCTAVES,
> {
    cfg: FleetExecutiveConfig,
    last_clock_ms: u32,
    ingested_beacons: u32,
    rejected_out_of_order: u32,
    rejected_bad_beacons: u32,
    rejected_table_full: u32,
    active_samples: u32,
    windows_completed: u32,
    latency_lifetime_max_us: u32,
    active_lat: LogLinearHist<OCTAVES>,
    published_lat: LogLinearHist<OCTAVES>,
    slots: [FleetExecNodeSnapshot; NODES],
}

impl Default for McuFleetExecutiveRollup<DEFAULT_FLEET_EXEC_NODES, DEFAULT_FLEET_EXEC_OCTAVES> {
    fn default() -> Self {
        Self::new(FleetExecutiveConfig::default())
    }
}

impl<const NODES: usize, const OCTAVES: usize> McuFleetExecutiveRollup<NODES, OCTAVES> {
    pub const fn new(cfg: FleetExecutiveConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            last_clock_ms: 0,
            ingested_beacons: 0,
            rejected_out_of_order: 0,
            rejected_bad_beacons: 0,
            rejected_table_full: 0,
            active_samples: 0,
            windows_completed: 0,
            latency_lifetime_max_us: 0,
            active_lat: h,
            published_lat: h,
            slots: [FleetExecNodeSnapshot::EMPTY; NODES],
        }
    }

    pub const fn config(&self) -> &FleetExecutiveConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: FleetExecutiveConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn ingest_bytes(
        &mut self,
        wire: &[u8],
        now_ms: u32,
    ) -> Result<FleetIngestOutcome, ExecBeaconError> {
        match decode_executive_beacon(wire) {
            Ok(b) => Ok(self.ingest_beacon(b, now_ms)),
            Err(e) => {
                self.rejected_bad_beacons = self.rejected_bad_beacons.saturating_add(1);
                Err(e)
            }
        }
    }

    pub fn ingest_beacon(&mut self, beacon: ExecutiveBeacon, now_ms: u32) -> FleetIngestOutcome {
        self.last_clock_ms = now_ms;
        let nid = sanitize_tag8(beacon.node_id);
        let idx = if let Some(i) = self
            .slots
            .iter()
            .position(|s| s.occupied && s.beacon.node_id == nid)
        {
            if (beacon.seq.wrapping_sub(self.slots[i].beacon.seq) as i32) <= 0 {
                self.rejected_out_of_order = self.rejected_out_of_order.saturating_add(1);
                return FleetIngestOutcome::RejectedOutOfOrder { slot: i as u8 };
            }
            self.slots[i].rx_count = self.slots[i].rx_count.saturating_add(1);
            i
        } else {
            let empty_or_stale = self.slots.iter().position(|s| !s.occupied).or_else(|| {
                let mut best: Option<(usize, u32)> = None;
                for (i, s) in self.slots.iter().enumerate() {
                    let age = elapsed_ms_since(now_ms, s.last_rx_ms);
                    if age >= self.cfg.stale_timeout_ms && best.is_none_or(|(_, old)| age > old) {
                        best = Some((i, age));
                    }
                }
                best.map(|(i, _)| i)
            });
            let Some(i) = empty_or_stale else {
                self.rejected_table_full = self.rejected_table_full.saturating_add(1);
                return FleetIngestOutcome::RejectedTableFull;
            };
            self.slots[i].occupied = true;
            self.slots[i].rx_count = 1;
            i
        };
        self.slots[idx].last_rx_ms = now_ms;
        self.slots[idx].beacon = ExecutiveBeacon {
            node_id: nid,
            ..beacon
        };
        self.record_latency(beacon.worst_latency_us);
        self.ingested_beacons = self.ingested_beacons.saturating_add(1);
        FleetIngestOutcome::Accepted {
            slot: idx as u8,
            verdict: self.verdict_at(now_ms),
        }
    }

    pub fn poll(&mut self, now_ms: u32) -> FleetExecutiveVerdict {
        self.last_clock_ms = now_ms;
        self.verdict_at(now_ms)
    }

    pub fn verdict(&self) -> FleetExecutiveVerdict {
        self.verdict_at(self.last_clock_ms)
    }

    pub fn verdict_at(&self, now_ms: u32) -> FleetExecutiveVerdict {
        let (mut occ, mut deg, mut blk, mut stale) = (0u8, 0u8, 0u8, 0u8);
        for s in &self.slots {
            if !s.occupied {
                continue;
            }
            occ = occ.saturating_add(1);
            if elapsed_ms_since(now_ms, s.last_rx_ms) >= self.cfg.stale_timeout_ms {
                stale = stale.saturating_add(1);
            } else if s.beacon.overall == ExecutiveVerdict::Blocked {
                blk = blk.saturating_add(1);
            } else if s.beacon.overall == ExecutiveVerdict::Degraded {
                deg = deg.saturating_add(1);
            }
        }
        classify_fleet(occ, deg, blk, stale)
    }

    pub fn snapshot(&self) -> FleetExecutiveRollupSnapshot<NODES> {
        self.snapshot_at(self.last_clock_ms)
    }

    pub fn snapshot_at(&self, now_ms: u32) -> FleetExecutiveRollupSnapshot<NODES> {
        let mut nodes_out = self.slots;
        let (mut active, mut ready, mut deg, mut blk, mut stale) = (0u8, 0u8, 0u8, 0u8, 0u8);
        let (mut score_sum, mut worst_lat, mut total_faults) = (0u32, 0u32, 0u32);
        let (mut worst_node_id, mut worst_rank, mut worst_score) = ([0u8; 8], 0u8, u16::MAX);

        for s in &mut nodes_out {
            if !s.occupied {
                continue;
            }
            active = active.saturating_add(1);
            let is_stale = elapsed_ms_since(now_ms, s.last_rx_ms) >= self.cfg.stale_timeout_ms;
            s.stale = is_stale;
            let (rank, sc) = if is_stale {
                stale = stale.saturating_add(1);
                (3u8, 0u16)
            } else {
                score_sum = score_sum.saturating_add(u32::from(s.beacon.executive_score_permille));
                worst_lat = worst_lat.max(s.beacon.worst_latency_us);
                total_faults = total_faults.saturating_add(s.beacon.total_fault_events);
                match s.beacon.overall {
                    ExecutiveVerdict::Ready => ready = ready.saturating_add(1),
                    ExecutiveVerdict::Degraded => deg = deg.saturating_add(1),
                    ExecutiveVerdict::Blocked => blk = blk.saturating_add(1),
                }
                (s.beacon.overall as u8, s.beacon.executive_score_permille)
            };
            if rank > 0 && (rank > worst_rank || (rank == worst_rank && sc < worst_score)) {
                worst_rank = rank;
                worst_score = sc;
                worst_node_id = s.beacon.node_id;
            }
        }

        let fleet_score = score_sum
            .checked_div(u32::from(active))
            .map_or(1_000, |v| v.min(1_000) as u16);
        let hist = if self.windows_completed > 0 {
            &self.published_lat
        } else {
            &self.active_lat
        };
        FleetExecutiveRollupSnapshot {
            verdict: classify_fleet(active, deg, blk, stale),
            now_ms,
            stale_timeout_ms: self.cfg.stale_timeout_ms,
            active_nodes: active,
            ready_nodes: ready,
            degraded_nodes: deg,
            blocked_nodes: blk,
            stale_nodes: stale,
            fleet_score_permille: fleet_score,
            worst_node_id,
            worst_latency_us: worst_lat,
            total_fault_events: total_faults,
            ingested_beacons: self.ingested_beacons,
            rejected_out_of_order: self.rejected_out_of_order,
            rejected_bad_beacons: self.rejected_bad_beacons,
            rejected_table_full: self.rejected_table_full,
            latency_us: FleetLatencyDistStats::from_hist(hist, self.latency_lifetime_max_us),
            nodes: nodes_out,
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_fleet_executive_rollup_json(&self.snapshot(), out)
    }

    fn record_latency(&mut self, lat_us: u32) {
        self.active_lat.record(lat_us);
        if lat_us > self.latency_lifetime_max_us {
            self.latency_lifetime_max_us = lat_us;
        }
        self.active_samples = self.active_samples.saturating_add(1);
        if self.active_samples >= self.cfg.window_samples {
            self.active_samples = 0;
            self.published_lat = self.active_lat;
            self.active_lat.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }
    }
}

const fn sanitize_config(mut cfg: FleetExecutiveConfig) -> FleetExecutiveConfig {
    if cfg.stale_timeout_ms == 0 {
        cfg.stale_timeout_ms = 1;
    }
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    cfg
}

const fn elapsed_ms_since(now_ms: u32, then_ms: u32) -> u32 {
    let d = now_ms.wrapping_sub(then_ms);
    if d < 0x8000_0000 { d } else { 0 }
}

const fn verdict_from_u8(v: u8) -> Option<ExecutiveVerdict> {
    match v {
        0 => Some(ExecutiveVerdict::Ready),
        1 => Some(ExecutiveVerdict::Degraded),
        2 => Some(ExecutiveVerdict::Blocked),
        _ => None,
    }
}

const fn domain_idx_from_tag(tag: &[u8; 8]) -> u8 {
    match tag[0] {
        b'v' => 0,
        b'm' => 1,
        b'r' => 2,
        b'p' => 3,
        _ => u8::MAX,
    }
}

const fn sanitize_tag8(raw: [u8; 8]) -> [u8; 8] {
    let mut out = [0u8; 8];
    let (mut len, mut i) = (0usize, 0usize);
    while i < 8 && raw[i] != 0 {
        let b = raw[i];
        let m = if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-' {
            b
        } else if b.is_ascii_uppercase() {
            b + 32
        } else {
            0
        };
        if m != 0 {
            out[len] = m;
            len += 1;
        }
        i += 1;
    }
    out
}

fn tag8_as_str(tag: &[u8; 8]) -> &str {
    let mut len = 0usize;
    while len < 8 && tag[len] != 0 {
        len += 1;
    }
    if len == 0 {
        return "none";
    }
    core::str::from_utf8(&tag[..len]).unwrap_or("none")
}

fn put_u32_le(dst: &mut [u8; EXEC_BEACON_LEN], off: usize, v: u32) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
    dst[off + 2] = b[2];
    dst[off + 3] = b[3];
}

const fn get_u32_le(src: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]])
}

const fn classify_fleet(occ: u8, deg: u8, blk: u8, stale: u8) -> FleetExecutiveVerdict {
    if occ == 0 || (blk == 0 && deg == 0 && stale == 0) {
        FleetExecutiveVerdict::Ready
    } else if blk > 0 || stale >= occ {
        FleetExecutiveVerdict::Blocked
    } else {
        FleetExecutiveVerdict::Degraded
    }
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

fn write_node_entry(
    w: &mut ByteWriter<'_>,
    n: &FleetExecNodeSnapshot,
) -> Result<(), WebFrameError> {
    let b = &n.beacon;
    w.bytes(b"{\"node_id\":\"")?;
    w.bytes(b.node_id_str().as_bytes())?;
    w.bytes(b"\",\"overall\":\"")?;
    w.bytes(b.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"worst_domain\":\"")?;
    w.bytes(b.worst_domain_str().as_bytes())?;
    w.bytes(b"\",\"worst_sub\":\"")?;
    w.bytes(b.worst_sub_str().as_bytes())?;
    w.bytes(b"\",\"stale\":")?;
    w.bool_lit(n.stale)?;
    write_kv_u32s(
        w,
        &[
            (b",\"seq\":", b.seq),
            (b",\"uptime_ms\":", b.uptime_ms),
            (
                b",\"score_permille\":",
                u32::from(b.executive_score_permille),
            ),
            (b",\"active_domain_mask\":", u32::from(b.active_domain_mask)),
            (b",\"worst_latency_us\":", b.worst_latency_us),
            (b",\"total_fault_events\":", b.total_fault_events),
            (b",\"rx_count\":", n.rx_count),
        ],
    )?;
    w.byte(b'}')
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`FleetExecutiveRollupSnapshot`] suitable for `/v1/fleet/executive` (strictly omitting any
/// `min` keys).
pub fn write_fleet_executive_rollup_json<const NODES: usize>(
    snap: &FleetExecutiveRollupSnapshot<NODES>,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let d = &snap.latency_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"worst_node_id\":\"")?;
    w.bytes(snap.worst_node_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"now_ms\":", snap.now_ms),
            (b",\"stale_timeout_ms\":", snap.stale_timeout_ms),
            (b",\"active_nodes\":", u32::from(snap.active_nodes)),
            (b",\"ready_nodes\":", u32::from(snap.ready_nodes)),
            (b",\"degraded_nodes\":", u32::from(snap.degraded_nodes)),
            (b",\"blocked_nodes\":", u32::from(snap.blocked_nodes)),
            (b",\"stale_nodes\":", u32::from(snap.stale_nodes)),
            (
                b",\"fleet_score_permille\":",
                u32::from(snap.fleet_score_permille),
            ),
            (b",\"worst_latency_us\":", snap.worst_latency_us),
            (b",\"total_fault_events\":", snap.total_fault_events),
            (b",\"ingested_beacons\":", snap.ingested_beacons),
            (b",\"rejected_out_of_order\":", snap.rejected_out_of_order),
            (b",\"rejected_bad_beacons\":", snap.rejected_bad_beacons),
            (b",\"rejected_table_full\":", snap.rejected_table_full),
            (b",\"latency_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"},\"nodes\":[")?;
    let mut first = true;
    for n in &snap.nodes {
        if !n.occupied {
            continue;
        }
        if !first {
            w.byte(b',')?;
        }
        first = false;
        write_node_entry(w, n)?;
    }
    w.bytes(b"]}")?;
    Ok(writer.len())
}
