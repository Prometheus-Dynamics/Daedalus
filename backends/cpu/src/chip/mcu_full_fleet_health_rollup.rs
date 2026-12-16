//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! fixed-capacity fleet aggregator ([`McuFullFleetHealthRollup`]) over 48-byte `"DFN1"`
//! full-node receipts + lossless 48-byte `"DFF1"` Castagnoli CRC-32C fleet wire codec
//! ([`encode_dff1`], [`decode_dff1`]).
//!
//! Ingests [`FullNodeHealthReceipt`] directly or raw 48-byte `"DFN1"` frames via
//! [`McuFullFleetHealthRollup::ingest_dfn1`] from up to `N` MCU nodes with deterministic slot
//! update/eviction and stale pruning, producing [`FullFleetHealthSummary`] with
//! `/v1/fleet/full-health` JSON via [`write_full_fleet_health_json`] (strictly omitting any
//! `min` keys) and lossless 48-byte `"DFF1"` Castagnoli CRC-32C framing.

use super::mcu_full_node_health_receipt::{
    Dfn1Error, FULL_NODE_DOMAIN_COUNT, FULL_NODE_DOMAIN_MASK_ALL, FULL_NODE_TAG_LEN,
    FullNodeDomain, FullNodeDomainEntry, FullNodeHealthReceipt, FullNodeVerdict, decode_dfn1,
};
use super::nv_blob::crc32c;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_FULL_FLEET_NODES: usize = 8;
pub const DEFAULT_FULL_FLEET_STALE_MS: u32 = 5_000;
pub const FULL_FLEET_NODE_ID_LEN: usize = 8;

pub const DFF1_MAGIC: [u8; 4] = *b"DFF1";
pub const DFF1_VERSION: u8 = 1;
pub const DFF1_WIRE_LEN: usize = 48;

/// Fail-closed errors returned by [`encode_dff1`] and [`decode_dff1`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Dff1Error {
    BufferTooShort,
    BadMagic,
    UnsupportedVersion,
    BadCrc,
    InvalidVerdict,
    InvalidMask,
    InvalidScore,
    InvalidCounts,
}

/// Configuration for [`McuFullFleetHealthRollup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FullFleetConfig {
    pub stale_timeout_ms: u32,
}

impl Default for FullFleetConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl FullFleetConfig {
    pub const fn new() -> Self {
        Self {
            stale_timeout_ms: DEFAULT_FULL_FLEET_STALE_MS,
        }
    }
}

/// Outcome of ingesting one node receipt or `"DFN1"` packet into [`McuFullFleetHealthRollup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum FullFleetIngestOutcome {
    Updated { slot: u8, overall: FullNodeVerdict },
    Inserted { slot: u8, overall: FullNodeVerdict },
    EvictedStale { slot: u8, overall: FullNodeVerdict },
    EvictedOldest { slot: u8, overall: FullNodeVerdict },
    NoCapacity,
}

/// Deterministic fleet-wide summary produced by [`McuFullFleetHealthRollup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FullFleetHealthSummary {
    pub overall: FullNodeVerdict,
    pub now_ms: u32,
    pub total_nodes: u8,
    pub nominal_nodes: u8,
    pub degraded_nodes: u8,
    pub faulted_nodes: u8,
    pub stale_nodes: u8,
    pub fleet_full_score_permille: u16,
    pub worst_node_id: [u8; FULL_FLEET_NODE_ID_LEN],
    pub worst_domain_tag: [u8; FULL_NODE_TAG_LEN],
    pub total_fleet_faults: u32,
    pub union_active_domain_mask: u8,
}

impl FullFleetHealthSummary {
    pub fn worst_node_str(&self) -> &str {
        tag_as_str(&self.worst_node_id)
    }

    pub fn worst_domain_str(&self) -> &str {
        tag_as_str(&self.worst_domain_tag)
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_full_fleet_health_json(self, out)
    }

    pub fn encode_dff1(&self, out: &mut [u8]) -> Result<usize, Dff1Error> {
        encode_dff1(self, out)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FleetSlot {
    occupied: bool,
    node_id: [u8; FULL_FLEET_NODE_ID_LEN],
    last_rx_ms: u32,
    rx_count: u32,
    receipt: FullNodeHealthReceipt,
}

impl FleetSlot {
    const EMPTY: Self = Self {
        occupied: false,
        node_id: [0u8; FULL_FLEET_NODE_ID_LEN],
        last_rx_ms: 0,
        rx_count: 0,
        receipt: EMPTY_RECEIPT,
    };
}

const EMPTY_RECEIPT: FullNodeHealthReceipt = FullNodeHealthReceipt {
    overall: FullNodeVerdict::Nominal,
    active_domain_mask: 0,
    nominal_count: 0,
    degraded_count: 0,
    faulted_count: 0,
    full_score_permille: 1_000,
    worst_domain_tag: [0u8; FULL_NODE_TAG_LEN],
    total_faults: 0,
    domains: [
        empty_dom(FullNodeDomain::Vision),
        empty_dom(FullNodeDomain::Media),
        empty_dom(FullNodeDomain::Runtime),
        empty_dom(FullNodeDomain::Platform),
        empty_dom(FullNodeDomain::Ops),
        empty_dom(FullNodeDomain::Reliability),
        empty_dom(FullNodeDomain::Peripherals),
    ],
};

const fn empty_dom(domain: FullNodeDomain) -> FullNodeDomainEntry {
    FullNodeDomainEntry {
        present: false,
        domain,
        verdict: FullNodeVerdict::Nominal,
        score_permille: 0,
    }
}

/// Zero-alloc `#![no_std]` fixed-capacity fleet aggregator over 48-byte `"DFN1"` full-node
/// receipts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuFullFleetHealthRollup<const N: usize = DEFAULT_FULL_FLEET_NODES> {
    cfg: FullFleetConfig,
    last_clock_ms: u32,
    ingested_packets: u32,
    rejected_bad_packets: u32,
    evicted_nodes: u32,
    slots: [FleetSlot; N],
}

impl Default for McuFullFleetHealthRollup<DEFAULT_FULL_FLEET_NODES> {
    fn default() -> Self {
        Self::new(FullFleetConfig::default())
    }
}

impl<const N: usize> McuFullFleetHealthRollup<N> {
    pub const fn new(cfg: FullFleetConfig) -> Self {
        Self {
            cfg: sanitize_config(cfg),
            last_clock_ms: 0,
            ingested_packets: 0,
            rejected_bad_packets: 0,
            evicted_nodes: 0,
            slots: [FleetSlot::EMPTY; N],
        }
    }

    pub const fn config(&self) -> &FullFleetConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: FullFleetConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub const fn ingested_packets(&self) -> u32 {
        self.ingested_packets
    }

    pub const fn rejected_bad_packets(&self) -> u32 {
        self.rejected_bad_packets
    }

    pub const fn evicted_nodes(&self) -> u32 {
        self.evicted_nodes
    }

    /// Decodes a 48-byte `"DFN1"` wire frame (fail-closed) and ingests it for `node_id`.
    pub fn ingest_dfn1(
        &mut self,
        node_id: [u8; FULL_FLEET_NODE_ID_LEN],
        pkt: &[u8],
        now_ms: u32,
    ) -> Result<FullFleetIngestOutcome, Dfn1Error> {
        match decode_dfn1(pkt) {
            Ok(r) => Ok(self.ingest_receipt(node_id, r, now_ms)),
            Err(e) => {
                self.rejected_bad_packets = self.rejected_bad_packets.saturating_add(1);
                Err(e)
            }
        }
    }

    /// Ingests a decoded [`FullNodeHealthReceipt`] for `node_id`, deterministically updating an
    /// existing slot, filling a free slot, evicting the oldest stale slot, or evicting the oldest
    /// active slot when full.
    pub fn ingest_receipt(
        &mut self,
        node_id: [u8; FULL_FLEET_NODE_ID_LEN],
        receipt: FullNodeHealthReceipt,
        now_ms: u32,
    ) -> FullFleetIngestOutcome {
        self.last_clock_ms = now_ms;
        if N == 0 {
            return FullFleetIngestOutcome::NoCapacity;
        }
        let nid = sanitize_tag8(node_id);

        if let Some(i) = self
            .slots
            .iter()
            .position(|s| s.occupied && s.node_id == nid)
        {
            self.slots[i].last_rx_ms = now_ms;
            self.slots[i].rx_count = self.slots[i].rx_count.saturating_add(1);
            self.slots[i].receipt = receipt;
            self.ingested_packets = self.ingested_packets.saturating_add(1);
            return FullFleetIngestOutcome::Updated {
                slot: i as u8,
                overall: self.verdict_at(now_ms),
            };
        }

        if let Some(i) = self.slots.iter().position(|s| !s.occupied) {
            self.slots[i] = FleetSlot {
                occupied: true,
                node_id: nid,
                last_rx_ms: now_ms,
                rx_count: 1,
                receipt,
            };
            self.ingested_packets = self.ingested_packets.saturating_add(1);
            return FullFleetIngestOutcome::Inserted {
                slot: i as u8,
                overall: self.verdict_at(now_ms),
            };
        }

        // Table full: prefer evicting the oldest stale slot, otherwise the oldest active slot.
        let mut stale_best: Option<(usize, u32)> = None;
        let mut oldest_best: (usize, u32) = (0, 0);
        for (i, s) in self.slots.iter().enumerate() {
            let age = elapsed_ms_since(now_ms, s.last_rx_ms);
            if age >= self.cfg.stale_timeout_ms && stale_best.is_none_or(|(_, old)| age > old) {
                stale_best = Some((i, age));
            }
            if i == 0 || age > oldest_best.1 {
                oldest_best = (i, age);
            }
        }
        let (idx, was_stale) = match stale_best {
            Some((i, _)) => (i, true),
            None => (oldest_best.0, false),
        };
        self.slots[idx] = FleetSlot {
            occupied: true,
            node_id: nid,
            last_rx_ms: now_ms,
            rx_count: 1,
            receipt,
        };
        self.evicted_nodes = self.evicted_nodes.saturating_add(1);
        self.ingested_packets = self.ingested_packets.saturating_add(1);
        let overall = self.verdict_at(now_ms);
        if was_stale {
            FullFleetIngestOutcome::EvictedStale {
                slot: idx as u8,
                overall,
            }
        } else {
            FullFleetIngestOutcome::EvictedOldest {
                slot: idx as u8,
                overall,
            }
        }
    }

    /// Prunes all slots whose age at `now_ms` is `>= stale_timeout_ms`, returning the pruned count.
    pub fn prune_stale(&mut self, now_ms: u32) -> u8 {
        self.last_clock_ms = now_ms;
        let mut pruned = 0u8;
        for s in &mut self.slots {
            if s.occupied && elapsed_ms_since(now_ms, s.last_rx_ms) >= self.cfg.stale_timeout_ms {
                *s = FleetSlot::EMPTY;
                pruned = pruned.saturating_add(1);
            }
        }
        pruned
    }

    pub fn poll(&mut self, now_ms: u32) -> FullNodeVerdict {
        self.last_clock_ms = now_ms;
        self.verdict_at(now_ms)
    }

    pub fn verdict(&self) -> FullNodeVerdict {
        self.verdict_at(self.last_clock_ms)
    }

    pub fn verdict_at(&self, now_ms: u32) -> FullNodeVerdict {
        let (mut total, mut deg, mut flt, mut stale) = (0u8, 0u8, 0u8, 0u8);
        for s in &self.slots {
            if !s.occupied {
                continue;
            }
            total = total.saturating_add(1);
            if elapsed_ms_since(now_ms, s.last_rx_ms) >= self.cfg.stale_timeout_ms {
                stale = stale.saturating_add(1);
            } else if s.receipt.overall == FullNodeVerdict::Faulted {
                flt = flt.saturating_add(1);
            } else if s.receipt.overall == FullNodeVerdict::Degraded {
                deg = deg.saturating_add(1);
            }
        }
        classify_fleet(total, deg, flt, stale)
    }

    pub fn summary(&self) -> FullFleetHealthSummary {
        self.summary_at(self.last_clock_ms)
    }

    pub fn summary_at(&self, now_ms: u32) -> FullFleetHealthSummary {
        let (mut total, mut nom, mut deg, mut flt, mut stale) = (0u8, 0u8, 0u8, 0u8, 0u8);
        let (mut score_sum, mut total_faults) = (0u32, 0u32);
        let mut union_mask = 0u8;
        let mut worst_node = [0u8; FULL_FLEET_NODE_ID_LEN];
        let mut worst_domain = [0u8; FULL_NODE_TAG_LEN];
        let (mut worst_rank, mut worst_score) = (0u8, u16::MAX);

        for s in &self.slots {
            if !s.occupied {
                continue;
            }
            total = total.saturating_add(1);
            union_mask |= s.receipt.active_domain_mask & FULL_NODE_DOMAIN_MASK_ALL;
            let is_stale = elapsed_ms_since(now_ms, s.last_rx_ms) >= self.cfg.stale_timeout_ms;
            let (rank, sc) = if is_stale {
                stale = stale.saturating_add(1);
                (3u8, 0u16)
            } else {
                score_sum = score_sum.saturating_add(u32::from(s.receipt.full_score_permille));
                total_faults = total_faults.saturating_add(s.receipt.total_faults);
                match s.receipt.overall {
                    FullNodeVerdict::Nominal => nom = nom.saturating_add(1),
                    FullNodeVerdict::Degraded => deg = deg.saturating_add(1),
                    FullNodeVerdict::Faulted => flt = flt.saturating_add(1),
                }
                (s.receipt.overall as u8, s.receipt.full_score_permille)
            };
            if rank > 0 && (rank > worst_rank || (rank == worst_rank && sc < worst_score)) {
                worst_rank = rank;
                worst_score = sc;
                worst_node = s.node_id;
                worst_domain = s.receipt.worst_domain_tag;
            }
        }

        let fleet_score = score_sum
            .checked_div(u32::from(total))
            .map_or(1_000, |v| v.min(1_000) as u16);

        FullFleetHealthSummary {
            overall: classify_fleet(total, deg, flt, stale),
            now_ms,
            total_nodes: total,
            nominal_nodes: nom,
            degraded_nodes: deg,
            faulted_nodes: flt,
            stale_nodes: stale,
            fleet_full_score_permille: fleet_score,
            worst_node_id: worst_node,
            worst_domain_tag: worst_domain,
            total_fleet_faults: total_faults,
            union_active_domain_mask: union_mask,
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_full_fleet_health_json(&self.summary(), out)
    }
}

/// Encodes `s` into a deterministic 48-byte little-endian `"DFF1"` Castagnoli CRC-32C frame
/// using element-wise writes (zero range-slice panics).
pub fn encode_dff1(s: &FullFleetHealthSummary, out: &mut [u8]) -> Result<usize, Dff1Error> {
    if out.len() < DFF1_WIRE_LEN {
        return Err(Dff1Error::BufferTooShort);
    }
    let mut f = [0u8; DFF1_WIRE_LEN];
    let mut i = 0;
    while i < 4 {
        f[i] = DFF1_MAGIC[i];
        i += 1;
    }
    f[4] = DFF1_VERSION;
    f[5] = s.overall as u8;
    f[6] = s.union_active_domain_mask & FULL_NODE_DOMAIN_MASK_ALL;
    f[7] = s.total_nodes;
    f[8] = s.nominal_nodes;
    f[9] = s.degraded_nodes;
    f[10] = s.faulted_nodes;
    f[11] = s.stale_nodes;
    put_u16_le(&mut f, 12, s.fleet_full_score_permille.min(1_000));
    f[14] = 0;
    f[15] = 0;
    put_u32_le(&mut f, 16, s.total_fleet_faults);
    put_u32_le(&mut f, 20, s.now_ms);

    let nid = sanitize_tag8(s.worst_node_id);
    i = 0;
    while i < FULL_FLEET_NODE_ID_LEN {
        f[24 + i] = nid[i];
        i += 1;
    }
    let dom = sanitize_tag12(s.worst_domain_tag);
    i = 0;
    while i < FULL_NODE_TAG_LEN {
        f[32 + i] = dom[i];
        i += 1;
    }
    let crc = crc32c(&f[..44]);
    put_u32_le(&mut f, 44, crc);
    for (dst, &src) in out.iter_mut().zip(f.iter()) {
        *dst = src;
    }
    Ok(DFF1_WIRE_LEN)
}

/// Decodes and fail-closed validates a 48-byte `"DFF1"` Castagnoli CRC-32C frame into an exact
/// [`FullFleetHealthSummary`].
pub fn decode_dff1(w: &[u8]) -> Result<FullFleetHealthSummary, Dff1Error> {
    if w.len() < DFF1_WIRE_LEN {
        return Err(Dff1Error::BufferTooShort);
    }
    if (0..4).any(|i| w[i] != DFF1_MAGIC[i]) {
        return Err(Dff1Error::BadMagic);
    }
    if w[4] != DFF1_VERSION {
        return Err(Dff1Error::UnsupportedVersion);
    }
    if crc32c(&w[..44]) != get_u32_le(w, 44) {
        return Err(Dff1Error::BadCrc);
    }
    let overall = match w[5] {
        0 => FullNodeVerdict::Nominal,
        1 => FullNodeVerdict::Degraded,
        2 => FullNodeVerdict::Faulted,
        _ => return Err(Dff1Error::InvalidVerdict),
    };
    let mask = w[6];
    if mask > FULL_NODE_DOMAIN_MASK_ALL || w[14] != 0 || w[15] != 0 {
        return Err(Dff1Error::InvalidMask);
    }
    let (total, nom, deg, flt, stale) = (w[7], w[8], w[9], w[10], w[11]);
    let sum = u16::from(nom) + u16::from(deg) + u16::from(flt) + u16::from(stale);
    if sum != u16::from(total) {
        return Err(Dff1Error::InvalidCounts);
    }
    let score = get_u16_le(w, 12);
    if score > 1_000 {
        return Err(Dff1Error::InvalidScore);
    }

    let mut raw_nid = [0u8; FULL_FLEET_NODE_ID_LEN];
    let mut i = 0;
    while i < FULL_FLEET_NODE_ID_LEN {
        raw_nid[i] = w[24 + i];
        i += 1;
    }
    let mut raw_dom = [0u8; FULL_NODE_TAG_LEN];
    i = 0;
    while i < FULL_NODE_TAG_LEN {
        raw_dom[i] = w[32 + i];
        i += 1;
    }

    Ok(FullFleetHealthSummary {
        overall,
        now_ms: get_u32_le(w, 20),
        total_nodes: total,
        nominal_nodes: nom,
        degraded_nodes: deg,
        faulted_nodes: flt,
        stale_nodes: stale,
        fleet_full_score_permille: score,
        worst_node_id: sanitize_tag8(raw_nid),
        worst_domain_tag: sanitize_tag12(raw_dom),
        total_fleet_faults: get_u32_le(w, 16),
        union_active_domain_mask: mask,
    })
}

const fn sanitize_config(mut cfg: FullFleetConfig) -> FullFleetConfig {
    if cfg.stale_timeout_ms == 0 {
        cfg.stale_timeout_ms = 1;
    }
    cfg
}

const fn elapsed_ms_since(now_ms: u32, then_ms: u32) -> u32 {
    let d = now_ms.wrapping_sub(then_ms);
    if d < 0x8000_0000 { d } else { 0 }
}

const fn classify_fleet(total: u8, deg: u8, flt: u8, stale: u8) -> FullNodeVerdict {
    if total == 0 || (flt == 0 && deg == 0 && stale == 0) {
        FullNodeVerdict::Nominal
    } else if flt > 0 || stale >= total {
        FullNodeVerdict::Faulted
    } else {
        FullNodeVerdict::Degraded
    }
}

const fn sanitize_tag8(raw: [u8; FULL_FLEET_NODE_ID_LEN]) -> [u8; FULL_FLEET_NODE_ID_LEN] {
    let (mut out, mut len, mut i) = ([0u8; FULL_FLEET_NODE_ID_LEN], 0usize, 0usize);
    while i < FULL_FLEET_NODE_ID_LEN && raw[i] != 0 {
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

const fn sanitize_tag12(raw: [u8; FULL_NODE_TAG_LEN]) -> [u8; FULL_NODE_TAG_LEN] {
    let (mut out, mut len, mut i) = ([0u8; FULL_NODE_TAG_LEN], 0usize, 0usize);
    while i < FULL_NODE_TAG_LEN && raw[i] != 0 {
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

fn tag_as_str(tag: &[u8]) -> &str {
    let mut len = 0usize;
    while len < tag.len() && tag[len] != 0 {
        len += 1;
    }
    if len == 0 {
        return "none";
    }
    core::str::from_utf8(&tag[..len]).unwrap_or("none")
}

fn put_u16_le(dst: &mut [u8; DFF1_WIRE_LEN], off: usize, v: u16) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
}

fn put_u32_le(dst: &mut [u8; DFF1_WIRE_LEN], off: usize, v: u32) {
    let b = v.to_le_bytes();
    dst[off] = b[0];
    dst[off + 1] = b[1];
    dst[off + 2] = b[2];
    dst[off + 3] = b[3];
}

const fn get_u16_le(src: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([src[off], src[off + 1]])
}

const fn get_u32_le(src: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]])
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`FullFleetHealthSummary`] suitable for `/v1/fleet/full-health` (strictly omitting any `min`
/// keys).
pub fn write_full_fleet_health_json(
    summary: &FullFleetHealthSummary,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    w.bytes(b"{\"overall\":\"")?;
    w.bytes(summary.overall.as_str().as_bytes())?;
    w.bytes(b"\",\"worst_node_id\":\"")?;
    w.bytes(summary.worst_node_str().as_bytes())?;
    w.bytes(b"\",\"worst_domain\":\"")?;
    w.bytes(summary.worst_domain_str().as_bytes())?;
    write_kv_u32s(
        w,
        &[
            (b"\",\"now_ms\":", summary.now_ms),
            (b",\"total_nodes\":", u32::from(summary.total_nodes)),
            (b",\"nominal_nodes\":", u32::from(summary.nominal_nodes)),
            (b",\"degraded_nodes\":", u32::from(summary.degraded_nodes)),
            (b",\"faulted_nodes\":", u32::from(summary.faulted_nodes)),
            (b",\"stale_nodes\":", u32::from(summary.stale_nodes)),
            (
                b",\"fleet_full_score_permille\":",
                u32::from(summary.fleet_full_score_permille),
            ),
            (b",\"total_fleet_faults\":", summary.total_fleet_faults),
            (
                b",\"union_active_domain_mask\":",
                u32::from(summary.union_active_domain_mask),
            ),
            (b",\"domain_capacity\":", FULL_NODE_DOMAIN_COUNT as u32),
        ],
    )?;
    w.byte(b'}')?;
    Ok(writer.len())
}
