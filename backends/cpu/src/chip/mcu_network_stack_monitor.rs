//! Zero-alloc, zero-`unsafe`, zero-float, zero-`div64`, zero-`core::fmt` `#![no_std]`
//! embedded LAN network stack health monitor ([`McuNetworkStackMonitor`]).
//!
//! Tracks `active_subsystem_mask: u16`, `acl_denied_count`, `malformed_frame_count`,
//! `acd_conflict_count`, `arp_neighbors`, `lldp_neighbors`, `igmp_groups`, `link_up`, lockstep
//! rolling `LogLinearHist` `poll_us` (`AVG/P50/P90/P99/MAX` + `lifetime_max`, strictly omitting
//! `min`), non-latching [`NetStackVerdict`], and `/v1/net/stack` JSON via
//! [`write_network_stack_health_json`].

use super::log_linear_hist::LogLinearHist;
use super::web_frame::{ByteWriter, WebFrameError};

pub const DEFAULT_NET_STACK_OCTAVES: usize = 16;
pub const DEFAULT_NET_STACK_WINDOW: u32 = 120;
pub const DEFAULT_NET_STACK_DEGRADED_POLL_P99_US: u32 = 1_500;
pub const DEFAULT_NET_STACK_FAULTED_POLL_P99_US: u32 = 5_000;
pub const DEFAULT_NET_STACK_DEGRADED_MALFORMED: u32 = 4;
pub const DEFAULT_NET_STACK_FAULTED_MALFORMED: u32 = 32;
pub const DEFAULT_NET_STACK_DEGRADED_ACL_DENIED: u32 = 16;
pub const DEFAULT_NET_STACK_FAULTED_ACL_DENIED: u32 = 128;
pub const DEFAULT_NET_STACK_FAULTED_ACD_CONFLICTS: u32 = 1;

/// Non-latching embedded LAN stack health verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
#[repr(u8)]
pub enum NetStackVerdict {
    #[default]
    Ready = 0,
    Degraded = 1,
    Faulted = 2,
}

impl NetStackVerdict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Degraded => "degraded",
            Self::Faulted => "faulted",
        }
    }
}

/// Configuration for [`McuNetworkStackMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NetworkStackConfig {
    pub window_samples: u32,
    pub base_shift: u8,
    pub degraded_poll_p99_us: u32,
    pub faulted_poll_p99_us: u32,
    pub degraded_malformed_frames: u32,
    pub faulted_malformed_frames: u32,
    pub degraded_acl_denied: u32,
    pub faulted_acl_denied: u32,
    pub faulted_acd_conflicts: u32,
    pub required_subsystem_mask: u16,
}

impl Default for NetworkStackConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl NetworkStackConfig {
    pub const fn new() -> Self {
        Self {
            window_samples: DEFAULT_NET_STACK_WINDOW,
            base_shift: 0,
            degraded_poll_p99_us: DEFAULT_NET_STACK_DEGRADED_POLL_P99_US,
            faulted_poll_p99_us: DEFAULT_NET_STACK_FAULTED_POLL_P99_US,
            degraded_malformed_frames: DEFAULT_NET_STACK_DEGRADED_MALFORMED,
            faulted_malformed_frames: DEFAULT_NET_STACK_FAULTED_MALFORMED,
            degraded_acl_denied: DEFAULT_NET_STACK_DEGRADED_ACL_DENIED,
            faulted_acl_denied: DEFAULT_NET_STACK_FAULTED_ACL_DENIED,
            faulted_acd_conflicts: DEFAULT_NET_STACK_FAULTED_ACD_CONFLICTS,
            required_subsystem_mask: 0,
        }
    }
}

/// One per-poll LAN stack observation fed into [`McuNetworkStackMonitor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetStackPollSample {
    /// Physical / MAC link-up state during this poll.
    pub link_up: bool,
    /// Bitmask of active LAN stack subsystems (`0..=0xFFFF`).
    pub active_subsystem_mask: u16,
    /// Per-frame / per-poll LAN stack service duration in microseconds.
    pub poll_us: u32,
    /// Access-control denied frames observed during this poll.
    pub acl_denied_delta: u32,
    /// Malformed or truncated frames dropped during this poll.
    pub malformed_frame_delta: u32,
    /// IPv4 address-conflict-detection (ACD) conflicts observed during this poll.
    pub acd_conflict_delta: u32,
    /// Live ARP neighbor table occupancy.
    pub arp_neighbors: u16,
    /// Live LLDP neighbor table occupancy.
    pub lldp_neighbors: u16,
    /// Live IGMP multicast group memberships.
    pub igmp_groups: u16,
}

/// Rolling `AVG / P50 / P90 / P99 / MAX` + `lifetime_max` stats (strictly omitting `min`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetStackDistStats {
    pub samples: u32,
    pub avg: u32,
    pub p50: u32,
    pub p90: u32,
    pub p99: u32,
    pub max: u32,
    pub lifetime_max: u32,
}

impl NetStackDistStats {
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

/// Complete point-in-time snapshot of [`McuNetworkStackMonitor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NetworkStackSnapshot {
    pub verdict: NetStackVerdict,
    pub link_up: bool,
    pub active_subsystem_mask: u16,
    pub active_subsystems: u8,
    pub acl_denied_count: u32,
    pub malformed_frame_count: u32,
    pub acd_conflict_count: u32,
    pub lifetime_acl_denied: u32,
    pub lifetime_malformed_frames: u32,
    pub lifetime_acd_conflicts: u32,
    pub link_down_transitions: u32,
    pub arp_neighbors: u16,
    pub lldp_neighbors: u16,
    pub igmp_groups: u16,
    pub max_arp_neighbors: u16,
    pub max_lldp_neighbors: u16,
    pub max_igmp_groups: u16,
    pub windows_completed: u32,
    pub poll_us: NetStackDistStats,
}

impl NetworkStackSnapshot {
    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_network_stack_health_json(self, out)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WindowCounters {
    samples: u32,
    acl_denied: u32,
    malformed: u32,
    acd_conflicts: u32,
}

impl WindowCounters {
    const ZERO: Self = Self {
        samples: 0,
        acl_denied: 0,
        malformed: 0,
        acd_conflicts: 0,
    };
}

/// Zero-alloc `#![no_std]` embedded LAN network stack health monitor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McuNetworkStackMonitor<const OCTAVES: usize = DEFAULT_NET_STACK_OCTAVES> {
    cfg: NetworkStackConfig,
    has_sample: bool,
    link_up: bool,
    active_subsystem_mask: u16,
    arp_neighbors: u16,
    lldp_neighbors: u16,
    igmp_groups: u16,
    max_arp_neighbors: u16,
    max_lldp_neighbors: u16,
    max_igmp_groups: u16,
    link_down_transitions: u32,
    lifetime_acl_denied: u32,
    lifetime_malformed_frames: u32,
    lifetime_acd_conflicts: u32,
    windows_completed: u32,
    poll_lifetime_max_us: u32,
    active: WindowCounters,
    published: WindowCounters,
    active_poll: LogLinearHist<OCTAVES>,
    published_poll: LogLinearHist<OCTAVES>,
}

impl Default for McuNetworkStackMonitor<DEFAULT_NET_STACK_OCTAVES> {
    fn default() -> Self {
        Self::new(NetworkStackConfig::default())
    }
}

impl<const OCTAVES: usize> McuNetworkStackMonitor<OCTAVES> {
    pub const fn new(cfg: NetworkStackConfig) -> Self {
        let cfg = sanitize_config(cfg);
        let h = LogLinearHist::with_base_shift(cfg.base_shift);
        Self {
            cfg,
            has_sample: false,
            link_up: false,
            active_subsystem_mask: 0,
            arp_neighbors: 0,
            lldp_neighbors: 0,
            igmp_groups: 0,
            max_arp_neighbors: 0,
            max_lldp_neighbors: 0,
            max_igmp_groups: 0,
            link_down_transitions: 0,
            lifetime_acl_denied: 0,
            lifetime_malformed_frames: 0,
            lifetime_acd_conflicts: 0,
            windows_completed: 0,
            poll_lifetime_max_us: 0,
            active: WindowCounters::ZERO,
            published: WindowCounters::ZERO,
            active_poll: h,
            published_poll: h,
        }
    }

    pub const fn config(&self) -> &NetworkStackConfig {
        &self.cfg
    }

    pub fn set_config(&mut self, cfg: NetworkStackConfig) {
        self.cfg = sanitize_config(cfg);
    }

    pub fn record_poll(&mut self, sample: NetStackPollSample) -> NetStackVerdict {
        if self.has_sample && self.link_up && !sample.link_up {
            self.link_down_transitions = self.link_down_transitions.saturating_add(1);
        }
        self.has_sample = true;
        self.link_up = sample.link_up;
        self.active_subsystem_mask = sample.active_subsystem_mask;
        self.arp_neighbors = sample.arp_neighbors;
        self.lldp_neighbors = sample.lldp_neighbors;
        self.igmp_groups = sample.igmp_groups;
        if sample.arp_neighbors > self.max_arp_neighbors {
            self.max_arp_neighbors = sample.arp_neighbors;
        }
        if sample.lldp_neighbors > self.max_lldp_neighbors {
            self.max_lldp_neighbors = sample.lldp_neighbors;
        }
        if sample.igmp_groups > self.max_igmp_groups {
            self.max_igmp_groups = sample.igmp_groups;
        }

        self.active.samples = self.active.samples.saturating_add(1);
        self.active.acl_denied = self
            .active
            .acl_denied
            .saturating_add(sample.acl_denied_delta);
        self.active.malformed = self
            .active
            .malformed
            .saturating_add(sample.malformed_frame_delta);
        self.active.acd_conflicts = self
            .active
            .acd_conflicts
            .saturating_add(sample.acd_conflict_delta);

        self.lifetime_acl_denied = self
            .lifetime_acl_denied
            .saturating_add(sample.acl_denied_delta);
        self.lifetime_malformed_frames = self
            .lifetime_malformed_frames
            .saturating_add(sample.malformed_frame_delta);
        self.lifetime_acd_conflicts = self
            .lifetime_acd_conflicts
            .saturating_add(sample.acd_conflict_delta);

        self.active_poll.record(sample.poll_us);
        if sample.poll_us > self.poll_lifetime_max_us {
            self.poll_lifetime_max_us = sample.poll_us;
        }

        if self.active.samples >= self.cfg.window_samples {
            self.published = self.active;
            self.published_poll = self.active_poll;
            self.active = WindowCounters::ZERO;
            self.active_poll.reset();
            self.windows_completed = self.windows_completed.saturating_add(1);
        }

        self.verdict()
    }

    pub fn verdict(&self) -> NetStackVerdict {
        if !self.has_sample {
            return NetStackVerdict::Ready;
        }
        let (win, hist) = self.effective_window();
        let has_hist = hist.count() > 0;
        let p99 = hist.p99_us();

        if !self.link_up
            || (self.cfg.faulted_acd_conflicts > 0
                && win.acd_conflicts >= self.cfg.faulted_acd_conflicts)
            || win.malformed >= self.cfg.faulted_malformed_frames
            || win.acl_denied >= self.cfg.faulted_acl_denied
            || (has_hist && p99 >= self.cfg.faulted_poll_p99_us)
        {
            return NetStackVerdict::Faulted;
        }

        let missing_req = (self.active_subsystem_mask & self.cfg.required_subsystem_mask)
            != self.cfg.required_subsystem_mask;
        if missing_req
            || win.malformed >= self.cfg.degraded_malformed_frames
            || win.acl_denied >= self.cfg.degraded_acl_denied
            || (has_hist && p99 >= self.cfg.degraded_poll_p99_us)
        {
            return NetStackVerdict::Degraded;
        }

        NetStackVerdict::Ready
    }

    pub fn snapshot(&self) -> NetworkStackSnapshot {
        let (win, hist) = self.effective_window();
        NetworkStackSnapshot {
            verdict: self.verdict(),
            link_up: self.link_up,
            active_subsystem_mask: self.active_subsystem_mask,
            active_subsystems: popcount_u16(self.active_subsystem_mask),
            acl_denied_count: win.acl_denied,
            malformed_frame_count: win.malformed,
            acd_conflict_count: win.acd_conflicts,
            lifetime_acl_denied: self.lifetime_acl_denied,
            lifetime_malformed_frames: self.lifetime_malformed_frames,
            lifetime_acd_conflicts: self.lifetime_acd_conflicts,
            link_down_transitions: self.link_down_transitions,
            arp_neighbors: self.arp_neighbors,
            lldp_neighbors: self.lldp_neighbors,
            igmp_groups: self.igmp_groups,
            max_arp_neighbors: self.max_arp_neighbors,
            max_lldp_neighbors: self.max_lldp_neighbors,
            max_igmp_groups: self.max_igmp_groups,
            windows_completed: self.windows_completed,
            poll_us: NetStackDistStats::from_hist(hist, self.poll_lifetime_max_us),
        }
    }

    pub fn reset(&mut self) {
        *self = Self::new(self.cfg);
    }

    pub fn write_json(&self, out: &mut [u8]) -> Result<usize, WebFrameError> {
        write_network_stack_health_json(&self.snapshot(), out)
    }

    fn effective_window(&self) -> (&WindowCounters, &LogLinearHist<OCTAVES>) {
        if self.windows_completed > 0 {
            (&self.published, &self.published_poll)
        } else {
            (&self.active, &self.active_poll)
        }
    }
}

const fn sanitize_config(mut cfg: NetworkStackConfig) -> NetworkStackConfig {
    if cfg.window_samples == 0 {
        cfg.window_samples = 1;
    }
    if cfg.faulted_poll_p99_us < cfg.degraded_poll_p99_us {
        cfg.faulted_poll_p99_us = cfg.degraded_poll_p99_us;
    }
    if cfg.faulted_malformed_frames < cfg.degraded_malformed_frames {
        cfg.faulted_malformed_frames = cfg.degraded_malformed_frames;
    }
    if cfg.faulted_acl_denied < cfg.degraded_acl_denied {
        cfg.faulted_acl_denied = cfg.degraded_acl_denied;
    }
    cfg
}

/// Pure SWAR 16-bit popcount (zero libgcc popcount helpers on RV32IMC).
const fn popcount_u16(mut x: u16) -> u8 {
    x -= (x >> 1) & 0x5555;
    x = (x & 0x3333) + ((x >> 2) & 0x3333);
    x = (x + (x >> 4)) & 0x0F0F;
    ((x + (x >> 8)) & 0x1F) as u8
}

fn write_kv_u32s(w: &mut ByteWriter<'_>, fields: &[(&[u8], u32)]) -> Result<(), WebFrameError> {
    for &(k, v) in fields {
        w.bytes(k)?;
        w.u32(v)?;
    }
    Ok(())
}

/// Zero-`core::fmt`, zero-float, zero-`div64`, zero-heap JSON serializer for
/// [`NetworkStackSnapshot`] suitable for `/v1/net/stack` (strictly omitting any `min` keys).
pub fn write_network_stack_health_json(
    snap: &NetworkStackSnapshot,
    out: &mut [u8],
) -> Result<usize, WebFrameError> {
    let mut writer = ByteWriter::new(out);
    let w = &mut writer;
    let d = &snap.poll_us;
    w.bytes(b"{\"verdict\":\"")?;
    w.bytes(snap.verdict.as_str().as_bytes())?;
    w.bytes(b"\",\"link_up\":")?;
    w.bool_lit(snap.link_up)?;
    write_kv_u32s(
        w,
        &[
            (
                b",\"active_subsystem_mask\":",
                u32::from(snap.active_subsystem_mask),
            ),
            (
                b",\"active_subsystems\":",
                u32::from(snap.active_subsystems),
            ),
            (b",\"acl_denied_count\":", snap.acl_denied_count),
            (b",\"malformed_frame_count\":", snap.malformed_frame_count),
            (b",\"acd_conflict_count\":", snap.acd_conflict_count),
            (b",\"lifetime_acl_denied\":", snap.lifetime_acl_denied),
            (
                b",\"lifetime_malformed_frames\":",
                snap.lifetime_malformed_frames,
            ),
            (b",\"lifetime_acd_conflicts\":", snap.lifetime_acd_conflicts),
            (b",\"link_down_transitions\":", snap.link_down_transitions),
            (b",\"arp_neighbors\":", u32::from(snap.arp_neighbors)),
            (b",\"lldp_neighbors\":", u32::from(snap.lldp_neighbors)),
            (b",\"igmp_groups\":", u32::from(snap.igmp_groups)),
            (
                b",\"max_arp_neighbors\":",
                u32::from(snap.max_arp_neighbors),
            ),
            (
                b",\"max_lldp_neighbors\":",
                u32::from(snap.max_lldp_neighbors),
            ),
            (b",\"max_igmp_groups\":", u32::from(snap.max_igmp_groups)),
            (b",\"windows_completed\":", snap.windows_completed),
            (b",\"poll_us\":{\"samples\":", d.samples),
            (b",\"avg\":", d.avg),
            (b",\"p50\":", d.p50),
            (b",\"p90\":", d.p90),
            (b",\"p99\":", d.p99),
            (b",\"max\":", d.max),
            (b",\"lifetime_max\":", d.lifetime_max),
        ],
    )?;
    w.bytes(b"}}")?;
    Ok(writer.len())
}
