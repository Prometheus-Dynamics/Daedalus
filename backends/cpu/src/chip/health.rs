//! Zero-alloc per-subsystem heartbeat and deadline staleness monitor (`const fn`, `u32`
//! wraparound-safe) for bare-metal MCU dashboards.

/// Tracks per-subsystem heartbeat timestamps and deadline timeouts for up to 32 subsystems.
///
/// Uses wrapping `u32` tick timestamps (milliseconds or microseconds — caller chooses the unit)
/// and produces instant `u32` bitmasks (`stale_mask` / `ok_mask`) for HUD flags without heap
/// allocation or floats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthMonitor<const SUBSYSTEMS: usize> {
    default_timeout: u32,
    seen_mask: u32,
    last_beat: [u32; SUBSYSTEMS],
}

impl<const SUBSYSTEMS: usize> HealthMonitor<SUBSYSTEMS> {
    /// Bitmask covering all valid subsystem bits (`0..SUBSYSTEMS`).
    pub const ALL_MASK: u32 = if SUBSYSTEMS == 0 {
        0
    } else if SUBSYSTEMS >= 32 {
        u32::MAX
    } else {
        (1u32 << SUBSYSTEMS) - 1
    };

    /// Creates a monitor where all subsystems start stale until their first [`Self::heartbeat`].
    /// `const fn` for `static` placement.
    pub const fn new(default_timeout: u32) -> Self {
        const {
            assert!(
                SUBSYSTEMS <= 32,
                "HealthMonitor supports at most 32 subsystems"
            );
        }
        Self {
            default_timeout,
            seen_mask: 0,
            last_beat: [0; SUBSYSTEMS],
        }
    }

    #[inline]
    pub const fn len(&self) -> usize {
        SUBSYSTEMS
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        SUBSYSTEMS == 0
    }

    #[inline]
    pub const fn default_timeout(&self) -> u32 {
        self.default_timeout
    }

    #[inline]
    pub fn set_default_timeout(&mut self, timeout: u32) {
        self.default_timeout = timeout;
    }

    /// Bitmask of subsystems that have reported at least one heartbeat since creation/reset.
    #[inline]
    pub const fn seen_mask(&self) -> u32 {
        self.seen_mask
    }

    /// Records a heartbeat for `subsystem` at wrapping timestamp `now`. Returns `false` if
    /// `subsystem >= SUBSYSTEMS`.
    #[inline]
    pub fn heartbeat(&mut self, subsystem: usize, now: u32) -> bool {
        let Some(slot) = self.last_beat.get_mut(subsystem) else {
            return false;
        };
        *slot = now;
        self.seen_mask |= 1u32 << subsystem;
        true
    }

    /// Elapsed ticks since `subsystem`'s last heartbeat (wrapping-safe), or `None` if never seen.
    #[inline]
    pub fn elapsed(&self, subsystem: usize, now: u32) -> Option<u32> {
        let &last = self.last_beat.get(subsystem)?;
        if (self.seen_mask & (1u32 << subsystem)) == 0 {
            return None;
        }
        Some(now.wrapping_sub(last))
    }

    /// Returns `true` if `subsystem` has reported a heartbeat within `timeout` ticks of `now`.
    #[inline]
    pub fn is_ok_within(&self, subsystem: usize, now: u32, timeout: u32) -> bool {
        self.elapsed(subsystem, now).is_some_and(|dt| dt <= timeout)
    }

    /// Returns `true` if `subsystem` has reported a heartbeat within `default_timeout` of `now`.
    #[inline]
    pub fn is_ok(&self, subsystem: usize, now: u32) -> bool {
        self.is_ok_within(subsystem, now, self.default_timeout)
    }

    /// Bitmask where bit `i` is `1` iff subsystem `i` is healthy (seen and within
    /// `default_timeout`).
    #[inline]
    pub fn ok_mask(&self, now: u32) -> u32 {
        let mut mask = 0u32;
        for (i, &last) in self.last_beat.iter().enumerate() {
            let bit = 1u32 << i;
            if (self.seen_mask & bit) != 0 && now.wrapping_sub(last) <= self.default_timeout {
                mask |= bit;
            }
        }
        mask
    }

    /// Bitmask where bit `i` is `1` iff subsystem `i` is stale (never seen or past
    /// `default_timeout`).
    #[inline]
    pub fn stale_mask(&self, now: u32) -> u32 {
        Self::ALL_MASK & !self.ok_mask(now)
    }

    /// Bitmask where bit `i` is `1` iff subsystem `i` is stale against its own `timeouts[i]`.
    #[inline]
    pub fn stale_mask_per(&self, now: u32, timeouts: &[u32; SUBSYSTEMS]) -> u32 {
        let mut stale = 0u32;
        for (i, (&last, &limit)) in self.last_beat.iter().zip(timeouts.iter()).enumerate() {
            let bit = 1u32 << i;
            if (self.seen_mask & bit) == 0 || now.wrapping_sub(last) > limit {
                stale |= bit;
            }
        }
        stale
    }

    /// Returns `true` when every subsystem (`0..SUBSYSTEMS`) is within `default_timeout`.
    #[inline]
    pub fn all_ok(&self, now: u32) -> bool {
        self.stale_mask(now) == 0
    }

    /// Clears all heartbeat history while keeping `default_timeout`.
    pub fn reset(&mut self) {
        self.seen_mask = 0;
        self.last_beat = [0; SUBSYSTEMS];
    }
}

const PACER_ARMED_BIT: u32 = 1 << 31;
const PACER_CATCHUP_MASK: u32 = !PACER_ARMED_BIT;

/// Drift-free, wraparound-safe phase-locked periodic deadline pacer (`12` bytes RAM).
///
/// Advances `next_deadline_us` by exact multiples of `period_us` rather than re-basing on `now_us`
/// so jitter never accumulates drift. Caps missed-tick catchup at `max_catchup` (default `1`) and
/// re-phases cleanly after a long stall so recovery never bursts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct DeadlinePacer {
    period_us: u32,
    next_deadline_us: u32,
    /// Bit 31: armed flag; bits 0..31: max_catchup (clamped `>= 1`).
    config_armed: u32,
}

impl DeadlinePacer {
    /// Creates an unarmed pacer with `period_us` and `max_catchup = 1` (no catchup bursts).
    /// `const fn` for `static` placement.
    pub const fn new(period_us: u32) -> Self {
        Self::with_max_catchup(period_us, 1)
    }

    /// Creates an unarmed pacer with custom `max_catchup` (`>= 1`).
    pub const fn with_max_catchup(period_us: u32, max_catchup: u32) -> Self {
        let clamped = if max_catchup == 0 {
            1
        } else if max_catchup > PACER_CATCHUP_MASK {
            PACER_CATCHUP_MASK
        } else {
            max_catchup
        };
        Self {
            period_us,
            next_deadline_us: 0,
            config_armed: clamped,
        }
    }

    #[inline]
    pub const fn period_us(&self) -> u32 {
        self.period_us
    }

    #[inline]
    pub const fn max_catchup(&self) -> u32 {
        self.config_armed & PACER_CATCHUP_MASK
    }

    #[inline]
    pub const fn is_armed(&self) -> bool {
        (self.config_armed & PACER_ARMED_BIT) != 0
    }

    /// Next scheduled deadline timestamp (meaningful once armed).
    #[inline]
    pub const fn next_deadline_us(&self) -> u32 {
        self.next_deadline_us
    }

    /// Arms the pacer so the first tick fires at `now_us.wrapping_add(period_us)`.
    #[inline]
    pub fn arm(&mut self, now_us: u32) {
        self.arm_at(now_us.wrapping_add(self.period_us));
    }

    /// Arms the pacer for an explicit initial `deadline_us`.
    #[inline]
    pub fn arm_at(&mut self, deadline_us: u32) {
        self.next_deadline_us = deadline_us;
        self.config_armed |= PACER_ARMED_BIT;
    }

    /// Updates `period_us` while preserving arm state and `max_catchup`.
    #[inline]
    pub fn set_period_us(&mut self, period_us: u32) {
        self.period_us = period_us;
    }

    /// Disarms the pacer so the next [`Self::poll_due`] fires immediately and re-arms.
    #[inline]
    pub fn reset(&mut self) {
        self.next_deadline_us = 0;
        self.config_armed &= PACER_CATCHUP_MASK;
    }

    /// Microseconds remaining until the next deadline (`0` if unarmed, disabled, or already due).
    #[inline]
    pub const fn time_until_due_us(&self, now_us: u32) -> u32 {
        if !self.is_armed() || self.period_us == 0 {
            return 0;
        }
        let remaining = self.next_deadline_us.wrapping_sub(now_us) as i32;
        if remaining <= 0 { 0 } else { remaining as u32 }
    }

    /// Polls at wrapping timestamp `now_us` and returns how many ticks are due (`0..=max_catchup`).
    ///
    /// - If unarmed, arms at `now_us + period_us` and returns `1`.
    /// - When due within `max_catchup` periods, advances `next_deadline_us` by exact multiples of
    ///   `period_us` (zero drift).
    /// - After a longer stall (`elapsed > max_catchup`), clamps the return count to `max_catchup`
    ///   and re-phases `next_deadline_us = now_us + period_us` to avoid burst catchup.
    #[inline]
    pub fn poll_due(&mut self, now_us: u32) -> u32 {
        if self.period_us == 0 {
            return 0;
        }
        if !self.is_armed() {
            self.arm(now_us);
            return 1;
        }
        let delta = now_us.wrapping_sub(self.next_deadline_us) as i32;
        if delta < 0 {
            return 0;
        }
        let late_us = delta as u32;
        let elapsed_ticks = (late_us / self.period_us).saturating_add(1);
        let cap = self.max_catchup();
        if elapsed_ticks <= cap {
            self.next_deadline_us = self
                .next_deadline_us
                .wrapping_add(elapsed_ticks.wrapping_mul(self.period_us));
            elapsed_ticks
        } else {
            self.next_deadline_us = now_us.wrapping_add(self.period_us);
            cap
        }
    }
}
