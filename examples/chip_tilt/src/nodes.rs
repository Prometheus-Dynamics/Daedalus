//! Sensor-tilt to threshold/mode nodes. Pure `no_std`, zero heap, and zero proc macros on chip
//! builds (`#[node]` records are emitted only when the host `plan` feature is enabled).

/// Exponential smoothing state for the normalized tilt axis.
#[derive(Default)]
pub struct Smooth {
    y: f32,
    primed: bool,
}

/// Normalizes a 16-bit accelerometer axis (`+/-16384` counts = `+/-1.0 g`) and applies exponential
/// smoothing with factor `alpha`.
#[cfg_attr(
    feature = "plan",
    daedalus_macros::node(id = "tilt.smooth", inputs(raw_x, alpha), outputs(tilt), state(Smooth))
)]
pub fn smooth(raw_x: i16, alpha: f32, state: &mut Smooth) -> f32 {
    let sample = (f32::from(raw_x) * (1.0 / 16_384.0)).clamp(-1.0, 1.0);
    if !state.primed {
        state.y = sample;
        state.primed = true;
    } else {
        state.y += alpha * (sample - state.y);
    }
    state.y.clamp(-1.0, 1.0)
}

/// Maps normalized tilt `[-1.0, 1.0]` around `base` by `+/- span`, clamped to `0..=255`.
#[cfg_attr(
    feature = "plan",
    daedalus_macros::node(id = "tilt.threshold", inputs(tilt, base, span), outputs(threshold))
)]
pub fn threshold(tilt: f32, base: u8, span: u8) -> u8 {
    let delta = tilt * f32::from(span);
    let rounded = if delta >= 0.0 {
        (delta + 0.5) as i32
    } else {
        (delta - 0.5) as i32
    };
    (i32::from(base) + rounded).clamp(0, 255) as u8
}

/// Picks the active mode: `override_mode` in `1..=4` forces that mode; `0` selects auto mode from
/// the tilt deadband (`|tilt| >= 0.45` -> `2`, otherwise `1`).
#[cfg_attr(
    feature = "plan",
    daedalus_macros::node(id = "tilt.mode", inputs(tilt, override_mode), outputs(mode))
)]
pub fn mode(tilt: f32, override_mode: u8) -> u8 {
    if override_mode != 0 {
        return override_mode;
    }
    if tilt >= 0.45 || tilt <= -0.45 { 2 } else { 1 }
}

/// Every node record for host-side `Form::Source` planning.
#[cfg(feature = "plan")]
pub const NODES: [&daedalus_registry::NodeRecord; 3] = [&SMOOTH_NODE, &THRESHOLD_NODE, &MODE_NODE];
