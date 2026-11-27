//! Writing and reading chip parameter and metrics wire frames on a host, with the checks the
//! chip will apply.

use alloc::vec;
use alloc::vec::Vec;

pub use crate::chip::web_frame::ParamCommand;
use crate::chip::wire::{
    Reader, TAG_BOOT_METRICS, TAG_CAMERA_3A_METRICS, TAG_CAMERA_METRICS, TAG_COLOR_BLOB_METRICS,
    TAG_CYCLE_PROFILE, TAG_DEVICE_STATS, TAG_DISPLAY_METRICS, TAG_FAULT_LOG, TAG_FLOW_METRICS,
    TAG_LINK_METRICS, TAG_MULTI_TAG_POSE, TAG_PARAM_PATCH, TAG_PARAM_SNAPSHOT, TAG_PIPELINE_BUDGET,
    TAG_POSE_METRICS, TAG_POWER_BUDGET, TAG_POWER_METRICS, TAG_SAFETY_WATCHDOG, TAG_SENSOR_METRICS,
    TAG_STAGE_METRICS, TAG_STAGE_TIMELINE, TAG_STEREO_METRICS, TAG_STREAM_INFO, TAG_SYSTEM_METRICS,
    TAG_VISION_METRICS, TAG_VO_METRICS, WIRE_VERSION,
};
use crate::chip::{
    BootMetrics, Camera3aMetrics, CameraMetrics, ColorBlobMetrics, CycleProfile, DeviceStats,
    DisplayMetrics, FlowMetrics, LinkMetrics, MultiTagPoseMetrics, PARAM_ENTRY_MAX_LEN,
    PARAM_FRAME_HEADER_LEN, ParamError, ParamFrameKind, ParamSpec, ParamUpdate, PoseMetrics,
    PowerBudgetMetrics, PowerMetrics, SafetyWatchdogMetrics, Scalar, SensorMetrics, StageTimeline,
    StereoMetrics, StreamInfo, SystemMetrics, VisionMetrics, VisualOdometryMetrics,
    encode_param_frame,
};
pub use crate::chip::{
    FaultLogReport, PipelineBudgetReport, StageMetricsReport, decode_fault_log,
    decode_pipeline_budget, decode_stage_metrics,
};
pub use crate::fleet::{
    BoardCountSummary, DeviceRecord, FleetTelemetry, TELEMETRY_HISTORY_CAP, TelemetrySample,
};
pub use crate::fleet_alerts::{
    AlertRule, AlertSeverity, AlertThresholds, AlertViolation, DeviceHealth, FleetAlertEvaluator,
    FleetHealthReport,
};
pub use crate::fleet_anomalies::{
    AnomalyConfig, AnomalyEvent, AnomalyKind, AnomalyReport, AnomalySeverity,
};
pub use crate::fleet_bench::{
    BenchDiff, BenchDiffRow, BenchDiffStatus, BenchKey, BenchRow, FleetBenchTable, STRETCH_LADDER,
    TierBadge, TierChange, TierRungResult, evaluate_row_badge,
};
pub use crate::fleet_capture_dir::{
    FLEET_CAPTURE_SUMMARY_FILE, FleetCaptureBoardMeta, FleetCaptureFileReport, FleetCaptureIngest,
    FleetCaptureSummary, PROOF_ANOMALIES_JSON, PROOF_FLEET_BENCH_JSON, PROOF_FLEET_REPORT_HTML,
    PROOF_FLEET_TIMELINE_HTML, ProofArtifactFile, ProofArtifactsReport, ingest_fleet_capture_dir,
    ingest_fleet_capture_dir_with_config, parse_fleet_capture_summary,
};
pub use crate::fleet_diff::{FleetDiff, FleetDiffRow, FleetDiffStatus, MetricDelta};
pub use crate::fleet_log::{
    DeviceLogSummary, FleetLogEntry, FleetLogError, FleetLogSummary, FleetLogWriter,
    filter_by_device, format_log_line, parse_log_line, read_fleet_log, replay_fleet_log,
    replay_fleet_log_until, slice_time_range, summarize, summarize_reader,
};
pub use crate::fleet_log_merge::{FleetLog, detect_anomalies, export_html_timeline, merge_readers};
pub use crate::fleet_serial::{
    SerialCaptureRecord, SerialIngestSummary, ingest_serial_jsonl, parse_serial_jsonl_line,
    parse_telemetry_line,
};
pub use crate::fleet_web::{
    DEFAULT_SSE_EVENT, DEFAULT_SSE_RETRY_MS, MAX_LIVE_WEB_APP_BYTES, render_live_web_app_html,
};
pub use crate::fleet_web_bundle::{
    MAX_WEB_BUNDLE_BYTES, WEB_BUNDLE_APP_CSS, WEB_BUNDLE_APP_JS, WEB_BUNDLE_INDEX_HTML,
    WebBundleAssetsReport, write_web_bundle_assets, write_web_bundle_assets_with_endpoints,
};
pub use crate::fleet_web_server::{
    FleetWebServer, FleetWebServerConfig, ParamHandler, SNAPSHOT_ANOMALIES_JSON, SNAPSHOT_DIFF_MD,
    SNAPSHOT_FLEET_CSV, SNAPSHOT_REPORT_HTML, SNAPSHOT_SCORECARD_MD, SnapshotDirReport,
};

fn checked_update(
    names: &[&str],
    specs: &[ParamSpec],
    name: &str,
    value: Scalar,
) -> Result<ParamUpdate, ParamError> {
    let at = names
        .iter()
        .position(|known| *known == name)
        .ok_or(ParamError::Id)?;
    let spec = specs.get(at).ok_or(ParamError::Id)?;
    Ok(ParamUpdate {
        id: u16::try_from(at).map_err(|_| ParamError::Id)?,
        value: spec.check(value)?,
    })
}

/// The message that sets parameter `name` to `value`. `names` and `specs` are the generated
/// module's `PARAM_NAMES` and `PARAMS`.
pub fn encode_update(
    names: &[&str],
    specs: &[ParamSpec],
    name: &str,
    value: Scalar,
) -> Result<Vec<u8>, ParamError> {
    let update = checked_update(names, specs, name, value)?;
    let mut buf = vec![0; ParamUpdate::MAX_LEN];
    let len = update.to_slice(&mut buf)?;
    buf.truncate(len);
    Ok(buf)
}

/// Validates and concatenates several parameter updates into one byte payload, ready for
/// [`crate::chip::Tunable::apply_updates`].
pub fn encode_updates(
    names: &[&str],
    specs: &[ParamSpec],
    updates: &[(&str, Scalar)],
) -> Result<Vec<u8>, ParamError> {
    let mut out = Vec::with_capacity(updates.len() * ParamUpdate::MAX_LEN);
    let mut scratch = [0u8; ParamUpdate::MAX_LEN];
    for &(name, value) in updates {
        let update = checked_update(names, specs, name, value)?;
        let len = update.to_slice(&mut scratch)?;
        out.extend_from_slice(&scratch[..len]);
    }
    Ok(out)
}

/// Decodes one or more concatenated [`ParamUpdate`] messages (such as an update batch or a device
/// [`crate::chip::Tunable::encode_snapshot`] payload) into named `(name, value)` pairs.
pub fn decode_updates<'a>(
    names: &'a [&str],
    message: &[u8],
) -> Result<Vec<(&'a str, Scalar)>, ParamError> {
    let mut reader = Reader::new(message);
    let mut decoded = Vec::new();
    while !reader.rest().is_empty() {
        let update = ParamUpdate::decode_from(&mut reader)?;
        let name = *names.get(usize::from(update.id)).ok_or(ParamError::Id)?;
        decoded.push((name, update.value));
    }
    Ok(decoded)
}

fn encode_framed(
    kind: ParamFrameKind,
    names: &[&str],
    specs: &[ParamSpec],
    updates: &[(&str, Scalar)],
) -> Result<Vec<u8>, ParamError> {
    let mut checked = Vec::with_capacity(updates.len());
    for &(name, value) in updates {
        checked.push(checked_update(names, specs, name, value)?);
    }
    let mut buf = vec![0u8; PARAM_FRAME_HEADER_LEN + checked.len() * PARAM_ENTRY_MAX_LEN];
    let len = encode_param_frame(kind, &checked, &mut buf)?;
    buf.truncate(len);
    Ok(buf)
}

/// Encodes validated parameter updates into a deterministic little-endian framed patch (`0x04`),
/// ready for [`crate::chip::Tunable::apply_param_frame`].
pub fn encode_patch_frame(
    names: &[&str],
    specs: &[ParamSpec],
    updates: &[(&str, Scalar)],
) -> Result<Vec<u8>, ParamError> {
    encode_framed(ParamFrameKind::Patch, names, specs, updates)
}

/// Encodes validated parameter values into a deterministic little-endian framed snapshot (`0x03`).
pub fn encode_snapshot_frame(
    names: &[&str],
    specs: &[ParamSpec],
    updates: &[(&str, Scalar)],
) -> Result<Vec<u8>, ParamError> {
    encode_framed(ParamFrameKind::Snapshot, names, specs, updates)
}

/// Decodes a framed little-endian parameter snapshot (`0x03`) or patch (`0x04`) into raw
/// `(id, Scalar)` entries without needing a parameter name table.
pub fn decode_param_frame_raw(
    frame: &[u8],
) -> Result<(ParamFrameKind, Vec<ParamUpdate>), ParamError> {
    let mut reader = Reader::new(frame);
    let kind = ParamFrameKind::from_tag(reader.u8()?).ok_or(ParamError::Malformed)?;
    if reader.u8()? != WIRE_VERSION {
        return Err(ParamError::Malformed);
    }
    let count = usize::from(reader.u16_le()?);
    let mut updates = Vec::with_capacity(count);
    for _ in 0..count {
        updates.push(ParamUpdate::decode_from_le(&mut reader)?);
    }
    reader.finish()?;
    Ok((kind, updates))
}

/// Decoded named parameter snapshot or patch frame.
#[derive(Clone, Debug, PartialEq)]
pub struct ParamFrame<'a> {
    pub kind: ParamFrameKind,
    pub entries: Vec<(&'a str, Scalar)>,
}

/// Decodes a framed little-endian parameter snapshot (`0x03`) or patch (`0x04`) into named
/// `(name, value)` pairs.
pub fn decode_param_frame<'a>(
    names: &'a [&str],
    frame: &[u8],
) -> Result<ParamFrame<'a>, ParamError> {
    let (kind, raw) = decode_param_frame_raw(frame)?;
    let mut entries = Vec::with_capacity(raw.len());
    for update in raw {
        let name = *names.get(usize::from(update.id)).ok_or(ParamError::Id)?;
        entries.push((name, update.value));
    }
    Ok(ParamFrame { kind, entries })
}

/// Any versioned chip binary wire frame (`0x01..=0x08`), decoded without needing a name table.
#[derive(Clone, Debug, PartialEq)]
pub enum ChipWireFrame {
    /// Tag `0x01`: per-stage integer microsecond timing report.
    StageMetrics(StageMetricsReport),
    /// Tag `0x02`: per-stage timing plus frame-budget overrun report.
    PipelineBudget(PipelineBudgetReport),
    /// Tag `0x03`: complete parameter snapshot (`(id, Scalar)` entries).
    ParamSnapshot(Vec<ParamUpdate>),
    /// Tag `0x04`: parameter patch (`(id, Scalar)` entries).
    ParamPatch(Vec<ParamUpdate>),
    /// Tag `0x05`: compact device-stats telemetry snapshot (`52` bytes LE).
    DeviceStats(DeviceStats),
    /// Tag `0x06`: diagnostic fault-event log drain (`12 + 16*N` bytes LE).
    FaultLog(FaultLogReport),
    /// Tag `0x07`: per-core CPU, SRAM/PSRAM, and chip/sensor temperature snapshot (`32` bytes LE).
    SystemMetrics(SystemMetrics),
    /// Tag `0x08`: active capture/detection stream resolution & mode snapshot (`16` bytes LE).
    StreamInfo(StreamInfo),
    /// Tag `0x09`: fixed-point bus voltage, current, power, and cumulative energy (`24` bytes LE).
    PowerMetrics(PowerMetrics),
    /// Tag `0x0A`: transport throughput, frame counts, errors, drops, reconnects, RTT (`36` B LE).
    LinkMetrics(LinkMetrics),
    /// Tag `0x0B`: fixed-point attitude, heading, barometric pressure, and humidity (`20` B LE).
    SensorMetrics(SensorMetrics),
    /// Tag `0x0C`: reset reason, boot/crash/wdt counts, slot, FW version/hash, uptime (`32` B LE).
    BootMetrics(BootMetrics),
    /// Tag `0x0D`: camera ISP resolution, FPS, exposure, gain/boost/WB, luma, drops (`32` B LE).
    CameraMetrics(CameraMetrics),
    /// Tag `0x0E`: vision detector/tracker timings, target/pose counts, subpx error (`32` B LE).
    VisionMetrics(VisionMetrics),
    /// Tag `0x0F`: named per-frame stage breakdown (up to 6 stages, `36` B LE).
    StageTimeline(StageTimeline),
    /// Tag `0x10`: 6-DOF marker/target pose telemetry (`32` B LE).
    PoseMetrics(PoseMetrics),
    /// Tag `0x11`: hardware cycle sub-stage profile (up to 8 entries, `72` B LE).
    CycleProfile(CycleProfile),
    /// Tag `0x12`: optical-flow, corner-tracking & blob telemetry (`28` B LE).
    FlowMetrics(FlowMetrics),
    /// Tag `0x13`: display panel, VSYNC, backlight & touch telemetry (`32` B LE).
    DisplayMetrics(DisplayMetrics),
    /// Tag `0x14`: stereo disparity, LRC validity & nearest-obstacle depth telemetry (`24` B LE).
    StereoMetrics(StereoMetrics),
    /// Tag `0x15`: color-target segmentation, morph & blob telemetry (`28` B LE).
    ColorBlobMetrics(ColorBlobMetrics),
    /// Tag `0x16`: 2D similarity visual-odometry telemetry (`20` B LE).
    VisualOdometryMetrics(VisualOdometryMetrics),
    /// Tag `0x17`: single-pass camera 3A statistics telemetry (`28` B LE).
    Camera3aMetrics(Camera3aMetrics),
    /// Tag `0x18`: multi-tag 6-DOF field-frame pose telemetry (`32` B LE).
    MultiTagPoseMetrics(MultiTagPoseMetrics),
    /// Tag `0x19`: safety stop watchdog & obstacle radar telemetry (`24` B LE).
    SafetyWatchdogMetrics(SafetyWatchdogMetrics),
    /// Tag `0x1A`: power-budget, fuel-gauge, rails & brownout governor telemetry (`24` B LE).
    PowerBudgetMetrics(PowerBudgetMetrics),
}

/// Any versioned chip binary wire frame (`0x01..=0x1A`), with parameter ids resolved to names.
#[derive(Clone, Debug, PartialEq)]
pub enum NamedChipWireFrame<'a> {
    /// Tag `0x01`: per-stage integer microsecond timing report.
    StageMetrics(StageMetricsReport),
    /// Tag `0x02`: per-stage timing plus frame-budget overrun report.
    PipelineBudget(PipelineBudgetReport),
    /// Tag `0x03`: complete named parameter snapshot.
    ParamSnapshot(Vec<(&'a str, Scalar)>),
    /// Tag `0x04`: named parameter patch.
    ParamPatch(Vec<(&'a str, Scalar)>),
    /// Tag `0x05`: compact device-stats telemetry snapshot (`52` bytes LE).
    DeviceStats(DeviceStats),
    /// Tag `0x06`: diagnostic fault-event log drain (`12 + 16*N` bytes LE).
    FaultLog(FaultLogReport),
    /// Tag `0x07`: per-core CPU, SRAM/PSRAM, and chip/sensor temperature snapshot (`32` bytes LE).
    SystemMetrics(SystemMetrics),
    /// Tag `0x08`: active capture/detection stream resolution & mode snapshot (`16` bytes LE).
    StreamInfo(StreamInfo),
    /// Tag `0x09`: fixed-point bus voltage, current, power, and cumulative energy (`24` bytes LE).
    PowerMetrics(PowerMetrics),
    /// Tag `0x0A`: transport throughput, frame counts, errors, drops, reconnects, RTT (`36` B LE).
    LinkMetrics(LinkMetrics),
    /// Tag `0x0B`: fixed-point attitude, heading, barometric pressure, and humidity (`20` B LE).
    SensorMetrics(SensorMetrics),
    /// Tag `0x0C`: reset reason, boot/crash/wdt counts, slot, FW version/hash, uptime (`32` B LE).
    BootMetrics(BootMetrics),
    /// Tag `0x0D`: camera ISP resolution, FPS, exposure, gain/boost/WB, luma, drops (`32` B LE).
    CameraMetrics(CameraMetrics),
    /// Tag `0x0E`: vision detector/tracker timings, target/pose counts, subpx error (`32` B LE).
    VisionMetrics(VisionMetrics),
    /// Tag `0x0F`: named per-frame stage breakdown (up to 6 stages, `36` B LE).
    StageTimeline(StageTimeline),
    /// Tag `0x10`: 6-DOF marker/target pose telemetry (`32` B LE).
    PoseMetrics(PoseMetrics),
    /// Tag `0x11`: hardware cycle sub-stage profile (up to 8 entries, `72` B LE).
    CycleProfile(CycleProfile),
    /// Tag `0x12`: optical-flow, corner-tracking & blob telemetry (`28` B LE).
    FlowMetrics(FlowMetrics),
    /// Tag `0x13`: display panel, VSYNC, backlight & touch telemetry (`32` B LE).
    DisplayMetrics(DisplayMetrics),
    /// Tag `0x14`: stereo disparity, LRC validity & nearest-obstacle depth telemetry (`24` B LE).
    StereoMetrics(StereoMetrics),
    /// Tag `0x15`: color-target segmentation, morph & blob telemetry (`28` B LE).
    ColorBlobMetrics(ColorBlobMetrics),
    /// Tag `0x16`: 2D similarity visual-odometry telemetry (`20` B LE).
    VisualOdometryMetrics(VisualOdometryMetrics),
    /// Tag `0x17`: single-pass camera 3A statistics telemetry (`28` B LE).
    Camera3aMetrics(Camera3aMetrics),
    /// Tag `0x18`: multi-tag 6-DOF field-frame pose telemetry (`32` B LE).
    MultiTagPoseMetrics(MultiTagPoseMetrics),
    /// Tag `0x19`: safety stop watchdog & obstacle radar telemetry (`24` B LE).
    SafetyWatchdogMetrics(SafetyWatchdogMetrics),
    /// Tag `0x1A`: power-budget, fuel-gauge, rails & brownout governor telemetry (`24` B LE).
    PowerBudgetMetrics(PowerBudgetMetrics),
}

/// Dispatches any versioned chip binary wire frame (`0x01..=0x1A`) by its leading tag byte.
pub fn decode_chip_frame(frame: &[u8]) -> Result<ChipWireFrame, ParamError> {
    match frame.first().copied() {
        Some(TAG_STAGE_METRICS) => Ok(ChipWireFrame::StageMetrics(decode_stage_metrics(frame)?)),
        Some(TAG_PIPELINE_BUDGET) => Ok(ChipWireFrame::PipelineBudget(decode_pipeline_budget(
            frame,
        )?)),
        Some(TAG_PARAM_SNAPSHOT) => {
            let (_, entries) = decode_param_frame_raw(frame)?;
            Ok(ChipWireFrame::ParamSnapshot(entries))
        }
        Some(TAG_PARAM_PATCH) => {
            let (_, entries) = decode_param_frame_raw(frame)?;
            Ok(ChipWireFrame::ParamPatch(entries))
        }
        Some(TAG_DEVICE_STATS) => Ok(ChipWireFrame::DeviceStats(DeviceStats::decode(frame)?)),
        Some(TAG_FAULT_LOG) => Ok(ChipWireFrame::FaultLog(decode_fault_log(frame)?)),
        Some(TAG_SYSTEM_METRICS) => Ok(ChipWireFrame::SystemMetrics(SystemMetrics::decode(frame)?)),
        Some(TAG_STREAM_INFO) => Ok(ChipWireFrame::StreamInfo(StreamInfo::decode(frame)?)),
        Some(TAG_POWER_METRICS) => Ok(ChipWireFrame::PowerMetrics(PowerMetrics::decode(frame)?)),
        Some(TAG_LINK_METRICS) => Ok(ChipWireFrame::LinkMetrics(LinkMetrics::decode(frame)?)),
        Some(TAG_SENSOR_METRICS) => Ok(ChipWireFrame::SensorMetrics(SensorMetrics::decode(frame)?)),
        Some(TAG_BOOT_METRICS) => Ok(ChipWireFrame::BootMetrics(BootMetrics::decode(frame)?)),
        Some(TAG_CAMERA_METRICS) => Ok(ChipWireFrame::CameraMetrics(CameraMetrics::decode(frame)?)),
        Some(TAG_VISION_METRICS) => Ok(ChipWireFrame::VisionMetrics(VisionMetrics::decode(frame)?)),
        Some(TAG_STAGE_TIMELINE) => Ok(ChipWireFrame::StageTimeline(StageTimeline::decode(frame)?)),
        Some(TAG_POSE_METRICS) => Ok(ChipWireFrame::PoseMetrics(PoseMetrics::decode(frame)?)),
        Some(TAG_CYCLE_PROFILE) => Ok(ChipWireFrame::CycleProfile(CycleProfile::decode(frame)?)),
        Some(TAG_FLOW_METRICS) => Ok(ChipWireFrame::FlowMetrics(FlowMetrics::decode(frame)?)),
        Some(TAG_DISPLAY_METRICS) => Ok(ChipWireFrame::DisplayMetrics(DisplayMetrics::decode(
            frame,
        )?)),
        Some(TAG_STEREO_METRICS) => Ok(ChipWireFrame::StereoMetrics(StereoMetrics::decode(frame)?)),
        Some(TAG_COLOR_BLOB_METRICS) => Ok(ChipWireFrame::ColorBlobMetrics(
            ColorBlobMetrics::decode(frame)?,
        )),
        Some(TAG_VO_METRICS) => Ok(ChipWireFrame::VisualOdometryMetrics(
            VisualOdometryMetrics::decode(frame)?,
        )),
        Some(TAG_CAMERA_3A_METRICS) => Ok(ChipWireFrame::Camera3aMetrics(Camera3aMetrics::decode(
            frame,
        )?)),
        Some(TAG_MULTI_TAG_POSE) => Ok(ChipWireFrame::MultiTagPoseMetrics(
            MultiTagPoseMetrics::decode(frame)?,
        )),
        Some(TAG_SAFETY_WATCHDOG) => Ok(ChipWireFrame::SafetyWatchdogMetrics(
            SafetyWatchdogMetrics::decode(frame)?,
        )),
        Some(TAG_POWER_BUDGET) => Ok(ChipWireFrame::PowerBudgetMetrics(
            PowerBudgetMetrics::decode(frame)?,
        )),
        _ => Err(ParamError::Malformed),
    }
}

/// Dispatches any versioned chip binary wire frame (`0x01..=0x1A`), resolving parameter ids against
/// `names`.
pub fn decode_chip_frame_named<'a>(
    names: &'a [&str],
    frame: &[u8],
) -> Result<NamedChipWireFrame<'a>, ParamError> {
    match frame.first().copied() {
        Some(TAG_STAGE_METRICS) => Ok(NamedChipWireFrame::StageMetrics(decode_stage_metrics(
            frame,
        )?)),
        Some(TAG_PIPELINE_BUDGET) => Ok(NamedChipWireFrame::PipelineBudget(
            decode_pipeline_budget(frame)?,
        )),
        Some(TAG_PARAM_SNAPSHOT) => {
            let decoded = decode_param_frame(names, frame)?;
            Ok(NamedChipWireFrame::ParamSnapshot(decoded.entries))
        }
        Some(TAG_PARAM_PATCH) => {
            let decoded = decode_param_frame(names, frame)?;
            Ok(NamedChipWireFrame::ParamPatch(decoded.entries))
        }
        Some(TAG_DEVICE_STATS) => Ok(NamedChipWireFrame::DeviceStats(DeviceStats::decode(frame)?)),
        Some(TAG_FAULT_LOG) => Ok(NamedChipWireFrame::FaultLog(decode_fault_log(frame)?)),
        Some(TAG_SYSTEM_METRICS) => Ok(NamedChipWireFrame::SystemMetrics(SystemMetrics::decode(
            frame,
        )?)),
        Some(TAG_STREAM_INFO) => Ok(NamedChipWireFrame::StreamInfo(StreamInfo::decode(frame)?)),
        Some(TAG_POWER_METRICS) => Ok(NamedChipWireFrame::PowerMetrics(PowerMetrics::decode(
            frame,
        )?)),
        Some(TAG_LINK_METRICS) => Ok(NamedChipWireFrame::LinkMetrics(LinkMetrics::decode(frame)?)),
        Some(TAG_SENSOR_METRICS) => Ok(NamedChipWireFrame::SensorMetrics(SensorMetrics::decode(
            frame,
        )?)),
        Some(TAG_BOOT_METRICS) => Ok(NamedChipWireFrame::BootMetrics(BootMetrics::decode(frame)?)),
        Some(TAG_CAMERA_METRICS) => Ok(NamedChipWireFrame::CameraMetrics(CameraMetrics::decode(
            frame,
        )?)),
        Some(TAG_VISION_METRICS) => Ok(NamedChipWireFrame::VisionMetrics(VisionMetrics::decode(
            frame,
        )?)),
        Some(TAG_STAGE_TIMELINE) => Ok(NamedChipWireFrame::StageTimeline(StageTimeline::decode(
            frame,
        )?)),
        Some(TAG_POSE_METRICS) => Ok(NamedChipWireFrame::PoseMetrics(PoseMetrics::decode(frame)?)),
        Some(TAG_CYCLE_PROFILE) => Ok(NamedChipWireFrame::CycleProfile(CycleProfile::decode(
            frame,
        )?)),
        Some(TAG_FLOW_METRICS) => Ok(NamedChipWireFrame::FlowMetrics(FlowMetrics::decode(frame)?)),
        Some(TAG_DISPLAY_METRICS) => Ok(NamedChipWireFrame::DisplayMetrics(
            DisplayMetrics::decode(frame)?,
        )),
        Some(TAG_STEREO_METRICS) => Ok(NamedChipWireFrame::StereoMetrics(StereoMetrics::decode(
            frame,
        )?)),
        Some(TAG_COLOR_BLOB_METRICS) => Ok(NamedChipWireFrame::ColorBlobMetrics(
            ColorBlobMetrics::decode(frame)?,
        )),
        Some(TAG_VO_METRICS) => Ok(NamedChipWireFrame::VisualOdometryMetrics(
            VisualOdometryMetrics::decode(frame)?,
        )),
        Some(TAG_CAMERA_3A_METRICS) => Ok(NamedChipWireFrame::Camera3aMetrics(
            Camera3aMetrics::decode(frame)?,
        )),
        Some(TAG_MULTI_TAG_POSE) => Ok(NamedChipWireFrame::MultiTagPoseMetrics(
            MultiTagPoseMetrics::decode(frame)?,
        )),
        Some(TAG_SAFETY_WATCHDOG) => Ok(NamedChipWireFrame::SafetyWatchdogMetrics(
            SafetyWatchdogMetrics::decode(frame)?,
        )),
        Some(TAG_POWER_BUDGET) => Ok(NamedChipWireFrame::PowerBudgetMetrics(
            PowerBudgetMetrics::decode(frame)?,
        )),
        _ => Err(ParamError::Malformed),
    }
}
