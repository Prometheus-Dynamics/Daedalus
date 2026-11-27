//! A PC-side [`LoadedHost`] graph ingesting typed single-plane pixel buffers (`R8`, `RGB565-BE`,
//! `RGB565-LE`) via `Host::feed_typed`, stepping a two-node analysis pipeline, and draining `Copy`
//! [`FrameStats`] via `Host::take_copy`.
//!
//! ```text
//! host.frame (frames:buffer) --> analyze(threshold) --> track(state) --> host.stats (frames:stats)
//! ```

#![forbid(unsafe_code)]

use std::sync::Arc;

use daedalus::layers::graph::Lit;
use daedalus::prelude::*;
use daedalus_cpu::CpuBackend;

/// Single-plane pixel byte layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[type_key("frames:pixel_format")]
pub enum PixelFormat {
    /// 8-bit grayscale (`1` byte per pixel, FourCC `R8  `).
    R8,
    /// 16-bit RGB565 big-endian (`2` bytes per pixel, FourCC `RGBR`).
    Rgb565Be,
    /// 16-bit RGB565 little-endian (`2` bytes per pixel, FourCC `RGBP`).
    Rgb565Le,
}

impl PixelFormat {
    pub const fn bytes_per_pixel(self) -> u32 {
        match self {
            PixelFormat::R8 => 1,
            PixelFormat::Rgb565Be | PixelFormat::Rgb565Le => 2,
        }
    }
}

/// Owned single-plane frame buffer handed into a host graph via `Host::feed_typed`.
///
/// Mirrors the geometry of a single-plane frame lease (`width`, `height`, `stride`, `format`,
/// `seq`, `bytes`) so a transport receiver can wrap incoming bytes in `Arc<FrameBuf>` directly.
#[derive(Clone, Debug, PartialEq, Eq, Type)]
#[type_key("frames:buffer")]
pub struct FrameBuf {
    pub width: u32,
    pub height: u32,
    pub stride: u32,
    pub format: PixelFormat,
    pub seq: u64,
    pub bytes: Vec<u8>,
}

impl FrameBuf {
    /// Tightly packed `R8` grayscale buffer.
    pub fn r8(width: u32, height: u32, seq: u64, bytes: Vec<u8>) -> Self {
        Self {
            width,
            height,
            stride: width,
            format: PixelFormat::R8,
            seq,
            bytes,
        }
    }

    /// Tightly packed 16-bit RGB565 big-endian buffer (`RGBR`).
    pub fn rgb565_be(width: u32, height: u32, seq: u64, bytes: Vec<u8>) -> Self {
        Self {
            width,
            height,
            stride: width * 2,
            format: PixelFormat::Rgb565Be,
            seq,
            bytes,
        }
    }

    /// Tightly packed 16-bit RGB565 little-endian buffer (`RGBP`).
    pub fn rgb565_le(width: u32, height: u32, seq: u64, bytes: Vec<u8>) -> Self {
        Self {
            width,
            height,
            stride: width * 2,
            format: PixelFormat::Rgb565Le,
            seq,
            bytes,
        }
    }
}

/// Per-frame luma and threshold summary drained via `Host::take_copy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[type_key("frames:stats")]
pub struct FrameStats {
    pub seq: u64,
    pub frame_count: u64,
    pub pixels: u32,
    pub above_threshold: u32,
    pub mean_luma: u8,
    pub min_luma: u8,
    pub max_luma: u8,
}

fn rgb565_luma(raw: u16) -> u8 {
    let r5 = ((raw >> 11) & 0x1f) as u32;
    let g6 = ((raw >> 5) & 0x3f) as u32;
    let b5 = (raw & 0x1f) as u32;
    let r8 = (r5 << 3) | (r5 >> 2);
    let g8 = (g6 << 2) | (g6 >> 4);
    let b8 = (b5 << 3) | (b5 >> 2);
    ((77 * r8 + 150 * g8 + 29 * b8) >> 8) as u8
}

/// Computes luma min/max/mean and threshold-exceeding pixel count over `R8` or `RGB565` rows.
#[node(id = "frames.luma_stats", inputs(frame, threshold), outputs(stats))]
pub fn luma_stats(frame: &FrameBuf, threshold: u8) -> FrameStats {
    let bpp = frame.format.bytes_per_pixel() as usize;
    let width = frame.width as usize;
    let height = frame.height as usize;
    let stride = frame.stride as usize;
    let row_bytes = width.saturating_mul(bpp);

    if width == 0 || height == 0 || stride < row_bytes {
        return FrameStats {
            seq: frame.seq,
            frame_count: 0,
            pixels: 0,
            above_threshold: 0,
            mean_luma: 0,
            min_luma: 0,
            max_luma: 0,
        };
    }

    let mut pixels = 0u32;
    let mut above = 0u32;
    let mut sum = 0u64;
    let mut min_luma = u8::MAX;
    let mut max_luma = 0u8;

    for y in 0..height {
        let start = y.saturating_mul(stride);
        let Some(row) = frame.bytes.get(start..start + row_bytes) else {
            break;
        };
        match frame.format {
            PixelFormat::R8 => {
                for &luma in row {
                    pixels += 1;
                    sum += u64::from(luma);
                    min_luma = min_luma.min(luma);
                    max_luma = max_luma.max(luma);
                    if luma >= threshold {
                        above += 1;
                    }
                }
            }
            PixelFormat::Rgb565Be => {
                for &pair in row.as_chunks::<2>().0 {
                    let luma = rgb565_luma(u16::from_be_bytes(pair));
                    pixels += 1;
                    sum += u64::from(luma);
                    min_luma = min_luma.min(luma);
                    max_luma = max_luma.max(luma);
                    if luma >= threshold {
                        above += 1;
                    }
                }
            }
            PixelFormat::Rgb565Le => {
                for &pair in row.as_chunks::<2>().0 {
                    let luma = rgb565_luma(u16::from_le_bytes(pair));
                    pixels += 1;
                    sum += u64::from(luma);
                    min_luma = min_luma.min(luma);
                    max_luma = max_luma.max(luma);
                    if luma >= threshold {
                        above += 1;
                    }
                }
            }
        }
    }

    if pixels == 0 {
        min_luma = 0;
    }
    let mean_luma = if pixels == 0 {
        0
    } else {
        (sum / u64::from(pixels)) as u8
    };

    FrameStats {
        seq: frame.seq,
        frame_count: 0,
        pixels,
        above_threshold: above,
        mean_luma,
        min_luma,
        max_luma,
    }
}

/// Running frame counter kept inside the `track` node's state across ticks.
#[derive(Default)]
pub struct FrameCounter(u64);

/// Stamps each frame summary with the running count of frames processed by this host.
#[node(id = "frames.track", inputs(stats), outputs(out), state(FrameCounter))]
pub fn track(stats: &FrameStats, state: &mut FrameCounter) -> FrameStats {
    state.0 += 1;
    FrameStats {
        frame_count: state.0,
        ..*stats
    }
}

/// All nodes registered by this host graph.
pub const NODES: [&NodeRecord; 2] = [&LUMA_STATS_NODE, &TRACK_NODE];

const GRAPH_JSON: &str = r#"{
  "format": "daedalus.graph",
  "schema_version": 1,
  "graph": {
    "nodes": [
      {
        "id": "host",
        "kind": "host_bridge",
        "label": "io",
        "port_types": {
          "frame": "frames:buffer",
          "stats": "frames:stats"
        }
      },
      {
        "id": "frames.luma_stats",
        "label": "analyze",
        "consts": {
          "threshold": { "type": "int", "value": 128 }
        }
      },
      {
        "id": "frames.track",
        "label": "track"
      }
    ],
    "edges": [
      { "from": { "node": 0, "port": "frame" }, "to": { "node": 1, "port": "frame" } },
      { "from": { "node": 1, "port": "stats" }, "to": { "node": 2, "port": "stats" } },
      { "from": { "node": 2, "port": "out" }, "to": { "node": 0, "port": "stats" } }
    ]
  }
}"#;

/// Plans and loads the frame-analysis graph into a [`LoadedHost`].
pub fn load() -> LoadedHost {
    let graph = GraphDoc::parse(GRAPH_JSON).expect("graph parses").graph;
    let mut registry = Registry::new();
    registry.register_all(&NODES).expect("nodes register");
    let planned = plan(&graph, &registry, &[&CpuBackend], &Config::default()).expect("graph plans");
    LoadedHost::load(planned, LoadOptions::default()).expect("plan loads")
}

/// Feeds one typed frame buffer, ticks the host once, and drains the `Copy` [`FrameStats`] output.
pub fn push_frame(host: &mut LoadedHost, frame: Arc<FrameBuf>) -> Option<FrameStats> {
    let io = host.host();
    io.feed_typed("frame", frame).expect("feed typed frame");
    io.step().expect("step host");
    io.take_copy::<FrameStats>("stats")
        .expect("take copy stats")
}

/// Updates the `analyze.threshold` constant between ticks without reloading the graph.
pub fn set_threshold(host: &mut LoadedHost, threshold: u8) {
    host.patch_const("analyze", "threshold", Lit::Int(i64::from(threshold)))
        .expect("patch threshold const");
}
