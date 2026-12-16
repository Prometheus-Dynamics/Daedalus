//! A host [`LoadedHost`] graph ingesting typed strided byte buffers (`U8`, `U16Be`, `U16Le`) via
//! `Host::feed_typed`, stepping a two-node analysis pipeline, and draining `Copy` [`BufferStats`]
//! via `Host::take_copy`.
//!
//! ```text
//! host.batch (buffers:strided) --> analyze(threshold) --> track(state) --> host.stats (buffers:stats)
//! ```

#![forbid(unsafe_code)]

use std::sync::Arc;

use daedalus::layers::graph::Lit;
use daedalus::prelude::*;
use daedalus_cpu::CpuBackend;

/// Element byte layout inside a strided 2-D sample buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[type_key("buffers:byte_layout")]
pub enum ByteLayout {
    /// Unsigned 8-bit elements (`1` byte per element).
    U8,
    /// Unsigned 16-bit big-endian elements (`2` bytes per element; high byte drives summary).
    U16Be,
    /// Unsigned 16-bit little-endian elements (`2` bytes per element; high byte drives summary).
    U16Le,
}

impl ByteLayout {
    pub const fn bytes_per_elem(self) -> u32 {
        match self {
            ByteLayout::U8 => 1,
            ByteLayout::U16Be | ByteLayout::U16Le => 2,
        }
    }
}

/// Owned strided byte buffer handed into a host graph via `Host::feed_typed`.
#[derive(Clone, Debug, PartialEq, Eq, Type)]
#[type_key("buffers:strided")]
pub struct SampleBuf {
    pub cols: u32,
    pub rows: u32,
    pub stride: u32,
    pub layout: ByteLayout,
    pub seq: u64,
    pub bytes: Vec<u8>,
}

impl SampleBuf {
    /// Tightly packed `U8` buffer.
    pub fn u8(cols: u32, rows: u32, seq: u64, bytes: Vec<u8>) -> Self {
        Self {
            cols,
            rows,
            stride: cols,
            layout: ByteLayout::U8,
            seq,
            bytes,
        }
    }

    /// Tightly packed 16-bit big-endian buffer.
    pub fn u16_be(cols: u32, rows: u32, seq: u64, bytes: Vec<u8>) -> Self {
        Self {
            cols,
            rows,
            stride: cols * 2,
            layout: ByteLayout::U16Be,
            seq,
            bytes,
        }
    }

    /// Tightly packed 16-bit little-endian buffer.
    pub fn u16_le(cols: u32, rows: u32, seq: u64, bytes: Vec<u8>) -> Self {
        Self {
            cols,
            rows,
            stride: cols * 2,
            layout: ByteLayout::U16Le,
            seq,
            bytes,
        }
    }
}

/// Per-batch summary drained via `Host::take_copy` (mean + peak + threshold count).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[type_key("buffers:stats")]
pub struct BufferStats {
    pub seq: u64,
    pub batch_count: u64,
    pub elements: u32,
    pub above_threshold: u32,
    pub mean_value: u8,
    pub max_value: u8,
}

/// Computes mean, max, and threshold-exceeding element count over `U8` or `U16` strided rows.
#[node(id = "buffers.summarize", inputs(batch, threshold), outputs(stats))]
pub fn summarize(batch: &SampleBuf, threshold: u8) -> BufferStats {
    let bpe = batch.layout.bytes_per_elem() as usize;
    let cols = batch.cols as usize;
    let rows = batch.rows as usize;
    let stride = batch.stride as usize;
    let row_bytes = cols.saturating_mul(bpe);

    if cols == 0 || rows == 0 || stride < row_bytes {
        return BufferStats {
            seq: batch.seq,
            batch_count: 0,
            elements: 0,
            above_threshold: 0,
            mean_value: 0,
            max_value: 0,
        };
    }

    let mut elements = 0u32;
    let mut above = 0u32;
    let mut sum = 0u64;
    let mut max_value = 0u8;

    for y in 0..rows {
        let start = y.saturating_mul(stride);
        let Some(row) = batch.bytes.get(start..start + row_bytes) else {
            break;
        };
        match batch.layout {
            ByteLayout::U8 => {
                for &val in row {
                    elements += 1;
                    sum += u64::from(val);
                    max_value = max_value.max(val);
                    if val >= threshold {
                        above += 1;
                    }
                }
            }
            ByteLayout::U16Be => {
                for &pair in row.as_chunks::<2>().0 {
                    let val = (u16::from_be_bytes(pair) >> 8) as u8;
                    elements += 1;
                    sum += u64::from(val);
                    max_value = max_value.max(val);
                    if val >= threshold {
                        above += 1;
                    }
                }
            }
            ByteLayout::U16Le => {
                for &pair in row.as_chunks::<2>().0 {
                    let val = (u16::from_le_bytes(pair) >> 8) as u8;
                    elements += 1;
                    sum += u64::from(val);
                    max_value = max_value.max(val);
                    if val >= threshold {
                        above += 1;
                    }
                }
            }
        }
    }

    let mean_value = if elements == 0 {
        0
    } else {
        (sum / u64::from(elements)) as u8
    };

    BufferStats {
        seq: batch.seq,
        batch_count: 0,
        elements,
        above_threshold: above,
        mean_value,
        max_value,
    }
}

/// Running batch counter kept inside the `track` node's state across ticks.
#[derive(Default)]
pub struct BatchCounter(u64);

/// Stamps each summary with the running count of batches processed by this host.
#[node(id = "buffers.track", inputs(stats), outputs(out), state(BatchCounter))]
pub fn track(stats: &BufferStats, state: &mut BatchCounter) -> BufferStats {
    state.0 += 1;
    BufferStats {
        batch_count: state.0,
        ..*stats
    }
}

/// All nodes registered by this host graph.
pub const NODES: [&NodeRecord; 2] = [&SUMMARIZE_NODE, &TRACK_NODE];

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
          "batch": "buffers:strided",
          "stats": "buffers:stats"
        }
      },
      {
        "id": "buffers.summarize",
        "label": "analyze",
        "consts": {
          "threshold": { "type": "int", "value": 128 }
        }
      },
      {
        "id": "buffers.track",
        "label": "track"
      }
    ],
    "edges": [
      { "from": { "node": 0, "port": "batch" }, "to": { "node": 1, "port": "batch" } },
      { "from": { "node": 1, "port": "stats" }, "to": { "node": 2, "port": "stats" } },
      { "from": { "node": 2, "port": "out" }, "to": { "node": 0, "port": "stats" } }
    ]
  }
}"#;

/// Plans and loads the sample-buffer analysis graph into a [`LoadedHost`].
pub fn load() -> LoadedHost {
    let graph = GraphDoc::parse(GRAPH_JSON).expect("graph parses").graph;
    let mut registry = Registry::new();
    registry.register_all(&NODES).expect("nodes register");
    let planned = plan(&graph, &registry, &[&CpuBackend], &Config::default()).expect("graph plans");
    LoadedHost::load(planned, LoadOptions::default()).expect("plan loads")
}

/// Feeds one typed buffer, ticks the host once, and drains the `Copy` [`BufferStats`] output.
pub fn push_batch(host: &mut LoadedHost, batch: Arc<SampleBuf>) -> Option<BufferStats> {
    let io = host.host();
    io.feed_typed("batch", batch).expect("feed typed batch");
    io.step().expect("step host");
    io.take_copy::<BufferStats>("stats")
        .expect("take copy stats")
}

/// Updates the `analyze.threshold` constant between ticks without reloading the graph.
pub fn set_threshold(host: &mut LoadedHost, threshold: u8) {
    host.patch_const("analyze", "threshold", Lit::Int(i64::from(threshold)))
        .expect("patch threshold const");
}
