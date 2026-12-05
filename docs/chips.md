# Daedalus on a chip

A graph can run on a microcontroller with no heap. You plan it on your computer, and the plan is written out as a Rust module that calls your node functions directly. The firmware compiles that module and has no planner in it.

## Workflow

1. Write nodes with `#[node]` in a `#![no_std]` crate. Depend on `daedalus-cpu-author` with `default-features = false`.
2. Describe the graph in a `graph.json`, with a `host_bridge` node for the values your firmware pushes and pops.
3. On your computer, plan it with `Form::Source` and `SourceBackend`, and check the output in. [`examples/chip_blink`](../examples/chip_blink) does this in `nodes/examples/generate.rs`, and `tests/generated.rs` fails if the file goes stale.
4. In the firmware, `include!` the module and use its `Graph`:

```rust
static mut GRAPH: Graph = Graph::new();   // inside #[entry]
graph.push_sample(raw)?;
graph.tick_at(now)?;
let led = graph.pop_led();
```

Each host input is a `push_<port>`, each host output a `pop_<port>`. `tick_at` runs every node once in order. `tick()` is the same with the time at zero, and `tick_with(&clock)` reads a `chip::Clock`.

`Graph::new()` is a `const fn`, so the whole graph, its queues and its node state, can sit in a `static` with no setup.

## What runs when

Every edge gets one fixed-size queue, or a local variable where two nodes always run one after the other.

| Edge policy | Queue |
| --- | --- |
| FIFO | `Config.fifo_capacity` slots (default 4), and a full queue is an error |
| `latest_only` | 1 slot, newest wins |
| `bounded` | its capacity, with its overflow rule |
| `per_tick` | refused by name: a chip's queue keeps a value until it is read |

A node waits for its required inputs. If one is missing, it doesn't run this tick. A node that fails, or a queue with the error policy that fills up, stops the tick and returns a `ChipError`. `NODE_IDS` and `EDGES` turn the numbers in it into names.

## Changing constants while running

Mark constants in the node's metadata, under `daedalus.chip.params`: either a list of input names, or a struct from input name to `[min, max]`, or to unit for the type's full range. Each marked input must be a scalar constant inside its range.

The generated module then has one field per parameter, a `set_<name>` for each, `PARAM_NAMES`, `PARAMS` and `impl Tunable`. A parameter is named `<label>.<input>`, or `<node id>.<input>` if the node has no label. Ids follow run order, then input order. A new value is used from the next tick. The firmware needs the `chip-params` feature of `daedalus-cpu`.

A blob graph can be changed the same way: `Interpreter` implements `Tunable`.

A host sends a 3 to 14 byte message. `daedalus_cpu::param_host::encode_update` writes it from the module's `PARAM_NAMES` and `PARAMS`, with the checks the chip will apply, and the chip calls `apply_update`. `threshold.on = 2.5` as id 1 is `01 09 00 00 20 40`.

Setting `Config.freeze_params` turns every marker back into a plain constant, and gives the same module as a graph with no markers. Without the `f64` feature, no `f64` arithmetic is linked: an `f64` value sent to an `f32` parameter still converts, in integer arithmetic.

## One set of nodes for a host and a chip

A `#[node]` needs nothing to run on both. `examples/chip_shared` declares its nodes once, and the same records go into a host's registry, the generated module and a chip's stored plans. Only the `host` feature adds the facade, for tests, so a chip build doesn't pull it.

## Rules

Each is refused when the graph is planned, with the node, port or type named. Each is a rule of
the form, not a missing feature:

- Port values must be `Copy`. Values live in the fixed queues of a `static` graph, are copied into
  each node that reads them, and are never dropped. That is sound for a `Copy` value only: one
  that owned memory would need an allocator to clone it for a second reader and drop glue to free
  it, and a chip build has neither.
- Node state must be `Default`. `Graph::new()` is a `const fn`, so the graph can sit in a `static`
  with no setup, and state isn't built there. It is made the first time the node runs, from
  `Default`, since nothing else is there to build it from on a chip.
- A module holds one connected graph. Parts with no edge between them have no order to run in,
  and may want different rates: plan each part as its own module, with its own `tick`.
- Two host ports whose names become the same Rust identifier are refused by name. The names are
  the module's API (`push_<port>`, `pop_<port>`), and renaming one quietly would hide which port
  a call reaches.

## On a board

`examples/chip_board` runs the blink graph on a Raspberry Pi Pico in all three modes, reading ADC0 and driving the LED, and reports tick times and stack depth over defmt-RTT. `tests/host.rs` runs the same loop with a mock board. It will not be run on a real board: there is no RP2040 board, as `testing/board-runs/D12.md` records.

## Measurements

Every figure here is from `scripts/ci.d/chip.sh`, on the commit and toolchain in
[`testing/board-runs/F1.md`](../testing/board-runs/F1.md). Nothing here was measured on a board.

Five-node blink graph, profile `chip`:

| Target | Flash | RAM |
| --- | --- | --- |
| `thumbv7em-none-eabihf` | 2128 B | 112 B |
| `thumbv6m-none-eabi` | 2664 B | 112 B |

Budget: 12 KiB flash, 584 B RAM. The figures are pinned exactly, so a change that moves them has to say so in the same commit.

The blink graph in its three modes, in bytes:

| Mode (binary) | `thumbv7em-none-eabihf` flash | `thumbv6m-none-eabi` flash | RAM | Budget |
| --- | --- | --- | --- | --- |
| Compiled (`daedalus-chip-blink`) | 2128 | 2664 | 112 | 12 KiB, 584 B, pinned exactly |
| Tunable, 4 parameters (`-tunable`) | 4368 | 5596 | 128 | 6 KiB, 512 B |
| Stored plans, a 7-node library and two plans (`-loaded`) | 16112 | 17640 | 576 | 17.5 KiB, 584 B |

The runner's RAM is zeroed memory, so it takes no flash.

The Pico firmware, with all three modes, the HAL and defmt, is 19128 B flash and 1928 B RAM. Budget: 20 KiB, 2 KiB.

## Telemetry

Beside the graph, the `chip` feature has what a board reports about itself. None of it needs a
heap, and none of it is a value a graph carries.

- **Records.** `ChipTelemetry<STAGES, FAULTS>` gathers a firmware's figures: per-stage timings
  with average, P50, P90, P99 and maximum (`LatencyHist`, `RollingLatencyHist`, `LogLinearHist`),
  the frame rate, the load of each core, memory, power, link and boot figures, a fault log, and
  the records a vision board fills (its sensor and exposure, display, flow, pose and tag
  figures). Each record is fixed-size and little-endian with a tag of its own, and a firmware
  frames the ones it has onto its link. Percentiles are clamped so that P50 ≤ P90 ≤ P99 ≤ max.
- **Monitors.** The `Mcu*` types (`chip::mcu_monitors` lists them) are trackers and controllers
  a firmware calls once a cycle: stage and frame budgets, pacing, health roll-ups, watchdogs,
  thermal and power governors, calibration and update guards, and the 48 to 64 byte receipts and
  beacons that sum them up, each with a CRC-32C. A monitor is arithmetic over what it is handed:
  it reads no register and opens no device.
- **On the computer.** `daedalus_cpu::param_host::decode_chip_frame` reads a frame back.
  `FleetTelemetry` keeps the latest of each board by its device id, and `FleetLog` records and
  replays a session as JSON lines, from a serial capture too. From those come a status table, a
  bench table and its diff against a baseline, alerts against thresholds, CSV, JSON, OpenMetrics
  text, a one-file HTML report and timeline, and `FleetWebServer`: a small HTTP server with a
  live page (`/`), `/api/status`, `/metrics` and `/events`. It binds the loopback address unless
  it is given another.

[`examples/chip_tilt`](../examples/chip_tilt) is a firmware pipeline that fills the records.
