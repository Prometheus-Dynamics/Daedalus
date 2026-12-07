# TODO

Every planned PR into `next`. `python3 scripts/pr-status.py` shows the live state; a merged PR is one whose `pr/<id>` branch merged. Briefs are in [`docs/prs/`](docs/prs/). PRs don't edit this file.

## A. Foundation

The core with nothing running yet. A3 to A9 are the shared interfaces everyone builds on, so they land first.

- [x] [A1](docs/prs/A1.md) Clean slate and skeleton (wave 1; needs nothing)
- [x] [A2](docs/prs/A2.md) Boundary checks in the gate (wave 2; needs A1)
- [x] [A3](docs/prs/A3.md) daedalus-abi: Step, StepEnd, Slots, StepCx, Fence, Status, handshake, layout hash (wave 2; needs A1)
- [x] [A4](docs/prs/A4.md) daedalus-types: type keys, type expressions, ids, errors (wave 2; needs A1)
- [x] [A5](docs/prs/A5.md) daedalus-value: value, memory space, owner, slots, inline small values, recycle pool (wave 3; needs A3, A4)
- [x] [A6](docs/prs/A6.md) daedalus-graph: graph model, JSON format, schema, groups (wave 3; needs A4)
- [x] [A7](docs/prs/A7.md) daedalus-backend: the Backend trait, Offer, Region, Compiled, Refusal, MemorySpace, Transfer (wave 4; needs A5, A6)
- [x] [A8](docs/prs/A8.md) daedalus-registry: records, joining bodies, conversions, capabilities (wave 5; needs A7)
- [x] [A9](docs/prs/A9.md) #[node] macro and the authoring-crate contract (wave 6; needs A8)
- [x] [A10](docs/prs/A10.md) daedalus-plan: step list format and Blob encoding (wave 4; needs A3, A5)
- [x] [A11](docs/prs/A11.md) backends/sim: fake backend with two memory spaces, transfers, merging, refusal (wave 5; needs A7)
- [x] [A12](docs/prs/A12.md) Backend conformance suite in testing/crates (wave 6; needs A11)
- [x] [A13](docs/prs/A13.md) Derive macros: NodeConfig and Type (new in this group) (wave 7; needs A4, A8, A9)
- [x] [A14](docs/prs/A14.md) Foreign values: owner and layout hash (wave 4; needs A5)
- [x] [A15](docs/prs/A15.md) #[transfer]: a memory handler in one function (wave 7; needs A7, A9)

## B. Planner

Solve the graph, ask the backends, assign, compile, stitch. It runs on a host or in `build.rs`, and may allocate.

- [x] [B1](docs/prs/B1.md) Solve: expand groups, defaults, hydrate (wave 6; needs A8)
- [x] [B2](docs/prs/B2.md) Solve: ports, typecheck (wave 7; needs B1)
- [x] [B3](docs/prs/B3.md) Solve: const inputs and config (wave 8; needs B2)
- [x] [B4](docs/prs/B4.md) Solve: conversions, exclusive access, host input policy (wave 8; needs B2)
- [x] [B5](docs/prs/B5.md) Solve: rewrite hook (formerly lowerings) (wave 7; needs B1)
- [x] [B6](docs/prs/B6.md) Solve: order, rates, sync groups (wave 9; needs B2, B4)
- [x] [B7](docs/prs/B7.md) Assignment: offers, forced placement, fewest crossings, priority (wave 10; needs A11, B6)
- [x] [B8](docs/prs/B8.md) Regions: formation, rules, compile, refusal round (wave 11; needs B7)
- [x] [B9](docs/prs/B9.md) Stitch: memory spaces, transfers, fences, slots, step list (wave 12; needs A10, B8)
- [x] [B10](docs/prs/B10.md) Control regions: if, for-each, until (wave 13; needs A6, B9)
- [x] [B11](docs/prs/B11.md) Lint, diagnostics, explain a plan (wave 13; needs B9)
- [x] [B12](docs/prs/B12.md) Plan hashing, plan cache, schema drift guard (wave 13; needs B9)
- [x] [B13](docs/prs/B13.md) Planner public API and forms: plan, form, write (wave 13; needs B9)
- [x] [B14](docs/prs/B14.md) Graph patches and port refresh (wave 6; needs A8)
- [x] [B15](docs/prs/B15.md) Shared upstream across graphs (wave 6; needs A8)

## C. Runner and Host

Walk the step list with no heap, and the Host around it: feed, step, take, reload.

- [x] [C1](docs/prs/C1.md) Serial runner: tick loop, dirty bits, slots, no heap (wave 5; needs A3, A5, A10; board run)
- [x] [C2](docs/prs/C2.md) Fences and pending steps (wave 6; needs A3, C1)
- [x] [C3](docs/prs/C3.md) Host IO: feed, step, take (wave 6; needs A4, C1; board run)
- [x] [C4](docs/prs/C4.md) Joins and fire policies: required inputs, fire all, held inputs, fan-in (wave 7; needs A10, C3)
- [x] [C5](docs/prs/C5.md) Failure rule: backoff, containment, opt-in auto-off, manual off (wave 6; needs A8, C1)
- [x] [C6](docs/prs/C6.md) Parallel lanes (std, threads) (wave 7; needs A10, C2)
- [x] [C7](docs/prs/C7.md) Cooperative cancellation and node progress (wave 7; needs C2)
- [x] [C8](docs/prs/C8.md) Output reuse for pure nodes (wave 7; needs A5, A9, C3)
- [x] [C9](docs/prs/C9.md) State slots and config cache (wave 6; needs A8, C1)
- [x] [C10](docs/prs/C10.md) Host: load, start, reload with state carried or reported (wave 14; needs B13, C3, C9)
- [x] [C11](docs/prs/C11.md) Telemetry and metrics (wave 6; needs C1)
- [x] [C12](docs/prs/C12.md) Fault reports and manual unmerged mode (wave 12; needs B8, C5)
- [x] [C13](docs/prs/C13.md) Async nodes and streams (wave 7; needs C2, C3)
- [x] [C14](docs/prs/C14.md) The daedalus facade crate (wave 15; needs A9, C10)
- [x] [C15](docs/prs/C15.md) Edge queues: pressure and freshness policies (wave 7; needs A5, C3)
- [x] [C16](docs/prs/C16.md) Blocking backpressure and strategy overrides (wave 8; needs C15)
- [x] [C17](docs/prs/C17.md) Sync groups for multi-input feeds (wave 8; needs C3, C4)
- [x] [C18](docs/prs/C18.md) Activity masks for skipping steps (wave 6; needs C1)
- [x] [C20](docs/prs/C20.md) Host waits, inbound readiness and drive loops (wave 7; needs C3)
- [x] [C21](docs/prs/C21.md) Execution domain: linked graphs ticked together (wave 15; needs C3, C10)
- [x] [C22](docs/prs/C22.md) Payload inspection and value serializers (wave 7; needs A4, C3)
- [x] [C23](docs/prs/C23.md) Host introspection, const patches and node control (wave 15; needs C9, C10)
- [x] [C24](docs/prs/C24.md) tick-path overhead probe, diagnostics JSON and allocation probe (wave 7; needs C3, C11; board run)

## D. CPU backend and chips

The first backend, merging, the Blob and Source forms, chips, the kernels, wasm and Windows.

- [x] [D0](docs/prs/D0.md) Per-step cells: a step sees its own inputs then outputs (needs B9, B10, C1)
- [x] [D1](docs/prs/D1.md) CPU backend: Steps form for #[node] functions (wave 14; needs A9, B13, C1)
- [x] [D2](docs/prs/D2.md) CPU merging: a region's nodes run as direct calls (wave 15; needs B8, D1; board run)
- [x] [D3](docs/prs/D3.md) Blob form and its small runner (wave 15; needs A10, D1)
- [x] [D4](docs/prs/D4.md) Source form: generated Rust for a solved CPU region (wave 15; needs B13, D1)
- [x] [D5](docs/prs/D5.md) Chip runtime: generated firmware API, no heap, five-node budget (wave 16; needs D4)
- [x] [D6](docs/prs/D6.md) Scalars, parameters and wire encoding on a chip (wave 17; needs D5)
- [x] [D7](docs/prs/D7.md) Chip blink example: compiled, tunable, loaded and fan-in (wave 18; needs D3, D5, D6)
- [x] [D8](docs/prs/D8.md) Kernels library: float, copy and codec kernels (wave 2; needs A1)
- [x] [D9](docs/prs/D9.md) WebAssembly: embedded preset smoke modules and Node runs (wave 15; needs C10, D1)
- [x] [D10](docs/prs/D10.md) No-heap tier, cross-target CPU runs and Windows (wave 15; needs C1, C10, D1)
- [x] [D11](docs/prs/D11.md) Acceleration inventory engine (wave 2; needs A1)
- [x] [D12](docs/prs/D12.md) Chip board example: Raspberry Pi Pico (RP2040) (wave 19; needs D7; board run)
- [x] [D13](docs/prs/D13.md) Shared nodes: one #[node] for the host and the chip (wave 17; needs C14, D3, D4, D5)
- [x] [D14](docs/prs/D14.md) Acceleration matrix: generator, asm check and gate (wave 3; needs D11)

## E. GPU backend

wgpu as a backend: whole-shader nodes, shared submits, merged element-wise functions, importing external memory, and a dma-buf memory backend.

- [x] [E1](docs/prs/E1.md) wgpu context: instance, device, adapter choice, opens on request (wave 5; needs A7; board run)
- [x] [E2](docs/prs/E2.md) Buffers, textures, memory spaces, pools (wave 6; needs E1; board run)
- [x] [E3](docs/prs/E3.md) CPU-to-GPU and GPU-to-CPU transfers (wave 15; needs D1, E2; board run)
- [x] [E4](docs/prs/E4.md) Whole-shader nodes, WGSL inference, authoring crate (wave 7; needs A9, E2)
- [x] [E5](docs/prs/E5.md) Shared submit across nodes in a region (wave 12; needs B8, E4; board run)
- [x] [E6](docs/prs/E6.md) Element-wise functions merged into one shader (wave 13; needs E5, E7; board run)
- [x] [E7](docs/prs/E7.md) Your own recording code (wave 8; needs E4, E13; board run)
- [x] [E8](docs/prs/E8.md) Fences, bounded waits, uncaptured errors (wave 8; needs C2, E4; board run)
- [x] [E9](docs/prs/E9.md) dma-sys: dma-buf kernel calls in one place (wave 7; needs E2; board run)
- [x] [E10](docs/prs/E10.md) Multi-device and foreign-memory handoff (wave 16; needs E3)
- [x] [E11](docs/prs/E11.md) Device loss and the failure rule (wave 9; needs C5, E8; board run)
- [x] [E12](docs/prs/E12.md) GPU conformance on lavapipe and the GPU budgets (wave 14; needs E6; board run)
- [x] [E13](docs/prs/E13.md) Raw Vulkan boundary: backends/vk-sys (wave 6; needs E1; board run)
- [x] [E14](docs/prs/E14.md) GPU import: external memory as a sampled texture (wave 8; needs A15, E9, E13; board run)
- [x] [E15](docs/prs/E15.md) images into storage and sampled textures (wave 9; needs E14; board run)
- [x] [E17](docs/prs/E17.md) dmabuf memory backend: a memory space, a pool, no nodes (wave 8; needs A7, E9; board run)

## G. Plugins and languages

Dylib plugins carrying nodes and backends, the process backend, and an SDK per language.

- [x] [G1](docs/prs/G1.md) Worker wire protocol: framing, values, worker messages (wave 4; needs A5)
- [x] [G2](docs/prs/G2.md) Loader: dylib plugins carrying nodes and backends (wave 7; needs A3, A9; board run)
- [x] [G3](docs/prs/G3.md) Plugin-owned values, shared bytes, plain-data types and conversions (wave 8; needs A8, G2)
- [x] [G4](docs/prs/G4.md) Process backend: workers, supervision, the canonical worker fixtures (wave 7; needs A11, C2, G1; board run)
- [x] [G5](docs/prs/G5.md) Python SDK: node declarations and worker loop (Python) (wave 8; needs G4)
- [x] [G6](docs/prs/G6.md) Node SDK: node declarations and worker loop (Node) (wave 8; needs G4)
- [x] [G7](docs/prs/G7.md) Java SDK: annotated nodes and worker loop (Java) (wave 8; needs G4)
- [x] [G8](docs/prs/G8.md) C and C++ SDK: worker API, typed values, arena outputs (C and C++) (wave 8; needs G4)
- [x] [G9](docs/prs/G9.md) Rust SDK: worker serve loop, context, panic containment (wave 8; needs A9, G4)
- [x] [G10](docs/prs/G10.md) C surface: core/capi, run a graph from a shared library (wave 15; needs C10, G2)
- [x] [G11](docs/prs/G11.md) Rust host over the C surface, safe crate over a sys crate (wave 16; needs G10)
- [x] [G12](docs/prs/G12.md) Plugin worker: isolate a dylib plugin's nodes in the process backend (wave 8; needs G2, G4)

## H. Service

`daedalusd`, its protocol, its client and `daedalus-ctl`.

- [x] [H1](docs/prs/H1.md) Service wire protocol: daedalusd requests, responses, watch events (wave 5; needs A5, G1)
- [x] [H2](docs/prs/H2.md) Service client: connect, pipeline, watch, reconnect (wave 6; needs H1)
- [x] [H3](docs/prs/H3.md) Host listener: one Host, many clients, unix socket, TCP loopback and stdio (wave 15; needs C10, H1)
- [x] [H4](docs/prs/H4.md) daedalusd: the daemon binary, config, plugin loading, shutdown (wave 16; needs G2, H3)
- [x] [H5](docs/prs/H5.md) daedalus-ctl: command line client for daedalusd (wave 17; needs H2, H4)
- [x] [H6](docs/prs/H6.md) Packaging the service: unit files, socket activation, hardening (wave 17; needs H4)

## I. Proof and finish

A third-party backend that proves the interface, the budget harness, examples, documentation, and the audit that nothing was lost.

- [x] [I1](docs/prs/I1.md) A third-party NPU backend shipped as a plugin (wave 8; needs A12, G2)
- [x] [I2](docs/prs/I2.md) Budget harness: instruction counts, allocations, sections (wave 17; needs C1, D5; board run)
- [x] [I3](docs/prs/I3.md) Large-value handoff benchmark (wave 18; needs A14, I2; board run)
- [x] [I4](docs/prs/I4.md) CPU and host examples (wave 16; needs C11, C14, D1)
- [x] [I5](docs/prs/I5.md) Documentation and the doc gate (wave 16; needs C14)
- [x] [I6](docs/prs/I6.md) Capability audit against dev (wave 1; needs nothing)
- [x] [I7](docs/prs/I7.md) Finish: package surface, semver, lockfile, ready for other repositories (wave 20; needs A2, A13, B3, B5, B10, B11, B12, B14, B15, C6, C7, C8, C12, C13, C16, C17, C18, C20, C21, C22, C23, C24, D2, D9, D10, D12, D13, E10, E11, E12, E15, E17, G3, G5, G6, G7, G8, G9, G11, G12, H5, H6, I1, I3, I5, I8)
- [x] [I8](docs/prs/I8.md) GPU examples on lavapipe (wave 17; needs E3, E6, I4)
- [x] Wire decoders never panic: every read of input checked (#430); `scripts/ci.d/wire-panics.sh` in the Budgets workflow fails on a panic path in a decoder that isn't on `scripts/wire-panics.allow`. Evidence: `core/wire/tests/checked_decode.rs` is hardening, not a failing-first proof: the old code showed no panic in about 104k decodes either. The release-object check is the proof.

## J. After the plan

Runtime features on top of the landed host, runner and planner, from the 2026-11-11 agreement. Each is its own PR, in order.

- [x] [J1](docs/prs/J1.md) Retry and skip per step, read from the graph (wave 21; needs C5, C12)
- [x] [J2](docs/prs/J2.md) Fail-fast cancels the steps running beside a failed one (wave 21; needs C6, C7)
- [x] [J3](docs/prs/J3.md) Lists and structs as graph constants (wave 21; needs D1, A4)
- [x] [J4](docs/prs/J4.md) Group expansion keeps node metadata (wave 21; needs A6, B1)
- [x] [J5](docs/prs/J5.md) Progress readable during parallel runs (wave 21; needs C7, C11)
- [x] [J6](docs/prs/J6.md) A location-only dma-buf memory space, and the planner honours a port's declared memory (wave 21; needs A7, B9, E3)
- [x] [J7](docs/prs/J7.md) An optional GPU-lease hook on the wgpu backend (wave 21; needs E5)
- [x] [J8](docs/prs/J8.md) A worker's backoff is not a second fault, and its environment can be cut down (wave 22; needs G3)
- [x] [J9](docs/prs/J9.md) A panic's message is the fault's reason (wave 22; needs A3, G2, G9)
- [x] [J10](docs/prs/J10.md) A worker registers the nodes it declares (wave 22; needs G3, A8)
- [x] [J11](docs/prs/J11.md) A node declared at run time can carry code (wave 22; needs A8, D1)
- [x] [J12](docs/prs/J12.md) The plan says a value is read in place, and a refusal names both ports (wave 23; needs B9, B11, J6)

## K. Plugins as first-class nodes

Rows ruled 2026-11-21 to 2026-11-23, in working order. Each is its own PR. No briefs: the rulings are in the coordinator's messages and the PR bodies.

- [x] K1 A value between two nodes of the same plugin goes as it is (#363)
- [x] K2 A linked node's `Vec<u8>` reaches a plugin's node where it is: `plugin.bytes_from_cpu_host` (#364)
- [x] K3 Nothing the host frees, clones or drops assumes the plugin's Rust layout: a plugin-made output buffer (today an `Arc<[u8]>` released by the host's own `Arc` code) crosses as a counted C record released through the plugin, or as host memory the plugin writes into. The row lists every place the host frees, clones or drops an `Arc`, `Vec`, `Box` or `String` a plugin built. Test: a fixture plugin with a counting `#[global_allocator]` runs every output kind and the counts balance with no cross-heap free. (#412)
- [x] K4 Decodes in `explain_plan` for a plugin's units: `UnitOut` stays frozen (an array the plugin writes with its own stride); `RegionView` grows at its end with room for them, the true count written even past the room ("N more not shown"), and an older plugin reads as "none reported".
- [x] K5 A refusal of an edge that crosses a plugin's boundary names the reader: the host appends "read by <node>.<port>" to the plugin's words.
- [x] K6 An exported node port whose type has no key is refused at describe and load with a status and words, not a panic inside an `extern "C"` function that aborts the host. Failing test first.
- [x] K7 A plugin's entry carries full node declarations (labels, descriptions, units, defaults, ranges, config fields, metrics) across the one C boundary in the tagged-bytes shape, growable, with no compiler matching; config on plugin nodes folds in. Design (shape, an older plugin without it, tests) goes to the coordinator before anything is built.
- [x] K8 Values held by foreign handles across the plugin boundary: owner word 7 on a `ForeignRecord`, the room in `StepCx`, a plugin built before it refused at planning, a plugin-made handle keeping its library ([foreign-values.md](docs/foreign-values.md#across-a-plugin-boundary)).
- [x] K9 `patch_const` offered across the plugin boundary, and a plugin config's self-check (needs K7).
- [x] K10 Take a plugin out, in process and over the service.
- [x] K11 Inventory over the service, with ports: `inspect nodes`, paged by id ([host.md](docs/host.md#the-service)).

## Held and parked

- [x] Remove `daedalus_cpu::literal_bytes_kept()` (always 0 since the borrowed `Literal`).
- [x] Port rule, second PR (debt list "B15 PR B"): a constant that breaks its port's rule (min, max, odd) is refused at the plan and at a patch, a config field's too, in one set of words; `CHECKERS` run in `read_config`, at the plan and at a patch. The step stays a hint: `step` refuses nothing. The borrowed `Literal` row landed with #422. The first PR landed as #345.
- [x] Node metrics over the service, Rust half: `StartConfig` gains `node_metrics` and `overhead_window` (capped), `TelemetryInfo` gains metric rows (names, units, sum, count, max; saturating) up to a byte budget with `metrics_omitted`, the Rust client and `daedalus-ctl`. Opened by the coordinator; next after K11.
- [x] Per-tick metric values in the in-process trace: `LoadedHost::set_metric_trace`, a bounded ring of `MetricEvent { tick: u64, metric, sum_added, count_added }` (default 4,096 records, capped at `METRIC_TRACE_CAP`), drops counted; no per-tick max ([host.md](docs/host.md)).
- [x] Node metrics over the service, product half: the C client (`daedalus_client_config_t::node_metrics` / `overhead_window`), C++ wrapper, and every language driver that prints `inspect telemetry` (Rust, C/C++, Node, Java, Python) prints the metric list (`metrics=L metrics_omitted=N`), with conformance scenario `19_metrics.scn` and golden `19_metrics.out` every driver matches.
- [x] Explain concerns: `explain_plan` lists `concerns` (a round trip through planner transfers between memory spaces, with its nodes, edges and spaces; a boundary copy by a decode, with its type), each with `avoidable` set when the planner's candidates show a way round; `daedalus-ctl plan --inspect` prints them as a `concerns:` section ([plan-forms.md](docs/plan-forms.md)).
- [x] Explain concerns: `boundary_copy` also reports wire-form carriage: a value carried to or from a worker in another process (`b16_concerns`: `a_value_carried_to_a_worker_in_another_process_is_a_boundary_copy`, `the_same_graph_in_this_process_reports_no_carriage`, `a_worker_carriage_is_avoidable_when_an_in_process_candidate_exists`, `a_decoded_worker_input_is_one_copy_not_two`), and a service's host port feed or take in the daemon's plan record (`a_service_plan_names_each_host_port_value_as_a_copy_over_its_wire`, `plan_reload_patch_and_the_cache` in `core/host/tests/listen.rs`) ([plan-forms.md](docs/plan-forms.md)).
- [x] A type that refuses a copy: `Typed::COPY` and `#[type_rules(copy = "refused")]`, the registry's union and T→T check, and the planner's five copies (transfer routing, decode, exclusive take, worker, service at run start) refused as `CopyRefused`; a plugin declares its refused types in its entry (`TypeRuleC`, read as refused when unknown), an older plugin declares none and is refused at plan where a conversion would copy its value, and a spent hand-over pool faults a refused type's step ([foreign-values.md](docs/foreign-values.md), [plan-forms.md](docs/plan-forms.md), [plugins.md](docs/plugins.md)).
- [x] A key-only port inherits its type's copy rule: a port named by `type_key` alone has no rule of its own, and registering a node records the rule of each port's Rust type when it is `Typed`, under that type's key; a port naming another key than its type's is refused at registration (`RegError::PortKeyMismatch`) and at the plugin export; a plugin lists the refused key once. Evidence: `testing/crates/planner/tests/key_only_copy.rs` (`a_port_named_by_key_alone_refuses_a_copy_its_type_records`, `registering_the_reader_alone_records_the_refusal`), `core/macros/tests/typed_rules.rs` (`a_port_named_by_key_alone_records_its_typed_rule`, `an_optional_port_records_the_rule_of_its_inner_type`, `a_port_whose_type_has_no_typed_impl_records_nothing`, `a_port_naming_another_key_than_its_type_is_refused_by_name`), `testing/crates/node-plugin/tests/nodes.rs` (`a_port_named_by_key_alone_declares_its_types_refusal_in_the_entry`, `a_plugin_port_naming_another_key_than_its_type_is_refused_at_export_in_words`) ([foreign-values.md](docs/foreign-values.md#a-type-that-refuses-a-copy), [node-authoring.md](docs/node-authoring.md#ports)).

## L. 2026-12-01 to 2026-12-05

Pushed straight to `next`, with no `pr/<id>` branch and no brief: the commit is the record.

- [x] Chip telemetry and the fleet tools in `backends/cpu` (the `agy/waveshare` line, merged in `af93abfc`): telemetry records with a tag each, the `Mcu*` monitors, and on a computer `FleetTelemetry`, `FleetLog`, the reports and `FleetWebServer`; `examples/chip_tilt` and `examples/05_host_frames` ([chips.md](docs/chips.md#telemetry)).
- [x] Rust 1.100.1 (`14f09145`), and what it needed: rustdoc links (`3e824c18`), a trybuild message (`8e257dce`), where cargo puts a cdylib and a staticlib (`cd881c9a`), `synchronization.lib` on Windows (`dde381a1`).
- [x] Speed: CRC-32C by four bytes a step (`a9332529`), the serial JSON lines scan (`f2c969dc`), the planner's copy checks (`fff533ce`), the runner and wire codec hot paths (`71b1e1f5`).
- [x] Host input policies tested on the CPU backend and a domain (`5693f67d`).
- [x] A conversion that reads a copy-refused type on one backend and gives another type is no copy, and is allowed (`56aec232`) ([foreign-values.md](docs/foreign-values.md#a-type-that-refuses-a-copy)).
- [x] wgpu: held fences are reaped before submit fences resolve (`60b3fbbf`); buffer writes are flushed under the submit lock, so a raw submit can't overtake them (`53acd72c`).
- [x] A conversion node's mark crosses the plugin boundary (`4499db76`), and a plugin backend's compile carries the declared outputs (`842656fe`).
- [x] Windows MSVC builds without the Linux-only dma-buf dependencies (`b4540181`).
- [x] A plugin declares its foreign handle types and a `PluginSet` joins them, so one plugin's handle reaches another's node with nothing said by the host (`fbd6fb3a`) ([foreign-values.md](docs/foreign-values.md#across-a-plugin-boundary)).
- [x] The service for a live UI (`5dbef890`): `delete_graph`, `rename_graph`, step timing percentiles, `plan_explain` on a run, a run that steps itself (`auto_step`) and `peek` ([host.md](docs/host.md#the-service)).
- [x] `heatmap` moved from the wire crate to the client, as `daedalus_client::heatmap` (the `wire-panics` red) (`05b46240`).
- [x] The names rule: a sister project's name is refused in `core/` and `backends/` only (`scripts/boundaries.py`).
- [x] Licence: GPL-2.0-or-later.
- [x] A port of a keyed type whose structure the registry knows is fed and taken through the service as that structure: a plugin's declaration carries each port's type expression, a linked `#[node]` port records its `Typed` type's, and the service makes the codec from it (the calibration board run's `drop_views`) ([host.md](docs/host.md#the-service)).
- [x] Nothing crosses a codec as nothing: a typed output a CPU node hands to its one taker in a refilled cell (`Carried`) is read by every codec, `Host::take` and the C API through `Value::read`/`into_typed`; an output its key's codec reads nothing of makes `take` and `peek` refuse naming the port and key; a linked `Typed` + `WireForm` type's structured values reach its nodes' typed parameters decoded, and its outputs cross as its structure (calibration's `frames` and the AprilTag `apriltag_json`, always null on a linked host) ([host.md](docs/host.md#the-service)).
- [x] A request to a run that steps itself waits for the tick in progress at most: requests count themselves in, and the driver starts no tick while one waits (the calibration wedge on the Raze, a feed starved behind a doorbell source) ([host.md](docs/host.md#the-service)).
- [x] A client waits for a port's next output with a bound, woken when it comes: a self-stepping run sends every value of its output ports, in order, as an `output` event to a watch that asks for `EventKinds::OUTPUT` (`daedalus-ctl watch RUN --kinds output`); in process, `GraphOutput::recv_timeout` ([host.md](docs/host.md#the-service)).
- [x] Service hot-path performance (`9cf13ab2`): non-`auto_step` runs lock directly without gate mutexes; `auto_step` fairness and wake use Dekker fast paths; watcher checks are lock-free atomics; output capture caches port codecs, reuses driver scratch buffers, drops `run` before encoding, encodes lazily on `peek` when unwatched, and encodes once (sharing with `peek`) when `EventKinds::OUTPUT` is watched.
- [x] Service SDK and conformance parity for `EventKinds::OUTPUT`, `EventBody::Output`, `StartConfig::auto_step`, and structured keyed values across C/C++, Node, Java, and Python: codecs accept `OUTPUT` (bit 4) and `KNOWN` (7) and round-trip kind-4 `output` events (both values and `unread` errors), and scenarios `20_output.scn` and `21_structured.scn` (`drive:view_ids`, `{views: list<i64>}`) pass across all five drivers over TCP and Unix (`d55204f8`).
- [x] Multi-output fan-out and multi-input stereo join hot-path speedups (`18e842b3`, `d5acb21f`): coalesced single-syscall `write_packet` in `core/wire`, `fan_mask` bit-test + hoisted `now_ns` + early-return `join_ready` in `core/runner`, in-place `Spare` pool refill in `backends/cpu` (with 0-alloc steady-state proof for 5-node 3-output fan-out and 2-input stereo join), plus O(1) indexed output capture & port lookup, reused `DriverScratch::outputs`, zero-clone single-watcher batched `Watchers::emit_outputs`, and coalesced multi-item `Session` writer in `core/host`.
- [x] Constant/held `cpu.wire` decoding, multi-rate sensor fusion, and lean release binaries (`c1790572`, `02629af7` + release strip commit): filter plugin `decodes` to wired inputs in `core/loader` and exclude unwired `NodeDoc.consts` in `backends/cpu/src/plugin.rs` (eliminating false `boundary_copy` concerns on constant inputs); add adaptive version-keyed `WireCache` in `backends/cpu` so held/multi-rate `cpu.wire` inputs decode once per update with 0 steady-state allocs; add multi-rate non-blocking sensor + primary source fusion 0-alloc regression tests in `backends/cpu/tests/no_alloc.rs`; strip symbols and size-optimize cold config/parse crates in `[profile.release]`.

## Release items

Nothing here holds work on `next`. Each is settled before a release.

- [x] The `GPU` workflow red on Mesa 26.2.4 lavapipe (since 2026-12-03, `explicit_sync_tests::a_fence_that_cant_be_attached_makes_the_host_wait_and_says_why`): settled — Mesa 26.2 added `VK_KHR_external_semaphore_fd` (`SYNC_FD`) to lavapipe and finishes the small compute submit synchronously, returning `fd == -1` (`Ok(None)` -> `already_done == 1`, `attaches == 0`, `host_waits == 0`). Updated `explicit_sync_tests` to verify both outcomes (`host_waits == 1` or `already_done == 1` on a `SYNC_FD`-capable device) and added a deterministic `settle_submit` unit test covering the host-wait fallback and `already_done` paths independently of driver timing.
- [ ] GitHub's workflows are not waited on since 2026-12-04: a landing is a local pass of what it touches. Before a release, every workflow is green on the release commit.

