# The forms of a plan

A solved graph can be delivered three ways. The graph, the nodes and the planner are the same
for all three: `Config::form` picks one.

| Form | What it is | Used for |
|---|---|---|
| `Form::Steps` | Function pointers and their data, in this process | Running now, under a host |
| `Form::Blob` | The stored encoding of the plan | Loading a graph later without planning it again, and on a chip |
| `Form::Source` | Generated Rust | A graph sealed into a build: chips, and the fastest path anywhere |

## Steps

The default. `LoadedHost::load` takes a plan in this form and runs it. See [host.md](host.md).

## Blob

```rust
let config = Config { form: Form::Blob, ..Config::default() };
let planned = plan(&graph, &registry, &[&CpuBackend], &config)?;
planned.write("graph.plan")?;      // or planned.blob()? for the bytes
```

A blob holds the step list, the slots and the wiring, and names each node body by its id. The
small runner in `daedalus_cpu::blob` reads it against a library of node bodies, checks it, and
runs it with no planner, no registry and no heap. The check is done once, when the blob is
loaded.

## Source

```rust
// build.rs
let config = Config { form: Form::Source, ..Config::default() };
plan(&graph, &registry, &[&CpuBackend], &config)?.write("graph.rs")?;
```

The generated file is a struct with `push_<port>` for each host input, `pop_<port>` for each host output, and `tick` for that one graph, calling the
node functions directly. It needs no allocator. [mcu.md](mcu.md) shows it on a chip.

## Which backends give which form

A backend says which forms it can produce, and a plan in a form one of its backends cannot give
fails with the backend's name. The CPU backend gives all three. The GPU backend, the process
backend and a plugin's backend give steps only.

A plan that moves a value between backends, by a `#[transfer]` or a backend's own move, has the
steps form only. A blob or a source file runs each backend's own code and has no step for a move,
so `Planned::blob` and `Planned::source` refuse it with `PlanError::TransferUnavailable`, naming
the move. The same plan still explains, and runs as steps.

## Explaining and caching

- `daedalus_planner::explain::explain_plan(&planned)` says why each node went where it did:
  forced, the only candidate, or chosen for fewer crossings.
- Each edge in the explanation says where its value is written (`written_in`), where its consumer
  reads it (`read_in`), and the transfers between the two (`transfer`). `in_place` is set when the
  consumer reads the value where it was written: nothing moves it and nothing copies it. That is
  what tells a read in place from an edge with a transfer missing. An edge inside a region a
  backend merged into one step has no value of its own, and both spaces are absent.
- An edge with `fallback` set ends at an input that declares a default: the reader uses the
  default until a value comes and on any tick the edge is empty, so it does not wait for that
  edge.
- `added` lists each node the planner put in itself, a conversion or a copy, once: the output it
  reads and every reader its value reaches. A conversion several readers of one output need is
  one node, so its cost is paid once a value. Each of those readers' edges still names it in
  `conversion`.
- `queued` lists each edge that holds more than one value into a node that waits for its other
  inputs (a `fire = "all"` node with another connected input): the node, the port, the edge's
  depth and the inputs it waits on. While the node waits the edge fills, and a queued value that
  holds something scarce, a camera frame from a small pool, pins it. Such an edge usually wants
  `latest_only` or `per_tick`.
- `decodes` lists each input a step converts as it reads it, with the node, the port, the type
  read and why. Nothing else in the plan shows that cost. A CPU node reading a value in `cpu.wire`
  decodes it from its wire form unless it reads a list of numbers as `&[T]`, or a list of
  fixed-size records as a `ListView`, which it reads where the bytes are. The list is left out of the JSON when it is empty.
- An output a CPU node writes into a worker's lent memory (an `OutView`) has `written_in` set to
  `process.lent` and no transfer: the worker reads it where it was written.
- `concerns` lists what the explanation raises, each with its `rule`, the nodes and edges it
  involves, and one line of `why`. It is left out when there are none. Two rules:
  - `round_trip`: a value leaves a memory space through planner transfers and comes back to it.
    A round trip is a chain of two or more explained edges, each carrying the value through
    transfers (`transfer` is not empty) out of the space the edge before it left it in, through
    nodes that run on a backend. The last edge reads it in the space the first one wrote it in
    (`written_in`). A one-way transfer, one that ends on the device, or one that ends at a host
    port, is not a round trip. Each concern is the shortest such chain from its first edge, of at
    most six transfers. `spaces` lists the spaces in order, from the space the value leaves back
    to it, and `nodes` the producer, each node in between and the node it returns to.
  - `boundary_copy`: a value a worker or plugin boundary copies. It is one of three kinds, and
    each copy is listed once:
    - a value a worker or plugin boundary copies in by a decode (an entry of `decodes`), rather
      than reading it in place or by handle;
    - a value carried to or from a worker in another process: a transfer the planner routes
      through the `process` backend's moves (the moves its wire makes). Its `why` says it is
      carried as its wire form, and `nodes` names the node that reads the value, which is the
      host when the host takes it. A decode already listed for the same input is that copy, so
      it is not listed twice;
    - a host port's value that a service feeds or takes over its wire. The planner can't tell from
      a plan that a host is driven over a service, so only the record of a plan the service serves
      has these: `daedalus-ctl plan GRAPH --inspect` (the daemon's plan) has them for each host
      port's edge, and an in-process caller's `explain_plan` does not.
    `type_key` is the type copied, and `edges` the edge into the copied input, when there is one.
  `avoidable` is `true` when the planner's candidates show a way round it. For a round trip, every
  node the value passes through could have run on a backend that has the space the value left (a
  backend the registry has a body for there, and the planner offered it the node). For a decode
  copy, the type has a handle or in-place crossing the planner knows (a transfer with cost
  `handoff` or `import`). For a carried value, the worker's node has a candidate backend in this
  process, which the planner could have placed it on. A service's copy is always `null`: the
  planner can't tell that a wire is avoidable. Otherwise it is `null`: the planner can't tell,
  and the explanation does not guess.
  `false` is reserved for a planner that can show a crossing is needed; no rule reports it yet.
  `daedalus-ctl plan GRAPH --inspect` prints a `concerns:` section, one line per concern, when
  there are any.
- `Config { lints: true, .. }` fills `planned.warnings`.
- `PlanCache` keeps plans by a key made of the graph, the settings, and each backend's id and
  version. A plan is only reused under the same key.

## A copy of a refused type

A plan that would copy a value of a type that refuses a copy ([foreign-values.md](foreign-values.md))
is refused, not made. The error is `CopyRefused { node, port, ty, copy, detail, instead }`, where
`node` and `port` are the reader, `ty` the type's key, and `copy` one of `transfer`, `decode`,
`exclusive_take`, `worker` or `service`. `detail` says where the value is and what copies it, and
`instead`, where the planner can tell, what would be needed in its place. Its diagnostic code is
`copy_refused`, and it names the same node and port. It is raised by the routing (a transfer or a
worker), by the solve stage (an exclusive take), by the plan after compiling (a decode), and by a
host at the start of a run (a service port). A plan with a refused decode is refused, so no
`boundary_copy` concern on a refused type appears in an explanation.
