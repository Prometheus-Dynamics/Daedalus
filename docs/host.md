# Running a graph

## Plan, load, feed, step, take

```rust
use daedalus::prelude::*;
use daedalus_cpu::CpuBackend;

let mut registry = Registry::new();
registry.register_all(&[&DOUBLE_NODE])?;
let graph = GraphDoc::parse(text)?.graph;

let planned = plan(&graph, &registry, &[&CpuBackend], &Config::default())?;
let mut loaded = LoadedHost::load(planned, LoadOptions::default())?;

let host = loaded.host();
host.feed_typed("x", Arc::new(21_i64))?;
host.step()?;
let doubled = host.take_copy::<i64>("doubled")?;
```

[`examples/00_quickstart`](../examples/00_quickstart) is this program.

- **Plan.** `plan(graph, registry, backends, config)` solves the graph, asks each backend which
  nodes it can run, assigns every node, has the backends compile their regions, and stitches the
  results into one flat list of steps. An invalid graph fails here, with diagnostics that name
  the node and the port. Backends are tried in the order given, and `Config::priority` reorders
  them.
- **Load.** `LoadedHost::load` sizes every queue and buffer once. Nothing is allocated for them
  after that.
- **Feed.** `feed_typed(port, Arc<T>)` hands in a value by its handle. `T` has a type key
  (`Typed`), and it has to be the port's type: a value of another type is refused, naming the
  port, the type it takes and the type fed (`HostError::FedType`), and nothing is stored.
  `feed_typed_as(port, key, Arc<T>)` is for a type with no `Typed` impl, such as one from a
  crate that doesn't depend on Daedalus: the caller names the key, which has to be the port's or
  the value is refused the same way. Nothing records which Rust type a key stands for, so the
  caller vouches for `T`. A node checks the type it reads, so a value of another type under the
  right key fails that node's step and is never misread. `feed_inline(port, bytes)`
  puts plain data of 16 bytes or less in place, with no allocation. A feed never runs a tick.
- **Step.** `step()` runs one tick: every step whose inputs changed, in order. A tick with
  nothing to do reads a few words and returns.
- **Wait.** A step can finish a tick with work still running on a device. It is held on a fence
  until the work is done, and its consumers wait with it. `step_until_settled(timeout)` ticks until
  nothing is held and nothing is woken, or until `timeout` passes, and returns a `Waited` with the
  outcome, the ticks it ran, the steps still held, and how many step bodies faulted. A fault
  doesn't end the wait or make it an error: the step's recovery decides what follows, and a graph
  whose step faulted settles with nothing out of that step, so a caller checks `faults` (and the
  host's fault reports for which step and why). Between two ticks it sleeps only when a fence
  is the one thing left, starting at 50 µs and never sleeping more than 2 ms. `pending()` counts the
  held steps, and `is_settled()` says whether the host has nothing held and nothing woken.
- **Take.** `take::<T>(port)` and `take_copy::<T>(port)` take the oldest value out of an output
  port, and `None` when it is empty. `drain` takes them all. A value a step is still working on
  is not there yet, for the host or for any other step: no take gives it and no step that reads
  it runs on it, until the tick or wait that resolves the step's fence. Values the step finished
  before it stay readable meanwhile. A value is taken once. If the fence fails, the value is
  released, nothing is handed out, and the tick reports a fault.

The host port names are the ports of the graph's host bridge nodes.

## Queues and policies

An edge is a queue. With no policy it is a FIFO of 64. An edge's policy in the graph can make it
keep only the newest value, bound it and say what is dropped when it is full, or block the
producer. A bounded edge's `overflow` is one of `drop_oldest`, `drop_newest`, `error_on_full`,
`block` (the producer waits for room) and `coalesce` (the new value replaces the queued one);
any other word is refused by name when the graph is planned. A queue keeps a value until its reader runs and takes it, however many ticks that is,
so a node that did not run when a value was sent reads it when it next runs.

`per_tick` is the policy for a value that means something only in the tick it was sent in
(`EdgePolicy::PerTick`, `{"kind": "per_tick"}`). The edge holds one value, the newest. A reader
that runs later in the same tick gets it; when the tick ends, a value still there is released,
so a later tick's reader gets nothing and nothing the value holds (a buffer from a small pool,
say) stays pinned. A reader that could not run in that tick, because it was waiting on its own
unfinished work, backing off after faults, held by a full blocking output, or switched out by the
host's activity mask, still gets the value in the first tick it can run. A value fed from the
host lives through the next tick. The chip forms, whose queues keep a value until it is read,
refuse a `per_tick` edge by name.

An output with more than one reader gives each reader an edge of its own: its own queue, with
its own depth and policy. The value is shared by a reference count and never copied (16 bytes or
less of plain data are copied as bytes). So the number of readers changes nothing: each reader
takes a value once, a reader that has not run yet still finds it, and it is released when the
last holder lets go. One consequence matters for values that hold something scarce, a camera
frame from a small pool, say: a reader that rarely runs keeps up to its edge's depth of values,
each a reference, so a frame fanned out to a stage that waits on another input pins up to 64
buffers on a FIFO. Give that edge `latest_only` or `per_tick`. A FIFO edge that fills fails the
tick with an error that names the edge: the node and port at each end, how many values it holds
and its policy (`HostError::EdgeFull`). A host input with several readers is different: it is
one kept value, the newest fed, for all of them. Each extra reader costs its producer one more
queue store and one reference per value sent (a few hundred instructions, and no allocation).

The edges inside a group take their policy from the group: `edge_policies` lists a stage input
and the policy of the edges into it (`GroupDef::edge_policies`, or `"edge_policies": [{"at":
{"stage": "b", "port": "in"}, "policy": {"kind": "latest_only"}}]` in a document). The input may
be a connect's target or one a group input feeds; then the caller's edge into the group gets the
policy for that stage, and an input that feeds several stages can give each its own. An edge not
listed keeps its own policy, a FIFO by default. The group nearest the stage wins: an edge into it
that carries a policy of its own, other than a FIFO, that differs from the group's is refused by
name, and the fix is to drop that edge's policy or make it the group's. An entry no connect or
group input leads into, or a second one for the same input, is refused by name too.

A value fed to a host input meets two
rules, in this order. First the port's own policy, which the host sets at run time
(`set_port_policy`): it may give the value up, give up the oldest to make room, or refuse. A port
left on the default FIFO has no rule of its own and passes every value on. Then the policy of the
edge from the host bridge, as a producing step's publish meets it: `latest_only` replaces the
queued value, a bound with `drop_oldest` or `drop_newest` does what it says, and a FIFO,
`error_on_full` or `block` input that is full refuses the feed with `Full`. The queue never holds more than the edge's policy allows, so
at most one of the two gives a value up on a feed; the feed's `dropped` says why, the port's drop
counts include it, and a value given up wakes no one. Every feed takes this path: `feed`,
`feed_typed`, `feed_inline` and the rest, and a value forwarded from another graph. A `held` or
`shared` input is outside it: its value is replaced on every feed.

A host input's policy on the host bridge says what its value is. A `consume` input (the default)
is work: a feed wakes its readers, each value is read once, and a domain ticks the graph for it.
That holds with several readers too, where the one value is kept for all of them until the next
feed. A `held` or `shared` input is context: its value stays for every tick until the host
replaces it, whatever number of readers it has, and a feed to it wakes nothing. The stored plan
carries each input's policy; a plan stored before it did reads every input as `consume`.

## Reload

`loaded.reload(new_plan)` replaces the graph between ticks and returns a `ReloadReport`:

- `carried`: nodes whose step is the same in both plans. Their state came across.
- `fresh`: nodes that are in both plans but whose step changed. They start over.
- `added`, `removed`, `removed_ports`, and how many queued values went with removed ports.

A node's state is in its step. A step is the same when it covers the same nodes, at the same
places in the graph, with the same bodies, constants and ports. Nodes that a backend merged into
one step are kept or started fresh together, so a node that must keep its state beside a
neighbour that changes is kept in a step of its own by setting `daedalus.node.fusion` to false
in its metadata. [`examples/02_host`](../examples/02_host) does this.

A plan that does not fit, such as one for other host bridges, is refused and the running graph is
untouched.

## Failure and what a host can see

A step that fails is contained: the tick goes on, and the step backs off and is tried again.
Nothing is turned off automatically.

- A report's `code` is the failing node's own number, passed through untouched, unless
  `own_code` is set: then it is one of the few Daedalus raises itself (`daedalus_abi::own`). See
  [node-authoring.md](node-authoring.md#failure).
- `loaded.fault_detail(step)`: what the step's body gave `detail` before its most recent failure,
  for a failure that says more than a reason holds. A report's `detail` flag says there is one.
  It is everything the step wrote in the tick it failed in, across retries, kept until the step
  fails again, up to `LoadOptions::fault_detail_bytes` for each step (16 KiB unless set, and
  `cut` says when it was more). Zero keeps none, and then a body's `detail` calls do nothing.
  Only a step that writes one costs anything: a failure with no detail allocates nothing.
  Over the service a fault event carries it as `detail` and `detail_cut`, and `daedalus-ctl`
  prints both.
- `loaded.fault_reports()`: the most recent failures, each with the step, every node it covers,
  the node at fault when known, the reason, and how many times in a row. A failing transfer has the
  transfer's id in `transfer` and covers no node. The node at fault is one the step runs: the one
  its body named, or the step's only node. A body that names a node outside its step names none.
  A plugin numbers its nodes by their place in what it was given, and its loader renames a fault
  to the graph's node, so a plugin's fault is named as the same node's would be linked.
- `Telemetry`: counters (ticks, idle ticks, steps called, faults, skips), one row per step at the
  detailed level, and an event per tick at the trace level.
  [`examples/03_metrics`](../examples/03_metrics) prints them. A loaded host has no level, so its
  per-tick node metrics are a separate switch: see the metric trace below.
- What each step costs, at the detailed level: a row has the step's calls and failures, and
  with `LoadOptions::overhead_window` above zero also `timed_runs`, `time_ns` and `bytes`. The
  time is the sum over the step's timed runs, each from the end of the step before it to its
  own end. The bytes are the lengths of the values the step published: a value handed on by
  reference counts its length and is not copied, and a typed value, whose size Daedalus
  doesn't know, counts as nothing. Over the service they are on a telemetry row.

  The cost is stated so that a small board can decide. Calls and failures are always counted:
  one addition a step. With no probe (`overhead_window` zero, the default) the rest costs one
  check a step and one for each output, and nothing is read or written. With a probe, a step
  costs one clock read and three additions, and one more addition for each output it
  publishes. Nothing in either case allocates: the figures are in a table sized when the plan
  loads, 144 bytes a step.
- `loaded.metrics()`: the metrics the graph's nodes declare, each with its node, name and unit
  (see [node-authoring.md](node-authoring.md#metrics)). They come from the plan, so a graph
  need not run to be asked, and a stored plan keeps them.
- `loaded.metric_rows()`: what each node's body has reported for each of its metrics since the
  plan was loaded: the sum, the count and the largest value. The host keeps them only when it
  was loaded with `LoadOptions::node_metrics`, which is separate from `overhead_window`: a host
  can have stage numbers without the per-step clock reads, or the other way round. Off, the
  runner makes one test a step and nothing else happens. On, each report is two saturating
  adds and a compare, in a table sized when the plan loads, 24 bytes a metric. A reload starts the
  figures again. They are read in process: the service's telemetry rows and the trace log do
  not carry them.
- `loaded.set_metric_trace(true)`: the metric trace, what each tick added to each metric. Once it
  is on, every tick keeps one `MetricEvent` for each metric whose count moved in that tick: its
  tick, its index in `loaded.metrics()`, and the sum and the count it added. `loaded.metric_trace()`
  reads them, oldest first, and `loaded.metric_info(index)` names the metric. It needs
  `node_metrics`. Off by default, and turning it on is the only thing that allocates.
  - The bound is `LoadOptions::metric_trace`, in records: 4,096 by default (128 KiB), and at most
    `METRIC_TRACE_CAP` (1,048,576 records, 32 MiB). A larger value is refused at load, and zero
    turns the trace off. A record is 32 bytes.
  - The ring is allocated when the trace is turned on, and kept when it is turned off, with its
    records cleared. A tick numbers from the plan's load, as a `u64`, so the count does not wrap.
  - Overflow drops the oldest record first. `loaded.metric_trace_dropped()` counts the drops since
    it was turned on, so a reader sees how much was lost, and each record's tick says where the
    window starts.
  - Turning it on mid-run starts from the current values: the first record is that tick's delta,
    not the history before it.
  - The per-tick maximum is not recorded. A cell's maximum is cumulative and cannot be split into
    ticks, so the trace carries the sum and the count added, and the cumulative maximum stays in
    `metric_rows()`.
  - The cost: off, one addition and one branch a tick. On, three loads, a compare and an update for
    each metric each tick, and a push for each metric that reported. A saturated figure adds zero,
    never a wrap. No tick allocates, including the ticks that drop the oldest record. It is in
    process only: not on the wire, the service, the C API or the SDK.
- `set_node_on(node, on)`: turn a node off or on by hand.
- `set_unmerged(true)`: run every node as its own step, to find which node in a merged step
  fails. It is never done automatically.
- `patch_const(node, port, value)`: change a constant between ticks without a replan. The
  step that reads the constant decodes the value as the call is made, so a value that does
  not fit is refused there, in the words a plan is refused in, and the old value stays. The
  runner marks the step's next call, and the step swaps the new value in before it runs: the
  next tick reads it, the node keeps its state, and no other node is touched. A reload keeps a patched value, whether the node's step
  is carried across or made again.
  - A value that breaks its port's rule, or a config field's, is refused in the words a plan
    gives: `const `node.gain` was refused: node `id` port `gain`: 0 breaks min 1`. A config is
    patched whole, so a field that breaks its rule is named as `config.level`. The config's own
    `#[validate]` checks run there too. The old value stays. A step is a hint: `step` never
    refuses a value.
  - What takes a later value: a `#[node]` body on the CPU backend, for each constant input and
    for its config. A config is one constant, `config`, and is patched whole: a field the value
    leaves out takes its default. A constant on any other backend was fixed when the graph was
    planned, and a patch of it is refused by name (`PatchError::NotRead`); it is never
    answered with a change nothing reads. A host that loads with `load_with_consts` hands the
    table to bodies that read it themselves, and there a patch changes the table whether or not
    a step takes the value.
  - What still needs a replan: anything that changes the plan. A patch reaches the value a
    body reads and nothing the planner settled from it: a type, an edge, a conversion, or a
    choice the planner made from the constant stays as planned.
  - Cost: nothing is compared or shared while a tick runs. The mark rides in the flags
    every call already carries, and a body tests those flags once before it runs. A body
    with state already made that test, for a restart; a body without state makes it now,
    about 3 instructions a call. A patch costs about 6,000 instructions: the decode, the
    table's new copy, and the step taking the value.
  - Memory: decoding a constant keeps nothing. A decode borrows text, bytes and names from the
    plan value it reads, and builds any list or struct slice in a scratch arena that is freed
    when the decode returns. A decoded config or constant owns its values (`String`, `Vec<u8>`,
    numbers), so a value that changes often costs its decode and nothing that stays. A value
    that changes often belongs on a host input, held with `feed_typed`, which keeps nothing
    either.

## Recovery per step

What a fault does is set per step, from the node's metadata when the plan loads. Without a key a
step fails: the tick is contained and the step backs off, as above.

| Key (node metadata) | Value | Effect |
|---|---|---|
| `daedalus.node.recovery` | `"fail"` (the default), `"skip"`, `"restart"` | `skip` drops the tick and the run goes on, even under fail-fast. `restart` marks the next call so the body resets its own state. |
| `daedalus.node.retries` | an integer from 1 | The body runs again in the same tick, on the same inputs, up to that many times. The fault stands after the last retry. |

- Set one of the two keys, not both. A non-integer, zero or unknown value is refused at load with
  `LoadError::Recovery`, naming the node. The same names are exported as `RECOVERY_KEY` and
  `RETRIES_KEY`.
- Nodes merged into one step must agree. Two nodes in one step that ask for different recoveries
  are refused at load; set `daedalus.node.fusion` to `false` on one of them to keep them apart.
- Metadata set on a group's node reaches every node inside the group, through nested groups too.
  A group's definition can also give one stage metadata of its own, under `metadata` by stage
  name (`"metadata": {"decode": {"daedalus.node.fusion": {"type": "bool", "value": false}}}`),
  and a key set there wins over the one inherited from the group's node.
- A graph-wide default is not read: set the key on each node.
- Nothing is switched off automatically by these keys. Turn a failing node off by hand with
  `set_node_on(node, false)`; it is not called until it is turned on again. A merged step can't be
  switched by node name, so keep the node unmerged first.
- Retries don't sleep. Backoff after a fault is still capped at 8 s by the failure rule.

## Running continuously

`loaded.start()` gives a `StreamGraph`: a worker thread ticks the graph, and the caller feeds
input handles and reads output handles that never block on a slow node. An output handle's
`recv_timeout` waits for the port's next value with a bound and is woken when the worker
delivers it; `try_recv` takes what is waiting without waiting.

## Cancelling

`loaded.cancel_word().cancel()` asks the running tick to stop at the next step boundary. Steps
not yet run stay ready for the next tick, so nothing is lost. `cancel_handle()` gives a handle
another thread can keep.

## Several graphs

`daedalus::host::domain` ticks linked graphs together on one thread, with an output of one
feeding an input of another.

## The service

`daedalusd` is the same host in its own process, for clients that are not linked with it.

- It listens on a unix socket, on TCP on the loopback interface, or on its own stdin and
  stdout. Nothing listens on the network.
- A client stores graphs, starts runs, and feeds, steps and takes them. Graphs and runs belong
  to the daemon: a client that disconnects leaves its runs as they were, and another client can
  go on with them.
- **Values of a keyed structure.** A port of a keyed type the registry knows the structure of
  is fed and taken as that structure, with no codec written for the type: a client sends
  `eidos:calibration_view_ids` as the struct `{views: list<i64>}`, and the port gets the type's
  wire form, a `u32` count and then each id as an `i64`, which a plugin's node reads with the
  type's own `WireForm`. A take reads an output's wire form back into the struct. The
  structure comes from a loaded plugin's declaration of a port of the type, or from a linked
  `#[node]` port of a `Typed` type; the codec is made when a run with a port of it starts or
  reloads. A value of another structure is refused as `value_type`, with both structures in the
  words (`which travels as {views: list<i64>}, not as list<i64>`). A structure that holds an
  opaque type has none: its bytes are that type's own codec's.
  - A linked `#[node]` port of a `Typed` type that also has a `WireForm` records how the type's
    Rust value and its wire form turn into each other. With that, a value fed to the port reaches
    the node as the Rust value, read from its wire form by the type's own `WireForm`, and an
    output the node holds as the Rust value is written as its wire form to be read back. Wire
    bytes the type does not read are refused as `value_type`, naming the port and the key. A key
    linked nodes hold so is fed as their Rust value: a plugin's node of the same key in that host
    is not given bytes.
- **Nothing crosses as nothing.** A codec reads a typed value however its producer holds it: as
  it is, or in the cell a CPU node refills for its one taker (`Carried`), read where it is and
  left for whoever takes it. `Value::read` and `Value::into_typed` are the one place that knows
  both, and `Host::take`, every codec and the C API go through them. A value that its own key's
  codec still reads nothing of is refused, never dropped: `take` and `peek` answer `value_type`
  with "the value in `PORT` is not held as a `KEY`: its codec read nothing of it", and a run that
  steps itself keeps those words for the port, so its `peek` answers them until a value that
  reads replaces it.
- **A graph with an error of its own is not stored.** `put_graph` and `patch_graph` check the
  graph as planning would before storing it. An error diagnostic (a type that doesn't fit, a
  port its node doesn't have, a constant that breaks its port's rule) refuses it as
  `planning_failed`, with every diagnostic and the words "graph `NAME` was not stored: "
  followed by the errors. Nothing changes: a graph already stored under the name stays as it
  was, so a bad edit never replaces a good graph a later start would plan. Warnings are
  answered and the graph is stored.
  - A node the host has no declaration of (`node_missing`) is the host's state, not the
    graph's error: a graph may be stored before the plugin with its nodes is loaded, and stays
    stored across the plugin's take-out. Such a graph is stored, answered with the
    `node_missing` error, and checked again when it is planned. A client that must not store a
    misspelled id checks the answer for `node_missing`.
- **What a graph needs of a host (`requires`).** Filling a document's `requires` is
  `daedalusd`'s job, not the client's: a client can't see the registry, and the daemon's is the
  one the graph runs against.
  - `put_graph` checks the `requires` the document brings with `registry.check_requires(&doc)`
    before anything is stored. An unmet one answers `planning_failed`, with one
    `requires_unmet` diagnostic for each, and stores nothing. A document with no `requires` is
    stored unchecked, since it names no package; its nodes are checked when it is planned.
  - `inspect graph NAME` gives the stored graph back as a document whose `requires` the daemon
    fills from `registry.requirements(&graph)`: the provider of every node it uses, each once,
    with its version (a plugin's nodes give the plugin's name alone). The client's part is to
    keep that document, not the one it sent. Stored again, on this host or another, it is
    checked there.
  - A client that saves documents to deploy later does `put_graph`, then `inspect graph`, and
    saves what `inspect` gives (`Client::inspect(InspectTarget::Graph(name))`, or
    `daedalus-ctl inspect graph NAME`).
- A stored graph or made plan is deleted with `delete_graph` and renamed with `rename_graph`
  (`daedalus-ctl delete-graph NAME`, `rename-graph FROM TO`), in the request's session. A name
  the session doesn't have is refused as `unknown_graph`; a rename onto a name it already has
  is refused as `invalid_request`, and a rename to the same name is acknowledged. A run holds
  the graph it was loaded from, so deleting or renaming the stored one leaves every run as it is.
- **A run that steps itself.** A start with `auto_step` (`daedalus-ctl start --auto-step`) gives
  the run a thread of its own, named `daedalus-run-N`, which ticks it with no pacing: tick after
  tick while there is work, and waiting when a tick finds none. A feed that wakes a step, a
  reload, a cancel and a stop wake it at once, and it looks again at least every millisecond.
  A draining stop ends the thread first and then runs its drain ticks, until nothing is waiting:
  no input holds work, no step is woken by a value, and none is held on a fence. A source that
  runs every tick keeps a run from going idle but leaves nothing waiting, so a camera's graph
  stops after a tick, not after the drain's 10,000-tick bound. A stopped run's nodes are
  dropped by the time the stop answers, so whatever they hold (a reader, a device) goes then.
  The drain has a time limit
  (`ListenOptions::drain_limit`, 5 s) for the two together: a tick that never ends, as a source
  blocked on a peer that went away is in, would hold the stop for ever. Past the limit the run is
  cancelled, as an immediate stop does, and the answer's `timed_out` says so.
  - A request waits for the tick in progress at most. A request that needs the run (`feed`,
    `take`, `step`, `inspect`, `reload`, `stop`) counts itself in before it waits for the run's
    lock, and the thread starts no tick while one is waiting. A lock alone hands nothing over in
    order: the thread, ticking back to back, would take the lock again before a waiting feed
    woke, and a source that blocks inside its tick (a device's doorbell) could starve feeds for
    minutes on a four-core board. `ServiceHost::requests_waiting` gives the count.
  - After each tick the thread takes what the run's output ports hold and keeps the newest value
    of each port, in its wire form. `peek` (`daedalus-ctl peek RUN PORT`, `Client::peek`) answers
    with that value, as often as it is asked and to every client that asks; a port that has
    produced nothing answers with none. Values a port produced between two peeks are not kept
    and not counted: such a port is a newest-only mailbox.
  - Such a run's outputs are read with `peek`: the thread has emptied the port a `take` reads.
  - **Waiting for the next output.** A watch that asks for `output` events
    (`EventKinds::OUTPUT`, `daedalus-ctl watch RUN --kinds output`) gets every value the run's
    output ports produce, in order, as `output` events: the run, the tick, the port, and the
    value in its wire form, or the words of why its key's codec read nothing of it. A taker waits
    for the next one with a bound, `Watch::next_event_timeout`, and is woken when the value
    comes, with no polling. The thread reads and encodes every value only while a watch asks for
    outputs, and asks after the tick under the run's lock, so a watch made before a feed sees
    the value that feed makes; the event is sent after `peek`'s newest is kept, so a `peek`
    after it reads that value or a newer one. A watcher too slow for its 64 events gets
    `lagged`, as for any event. `output` is not in `EventKinds::ALL`, so a watch of every run
    does not carry every value unasked. It is kind 4 and bit 4: a client built before it reads
    the event as `unknown`, and a host built before it refuses the watch that asks for it.
    In process, a running graph's `GraphOutput::recv_timeout` is the same wait (below).
  - Keeping the newest value encodes it, so a self-stepping run is not on the path that
    allocates nothing (below).
  - `auto_step` is a flag at the end of the start, and `peek` is op 23: a host built before
    them reads the start without the flag and answers `peek` as `unsupported`.
- `peek` on a run stepped by requests takes everything the port has queued, keeps the newest and
  answers with it, and answers with the same value again until the port produces another. So a
  port is read with `take` or with `peek`, not both: a `take` after a `peek` finds only what was
  produced since.
- `daedalus-ctl` is the command line client, and `daedalus-client` the Rust one.
  `daedalus-ctl --help` lists the commands.
- The daemon's backends come from the plugins in its plugin directory: see
  [plugins.md](plugins.md). `load_plugin` and `take_out_plugin` load and take out one while it
  runs ([plugins.md](plugins.md#taking-a-plugin-out)); a host with no plugin loader leaves both
  out of the ops its hello lists.
- `inspect nodes` (`daedalus-ctl nodes [--plugin NAME] [--prefix TEXT]`,
  `Client::nodes` in Rust) lists the nodes the daemon can run, sorted by id, each with its
  label (its short title, empty when it declares none), summary and description, its provider, the backends it has a body on, the plugin that brought
  it, and its declared inputs, outputs, configs and metrics. A port carries its name, type key,
  whether it is optional, its label, unit, description and default, and its rule: `min` and
  `max`, the limits of its value, `step`, how far one step of a control moves it (a hint, never
  a limit), each a constant or none, `odd`, set when the value must be odd, and `options`, the
  ordered choices for a dropdown control (declared explicitly via `options = [...]` or derived
  from a unit-variant enum type's variants, empty when unconstrained). A node's title
  and its ports' rules came at the end of their records: a host built before them sends none,
  which reads as no title, no rule and no options. A metric carries its name
  and unit only: the values a run reports are not served yet. `ports_only` marks a node whose
  plugin sent no declaration bytes, being built before declarations crossed: its labels, units,
  defaults, configs and metrics never arrived. `--plugin` keeps the nodes with a body on that
  plugin's backends, and `--prefix` the ones whose id starts with the text. A `--plugin` name
  no loaded plugin has is refused on the first page, in words naming it and the loaded plugins
  (`no plugin named X; loaded: a, b`, or `loaded: none`), as `invalid_request`. A later page of
  such a name is empty, with no next page, since the plugin may have been taken out between pages.
- The listing comes in pages. A request names the id the last page ended at (`after`) and a
  `limit` (zero leaves it to the host); the answer's `next` is the last id on the page when more
  follow, and `Client::nodes` asks until it is empty. A page also stops before it would take
  more bytes than the host's page size (1 MiB, `ServiceHostBuilder::node_page_bytes`) or the
  client's packet cap, and always holds at least one node: a node too big for any page alone is
  refused as `frame_too_large`, naming it and its size, never cut short.
- Each page is read under the lock planning takes, so it is consistent on its own; the pages of
  one listing are not a snapshot together. A plugin loaded or taken out between two pages shows
  in the pages after it, and since paging goes on by id, no node is listed twice and none that
  stays is skipped.
- `inspect nodes` is inspect target 5, added after the first version. A host built before it
  can't read the request and answers `invalid_request: unknown inspect target tag 5`, under the
  request's id, and the session goes on; `Client::nodes` turns that into `unsupported: this host
  does not list nodes; it predates K11`.
- Node metrics and the overhead window are on the start. `StartConfig` has `node_metrics` (a
  flag, off unless set) and `overhead_window` (ticks of overhead the run keeps, zero for none).
  `daedalus-ctl start` takes `--node-metrics` and `--overhead-window N`; `Client::start` takes
  the fields. A client built before them sends neither, which is off and zero; a server built
  before them ignores the tail of the start.
  - *Metrics in telemetry.* A run started with `node_metrics` keeps what each node's body
    reports (see the `loaded.metric_rows()` item above). `inspect telemetry` carries them at the
    detailed level and above, one row per metric, in node order: the node, name, unit word
    (`ns` or `count`), sum, count and max. They are not in the watch events, and a run
    without `node_metrics` has an empty list at every level.
  - *Types and overflow.* The three figures are `u64`. The sum and the count saturate at
    `u64::MAX` and never wrap, so a figure at the top reads as the top; the maximum is exact. The
    same holds in process (`MetricCell`, `MetricRow`).
  - *Size.* A telemetry answer is one reply, so the metric rows fill up to a byte budget: the
    smaller of the host's bound (1 MiB, `ServiceHostBuilder::telemetry_bytes`) and the asking
    client's packet cap. A row that does not fit stops the fill; it and the rest are counted in
    `metrics_omitted`, and the rows sent and that count add up to every row the run has. Nothing
    is dropped silently and the reply is never failed for its metrics. `daedalus-ctl` prints
    "N metric rows omitted: the reply limit" when the count is above zero. The JSON carries the
    `metrics` and `metrics_omitted` keys only when a reply has metric rows or omits some, so a
    reply without them is the JSON it was before metrics.
  - *The overhead window.* `overhead_window` is the number of ticks the run keeps for its probe.
    Its cost per node: one clock read a step that runs, and one at the start of each timed
    tick, plus three additions a step (about 140 ns a stage with the probe on, on a CM5 board: the
    C24 board run, [testing/board-runs/C24.md](../testing/board-runs/C24.md), table row "Window
    mean `overhead_ns`"; measured when a step took two clock reads, so with one it is an upper
    bound; not re-measured for this change). Its memory is one `TickSample` (24 bytes) a tick, sized once when the run
    loads. The host caps it at `OVERHEAD_WINDOW_CAP`, 65,536 ticks: that is 1.5 MiB a run, the
    most one client can make a run hold. A larger value is refused when the run starts, in words
    naming the value and the cap. With a window, a step's `time_ns` is non-zero over the service;
    with none, it is zero.
  - *Step timings.* With a window, each telemetry row also carries the step's `p50_ns`, `p90_ns`,
    `p99_ns` and `max_ns` over its timed runs: the percentiles from a histogram of 24 octaves
    kept in the step's figures, which allocates nothing, and the maximum exact. The answer
    carries `elapsed_ns`, the time since the run started or was last reloaded, and
    `timed_tick_ns`, the timed ticks added up. All are zero with no window and from a host built
    before them. `daedalus_client::heatmap(&info)` turns an answer into one row a step: its
    average, its percentiles in microseconds, its share of the tick and its runs a second. The
    JSON of a telemetry answer has those rows under `heatmap`, with `elapsed_ns` and
    `timed_tick_ns`, when any of the figures is non-zero.
- `inspect run` carries `plan_explain`: the explanation of the run's plan as JSON (its edges,
  conversions, transfers, what is read in place, and the concerns), taken when the run started
  and again at each reload. It is absent for a made plan bound by a host without the planner,
  and from a host built before it.
- Who may load or take out a plugin is who can reach the service: the socket's file permissions,
  or the loopback port. There is no per-session role or check beyond that. Any client that can
  connect can load a plugin, which runs its code in the daemon, and take one out.
- [`service/daedalusd/packaging`](../service/daedalusd/packaging) has the unit files and a
  sample config.
- A warm feed, step or take allocates nothing on the socket path: its names are read in place
  from the packet, the trace entry holds them in itself, and the answer is encoded into a buffer
  the connection keeps. A connection keeps at most four of those, and drops one bigger than
  64 KiB once it is written, so one large answer doesn't hold its memory. A feed is served only
  once all of it has been read: one cut short is refused and changes nothing. A value that isn't
  a scalar is still made by its codec, and a body that runs on a thread of its own is not part of
  the socket path. `alloc_socket_path` in `testing/budgets` holds it to zero.

An application can open the same listener on a host of its own with
`daedalus_host::listen::ServiceHost` (the feature `listen`).
