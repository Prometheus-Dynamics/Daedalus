# Plugins

A plugin is a dynamic library that carries nodes, backends, or both. A host loads it at run
time through `daedalus-loader`. Nothing in the host is rebuilt.

## What a plugin exports

Two symbols. `daedalus_plugin_shapes` describes the layout the plugin was built against, and
`daedalus_plugin_describe` gives the host a table of node declarations and a table of backends.
The export macro writes both:

```rust
use daedalus_loader::export::{NodeDef, PluginDef, PortDef};

static NODES: [NodeDef; 1] = [NodeDef {
    id: "acme.pass",
    source: "acme-plugin",
    backend: "acme.cpu",
    text: "pass",
    inputs: &[PortDef { name: "in", key: "u32", optional: false, copy_refused: false }],
    outputs: &[PortDef { name: "out", key: "u32", optional: false, copy_refused: false }],
    run: pass,
}];

daedalus_loader::export_plugin!(PluginDef {
    name: "acme-plugin",
    backends: &["acme.cpu"],
    nodes: &NODES,
    made: &[],
    codecs: &[],
    produce: None,
    foreign_types: &[],
});
```

`run` is a function of the step's cells. [`testing/fixtures/dylib`](../testing/fixtures/dylib)
is a complete plugin.

## A crate of `#[node]` functions as a plugin

A crate whose nodes are written with `#[node]` ships as a plugin without rewriting them. It is
built as a `cdylib`, depends on `daedalus-cpu-plugin`, and adds one line:

```rust
daedalus_cpu_plugin::export_nodes!("acme-nodes", NODES);
```

`NODES` is the array of node records the crate registers when it is linked into a host, a
`const`. An entry names a port's type by its key, so every port of an exported node needs a
type with a key of its own: a list, an option, a tuple or a map has none, and `export_nodes!`
fails the plugin's build on one. A plugin built some other way that can't declare a node
refuses at load in words, which the host returns as `LoadError::Declined`; it never aborts the
host. The plugin carries the CPU backend with it, as a backend of its own under the plugin's name, and
builds each node's step itself. Nothing about the compiler that built the host has to match:
the check at load is the one every plugin gets. `testing/crates/node-plugin` is such a crate,
and its tests load it beside the same nodes linked in.

What such a node gets, and what it does not yet:

- The same outputs as linked, its state between ticks, state kept across a graph reload, a
  fault with its reason and code, and a restart.
- A port on an edge that crosses the plugin's boundary is read and written in its type's
  crossing form: a number or other plain data of 16 bytes or less in place, bytes by handle,
  anything else as its wire form. So a type on such a port needs `#[derive(WireForm)]`, and a
  node with one of a type that has none is refused in words: ``output `kept` of np.keep is read
  by a node outside this plugin: the edge crosses the plugin's boundary, but Kept has no
  crossing form``. The planner adds who reads it, which the plugin can't know: `; read by
  t.weigh.kept`. Any backend's refusal that names an output as ``output `<port>` of <node>``
  gets the readers of that output outside its region appended this way.
- An edge between two nodes of the same plugin, whose value nothing outside the plugin reads,
  carries the Rust value as it is: both ends are the plugin's own code. The host hands the
  plugin these edges with the view it compiles. The value goes in a box of the plugin's own,
  handed over as a record the host counts and releases through the plugin, like any bytes a
  plugin hands over, so the library stays loaded while a cell holds one, and the box goes back
  to the output for its next value once released. A handle (`Arc<T>`) and a list an `OutView`
  wrote go in the box too, so the host never runs the plugin's code on a cell itself. A reader
  borrows the value where it is, and the last one moves it out. A reader takes a value only from a record
  its own build made and only of its own type; any other fails the step with words (`an input
  held a value of another form`), and is never read as its type. A plugin run in a worker
  process is handed no inner edges, and reads and writes every port in its crossing form.
- A port's type needs a key of its own (`#[type_key("...")]`). A type compared by what it is made
  of, a list or a tuple, has no name an entry can carry.
- A constant the graph gives an input reaches the node: the host hands the plugin each
  constant of the region's nodes with the view it compiles, in the form a stored plan keeps it,
  and the node's step decodes it as a linked step does. A config reaches it as it reaches a
  linked node: the planner folds the graph's config and each field set by its own name into
  the node's `config` constant, with the declared defaults for the rest.
- A constant changed while the graph runs (`LoadedHost::patch_const`) reaches the node as it
  reaches the node linked. The node's step registers how each of its constants and its config
  is decoded, as a linked step does, and the plugin's compile hands the host a `PatchC`
  (`daedalus_abi`) in the view's `patch` room. The host offers the value through it in the form
  a stored plan keeps it; the step decodes it there and then, so a value that doesn't fit is
  refused in the node's own words and the old one stays; and the next tick sees it, with the
  node's state kept. A config is patched whole. The offer may come from any host thread while
  the step runs, and lands whole on a later tick. A panic decoding it is caught in the plugin
  and refuses the value in words (`the plugin panicked taking the value: ...`); nothing unwinds
  across. The host releases the `PatchC` once, and an offer after the step is gone finds no
  reader. A plugin built before this has no `patch` in its view's shape, and a patch of its
  node's constant is refused: `` `<plugin>` was built before constants could be patched
  across; build it again ``.
- A plugin that cannot build a node's step says why, and the words reach the host's refusal:
  `backend node-plugin refused: np.sum takes a fan-in, which a plugin's node cannot yet`.
  Its words don't say which node of a merged region they are about, so the planner compiles
  each node of a region refused whole alone, on the same backend, and lays the refusal only on
  the nodes refused alone; the others stay. When every node compiles alone, the fault is in
  them together, and the whole region leaves the backend. A refusal laid on one node says where
  it is and each constant the words name, with the value the graph gave it: `eidos:blur: invalid
  constant for parameter border (graph node 1, given `border` = "replicate")`.
- The entry carries each node's whole declaration: its id, label (its short title), summary and
  description, when it
  fires, whether it is reusable and shareable, its ports' names, type keys, labels, units,
  groups, descriptions, defaults, rules (min, max, step, odd, policy, options), sources, access, and
  whether each may stay unwired or give nothing, what each port's keyed type is made of (its
  type expression, for a port whose Rust type is `Typed`), its config and the config's fields,
  its fan-in and its metrics. The host registers it as it registers the same node linked, field
  for field, so a host lists the node's metrics and gives the body its cells, and records each
  port's structure for its key: a service feeds and takes values of the type as that structure.
  One key has one structure, so a declaration that gives a known key another is refused at join. It crosses as
  tagged bytes beside the node's ports (`daedalus_loader::decl`): a tag the host does not know
  is skipped, a tag absent is that field's empty value, and the host refuses malformed bytes
  in words naming the node and the field. Where it is declared and who provides it are the
  plugin's: its name, with no version. A config's own check (`#[validate]`) is code and does
  not cross, but its result does: the entry runs each config's `self_check` as it is written,
  and each fault crosses with the config, so `Registry::config_faults` reports a plugin's node
  in the words it uses for the node linked. A plugin built before faults crossed sends none:
  its configs read as having no fault, which means no check ran, not that one passed. A plugin
  built before declarations crossed gives its nodes' ports alone, and a
  graph that gives such a node a config is refused: `` `<plugin>` was built before node
  declarations crossed; build it again ``.
- No fan-in. No merging with other nodes, of the host or of the plugin: each node is a step.
  No blob or source form.
- Cost, in instructions a tick (`testing/crates/node-plugin/examples/measure.rs`): one node
  1,733 linked and 1,887 loaded. Two nodes with a small struct between them 2,700 linked and
  2,920 loaded, where the struct's wire form is written in its cell. Two nodes with a list in a
  struct that has no crossing form between them (`measure kept`) 2,930 linked and 3,260 loaded,
  where the struct goes in a box the plugin reuses. Two nodes with a megabyte of `Vec<u8>`
  between them 60,370 linked and 60,730 loaded. A megabyte made by a linked node and read by a
  plugin's node costs 61,220 (`measure handed`; 60,340 when both are linked): the plugin reads
  the list where the linked node made it.
- A value inside the plugin whose wire form fits in its cell (16 bytes or less) is written
  there, as at the boundary, since that is less work than a box.

## The check at load

A host update must not strand the plugins built before it. So the first thing a host does with
a plugin is read how the plugin lays out each shape that crosses the boundary, and check that
against its own, a shape at a time. There are no version numbers to compare.

A shape is one of two kinds (`core/abi/src/layout.rs` lists them):

- **Frozen**: passed by value, or in an array the other side walks with its own stride. `Slot`,
  `Slots`, `Step`, `Fence`, `Text`, `PortC`, `BoundaryPort`, `ConstC`, `UnitOut`, `BytesC`,
  `HandedRecord`, `DetailSink`, `Status`, `Handle`, the foreign-value handles and their
  `ForeignRecord`, `TypeRuleC` (a type a plugin declares a copy rule for), and the descriptors
  themselves. A frozen shape has to be the same on both sides.
- **Growable**: a single value passed by pointer, or a table read through the size its maker
  declares. `StepCx`, `PluginEntry`, `RegionView`, and the plugin's `NodeC`, `BackendTable` and
  `CodecC` tables. A growable shape gains fields only at its end, and a field added later
  means "absent" when it is zero.

A plugin fits when every frozen shape is the same and what it has of every growable shape is
exactly the start of what the host has: the same fields, by name, offset and size. That is
computed, not promised. A plugin built before a field was added is such a start, so it loads: it
never touches the field, the host reads its tables at the plugin's own stride, and what the
plugin doesn't have reads as absent. Adding a field to the end of a growable shape is therefore
not a breaking change, and nothing is renumbered when one is added.

What is refused, each with the shape named:

- A plugin built against a newer Daedalus than the host: `plugin.so: this plugin needs a newer
  host: StepCx has 11 fields here, 13 there`. It could reach for what the host doesn't have.
- A plugin for which a frozen shape, or the shared start of a growable one, is laid out
  differently: `this plugin was built for a different Daedalus: Slot is 48 bytes here, 56
  there`.
- A plugin from before plugins described their shapes, which has only the old entry symbol:
  it is told to be built again, once.

A test pins every frozen shape and the required start of every growable one
(`core/abi/tests/abi.rs`), so a change that would break plugins already built is a visible edit
to that table, with the shape's name on the line.

## What a plugin says about copies

`PluginEntry` ends with two fields after its refusal words: `type_rules` and `type_rule_count`, a
table of `TypeRuleC { key, rule, reserved }`. The `#[node]` export fills it with each type key that
one of the plugin's ports refuses a copy of (`#[type_rules(copy = "refused")]`, [foreign-values.md](foreign-values.md#a-type-that-refuses-a-copy)),
each key once. `rule` is `RULE_ALLOWED` (0) or `RULE_REFUSED` (1). A rule value the host doesn't
know reads as refused, the stricter one, so a plugin built against a newer host can't be copied
more freely than it declared. Only refused keys are listed.

The loader reads the table when the entry has the fields, and calls `refuse_copy` on the registry
each of the plugin's nodes joins into. The refusals are a union: a host's own refusal of a key
stays, and a plugin that allows a key doesn't lift it. The plugin's key strings are its own static
text; `release_entry` frees only the table, as it does the other tables.

An entry that ends before these fields declares nothing, and loads as it did: a plugin built
before the rule, and a C or C++ plugin, whose `PluginEntry` header has no such fields. A host that
refuses a key a plugin doesn't declare refuses it by its own `refuse_copy`. The C header is not
changed for these fields; that is the user's branch's to take.

Where a plugin can't say how its port reads a value, the planner decides from the graph. A plugin
built before decodes were reported says nothing of them, so a value of a refused type that reaches
one of its ports in another form is refused at plan, named: a conversion of a refused value is a
copy. A port the value reaches in its own form runs as before.

## What crosses the boundary

- Only `repr(C)` data. A plugin's strings are copied into host storage at load.
- A node's inputs and outputs are cells. Plain data of 16 bytes or less is in place, and anything
  larger is bytes the plugin hands over. A plugin never hands the host memory to free: see
  "Who frees what" below.
- A plugin's node can hand bytes to the host without a copy. See "Handing bytes over" below.
- A panic in a plugin's node does not cross. It is a fault of that step: the tick goes on and the
  host keeps running.

## Who frees what

Two builds may lay a Rust value out differently, and each may have its own heap (a
`#[global_allocator]`). So nothing the host frees, clones or drops is a plugin's `Arc`, `Vec`,
`Box` or `String`: every value a plugin made goes back through a function of the plugin's own.
These are all the places the host lets go of something a plugin made:

| What the plugin made | How the host holds it | How it is let go of |
|---|---|---|
| Bytes a node hands over (`OWNER_HANDED`, see below), a `#[node]` output's wire form read past the plugin among them | a counted record of the host's | the plugin's `release`, once, from the record's last count |
| A value two of the plugin's nodes pass between them | a counted record of the host's, around a box of the plugin's | the plugin's `release` |
| A foreign handle (`OWNER_FOREIGN`, [foreign-values.md](foreign-values.md#across-a-plugin-boundary)) | a counted record of the host's | the release in the handle's own table |
| A step's state | the `Step`'s `data` | the step's `release`, when the graph's step goes |
| Bytes `produce` made | a counted record of the host's | the plugin's `release`, from the record's last count |
| The entry: node and port lists, the copy rules, strings | read once at load; the strings are copied | `release_entry`, the plugin's |
| A fault's words | copied out of the step's context | nothing to free |

A codec conversion writes into memory the host lends it, and plain data in a cell (`OWNER_INLINE`)
is copied out when the step returns: neither is the plugin's to free.
A cell a plugin wrote with owner word 5, a value behind an `Arc` of its own build, is refused,
named (`the plugin wrote owner word 5 on output 0, a value only the plugin's build can hold`):
the host would rebuild it and drop it as its own. A cell with owner word 4, bytes behind an
`Arc<[u8]>`, is what a plugin built before the hand-over of a wire form wrote, and what one
writes for a host that lent it no room for that output: the host still frees it with its own
`Arc`, which is sound only while both builds use the system allocator.

`testing/crates/node-plugin` installs a heap that marks each block with the build that made it
(`daedalus_abi::counting::OwnHeap`), so a block one build frees that another made is counted.
`the_host_frees_nothing_the_plugin_made_and_the_plugin_nothing_the_host_made` runs every kind of
output a plugin's node gives, to the host and inside the plugin, holds more of them than a node
keeps, and checks that neither build freed a block of the other's.

## Handing an input on

A node that passes a value it was given on as it is, a run of bytes for example, must not copy
the input cell into the output cell: both would then own the one reference, and it would be
released twice. It marks the output instead, with `daedalus_abi::forward(output, input)`: an empty
cell with `reserved` set to `FORWARD_PENDING` (4) and `len` the input's index. When the step
returns, the runner hands that input's value on to the output. It moves the reference when the
node is the input's only reader, and takes another one when the value is still another reader's,
which only the runner knows. Nothing is copied. A host that predates the mark sees an empty output.
The fixture's `fixture.pass_bytes` does this, and `core/loader/tests/forward.rs` checks both cases.

## Handing bytes over

A node hands bytes over by marking one of its output cells and describing the bytes in
`StepCx::handover`, which has one `BytesC` for each of the first two outputs:

- Set `handover[k]` to the bytes: `ptr` and `len` are valid, and stay unchanged, until `release` is
  called with `data`. `release` is the plugin's own function.
- Set output cell `k` to `state` full, `owner` to `OWNER_HANDED` (6), and `reserved` to
  `HANDOVER_PENDING` (1). The cell's `data` and `len` are the bytes, and `cap` is not read.

When the step returns, the loader turns the cell into a counted record that the host holds. A
record comes from a pool made when the backend loaded. When the pool has none to spare, the host
copies the bytes, calls the plugin's `release` straight away, and counts the copy. Either way the
host sees the bytes at the same address the plugin gave, and reads them without a copy.

The one case that isn't copied is a value of a type that refuses a copy (see "What a plugin says
about copies"). With the pool spent, the step faults, named, instead: the plugin's `release` is
called once, straight away, nothing is copied, and the output cell is left empty. The words are
`` `acme:ticket` refuses a copy: the hand-over pool is spent ``. The loader knows which outputs
refuse from the entry's rules and the node's declared ports, so a plugin built before the rule
copies every hand-over as it did.

**The release may be called from any thread.** The host calls it once, on whichever thread drops
the last count on the bytes: a graph's step, the host, or a backend's thread. A plugin's release
must therefore be safe to call from any thread, and must not depend on the step that made the
bytes still running.

The bytes keep the plugin's library open. A count on a record holds the plugin's generation, so a
graph reload or a plugin reload to a new generation leaves a held value readable, and the library
closes after the last count is gone.

A C or C++ plugin in the same process hands bytes over the same way, with the same `repr(C)`
layouts. A C or C++ worker in a separate process does not: its outputs are copied over the wire.

## Loading and loading again

```rust
let mut loader = Loader::new();
let plugin = loader.open(path)?;
plugin.join(&mut registry)?;        // its nodes join the registry
```

- A node with a known id must have the same declaration. A plugin that brings another body for a
  known node joins it.
- Loading a plugin's name again is a new generation. The old library stays open until the last
  step compiled from it is released, and is then closed.
- A load that fails is a typed error. `load_with_retry` tries again with a delay that doubles
  from 250 ms and never exceeds 8 s, and stops only when it is told to.

## Taking a plugin out

A host that holds its plugins in a `PluginSet` takes one out by name:

```rust
let mut plugins = PluginSet::new();
plugins.add(loader.open(path)?, &mut registry, &mut backends)?;
// ...
let taken = plugins.take_out("np", &mut registry, &mut backends);
```

- Every body on the plugin's backends leaves the registry (`Registry::take_out`), and with it
  every node left with no body, the conversions its codecs made among them. A node that also has
  a body of another backend stays, with that body.
- Its backends leave the host's list, and the set lets go of it.
- What stays: the declarations promoted when it loaded. They are text and constants, never the
  plugin's code, kept by their content for the life of the process; the same plugin loaded again
  finds them, so `promoted_declarations()` does not grow when it is taken out and loaded again.
- The library closes when the last thing holding it is dropped. `library_closed` in the answer is
  read once the host has let go of everything of it: false while a value of it is still held
  somewhere (bytes it made, a handle it made, a value taken from one of its steps), and the
  library then closes when that value is dropped.
- It loads again afterwards as a new generation.

A host takes a plugin out only while nothing it runs uses it: the service refuses a take-out while
a run, going or cancelled and not yet stopped, holds a step of it, and names each one, for example
"plugin `np` is in use by graphs `a` (run 1, running) and `b` (run 2, cancelled and still loaded):
stop them first". A take-out never pulls a body out from under a graph. A start racing a take-out
ends one of two ways: the start lists its run first and the take-out is refused naming it, or the
take-out comes first and the start is refused naming the node that is gone.

## In the daemon

`daedalusd` loads every library in its plugin directory at start, and `load_plugin` loads one
on request. A library that fails to load is tried again in the background for as long as its
file is there, and never stops the daemon. `take_out_plugin NAME` (`daedalus-ctl
take-out-plugin NAME`) takes one out as above: the answer names its generation, the nodes and
backends that went and whether the library closed; the plans the cache made with its backends go
too, and a retry of the file it was loaded from stops. A name that is not loaded, or was taken
out already, is refused as not loaded. A host that loads no plugins offers neither op and refuses
both in the same words, and one built before the take-out answers it as an op it does not have. Every backend the daemon has comes from a plugin,
except the process backend of a daemon built with the `workers` feature, which runs the worker
programs its config names (see [ffi.md](ffi.md#workers-in-the-daemon)).
A reload of a run after its plugin was loaded again moves the run onto the new generation, and
its nodes start fresh.

## Isolating a plugin

A plugin's node runs in the host's process. To keep a crash out of the host, run the plugin in
a worker: `daedalus-plugin-worker <library>` serves the plugin's nodes over the worker protocol,
and the process backend supervises it like any other worker. See [ffi.md](ffi.md). With
`--lock FILE`, the worker checks the library against the lock first, as the daemon does. See
[Integrity and the lock](#integrity-and-the-lock).

## A backend in a plugin

A plugin's backend takes regions and returns one step a node. It produces steps only: the blob
and source forms need a backend that is linked in.

## Beside nodes linked into the host

A plugin's nodes and nodes linked into the host run in one graph. A host that only loads a file
needs nothing else: `PluginBackend` lists the two moves, and the planner places them.

- A plugin's values live in the space `plugin.host`. Every plugin on `PluginBackend` shares it,
  so a value passes from one plugin's node to another's with no move.
- A linked CPU node's values live in `cpu.host`, as Rust values in the host's memory. Only
  bytes go from there to a plugin: the move `plugin.bytes_from_cpu_host` hands a `Vec<u8>` over
  where it is, as a record that points at the list's bytes and holds the list until the plugin
  lets go. Nothing is copied and the record comes from a pool the move keeps, so a megabyte
  costs about what a handle does. A linked node's output that plugins and linked nodes read
  stays in `cpu.host`; one that a worker also reads is written once in `cpu.wire`, and the
  plugin reads that same form. Any other type reaches a plugin through `cpu.wire`.
- What crosses is a value in its crossing form, in the CPU backend's space `cpu.wire`. A linked
  node whose output a plugin reads writes that form, and a linked node that reads a plugin's
  output reads it. The moves `plugin.from_cpu_wire` and `plugin.to_cpu_wire` hand the cell on as
  it is, and the plan's explanation names them on the edge.
  - A number or other plain data of 16 bytes or less crosses in place.
  - Bytes cross by handle. A megabyte a plugin hands over is read by a linked node at the
    address the plugin has it at.
  - Anything else crosses as its type's wire form: the linked node writes it once.
- A plugin's own plain-data type reaches other nodes through its codec. The codec's four
  conversions join the registry, the planner puts one in where the types call for it, and the
  host runs it with the codec's own function over the value's bytes. A result of 16 bytes or
  less is written in place and nothing is allocated for it; a longer one is one allocation,
  held behind a count.
- A type with no crossing form is refused when the graph is planned, by the node, the port and
  the type: ``output `y` of t.seal is read outside this program (by a worker or a plugin), but
  Kept has no crossing form: add #[derive(WireForm)] to Kept``.

What does not work yet:

- A plugin whose backend the host wraps to give it memory of its own (a device) beside a plugin
  on `PluginBackend`: nothing moves a value between `plugin.host` and the wrapper's space, and
  the graph is refused, naming the edge and both spaces.

`testing/crates/fake-npu-plugin/tests/mixed.rs` runs each of these, with two plugins.

## Integrity and the lock

A host can approve the files it loads. The approval is a file named `daedalus.lock`. It lists the
SHA-256 digest of each approved file:

```text
# daedalus.lock 1
2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae  libfoo.so
9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08  /opt/daedalus/bin/worker
```

The header line is required. Each entry is 64 lowercase hex digits, two spaces, and a key. Entries
are sorted by key, and a key is listed once. The format is the one `sha256sum` writes, so
`sha256sum -c daedalus.lock` checks the files from the lock's directory.

The key is the file's name as the file is named, not resolved through symbolic links: `libfoo.so`
matches any path whose file name is `libfoo.so`. A key with a `/` is an absolute path and matches
that path exactly, so two different files with one name can be told apart. The digest decides what
is approved. The key only picks the digest to compare with. A lock made on a build machine is valid
under any install prefix.

The mode is the daemon's `integrity` key, and the worker's `--lock` and `--record` flags:

| Mode | What it does |
|---|---|
| `off` | Checks nothing. The default. |
| `locked` | Loads a file only if the lock approves its digest. The file is opened once, hashed through that open file, and loaded from it, so the bytes checked are the bytes loaded. |
| `record` | Loads files as `off` does, and writes each one that loads into the lock. A file whose entry is already in the lock under another digest is refused. Approve the change with `daedalus-lock update`. |

`locked` and `record` need Linux, where `/proc/self/fd` exists. Elsewhere a host refuses them at
start, with the reason. `off` works everywhere.

The daemon's `daedalus-lock` tool records, checks and updates the lock. `record PATH...` adds files,
`check` compares them with the lock (or every entry, with no path), and `update` approves the
current file for an entry and shows the old and new digest. Its exit codes are 0 for ok, 1 for a
file that does not match or has no entry, 2 for a usage error, and 3 for a lock or file that cannot
be read.

A library that is refused is not loaded, and the loaded ones keep running. The daemon logs the
refusal, with both digests. A `LoadPlugin` request for a refused library returns the same message
on the wire. The daemon tries a refused library again, with a delay that doubles from 250 ms and is
never more than 8 s, until the lock approves the file or the file is removed. The retry never stops
on its own, and the daemon never turns it off. Removing the file is how an operator stops it.

A worker's program is checked before each start, including each restart. A program named by a bare
name is found on `PATH` first, and the file found is the one checked. A program that starts with
`#!` is refused under `locked`, because the kernel would run its interpreter, not the file. Name the
interpreter as the program, and add the script with `also_check`. A refused worker stays down: a run
faults with the reason, and later runs are skipped with it, until a restart passes the check. Each
restart checks the files again, and the retries never stop on their own.

A check at a restart runs on a thread of its own. Nothing hashes a file on a run's tick.

After a library loads, the host checks that the mapped file is the hashed one. It compares the inode of the mapping with the inode of the hashed descriptor, not the device number: on a filesystem with subvolumes, such as btrfs, the mapping and the descriptor report different devices for one file.

The threat model, as the design states it:

1. Locked mode stops a file that was swapped by rename, corrupted, stale, or never approved from
   being loaded or executed, including a path a wire client names in `LoadPlugin`.
2. It closes the check-then-open race, but not an in-place write to the same inode between hash and
   map by someone who can write the file itself (sealing a memfd copy would; it is not proposed).
3. Anyone who can write the lockfile, the daemon config, or the host binary defeats it, and there
   are no signatures.
4. It says nothing about code that is in the lock: a malicious or buggy approved plugin runs with
   the host's full rights, and nothing is checked after load.
5. It covers only the named file: not shared-library dependencies, not `ld.so`, and for interpreted
   workers only the interpreter (scripts under `also_check` are checked before start, not bound to
   what the interpreter reads).

A daemon that starts with a lock, or a lock directory, that its group or others can write says so
in its log. Keep the lock owned by the account that runs the daemon, and writable by no one else.
