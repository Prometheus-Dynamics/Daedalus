# Values Daedalus did not make

Daedalus has no value types of its own beyond the scalars, and it never looks inside a value. A
value is a type, a memory space and an owner (`daedalus_value::Value`), and the core stores and
passes those three. So a value that lives somewhere else, in memory another library owns or in a
handle from an operating system, is passed like any other.

The Rust in this page is in `core/daedalus/tests/foreign_values.rs`, which compiles and runs it.
The docs test in `core/daedalus/tests/docs.rs` checks that each Rust block here appears there
verbatim, so this page cannot quote code that does not compile.

## A type of your own

A value's type is a `Typed` impl. `#[derive(Type)]` writes one for a struct by reading the `Typed`
impl of each field, so it only works when every field has one. `OwnedFd` has none, and the core
does not look inside a value anyway, so a struct that holds a file descriptor is written by hand.
Its expression is `TypeExpr::Opaque` under its key:

```rust
struct Buffer {
    fd: OwnedFd,
    width: u32,
    height: u32,
    stride: u32,
}

impl Typed for Buffer {
    const KEY: TypeKey = TypeKey::new("acme:buffer");
    const EXPR: TypeExpr = TypeExpr::Opaque(Self::KEY);
}
```

The imports are `std::os::fd::OwnedFd` and `daedalus::layers::types::{TypeExpr, TypeKey, Typed}`.
Types are compared by key, so a key is the name of the type across a graph.

## Holding it in a value

A value holds the struct in an owner. Inside one build that is `Owner::Typed`, an `Arc` of the Rust
value. Handing the value from node to node moves that `Arc` and does not copy the struct, and
dropping the last holder drops the struct, which closes the descriptor.

```rust
fn hold(buffer: Buffer) -> Value {
    Value {
        ty: TypeIndex(0),
        space: SpaceIndex(0),
        owner: Owner::Typed(Arc::new(buffer)),
    }
}
```

The imports are `daedalus::layers::types::{SpaceIndex, TypeIndex}`,
`daedalus::layers::value::{Owner, Value}` and `std::sync::Arc`. The type and space indices are the
planner's numbers for them. This example uses zero because it runs no plan.

## A value owned by code outside this build

A value that another library owns is held through a `ForeignHandle`: a pointer to the value, the
interface it is reached through, and its owner's retain and release functions, all `repr(C)`.
`Value::foreign(ty, space, handle)` holds one. Cloning the value shares the handle, and the last
holder to let go calls the release function, once.

Both sides name an interface by a key, a version and a layout hash. `foreign_layout_hash` hashes
the interface's signature text with whitespace removed, then its size and alignment. A consumer asks
for the interface it understands with `ForeignHandle::view::<I>()`. A handle that is not that
interface (by key, version or layout hash) is refused with an error that names both, before
anything is read through it.

One handle can offer several interfaces, for one value with one owner. `provide_foreign_set!(T:
[A = &TABLE_A, B = &TABLE_B])` lists them, and `ForeignHandle::from_arc_set(value)` makes the
handle. Its own interface is `daedalus:interfaces` v1 (`ForeignInterfaces`), whose table lists
each interface with its table (`ForeignEntry`, a frozen shape). `view::<I>()` matches the handle's
own interface first, then looks `I` up in the set. A handle of one interface is as before, and a
producer opts in per handle. A reader built before sets sees only the handle's own interface, so
its `view::<A>()` on a set is refused, naming `A` and `daedalus:interfaces` v1
(`core/loader/tests/foreign.rs`).

Writing an interface and a handle takes `unsafe` (`ForeignInterface` and `ProvideForeign` are
unsafe traits, and the `foreign_interface!` and `provide_foreign!` macros expand to them). The
workspace forbids unsafe code in this crate's tests, so the handle is not built in
`foreign_values.rs`. The working example is
`core/value/tests/foreign.rs`, which builds one, checks a view, and checks that the release runs
once.

## Memory spaces

A node says where its output lives with `memory(port = "space")` on `#[node]`. The space names are
the ones a backend returns from its `memory` method (`core/backend/src/lib.rs`). The wgpu backend's
names are constants in `backends/wgpu/src/memory.rs`:

- `wgpu.buffer`: a buffer in device memory, where its outputs live.
- `wgpu.mapped`: a buffer the host can also read and write in place.
- `wgpu.cached`: host-mapped, in cached memory.
- `wgpu.dmaheap`: a buffer whose memory is a dma-buf from the system heap.
- `wgpu.texture`: a texture on the device, such as an imported image.

```text
#[node(id = "acme.read", outputs(image), memory(image = "wgpu.dmaheap"))]
```

When a producer and a consumer of the same type are in different memory spaces, the planner routes
the value along the transfers registered between them. When no path exists, planning fails with an
error that names the port and the two spaces (`core/planner/src/stitch/mod.rs`).

A transfer is written with `#[transfer]`, which takes `from` and `to` space names and a `cost` of
`handoff`, `import` or `copy`. The planner prefers the cheapest path. The `#[node]` and `#[transfer]`
attributes expand into their backend's authoring crate, which is `daedalus_cpu_author` unless
`backend =` names another. This crate does not depend on one, so those attributes are not compiled
here. `backends/cpu/tests/transfer.rs` is a transfer that is compiled and run.

Bytes in a dma-buf are imported by the wgpu backend, not by a `#[transfer]` you write. A type that
implements `DmaBufBacked` (from `daedalus-dmabuf`, re-exported by `daedalus_wgpu`) says which dma-buf holds its bytes and how many there are,
and `WgpuBackend::with_dmabuf::<T>()` lists the transfer that imports them into a device buffer at
cost `Import`, while the open device can import dma-bufs. The backend knows nothing else about the
value: no format, no layout.

### The dma-buf space

`backends/dmabuf` (`daedalus-dmabuf`) supplies a memory space named `dmabuf`. It is a location and
nothing else: the crate knows a value there is bytes in a dma-buf, where they are and how many,
and never what they mean. Movers don't know what they move.

- A type's owner implements `DmaBufBacked` (the dma-buf's fd and the value's length in it) and
  lists the type with `DmaBufMemory::new().with::<T>()`. That backend goes in the plan beside the
  others. It runs no nodes.
- A node puts a port there with `memory(port = "dmabuf")` on `#[node]`. A port declared in a space
  no backend in the plan supplies fails planning, naming the port and the space.
- Listing a type gives two moves between `dmabuf` and the host's memory. Both hand the same value
  on: nothing is copied and the bytes aren't touched. A value with no dma-buf faults on the way
  into the space.
- A backend that can take a dma-buf in place lists its own move out of the space. The wgpu
  backend's `with_dmabuf::<T>()` imports into a device buffer from `dmabuf` and from the host.
- A value that starts part-way into its dma-buf says where with `offset()`, and is imported at
  that offset. Several values can share one buffer.
- A type whose fds only allow reading says so with `const READ_ONLY: bool = true`. A device
  that refuses that kind of fd (a software renderer maps a buffer for writing) gets the same
  move, costed as a copy: its step reads the value through a read-only mapping and copies it.
  A type that also has a byte upload (`with_bytes::<T>()`) is copied by that instead. A type
  with `with_dmabuf::<T>()` reaches every device with nothing else listed.
- Whoever makes a value answers for its contents being readable by whatever is given it.
- A type held by a foreign handle (one whose producer is outside this build) is listed by its
  key: `DmaBufMemory::new().with_foreign(key)` and `WgpuBackend::with_dmabuf_foreign(key,
  read_only)`. Its values are read through the memory the handle lends, in its own interface or
  in a set beside the producer's own: a dma-buf (`daedalus:dmabuf` v1, `DmaBufInterface`) or
  host bytes (`daedalus:bytes` v1, `BytesInterface`). Both are declared in `daedalus-dma-sys` and
  re-exported by `daedalus-dmabuf`, each with one safe reader (`lent_dmabuf`, `lent_bytes`), and
  `lent_memory(&handle)` takes the dma-buf where there is one and the bytes otherwise.
- A handle's interfaces are its type's, so a value in no dma-buf can still offer
  `daedalus:dmabuf`: its `fd` gives -1 (`NO_DMABUF`), which says it lends none, and its bytes
  are taken instead. Any other negative descriptor is a broken table, and refused whatever else
  the handle offers.
- The space's moves hand the handle on as it is. One that lends neither a dma-buf nor bytes
  faults on the way in, naming both interfaces and the one it is. The wgpu import imports a
  dma-buf and copies bytes, as it does a typed value's.
- The contract of `daedalus:dmabuf`: the fd stays open for as long as the value does, it is the
  same fd every time, and it is lent, never given. A reader that keeps it dups it. The wgpu import
  dups what the device and its sync take, and holds a count on the value for as long as its
  device buffer lives.
- The contract of `daedalus:bytes`: `ptr(data, &mut len)` gives where the bytes are and how
  many, and they stay there, unchanged, for as long as the value does. `bytes_ptr!(name: T =>
  |value: &T| ...)` writes the function from a safe one, for a table of `T`'s handles.
- `read_only` on `with_dmabuf_foreign` is the type's promise, used when the graph is planned. A
  value whose table says its fd only allows reading is imported read-only, or copied, whatever its
  type promised: nothing writes through it (`backends/wgpu/tests/import_foreign.rs`).

`backends/dma-sys` is the binding to the dma-buf and dma-heap kernel interfaces (`DmaBuf`,
`DmaHeap`). It declares no memory space and runs no nodes.

## Across a plugin boundary

A plain-data type crosses a plugin boundary as a block, with the key in `#[plain(key = "...")]` and
a layout hash of its size, alignment and field offsets (`core/derive/src/plain.rs`). A receiver
refuses a block with another key or layout hash, and names both, before it reads the bytes
(`core/loader/src/pod.rs`). A value a plugin made is bytes its library owns, handed
over as `Owner::Handed`. The loader keeps that library open while a step built from it is alive
(`core/loader/src/generation.rs`). See [plugins.md](plugins.md).

A value held by a foreign handle crosses as it is. `Value::foreign` holds the handle in a cell of
its own kind (`Owner::Foreign`, owner word `OWNER_FOREIGN`): one count on a `ForeignRecord`, a
frozen shape whose `handle` both sides read in place. Copying a cell counts on the record and
never calls into the code that made the handle, and the last release lets the handle go, once.
Records come from a pool, so a steady stream of values makes none once it has grown.

- A host feeds one with `Host::feed_foreign(port, handle)`, and lists the port's type with
  `PluginBackend::with_foreign(key)`. A plugin's node reads it with
  `daedalus_abi::input_foreign(cell)`, views it with `view::<I>()`, keeps it past the step with
  `retain_foreign`, and hands it on with `forward`.
- A plugin's node makes one with `daedalus_abi::output_foreign(cx, out, k, handle)`. The loader
  takes the handle's reference over, and its record keeps the plugin's library until the handle
  is let go: the owner's functions, the table and the interface's key are the plugin's code and
  data, so a value held across a reload still has them (`core/loader/src/foreign.rs`).
- A `#[node]` takes and gives one through a type of its own: a newtype over `SharedForeign` with an
  opaque key, and `impl daedalus_abi::ForeignTyped` (`from_shared`, `shared`, `into_shared`). A
  parameter of it, by reference or by value, reads the handle as it is. A by-value one takes a
  count, so the planner treats it as a read, and two nodes can take one output with no copy step.
  A result of it goes out as the handle. In a plugin, a value whose record the plugin made goes
  through the room (`output_foreign`), so its library stays while the host holds it. One the host
  gave it goes back as the host's record, and keeps nothing of the plugin's. Linked into a host,
  the same node does the same with the host's own records. Such a type needs no wire form to
  cross. Example: `testing/crates/node-plugin` (`Probe`, `np.probe_*`).
- A plugin says which of its types are foreign handles. Its entry lists the keys of the ports
  whose Rust type is `ForeignTyped` (`PluginDef::foreign_types`; `export_cpu_plugin!` fills the
  list from the nodes), and a `PluginSet` joins the lists of every plugin it holds with the keys
  the host gave it (`PluginSet::with_foreign`, `add_foreign`), whatever order they load in. So
  one plugin's handle reaches another plugin's node with nothing said by the host. A plugin
  built before the list declares none, and its keys are named by the host as before.
- A plugin built before foreign cells (no `StepCx::foreign_more`) can't read one, so a node of it
  with a port of a type listed by `with_foreign` is refused when the graph is planned, naming the
  node, the port and the type. A plugin built after them is refused by an older host when it
  loads, by the shape check. An output cell with an owner word the host doesn't know is emptied
  and faults, named.

## Across the service

`daedalusd` passes a value to a client only if its type has a wire codec. Every scalar has one. A
port of a type with none is refused with `unsupported`, both for a feed and for a take.

## A type that refuses a copy

A type can refuse a copy of its values. The planner then refuses any plan that would make one,
and the refusal is a property of the type, so it holds for every graph that carries the type.

A plan copies a value in five places. A refused type has none of them:

1. A transfer between memory spaces whose cost is `Copy` or `CopyCached`. The planner routes such
   a value by a handle crossing (a transfer of cost `Handoff` or `Import`) or refuses the plan.
2. A decode or an encode: a wire-form conversion a unit makes on an input, or a conversion the
   planner inserts to or from the type. The planner never converts a refused type either way;
   a graph that wants one made from another type says so with a node of its own. One inserted
   conversion is no copy and is allowed: a node that reads its input (`Access::Read`) and gives
   another type, on the same backend as the nodes on both its sides, and is neither a codec's
   conversion nor one to or from bytes. It borrows the refused value and makes something else
   from it.
3. The exclusive take: a by-value reader of a value another reader also sees. It gets a copy of
   the type made by a conversion from the type to itself.
4. A value carried to or from a worker in another process.
5. A host port fed or taken over the service's wire.

Two things are not copies, and a refused type keeps both: a handoff or an import, where the handle
moves or the value is read in place, and a count on a foreign or typed owner, which a by-value
port of such a type takes as a read.

A type declares the refusal with its `Typed::COPY`:

```rust
impl Typed for Ticket {
    const KEY: TypeKey = TypeKey::new("acme:ticket");
    const EXPR: TypeExpr = TypeExpr::Opaque(Self::KEY);
    const COPY: CopyRule = CopyRule::Refused;
}
```

`#[derive(Type)]` takes the same rule as `#[type_rules(copy = "refused")]`. The attribute is named
`type_rules`, because `type` is a keyword and cannot be one. A type made of others
refuses a copy when one of its parts does, so a struct with a refused field, a list of one, or an
optional one is refused too. A type with no declaration allows a copy.

The rule belongs to the key, and the registry joins it across every declaration. One declaration
that refuses a key refuses it for the whole graph, and a declaration that says nothing does not
conflict with it. A host that names a type by its key alone, with no `Typed` to read, refuses it
with `Registry::refuse_copy(key)`. A conversion from a type to itself is a copy, so one registered
for a type that refuses a copy is a contradiction: `RegError::CopyOfRefused`, whichever of the two
is registered first.

A port named by key alone, `port(name = "..", type_key = "..")`, has no rule of its own: its rule is
the registry's for that key, and the attribute cannot refuse or allow a copy. The registry learns the
rule when the node is registered. Registering a node records the rule of each port's Rust type when
that type is `Typed`, under that type's own key, whatever key the attribute names. So a consumer
that names a type it doesn't own by key, with no node of the owner's in the graph, still has the
copy refused at plan. An `Option`, a slice or a list records the rule of its element. A port whose
attribute names a key other than its Rust type's is refused when the node is registered, with
`RegError::PortKeyMismatch`, because the graph would say the body reads a type it doesn't. A type
with no `Typed` impl records nothing, and a key with no rule anywhere is allowed, silently, as plain
data is. A plugin's ports reach the host as keys only, so the host reads no Rust type there and
records nothing; the plugin's own export makes the same key check, and declares each refused key in
its entry.

When the planner can tell what would be needed, the refusal says so. For a transfer it reads, for
example:

`styx:frame` refuses a copy: `a.read`.frame is in `dmabuf` and `b.blur`.frame needs `cpu`; no handle crossing to `cpu`: register a transfer of cost handoff or import, or keep `b.blur` on `dmabuf`

The other copies say what they are: a decode says which input decodes it and why, an exclusive
take says the reader takes it by value from a shared source, a worker says the value is carried to
another process, and a service port says the host port is fed or taken over the wire. Each is
`CopyRefused`, with the node and the port, in the plan's diagnostics.

A plugin declares the rule in its entry, so the host refuses the type without a `Typed` of its own
to read: each port of the plugin whose type refuses a copy is named there, and the loader refuses
it on join, as a union with the host's own. A value of the type with the plugin's hand-over pool
spent faults the step rather than copying (see [plugins.md](plugins.md#what-a-plugin-says-about-copies)).
