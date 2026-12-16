# Daedalus, `next`

This branch is a clean-slate rebuild of Daedalus, and the live line. `dev` is the older code,
kept as a frozen reference.

Daedalus runs graphs of typed nodes: linked into an application, as the daemon `daedalusd` with
plugins, or as generated firmware on a chip. The core, the planner, the runner and host, the CPU
backend with its chip forms and chip telemetry, the GPU backend, plugins and workers in other
languages, and the service (`daedalusd` and `daedalus-ctl`) are merged. [`TODO.md`](TODO.md)
shows what is left.

- [`docs/README.md`](docs/README.md): the documentation, by subject.
- [`examples/`](examples): `00_quickstart` is the shortest program that runs a graph.
- [`AGENTS.md`](AGENTS.md): how to pick up work.
- [`docs/design.md`](docs/design.md): the design.
- [`docs/architecture.md`](docs/architecture.md): the full walkthrough and plan
  ([with diagrams](docs/architecture.html)).
- [`TODO.md`](TODO.md): every planned PR, what landed after the plan, and the release items.

GPL-2.0-or-later: see [`LICENSE`](LICENSE). Third-party code keeps its own licence.
