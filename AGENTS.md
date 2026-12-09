# Working on the Daedalus `dev` branch

`dev` is the live branch. It is the clean-slate rebuild of Daedalus that started, empty on
purpose, on `next`, and replaced the old `dev` on 2026-12-06; `next` was deleted then. The old
`dev` is history and the frozen reference: `96747965`, the second parent of the promotion merge
`123aa8b4`. The planned PRs with briefs are all merged; what is open is the unchecked rows of
[`TODO.md`](TODO.md). Judge `dev` by what it does and what its users need, never by parity with
the old `dev`.

## If you are picking this up

1. Read [`docs/design.md`](docs/design.md). It is the design every PR builds. Its "Settled details"
   section wins over anything a brief says.
   [`docs/architecture.md`](docs/architecture.md) is the longer walkthrough of the same design:
   worked examples, the reasoning, where each old `dev` crate goes, the groups and waves.
   `docs/design.md` wins if they differ. [`docs/architecture.html`](docs/architecture.html) is that
   document with diagrams.
2. `TODO.md`'s checkboxes are the record of what is merged. `python3 scripts/pr-status.py` reads
   GitHub's `pr/<id>` branches, so a row landed under another branch name (J1 to J12, by
   `scripts/dev/land.sh`) or pushed straight to `next` (section L) or `dev` shows there as ready or
   blocked although it is merged.
3. Take an open row. A planned PR's brief is `docs/prs/<id>.md`, and it is the whole assignment:
   what it needs, what it creates, which files on the old `dev` to read, what to build and what
   proves it. A bullet starting "Settled:" wins over an earlier bullet in the same brief. The K
   rows and the rows after them have no brief: the row is the assignment, and a row that says its
   design goes to the coordinator first waits for that.

[`TODO.md`](TODO.md) is the full list. No PR
runs in the cloud until the user says so, whatever a brief's `Runs:` line says.

## Landing work

- Work lands on `dev` by a fast-forward push: no PR, no force. It gets a row in `TODO.md`.
- Before the push, pass locally what the change touches: the steps in `scripts/ci.d/` it can
  break (`scripts/ci.sh <step>`), and the tests, `cargo fmt` and `cargo clippy` of the crates it
  changed. No all-lanes run, and no other architecture unless the change is for it. A commit of
  only docs or licence text needs no run. The commit message says what ran and its result.
- GitHub's workflows are not waited on. They matter for a release, and a red that exists only on
  a hosted runner is a release item in `TODO.md`.
- `scripts/gate.sh` runs every step, and `scripts/dev/land.sh` runs it and merges a PR. They
  remain for a change wide enough to need them, and for a release.
- The old `dev` can be read as a reference: `git show 96747965:<path>`.
- `Cargo.lock` is committed.
- Add a crate by creating its directory under the right folder. Workspace members are globs. Inherit
  third-party dependencies with `workspace = true`. Refer to another Daedalus crate by path
  (`daedalus-value = { path = "../value" }`).
- CI works one way, whatever a brief calls it. Add a step by creating an executable
  `scripts/ci.d/<step>.sh`: the gate runs every step in that folder. A check that needs its own
  environment gets its own workflow file instead. Where a brief says to add a `ci.sh` subcommand or
  edit a named job in `ci.yml`, do one of those two. I7 may also edit `.gitignore` and `scripts/ci.d/`.
- A crate that may use `unsafe` replaces `[lints] workspace = true` with its own `[lints.rust]` and
  `[lints.clippy]` tables, as `core/abi/Cargo.toml` does, because the workspace table forbids it.
- A change to a shared interface (`core/abi`, `core/types`, `core/value`, `core/graph`,
  `core/backend`, `core/registry`, `core/macros`, `core/derive`, `core/plan`) is its own commit,
  and its message says what every user of the interface has to do.

## Workers

A worker takes one item to a pushed branch, and whoever lands it runs what it touches, as above
(see `docs/development.md` for the build directories and the cargo homes).

- A worker runs the fail-before proof for its change (the new check fails without the change and
  passes with it), and `cargo fmt` and `cargo clippy` on what it touched. Nothing lands on a red.
- How many times a test is repeated is set by risk and stated in the PR: many runs only for a change
  to timing or concurrency; three for a join of branches that each passed, and for an ordinary
  change.
- A red run is read and given a named cause before anything runs again. Never rerun in hope.
- Heavy jobs at once never outnumber the cores they are given (`taskset`, `CARGO_BUILD_JOBS`). More
  build or test chains than cores makes every one of them slower and flakier.
- A worker starts warm, in a kept slot: a worktree at a fixed path with a build directory of its
  own beside it. Slots are made once, from the seed (`DAEDALUS_TARGET_SEED`, see
  `docs/development.md`), and kept. A worker takes a free slot and moves it to the item's base
  commit (`git checkout --detach <base>`, then the item's branch); it never deletes the slot or
  moves its path. Cargo keys its builds by absolute path, so a slot at the same path rebuilds only
  what the item changes, and a new path rebuilds the whole workspace. One worker in a slot at a
  time; more workers at once than slots means making another slot, never sharing one. Never a cold
  build per item.
- A brief names the exact base commit and the files in scope, and is small enough to finish in one
  context. Long work hands off through a written state file, so a worker that runs out of room costs
  minutes, not the item.
- Board runs: one runner per board, in parallel with software work.

## Rules

- Daedalus connects and structures. Nothing in `core/` may know what a GPU, shader, NPU, frame, image
  or chip is. Those belong to backends and to whoever wrote the nodes.
- Planning allocates. Running doesn't: steady-state running in Daedalus's own code allocates nothing.
- Failure rule everywhere: never give up, backoff capped at 8 s, no automatic turning-off by default.
  Manual off exists, and automatic off is only a policy someone opts into.
- Each budget in the design must be matched or beaten. A PR that makes one worse says so.
- `unsafe` only where the boundary check allows it, with one operation per block and a `SAFETY`
  comment.
- No dependency on Lemnos, with one exception: the three libc-only shared-memory crates the process
  workers use (`shm-fdpass`, `shm-ring-buffers`, `shm-ring-holds`), from the Lemnos repository at
  the one revision the root `Cargo.toml` pins. `scripts/boundaries.py` allows exactly those.
- Plugins cross one C boundary. A plugin describes its layout a shape at a time and the host
  checks it fits (`docs/plugins.md`, "The check at load"). The Rust-ABI install path, plugin
  fingerprints and versioned plugin handshakes are gone (`docs/migration-from-dev.md`). A shape
  grows only at its end, and a field it lacks reads as absent.
- No Rust file over 800 lines.
- Remove legacy outright: no compatibility shims and no code paths for old callers.
- Hardware you can't reach gets a record at `testing/board-runs/<id>.md`. Its first line is a
  `Status:` line: `run on CM5 <date>`, `partly run on CM5 <date>` (what ran and what did not), or
  `not run` with the reason. Work is not held back for a board run.
- Never claim something works without having run it. Report failures with their output.
- Breaking other repositories is fine. They aren't built here.
- Never push tags. Never force-push `dev`. Don't bump versions.
- Don't estimate how long anything will take. Describe size by scope and risk.
- Names of boards, products and sister projects are allowed where they are what makes the thing
  work. What is not wanted is building something for one named product when the general thing
  could be built. `core/` and `backends/` are the layers that must stay general: the gate refuses
  a sister project's name there (`scripts/boundaries.py`).
- `backends/cpu`'s `chip` feature also holds what a firmware reports about itself and the tools
  that read it on a computer ([`docs/chips.md`](docs/chips.md#telemetry)). Those records are not
  graph values: nothing that plans, moves or runs a graph reads them.

## Board runs

These need a real board, so they run in a local session on the user's machine after a PR merges.
Timings are CM5 only, except rows in the design's budget table that name another machine (the
RX 6800 XT is the desktop, V3D is the CM5). Builds there go on NVMe, never on the Github HDD.
