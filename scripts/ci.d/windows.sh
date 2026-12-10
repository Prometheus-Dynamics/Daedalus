#!/usr/bin/env bash
# bound: 108 s (three times its slowest green run, 36 s, in a cold build directory)
# The workspace, tests included, passes clippy for Windows as the Portability workflow's windows
# job checks it on a Windows runner: a Unix-only API used without `cfg(unix)` fails here, at the
# landing, rather than leaving that job red where a library that stops building for Windows hides.
# Nothing links, so the target's std is all it needs. Two crates are left out: criterion, a
# dev-dependency of the budget harness, builds C (alloca) that needs the Windows SDK's headers;
# the workflow checks them.
set -euo pipefail
# Its lane's build directory: no other lane builds there (scripts/gate.sh).
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}/cross"
readonly TARGET=x86_64-pc-windows-msvc
if ! rustup target list --installed | grep -qx "$TARGET"; then
  echo "windows: the $TARGET std isn't installed (rustup target add $TARGET): not checked" >&2
  exit 1
fi
cargo clippy --locked -q --workspace --all-targets --target "$TARGET" \
  --exclude daedalus-budget-harness --exclude daedalus-cpu-timings -- -D warnings
