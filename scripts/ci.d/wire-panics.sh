#!/usr/bin/env bash
# bound: 300 s (9 s cold and 2 s warm here on 32 cores at load ~130; CI's runner has a few cores and
# builds the release dependencies into its own build directory first, so the bound is set for that)
# The release-object check that no wire decoder keeps a panic path (#430 made every read of input
# checked). Builds daedalus-wire in release with its native objects (no LTO bitcode), then lists per
# function each panic-path symbol the function references, and fails on any that scripts/wire-panics.allow
# does not name, and on any allowlist line that no longer matches a reference.
#
#   scripts/ci.d/wire-panics.sh               the check
#   scripts/ci.d/wire-panics.sh --self-test   plants a decoder that indexes its input in a copy of the
#                                             tree: the check must fail naming it; the unplanted copy must pass
#
# Function names are demangled with their hashes stripped, so the list reads the same across builds.
# It sees the functions the rlib keeps. A small function rustc inlines across crates is built into
# its callers instead: inside this crate the decoders are those callers, so its reads are covered
# through them.
# Only binutils (ar, objdump) is used, as on the CI image.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
# Its lane's build directory: no other build shares it.
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}/wire-panics"
# The flags ci.sh's home remap sets are kept; these two make rustc keep native objects in the rlib.
export CARGO_BUILD_RUSTFLAGS="${CARGO_BUILD_RUSTFLAGS:-} -C linker-plugin-lto=off -C embed-bitcode=no"

allow=scripts/wire-panics.allow
rlib="$CARGO_TARGET_DIR/release/libdaedalus_wire.rlib"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

check() {
  cargo build --release --locked --offline -q -j 8 -p daedalus-wire --lib
  mkdir "$work/objects"
  (cd "$work/objects" && ar x "$rlib")
  # One line per (function, panic-path symbol) pair, from the relocations in each function's code.
  # A relocation's addend is dropped; a function's hash is dropped from its name.
  for obj in "$work"/objects/*.o; do
    objdump -dr -C --no-show-raw-insn "$obj"
  done | awk '
    /^[0-9a-f]+ <.*>:$/ {
      fn = $0; sub(/^[0-9a-f]+ </, "", fn); sub(/>:$/, "", fn); sub(/::h[0-9a-f]+$/, "", fn)
      next
    }
    / R_[A-Za-z0-9_]+[ \t]/ {
      match($0, /R_[A-Za-z0-9_]+[ \t]+/)
      sym = substr($0, RSTART + RLENGTH)
      sub(/[+-]0x[0-9a-f]+$/, "", sym); sub(/::h[0-9a-f]+$/, "", sym)
      if (sym ~ /^(core|alloc|std)::.*(panic|_fail|_failed|handle_alloc_error|capacity_overflow)/ || sym ~ /(^|::)panic/)
        print fn "\t" sym
    }' | sort -u > "$work/refs"

  # The allowlist: `function-pattern symbol` per line; `*` is a wildcard, other characters are literal.
  local -a pats=() syms=() lines=() hits=()
  local n=0 line pat sym fn ref unlisted=0 i
  while IFS= read -r line || [[ -n $line ]]; do
    n=$((n + 1))
    [[ -z ${line//[[:space:]]/} || $line == \#* ]] && continue
    # The symbol is the last word; the function pattern is what precedes it, spaces and all.
    line="${line%"${line##*[![:space:]]}"}"
    sym=${line##* }; pat=${line% *}
    pat="${pat#"${pat%%[![:space:]]*}"}"
    if [[ $pat == "$line" || $pat == *[[:space:]] || -z $pat ]]; then
      echo "wire-panics: $allow:$n: a line is 'function-pattern symbol', nothing more" >&2
      return 1
    fi
    pat=${pat//\[/\\[}; pat=${pat//\]/\\]}; pat=${pat//\?/\\?}
    pats+=("$pat"); syms+=("$sym"); lines+=("$n"); hits+=("")
  done < "$allow"

  local refs=0
  while IFS=$'\t' read -r fn sym; do
    refs=$((refs + 1))
    local listed=""
    for i in "${!pats[@]}"; do
      if [[ $fn == ${pats[i]} && $sym == "${syms[i]}" ]]; then listed=1; hits[i]=1; fi
    done
    if [[ -z $listed ]]; then
      echo "wire-panics: $fn references $sym, which $allow does not name" >&2
      unlisted=1
    fi
  done < "$work/refs"
  for i in "${!pats[@]}"; do
    if [[ -z ${hits[i]} ]]; then
      echo "wire-panics: $allow:${lines[i]} (${pats[i]} ${syms[i]}) matches no panic reference; remove it" >&2
      unlisted=1
    fi
  done
  ((unlisted == 0)) || return 1
  echo "wire-panics: $refs panic-path references in $(cut -f1 "$work/refs" | sort -u | wc -l) functions, all listed in $allow"
}

self_test() {
  local root="$PWD" scratch
  scratch="$(mktemp -d)"
  trap 'rm -rf "$scratch"' RETURN
  copy() { # DEST: the tree as it stands, tracked and new files.
    mkdir -p "$1"
    git ls-files -co --exclude-standard -z | tar -C "$root" --null --files-from=- -cf - | tar -C "$1" -xf -
  }
  local clean="$scratch/clean" planted="$scratch/planted" out code
  copy "$clean"; copy "$planted"
  # Into decode_value, a public decoder the release object keeps: an indexing read of a slice.
  python3 -I - "$planted/core/wire/src/value.rs" <<'PY'
import sys
path = sys.argv[1]
lines = open(path).read().split("\n")
start = lines.index("pub fn decode_value(")
end = next(i for i in range(start, len(lines)) if lines[i] == ") -> Result<WireValue, WireError> {")
lines[end + 1:end + 1] = [
    "    // Planted by the wire-panics self-test: an indexing read of its input.",
    "    let planted = std::hint::black_box(&[0u8, 1][..]);",
    "    let _ = planted[std::hint::black_box(1)];",
]
open(path, "w").write("\n".join(lines))
PY

  code=0; out="$(cd "$clean" && CARGO_TARGET_DIR="$scratch/target-clean" bash scripts/ci.d/wire-panics.sh 2>&1)" || code=$?
  if [[ $code != 0 ]]; then echo "$out" >&2; echo "wire-panics self-test: the unplanted copy failed" >&2; return 1; fi
  echo "wire-panics self-test: the unplanted copy passes"

  code=0; out="$(cd "$planted" && CARGO_TARGET_DIR="$scratch/target-planted" bash scripts/ci.d/wire-panics.sh 2>&1)" || code=$?
  if [[ $code == 0 ]] || ! grep -q 'daedalus_wire::value::decode_value references core::panicking::panic_bounds_check' <<< "$out"; then
    echo "$out" >&2; echo "wire-panics self-test: the planted decoder was not caught" >&2; return 1
  fi
  echo "wire-panics self-test: the planted decoder fails, named: daedalus_wire::value::decode_value"
}

if [[ ${1:-} == --self-test ]]; then
  self_test
else
  check
fi
