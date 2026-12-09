#!/usr/bin/env bash
# Builds each consumer's Daedalus crate against a staged Daedalus tree and against origin/dev, and
# reports the compile errors the staged tree adds. Run it before landing a change a consumer
# sees (a public type, a signature, a removed item):
#
#   source scripts/dev/env.sh
#   scripts/dev/consumer-probe.sh [STAGED_TREE]      # default: this checkout
#
# The consumers it builds are listed in $DAEDALUS_WORK/consumers.txt (default
# /mnt/nvme-wd/daedalus/consumers.txt), one a line; the format is below.
#
# Each consumer is read at the live head of its branch (`dev` unless its line names another), fetched from GitHub into a scratch clone under
# $DAEDALUS_WORK/cache/probe. The clone borrows objects from the consumer's own repository
# (`--shared`), which is only read: nothing is fetched into it or written there. A ref that
# can't be resolved stops the probe with an error, so a probe never reports on a stale tree.
#
# Every Daedalus crate is patched by path ([patch] in the clone's .cargo/config.toml), and each
# consumer builds in a reflinked copy of its own cargo home. Both builds are
# `cargo check -p CRATE --all-targets --all-features`. An error that both trees give (a consumer
# already behind dev) is not the staged tree's, so only the new ones are reported. Exit 0
# when the staged tree adds no error, 1 when it adds some, 2 when the probe could not run.
#
# The consumers are this machine's, so they are listed outside the repository: one a line in
# $DAEDALUS_WORK/consumers.txt, `NAME REPO_DIR GITHUB_OWNER/REPO CRATE CARGO_HOME [BRANCH]`, where REPO_DIR
# is the consumer's own clone (read only), CRATE the package that depends on Daedalus and
# CARGO_HOME the consumer's cargo home (copied by reflink, never written), and BRANCH the branch
# its Daedalus pin is read from (default dev). Lines starting with # are skipped.
set -euo pipefail

DAEDALUS_URL="https://github.com/Prometheus-Dynamics/Daedalus.git"

die() { echo "consumer-probe: $*" >&2; exit 2; }

work="${DAEDALUS_WORK:?source scripts/dev/env.sh first}"
list="$work/consumers.txt"
[ -s "$list" ] || die "no consumers listed in $list (one a line: NAME REPO_DIR OWNER/REPO CRATE CARGO_HOME [BRANCH])"
mapfile -t CONSUMERS < <(grep -v '^[[:space:]]*\(#\|$\)' "$list")
[ "${#CONSUMERS[@]}" -gt 0 ] || die "no consumers listed in $list"
staged="$(cd "${1:-$(git rev-parse --show-toplevel)}" && pwd)"
probe="$work/cache/probe"
base="$work/wt/probe-base"
nice="${NICE:-10}"
mkdir -p "$probe"

# origin/dev as the base tree, refreshed each run.
git -C "$staged" fetch -q origin dev || die "can't fetch Daedalus origin/dev"
base_sha="$(git -C "$staged" rev-parse --verify 'origin/dev^{commit}')" || die "Daedalus origin/dev doesn't resolve"
if [ ! -d "$base" ]; then
  git -C "$staged" worktree add -q --detach "$base" "$base_sha"
else
  git -C "$base" checkout -q --detach "$base_sha"
fi

# Every Daedalus package, as `name path` relative to a tree.
crates="$probe/crates.txt"
( cd "$staged" && grep -rl --include=Cargo.toml '^name = "daedalus' core backends service languages testing ) \
  | while read -r manifest; do
      echo "$(grep -m1 '^name = ' "$staged/$manifest" | cut -d'"' -f2) $(dirname "$manifest")"
    done | sort -u > "$crates"
[ -s "$crates" ] || die "found no Daedalus packages in $staged"

# Writes the clone's [patch] for TREE.
patch_to() {
  local clone="$1" tree="$2" crate_name dir
  mkdir -p "$clone/.cargo"
  {
    echo "[patch.\"$DAEDALUS_URL\"]"
    while read -r crate_name dir; do
      [ -f "$tree/$dir/Cargo.toml" ] && echo "$crate_name = { path = \"$tree/$dir\" }"
    done < "$crates"
  } > "$clone/.cargo/config.toml"
}

# The error lines of one build, with the tree's own path taken out so two trees compare.
errors_of() {
  grep -E '(^|: )error(\[[A-Z0-9]+\])?:' "$1" | grep -v '^error: could not compile' \
    | sed -e "s|$staged/||g" -e "s|$base/||g" | sort -u || true
}

status=0
summary=()
for line in "${CONSUMERS[@]}"; do
  read -r name repo github crate home branch <<< "$line"
  branch="${branch:-dev}"
  [ -d "$repo/.git" ] || die "$name: no repository at $repo"
  [ -d "$home" ] || die "$name: no cargo home at $home"
  clone="$probe/$name"
  if [ ! -d "$clone/.git" ]; then
    git clone -q --shared --no-checkout "$repo" "$clone" || die "$name: can't clone $repo"
  fi
  # The live ref, fetched into the scratch clone only.
  git -C "$clone" fetch -q "https://github.com/$github.git" "+refs/heads/$branch:refs/remotes/live/$branch" \
    || die "$name: can't fetch $branch from github.com/$github"
  sha="$(git -C "$clone" rev-parse --verify "refs/remotes/live/$branch^{commit}")" || die "$name: live $branch doesn't resolve"
  git -C "$clone" checkout -q --force --detach "$sha"
  git -C "$clone" clean -fdq -e .cargo
  if [ ! -d "$probe/$name-cargo-home" ]; then
    cp -a --reflink=auto "$home" "$probe/$name-cargo-home"
  fi

  for which in base staged; do
    tree="$base"; [ "$which" = staged ] && tree="$staged"
    patch_to "$clone" "$tree"
    git -C "$clone" checkout -q -- Cargo.lock 2>/dev/null || true
    log="$probe/$name-$which.log"
    start=$(date +%s.%N)
    ( cd "$clone" && CARGO_HOME="$probe/$name-cargo-home" CARGO_TARGET_DIR="$probe/target-$name-$which" \
        /usr/bin/time -f 'cpu %U %S' -o "$probe/$name-$which.time" \
        nice -n "$nice" cargo check -p "$crate" --all-targets --all-features --message-format=short \
        > "$log" 2>&1 ) || true
    wall=$(awk -v a="$start" -v b="$(date +%s.%N)" 'BEGIN {print b - a}')
    cpu=$(awk '/^cpu/ {print $2 + $3}' "$probe/$name-$which.time")
    grep -q "error: failed to\|error: no matching package\|could not find .Cargo.toml" "$log" \
      && die "$name ($which): cargo could not resolve the build, see $log"
    errors_of "$log" > "$probe/$name-$which.errors"
    printf '%s %s: %d errors, wall %.1f s, cpu %.1f s\n' "$name" "$which" \
      "$(wc -l < "$probe/$name-$which.errors")" "$wall" "$cpu"
  done

  new="$probe/$name-new.errors"
  comm -13 "$probe/$name-base.errors" "$probe/$name-staged.errors" > "$new"
  if [ -s "$new" ]; then
    status=1
    summary+=("$name at ${sha:0:8}: $(wc -l < "$new") new errors from the staged tree ($new)")
    sed 's/^/  /' "$new"
  else
    summary+=("$name at ${sha:0:8}: no new errors")
  fi
done

echo "Daedalus origin/dev ${base_sha:0:8}, staged $(git -C "$staged" rev-parse --short HEAD) (with its changes)"
printf '%s\n' "${summary[@]}"
exit $status
