#!/usr/bin/env bash
# Lane pool: a fixed set of worktrees, each with a warm `target/`.
#
# Why a pool instead of a worktree per task: a new worktree starts with an empty
# `target/`, so its first `make test` compiles DataFusion and links sixteen
# integration test binaries (~8 min, ~110 GB). A pool slot pays that once and
# keeps it, while still giving each lane its own checkout - which is what stops
# one lane's `git add -A`, branch switch or scratch file from landing in
# another's tree.
#
# A slot is claimed by atomically creating a directory under $ROOT/.claims, so
# two lanes cannot take the same one. The claim survives across shell commands
# (each command is its own process), and `release` removes it.
#
#   tools/lane.sh list                     slots, holders, dirty state, size
#   tools/lane.sh acquire [--name TEXT] [--force]
#                                          claim a free slot, reset it to main,
#                                          print LANE_SLOT=/path LANE_BRANCH=...
#   tools/lane.sh reset  <n> [--force]     discard the slot's work, back to main
#   tools/lane.sh release <n>              remove the claim (warns about commits
#                                          that are not in main)
#
# Environment: LANES_ROOT (default: <repo>-lanes next to the repo), LANES (slot
# count, default 2), LANE_BASE (branch to reset a slot to, default main).
set -euo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
ROOT=${LANES_ROOT:-$(dirname "$REPO")/$(basename "$REPO")-lanes}
SLOTS=${LANES:-2}
BASE=${LANE_BASE:-main}

slot_path() { printf '%s/lane-%s' "$ROOT" "$1"; }
slot_branch() { printf 'lane/%s' "$1"; }
claim_path() { printf '%s/.claims/lane-%s' "$ROOT" "$1"; }
holder() { [ -f "$(claim_path "$1")/holder" ] && cat "$(claim_path "$1")/holder" || true; }

die() { printf 'lane: %s\n' "$*" >&2; exit 1; }

cmd_list() {
  printf '%-6s %-8s %-14s %-10s %-6s %s\n' SLOT BRANCH HEAD DIRTY SIZE HOLDER
  local n path branch head dirty size
  for n in $(seq 1 "$SLOTS"); do
    path=$(slot_path "$n")
    branch=$(slot_branch "$n")
    if [ ! -d "$path" ]; then
      printf '%-6s %-8s %-14s %-10s %-6s %s\n' "$n" "$branch" '-' '-' '-' '(not created)'
      continue
    fi
    head=$(git -C "$path" rev-parse --short HEAD 2>/dev/null || echo '-')
    dirty=$( [ -n "$(git -C "$path" status --porcelain 2>/dev/null)" ] && echo yes || echo no)
    size=$(du -sh "$path/target" 2>/dev/null | cut -f1 || echo '-')
    printf '%-6s %-8s %-14s %-10s %-6s %s\n' "$n" "$branch" "$head" "$dirty" "${size:--}" \
      "$(holder "$n" || echo free)"
  done
}

cmd_acquire() {
  local name=unnamed force=0
  while [ $# -gt 0 ]; do
    case "$1" in
      --name) name=${2:?--name needs a value}; shift 2 ;;
      --force) force=1; shift ;;
      *) die "acquire: unknown argument $1" ;;
    esac
  done
  mkdir -p "$ROOT/.claims"
  local n path claim
  for n in $(seq 1 "$SLOTS"); do
    path=$(slot_path "$n"); claim=$(claim_path "$n")
    if [ ! -d "$path" ]; then
      printf 'lane: slot %s does not exist at %s\n' "$n" "$path" >&2
      printf 'lane: create it with tools/lane.sh setup\n' >&2
      return 1
    fi
    # Atomic claim: mkdir fails if another lane already holds the slot.
    if ! mkdir "$claim" 2>/dev/null; then
      continue
    fi
    printf '%s (%s)' "$name" "$(date -Is)" > "$claim/holder"
    if ! reset_slot "$n" "$force"; then
      rm -rf "$claim"
      return 1
    fi
    printf 'LANE_SLOT=%s\nLANE_BRANCH=%s\nLANE_CLAIM=%s\n' "$path" "$(slot_branch "$n")" "$claim"
    return 0
  done
  printf 'lane: no free slot (of %s). Held:\n' "$SLOTS" >&2
  cmd_list >&2
  return 1
}

reset_slot() {
  local n=$1 force=$2 path branch
  path=$(slot_path "$n"); branch=$(slot_branch "$n")
  # Check dirtiness explicitly: `switch -C` to the commit the slot is already on
  # changes no file, so it happily succeeds and leaves a lane's scratch edit in
  # place - the slot then hands a dirty tree to the next lane.
  if [ -n "$(git -C "$path" status --porcelain)" ] && [ "$force" -eq 0 ]; then
    printf 'lane: slot %s is not clean; `reset %s --force` discards its work:\n' "$n" "$n" >&2
    git -C "$path" status --short >&2
    return 1
  fi
  # `-C <branch> <base>` recreates the slot branch at the base commit, so a slot
  # never carries a previous lane's commits into the next one. `-C` takes its
  # argument immediately, so options go before it.
  local discard=()
  [ "$force" -eq 1 ] && discard=(--discard-changes)
  git -C "$path" switch --quiet "${discard[@]}" -C "$branch" "$BASE" >/dev/null || return 1
  git -C "$path" clean -fdq
}

cmd_reset() {
  local n=${1:?reset needs a slot number} force=0
  shift
  [ "${1:-}" = "--force" ] && force=1
  reset_slot "$n" "$force" || die "reset: slot $n kept its work"
  printf 'lane: slot %s reset to %s\n' "$n" "$BASE"
}

cmd_release() {
  local n=${1:?release needs a slot number}
  local path claim branch ahead
  path=$(slot_path "$n"); claim=$(claim_path "$n"); branch=$(slot_branch "$n")
  if [ ! -d "$claim" ]; then
    die "release: slot $n is not claimed"
  fi
  if [ -d "$path" ]; then
    ahead=$(git -C "$path" rev-list --count "$BASE..$branch" 2>/dev/null || echo 0)
    if [ "$ahead" != "0" ]; then
      printf 'lane: slot %s holds %s commit(s) not in %s:\n' "$n" "$ahead" "$BASE" >&2
      git -C "$path" --no-pager log --oneline "$BASE..$branch" >&2
      printf 'lane: merge them first, or drop them with `reset %s --force`\n' "$n" >&2
    fi
    if [ -n "$(git -C "$path" status --porcelain)" ]; then
      printf 'lane: slot %s still has uncommitted changes:\n' "$n" >&2
      git -C "$path" status --short >&2
      printf 'lane: `reset %s --force` discards them\n' "$n" >&2
    fi
  fi
  rm -rf "$claim"
  printf 'lane: slot %s released\n' "$n"
}

cmd_setup() {
  mkdir -p "$ROOT/.claims"
  local n path branch
  for n in $(seq 1 "$SLOTS"); do
    path=$(slot_path "$n"); branch=$(slot_branch "$n")
    if [ -d "$path" ]; then
      continue
    fi
    git -C "$REPO" worktree add -B "$branch" "$path" "$BASE" >/dev/null
    printf 'lane: created %s on %s\n' "$path" "$branch"
  done
  # Warm the two caches a lane needs: the Rust test binaries and the Python
  # venv. Both are per-worktree, so this is the one cost a pool cannot share.
  #
  # Sequentially, and with a job cap: two full builds at once exhausted 62 GB of
  # RAM here (three OOM kills, both slots left half-built), which is a silent
  # failure because the build itself only fails under memory pressure.
  for n in $(seq 1 "$SLOTS"); do
    warm_slot "$n"
  done
  cmd_list
}

warm_slot() {
  local n=$1 path
  path=$(slot_path "$n")
  [ -d "$path" ] || die "slot $n does not exist"
  # Always run the build: it is idempotent (a warm slot finishes in ~2 s) and a
  # cheaper test - "is there an http_session binary?" - called a half-built slot
  # warm after the OOM kills above, which then failed inside a lane's first turn.
  printf 'lane: warming slot %s (idempotent; ~8 min from cold, %s jobs)\n' "$n" "${LANE_JOBS:-12}"
  ( cd "$path" && cargo nextest run --locked --no-run -j "${LANE_JOBS:-12}" ) \
    || die "slot $n: cargo nextest --no-run failed"
  if [ ! -d "$path/.venv" ]; then
    ( cd "$path" && make setup-python ) \
      || die "slot $n: make setup-python failed"
  fi
  printf 'lane: slot %s is warm (%s)\n' "$n" "$(du -sh "$path/target" 2>/dev/null | cut -f1)"
}

case "${1:-list}" in
  list|status) cmd_list ;;
  acquire) shift; cmd_acquire "$@" ;;
  reset) shift; cmd_reset "$@" ;;
  release) shift; cmd_release "$@" ;;
  setup|warm) shift; cmd_setup "$@" ;;
  *) die "unknown command ${1}; try list|acquire|reset|release|setup" ;;
esac
