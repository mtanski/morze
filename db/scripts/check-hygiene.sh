#!/usr/bin/env bash
# Repository hygiene checks for morzedb:
#   1. No Mutex/RwLock/std::fs/eprintln! on lane hot-path files (outside #[cfg(test)]).
#   2. No serde_json usage on morze protocol types (ClusterMap, Anchor, LogManifest).
#   3. No non-ASCII bytes in tracked/source files under db/crates/, db/docs/, db/scripts/.
#   4. Non-fatal warning for Rust source files exceeding 1,500 lines.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

errors=0
warnings=0

# Helper: strip trailing #[cfg(test)] module and single-line comments when scanning production code.
strip_cfg_test() {
  awk '
    /^#\[cfg\(test\)\]/ { exit }
    /^[[:space:]]*\/\// { next }
    { print }
  ' "$1"
}

echo "=== 1. Lane hot-path checks ==="
LANE_FILES=(
  "db/crates/turso-lsm/src/cursor.rs"
)
for f in "${LANE_FILES[@]}"; do
  [ -f "$f" ] || continue
  if strip_cfg_test "$f" | grep -nE '\b(Mutex|RwLock)\b|std::fs|eprintln!'; then
    echo "ERROR: forbidden sync/I/O/logging primitive in lane hot-path file: $f" >&2
    errors=$((errors + 1))
  fi
done

# For db/crates/dbnode/src/lane/, report count of occurrences as a warning until migrated.
if [ -d "db/crates/dbnode/src/lane" ]; then
  lane_hits=0
  while IFS= read -r -d '' f; do
    hits="$(strip_cfg_test "$f" | grep -cE '\b(Mutex|RwLock)\b|std::fs|eprintln!' || true)"
    lane_hits=$((lane_hits + hits))
  done < <(find db/crates/dbnode/src/lane -type f -name '*.rs' -print0)
  if [ "$lane_hits" -gt 0 ]; then
    echo "WARN: db/crates/dbnode/src/lane/ has $lane_hits non-test Mutex/RwLock/std::fs/eprintln! line(s)"
    warnings=$((warnings + 1))
  fi
elif [ -f "db/crates/dbnode/src/lane.rs" ]; then
  lane_hits="$(strip_cfg_test "db/crates/dbnode/src/lane.rs" | grep -cE '\b(Mutex|RwLock)\b|std::fs|eprintln!' || true)"
  if [ "$lane_hits" -gt 0 ]; then
    echo "WARN: db/crates/dbnode/src/lane.rs has $lane_hits non-test Mutex/RwLock/std::fs/eprintln! line(s)"
    warnings=$((warnings + 1))
  fi
fi

echo "=== 2. serde_json on morze protocol types ==="
if grep -rnE 'serde_json::.*\b(ClusterMap|Anchor|LogManifest)\b|\b(ClusterMap|Anchor|LogManifest)\b.*serde_json' db/crates/ 2>/dev/null; then
  echo "ERROR: forbidden serde_json usage on morze protocol type" >&2
  errors=$((errors + 1))
fi

echo "=== 3. Non-ASCII byte check ==="
while IFS= read -r -d '' file; do
  if LC_ALL=C grep -q '[^[:print:][:space:]]' "$file" 2>/dev/null; then
    echo "ERROR: non-ASCII byte found in $file" >&2
    LC_ALL=C grep -n '[^[:print:][:space:]]' "$file" | head -n 5 >&2
    errors=$((errors + 1))
  fi
done < <(find db/crates db/docs db/scripts -type f \( -name '*.rs' -o -name '*.md' -o -name '*.toml' -o -name '*.sh' \) -print0)

echo "=== 4. Large Rust file check (> 1500 lines, non-fatal) ==="
while IFS= read -r -d '' file; do
  lines="$(wc -l < "$file")"
  if [ "$lines" -gt 1500 ]; then
    echo "WARN: $file has $lines lines (> 1500)"
    warnings=$((warnings + 1))
  fi
done < <(find db/crates -type f -name '*.rs' -print0)

echo "=== Summary: errors=$errors warnings=$warnings ==="
if [ "$errors" -ne 0 ]; then
  exit 1
fi
exit 0
