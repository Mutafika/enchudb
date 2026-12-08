#!/usr/bin/env bash
# 列の履歴 (system-versioned の列) の値段を手元の機械で 1 回測る。 repo の root で:
#
#   scripts/column-history/local.sh
#
# 段: 0 機械の記録 → 1 build 1 回 → 2 heads の予約の確かめ (通らなければここで止まる) → 3 column_history_writers (書き手 1 本、
# 1 行 10 / 50 回) → 4 同 --writers 8 (書き手 8 本、 2 回) → 5 宣言の無い DB の前の版 (既定 v0.38.2) との比べ + 開く時間 (bench.sh、
# 交互に 6 回。 前の版の worktree を作り、 その target で build 1 回。 LOCAL_ALIGN=1 で関数の揃えを固定した組みも)。
# 出力は scripts/column-history/local-<日時>/ に (push しない)。 一時の DB は $WORK (既定 ${TMPDIR:-/tmp}/column_history_local、
# 最大 ~4 GB、 段ごとに消す)。
#
# macOS の標準の道具だけを使う (bash 3.2 で動く書き方、 GNU の sed / date の flag は使わない、 /proc を読まない)。
set -euo pipefail

here=$(cd "$(dirname "$0")/../.." && pwd)
stamp=$(date +%Y%m%d-%H%M%S)
out="$here/scripts/column-history/local-$stamp"
work=${WORK:-${TMPDIR:-/tmp}/column_history_local}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$here/target}
mkdir -p "$out"
rm -rf "$work"
mkdir -p "$work"

log() {
  printf '%s %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$out/local.log"
}

# 0. 機械
{
  echo "date: $(date)"
  echo "uname: $(uname -a)"
  if command -v sysctl >/dev/null 2>&1; then
    sysctl -n machdep.cpu.brand_string 2>/dev/null || true
    sysctl -n hw.memsize 2>/dev/null || true
    sysctl -n hw.ncpu 2>/dev/null || true
  fi
  echo "commit: $(git -C "$here" rev-parse HEAD)"
  rustc --version
  df -h "$work" | tail -1
} > "$out/machine.txt" 2>&1
log "machine: $(head -3 "$out/machine.txt" | tr '\n' ' ')"

# 1. build (前の版は 5. の bench.sh が build する)
log "1. build"
(cd "$here" && cargo build -q --release -p enchudb-engine --features column-history-bench --example column_history_writers)
cp "$CARGO_TARGET_DIR/release/examples/column_history_writers" "$work/column_history_writers"

# 2. heads の予約 (32 B × 2^32 = 128 GiB の NORESERVE)。 OS が断ると小さく予約し直す。 宣言が通らなければここで止まる
log "2. heads reservation"
if ! "$work/column_history_writers" --check-heads "$work/heads.db" > "$out/heads.txt" 2>&1; then
  log "heads の予約か宣言が通らない: ここで止める ($out/heads.txt)"
  cat "$out/heads.txt"
  exit 1
fi
cat "$out/heads.txt" | tee -a "$out/local.log"

# 3. 書き手 1 本 (x86 4 vCPU で ~25 分)
log "3. column_history_writers (1 writer, 10 / 50 changes per row)"
"$work/column_history_writers" "$work/e.db" > "$out/e.txt" 2>&1
rm -rf "$work/e.db"

# 4. 書き手 8 本 (2 回)
for k in 1 2; do
  log "4. column_history_writers --writers 8 (#$k)"
  "$work/column_history_writers" --writers 8 "$work/w8.db" > "$out/w8-$k.txt" 2>&1
  rm -rf "$work/w8.db"
done

# 5. 宣言の無い DB の前の版との比べ (交互に 6 回、 順を入れ替える) と開く時間。 前の版の worktree が無ければ bench.sh が作る。
#    LOCAL_ALIGN=1 なら関数の揃えを固定した組みでも 6 回 (`bench-align.txt`)
tag=${BASE_TAG:-v0.38.2}
log "5. bench.sh ($tag vs this tree, 6 runs)"
BASE_TAG="$tag" WORK="$work/bench" "$here/scripts/column-history/bench.sh" 6 > "$out/bench.txt" 2>&1
if [ "${LOCAL_ALIGN:-${M4_ALIGN:-0}}" = 1 ]; then
  log "5b. bench.sh ALIGN=1 (6 runs)"
  ALIGN=1 BASE_TAG="$tag" WORK="$work/bench" "$here/scripts/column-history/bench.sh" 6 > "$out/bench-align.txt" 2>&1
fi
rm -rf "$work"

log "done: $out"
