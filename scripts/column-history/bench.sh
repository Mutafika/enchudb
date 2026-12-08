#!/usr/bin/env bash
# 列の履歴 (system-versioned の列) の値段の測り: 前の版 (既定 v0.38.2、 worktree) とこの tree を交互に (既定 6 回、 回ごとに順を入れ替える)。
#   BASE=/path/to/v0.38.2-worktree [ALIGN=1] scripts/column-history/bench.sh [runs]
# 宣言の無い DB の数 (base) は両方、 宣言した列の数 (hist) はこの tree だけ (3 回)。 Linux / macOS の標準の道具だけで動く。
#
# - 前の版は自分の tree の target (`$BASE/target`) で組む (別の tree で target を分け合うと、 古い成果物で組まれることがある)。
#   example (`column_history_bench.rs`) を前の版の tree に写して組む。 写した 2 つの binary が同じなら止める
# - ALIGN=1: 関数と分岐先の置き場所を揃えて組む (`-align-all-functions=6 -align-all-nofallthru-blocks=5`、 両方)。 置き場所の運で
#   出る差を外して比べる
# - BASE が無ければ tag (`BASE_TAG`、 既定 v0.38.2) から worktree を作る
set -euo pipefail
here=$(cd "$(dirname "$0")/../.." && pwd)
tag=${BASE_TAG:-v0.38.2}
base=${BASE:-$here/../enchudb-$tag}
runs=${1:-6}
work=${WORK:-${TMPDIR:-/tmp}/column_history_bench_work}
mkdir -p "$(dirname "$work")"
this_target=${CARGO_TARGET_DIR:-$here/target}
if [ ! -d "$base" ]; then
  git -C "$here" fetch -q origin tag "$tag" 2>/dev/null || true
  git -C "$here" worktree add -q "$base" "$tag"
fi
if [ "${ALIGN:-0}" = 1 ]; then
  export RUSTFLAGS="${RUSTFLAGS:-} -C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=5"
  echo "# ALIGN=1: RUSTFLAGS=$RUSTFLAGS"
fi
cp "$here/crates/enchudb-engine/examples/column_history_bench.rs" "$base/crates/enchudb-engine/examples/column_history_bench.rs"
(cd "$base" && CARGO_TARGET_DIR="$base/target" cargo build -q --release -p enchudb-engine --example column_history_bench)
cp "$base/target/release/examples/column_history_bench" "$work.base.bin"
(cd "$here" && CARGO_TARGET_DIR="$this_target" cargo build -q --release -p enchudb-engine --features column-history-bench --example column_history_bench)
cp "$this_target/release/examples/column_history_bench" "$work.this.bin"
if cmp -s "$work.base.bin" "$work.this.bin"; then
  echo "$tag とこの tree の binary が同じ (組み違い): 止める" >&2
  exit 1
fi
echo "# base=$tag ($(git -C "$base" rev-parse --short HEAD)) this=$(git -C "$here" rev-parse --short HEAD)"
for i in $(seq 1 "$runs"); do
  if [ $((i % 2)) = 1 ]; then
    echo "run $i $tag $("$work.base.bin" base "$work.db")"
    echo "run $i this    $("$work.this.bin" base "$work.db")"
  else
    echo "run $i this    $("$work.this.bin" base "$work.db")"
    echo "run $i $tag $("$work.base.bin" base "$work.db")"
  fi
done
for i in 1 2 3; do
  echo "run $i this    $("$work.this.bin" hist "$work.db")"
done
rm -rf "$work.db" "$work.base.bin" "$work.this.bin"
