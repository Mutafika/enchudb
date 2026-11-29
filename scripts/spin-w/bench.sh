#!/usr/bin/env bash
# スピン 案 W の試作の測り: v0.38.0 (worktree) と proto/spin-w を交互に (既定 6 回、 回ごとに順を入れ替える)。
#   BASE=/path/to/v0.38.0-worktree [ALIGN=1] scripts/spin-w/bench.sh [runs]
# 宣言の無い DB の数 (base) は両方、 宣言した列の数 (hist) は proto だけ (3 回)。 Linux / macOS の標準の道具だけで動く。
#
# - v0.38.0 は自分の tree の target (`$BASE/target`) で組む (別の tree で target を分け合うと、 古い成果物で組まれることがある)。
#   写した 2 つの binary が同じなら止める
# - ALIGN=1: 関数と分岐先の置き場所を揃えて組む (`-align-all-functions=6 -align-all-nofallthru-blocks=5`、 両方)。 置き場所の運で
#   出る差を外して比べる
set -euo pipefail
here=$(cd "$(dirname "$0")/../.." && pwd)
base=${BASE:-$here/../enchudb-v0.38.0}
runs=${1:-6}
work=${WORK:-${TMPDIR:-/tmp}/spin_w_bench_work}
mkdir -p "$(dirname "$work")"
proto_target=${CARGO_TARGET_DIR:-$here/target}
if [ "${ALIGN:-0}" = 1 ]; then
  export RUSTFLAGS="${RUSTFLAGS:-} -C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=5"
  echo "# ALIGN=1: RUSTFLAGS=$RUSTFLAGS"
fi
cp "$here/crates/enchudb-engine/examples/spin_w_bench.rs" "$base/crates/enchudb-engine/examples/spin_w_bench.rs"
(cd "$base" && CARGO_TARGET_DIR="$base/target" cargo build -q --release -p enchudb-engine --example spin_w_bench)
cp "$base/target/release/examples/spin_w_bench" "$work.base.bin"
(cd "$here" && CARGO_TARGET_DIR="$proto_target" cargo build -q --release -p enchudb-engine --features spin-w-bench --example spin_w_bench)
cp "$proto_target/release/examples/spin_w_bench" "$work.proto.bin"
if cmp -s "$work.base.bin" "$work.proto.bin"; then
  echo "v0.38.0 と proto の binary が同じ (組み違い): 止める" >&2
  exit 1
fi
for i in $(seq 1 "$runs"); do
  if [ $((i % 2)) = 1 ]; then
    echo "run $i v0.38.0 $("$work.base.bin" base "$work.db")"
    echo "run $i proto   $("$work.proto.bin" base "$work.db")"
  else
    echo "run $i proto   $("$work.proto.bin" base "$work.db")"
    echo "run $i v0.38.0 $("$work.base.bin" base "$work.db")"
  fi
done
for i in 1 2 3; do
  echo "run $i proto   $("$work.proto.bin" hist "$work.db")"
done
rm -rf "$work.db" "$work.base.bin" "$work.proto.bin"
