#!/usr/bin/env bash
# sync する DB の命令数 (cachegrind、 全 thread): 前の版 (既定 v0.40.0。 列の履歴の sync の続きは BASE_TAG=d523b340 = #1088 の head) と
# この tree を、 回数 N と 2N の差で 1 回あたりにする (3 回の中央値)。
#   BASE_TAG=v0.40.0 [N=20000] [RUNS=3] [HIST_BASE=1] [DELS=1 [N_FLUSH=500]] [OPS="..."] [HIST_OPS="..."] [UPDATE_MODES="..."] scripts/column-history/sync_ir.sh
# Linux (valgrind) で回す。 両方の tree は git archive で作業の場所 (`WORK`、 既定 ~/colhist-sync-ir) に書き出し、 target も分ける
# (別の tree で target を分け合うと古い成果物で組まれることがある)。 example (`column_history_sync_ir.rs`) は前の版の tree にも写す。
#
# - 宣言の無い sync する DB: write (自分の書き込み)・read (`get_by_id`)・recv (受信、 1000 件ずつの pull)・lose (LWW で負ける受信)・
#   late (削除の後に届く削除より前の書き込み)・fold (名前で畳む 1 回) を両方
# - 宣言した列: recv / lose (最新の 1 つ前に入る) / lose_deep (8 つ前に入る) / at (遅れて届いた後の時点 t の 1 行) / late / fold。
#   HIST_BASE=1 なら前の版でも (前の版が sync する DB の宣言を持つ時: d523b340 以後)
# - DELS=1: 受けた削除 (値あり / 宣言した列に値なし)・2 人目の削除・使い回し 1 回・本体の書き出し 1 回 (差し引き、 下)
# - 宣言した sync しない列の書き換え (`column_history_ir update`、 両方): sync の版で sync しない列の値段が変わらないこと
set -euo pipefail
here=$(cd "$(dirname "$0")/../.." && pwd)
tag=${BASE_TAG:-v0.40.0}
work=${WORK:-$HOME/colhist-sync-ir}
n=${N:-20000}
runs=${RUNS:-3}
mkdir -p "$work/base" "$work/this"
rm -rf "$work/base/src-tree" "$work/this/src-tree"
mkdir -p "$work/base/src-tree" "$work/this/src-tree"
git -C "$here" archive "$tag" | tar -x -C "$work/base/src-tree"
git -C "$here" archive HEAD | tar -x -C "$work/this/src-tree"
cp "$here/crates/enchudb-sync/examples/column_history_sync_ir.rs" "$work/base/src-tree/crates/enchudb-sync/examples/"
for t in base this; do
  (cd "$work/$t/src-tree" && CARGO_TARGET_DIR="$work/$t/target" cargo build -q --release -p enchudb-sync --example column_history_sync_ir \
    && CARGO_TARGET_DIR="$work/$t/target" cargo build -q --release -p enchudb-engine --features column-history-bench --example column_history_ir)
done
if cmp -s "$work/base/target/release/examples/column_history_sync_ir" "$work/this/target/release/examples/column_history_sync_ir"; then
  echo "$tag とこの tree の binary が同じ (組み違い): 止める" >&2
  exit 1
fi
irefs() {
  valgrind --tool=cachegrind --cache-sim=no --cachegrind-out-file=/dev/null "$@" 2>&1 | grep 'I *refs' | tr -d ',' | awk '{print $NF}'
}
# 1 回あたり = (2N の命令数 − N の命令数) / N、 RUNS 回の中央値
per_op() {
  local bin=$1; shift
  local vals=()
  for _ in $(seq 1 "$runs"); do
    local a b
    a=$(irefs "$bin" "$work/db" "$n" "$@")
    b=$(irefs "$bin" "$work/db" $((2 * n)) "$@")
    vals+=($(( (b - a) / n )))
  done
  printf '%s\n' "${vals[@]}" | sort -n | sed -n "$(( (runs + 1) / 2 ))p"
}
echo "# base=$tag this=$(git -C "$here" rev-parse --short HEAD) N=$n runs=$runs (全 thread の命令数 / 1 回)"
for op in ${OPS-write read recv lose late fold}; do
  echo "nodecl $op: $tag $(per_op "$work/base/target/release/examples/column_history_sync_ir" "$op")  this $(per_op "$work/this/target/release/examples/column_history_sync_ir" "$op")"
done
for op in ${HIST_OPS-recv lose lose_deep at late fold}; do
  if [ "${HIST_BASE:-0}" = 1 ]; then
    echo "hist   $op: $tag $(per_op "$work/base/target/release/examples/column_history_sync_ir" "$op" hist)  this $(per_op "$work/this/target/release/examples/column_history_sync_ir" "$op" hist)"
  else
    echo "hist   $op: this $(per_op "$work/this/target/release/examples/column_history_sync_ir" "$op" hist)"
  fi
done
# 削除と使い回し (差し引き): 受けた削除 1 件 = del − mk (値あり) / del_nv − mk_nv (値なし)、 2 人目の削除 1 件 = del2_nv − del_nv、
# 使い回し 1 回 (自分の行を作って書く 1 件込み) = reuse − del。 本体の書き出し 1 回 (書き込み 1 件込み) は N_FLUSH 回で
if [ "${DELS:-0}" = 1 ]; then
  for side in base this; do
    bin="$work/$side/target/release/examples/column_history_sync_ir"
    for h in "" hist; do
      if [ "$side" = base ] && [ -n "$h" ] && [ "${HIST_BASE:-0}" != 1 ]; then continue; fi
      declare -A v=()
      for op in mk del mk_nv del_nv del2_nv reuse; do
        v[$op]=$(per_op "$bin" "$op" $h)
      done
      echo "${h:-nodecl} $side: del $(( v[del] - v[mk] ))  del_nv $(( v[del_nv] - v[mk_nv] ))  del2_nv $(( v[del2_nv] - v[del_nv] ))  reuse $(( v[reuse] - v[del] ))"
      unset v
      nf=$n
      n=${N_FLUSH:-500}
      echo "${h:-nodecl} $side: flush $(per_op "$bin" flush $h)"
      n=$nf
    done
  done
fi
for mode in ${UPDATE_MODES-nowal wal}; do
  echo "nosync hist update $mode: $tag $(per_op "$work/base/target/release/examples/column_history_ir" update "$mode" hist)  this $(per_op "$work/this/target/release/examples/column_history_ir" update "$mode" hist)"
done
rm -rf "$work/db"
