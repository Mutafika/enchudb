#!/bin/bash
# #1076 の計測: master とこの branch で同じ bench を組み、 交互に回す。
#   scripts/cold-scan/run.sh <master の worktree> <branch の worktree> <出力 dir>
# master は別の target dir で組む (MASTER_TARGET_DIR、 既定 /home/user/target-master): cargo は workspace の member の成果物の名前を
# 置き場所によらない hash で付けるので、 2 つの worktree が 1 つの target dir を使うと互いの lib を上書きし、 mtime で 「新しい」 と
# 見て相手の source で組んだ lib を使う (実際に master の bench が branch の lib で組まれていた)。
set -euo pipefail
M=$1; B=$2; OUT=$3
mkdir -p "$OUT"
SRC=$(dirname "$0")/cold_scan_bench.rs
for side in master branch; do
  dir=$M; [ $side = branch ] && dir=$B
  cp "$SRC" "$dir/crates/enchudb-engine/examples/cold_scan_bench.rs"
  td=${CARGO_TARGET_DIR:-$dir/target}; [ $side = master ] && td=${MASTER_TARGET_DIR:-/home/user/target-master}
  (cd "$dir" && CARGO_TARGET_DIR=$td cargo build -q --release -p enchudb-engine --example cold_scan_bench)
  cp "$td/release/examples/cold_scan_bench" "$OUT/bench-$side"
  [ $side = master ] && rm "$dir/crates/enchudb-engine/examples/cold_scan_bench.rs"
done
echo built
