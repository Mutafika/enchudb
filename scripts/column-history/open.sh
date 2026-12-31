#!/usr/bin/env bash
# 履歴を宣言した DB を開く時間・開く時の fsync の回数・並びの log (`hist/NNNN.byval`) から読む byte 数を、 前の版 (既定 v0.43.0) と
# この tree で比べる (#1132)。
#   [BASE=/path/to/worktree] [ROWS=300000] [REWRITES=420000] scripts/column-history/open.sh [runs]
#
# - DB は形ごとに、 それぞれの版の binary で作る。 時間は交互に (既定 3 回、 回ごとに開閉 11 回の最初と中央値)。 数は strace がある時だけ (Linux)
# - `open_hist.rs` を tree の外の一時の package に置き、 両方の tree の engine に組む (tree には何も書かない)
# - 件の増えた形 (小さい書き出しを SMALL 回) は fsync の数だけ時間がかかる
set -euo pipefail
here=$(cd "$(dirname "$0")/../.." && pwd)
tag=${BASE_TAG:-v0.43.0}
base=${BASE:-$here/../enchudb-$tag}
runs=${1:-3}
rows=${ROWS:-300000}
rewrites=${REWRITES:-420000}
small=${SMALL:-20000}
work=${WORK:-${TMPDIR:-/tmp}/column_history_open_work}
if [ ! -d "$base" ]; then
  git -C "$here" fetch -q origin tag "$tag" 2>/dev/null || true
  git -C "$here" worktree add -q "$base" "$tag"
fi
mkdir -p "$work"
for v in base this; do
  tree=$here
  [ $v = base ] && tree=$base
  mkdir -p "$work/$v/src"
  cp "$here/scripts/column-history/open_hist.rs" "$work/$v/src/main.rs"
  cp "$here/Cargo.lock" "$work/$v/Cargo.lock"
  printf '[package]\nname = "open_hist"\nversion = "0.0.0"\nedition = "2024"\n[dependencies]\nenchudb-engine = { path = "%s/crates/enchudb-engine" }\n[workspace]\n' "$tree" > "$work/$v/Cargo.toml"
  (cd "$work/$v" && CARGO_TARGET_DIR="$work/$v/target" cargo build -q --release 2> "$work/$v.log") || { cat "$work/$v.log" >&2; exit 1; }
  cp "$work/$v/target/release/open_hist" "$work/$v.bin"
done

# 開く 1 回の fsync の回数と、 並びの log の読み
count() {
  command -v strace > /dev/null || return 0
  strace -f -y -e trace=fsync,fdatasync,pread64,read -o "$work/trace" "$1" open "$2" 1 > /dev/null
  awk '/fsync\(|fdatasync\(/ { s++ }
       /\.byval>/ && /pread64\(|read\(/ && $NF > 0 { n++; b += $NF }
       END { printf " fsync=%d byval_reads=%d byval_bytes=%d", s, n, b }' "$work/trace"
}

# 名前・宣言する列の数・引く値の数・後の書き出しの回数・lazy
while read -r name cols seen after lazy; do
  for v in base this; do
    "$work/$v.bin" build "$work/$v.db" "$rows" "$rewrites" "$cols" "$seen" "$after" $lazy > "$work/$v.size"
    "$work/$v.bin" open "$work/$v.db" 1 > /dev/null
  done
  for i in $(seq 1 "$runs"); do
    order="base this"
    [ $((i % 2)) = 0 ] && order="this base"
    for v in $order; do
      echo "$name run $i $v $(cat "$work/$v.size") $("$work/$v.bin" open "$work/$v.db" 11)"
    done
  done
  for v in base this; do
    echo "$name count $v$(count "$work/$v.bin" "$work/$v.db")"
  done
  rm -rf "$work/base.db" "$work/this.db"
done << END
none 0 0 0
declared 1 0 0
seen10 1 10 0
seen100 1 100 0
seen1000 1 1000 0
seen1000+1write 1 1000 1
columns5 5 0 0
columns5-seen200 5 200 0
small-writes 1 1000 $small lazy
END
rm -rf "$work"
