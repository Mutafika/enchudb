#!/usr/bin/env bash
# 変異 1 つの試験 (他の peer の行の棚): sync の受信の試験 (電源断の像込み)・0.41 の DB の移行・ホストの形の試験・棚の索引と
# manifest の単体・写像の鏡の単体・棚の dir の fsync の順・電源断の模擬の控えの鍵。
#   python3 scripts/mutate.py scripts/column-history/mutations-shelf.json -- scripts/column-history/run_mut_shelf.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo test --release -q -p enchudb-sync --features crashsim --test column_history_sync
cargo test --release -q -p enchudb-sync --features crashsim --test column_history_041_migration
cargo test --release -q -p enchudb-sync --features crashsim --test column_history_lane_dir_sync
cargo test --release -q -p enchudb-transport --test column_history_host
cargo test --release -q -p enchudb-engine --features crashsim --lib -- radix:: manifest_tests mirror_answers_like_the_map
cargo test --release -q -p enchudb-oplog --features crashsim --test crashsim_inode_reuse
# 4 周目: レビューの試験 (書き手の数・#1093 の落ちた後・作りかけの棚の file)
REVIEW_PEERS=65 cargo test --release -q -p enchudb-sync --features crashsim --test review_hist_repro -- more_than_64_writers a_late_delete_after_pull_at a_torn_shelf_file
