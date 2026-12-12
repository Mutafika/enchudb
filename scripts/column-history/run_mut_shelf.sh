#!/usr/bin/env bash
# 変異 1 つの試験 (試作: 他の peer の行の棚): sync の受信の試験 (電源断の像込み) とホストの形の試験。
#   python3 scripts/mutate.py scripts/column-history/mutations-shelf.json -- scripts/column-history/run_mut_shelf.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo test --release -q -p enchudb-sync --features crashsim --test column_history_sync
cargo test --release -q -p enchudb-transport --test column_history_host
