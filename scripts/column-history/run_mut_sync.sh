#!/usr/bin/env bash
# 変異 1 つの試験 (sync する DB の列の履歴、 `scripts/mutate.py` から): 書き手を作った record で受ける試験 (届いた順・LWW の負け・削除・
# 線・取り直し・落ちた後 / 開き直した後・電源断の像) と、 ホストの形の試験 (ホスト + client 2 の交ざった書き込み・線と古い履歴を捨てる求めの配り)。
# どれかが落ちれば変異を検出した。 sync しない DB の道は run_mut.sh。
#   python3 scripts/mutate.py scripts/column-history/mutations-sync.json -- scripts/column-history/run_mut_sync.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo test --release -q -p enchudb-sync --test column_history_sync
cargo test --release -q -p enchudb-transport --test column_history_host
# 電源断の像 (`hist/gone.log` の書き出しの段)
cargo test --release -q -p enchudb-sync --features crashsim --test column_history_sync -- power_loss
