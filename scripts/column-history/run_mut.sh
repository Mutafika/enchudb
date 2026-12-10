#!/usr/bin/env bash
# 変異 1 つの試験 (`scripts/mutate.py` から): 履歴の単体試験 (history.rs と engine の再生)、 engine の結合試験 (電源断の模擬つき)、
# schema の時点の読み、 sync する DB の試験 (run_mut_sync.sh)。 どれかが落ちれば変異を検出した。
#   python3 scripts/mutate.py scripts/column-history/mutations.json -- scripts/column-history/run_mut.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo test --release -q -p enchudb-engine --features crashsim --lib -- history:: replay_renumbering replay_that_cannot_reinsert
cargo test --release -q -p enchudb-engine --features crashsim --test column_history --test column_history_compat
cargo test --release -q -p enchudb-schema --test column_history_temporal
# sync する DB の列の履歴 (mutations.json の 「sync:」 の変異)
scripts/column-history/run_mut_sync.sh
