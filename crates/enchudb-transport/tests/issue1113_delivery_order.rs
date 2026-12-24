//! #1113: 同じ record を、 どの書き手の分から受けても同じ答えになる。 thread を使わない (乱択で割れた record の列を、 割れたまま縮めた物)。
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use enchudb::schema::{Database, Value};
use enchudb::sync::Syncer;
use enchudb::transport::{InMemoryTransport, Transport, WireRecord};
use enchudb_oplog::{Hlc, oplog::DecodedOp};

/// 並びの順の時刻に、 peer `.0` が行 `.1` (作った peer, 番号) へ書いた record。
struct Write(u32, (u32, u32), Op);

enum Op {
    Key(&'static str),
    Title(&'static str),
    Delete,
}
use Op::{Delete, Key, Title};

const ORDERS: [[u32; 3]; 6] = [[1, 2, 3], [1, 3, 2], [2, 1, 3], [2, 3, 1], [3, 1, 2], [3, 2, 1]];

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// 書き手 `author` の record (語は番号で送るので、 指す record の前に語の record を置く)。
fn records(writes: &[Write], author: u32, vids: &mut HashMap<&'static str, u32>) -> Vec<WireRecord> {
    let mut out = Vec::new();
    for (i, Write(peer, (home, local), op)) in writes.iter().enumerate().filter(|(_, w)| w.0 == author) {
        let hlc = Hlc { wall: 1_700_000_000_000 + i as u64, logical: 0, peer: *peer };
        let eid = (*home as u64) << 32 | *local as u64;
        let mut push = |op| out.push(WireRecord { hlc, author_peer: author, op, signature: [0; 64], pubkey_fp: [0; 8], signed_bytes: Vec::new() });
        let (himo_id, word) = match op {
            Key(w) => (0, *w),
            Title(w) => (1, *w),
            Delete => {
                push(DecodedOp::Delete { eid });
                continue;
            }
        };
        let next = vids.len() as u32 + 1;
        let vid = *vids.entry(word).or_insert(next);
        push(DecodedOp::Vocab { vid, bytes: word.as_bytes().to_vec() });
        push(DecodedOp::Tie { eid, himo_id, value: vid as u64 });
    }
    out
}

/// `writes` を `order` の順に受けた新しい端末の行 (名前, 題)。
fn answer(case: &str, writes: &[Write], order: [u32; 3]) -> Vec<(String, String)> {
    let name = format!("issue1113-order-{case}-{}-{order:?}", std::process::id());
    let dir = Dir(PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name));
    std::fs::create_dir_all(&dir.0).unwrap();
    let tr = Arc::new(InMemoryTransport::new());
    for id in [1, 2, 3, 10] {
        tr.register_peer(id);
    }
    for author in [1, 2, 3] {
        tr.publish(author, records(writes, author, &mut HashMap::new()));
    }
    let mut b = Database::create_with_capacity(dir.0.join("db").to_str().unwrap(), 1 << 12).unwrap();
    b.table("t").tag("key").tag("title").primary_key("key").build().unwrap();
    b.enable_sync().unwrap();
    let db = b.finish_with_oplog(1 << 20).unwrap();
    db.engine().set_peer_id(10);
    let sync = Syncer::new(db.arc_engine(), tr.clone() as Arc<dyn Transport>);
    for author in order {
        sync.pull_once(author);
    }
    let t = db.get_table("t").unwrap();
    let text = |e, col| match t.entity(e).get(col) {
        Some(Value::Text(s)) => s,
        None => String::new(),
        v => panic!("{v:?}"),
    };
    let mut rows: Vec<_> = t.all().find().unwrap().into_iter().map(|e| (text(e, "key"), text(e, "title"))).collect();
    rows.sort();
    rows
}

fn same_in_every_order(case: &str, writes: &[Write], want: &[(&str, &str)]) {
    for order in ORDERS {
        let rows = answer(case, writes, order);
        let got: Vec<(&str, &str)> = rows.iter().map(|(k, t)| (&k[..], &t[..])).collect();
        assert_eq!(got, want, "{case}: 書き手 {order:?} の順に受けた");
    }
}

/// 同じ行へのより新しい 2 回目の削除は、 その名前を削除より前から持つ行へ広がる。 2 回の削除が 1 回の受信で届くと、 行は消える前に作り直した行と
/// 束ねられ、 1 回目の削除で切り離される。 前は、 切り離して消えた側に名前を残さず、 2 回目の削除が広がらなかった。
#[test]
fn a_later_second_delete_spreads_after_the_first_one_split_the_row() {
    let writes = [
        Write(2, (2, 50), Key("a")),
        Write(2, (2, 50), Delete),
        Write(1, (1, 42), Key("a")), // 2:50 の削除を見て作り直した
        Write(2, (2, 50), Delete),   // 消えた行をもう一度消した (0.41.3 以前の端末は、 新しい時刻の削除を配る)
    ];
    same_in_every_order("second_delete", &writes, &[]);
}

/// 消えた行の名前は、 削除より前に持っていた物だけが消える。 前は、 削除を先に受けた端末で、 削除より後の改名の名前まで消した。
#[test]
fn a_delete_does_not_spread_to_a_name_taken_after_it() {
    let writes = [
        Write(1, (1, 80), Key("c")),
        Write(2, (2, 77), Key("b")),
        Write(2, (2, 77), Key("a")),
        Write(1, (1, 80), Key("a")), // 2:77 と同じデッキになる
        Write(2, (2, 77), Delete),   // 1:80 も消える
        Write(2, (2, 84), Key("b")), // 作り直した
        Write(2, (1, 80), Delete),
        Write(1, (1, 80), Key("b")), // 消えたことを知らない改名
    ];
    same_in_every_order("late_name", &writes, &[("b", "")]);
}

/// 改名で切り離した行に、 仮に付いて来ただけの identity を、 前の名前の削除で消さない。 前は、 名前の時刻で揃える前に削除を当てた。
#[test]
fn a_name_delete_waits_until_the_renamed_row_is_sorted_out() {
    let writes = [
        Write(1, (1, 85), Key("a")),
        Write(1, (1, 87), Key("c")),
        Write(2, (2, 85), Key("b")),
        Write(1, (1, 85), Key("b")), // 2:85 と同じデッキになる
        Write(2, (2, 86), Key("a")), // 改名の後の新しいデッキ
        Write(2, (2, 85), Delete),   // 1:85 も消える
        Write(2, (2, 86), Key("c")), // 1:87 と同じデッキになる
        Write(1, (1, 87), Key("d")),
    ];
    same_in_every_order("tag_along", &writes, &[("d", "")]);
}

/// 作成より先に他の列だけ届いた行は、 いつから今の名前だったか分からない。 前は、 畳む時に作成から今の名前だったと読み、 別のデッキの改名
/// より前から一緒だったことにして、 改名した行を 1 つに混ぜたまま残した。
#[test]
fn a_row_whose_creation_has_not_arrived_is_not_folded_into_an_older_deck() {
    let writes = [
        Write(1, (1, 2), Key("b")),
        Write(3, (3, 82), Key("c")),
        Write(2, (1, 2), Title("x")),
        Write(3, (3, 82), Key("a")),
        Write(2, (1, 2), Key("c")), // 3:82 が改名した後にその名前になった
        Write(2, (3, 82), Title("y")),
    ];
    same_in_every_order("unknown_birth", &writes, &[("a", "y"), ("c", "x")]);
}

/// 題だけが先に届く行を、 同じ受信の後ろにある名前で先に束ねる時、 間の削除を越えない。 前は、 削除で消える行に、 削除より後の名前で束ねた。 名前を
/// まだ書いていない identity が居て、 消える identity を名前の時刻で分けられず、 削除された名前を書いたことの無い identity まで消した。
#[test]
fn a_row_named_after_a_delete_is_not_bound_before_it() {
    let writes = [
        Write(2, (2, 19), Key("a")),
        Write(3, (3, 105), Key("a")), // 2:19 と同じデッキになる
        Write(2, (2, 103), Key("b")),
        Write(1, (1, 174), Key("c")),
        Write(3, (3, 105), Key("b")), // デッキごと 2:103 と同じデッキになる
        Write(2, (1, 174), Title("x")),
        Write(2, (2, 103), Delete), // b を書いた 3:105 も消える。 2:19 は残る
        Write(2, (1, 174), Key("b")),
    ];
    same_in_every_order("bound_over_a_delete", &writes, &[("a", ""), ("b", "x")]);
}
