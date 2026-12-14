//! 列の履歴 (sync する DB) の移行の fixture: 0.41 の DB を作って答えを控え (`make`)、 新しい版で開いて同じ答えか確かめる (`check`)。
//!
//! - `column_history_fixture make <dir> [trim]`: 受け手 (peer 2) の DB を `<dir>` に作り、 書き手 1 / 3 / 5 の record を受けて (場所の
//!   使い回し・削除より前の遅れた書き込み・2 人の削除 (削除の時刻が `dels.log` にだけ在る行も)・値の無いまま消えた行・LWW で負けた
//!   書き込み・自分の行)、 きれいに閉じる。 答え
//!   (行ごとの時点の値と版の並び、 値ごとの時点の行集合) を `<dir>.answers` に置く。 `trim` なら確定の線を置いて古い履歴を捨てる
//! - `column_history_fixture check <dir>`: `<dir>` を開き (0.41 の DB なら他の peer の行を棚へ移す)、 答えを `<dir>.answers` と比べる。
//!   違えば行を出して exit 1
//!
//! 行集合は世界番号に直して比べる (消えた他の peer の行の番号は、 0.41 はこの DB の番号、 棚の形は世界番号: どちらも
//! `history_row_of` が返す番号)。 0.41.1 の tag の worktree でも組める (同じ API だけを使う)。
use std::sync::Arc;

use enchudb_engine::history::pack;
use enchudb_engine::transport::{InMemoryTransport, Transport, WireRecord};
use enchudb_engine::{Engine, ValueType};
use enchudb_oplog::oplog::DecodedOp;
use enchudb_oplog::{EntityId, Hlc, PeerId};
use enchudb_sync::Syncer;

const CAP: usize = 16 * 1024 * 1024;
const COLS: [&str; 2] = ["notes.note", "notes.aux"];

fn h(wall: u64, peer: PeerId) -> Hlc {
    Hlc { wall, logical: 0, peer }
}

fn tie(at: Hlc, world: EntityId, hid: u16, value: u64) -> WireRecord {
    WireRecord::unsigned(at, at.peer, DecodedOp::Tie { eid: world, himo_id: hid, value })
}

fn delete(at: Hlc, world: EntityId) -> WireRecord {
    WireRecord::unsigned(at, at.peer, DecodedOp::Delete { eid: world })
}

fn make(dir: &str, trim: bool) -> (u64, Vec<EntityId>) {
    let _ = std::fs::remove_dir_all(dir);
    let mut e = Engine::create_with_capacity(dir, 4096).unwrap();
    e.define_table("notes", 7).unwrap();
    e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
    e.define_himo_in("notes", "aux", ValueType::Number, 0).unwrap();
    e.define_himo_in("notes", "plain", ValueType::Number, 0).unwrap();
    e.enable_sync_tables().unwrap();
    let rest = e.remaining_eid_capacity();
    if rest > 0 {
        e.define_table("pad", rest).unwrap();
    }
    let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
    eng.set_peer_id(2);
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = Syncer::new(eng.clone(), transport.clone());
    let recv = |recs: Vec<WireRecord>| {
        let author = recs[0].author_peer;
        transport.publish(author, recs);
        syncer.pull_once(author);
    };
    let (note, aux, plain) = (eng.himo_id(COLS[0]).unwrap() as u16, eng.himo_id(COLS[1]).unwrap() as u16, eng.himo_id("notes.plain").unwrap() as u16);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
    // P (9 の行): 宣言より前に届いた行 (宣言の時の値が棚の最初の entry)
    let p = enchudb_oplog::make_eid(9, 0);
    recv(vec![tie(h(now - 1_000, 9), p, note, 11), tie(h(now - 999, 9), p, aux, 12)]);
    // trim: 区間を小さく (16 件) して、 古い履歴を捨てると区間が本当に落ちる
    for c in COLS {
        let r = if trim { eng.declare_history_with_sections(c, 4) } else { eng.declare_history(c) };
        assert_eq!(r, Ok(true));
    }
    let base = now + 5_000;
    let (a, b, c, d) = (enchudb_oplog::make_eid(1, 0), enchudb_oplog::make_eid(1, 1), enchudb_oplog::make_eid(3, 0), enchudb_oplog::make_eid(1, 2));
    let e = enchudb_oplog::make_eid(1, 3);
    // 書き手ごとに HLC の順で受ける (書き手の流れが戻ると受け手は落とす)。
    // A (1 の行): 1 が作って (note 1, aux 9) t20 に消す。 3 は t10 に書く。 場所を使い回した後に 7 の遅れた書き込み (aux t12、 削除より前)
    // と 5 の削除 (t40) が届く。 B (1 の行): 生きている行、 5 の LWW で負ける書き込み (t24)。 C (3 の行): 5 の負ける書き込み (t12)。
    // D (1 の行): 宣言した列に値の無いまま 1 (t30) と 5 (t35) に消され、 使い回した後に 7 の遅れた書き込み (note t28)。
    // E (1 の行): 宣言した列に値の無いまま 1 (t31) と 5 (t36) に消され、 遅れた書き込みは来ない (削除の時刻は `dels.log` にだけ在る)
    recv(vec![
        tie(h(base, 1), a, note, 1),
        tie(h(base + 1, 1), a, aux, 9),
        tie(h(base + 2, 1), d, plain, 9),
        tie(h(base + 3, 1), e, plain, 8),
        tie(h(base + 5, 1), b, note, 5),
    ]);
    recv(vec![tie(h(base + 10, 3), a, note, 2), tie(h(base + 15, 3), c, note, 7), tie(h(base + 16, 3), c, aux, 4)]);
    recv(vec![tie(h(base + 12, 5), c, note, 8), tie(h(base + 24, 5), b, note, 7)]);
    recv(vec![delete(h(base + 20, 1), a), tie(h(base + 25, 1), b, note, 6), tie(h(base + 26, 1), b, aux, 3), delete(h(base + 30, 1), d), delete(h(base + 31, 1), e)]);
    // 自分の行で表を埋める (消えた A / D の場所を使い回す)
    let mut own = Vec::new();
    for i in 0..8u32 {
        let Ok(r) = eng.entity_in("notes") else { break };
        eng.tie_to(r, COLS[0], 100 + i);
        eng.oplog_commit();
        own.push(r);
    }
    // 1 つは書き換える
    if let Some(&r) = own.first() {
        eng.tie_to(r, COLS[0], 120u32);
        eng.oplog_commit();
    }
    // 自分の行を 1 つ残して消し、 もう一度埋める (A / D の場所は 2 回使い回す: 場所の前の住人の記録は自分の行、 A / D は gone.log だけ)
    for &r in own.iter().skip(1) {
        eng.delete(r);
        eng.oplog_commit();
    }
    for i in 0..8u32 {
        let Ok(r) = eng.entity_in("notes") else { break };
        eng.tie_to(r, COLS[0], 110 + i);
        eng.oplog_commit();
        own.push(r);
    }
    recv(vec![tie(h(base + 12, 7), a, aux, 2), tie(h(base + 28, 7), d, note, 3)]);
    recv(vec![delete(h(base + 35, 5), d), delete(h(base + 36, 5), e), delete(h(base + 40, 5), a)]);
    eng.oplog_sync().unwrap();
    if trim {
        eng.set_history_received_line(h(base + 45, 0));
        for c in COLS {
            eng.delete_history_before(c, pack(h(base + 45, 0))).unwrap();
        }
    }
    let mut worlds = vec![a, b, c, d, e, p];
    worlds.extend(own.iter().copied());
    drop(syncer);
    eng.flush_clean().unwrap();
    drop(eng);
    (base, worlds)
}

fn answers(eng: &Engine, base: u64, worlds: &[EntityId]) -> Vec<String> {
    let mut out = Vec::new();
    // 行の番号 → 世界番号 (行集合を世界番号に直す)
    let rows: Vec<(EntityId, EntityId)> = worlds.iter().filter_map(|&w| eng.history_row_of(w).map(|r| (r, w))).collect();
    let canon = |e: EntityId| rows.iter().find(|x| x.0 == e).map_or(format!("?{e:x}"), |x| format!("{:x}", x.1));
    for col in COLS {
        for &w in worlds {
            let Some(r) = eng.history_row_of(w) else {
                out.push(format!("row {col} {w:x} none"));
                continue;
            };
            for d in 0..=50u64 {
                let t = pack(h(base + d, 0));
                let at = match eng.value_at(r, col, t) {
                    Ok(a) => format!("{:?} {:?} {}", a.value, a.seq, a.uncertain),
                    Err(e) => format!("err {e:?}"),
                };
                out.push(format!("at {col} {w:x} +{d} {at}"));
            }
            let hs = match eng.history(r, col) {
                Ok(v) => v.iter().map(|c| format!("({},{:?},{},{},{},{})", c.time, c.value, c.seq, c.observed, c.deleted, c.base)).collect::<Vec<_>>().join(" "),
                Err(e) => format!("err {e:?}"),
            };
            out.push(format!("history {col} {w:x} {hs}"));
        }
        for v in (1..=12u64).chain(100..=120) {
            for d in (0..=50u64).step_by(2) {
                let t = pack(h(base + d, 0));
                let p = match eng.pull_at(col, v, t) {
                    Ok(rs) => {
                        let mut s: Vec<String> = rs.into_iter().map(canon).collect();
                        s.sort();
                        s.join(",")
                    }
                    Err(e) => format!("err {e:?}"),
                };
                out.push(format!("pull {col} {v} +{d} {p}"));
            }
        }
    }
    out
}

/// `<dir>` を開いて答えを `<dir>.answers` と比べる: (比べた数, 違った数, 消えた他の peer の行を世界番号で返すようになった行集合の数)。
#[allow(dead_code)]
pub fn check(dir: &str) -> (usize, usize, usize) {
    let ans = format!("{dir}.answers");
    let text = std::fs::read_to_string(&ans).unwrap();
    let mut it = text.lines();
    let base: u64 = it.next().unwrap().strip_prefix("base ").unwrap().parse().unwrap();
    let worlds: Vec<EntityId> =
        it.next().unwrap().strip_prefix("worlds ").unwrap().split(',').map(|x| u64::from_str_radix(x, 16).unwrap()).collect();
    let want: Vec<&str> = it.collect();
    let eng = Engine::open_concurrent_with_oplog(&dir, CAP).unwrap();
    eng.set_peer_id(2);
    let got = answers(&eng, base, &worlds);
    // 0.41 が引けなかった行 (場所を使い回した後に確定の線が削除を越えて忘れた、 消えた他の peer の行: `history_row_of` が None) は、
    // 棚の形では世界番号で引ける (答えが増える)。 その行の答えは比べない
    let key = |l: &str| l.splitn(5, ' ').take(if l.starts_with("history") { 3 } else { 4 }).collect::<Vec<_>>().join(" ");
    let none: Vec<String> = want.iter().filter(|l| l.starts_with("row ") && l.ends_with(" none")).map(|l| l.splitn(4, ' ').take(3).collect::<Vec<_>>()[1..].join(" ")).collect();
    let skipped = |l: &str| {
        let t: Vec<&str> = l.splitn(4, ' ').collect();
        (t[0] == "at" || t[0] == "history" || t[0] == "row") && none.iter().any(|n| *n == format!("{} {}", t[1], t[2]))
    };
    let want: Vec<&str> = want.into_iter().filter(|l| !skipped(l)).collect();
    let got: Vec<&String> = got.iter().filter(|l| !skipped(l)).collect();
    for n in &none {
        println!("not found by 0.41 (skipped): {n}");
    }
    // 行集合の、 0.41 が世界番号に直せなかった行 (`?` + この DB の番号) と、 棚の形がその行を返す世界番号は同じ行 (消えた他の
    // peer の行を世界番号で返す約束): どちらも `<gone>` に直して比べ、 数える
    let gone_w: Vec<String> = none.iter().map(|n| n.split(' ').nth(1).unwrap_or("").to_string()).collect();
    let norm_old = |l: &str| -> String {
        if !l.starts_with("pull ") {
            return l.to_string();
        }
        let (head, list) = l.rsplit_once(' ').unwrap_or((l, ""));
        let v: Vec<&str> = list.split(',').map(|x| if x.starts_with('?') { "<gone>" } else { x }).collect();
        format!("{head} {}", v.join(","))
    };
    let norm_new = |l: &str| -> String {
        if !l.starts_with("pull ") {
            return l.to_string();
        }
        let (head, list) = l.rsplit_once(' ').unwrap_or((l, ""));
        let mut v: Vec<&str> = list.split(',').map(|x| if gone_w.iter().any(|g| g == x) { "<gone>" } else { x }).collect();
        v.sort();
        format!("{head} {}", v.join(","))
    };
    let mut renamed = 0;
    let mut bad = 0;
    for (i, (x, y)) in want.iter().zip(got.iter()).enumerate() {
        if x != y && key(x) == key(y) && norm_old(x) == norm_new(y) {
            renamed += 1;
            continue;
        }
        if key(x) != key(y) || x != y {
            bad += 1;
            if bad <= 40 {
                println!("line {i}:\n  0.41: {x}\n  now:  {y}");
            }
        }
    }
    if want.len() != got.len() {
        println!("answer count differs: {} vs {}", want.len(), got.len());
        bad += 1;
    }
    println!("checked {} answers, {bad} differ ({renamed} row sets name a gone row of another peer by its world number instead of the local number)", got.len());
    drop(eng);
    (got.len(), bad, renamed)
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let mode = a.get(1).map(String::as_str).unwrap_or("");
    let dir = a.get(2).cloned().expect("dir");
    let ans = format!("{dir}.answers");
    match mode {
        "make" => {
            let (base, worlds) = make(&dir, a.get(3).is_some_and(|x| x == "trim"));
            let eng = Engine::open_concurrent_with_oplog(&dir, CAP).unwrap();
            eng.set_peer_id(2);
            let mut lines = vec![format!("base {base}"), format!("worlds {}", worlds.iter().map(|w| format!("{w:x}")).collect::<Vec<_>>().join(","))];
            lines.extend(answers(&eng, base, &worlds));
            drop(eng);
            std::fs::write(&ans, lines.join("\n") + "\n").unwrap();
            println!("made {dir} ({} answers)", lines.len());
        }
        "check" => {
            let (_, bad, _) = check(&dir);
            std::process::exit(if bad == 0 { 0 } else { 1 });
        }
        _ => eprintln!("usage: column_history_fixture make|check <dir> [trim]"),
    }
}
