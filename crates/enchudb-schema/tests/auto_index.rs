//! 自動の並び (0.44.0): 同じ相手を絞り込み続けると engine がその相手の行だけを並べて持つ。 公開の口だけを使い、 既定のつまみのままで、
//! 答えが手元の表と同じこと・並びが実際にできること・上限 0 で消えること・開き直しても同じ答えになることを見る。
use enchudb_schema::{Database, EntityId, Table, Value};

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    }
}

#[derive(Clone, Copy)]
struct Row {
    author: i64,
    team: usize,
    score: Option<i64>,
    at: i64,
    status: usize,
}
const STATUS: [&str; 3] = ["open", "done", "draft"];
const AUTHORS: u64 = 4;

fn path(tag: &str) -> String {
    let p = std::env::temp_dir().join(format!("enchudb-auto-index-{tag}-{}", std::process::id())).to_string_lossy().to_string();
    let _ = std::fs::remove_dir_all(&p);
    p
}

fn row(r: &mut Rng) -> Row {
    Row {
        author: r.below(AUTHORS) as i64,
        team: r.below(3) as usize,
        score: (r.below(10) != 0).then(|| r.below(1000) as i64),
        at: r.below(2000) as i64 * 1_000_000_007 - 1_000_000_000_000,
        status: r.below(3) as usize,
    }
}

struct World {
    teams: Vec<EntityId>,
    /// 消した行は None。
    rows: Vec<(EntityId, Option<Row>)>,
}

impl World {
    fn add(&mut self, t: &Table, r: &mut Rng) {
        let x = row(r);
        let mut w = t.insert().set("id", self.rows.len() as i64).set("author", x.author).set("team", Value::Ref(self.teams[x.team])).set("at", x.at).set("status", STATUS[x.status]);
        if let Some(s) = x.score {
            w = w.set("score", s);
        }
        let e = w.commit().unwrap();
        self.rows.push((e, Some(x)));
    }

    /// 書き換え 1 つ (点・人・チーム・時刻・状態・消す・足す)。
    fn write(&mut self, t: &Table, r: &mut Rng) {
        let i = r.below(self.rows.len() as u64) as usize;
        let (e, Some(x)) = &mut self.rows[i] else { return self.add(t, r) };
        let new = row(r);
        let w = t.entity(*e).update();
        match r.below(8) {
            0 | 1 => (x.score = Some(new.at.rem_euclid(1000)), w.set("score", new.at.rem_euclid(1000))).1,
            2 | 3 => (x.author = new.author, w.set("author", new.author)).1,
            4 => (x.team = new.team, w.set("team", Value::Ref(self.teams[new.team]))).1,
            5 => (x.at = new.at, w.set("at", new.at)).1,
            6 => (x.status = new.status, w.set("status", STATUS[new.status])).1,
            _ => {
                t.entity(*e).delete().unwrap();
                self.rows[i].1 = None;
                return;
            }
        }
        .commit()
        .unwrap();
    }

    /// 6 つの形の検索を 1 回ずつ。 件数も同じ。
    fn read(&self, t: &Table, r: &mut Rng, when: &str) {
        let (a, team) = (r.below(AUTHORS) as i64, r.below(3) as usize);
        let (lo, st) = (r.below(1000) as i64, r.below(3) as usize);
        let (hi, from) = (lo + r.below(200) as i64, row(r).at);
        for q in 0..6 {
            let ask = || match q {
                0 => t.where_eq("author", a).where_range("score", lo, hi),
                1 => t.where_eq("author", a).where_eq("status", STATUS[st]),
                2 => t.where_eq("author", a).where_gt("at", from),
                3 => t.where_ref("team", self.teams[team]).where_range("score", lo, hi),
                4 => t.where_eq("author", a).where_range("score", lo, hi).where_eq("status", STATUS[st]),
                _ => t.where_ref("team", self.teams[team]).where_eq("author", a).where_eq("status", STATUS[st]),
            };
            let scored = |x: &Row| x.score.is_some_and(|s| lo <= s && s <= hi);
            let keep = |x: &Row| match q {
                0 => x.author == a && scored(x),
                1 => x.author == a && x.status == st,
                2 => x.author == a && x.at > from,
                3 => x.team == team && scored(x),
                4 => x.author == a && scored(x) && x.status == st,
                _ => x.team == team && x.author == a && x.status == st,
            };
            let mut want: Vec<EntityId> = self.rows.iter().filter(|(_, x)| x.as_ref().is_some_and(keep)).map(|x| x.0).collect();
            let mut got = ask().find().unwrap();
            want.sort_unstable();
            got.sort_unstable();
            assert_eq!(got, want, "{when}: 検索 {q}");
            assert_eq!(ask().count().unwrap(), want.len(), "{when}: 件数 {q}");
        }
    }
}

#[test]
fn answers_do_not_change_when_groups_get_ordered() {
    let (p, mut r) = (path("answers"), Rng(7));
    let mut w = World { teams: vec![], rows: vec![] };
    {
        let mut db = Database::create_growable_with_options(&p, 1 << 16, 8 << 20).unwrap();
        db.table("teams").number("id").primary_key("id").build().unwrap();
        db.table("posts").number("id").number("author").ref_to("team", "teams").number("score").bigint("at").tag("status").primary_key("id").build().unwrap();
        let (teams, t) = (db.get_table("teams").unwrap(), db.get_table("posts").unwrap());
        w.teams = (0..3).map(|i| teams.insert().set("id", i as i64).commit().unwrap()).collect();
        (0..3000).for_each(|_| w.add(&t, &mut r));
        for i in 0..300 {
            w.read(&t, &mut r, "書かずに");
            if i % 100 == 0 {
                assert!(i == 0 || db.engine().auto_index_stats().trees > 0);
            }
        }
        // 作った組 (人 → 点 / 状態 / 時刻、 チーム → 点) が全部できている
        let s = db.engine().auto_index_stats();
        assert!(s.trees >= 3 * AUTHORS as usize && s.bytes > 0 && s.bytes <= s.limit, "{s:?}");
        for _ in 0..400 {
            (0..5).for_each(|_| w.write(&t, &mut r));
            w.read(&t, &mut r, "書きながら");
        }
        assert!(db.engine().auto_index_stats().trees > 0);
        // 上限 0 = 捨てて、 もう作らない
        db.engine().set_auto_index_limit(0);
        for _ in 0..100 {
            w.write(&t, &mut r);
            w.read(&t, &mut r, "上限 0");
        }
        assert_eq!(db.engine().auto_index_stats(), Default::default());
        // 戻せばまたできる
        db.engine().set_auto_index_limit(1 << 20);
        (0..300).for_each(|_| w.read(&t, &mut r, "上限を戻して"));
        let s = db.engine().auto_index_stats();
        assert!(s.trees > 0 && s.bytes <= 1 << 20, "{s:?}");
    }
    // 並びは保存しない。 開き直しても答えは同じ
    let db = Database::open(&p).unwrap();
    let t = db.get_table("posts").unwrap();
    assert_eq!(db.engine().auto_index_stats().trees, 0);
    (0..150).for_each(|_| w.read(&t, &mut r, "開き直して"));
    assert!(db.engine().auto_index_stats().trees > 0);
    drop(db);
    let _ = std::fs::remove_dir_all(&p);
}
