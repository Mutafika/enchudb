//! #1147: `.order(via, key, ..)` を宣言した表の、 ref の先の条件 + key の範囲の購読: 範囲の違う購読をやめた後に ref の先が変わると、 やめた範囲に
//! 居た row の記録が古いまま残り、 同じ範囲で購読し直すと居ない row を数え (`count` / `members`)、 その後に ref の先が戻っても差分が
//! 届かなかった。
use enchudb_schema::{Database, LiveQuery, Value};
use std::collections::BTreeSet;

#[test]
fn a_range_subscribed_again_after_the_company_moved_sees_the_truth() {
    let path = std::env::temp_dir().join(format!("enchudb_issue1147_{}", std::process::id()));
    let path = path.to_str().unwrap().to_string();
    let _ = std::fs::remove_dir_all(&path);
    {
        let mut db = Database::create_growable_tiny(&path).unwrap();
        db.table("companies").number("id").tag("city").primary_key("id").build().unwrap();
        db.table("users")
            .number("id")
            .number("age")
            .ref_to("company", "companies")
            .order("company", "age", &[20])
            .primary_key("id")
            .build()
            .unwrap();
        let (c, u) = (db.get_table("companies").unwrap(), db.get_table("users").unwrap());
        let c0 = c.insert().set("id", 0i64).set("city", "A").commit().unwrap();
        let u0 = u.insert().set("id", 0i64).set("age", 10i64).set("company", Value::Ref(c0)).commit().unwrap();
        let sub = |lo: i64, hi: i64| u.where_eq("company.city", "A").where_range("age", lo, hi).subscribe().unwrap();
        let step = |q: &LiveQuery, seen: &mut BTreeSet<u64>| {
            let d = q.poll();
            d.removed.iter().for_each(|e| _ = seen.remove(e));
            seen.extend(d.added);
            assert_eq!(q.count(), seen.len());
            assert_eq!(q.members(), seen.iter().copied().collect::<Vec<_>>());
            seen.clone()
        };
        let (young, old) = (sub(5, 15), sub(30, 40));
        assert_eq!(step(&young, &mut BTreeSet::new()), BTreeSet::from([u0]));
        assert!(step(&old, &mut BTreeSet::new()).is_empty());
        drop(young);
        c.entity(c0).set("city", "B").commit().unwrap();
        assert!(step(&old, &mut BTreeSet::new()).is_empty());

        let (young, mut seen) = (sub(5, 15), BTreeSet::new());
        assert!(step(&young, &mut seen).is_empty(), "B 街に移った会社の社員が居る");
        c.entity(c0).set("city", "A").commit().unwrap();
        assert_eq!(step(&young, &mut seen), BTreeSet::from([u0]), "会社が戻ったのに届かない");
    }
    let _ = std::fs::remove_dir_all(&path);
}
