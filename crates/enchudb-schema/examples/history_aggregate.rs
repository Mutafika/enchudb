//! Aggregation at a past time: "how many / which orders were open at time t?"
//!
//! Run: `cargo run -q --release -p enchudb-schema --example history_aggregate`
use enchudb_schema::{Database, TemporalError, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

// Unix-epoch ms; assumed to be the clock behind "壁時計の ms" in the docs.
fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}
fn pause() {
    std::thread::sleep(Duration::from_millis(5));
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("enchu_history_agg_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut db = Database::create(dir.to_str().unwrap())?;
    let orders = db
        .table("orders")
        .number("id")
        .tag("status")
        .number("amount") // no .history(): only its current value is kept
        .primary_key("id")
        .history("status")
        .history("id") // so a past answer can be mapped back to the order id even after a delete
        .build()?;

    // 6 orders, all open.
    let mut eids = Vec::new();
    for id in 1..=6i64 {
        eids.push(orders.insert().set("id", id).set("status", "open").set("amount", 10i64).commit()?);
    }
    pause();
    orders.entity(eids[0]).set("status", "shipped").commit()?; // #1 shipped
    orders.entity(eids[1]).set("status", "cancelled").commit()?; // #2 cancelled
    pause();
    let t = now_ms(); // the past moment we ask about: #3..#6 open
    pause();
    orders.entity(eids[2]).set("status", "shipped").commit()?; // #3 shipped
    orders.entity(eids[1]).set("status", "open").commit()?; // #2 re-opened
    orders.entity(eids[3]).delete()?; // #4 deleted
    pause();

    // The same question at t and now.
    let ids_at = |when: u64| -> Result<Vec<i64>, TemporalError> {
        let snap = orders.for_system_time_as_of(when);
        let mut ids = Vec::new();
        for eid in snap.where_eq("status", "open")? {
            if let Some(Value::Number(id)) = snap.get(eid, "id")? {
                ids.push(id);
            }
        }
        ids.sort();
        Ok(ids)
    };
    let then = orders.for_system_time_as_of(t);
    println!("open at t   : count={} ids={:?}", then.count_eq("status", "open")?, ids_at(t)?);
    let now = now_ms();
    println!("open at now : count={} ids={:?}",
        orders.for_system_time_as_of(now).count_eq("status", "open")?, ids_at(now)?);
    // Cross-check "now" against the ordinary (non-temporal) query.
    println!("open (find) : count={}", orders.where_eq("status", "open").count()?);
    for s in ["open", "shipped", "cancelled"] {
        println!("  {s:<9} at t={} now={}", then.count_eq("status", s)?,
            orders.for_system_time_as_of(now).count_eq("status", s)?);
    }

    // Asking about a time before the history started is an error, not an empty answer.
    let start = orders.history_starts_at("status")?;
    println!("\nhistory of status starts at t{:+} ms", start as i64 - t as i64);
    for when in [start - 1, 0] {
        match orders.for_system_time_as_of(when).count_eq("status", "open") {
            Ok(n) => println!("as of {when}: {n} (unexpected)"),
            Err(TemporalError::BeforeHistoryStart { starts_at_ms }) => {
                println!("as of {when}: before history (answerable from {starts_at_ms})")
            }
            Err(e) => println!("as of {when}: other error {e}"),
        }
    }
    // A column without .history() cannot be read in the past at all.
    match orders.for_system_time_as_of(t).count_eq("amount", 10i64) {
        Err(TemporalError::NoHistory(c)) => println!("no history on column {c:?}"),
        other => println!("amount: {other:?}"),
    }

    // Retention is the app's call (like MariaDB's DELETE HISTORY ... BEFORE SYSTEM_TIME): e.g. once a day,
    // drop versions older than 30 days. History is dropped in whole segments, so nothing goes yet here.
    let month_ago = now_ms().saturating_sub(30 * 24 * 3_600_000);
    println!("columns trimmed: {}", orders.delete_history_before(month_ago)?);
    drop(orders);

    drop(db);
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
