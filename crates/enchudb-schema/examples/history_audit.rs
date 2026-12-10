//! Audit log with row-level history: "what changed when" for one ticket.
//!
//! Run: `cargo run -q --release -p enchudb-schema --example history_audit`
use enchudb_schema::{Database, RowVersion, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// "Now" in the clock the history uses. The docs only say "wall-clock ms", so we
/// assume Unix-epoch milliseconds (std::time::SystemTime).
fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

fn show(v: &Option<Value>) -> String {
    match v {
        None => "(none)".into(),
        Some(Value::Text(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(other) => format!("{other:?}"),
    }
}

fn step(label: &str, t0: u64) {
    println!("  t+{:>3} ms  {label}", now_ms() - t0);
    std::thread::sleep(Duration::from_millis(5)); // make the timestamps differ
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("enchu_history_audit_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let path = dir.to_str().unwrap();

    // A DB is a directory. No WAL here: the history docs say writes without a WAL
    // are stamped with the "engine clock" (wall-clock ms, kept monotonic per column).
    let mut db = Database::create(path)?;
    let tickets = db
        .table("tickets")
        .number("id")
        .tag("status")
        .tag("assignee")
        .number("priority")
        .primary_key("id")
        .history("status") // .history() is per column; declare each column to audit
        .history("assignee")
        .history("priority")
        .build()?;

    let t0 = now_ms();
    println!("changes:");
    let t1 = tickets.insert().set("id", 1i64).set("status", "open")
        .set("assignee", "alice").set("priority", 3i64).commit()?;
    let t2 = tickets.insert().set("id", 2i64).set("status", "open")
        .set("assignee", "carol").set("priority", 2i64).commit()?;
    step("insert #1 open/alice/p3, #2 open/carol/p2", t0);
    tickets.entity(t1).set("status", "in_progress").commit()?;
    step("#1 status -> in_progress", t0);
    tickets.entity(t1).update().set("assignee", "bob").set("priority", 1i64).commit()?;
    step("#1 assignee -> bob, priority -> 1 (one commit)", t0);
    // AS OF ms includes every change made *within* that ms, so leave a gap after
    // taking the timestamp (otherwise the next write can land in the same ms).
    let mid = now_ms();
    std::thread::sleep(Duration::from_millis(2));
    tickets.entity(t1).set("status", "closed").commit()?;
    step("#1 status -> closed", t0);
    tickets.entity(t2).delete()?;
    step("#2 deleted", t0);

    // "What changed when" for ticket #1: every version of every audited column,
    // merged into one timeline ordered by start time.
    let mut rows: Vec<(String, RowVersion)> = Vec::new();
    for col in ["status", "assignee", "priority"] {
        for v in tickets.for_system_time_all().versions(t1, col)? {
            rows.push((col.to_string(), v));
        }
    }
    rows.sort_by_key(|(c, v)| (v.sys_start_ms, c.clone()));
    println!("\nticket #1 timeline (times relative to t0):");
    for (col, v) in &rows {
        let end = v.sys_end_ms.map_or("now".into(), |e| format!("t+{}", e as i64 - t0 as i64));
        let mut flags = String::new();
        if v.from_history_start { flags.push_str(" [from_history_start]"); }
        if v.uncertain { flags.push_str(" [uncertain]"); }
        if v.deleted { flags.push_str(" [deleted]"); }
        println!("  {:<9}= {:<12} [t+{}, {}){flags}",
            col, show(&v.value), v.sys_start_ms as i64 - t0 as i64, end);
    }

    // The deleted ticket #2 can still be read through its old eid.
    println!("\nticket #2 status versions:");
    for v in tickets.for_system_time_all().versions(t2, "status")? {
        println!("  {:<12} deleted={} [t+{}, {:?})", show(&v.value), v.deleted,
            v.sys_start_ms as i64 - t0 as i64, v.sys_end_ms.map(|e| e as i64 - t0 as i64));
    }

    // Whole row as of a past moment.
    let then = tickets.for_system_time_as_of(mid).get_many(t1, &["status", "assignee", "priority"])?;
    println!("\nticket #1 as of t+{}: {:?}", mid - t0, then.iter().map(show).collect::<Vec<_>>());

    // WHO changed it? RowVersion has no author / peer / session field, and the
    // history API takes no "who" on write. The versions() doc says "who changed what
    // when is the sequence of versions", but nothing in a version says who. To audit
    // "who", the app must store it itself, e.g. a `changed_by` column with .history(),
    // written in the same commit as every change.
    println!("\nwho changed it: not available from the history API (see comment)");

    drop(tickets);
    drop(db);
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
