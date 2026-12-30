//! Rebuild inventory totals from saved points after a restart, including a deleted
//! product and a new product using its old SKU. Only the points leave the database.
//!
//! Run `cargo run --locked -p enchudb-schema --example history_point`.
use enchudb_schema::{Database, HistoryPoint, Value};
use std::{error::Error, fs, io::Write, path::PathBuf, time::SystemTime};

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let stamp = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)?
        .as_nanos();
    let root = std::env::temp_dir().join(format!("enchu-inventory-{}-{stamp}", std::process::id()));
    fs::create_dir(&root)?;
    let root = Scratch(root);
    let database = root.0.join("inventory");
    let database = database.to_str().ok_or("expected a UTF-8 path")?;
    let saved = root.0.join("checks.ehp");

    {
        let mut db = Database::create_with_capacity(database, 4096)?;
        db.table("items")
            .number("sku")
            .number("qty")
            .number("price")
            .number("active")
            .primary_key("sku")
            .with_capacity(16)
            .history("sku")
            .history("qty")
            .history("price")
            .history("active")
            .build()?;
        let db = db.finish_with_oplog(8 << 20)?;
        let items = db.get_table("items").unwrap();
        let record = || items.history_point(&["sku", "qty", "price", "active"]);
        let add = |sku: i64, qty: i64, price: i64| {
            items
                .insert()
                .set("sku", sku)
                .set("qty", qty)
                .set("price", price)
                .set("active", 1)
                .commit()
        };
        let a = add(7, 5, 120)?;
        let b = add(8, 2, 200)?;
        let mut points = vec![record()?];
        items.entity(a).set("qty", 2).commit()?;
        points.push(record()?);
        items.entity(a).set("price", 100).commit()?;
        points.push(record()?);
        points.push(record()?); // no change
        items.entity(b).set("active", 0).commit()?;
        points.push(record()?);
        items.entity(a).delete()?;
        points.push(record()?);
        let later = add(7, 3, 150)?;
        assert_ne!(a, later);
        points.push(record()?);

        // A point refers to the retained history. Persist that history before exporting it.
        db.engine().oplog_sync()?;
        let series = HistoryPoint::encode_series(&points)?;
        let mut file = fs::File::create_new(&saved)?;
        file.write_all(&series)?;
        file.sync_all()?;
        println!("{} checks in {} bytes", points.len(), series.len());
    }

    let db = Database::open_readonly(database)?;
    let items = db.get_table("items").unwrap();
    let points = HistoryPoint::decode_series(&fs::read(saved)?)?;
    let mut result = vec![];
    println!("check  products  units  value");
    for (index, point) in points.iter().enumerate() {
        let at = items.at_history_point(point);
        // Resolve the past IDs at the same point. The current owner of SKU 7 has changed.
        let rows = at.where_eq("active", 1)?;
        let count = at.count_eq("active", 1)?;
        assert_eq!(count, rows.len());
        let (mut units, mut value) = (0i64, 0i64);
        for row in rows {
            let fields = at.get_many(row, &["qty", "price"])?;
            let [Some(Value::Number(q)), Some(Value::Number(p))] = fields.as_slice() else {
                return Err("an active product needs a quantity and a price".into());
            };
            units += q;
            value += q * p;
        }
        println!("{:5}  {count:8}  {units:5}  {value:5}", index + 1);
        result.push((count, units, value));
    }
    assert_eq!(
        result,
        [
            (2, 7, 1000),
            (2, 4, 640),
            (2, 4, 600),
            (2, 4, 600),
            (1, 2, 200),
            (0, 0, 0),
            (1, 3, 450)
        ]
    );
    Ok(())
}
