use super::{Database, EntityId, EntityRef, LiveQuery, Query, SchemaError, TableInner, Value};
use std::collections::BTreeMap;

/// Membership changes plus changed column names for rows that stayed in the result.
#[derive(Debug, Default, PartialEq)]
pub struct ColumnDelta {
    pub added: Vec<EntityId>,
    pub removed: Vec<EntityId>,
    pub changed: Vec<(EntityId, Vec<String>)>,
}

/// A polling subscription. Holds the last observed projection of each matching row.
pub struct ColumnSubscription<'a> {
    db: &'a Database,
    table: &'a TableInner,
    live: LiveQuery,
    columns: Vec<&'a str>,
    rows: BTreeMap<EntityId, Vec<Option<Value>>>,
}

impl<'a> Query<'a> {
    /// Subscribe to membership and projected value changes, including Leaf text.
    /// Columns are local to this table. Names are resolved case-insensitively.
    pub fn subscribe_columns(
        self,
        columns: &[&str],
    ) -> Result<ColumnSubscription<'a>, SchemaError> {
        let mut names = Vec::new();
        for &name in columns {
            let col = self
                .table
                .col(name)
                .ok_or_else(|| SchemaError::UnknownColumn(name.into()))?;
            if !names.contains(&col.name.as_str()) {
                names.push(col.name.as_str());
            }
        }
        Ok(ColumnSubscription {
            db: self.db,
            table: self.table,
            live: self.subscribe()?,
            columns: names,
            rows: BTreeMap::new(),
        })
    }
}

impl ColumnSubscription<'_> {
    /// First poll reports all members as added. Subsequent polls compare values
    /// observed per row, coalescing intermediate edits. Cost scales with the entire
    /// matching projection. This is neither a durable log nor a cross-row snapshot.
    pub fn poll(&mut self) -> ColumnDelta {
        let delta = self.live.poll();
        for eid in &delta.removed {
            self.rows.remove(eid);
        }
        for &eid in &delta.added {
            self.rows.insert(eid, Vec::new());
        }
        let mut changed = Vec::new();
        for (&eid, old) in &mut self.rows {
            let current = EntityRef {
                db: self.db,
                table: self.table,
                eid,
            }
            .get_many(&self.columns);
            let names: Vec<_> = old
                .iter()
                .zip(&current)
                .zip(&self.columns)
                .filter(|((a, b), _)| a != b)
                .map(|(_, name)| name.to_string())
                .collect();
            if !names.is_empty() {
                changed.push((eid, names));
            }
            *old = current;
        }
        ColumnDelta {
            added: delta.added,
            removed: delta.removed,
            changed,
        }
    }
}
