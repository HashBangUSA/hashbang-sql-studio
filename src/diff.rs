use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Default)]
pub struct TableDiff {
    pub added_rows: HashSet<usize>,
    pub modified_cells: HashSet<(usize, usize)>,
    pub deleted_keys: Vec<String>,
    pub total_changes: usize,
}

#[derive(Debug, Clone, Default)]
pub struct SnapshotTracker {
    snapshots: HashMap<String, HashMap<String, Vec<String>>>,
}

impl SnapshotTracker {
    /// Computes diff between previous snapshot of `table_name` and `new_rows`.
    /// Uses column 0 as the row key fallback if no explicit PK is available.
    pub fn compute_and_update(
        &mut self,
        table_name: &str,
        new_rows: &[Vec<String>],
    ) -> TableDiff {
        let mut diff = TableDiff::default();
        let mut new_map: HashMap<String, Vec<String>> = HashMap::with_capacity(new_rows.len());

        let prev_map = self.snapshots.get(table_name);

        for (r_idx, row) in new_rows.iter().enumerate() {
            let key = row
                .first()
                .cloned()
                .unwrap_or_else(|| format!("__row_{r_idx}"));
            if let Some(prev) = prev_map {
                match prev.get(&key) {
                    None => {
                        diff.added_rows.insert(r_idx);
                        diff.total_changes += 1;
                    }
                    Some(old_row) => {
                        for (c_idx, cell) in row.iter().enumerate() {
                            if old_row.get(c_idx) != Some(cell) {
                                diff.modified_cells.insert((r_idx, c_idx));
                                diff.total_changes += 1;
                            }
                        }
                    }
                }
            }
            new_map.insert(key, row.clone());
        }

        if let Some(prev) = prev_map {
            for old_key in prev.keys() {
                if !new_map.contains_key(old_key) {
                    diff.deleted_keys.push(old_key.clone());
                    diff.total_changes += 1;
                }
            }
        }

        self.snapshots.insert(table_name.to_string(), new_map);
        diff
    }
}
