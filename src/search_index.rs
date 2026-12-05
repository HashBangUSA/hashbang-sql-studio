use crate::models::QueryResult;
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone)]
pub struct SearchHit {
    pub table: String,
    pub row_index: usize,
    pub col_index: usize,
    pub col_name: String,
    pub snippet: String,
}

#[derive(Debug, Default)]
pub struct TableSearchIndex {
    /// Lowercase token -> list of (table, row, col)
    inverted: HashMap<String, Vec<(String, usize, usize)>>,
    /// Cached cell values for snippet rendering
    cells: HashMap<(String, usize, usize), (String, String)>,
    pub indexed_tokens: usize,
    pub indexed_cells: usize,
}

impl TableSearchIndex {
    pub fn index_table(&mut self, table: &str, result: &QueryResult) {
        // Remove previous entries for this table
        self.cells.retain(|(t, _, _), _| t != table);
        for postings in self.inverted.values_mut() {
            postings.retain(|(t, _, _)| t != table);
        }
        self.inverted.retain(|_, v| !v.is_empty());

        for (r_idx, row) in result.rows.iter().enumerate() {
            for (c_idx, cell) in row.iter().enumerate() {
                let col_name = result
                    .columns
                    .get(c_idx)
                    .cloned()
                    .unwrap_or_else(|| format!("col_{c_idx}"));
                self.cells.insert(
                    (table.to_string(), r_idx, c_idx),
                    (col_name.clone(), cell.clone()),
                );

                for token in tokenize(cell)
                    .into_iter()
                    .chain(tokenize(&col_name))
                    .chain(tokenize(table))
                {
                    self.inverted
                        .entry(token)
                        .or_default()
                        .push((table.to_string(), r_idx, c_idx));
                }
            }
        }

        self.indexed_tokens = self.inverted.len();
        self.indexed_cells = self.cells.len();
    }

    pub fn search(&self, query: &str, max_hits: usize) -> Vec<SearchHit> {
        let q = query.trim().to_lowercase();
        if q.is_empty() {
            return Vec::new();
        }

        let mut seen = HashSet::new();
        let mut hits = Vec::new();

        // Fast prefix match over inverted index tokens
        for (token, postings) in &self.inverted {
            if token.contains(&q) {
                for (table, r_idx, c_idx) in postings {
                    if seen.insert((table.clone(), *r_idx, *c_idx)) {
                        if let Some((col_name, val)) =
                            self.cells.get(&(table.clone(), *r_idx, *c_idx))
                        {
                            hits.push(SearchHit {
                                table: table.clone(),
                                row_index: *r_idx,
                                col_index: *c_idx,
                                col_name: col_name.clone(),
                                snippet: val.clone(),
                            });
                            if hits.len() >= max_hits {
                                return hits;
                            }
                        }
                    }
                }
            }
        }

        hits
    }
}

fn tokenize(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| !c.is_alphanumeric() && c != '_' && c != '@' && c != '.')
        .filter(|s| s.len() >= 2)
        .map(|s| s.to_string())
        .collect()
}
