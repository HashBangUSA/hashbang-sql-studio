use crate::models::QueryResult;
use chrono::{DateTime, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum HeuristicKind {
    RegexMatch { pattern: String },
    NumericGreaterThan { column_contains: String, threshold: f64 },
    NullRatioExceeds { max_ratio: f64 },
    StatisticalOutlier { z_threshold: f64 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeuristicRule {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub severity: String,
    pub kind: HeuristicKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeuristicAlert {
    pub timestamp: DateTime<Utc>,
    pub rule_name: String,
    pub severity: String,
    pub table: String,
    pub row_index: Option<usize>,
    pub col_index: Option<usize>,
    pub message: String,
}

pub struct HeuristicEngine {
    pub rules: Vec<HeuristicRule>,
}

impl Default for HeuristicEngine {
    fn default() -> Self {
        Self {
            rules: vec![
                HeuristicRule {
                    id: "h_pii_email".into(),
                    name: "Exposed Email / Contact Pattern".into(),
                    enabled: true,
                    severity: "WARN".into(),
                    kind: HeuristicKind::RegexMatch {
                        pattern: r"(?i)[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}".into(),
                    },
                },
                HeuristicRule {
                    id: "h_error_state".into(),
                    name: "Degraded / Error / Critical Status".into(),
                    enabled: true,
                    severity: "HIGH".into(),
                    kind: HeuristicKind::RegexMatch {
                        pattern: r"(?i)\b(DEGRADED|CRITICAL|ERROR|FAILED|BREACH|OFFLINE)\b".into(),
                    },
                },
                HeuristicRule {
                    id: "h_high_load".into(),
                    name: "High Numeric Load (> 0.85)".into(),
                    enabled: true,
                    severity: "HIGH".into(),
                    kind: HeuristicKind::NumericGreaterThan {
                        column_contains: "load".into(),
                        threshold: 0.85,
                    },
                },
                HeuristicRule {
                    id: "h_null_ratio".into(),
                    name: "Excessive NULL Density (> 50%)".into(),
                    enabled: true,
                    severity: "INFO".into(),
                    kind: HeuristicKind::NullRatioExceeds { max_ratio: 0.50 },
                },
                HeuristicRule {
                    id: "h_outlier".into(),
                    name: "Numeric Z-Score Outlier (> 2.5σ)".into(),
                    enabled: true,
                    severity: "WARN".into(),
                    kind: HeuristicKind::StatisticalOutlier { z_threshold: 2.5 },
                },
            ],
        }
    }
}

impl HeuristicEngine {
    pub fn evaluate(
        &self,
        table: &str,
        result: &QueryResult,
    ) -> (Vec<HeuristicAlert>, HashSet<(usize, usize)>) {
        let mut alerts = Vec::new();
        let mut flagged_cells = HashSet::new();

        for rule in &self.rules {
            if !rule.enabled {
                continue;
            }
            match &rule.kind {
                HeuristicKind::RegexMatch { pattern } => {
                    if let Ok(re) = Regex::new(pattern) {
                        for (r_idx, row) in result.rows.iter().enumerate() {
                            for (c_idx, cell) in row.iter().enumerate() {
                                if re.is_match(cell) {
                                    flagged_cells.insert((r_idx, c_idx));
                                    alerts.push(HeuristicAlert {
                                        timestamp: Utc::now(),
                                        rule_name: rule.name.clone(),
                                        severity: rule.severity.clone(),
                                        table: table.to_string(),
                                        row_index: Some(r_idx),
                                        col_index: Some(c_idx),
                                        message: format!(
                                            "Row {} Col '{}' matched '{}': {}",
                                            r_idx,
                                            result.columns.get(c_idx).map(String::as_str).unwrap_or("?"),
                                            pattern,
                                            truncate(cell, 60)
                                        ),
                                    });
                                }
                            }
                        }
                    }
                }
                HeuristicKind::NumericGreaterThan {
                    column_contains,
                    threshold,
                } => {
                    for (c_idx, col_name) in result.columns.iter().enumerate() {
                        if !column_contains.is_empty()
                            && !col_name
                                .to_lowercase()
                                .contains(&column_contains.to_lowercase())
                        {
                            continue;
                        }
                        for (r_idx, row) in result.rows.iter().enumerate() {
                            if let Some(cell) = row.get(c_idx) {
                                if let Ok(v) = cell.trim().parse::<f64>() {
                                    if v > *threshold {
                                        flagged_cells.insert((r_idx, c_idx));
                                        alerts.push(HeuristicAlert {
                                            timestamp: Utc::now(),
                                            rule_name: rule.name.clone(),
                                            severity: rule.severity.clone(),
                                            table: table.to_string(),
                                            row_index: Some(r_idx),
                                            col_index: Some(c_idx),
                                            message: format!(
                                                "Row {} Col '{}' value {} > threshold {}",
                                                r_idx, col_name, v, threshold
                                            ),
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
                HeuristicKind::NullRatioExceeds { max_ratio } => {
                    if result.rows.is_empty() {
                        continue;
                    }
                    for (c_idx, col_name) in result.columns.iter().enumerate() {
                        let nulls = result
                            .rows
                            .iter()
                            .filter(|r| {
                                r.get(c_idx)
                                    .map(|v| v == "NULL" || v.is_empty())
                                    .unwrap_or(true)
                            })
                            .count();
                        let ratio = nulls as f64 / result.rows.len() as f64;
                        if ratio > *max_ratio {
                            alerts.push(HeuristicAlert {
                                timestamp: Utc::now(),
                                rule_name: rule.name.clone(),
                                severity: rule.severity.clone(),
                                table: table.to_string(),
                                row_index: None,
                                col_index: Some(c_idx),
                                message: format!(
                                    "Column '{}' has {:.1}% NULL/empty values ({}/{})",
                                    col_name,
                                    ratio * 100.0,
                                    nulls,
                                    result.rows.len()
                                ),
                            });
                        }
                    }
                }
                HeuristicKind::StatisticalOutlier { z_threshold } => {
                    for (c_idx, col_name) in result.columns.iter().enumerate() {
                        let nums: Vec<(usize, f64)> = result
                            .rows
                            .iter()
                            .enumerate()
                            .filter_map(|(r_idx, r)| {
                                r.get(c_idx)
                                    .and_then(|s| s.trim().parse::<f64>().ok())
                                    .map(|v| (r_idx, v))
                            })
                            .collect();
                        if nums.len() < 4 {
                            continue;
                        }
                        let mean = nums.iter().map(|(_, v)| *v).sum::<f64>() / nums.len() as f64;
                        let variance = nums
                            .iter()
                            .map(|(_, v)| (v - mean).powi(2))
                            .sum::<f64>()
                            / nums.len() as f64;
                        let std_dev = variance.sqrt();
                        if std_dev <= f64::EPSILON {
                            continue;
                        }
                        for (r_idx, v) in nums {
                            let z = (v - mean).abs() / std_dev;
                            if z > *z_threshold {
                                flagged_cells.insert((r_idx, c_idx));
                                alerts.push(HeuristicAlert {
                                    timestamp: Utc::now(),
                                    rule_name: rule.name.clone(),
                                    severity: rule.severity.clone(),
                                    table: table.to_string(),
                                    row_index: Some(r_idx),
                                    col_index: Some(c_idx),
                                    message: format!(
                                        "Row {} Col '{}' value {} is {:.2}σ from mean {:.2}",
                                        r_idx, col_name, v, z, mean
                                    ),
                                });
                            }
                        }
                    }
                }
            }
        }

        (alerts, flagged_cells)
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}...", &s[..max])
    }
}
