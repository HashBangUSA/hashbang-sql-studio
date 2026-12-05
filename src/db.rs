use crate::models::{
    AccessMode, ColumnMeta, ConnectionProfile, DbDriver, NewColumnDraft, QueryResult, TableMeta,
    TlsMode,
};
use anyhow::{anyhow, Result};
use sqlx::mysql::{MySqlConnectOptions, MySqlPool, MySqlPoolOptions, MySqlRow, MySqlSslMode};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgRow, PgSslMode};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions, SqliteRow};
use sqlx::{Column, Executor, Row, TypeInfo, ValueRef};
use std::fs;
use std::path::Path;
use std::str::FromStr;
use std::time::Instant;

#[derive(Clone)]
pub enum ActivePool {
    Sqlite(SqlitePool),
    Postgres(PgPool),
    MySql(MySqlPool),
}

#[derive(Clone)]
pub struct DbSession {
    pub profile: ConnectionProfile,
    pub pool: ActivePool,
}

impl DbSession {
    pub async fn connect(profile: ConnectionProfile) -> Result<(Self, String)> {
        let start = Instant::now();
        let (pool, banner) = match profile.driver {
            DbDriver::Sqlite => {
                let db_path = if profile.database.trim().is_empty() {
                    "hashbang_demo.db".to_string()
                } else {
                    profile.database.clone()
                };
                let url = if db_path.starts_with("sqlite:") {
                    db_path
                } else {
                    format!("sqlite://{db_path}")
                };
                let mut opts = SqliteConnectOptions::from_str(&url)?.create_if_missing(true);
                if profile.access_mode == AccessMode::Guest {
                    opts = opts.read_only(true);
                }
                let pool = SqlitePoolOptions::new()
                    .max_connections(5)
                    .connect_with(opts)
                    .await?;
                let ver: (String,) = sqlx::query_as("SELECT sqlite_version()")
                    .fetch_one(&pool)
                    .await?;
                (
                    ActivePool::Sqlite(pool),
                    format!(
                        "Connected to SQLite {} ({}) in {} ms",
                        ver.0,
                        profile.access_mode.label(),
                        start.elapsed().as_millis()
                    ),
                )
            }
            DbDriver::Postgres => {
                let ssl_mode = match profile.tls_mode {
                    TlsMode::Disable => PgSslMode::Disable,
                    TlsMode::Prefer => PgSslMode::Prefer,
                    TlsMode::Require => PgSslMode::Require,
                    TlsMode::VerifyCa => PgSslMode::VerifyCa,
                    TlsMode::VerifyFull => PgSslMode::VerifyFull,
                };
                let (user, pass) = resolve_auth(&profile);
                let mut opts = PgConnectOptions::new()
                    .host(&profile.host)
                    .port(profile.port)
                    .database(&profile.database)
                    .username(&user)
                    .password(&pass)
                    .ssl_mode(ssl_mode);

                if let Some(ca) = &profile.ca_cert_path {
                    if !ca.trim().is_empty() {
                        opts = opts.ssl_root_cert(ca);
                    }
                }
                if let Some(cert) = &profile.client_cert_path {
                    if !cert.trim().is_empty() {
                        opts = opts.ssl_client_cert(cert);
                    }
                }
                if let Some(key) = &profile.client_key_path {
                    if !key.trim().is_empty() {
                        opts = opts.ssl_client_key(key);
                    }
                }

                let pool = PgPoolOptions::new()
                    .max_connections(5)
                    .connect_with(opts)
                    .await?;
                let ver: (String,) = sqlx::query_as("SELECT version()").fetch_one(&pool).await?;
                (
                    ActivePool::Postgres(pool),
                    format!(
                        "Connected to PostgreSQL [TLS: {}] ({}) in {} ms\nServer: {}",
                        profile.tls_mode.label(),
                        profile.access_mode.label(),
                        start.elapsed().as_millis(),
                        ver.0
                    ),
                )
            }
            DbDriver::MySql => {
                let ssl_mode = match profile.tls_mode {
                    TlsMode::Disable => MySqlSslMode::Disabled,
                    TlsMode::Prefer => MySqlSslMode::Preferred,
                    TlsMode::Require => MySqlSslMode::Required,
                    TlsMode::VerifyCa => MySqlSslMode::VerifyCa,
                    TlsMode::VerifyFull => MySqlSslMode::VerifyIdentity,
                };
                let (user, pass) = resolve_auth(&profile);
                let mut opts = MySqlConnectOptions::new()
                    .host(&profile.host)
                    .port(profile.port)
                    .database(&profile.database)
                    .username(&user)
                    .password(&pass)
                    .ssl_mode(ssl_mode);

                if let Some(ca) = &profile.ca_cert_path {
                    if !ca.trim().is_empty() {
                        opts = opts.ssl_ca(ca);
                    }
                }
                if let Some(cert) = &profile.client_cert_path {
                    if !cert.trim().is_empty() {
                        opts = opts.ssl_client_cert(cert);
                    }
                }
                if let Some(key) = &profile.client_key_path {
                    if !key.trim().is_empty() {
                        opts = opts.ssl_client_key(key);
                    }
                }

                let pool = MySqlPoolOptions::new()
                    .max_connections(5)
                    .connect_with(opts)
                    .await?;
                let ver: (String,) = sqlx::query_as("SELECT VERSION()").fetch_one(&pool).await?;
                (
                    ActivePool::MySql(pool),
                    format!(
                        "Connected to MySQL/MariaDB {} [TLS: {}] ({}) in {} ms",
                        ver.0,
                        profile.tls_mode.label(),
                        profile.access_mode.label(),
                        start.elapsed().as_millis()
                    ),
                )
            }
        };

        Ok((Self { profile, pool }, banner))
    }

    pub async fn seed_demo_sqlite(&self) -> Result<()> {
        if let ActivePool::Sqlite(pool) = &self.pool {
            let statements = [
                "CREATE TABLE IF NOT EXISTS nodes (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    hostname TEXT NOT NULL,
                    ip_address TEXT NOT NULL,
                    cpu_load REAL DEFAULT 0.15,
                    status TEXT NOT NULL DEFAULT 'ONLINE',
                    notes TEXT
                );",
                "CREATE TABLE IF NOT EXISTS audit_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    actor TEXT NOT NULL,
                    action TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    payload TEXT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                );",
                "INSERT INTO nodes (hostname, ip_address, cpu_load, status, notes)
                 SELECT 'edge-gw-01', '10.10.0.1', 0.24, 'ONLINE', 'Primary gateway'
                 WHERE NOT EXISTS (SELECT 1 FROM nodes);",
                "INSERT INTO nodes (hostname, ip_address, cpu_load, status, notes)
                 SELECT 'db-replica-02', '10.10.0.14', 0.91, 'DEGRADED', 'High load alert contact admin@hashbang.win'
                 WHERE (SELECT COUNT(*) FROM nodes) < 2;",
                "INSERT INTO audit_events (actor, action, severity, payload)
                 SELECT 'system', 'BOOT_COMPLETE', 'INFO', '{\"org\":\"Hash Bang LLC\"}'
                 WHERE NOT EXISTS (SELECT 1 FROM audit_events);",
            ];
            for stmt in statements {
                pool.execute(stmt).await?;
            }
        }
        Ok(())
    }

    pub async fn list_tables(&self) -> Result<Vec<TableMeta>> {
        match &self.pool {
            ActivePool::Sqlite(pool) => {
                let rows = sqlx::query(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
                )
                .fetch_all(pool)
                .await?;
                let mut tables = Vec::new();
                for r in rows {
                    let name: String = r.try_get(0)?;
                    let cols = self.describe_table(&name).await.unwrap_or_default();
                    let count_sql = format!("SELECT COUNT(*) FROM \"{}\"", escape_ident(&name));
                    let count = sqlx::query_scalar::<_, i64>(&count_sql)
                        .fetch_one(pool)
                        .await
                        .ok();
                    tables.push(TableMeta {
                        name,
                        row_count_estimate: count,
                        columns: cols,
                    });
                }
                Ok(tables)
            }
            ActivePool::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name",
                )
                .fetch_all(pool)
                .await?;
                let mut tables = Vec::new();
                for r in rows {
                    let name: String = r.try_get(0)?;
                    let cols = self.describe_table(&name).await.unwrap_or_default();
                    tables.push(TableMeta {
                        name,
                        row_count_estimate: None,
                        columns: cols,
                    });
                }
                Ok(tables)
            }
            ActivePool::MySql(pool) => {
                let rows = sqlx::query("SHOW TABLES").fetch_all(pool).await?;
                let mut tables = Vec::new();
                for r in rows {
                    let name: String = r.try_get(0)?;
                    let cols = self.describe_table(&name).await.unwrap_or_default();
                    tables.push(TableMeta {
                        name,
                        row_count_estimate: None,
                        columns: cols,
                    });
                }
                Ok(tables)
            }
        }
    }

    pub async fn describe_table(&self, table: &str) -> Result<Vec<ColumnMeta>> {
        match &self.pool {
            ActivePool::Sqlite(pool) => {
                let sql = format!("PRAGMA table_info(\"{}\")", escape_ident(table));
                let rows = sqlx::query(&sql).fetch_all(pool).await?;
                let mut cols = Vec::new();
                for r in rows {
                    let name: String = r.try_get("name")?;
                    let data_type: String = r.try_get("type").unwrap_or_default();
                    let notnull: i64 = r.try_get("notnull").unwrap_or(0);
                    let pk: i64 = r.try_get("pk").unwrap_or(0);
                    let dflt: Option<String> = r.try_get("dflt_value").ok();
                    cols.push(ColumnMeta {
                        name,
                        data_type,
                        nullable: notnull == 0,
                        is_primary_key: pk > 0,
                        default_value: dflt,
                    });
                }
                Ok(cols)
            }
            ActivePool::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT column_name, data_type, is_nullable, column_default
                     FROM information_schema.columns
                     WHERE table_schema = 'public' AND table_name = $1
                     ORDER BY ordinal_position",
                )
                .bind(table)
                .fetch_all(pool)
                .await?;
                let mut cols = Vec::new();
                for r in rows {
                    let name: String = r.try_get(0)?;
                    let data_type: String = r.try_get(1)?;
                    let nullable: String = r.try_get(2)?;
                    let dflt: Option<String> = r.try_get(3).ok();
                    cols.push(ColumnMeta {
                        name,
                        data_type,
                        nullable: nullable.eq_ignore_ascii_case("YES"),
                        is_primary_key: false,
                        default_value: dflt,
                    });
                }
                Ok(cols)
            }
            ActivePool::MySql(pool) => {
                let sql = format!("DESCRIBE `{}`", table.replace('`', "``"));
                let rows = sqlx::query(&sql).fetch_all(pool).await?;
                let mut cols = Vec::new();
                for r in rows {
                    let name: String = r.try_get(0)?;
                    let data_type: String = r.try_get(1)?;
                    let nullable: String = r.try_get(2)?;
                    let key: String = r.try_get(3).unwrap_or_default();
                    let dflt: Option<String> = r.try_get(4).ok();
                    cols.push(ColumnMeta {
                        name,
                        data_type,
                        nullable: nullable.eq_ignore_ascii_case("YES"),
                        is_primary_key: key == "PRI",
                        default_value: dflt,
                    });
                }
                Ok(cols)
            }
        }
    }

    pub async fn fetch_table_rows(&self, table: &str, limit: usize) -> Result<QueryResult> {
        let sql = match self.profile.driver {
            DbDriver::MySql => format!("SELECT * FROM `{}` LIMIT {}", table.replace('`', "``"), limit),
            _ => format!("SELECT * FROM \"{}\" LIMIT {}", escape_ident(table), limit),
        };
        self.execute_sql(&sql).await
    }

    pub async fn execute_sql(&self, sql: &str) -> Result<QueryResult> {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return Err(anyhow!("SQL statement is empty"));
        }

        if self.profile.access_mode == AccessMode::Guest && is_mutating_sql(trimmed) {
            return Err(anyhow!(
                "Guest mode is read-only. Switch to Standard or API Key mode to push/modify data."
            ));
        }

        let start = Instant::now();
        let is_select_like = {
            let upper = trimmed.to_uppercase();
            upper.starts_with("SELECT")
                || upper.starts_with("PRAGMA")
                || upper.starts_with("SHOW")
                || upper.starts_with("DESCRIBE")
                || upper.starts_with("EXPLAIN")
                || upper.starts_with("WITH")
        };

        match &self.pool {
            ActivePool::Sqlite(pool) => {
                if is_select_like {
                    let rows = sqlx::query(trimmed).fetch_all(pool).await?;
                    let elapsed = start.elapsed().as_millis();
                    let (columns, data) = decode_sqlite_rows(&rows);
                    let raw = format!(
                        "DRIVER=SQLite | STATUS=OK | ROWS={} | COLS={} | TIME={}ms",
                        data.len(),
                        columns.len(),
                        elapsed
                    );
                    Ok(QueryResult {
                        columns,
                        rows: data,
                        rows_affected: 0,
                        elapsed_ms: elapsed,
                        raw_response: raw,
                        executed_sql: trimmed.to_string(),
                    })
                } else {
                    let res = sqlx::query(trimmed).execute(pool).await?;
                    let elapsed = start.elapsed().as_millis();
                    let raw = format!(
                        "DRIVER=SQLite | STATUS=OK | ROWS_AFFECTED={} | LAST_ROWID={} | TIME={}ms",
                        res.rows_affected(),
                        res.last_insert_rowid(),
                        elapsed
                    );
                    Ok(QueryResult {
                        columns: vec![],
                        rows: vec![],
                        rows_affected: res.rows_affected(),
                        elapsed_ms: elapsed,
                        raw_response: raw,
                        executed_sql: trimmed.to_string(),
                    })
                }
            }
            ActivePool::Postgres(pool) => {
                if is_select_like {
                    let rows = sqlx::query(trimmed).fetch_all(pool).await?;
                    let elapsed = start.elapsed().as_millis();
                    let (columns, data) = decode_pg_rows(&rows);
                    let raw = format!(
                        "DRIVER=PostgreSQL | STATUS=OK | ROWS={} | COLS={} | TIME={}ms",
                        data.len(),
                        columns.len(),
                        elapsed
                    );
                    Ok(QueryResult {
                        columns,
                        rows: data,
                        rows_affected: 0,
                        elapsed_ms: elapsed,
                        raw_response: raw,
                        executed_sql: trimmed.to_string(),
                    })
                } else {
                    let res = sqlx::query(trimmed).execute(pool).await?;
                    let elapsed = start.elapsed().as_millis();
                    let raw = format!(
                        "DRIVER=PostgreSQL | STATUS=OK | ROWS_AFFECTED={} | TIME={}ms",
                        res.rows_affected(),
                        elapsed
                    );
                    Ok(QueryResult {
                        columns: vec![],
                        rows: vec![],
                        rows_affected: res.rows_affected(),
                        elapsed_ms: elapsed,
                        raw_response: raw,
                        executed_sql: trimmed.to_string(),
                    })
                }
            }
            ActivePool::MySql(pool) => {
                if is_select_like {
                    let rows = sqlx::query(trimmed).fetch_all(pool).await?;
                    let elapsed = start.elapsed().as_millis();
                    let (columns, data) = decode_mysql_rows(&rows);
                    let raw = format!(
                        "DRIVER=MySQL | STATUS=OK | ROWS={} | COLS={} | TIME={}ms",
                        data.len(),
                        columns.len(),
                        elapsed
                    );
                    Ok(QueryResult {
                        columns,
                        rows: data,
                        rows_affected: 0,
                        elapsed_ms: elapsed,
                        raw_response: raw,
                        executed_sql: trimmed.to_string(),
                    })
                } else {
                    let res = sqlx::query(trimmed).execute(pool).await?;
                    let elapsed = start.elapsed().as_millis();
                    let raw = format!(
                        "DRIVER=MySQL | STATUS=OK | ROWS_AFFECTED={} | LAST_INSERT_ID={} | TIME={}ms",
                        res.rows_affected(),
                        res.last_insert_id(),
                        elapsed
                    );
                    Ok(QueryResult {
                        columns: vec![],
                        rows: vec![],
                        rows_affected: res.rows_affected(),
                        elapsed_ms: elapsed,
                        raw_response: raw,
                        executed_sql: trimmed.to_string(),
                    })
                }
            }
        }
    }

    pub async fn backup_to_file(&self, path: &Path) -> Result<String> {
        let tables = self.list_tables().await?;
        let mut dump = String::new();
        dump.push_str("-- Hash Bang SQL Studio Backup\n");
        dump.push_str(&format!(
            "-- Generated at: {}\n",
            chrono::Utc::now().to_rfc3339()
        ));
        dump.push_str(&format!("-- Driver: {}\n\n", self.profile.driver.label()));

        for t in &tables {
            // Schema DDL
            let cols_ddl: Vec<String> = t
                .columns
                .iter()
                .map(|c| {
                    let mut part = format!("  \"{}\" {}", escape_ident(&c.name), c.data_type);
                    if c.is_primary_key {
                        part.push_str(" PRIMARY KEY");
                    }
                    if !c.nullable {
                        part.push_str(" NOT NULL");
                    }
                    part
                })
                .collect();
            dump.push_str(&format!(
                "CREATE TABLE IF NOT EXISTS \"{}\" (\n{}\n);\n",
                escape_ident(&t.name),
                cols_ddl.join(",\n")
            ));

            // Rows
            let res = self.fetch_table_rows(&t.name, 100_000).await?;
            let col_list = res
                .columns
                .iter()
                .map(|c| format!("\"{}\"", escape_ident(c)))
                .collect::<Vec<_>>()
                .join(", ");
            for row in &res.rows {
                let vals = row
                    .iter()
                    .map(|v| {
                        if v == "NULL" {
                            "NULL".to_string()
                        } else {
                            format!("'{}'", v.replace('\'', "''"))
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                dump.push_str(&format!(
                    "INSERT INTO \"{}\" ({}) VALUES ({});\n",
                    escape_ident(&t.name),
                    col_list,
                    vals
                ));
            }
            dump.push('\n');
        }

        fs::write(path, &dump)?;
        Ok(format!(
            "Backed up {} tables ({} bytes) to {}",
            tables.len(),
            dump.len(),
            path.display()
        ))
    }

    pub async fn restore_from_file(&self, path: &Path) -> Result<String> {
        let content = fs::read_to_string(path)?;
        let mut executed = 0usize;
        for raw_stmt in content.split(';') {
            let cleaned: String = raw_stmt
                .lines()
                .filter(|l| !l.trim_start().starts_with("--"))
                .collect::<Vec<_>>()
                .join("\n");
            let stmt = cleaned.trim();
            if stmt.is_empty() {
                continue;
            }
            self.execute_sql(stmt).await?;
            executed += 1;
        }
        Ok(format!(
            "Restored {} SQL statements from {}",
            executed,
            path.display()
        ))
    }
}

pub fn build_create_table_sql(
    driver: DbDriver,
    table_name: &str,
    cols: &[NewColumnDraft],
) -> String {
    let q = |s: &str| match driver {
        DbDriver::MySql => format!("`{}`", s.replace('`', "``")),
        _ => format!("\"{}\"", escape_ident(s)),
    };
    let defs: Vec<String> = cols
        .iter()
        .filter(|c| !c.name.trim().is_empty())
        .map(|c| {
            let mut line = format!("    {} {}", q(c.name.trim()), c.data_type.trim());
            if c.primary_key {
                line.push_str(" PRIMARY KEY");
            }
            if c.not_null {
                line.push_str(" NOT NULL");
            }
            if !c.default_val.trim().is_empty() {
                line.push_str(&format!(" DEFAULT {}", c.default_val.trim()));
            }
            line
        })
        .collect();
    format!(
        "CREATE TABLE {} (\n{}\n);",
        q(table_name.trim()),
        defs.join(",\n")
    )
}

pub fn build_update_cell_sql(
    driver: DbDriver,
    table: &str,
    target_col: &str,
    new_val: &str,
    pk_col: &str,
    pk_val: &str,
) -> String {
    let q = |s: &str| match driver {
        DbDriver::MySql => format!("`{}`", s.replace('`', "``")),
        _ => format!("\"{}\"", escape_ident(s)),
    };
    let val_expr = if new_val.eq_ignore_ascii_case("NULL") {
        "NULL".to_string()
    } else {
        format!("'{}'", new_val.replace('\'', "''"))
    };
    let pk_expr = format!("'{}'", pk_val.replace('\'', "''"));
    format!(
        "UPDATE {} SET {} = {} WHERE {} = {};",
        q(table),
        q(target_col),
        val_expr,
        q(pk_col),
        pk_expr
    )
}

pub fn build_insert_row_sql(
    driver: DbDriver,
    table: &str,
    cols: &[String],
    vals: &[String],
) -> String {
    let q = |s: &str| match driver {
        DbDriver::MySql => format!("`{}`", s.replace('`', "``")),
        _ => format!("\"{}\"", escape_ident(s)),
    };
    let col_list = cols.iter().map(|c| q(c)).collect::<Vec<_>>().join(", ");
    let val_list = vals
        .iter()
        .map(|v| {
            if v.trim().is_empty() || v.eq_ignore_ascii_case("NULL") {
                "NULL".to_string()
            } else {
                format!("'{}'", v.replace('\'', "''"))
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("INSERT INTO {} ({}) VALUES ({});", q(table), col_list, val_list)
}

fn resolve_auth(profile: &ConnectionProfile) -> (String, String) {
    match profile.access_mode {
        AccessMode::Standard => (profile.username.clone(), profile.password.clone()),
        AccessMode::Guest => {
            let u = if profile.username.trim().is_empty() {
                "guest".to_string()
            } else {
                profile.username.clone()
            };
            (u, String::new())
        }
        AccessMode::ApiKey => {
            let u = if profile.username.trim().is_empty() {
                "apikey".to_string()
            } else {
                profile.username.clone()
            };
            (u, profile.api_key.clone())
        }
    }
}

fn is_mutating_sql(sql: &str) -> bool {
    let u = sql.trim_start().to_uppercase();
    u.starts_with("INSERT")
        || u.starts_with("UPDATE")
        || u.starts_with("DELETE")
        || u.starts_with("DROP")
        || u.starts_with("ALTER")
        || u.starts_with("CREATE")
        || u.starts_with("TRUNCATE")
}

fn escape_ident(ident: &str) -> String {
    ident.replace('"', "\"\"")
}

fn decode_sqlite_rows(rows: &[SqliteRow]) -> (Vec<String>, Vec<Vec<String>>) {
    let Some(first) = rows.first() else {
        return (vec![], vec![]);
    };
    let cols: Vec<String> = first.columns().iter().map(|c| c.name().to_string()).collect();
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut line = Vec::with_capacity(cols.len());
        for i in 0..cols.len() {
            if let Ok(raw) = row.try_get_raw(i) {
                if raw.is_null() {
                    line.push("NULL".to_string());
                    continue;
                }
            }
            let val = row
                .try_get::<String, _>(i)
                .or_else(|_| row.try_get::<i64, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<f64, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<bool, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<Vec<u8>, _>(i).map(|b| format!("0x{}", hex::encode(b))))
                .unwrap_or_else(|_| format!("<{}>", row.column(i).type_info().name()));
            line.push(val);
        }
        out.push(line);
    }
    (cols, out)
}

fn decode_pg_rows(rows: &[PgRow]) -> (Vec<String>, Vec<Vec<String>>) {
    let Some(first) = rows.first() else {
        return (vec![], vec![]);
    };
    let cols: Vec<String> = first.columns().iter().map(|c| c.name().to_string()).collect();
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut line = Vec::with_capacity(cols.len());
        for i in 0..cols.len() {
            if let Ok(raw) = row.try_get_raw(i) {
                if raw.is_null() {
                    line.push("NULL".to_string());
                    continue;
                }
            }
            let val = row
                .try_get::<String, _>(i)
                .or_else(|_| row.try_get::<i64, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<i32, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<i16, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<f64, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<f32, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<bool, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<serde_json::Value, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<chrono::NaiveDateTime, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<chrono::DateTime<chrono::Utc>, _>(i).map(|v| v.to_rfc3339()))
                .or_else(|_| row.try_get::<Vec<u8>, _>(i).map(|b| format!("0x{}", hex::encode(b))))
                .unwrap_or_else(|_| format!("<{}>", row.column(i).type_info().name()));
            line.push(val);
        }
        out.push(line);
    }
    (cols, out)
}

fn decode_mysql_rows(rows: &[MySqlRow]) -> (Vec<String>, Vec<Vec<String>>) {
    let Some(first) = rows.first() else {
        return (vec![], vec![]);
    };
    let cols: Vec<String> = first.columns().iter().map(|c| c.name().to_string()).collect();
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut line = Vec::with_capacity(cols.len());
        for i in 0..cols.len() {
            if let Ok(raw) = row.try_get_raw(i) {
                if raw.is_null() {
                    line.push("NULL".to_string());
                    continue;
                }
            }
            let val = row
                .try_get::<String, _>(i)
                .or_else(|_| row.try_get::<i64, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<u64, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<f64, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<bool, _>(i).map(|v| v.to_string()))
                .or_else(|_| row.try_get::<Vec<u8>, _>(i).map(|b| format!("0x{}", hex::encode(b))))
                .unwrap_or_else(|_| format!("<{}>", row.column(i).type_info().name()));
            line.push(val);
        }
        out.push(line);
    }
    (cols, out)
}
