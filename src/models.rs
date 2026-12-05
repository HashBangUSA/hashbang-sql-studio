use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DbDriver {
    Sqlite,
    Postgres,
    MySql,
}

impl DbDriver {
    pub fn label(&self) -> &'static str {
        match self {
            DbDriver::Sqlite => "SQLite",
            DbDriver::Postgres => "PostgreSQL",
            DbDriver::MySql => "MySQL / MariaDB",
        }
    }

    pub fn default_port(&self) -> u16 {
        match self {
            DbDriver::Sqlite => 0,
            DbDriver::Postgres => 5432,
            DbDriver::MySql => 3306,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccessMode {
    Standard,
    Guest,
    ApiKey,
}

impl AccessMode {
    pub fn label(&self) -> &'static str {
        match self {
            AccessMode::Standard => "Standard (User/Pass)",
            AccessMode::Guest => "Guest (Read-Only / Anon)",
            AccessMode::ApiKey => "API Key / Token",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TlsMode {
    Disable,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl TlsMode {
    pub fn label(&self) -> &'static str {
        match self {
            TlsMode::Disable => "Disable",
            TlsMode::Prefer => "Prefer",
            TlsMode::Require => "Require (Encrypted)",
            TlsMode::VerifyCa => "Verify CA",
            TlsMode::VerifyFull => "Verify Full",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionProfile {
    pub id: String,
    pub name: String,
    pub driver: DbDriver,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
    pub api_key: String,
    pub access_mode: AccessMode,
    pub tls_mode: TlsMode,
    pub ca_cert_path: Option<String>,
    pub client_cert_path: Option<String>,
    pub client_key_path: Option<String>,
}

impl Default for ConnectionProfile {
    fn default() -> Self {
        Self {
            id: format!("conn_{}", Utc::now().timestamp_millis()),
            name: "New Connection".to_string(),
            driver: DbDriver::Sqlite,
            host: "127.0.0.1".to_string(),
            port: 5432,
            database: "hashbang_demo.db".to_string(),
            username: "postgres".to_string(),
            password: String::new(),
            api_key: String::new(),
            access_mode: AccessMode::Standard,
            tls_mode: TlsMode::Prefer,
            ca_cert_path: None,
            client_cert_path: None,
            client_key_path: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnMeta {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub is_primary_key: bool,
    pub default_value: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableMeta {
    pub name: String,
    pub row_count_estimate: Option<i64>,
    pub columns: Vec<ColumnMeta>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    pub rows_affected: u64,
    pub elapsed_ms: u128,
    pub raw_response: String,
    pub executed_sql: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawLogEntry {
    pub timestamp: DateTime<Utc>,
    pub category: String,
    pub sql_or_action: String,
    pub status: String,
    pub elapsed_ms: u128,
    pub raw_payload: String,
}

#[derive(Debug, Clone)]
pub struct NewColumnDraft {
    pub name: String,
    pub data_type: String,
    pub primary_key: bool,
    pub not_null: bool,
    pub default_val: String,
}

impl Default for NewColumnDraft {
    fn default() -> Self {
        Self {
            name: "col_1".to_string(),
            data_type: "TEXT".to_string(),
            primary_key: false,
            not_null: false,
            default_val: String::new(),
        }
    }
}
