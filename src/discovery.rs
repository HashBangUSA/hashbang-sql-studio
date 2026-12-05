use crate::models::DbDriver;
use std::path::Path;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

#[derive(Debug, Clone)]
pub struct DiscoveredServer {
    pub label: String,
    pub driver: DbDriver,
    pub host: String,
    pub port: u16,
    pub detail: String,
}

pub async fn discover_local_servers(extra_hosts: Vec<String>) -> Vec<DiscoveredServer> {
    let mut hosts = vec!["127.0.0.1".to_string()];
    for h in extra_hosts {
        let trimmed = h.trim().to_string();
        if !trimmed.is_empty() && !hosts.contains(&trimmed) {
            hosts.push(trimmed);
        }
    }

    let targets: &[(u16, DbDriver, &str)] = &[
        (5432, DbDriver::Postgres, "PostgreSQL (Default)"),
        (5433, DbDriver::Postgres, "PostgreSQL (Alt)"),
        (3306, DbDriver::MySql, "MySQL / MariaDB (Default)"),
        (3307, DbDriver::MySql, "MySQL / MariaDB (Alt)"),
        (1433, DbDriver::Postgres, "SQL Server TCP 1433 (Detected)"),
    ];

    let mut handles = Vec::new();
    for host in hosts {
        for &(port, driver, label) in targets {
            let h = host.clone();
            handles.push(tokio::spawn(async move {
                let addr = format!("{h}:{port}");
                let conn = tokio::time::timeout(Duration::from_millis(350), TcpStream::connect(&addr)).await;
                if let Ok(Ok(mut stream)) = conn {
                    let mut buf = [0u8; 128];
                    let banner = match tokio::time::timeout(Duration::from_millis(180), stream.read(&mut buf)).await {
                        Ok(Ok(n)) if n > 0 => {
                            let s: String = buf[..n]
                                .iter()
                                .map(|&b| if b.is_ascii_graphic() || b == b' ' { b as char } else { '.' })
                                .collect();
                            format!("Open | Banner: {}", s.trim())
                        }
                        _ => "Open TCP port (ready for handshake)".to_string(),
                    };
                    Some(DiscoveredServer {
                        label: label.to_string(),
                        driver,
                        host: h,
                        port,
                        detail: banner,
                    })
                } else {
                    None
                }
            }));
        }
    }

    let mut found = Vec::new();
    for handle in handles {
        if let Ok(Some(item)) = handle.await {
            found.push(item);
        }
    }

    // Also scan current working directory for local SQLite files
    if let Ok(entries) = std::fs::read_dir(Path::new(".")) {
        for entry in entries.flatten() {
            let p = entry.path();
            if let Some(ext) = p.extension().and_then(|e| e.to_str()) {
                if matches!(ext.to_lowercase().as_str(), "db" | "sqlite" | "sqlite3") {
                    found.push(DiscoveredServer {
                        label: format!("Local SQLite File ({})", p.display()),
                        driver: DbDriver::Sqlite,
                        host: "localhost".to_string(),
                        port: 0,
                        detail: p.to_string_lossy().to_string(),
                    });
                }
            }
        }
    }

    found
}
