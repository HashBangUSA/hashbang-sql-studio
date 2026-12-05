use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CaughtRequest {
    pub id: usize,
    pub timestamp: DateTime<Utc>,
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

#[derive(Debug, Clone, Default)]
pub struct ReplayResponse {
    pub status_code: u16,
    pub elapsed_ms: u128,
    pub headers: String,
    pub body: String,
}

pub fn spawn_catch_listener(
    port: u16,
    inbox: Arc<Mutex<Vec<CaughtRequest>>>,
    running: Arc<Mutex<bool>>,
) {
    tokio::spawn(async move {
        let bind_addr = format!("127.0.0.1:{port}");
        let Ok(listener) = TcpListener::bind(&bind_addr).await else {
            if let Ok(mut flag) = running.lock() {
                *flag = false;
            }
            return;
        };

        let mut next_id = 1usize;
        loop {
            if let Ok(flag) = running.lock() {
                if !*flag {
                    break;
                }
            }

            let accept_res = tokio::time::timeout(
                std::time::Duration::from_millis(500),
                listener.accept(),
            )
            .await;

            let Ok(Ok((mut socket, _peer))) = accept_res else {
                continue;
            };

            let mut buf = vec![0u8; 65536];
            if let Ok(n) = socket.read(&mut buf).await {
                if n > 0 {
                    let raw = String::from_utf8_lossy(&buf[..n]).to_string();
                    let parsed = parse_raw_http(next_id, port, &raw);
                    next_id += 1;
                    if let Ok(mut guard) = inbox.lock() {
                        guard.insert(0, parsed);
                        if guard.len() > 100 {
                            guard.truncate(100);
                        }
                    }
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 42\r\n\r\n{\"caught\":true,\"client\":\"HashBangStudio\"}";
                    let _ = socket.write_all(resp.as_bytes()).await;
                }
            }
        }
    });
}

fn parse_raw_http(id: usize, port: u16, raw: &str) -> CaughtRequest {
    let mut parts = raw.splitn(2, "\r\n\r\n");
    let head = parts.next().unwrap_or("");
    let body = parts.next().unwrap_or("").to_string();

    let mut lines = head.lines();
    let req_line = lines.next().unwrap_or("GET / HTTP/1.1");
    let mut rl_parts = req_line.split_whitespace();
    let method = rl_parts.next().unwrap_or("GET").to_string();
    let path = rl_parts.next().unwrap_or("/").to_string();

    let mut headers = Vec::new();
    let mut host = format!("127.0.0.1:{port}");
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_string();
            let val = v.trim().to_string();
            if key.eq_ignore_ascii_case("host") {
                host = val.clone();
            }
            headers.push((key, val));
        }
    }

    CaughtRequest {
        id,
        timestamp: Utc::now(),
        method,
        url: format!("http://{host}{path}"),
        headers,
        body,
    }
}

pub async fn replay_request(
    method: &str,
    url: &str,
    headers_text: &str,
    api_key: &str,
    body: &str,
) -> Result<ReplayResponse> {
    let client = reqwest::Client::new();
    let http_method = reqwest::Method::from_bytes(method.trim().to_uppercase().as_bytes())
        .unwrap_or(reqwest::Method::GET);

    let mut req = client.request(http_method, url.trim());

    for line in headers_text.lines() {
        if let Some((k, v)) = line.split_once(':') {
            if !k.trim().is_empty() {
                req = req.header(k.trim(), v.trim());
            }
        }
    }

    if !api_key.trim().is_empty() {
        req = req.header("Authorization", format!("Bearer {}", api_key.trim()));
        req = req.header("X-API-Key", api_key.trim());
    }

    if !body.trim().is_empty() {
        req = req.body(body.to_string());
    }

    let start = Instant::now();
    let resp = req.send().await?;
    let elapsed_ms = start.elapsed().as_millis();
    let status_code = resp.status().as_u16();
    let headers = resp
        .headers()
        .iter()
        .map(|(k, v)| format!("{}: {}", k, v.to_str().unwrap_or("<bin>")))
        .collect::<Vec<_>>()
        .join("\n");
    let body = resp.text().await.unwrap_or_default();

    Ok(ReplayResponse {
        status_code,
        elapsed_ms,
        headers,
        body,
    })
}
