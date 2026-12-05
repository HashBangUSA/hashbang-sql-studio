use crate::heuristics::HeuristicAlert;
use crate::models::{QueryResult, TableMeta};
use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AiProvider {
    GoogleNative,
    OpenAiCompatible,
}

impl AiProvider {
    pub fn label(&self) -> &'static str {
        match self {
            AiProvider::GoogleNative => "Google Native (Gemini API)",
            AiProvider::OpenAiCompatible => "OpenAI-Compatible API",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AiConfig {
    pub provider: AiProvider,
    pub api_key: String,
    pub model: String,
    pub openai_base_url: String,
    pub include_schema: bool,
    pub include_sample_rows: bool,
    pub include_alerts: bool,
    pub sample_row_limit: usize,
}

impl Default for AiConfig {
    fn default() -> Self {
        Self {
            provider: AiProvider::GoogleNative,
            api_key: String::new(),
            model: "gemini-2.5-flash".to_string(),
            openai_base_url: "https://api.openai.com/v1".to_string(),
            include_schema: true,
            include_sample_rows: true,
            include_alerts: true,
            sample_row_limit: 10,
        }
    }
}

pub fn build_context_bundle(
    config: &AiConfig,
    tables: &[TableMeta],
    active_table: Option<&str>,
    active_result: Option<&QueryResult>,
    alerts: &[HeuristicAlert],
) -> String {
    let mut ctx = String::new();
    if config.include_schema {
        ctx.push_str("=== DATABASE SCHEMA & METADATA ===\n");
        for t in tables {
            ctx.push_str(&format!(
                "Table `{}` (rows~{:?}):\n",
                t.name, t.row_count_estimate
            ));
            for c in &t.columns {
                ctx.push_str(&format!(
                    "  - {} : {} (nullable={}, pk={})\n",
                    c.name, c.data_type, c.nullable, c.is_primary_key
                ));
            }
        }
        ctx.push('\n');
    }

    if config.include_sample_rows {
        if let Some(res) = active_result {
            ctx.push_str(&format!(
                "=== SAMPLE ROWS ({}) ===\nColumns: {}\n",
                active_table.unwrap_or("query"),
                res.columns.join(", ")
            ));
            for row in res.rows.iter().take(config.sample_row_limit) {
                ctx.push_str(&format!("  [{}]\n", row.join(" | ")));
            }
            ctx.push('\n');
        }
    }

    if config.include_alerts && !alerts.is_empty() {
        ctx.push_str("=== RECENT HEURISTIC ALERTS ===\n");
        for a in alerts.iter().take(15) {
            ctx.push_str(&format!(
                "  [{}] {}: {}\n",
                a.severity, a.rule_name, a.message
            ));
        }
        ctx.push('\n');
    }

    ctx
}

pub async fn send_ai_prompt(
    config: &AiConfig,
    metadata_context: &str,
    user_prompt: &str,
) -> Result<String> {
    if config.api_key.trim().is_empty() {
        return Err(anyhow!("API Key is required for cloud AI requests."));
    }

    let client = reqwest::Client::new();
    let combined = format!(
        "You are an expert SQL & database engineering assistant embedded in Hash Bang SQL Studio.\n\n{}\nUser Request:\n{}",
        metadata_context, user_prompt
    );

    match config.provider {
        AiProvider::GoogleNative => {
            let url = format!(
                "https://generativelanguage.googleapis.com/v1beta/models/{}:generateContent?key={}",
                config.model.trim(),
                config.api_key.trim()
            );
            let payload = serde_json::json!({
                "contents": [{
                    "role": "user",
                    "parts": [{ "text": combined }]
                }]
            });
            let resp = client.post(&url).json(&payload).send().await?;
            let status = resp.status();
            let body: serde_json::Value = resp.json().await?;
            if !status.is_success() {
                return Err(anyhow!("Google Gemini API Error ({status}): {body}"));
            }
            let text = body["candidates"][0]["content"]["parts"][0]["text"]
                .as_str()
                .unwrap_or("<No text returned>")
                .to_string();
            Ok(text)
        }
        AiProvider::OpenAiCompatible => {
            let base = config.openai_base_url.trim_end_matches('/');
            let url = format!("{base}/chat/completions");
            let payload = serde_json::json!({
                "model": config.model.trim(),
                "messages": [
                    {
                        "role": "system",
                        "content": "You are an expert SQL & database engineering assistant embedded in Hash Bang SQL Studio."
                    },
                    {
                        "role": "user",
                        "content": format!("{metadata_context}\n\n{user_prompt}")
                    }
                ]
            });
            let resp = client
                .post(&url)
                .header("Authorization", format!("Bearer {}", config.api_key.trim()))
                .json(&payload)
                .send()
                .await?;
            let status = resp.status();
            let body: serde_json::Value = resp.json().await?;
            if !status.is_success() {
                return Err(anyhow!("OpenAI-Compatible API Error ({status}): {body}"));
            }
            let text = body["choices"][0]["message"]["content"]
                .as_str()
                .unwrap_or("<No content returned>")
                .to_string();
            Ok(text)
        }
    }
}
