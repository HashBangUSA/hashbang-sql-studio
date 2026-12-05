use crate::ai_client::{build_context_bundle, send_ai_prompt, AiConfig, AiProvider};
use crate::credentials::CredentialVault;
use crate::db::{
    build_create_table_sql, build_insert_row_sql, build_update_cell_sql, DbSession,
};
use crate::diff::{SnapshotTracker, TableDiff};
use crate::discovery::{discover_local_servers, DiscoveredServer};
use crate::heuristics::{HeuristicAlert, HeuristicEngine, HeuristicKind, HeuristicRule};
use crate::models::{
    AccessMode, ConnectionProfile, DbDriver, NewColumnDraft, QueryResult, RawLogEntry, TableMeta,
    TlsMode,
};
use crate::rest_client::{replay_request, spawn_catch_listener, CaughtRequest, ReplayResponse};
use crate::scripting::{ScriptAction, ScriptContext, ScriptEngine, TriggerHook};
use crate::search_index::{SearchHit, TableSearchIndex};
use crate::settings::{AppSettings, RgbaColor};

use chrono::Utc;
use egui::{Color32, RichText, ScrollArea};
use egui_extras::{Column, TableBuilder};
use std::collections::HashSet;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActiveTab {
    Browser,
    Credentials,
    SchemaDesigner,
    Heuristics,
    Scripting,
    Discovery,
    RestClient,
    AiAssistant,
    Settings,
}

enum BgEvent {
    Connected(DbSession, String),
    ConnectionError(String),
    TablesLoaded(Vec<TableMeta>),
    QueryFinished {
        table_hint: Option<String>,
        is_poll: bool,
        result: QueryResult,
    },
    QueryError(String),
    BackupRestoreDone(String),
    DiscoveryDone(Vec<DiscoveredServer>),
    RestReplayed(ReplayResponse),
    RestError(String),
    AiResponse(String),
    AiError(String),
}

pub struct SqlStudioApp {
    runtime: Arc<tokio::runtime::Runtime>,
    tx: Sender<BgEvent>,
    rx: Receiver<BgEvent>,

    active_tab: ActiveTab,
    settings: AppSettings,

    // Database state
    session: Option<DbSession>,
    status_banner: String,
    tables: Vec<TableMeta>,
    selected_table: Option<String>,
    query_sql: String,
    current_result: QueryResult,
    raw_logs: Vec<RawLogEntry>,
    show_raw_console: bool,

    // Inline editing & row injection
    editing_cell: Option<(usize, usize, String)>,
    inject_values: Vec<String>,
    show_inject_modal: bool,
    json_inject_input: String,

    // Realtime polling & diffing
    last_poll: Instant,
    snapshot_tracker: SnapshotTracker,
    current_diff: TableDiff,

    // Credentials vault
    vault_passphrase: String,
    vault_unlocked: bool,
    vault: CredentialVault,
    editing_profile: ConnectionProfile,

    // Schema designer
    new_table_name: String,
    new_table_cols: Vec<NewColumnDraft>,
    alter_table_target: String,
    alter_add_col_name: String,
    alter_add_col_type: String,

    // Heuristics
    heuristic_engine: HeuristicEngine,
    heuristic_alerts: Vec<HeuristicAlert>,
    flagged_cells: HashSet<(usize, usize)>,
    new_rule_name: String,
    new_rule_pattern: String,

    // Scripting
    script_engine: ScriptEngine,
    selected_script_idx: usize,
    script_output_log: Vec<String>,

    // Discovery
    discovery_extra_hosts: String,
    discovered_servers: Vec<DiscoveredServer>,
    discovery_scanning: bool,

    // REST Catch & Replay
    catch_running: Arc<Mutex<bool>>,
    caught_requests: Arc<Mutex<Vec<CaughtRequest>>>,
    replay_method: String,
    replay_url: String,
    replay_headers: String,
    replay_api_key: String,
    replay_body: String,
    replay_response: Option<ReplayResponse>,

    // Search index
    search_index: TableSearchIndex,
    search_query: String,
    search_hits: Vec<SearchHit>,
    highlighted_search_cell: Option<(usize, usize)>,

    // AI Assistant
    ai_config: AiConfig,
    ai_prompt: String,
    ai_response: String,
    ai_busy: bool,

    // Help / About / License modals
    show_about_modal: bool,
    show_gpl_modal: bool,
}

impl SqlStudioApp {
    pub fn new(cc: &eframe::CreationContext<'_>, runtime: Arc<tokio::runtime::Runtime>) -> Self {
        let (tx, rx) = mpsc::channel();
        let settings = AppSettings::load();
        settings.apply_to_ctx(&cc.egui_ctx);

        let vault_passphrase = "hashbang-default-key".to_string();
        let vault = CredentialVault::load_encrypted(&vault_passphrase)
            .unwrap_or_else(|_| CredentialVault::with_default_demo());
        let editing_profile = vault.profiles.first().cloned().unwrap_or_default();

        Self {
            runtime,
            tx,
            rx,
            active_tab: ActiveTab::Browser,
            settings,
            session: None,
            status_banner: "Disconnected — Open Credentials or click 'Quick Demo SQLite'".into(),
            tables: Vec::new(),
            selected_table: None,
            query_sql: "SELECT * FROM nodes;".into(),
            current_result: QueryResult::default(),
            raw_logs: Vec::new(),
            show_raw_console: true,
            editing_cell: None,
            inject_values: Vec::new(),
            show_inject_modal: false,
            json_inject_input: r#"{"hostname":"edge-new","ip_address":"10.10.0.99","cpu_load":0.42,"status":"ONLINE"}"#.into(),
            last_poll: Instant::now(),
            snapshot_tracker: SnapshotTracker::default(),
            current_diff: TableDiff::default(),
            vault_passphrase,
            vault_unlocked: true,
            vault,
            editing_profile,
            new_table_name: "metrics_log".into(),
            new_table_cols: vec![
                NewColumnDraft {
                    name: "id".into(),
                    data_type: "INTEGER".into(),
                    primary_key: true,
                    not_null: true,
                    default_val: String::new(),
                },
                NewColumnDraft {
                    name: "label".into(),
                    data_type: "TEXT".into(),
                    primary_key: false,
                    not_null: true,
                    default_val: String::new(),
                },
                NewColumnDraft {
                    name: "value".into(),
                    data_type: "REAL".into(),
                    primary_key: false,
                    not_null: false,
                    default_val: "0.0".into(),
                },
            ],
            alter_table_target: String::new(),
            alter_add_col_name: "extra_col".into(),
            alter_add_col_type: "TEXT".into(),
            heuristic_engine: HeuristicEngine::default(),
            heuristic_alerts: Vec::new(),
            flagged_cells: HashSet::new(),
            new_rule_name: "Custom Pattern".into(),
            new_rule_pattern: r"(?i)secret|token|password".into(),
            script_engine: ScriptEngine::default(),
            selected_script_idx: 0,
            script_output_log: Vec::new(),
            discovery_extra_hosts: String::new(),
            discovered_servers: Vec::new(),
            discovery_scanning: false,
            catch_running: Arc::new(Mutex::new(false)),
            caught_requests: Arc::new(Mutex::new(Vec::new())),
            replay_method: "GET".into(),
            replay_url: "https://httpbin.org/get".into(),
            replay_headers: "Accept: application/json\nUser-Agent: HashBangSqlStudio/0.1".into(),
            replay_api_key: String::new(),
            replay_body: String::new(),
            replay_response: None,
            search_index: TableSearchIndex::default(),
            search_query: String::new(),
            search_hits: Vec::new(),
            highlighted_search_cell: None,
            ai_config: AiConfig::default(),
            ai_prompt: "Analyze my schema and suggest useful indexes or anomaly queries.".into(),
            ai_response: String::new(),
            ai_busy: false,
            show_about_modal: false,
            show_gpl_modal: false,
        }
    }

    fn log_raw(&mut self, category: &str, action: &str, status: &str, ms: u128, payload: &str) {
        self.raw_logs.insert(
            0,
            RawLogEntry {
                timestamp: Utc::now(),
                category: category.to_string(),
                sql_or_action: action.to_string(),
                status: status.to_string(),
                elapsed_ms: ms,
                raw_payload: payload.to_string(),
            },
        );
        if self.raw_logs.len() > 250 {
            self.raw_logs.truncate(250);
        }
    }

    fn connect_profile(&mut self, profile: ConnectionProfile, seed_demo: bool) {
        let tx = self.tx.clone();
        self.status_banner = format!("Connecting to {}...", profile.name);
        self.runtime.spawn(async move {
            match DbSession::connect(profile).await {
                Ok((session, banner)) => {
                    if seed_demo {
                        let _ = session.seed_demo_sqlite().await;
                    }
                    let tables = session.list_tables().await.unwrap_or_default();
                    let _ = tx.send(BgEvent::Connected(session, banner));
                    let _ = tx.send(BgEvent::TablesLoaded(tables));
                }
                Err(e) => {
                    let _ = tx.send(BgEvent::ConnectionError(e.to_string()));
                }
            }
        });
    }

    fn refresh_tables(&mut self) {
        let Some(session) = self.session.clone() else {
            return;
        };
        let tx = self.tx.clone();
        self.runtime.spawn(async move {
            match session.list_tables().await {
                Ok(t) => {
                    let _ = tx.send(BgEvent::TablesLoaded(t));
                }
                Err(e) => {
                    let _ = tx.send(BgEvent::QueryError(e.to_string()));
                }
            }
        });
    }

    fn fetch_table(&mut self, table: String, is_poll: bool) {
        let Some(session) = self.session.clone() else {
            return;
        };
        let limit = self.settings.max_rows_per_fetch;
        let tx = self.tx.clone();
        self.runtime.spawn(async move {
            match session.fetch_table_rows(&table, limit).await {
                Ok(result) => {
                    let _ = tx.send(BgEvent::QueryFinished {
                        table_hint: Some(table),
                        is_poll,
                        result,
                    });
                }
                Err(e) => {
                    let _ = tx.send(BgEvent::QueryError(e.to_string()));
                }
            }
        });
    }

    fn run_sql(&mut self, sql: String) {
        let Some(session) = self.session.clone() else {
            self.status_banner = "Not connected to any database.".into();
            return;
        };
        let tx = self.tx.clone();
        let table_hint = self.selected_table.clone();
        self.runtime.spawn(async move {
            match session.execute_sql(&sql).await {
                Ok(result) => {
                    let _ = tx.send(BgEvent::QueryFinished {
                        table_hint,
                        is_poll: false,
                        result,
                    });
                    if let Ok(t) = session.list_tables().await {
                        let _ = tx.send(BgEvent::TablesLoaded(t));
                    }
                }
                Err(e) => {
                    let _ = tx.send(BgEvent::QueryError(e.to_string()));
                }
            }
        });
    }

    fn fire_script_hook(&mut self, hook: TriggerHook, last_msg: &str) {
        let ctx = ScriptContext {
            table_name: self.selected_table.clone().unwrap_or_default(),
            row_count: self.current_result.rows.len() as i64,
            diff_count: self.current_diff.total_changes as i64,
            alert_count: self.heuristic_alerts.len() as i64,
            last_message: last_msg.to_string(),
        };
        let outcomes = self.script_engine.run_hook(hook, &ctx);
        let mut sql_to_run = Vec::new();
        for (name, outcome) in outcomes {
            for l in outcome.logs {
                self.script_output_log
                    .insert(0, format!("[{} | {}] {}", hook.label(), name, l));
            }
            for stmt in outcome.queued_sql {
                self.script_output_log
                    .insert(0, format!("[{} | {}] Queued SQL: {}", hook.label(), name, stmt));
                sql_to_run.push(stmt);
            }
        }
        for stmt in sql_to_run {
            self.run_sql(stmt);
        }
    }

    fn drain_events(&mut self) {
        while let Ok(ev) = self.rx.try_recv() {
            match ev {
                BgEvent::Connected(session, banner) => {
                    self.status_banner = banner.clone();
                    self.log_raw("CONNECT", &session.profile.name, "OK", 0, &banner);
                    self.session = Some(session);
                    self.fire_script_hook(TriggerHook::OnConnect, &banner);
                }
                BgEvent::ConnectionError(err) => {
                    self.status_banner = format!("Connection error: {err}");
                    self.log_raw("CONNECT", "connect", "ERR", 0, &err);
                }
                BgEvent::TablesLoaded(tables) => {
                    let auto_select = self.selected_table.is_none() && !tables.is_empty();
                    self.tables = tables;
                    if auto_select {
                        if let Some(first) = self.tables.first().map(|t| t.name.clone()) {
                            self.selected_table = Some(first.clone());
                            self.alter_table_target = first.clone();
                            self.fetch_table(first, false);
                        }
                    }
                }
                BgEvent::QueryFinished {
                    table_hint,
                    is_poll,
                    result,
                } => {
                    self.log_raw(
                        if is_poll { "POLL" } else { "SQL" },
                        &result.executed_sql,
                        "OK",
                        result.elapsed_ms,
                        &result.raw_response,
                    );

                    if !result.columns.is_empty() {
                        let tname = table_hint.unwrap_or_else(|| "query_result".into());
                        self.current_diff =
                            self.snapshot_tracker.compute_and_update(&tname, &result.rows);
                        self.search_index.index_table(&tname, &result);

                        let (alerts, flagged) = self.heuristic_engine.evaluate(&tname, &result);
                        self.flagged_cells = flagged;
                        let new_alert_count = alerts.len();
                        if !alerts.is_empty() {
                            let first_msg = alerts[0].message.clone();
                            self.heuristic_alerts = alerts;
                            self.fire_script_hook(TriggerHook::OnHeuristicMatch, &first_msg);
                        } else {
                            self.heuristic_alerts.clear();
                        }

                        self.current_result = result;

                        if self.current_diff.total_changes > 0 {
                            self.fire_script_hook(
                                TriggerHook::OnRowChanged,
                                &format!("{} changes detected", self.current_diff.total_changes),
                            );
                        }
                        if is_poll {
                            self.fire_script_hook(
                                TriggerHook::OnPollTick,
                                &format!("Poll completed ({new_alert_count} alerts)"),
                            );
                        } else {
                            self.fire_script_hook(TriggerHook::OnQueryResult, "Query finished");
                        }
                    } else if let Some(t) = self.selected_table.clone() {
                        self.fetch_table(t, false);
                    }
                }
                BgEvent::QueryError(err) => {
                    self.status_banner = format!("SQL Error: {err}");
                    self.log_raw("SQL", &self.query_sql.clone(), "ERROR", 0, &err);
                }
                BgEvent::BackupRestoreDone(msg) => {
                    self.status_banner = msg.clone();
                    self.log_raw("IO", "backup/restore", "OK", 0, &msg);
                    self.refresh_tables();
                }
                BgEvent::DiscoveryDone(list) => {
                    self.discovered_servers = list;
                    self.discovery_scanning = false;
                }
                BgEvent::RestReplayed(resp) => {
                    self.log_raw(
                        "REST",
                        &format!("{} {}", self.replay_method, self.replay_url),
                        &format!("HTTP {}", resp.status_code),
                        resp.elapsed_ms,
                        &resp.body,
                    );
                    self.replay_response = Some(resp);
                }
                BgEvent::RestError(err) => {
                    self.log_raw("REST", &self.replay_url.clone(), "ERROR", 0, &err);
                }
                BgEvent::AiResponse(text) => {
                    self.ai_response = text;
                    self.ai_busy = false;
                }
                BgEvent::AiError(err) => {
                    self.ai_response = format!("AI Error:\n{err}");
                    self.ai_busy = false;
                }
            }
        }
    }
}

impl eframe::App for SqlStudioApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.drain_events();

        // Realtime polling loop
        if self.settings.polling_enabled {
            let interval = Duration::from_millis(self.settings.polling_interval_ms.max(500));
            if self.last_poll.elapsed() >= interval {
                self.last_poll = Instant::now();
                if let Some(table) = self.selected_table.clone() {
                    self.fetch_table(table, true);
                }
            }
            ctx.request_repaint_after(Duration::from_millis(250));
        }

        // Top Menu Bar
        egui::TopBottomPanel::top("top_menu").show(ctx, |ui| {
            egui::menu::bar(ui, |ui| {
                ui.menu_button("File", |ui| {
                    if ui.button("Backup Database to .sql...").clicked() {
                        ui.close_menu();
                        if let Some(session) = self.session.clone() {
                            if let Some(path) = rfd::FileDialog::new()
                                .set_file_name("backup.sql")
                                .add_filter("SQL Dump", &["sql"])
                                .save_file()
                            {
                                let tx = self.tx.clone();
                                self.runtime.spawn(async move {
                                    match session.backup_to_file(&path).await {
                                        Ok(msg) => {
                                            let _ = tx.send(BgEvent::BackupRestoreDone(msg));
                                        }
                                        Err(e) => {
                                            let _ = tx.send(BgEvent::QueryError(e.to_string()));
                                        }
                                    }
                                });
                            }
                        }
                    }
                    if ui.button("Restore Database from .sql...").clicked() {
                        ui.close_menu();
                        if let Some(session) = self.session.clone() {
                            if let Some(path) = rfd::FileDialog::new()
                                .add_filter("SQL Script", &["sql"])
                                .pick_file()
                            {
                                let tx = self.tx.clone();
                                self.runtime.spawn(async move {
                                    match session.restore_from_file(&path).await {
                                        Ok(msg) => {
                                            let _ = tx.send(BgEvent::BackupRestoreDone(msg));
                                        }
                                        Err(e) => {
                                            let _ = tx.send(BgEvent::QueryError(e.to_string()));
                                        }
                                    }
                                });
                            }
                        }
                    }
                    ui.separator();
                    if ui.button("Exit").clicked() {
                        ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                    }
                });

                ui.menu_button("View", |ui| {
                    ui.checkbox(&mut self.show_raw_console, "Show Raw Server Response Console");
                });

                ui.menu_button("Help", |ui| {
                    ui.label(RichText::new("Hash Bang LLC").strong());
                    ui.separator();
                    if ui.button("Visit hashbang.win").clicked() {
                        let _ = open::that("https://hashbang.win");
                        ui.close_menu();
                    }
                    if ui.button("GPL-3.0 Software License (Online)").clicked() {
                        let _ = open::that("https://www.gnu.org/licenses/gpl-3.0.en.html");
                        ui.close_menu();
                    }
                    if ui.button("View GPL-3.0 License Text").clicked() {
                        self.show_gpl_modal = true;
                        ui.close_menu();
                    }
                    ui.separator();
                    if ui.button("About Hash Bang LLC").clicked() {
                        self.show_about_modal = true;
                        ui.close_menu();
                    }
                });

                ui.separator();
                if ui.button("⚡ Quick Demo SQLite").clicked() {
                    let demo = CredentialVault::with_default_demo().profiles[0].clone();
                    self.connect_profile(demo, true);
                }

                ui.separator();
                ui.checkbox(&mut self.settings.polling_enabled, "Live Poll");
                ui.add(
                    egui::DragValue::new(&mut self.settings.polling_interval_ms)
                        .range(500..=60_000)
                        .speed(100)
                        .suffix(" ms"),
                );

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let conn_label = if let Some(s) = &self.session {
                        format!(
                            "● {} ({} | {})",
                            s.profile.name,
                            s.profile.driver.label(),
                            s.profile.access_mode.label()
                        )
                    } else {
                        "○ Disconnected".to_string()
                    };
                    ui.label(
                        RichText::new(conn_label)
                            .color(if self.session.is_some() {
                                Color32::LIGHT_GREEN
                            } else {
                                Color32::LIGHT_RED
                            })
                            .strong(),
                    );
                });
            });

            // Navigation Tabs
            ui.horizontal_wrapped(|ui| {
                ui.selectable_value(&mut self.active_tab, ActiveTab::Browser, "📊 SQL Browser");
                ui.selectable_value(&mut self.active_tab, ActiveTab::Credentials, "🔐 Credentials & TLS");
                ui.selectable_value(&mut self.active_tab, ActiveTab::SchemaDesigner, "🛠 Create/Edit Tables");
                ui.selectable_value(
                    &mut self.active_tab,
                    ActiveTab::Heuristics,
                    format!("🧠 Heuristics ({})", self.heuristic_alerts.len()),
                );
                ui.selectable_value(&mut self.active_tab, ActiveTab::Scripting, "⚙ Scripts & Hooks");
                ui.selectable_value(&mut self.active_tab, ActiveTab::Discovery, "📡 Local Discovery");
                ui.selectable_value(&mut self.active_tab, ActiveTab::RestClient, "🌐 REST Catch & Replay");
                ui.selectable_value(&mut self.active_tab, ActiveTab::AiAssistant, "✨ Cloud AI");
                ui.selectable_value(&mut self.active_tab, ActiveTab::Settings, "🎨 Settings");
            });
        });

        // Bottom Raw Server Response Console
        if self.show_raw_console {
            egui::TopBottomPanel::bottom("raw_console")
                .resizable(true)
                .default_height(155.0)
                .show(ctx, |ui| {
                    ui.horizontal(|ui| {
                        ui.strong("Raw Server Responses & Telemetry");
                        ui.separator();
                        ui.label(
                            RichText::new(&self.status_banner)
                                .color(self.settings.secondary_font_color.to_color32()),
                        );
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if ui.small_button("Clear").clicked() {
                                self.raw_logs.clear();
                            }
                        });
                    });
                    ui.separator();
                    ScrollArea::vertical().show(ui, |ui| {
                        for entry in &self.raw_logs {
                            ui.horizontal_wrapped(|ui| {
                                ui.label(
                                    RichText::new(format!(
                                        "[{}] [{}] [{} | {}ms]",
                                        entry.timestamp.format("%H:%M:%S"),
                                        entry.category,
                                        entry.status,
                                        entry.elapsed_ms
                                    ))
                                    .monospace()
                                    .color(self.settings.sql_keyword_color.to_color32()),
                                );
                                ui.label(RichText::new(&entry.raw_payload).monospace());
                            });
                        }
                    });
                });
        }

        // Left Sidebar: All Tables + Indexed Search
        egui::SidePanel::left("tables_sidebar")
            .resizable(true)
            .default_width(250.0)
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.strong("Tables");
                    if ui.small_button("↻").on_hover_text("Refresh tables").clicked() {
                        self.refresh_tables();
                    }
                });

                // Indexed search bar
                ui.horizontal(|ui| {
                    let resp = ui.text_edit_singleline(&mut self.search_query);
                    if resp.changed() {
                        self.search_hits = self.search_index.search(&self.search_query, 50);
                    }
                    if ui.small_button("✕").clicked() {
                        self.search_query.clear();
                        self.search_hits.clear();
                        self.highlighted_search_cell = None;
                    }
                });
                ui.label(
                    RichText::new(format!(
                        "Index: {} tokens / {} cells",
                        self.search_index.indexed_tokens, self.search_index.indexed_cells
                    ))
                    .small()
                    .color(self.settings.secondary_font_color.to_color32()),
                );
                ui.separator();

                if !self.search_query.trim().is_empty() {
                    ui.strong(format!("Search Hits ({})", self.search_hits.len()));
                    ScrollArea::vertical().max_height(220.0).show(ui, |ui| {
                        let hits = self.search_hits.clone();
                        for hit in hits {
                            let label = format!(
                                "{}.{} [r{}]: {}",
                                hit.table, hit.col_name, hit.row_index, hit.snippet
                            );
                            if ui.selectable_label(false, label).clicked() {
                                self.selected_table = Some(hit.table.clone());
                                self.highlighted_search_cell =
                                    Some((hit.row_index, hit.col_index));
                                self.active_tab = ActiveTab::Browser;
                            }
                        }
                    });
                    ui.separator();
                }

                ScrollArea::vertical().show(ui, |ui| {
                    let tables_clone = self.tables.clone();
                    for t in tables_clone {
                        let is_selected = self.selected_table.as_deref() == Some(&t.name);
                        let label = match t.row_count_estimate {
                            Some(c) => format!("📋 {} ({})", t.name, c),
                            None => format!("📋 {}", t.name),
                        };
                        if ui.selectable_label(is_selected, label).clicked() {
                            self.selected_table = Some(t.name.clone());
                            self.alter_table_target = t.name.clone();
                            self.editing_cell = None;
                            self.highlighted_search_cell = None;
                            self.active_tab = ActiveTab::Browser;
                            self.fetch_table(t.name, false);
                        }
                    }
                });
            });

        // Main Central Panel
        egui::CentralPanel::default().show(ctx, |ui| match self.active_tab {
            ActiveTab::Browser => self.ui_browser(ui),
            ActiveTab::Credentials => self.ui_credentials(ui),
            ActiveTab::SchemaDesigner => self.ui_schema_designer(ui),
            ActiveTab::Heuristics => self.ui_heuristics(ui),
            ActiveTab::Scripting => self.ui_scripting(ui),
            ActiveTab::Discovery => self.ui_discovery(ui),
            ActiveTab::RestClient => self.ui_rest_client(ui),
            ActiveTab::AiAssistant => self.ui_ai_assistant(ui),
            ActiveTab::Settings => self.ui_settings(ui, ctx),
        });

        // Inject Row Modal
        if self.show_inject_modal {
            self.ui_inject_modal(ctx);
        }

        // About Hash Bang LLC Modal
        if self.show_about_modal {
            egui::Window::new("About — Hash Bang LLC")
                .collapsible(false)
                .resizable(false)
                .show(ctx, |ui| {
                    ui.heading("Hash Bang SQL Studio");
                    ui.label("Developed by Hash Bang LLC");
                    ui.label("Version 0.1.0 (Windows Native Rust / egui / sqlx)");
                    ui.separator();
                    ui.hyperlink_to("Website: https://hashbang.win", "https://hashbang.win");
                    ui.hyperlink_to(
                        "License: GNU General Public License v3.0 (GPL-3.0)",
                        "https://www.gnu.org/licenses/gpl-3.0.en.html",
                    );
                    ui.separator();
                    if ui.button("Close").clicked() {
                        self.show_about_modal = false;
                    }
                });
        }

        // GPL License Text Modal
        if self.show_gpl_modal {
            egui::Window::new("GNU General Public License v3.0 — Hash Bang LLC")
                .default_size([560.0, 380.0])
                .show(ctx, |ui| {
                    ScrollArea::vertical().show(ui, |ui| {
                        ui.monospace(include_str!("../LICENSE"));
                    });
                    if ui.button("Close").clicked() {
                        self.show_gpl_modal = false;
                    }
                });
        }
    }
}

impl SqlStudioApp {
    fn ui_browser(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.strong("SQL Editor");
            if ui.button("▶ Run SQL").clicked() {
                let sql = self.query_sql.clone();
                self.run_sql(sql);
            }
            if ui.button("➕ Push / Inject Row").clicked() {
                self.inject_values = vec![String::new(); self.current_result.columns.len()];
                self.show_inject_modal = true;
            }
            if let Some(t) = self.selected_table.clone() {
                if ui.button("↻ Reload Table").clicked() {
                    self.fetch_table(t, false);
                }
            }
            ui.label(
                RichText::new(format!(
                    "Diff: +{} rows | ~{} cells | -{} deleted | {} alerts",
                    self.current_diff.added_rows.len(),
                    self.current_diff.modified_cells.len(),
                    self.current_diff.deleted_keys.len(),
                    self.heuristic_alerts.len()
                ))
                .small()
                .color(self.settings.secondary_font_color.to_color32()),
            );
        });

        ui.add(
            egui::TextEdit::multiline(&mut self.query_sql)
                .font(egui::TextStyle::Monospace)
                .desired_rows(4)
                .desired_width(f32::INFINITY),
        );

        ui.separator();

        if self.current_result.columns.is_empty() {
            ui.label("No tabular result loaded. Select a table from the left sidebar or run a SELECT query.");
            return;
        }

        // Inline cell edit push bar
        if let Some((r_idx, c_idx, mut draft)) = self.editing_cell.clone() {
            ui.horizontal(|ui| {
                let col_name = self
                    .current_result
                    .columns
                    .get(c_idx)
                    .cloned()
                    .unwrap_or_default();
                ui.strong(format!("Edit Row {r_idx} / '{col_name}':"));
                ui.text_edit_singleline(&mut draft);
                self.editing_cell = Some((r_idx, c_idx, draft.clone()));

                if ui.button("💾 Push UPDATE").clicked() {
                    if let (Some(session), Some(table)) =
                        (self.session.as_ref(), self.selected_table.as_deref())
                    {
                        let pk_col = self.current_result.columns[0].clone();
                        let pk_val = self.current_result.rows[r_idx][0].clone();
                        let sql = build_update_cell_sql(
                            session.profile.driver,
                            table,
                            &col_name,
                            &draft,
                            &pk_col,
                            &pk_val,
                        );
                        self.query_sql = sql.clone();
                        self.editing_cell = None;
                        self.run_sql(sql);
                    }
                }
                if ui.button("Cancel").clicked() {
                    self.editing_cell = None;
                }
            });
            ui.separator();
        }

        let num_cols = self.current_result.columns.len();
        let cols = self.current_result.columns.clone();
        let rows = self.current_result.rows.clone();

        ScrollArea::horizontal().show(ui, |ui| {
            TableBuilder::new(ui)
                .striped(true)
                .resizable(true)
                .cell_layout(egui::Layout::left_to_right(egui::Align::Center))
                .columns(Column::auto().at_least(110.0).resizable(true), num_cols)
                .header(24.0, |mut header| {
                    for col in &cols {
                        header.col(|ui| {
                            ui.strong(
                                RichText::new(col)
                                    .color(self.settings.sql_keyword_color.to_color32()),
                            );
                        });
                    }
                })
                .body(|mut body| {
                    for (r_idx, row) in rows.iter().enumerate() {
                        body.row(22.0, |mut table_row| {
                            let is_added = self.current_diff.added_rows.contains(&r_idx);
                            for (c_idx, cell) in row.iter().enumerate() {
                                table_row.col(|ui| {
                                    let is_mod =
                                        self.current_diff.modified_cells.contains(&(r_idx, c_idx));
                                    let is_heur = self.flagged_cells.contains(&(r_idx, c_idx));
                                    let is_search =
                                        self.highlighted_search_cell == Some((r_idx, c_idx));

                                    let bg = if is_search {
                                        Some(self.settings.highlight_search_color.to_color32())
                                    } else if is_heur {
                                        Some(self.settings.highlight_heuristic_color.to_color32())
                                    } else if is_mod {
                                        Some(self.settings.highlight_modified_color.to_color32())
                                    } else if is_added {
                                        Some(self.settings.highlight_added_color.to_color32())
                                    } else {
                                        None
                                    };

                                    if let Some(fill) = bg {
                                        ui.painter().rect_filled(ui.max_rect(), 2.0, fill);
                                    }

                                    let resp = ui.selectable_label(false, cell);
                                    if resp.double_clicked() {
                                        self.editing_cell = Some((r_idx, c_idx, cell.clone()));
                                    }
                                });
                            }
                        });
                    }
                });
        });
    }

    fn ui_inject_modal(&mut self, ctx: &egui::Context) {
        egui::Window::new("Push / Inject Data")
            .collapsible(false)
            .default_width(520.0)
            .show(ctx, |ui| {
                ui.strong("1. Direct Row Insert");
                let cols = self.current_result.columns.clone();
                if self.inject_values.len() != cols.len() {
                    self.inject_values.resize(cols.len(), String::new());
                }
                for (idx, col) in cols.iter().enumerate() {
                    ui.horizontal(|ui| {
                        ui.label(format!("{col}:"));
                        ui.text_edit_singleline(&mut self.inject_values[idx]);
                    });
                }
                if ui.button("🚀 Inject Row").clicked() {
                    if let (Some(session), Some(table)) =
                        (self.session.as_ref(), self.selected_table.as_deref())
                    {
                        let sql = build_insert_row_sql(
                            session.profile.driver,
                            table,
                            &cols,
                            &self.inject_values,
                        );
                        self.query_sql = sql.clone();
                        self.run_sql(sql);
                        self.show_inject_modal = false;
                    }
                }

                ui.separator();
                ui.strong("2. JSON Object Injection (maps keys to columns)");
                ui.add(
                    egui::TextEdit::multiline(&mut self.json_inject_input)
                        .font(egui::TextStyle::Monospace)
                        .desired_rows(4)
                        .desired_width(f32::INFINITY),
                );
                ui.horizontal(|ui| {
                    if ui.button("💉 Inject JSON Payload").clicked() {
                        if let (Some(session), Some(table)) =
                            (self.session.as_ref(), self.selected_table.as_deref())
                        {
                            if let Ok(serde_json::Value::Object(map)) =
                                serde_json::from_str::<serde_json::Value>(&self.json_inject_input)
                            {
                                let jcols: Vec<String> = map.keys().cloned().collect();
                                let jvals: Vec<String> = map
                                    .values()
                                    .map(|v| match v {
                                        serde_json::Value::String(s) => s.clone(),
                                        serde_json::Value::Null => "NULL".to_string(),
                                        other => other.to_string(),
                                    })
                                    .collect();
                                let sql = build_insert_row_sql(
                                    session.profile.driver,
                                    table,
                                    &jcols,
                                    &jvals,
                                );
                                self.query_sql = sql.clone();
                                self.run_sql(sql);
                                self.show_inject_modal = false;
                            }
                        }
                    }
                    if ui.button("Close").clicked() {
                        self.show_inject_modal = false;
                    }
                });
            });
    }

    fn ui_credentials(&mut self, ui: &mut egui::Ui) {
        ui.heading("Encrypted Credential Vault & TLS Certificates");
        ui.horizontal(|ui| {
            ui.label("Vault Master Passphrase:");
            ui.add(egui::TextEdit::singleline(&mut self.vault_passphrase).password(true));
            if ui.button("🔓 Unlock / Load").clicked() {
                match CredentialVault::load_encrypted(&self.vault_passphrase) {
                    Ok(v) => {
                        self.vault = v;
                        self.vault_unlocked = true;
                        self.status_banner = "Credential vault unlocked.".into();
                    }
                    Err(e) => {
                        self.status_banner = format!("Vault error: {e}");
                    }
                }
            }
            if ui.button("💾 Save Encrypted Vault").clicked() {
                match self.vault.save_encrypted(&self.vault_passphrase) {
                    Ok(_) => self.status_banner = "Encrypted vault saved to disk.".into(),
                    Err(e) => self.status_banner = format!("Save error: {e}"),
                }
            }
        });
        ui.separator();

        ui.columns(2, |cols| {
            cols[0].strong("Saved Profiles");
            let profiles = self.vault.profiles.clone();
            for (idx, p) in profiles.iter().enumerate() {
                cols[0].horizontal(|ui| {
                    if ui
                        .selectable_label(
                            self.editing_profile.id == p.id,
                            format!("{} [{}]", p.name, p.driver.label()),
                        )
                        .clicked()
                    {
                        self.editing_profile = p.clone();
                    }
                    if ui.small_button("Connect").clicked() {
                        self.connect_profile(p.clone(), false);
                    }
                    if ui.small_button("🗑").clicked() {
                        self.vault.profiles.remove(idx);
                    }
                });
            }
            if cols[0].button("➕ New Profile").clicked() {
                self.editing_profile = ConnectionProfile::default();
            }

            cols[1].strong("Profile Configuration");
            egui::Grid::new("cred_grid").num_columns(2).show(&mut cols[1], |ui| {
                ui.label("Profile Name:");
                ui.text_edit_singleline(&mut self.editing_profile.name);
                ui.end_row();

                ui.label("SQL Engine:");
                egui::ComboBox::from_id_salt("driver_cb")
                    .selected_text(self.editing_profile.driver.label())
                    .show_ui(ui, |ui| {
                        for d in [DbDriver::Sqlite, DbDriver::Postgres, DbDriver::MySql] {
                            if ui
                                .selectable_value(&mut self.editing_profile.driver, d, d.label())
                                .clicked()
                            {
                                self.editing_profile.port = d.default_port();
                            }
                        }
                    });
                ui.end_row();

                ui.label("Access Mode:");
                egui::ComboBox::from_id_salt("access_cb")
                    .selected_text(self.editing_profile.access_mode.label())
                    .show_ui(ui, |ui| {
                        for m in [AccessMode::Standard, AccessMode::Guest, AccessMode::ApiKey] {
                            ui.selectable_value(&mut self.editing_profile.access_mode, m, m.label());
                        }
                    });
                ui.end_row();

                ui.label("Host / Address:");
                ui.text_edit_singleline(&mut self.editing_profile.host);
                ui.end_row();

                ui.label("Port:");
                ui.add(egui::DragValue::new(&mut self.editing_profile.port));
                ui.end_row();

                ui.label("Database / File Path:");
                ui.horizontal(|ui| {
                    ui.text_edit_singleline(&mut self.editing_profile.database);
                    if self.editing_profile.driver == DbDriver::Sqlite && ui.button("...").clicked() {
                        if let Some(p) = rfd::FileDialog::new()
                            .add_filter("SQLite DB", &["db", "sqlite", "sqlite3"])
                            .pick_file()
                        {
                            self.editing_profile.database = p.to_string_lossy().to_string();
                        }
                    }
                });
                ui.end_row();

                ui.label("Username:");
                ui.text_edit_singleline(&mut self.editing_profile.username);
                ui.end_row();

                ui.label("Password:");
                ui.add(egui::TextEdit::singleline(&mut self.editing_profile.password).password(true));
                ui.end_row();

                ui.label("API Key / Token:");
                ui.add(egui::TextEdit::singleline(&mut self.editing_profile.api_key).password(true));
                ui.end_row();

                ui.label("TLS / SSL Mode:");
                egui::ComboBox::from_id_salt("tls_cb")
                    .selected_text(self.editing_profile.tls_mode.label())
                    .show_ui(ui, |ui| {
                        for t in [
                            TlsMode::Disable,
                            TlsMode::Prefer,
                            TlsMode::Require,
                            TlsMode::VerifyCa,
                            TlsMode::VerifyFull,
                        ] {
                            ui.selectable_value(&mut self.editing_profile.tls_mode, t, t.label());
                        }
                    });
                ui.end_row();

                ui.label("CA Certificate (.pem/.crt):");
                ui.horizontal(|ui| {
                    let mut ca = self.editing_profile.ca_cert_path.clone().unwrap_or_default();
                    if ui.text_edit_singleline(&mut ca).changed() {
                        self.editing_profile.ca_cert_path = if ca.is_empty() { None } else { Some(ca) };
                    }
                    if ui.button("Import").clicked() {
                        if let Some(p) = rfd::FileDialog::new()
                            .add_filter("Certificates", &["pem", "crt", "cer"])
                            .pick_file()
                        {
                            self.editing_profile.ca_cert_path = Some(p.to_string_lossy().to_string());
                        }
                    }
                });
                ui.end_row();

                ui.label("Client Cert (.pem):");
                ui.horizontal(|ui| {
                    let mut cc = self.editing_profile.client_cert_path.clone().unwrap_or_default();
                    if ui.text_edit_singleline(&mut cc).changed() {
                        self.editing_profile.client_cert_path = if cc.is_empty() { None } else { Some(cc) };
                    }
                    if ui.button("Import").clicked() {
                        if let Some(p) = rfd::FileDialog::new()
                            .add_filter("Client Cert", &["pem", "crt"])
                            .pick_file()
                        {
                            self.editing_profile.client_cert_path = Some(p.to_string_lossy().to_string());
                        }
                    }
                });
                ui.end_row();

                ui.label("Client Key (.key/.pem):");
                ui.horizontal(|ui| {
                    let mut ck = self.editing_profile.client_key_path.clone().unwrap_or_default();
                    if ui.text_edit_singleline(&mut ck).changed() {
                        self.editing_profile.client_key_path = if ck.is_empty() { None } else { Some(ck) };
                    }
                    if ui.button("Import").clicked() {
                        if let Some(p) = rfd::FileDialog::new()
                            .add_filter("Private Key", &["key", "pem"])
                            .pick_file()
                        {
                            self.editing_profile.client_key_path = Some(p.to_string_lossy().to_string());
                        }
                    }
                });
                ui.end_row();
            });

            cols[1].horizontal(|ui| {
                if ui.button("Save to Vault List").clicked() {
                    if let Some(existing) = self
                        .vault
                        .profiles
                        .iter_mut()
                        .find(|p| p.id == self.editing_profile.id)
                    {
                        *existing = self.editing_profile.clone();
                    } else {
                        self.vault.profiles.push(self.editing_profile.clone());
                    }
                    let _ = self.vault.save_encrypted(&self.vault_passphrase);
                }
                if ui.button("⚡ Connect Now").clicked() {
                    self.connect_profile(self.editing_profile.clone(), false);
                }
            });
        });
    }

    fn ui_schema_designer(&mut self, ui: &mut egui::Ui) {
        ui.heading("Create & Edit Tables (DDL Builder)");
        let driver = self
            .session
            .as_ref()
            .map(|s| s.profile.driver)
            .unwrap_or(DbDriver::Sqlite);

        ui.horizontal(|ui| {
            ui.label("New Table Name:");
            ui.text_edit_singleline(&mut self.new_table_name);
            if ui.button("➕ Add Column").clicked() {
                self.new_table_cols.push(NewColumnDraft {
                    name: format!("col_{}", self.new_table_cols.len() + 1),
                    ..Default::default()
                });
            }
        });

        let mut remove_idx = None;
        for (i, col) in self.new_table_cols.iter_mut().enumerate() {
            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut col.name);
                ui.text_edit_singleline(&mut col.data_type);
                ui.checkbox(&mut col.primary_key, "PK");
                ui.checkbox(&mut col.not_null, "NOT NULL");
                ui.label("Default:");
                ui.text_edit_singleline(&mut col.default_val);
                if ui.small_button("🗑").clicked() {
                    remove_idx = Some(i);
                }
            });
        }
        if let Some(i) = remove_idx {
            self.new_table_cols.remove(i);
        }

        let preview = build_create_table_sql(driver, &self.new_table_name, &self.new_table_cols);
        ui.label("DDL Preview:");
        ui.monospace(&preview);
        if ui.button("🚀 Execute CREATE TABLE").clicked() {
            self.query_sql = preview.clone();
            self.run_sql(preview);
        }

        ui.separator();
        ui.heading("Alter Existing Table");
        ui.horizontal(|ui| {
            ui.label("Table:");
            ui.text_edit_singleline(&mut self.alter_table_target);
            ui.label("Add Column:");
            ui.text_edit_singleline(&mut self.alter_add_col_name);
            ui.label("Type:");
            ui.text_edit_singleline(&mut self.alter_add_col_type);
            if ui.button("Execute ALTER TABLE").clicked() {
                let sql = format!(
                    "ALTER TABLE \"{}\" ADD COLUMN \"{}\" {};",
                    self.alter_table_target.trim(),
                    self.alter_add_col_name.trim(),
                    self.alter_add_col_type.trim()
                );
                self.query_sql = sql.clone();
                self.run_sql(sql);
            }
        });
    }

    fn ui_heuristics(&mut self, ui: &mut egui::Ui) {
        ui.heading("Pattern Recognition Heuristics");
        ui.horizontal(|ui| {
            ui.label("Rule Name:");
            ui.text_edit_singleline(&mut self.new_rule_name);
            ui.label("Regex Pattern:");
            ui.text_edit_singleline(&mut self.new_rule_pattern);
            if ui.button("➕ Add Regex Rule").clicked() {
                self.heuristic_engine.rules.push(HeuristicRule {
                    id: format!("h_{}", Utc::now().timestamp_millis()),
                    name: self.new_rule_name.clone(),
                    enabled: true,
                    severity: "WARN".into(),
                    kind: HeuristicKind::RegexMatch {
                        pattern: self.new_rule_pattern.clone(),
                    },
                });
            }
            if ui.button("🔍 Re-Scan Current Table").clicked() {
                let tname = self.selected_table.clone().unwrap_or_else(|| "query".into());
                let (alerts, flagged) = self.heuristic_engine.evaluate(&tname, &self.current_result);
                self.heuristic_alerts = alerts;
                self.flagged_cells = flagged;
            }
        });

        ui.separator();
        for rule in &mut self.heuristic_engine.rules {
            ui.horizontal(|ui| {
                ui.checkbox(&mut rule.enabled, &rule.name);
                ui.label(RichText::new(format!("[{}]", rule.severity)).strong());
                ui.label(format!("{:?}", rule.kind));
            });
        }

        ui.separator();
        ui.strong(format!("Active Heuristic Alerts ({})", self.heuristic_alerts.len()));
        ScrollArea::vertical().show(ui, |ui| {
            for a in &self.heuristic_alerts {
                ui.label(
                    RichText::new(format!(
                        "[{}] [{}] {} — {}",
                        a.timestamp.format("%H:%M:%S"),
                        a.severity,
                        a.rule_name,
                        a.message
                    ))
                    .color(Color32::from_rgb(255, 180, 240)),
                );
            }
        });
    }

    fn ui_scripting(&mut self, ui: &mut egui::Ui) {
        ui.heading("Scriptable Actions & Trigger Hooks (Rhai)");
        ui.horizontal(|ui| {
            if ui.button("➕ New Script").clicked() {
                self.script_engine.scripts.push(ScriptAction {
                    id: format!("scr_{}", Utc::now().timestamp_millis()),
                    name: "New Action".into(),
                    hook: TriggerHook::Manual,
                    enabled: true,
                    code: "log(\"Running on \" + table_name + \" rows=\" + row_count);\n\"done\"".into(),
                });
                self.selected_script_idx = self.script_engine.scripts.len() - 1;
            }
            if ui.button("▶ Run Selected Script Now").clicked() {
                if let Some(script) = self.script_engine.scripts.get(self.selected_script_idx).cloned() {
                    let ctx = ScriptContext {
                        table_name: self.selected_table.clone().unwrap_or_default(),
                        row_count: self.current_result.rows.len() as i64,
                        diff_count: self.current_diff.total_changes as i64,
                        alert_count: self.heuristic_alerts.len() as i64,
                        last_message: "manual run".into(),
                    };
                    let outcome = ScriptEngine::execute_script(&script, &ctx);
                    for l in outcome.logs {
                        self.script_output_log.insert(0, format!("[Manual] {l}"));
                    }
                    self.script_output_log
                        .insert(0, format!("[Return] {}", outcome.return_value));
                    for stmt in outcome.queued_sql {
                        self.run_sql(stmt);
                    }
                }
            }
        });

        ui.separator();
        ui.columns(2, |cols| {
            cols[0].strong("Scripts");
            for (i, s) in self.script_engine.scripts.iter_mut().enumerate() {
                cols[0].horizontal(|ui| {
                    ui.checkbox(&mut s.enabled, "");
                    if ui
                        .selectable_label(
                            self.selected_script_idx == i,
                            format!("{} [{}]", s.name, s.hook.label()),
                        )
                        .clicked()
                    {
                        self.selected_script_idx = i;
                    }
                });
            }

            if let Some(s) = self.script_engine.scripts.get_mut(self.selected_script_idx) {
                cols[1].horizontal(|ui| {
                    ui.label("Name:");
                    ui.text_edit_singleline(&mut s.name);
                    egui::ComboBox::from_id_salt("hook_cb")
                        .selected_text(s.hook.label())
                        .show_ui(ui, |ui| {
                            for h in [
                                TriggerHook::Manual,
                                TriggerHook::OnConnect,
                                TriggerHook::OnQueryResult,
                                TriggerHook::OnRowChanged,
                                TriggerHook::OnHeuristicMatch,
                                TriggerHook::OnPollTick,
                            ] {
                                ui.selectable_value(&mut s.hook, h, h.label());
                            }
                        });
                });
                cols[1].add(
                    egui::TextEdit::multiline(&mut s.code)
                        .font(egui::TextStyle::Monospace)
                        .desired_rows(12)
                        .desired_width(f32::INFINITY),
                );
            }
        });

        ui.separator();
        ui.strong("Script Output");
        ScrollArea::vertical().max_height(140.0).show(ui, |ui| {
            for line in &self.script_output_log {
                ui.monospace(line);
            }
        });
    }

    fn ui_discovery(&mut self, ui: &mut egui::Ui) {
        ui.heading("Local & LAN SQL Server Discovery");
        ui.horizontal(|ui| {
            ui.label("Extra IPs/Hosts (comma-separated):");
            ui.text_edit_singleline(&mut self.discovery_extra_hosts);
            if ui
                .add_enabled(!self.discovery_scanning, egui::Button::new("📡 Scan Now"))
                .clicked()
            {
                self.discovery_scanning = true;
                let extras: Vec<String> = self
                    .discovery_extra_hosts
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                let tx = self.tx.clone();
                self.runtime.spawn(async move {
                    let found = discover_local_servers(extras).await;
                    let _ = tx.send(BgEvent::DiscoveryDone(found));
                });
            }
        });
        ui.separator();

        if self.discovery_scanning {
            ui.spinner();
            ui.label("Probing ports 5432, 5433, 3306, 3307, 1433 and scanning local SQLite files...");
        }

        let items = self.discovered_servers.clone();
        for srv in items {
            ui.group(|ui| {
                ui.horizontal(|ui| {
                    ui.strong(&srv.label);
                    ui.label(format!("{}:{}", srv.host, srv.port));
                    ui.label(&srv.detail);
                    if ui.button("Import to Credentials").clicked() {
                        let mut p = ConnectionProfile::default();
                        p.name = srv.label.clone();
                        p.driver = srv.driver;
                        p.host = srv.host.clone();
                        p.port = srv.port;
                        if srv.driver == DbDriver::Sqlite {
                            p.database = srv.detail.clone();
                        }
                        self.editing_profile = p;
                        self.active_tab = ActiveTab::Credentials;
                    }
                });
            });
        }
    }

    fn ui_rest_client(&mut self, ui: &mut egui::Ui) {
        ui.heading("Partial REST Client — Catch & Replay");
        let is_running = self.catch_running.lock().map(|g| *g).unwrap_or(false);
        ui.horizontal(|ui| {
            ui.label("Catch Listener Port:");
            ui.add(egui::DragValue::new(&mut self.settings.rest_catch_port));
            if !is_running {
                if ui.button("▶ Start Catch Listener").clicked() {
                    if let Ok(mut g) = self.catch_running.lock() {
                        *g = true;
                    }
                    let port = self.settings.rest_catch_port;
                    let inbox = Arc::clone(&self.caught_requests);
                    let running = Arc::clone(&self.catch_running);
                    self.runtime.spawn(async move {
                        spawn_catch_listener(port, inbox, running);
                    });
                }
            } else if ui.button("⏹ Stop Catch Listener").clicked() {
                if let Ok(mut g) = self.catch_running.lock() {
                    *g = false;
                }
            }
            ui.label(if is_running {
                format!("Listening on http://127.0.0.1:{}", self.settings.rest_catch_port)
            } else {
                "Listener stopped".into()
            });
        });

        ui.separator();
        ui.columns(2, |cols| {
            cols[0].strong("Caught Requests (Click to Load into Replay)");
            let caught = self
                .caught_requests
                .lock()
                .map(|g| g.clone())
                .unwrap_or_default();
            ScrollArea::vertical().max_height(350.0).show(&mut cols[0], |ui| {
                for req in caught {
                    let label = format!(
                        "#{} [{}] {} {}",
                        req.id,
                        req.timestamp.format("%H:%M:%S"),
                        req.method,
                        req.url
                    );
                    if ui.selectable_label(false, label).clicked() {
                        self.replay_method = req.method;
                        self.replay_url = req.url;
                        self.replay_headers = req
                            .headers
                            .iter()
                            .map(|(k, v)| format!("{k}: {v}"))
                            .collect::<Vec<_>>()
                            .join("\n");
                        self.replay_body = req.body;
                    }
                }
            });

            cols[1].strong("Replay Composer");
            cols[1].horizontal(|ui| {
                ui.add(egui::TextEdit::singleline(&mut self.replay_method).desired_width(70.0));
                ui.text_edit_singleline(&mut self.replay_url);
                if ui.button("🚀 Replay").clicked() {
                    let method = self.replay_method.clone();
                    let url = self.replay_url.clone();
                    let headers = self.replay_headers.clone();
                    let api_key = self.replay_api_key.clone();
                    let body = self.replay_body.clone();
                    let tx = self.tx.clone();
                    self.runtime.spawn(async move {
                        match replay_request(&method, &url, &headers, &api_key, &body).await {
                            Ok(r) => {
                                let _ = tx.send(BgEvent::RestReplayed(r));
                            }
                            Err(e) => {
                                let _ = tx.send(BgEvent::RestError(e.to_string()));
                            }
                        }
                    });
                }
            });
            cols[1].horizontal(|ui| {
                ui.label("API Key / Bearer:");
                ui.add(egui::TextEdit::singleline(&mut self.replay_api_key).password(true));
            });
            cols[1].label("Headers:");
            cols[1].add(
                egui::TextEdit::multiline(&mut self.replay_headers)
                    .font(egui::TextStyle::Monospace)
                    .desired_rows(3)
                    .desired_width(f32::INFINITY),
            );
            cols[1].label("Request Body:");
            cols[1].add(
                egui::TextEdit::multiline(&mut self.replay_body)
                    .font(egui::TextStyle::Monospace)
                    .desired_rows(4)
                    .desired_width(f32::INFINITY),
            );

            if let Some(resp) = &self.replay_response {
                cols[1].separator();
                cols[1].strong(format!(
                    "Response: HTTP {} ({} ms)",
                    resp.status_code, resp.elapsed_ms
                ));
                if cols[1].button("💉 Load Response into SQL JSON Injector").clicked() {
                    self.json_inject_input = resp.body.clone();
                    self.show_inject_modal = true;
                }
                ScrollArea::vertical().max_height(150.0).show(&mut cols[1], |ui| {
                    ui.monospace(&resp.body);
                });
            }
        });
    }

    fn ui_ai_assistant(&mut self, ui: &mut egui::Ui) {
        ui.heading("Cloud AI Schema & Metadata Assistant");
        egui::Grid::new("ai_grid").num_columns(2).show(ui, |ui| {
            ui.label("API Provider:");
            egui::ComboBox::from_id_salt("ai_prov_cb")
                .selected_text(self.ai_config.provider.label())
                .show_ui(ui, |ui| {
                    for p in [AiProvider::GoogleNative, AiProvider::OpenAiCompatible] {
                        if ui
                            .selectable_value(&mut self.ai_config.provider, p, p.label())
                            .clicked()
                        {
                            self.ai_config.model = match p {
                                AiProvider::GoogleNative => "gemini-2.5-flash".into(),
                                AiProvider::OpenAiCompatible => "gpt-4o-mini".into(),
                            };
                        }
                    }
                });
            ui.end_row();

            if self.ai_config.provider == AiProvider::OpenAiCompatible {
                ui.label("OpenAI-Compatible Base URL:");
                ui.text_edit_singleline(&mut self.ai_config.openai_base_url);
                ui.end_row();
            }

            ui.label("Model:");
            ui.text_edit_singleline(&mut self.ai_config.model);
            ui.end_row();

            ui.label("API Key:");
            ui.add(egui::TextEdit::singleline(&mut self.ai_config.api_key).password(true));
            ui.end_row();
        });

        ui.horizontal(|ui| {
            ui.checkbox(&mut self.ai_config.include_schema, "Attach Schema & Structure");
            ui.checkbox(&mut self.ai_config.include_sample_rows, "Attach Sample Rows");
            ui.checkbox(&mut self.ai_config.include_alerts, "Attach Heuristic Alerts");
        });

        ui.label("Prompt:");
        ui.add(
            egui::TextEdit::multiline(&mut self.ai_prompt)
                .desired_rows(3)
                .desired_width(f32::INFINITY),
        );

        ui.horizontal(|ui| {
            if ui
                .add_enabled(!self.ai_busy, egui::Button::new("✨ Send to Cloud AI"))
                .clicked()
            {
                self.ai_busy = true;
                let cfg = self.ai_config.clone();
                let ctx_bundle = build_context_bundle(
                    &cfg,
                    &self.tables,
                    self.selected_table.as_deref(),
                    Some(&self.current_result),
                    &self.heuristic_alerts,
                );
                let prompt = self.ai_prompt.clone();
                let tx = self.tx.clone();
                self.runtime.spawn(async move {
                    match send_ai_prompt(&cfg, &ctx_bundle, &prompt).await {
                        Ok(text) => {
                            let _ = tx.send(BgEvent::AiResponse(text));
                        }
                        Err(e) => {
                            let _ = tx.send(BgEvent::AiError(e.to_string()));
                        }
                    }
                });
            }
            if self.ai_busy {
                ui.spinner();
            }
            if !self.ai_response.is_empty() && ui.button("📋 Copy Response to SQL Editor").clicked() {
                self.query_sql = self.ai_response.clone();
                self.active_tab = ActiveTab::Browser;
            }
        });

        ui.separator();
        ScrollArea::vertical().show(ui, |ui| {
            ui.monospace(&self.ai_response);
        });
    }

    fn ui_settings(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        ui.heading("Appearance & Polling Settings");
        let mut changed = false;

        ui.horizontal(|ui| {
            ui.label("Font Size:");
            if ui
                .add(egui::Slider::new(&mut self.settings.font_size, 10.0..=24.0))
                .changed()
            {
                changed = true;
            }
        });

        let mut color_row = |label: &str, target: &mut RgbaColor| {
            ui.horizontal(|ui| {
                ui.label(label);
                let mut c = target.to_color32();
                if ui.color_edit_button_srgba(&mut c).changed() {
                    *target = RgbaColor::from_color32(c);
                    changed = true;
                }
            });
        };

        color_row("Primary Font Color:", &mut self.settings.primary_font_color);
        color_row("Secondary Font Color:", &mut self.settings.secondary_font_color);
        color_row("SQL Keyword / Header Color:", &mut self.settings.sql_keyword_color);
        color_row("Realtime Added Row Highlight:", &mut self.settings.highlight_added_color);
        color_row("Realtime Modified Cell Highlight:", &mut self.settings.highlight_modified_color);
        color_row("Realtime Deleted Row Highlight:", &mut self.settings.highlight_deleted_color);
        color_row("Heuristic Alert Highlight:", &mut self.settings.highlight_heuristic_color);
        color_row("Search Hit Highlight:", &mut self.settings.highlight_search_color);
        color_row("Panel Background Color:", &mut self.settings.panel_bg_color);

        ui.separator();
        ui.horizontal(|ui| {
            if ui.button("💾 Save Settings").clicked() {
                self.settings.apply_to_ctx(ctx);
                let _ = self.settings.save();
                self.status_banner = "Settings saved.".into();
            }
            if ui.button("↺ Reset Defaults").clicked() {
                self.settings = AppSettings::default();
                self.settings.apply_to_ctx(ctx);
                let _ = self.settings.save();
            }
        });

        if changed {
            self.settings.apply_to_ctx(ctx);
        }
    }
}
