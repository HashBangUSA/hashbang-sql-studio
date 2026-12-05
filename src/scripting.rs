use rhai::{Dynamic, Engine, Scope};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TriggerHook {
    Manual,
    OnConnect,
    OnQueryResult,
    OnRowChanged,
    OnHeuristicMatch,
    OnPollTick,
}

impl TriggerHook {
    pub fn label(&self) -> &'static str {
        match self {
            TriggerHook::Manual => "Manual",
            TriggerHook::OnConnect => "OnConnect",
            TriggerHook::OnQueryResult => "OnQueryResult",
            TriggerHook::OnRowChanged => "OnRowChanged",
            TriggerHook::OnHeuristicMatch => "OnHeuristicMatch",
            TriggerHook::OnPollTick => "OnPollTick",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScriptAction {
    pub id: String,
    pub name: String,
    pub hook: TriggerHook,
    pub enabled: bool,
    pub code: String,
}

pub struct ScriptContext {
    pub table_name: String,
    pub row_count: i64,
    pub diff_count: i64,
    pub alert_count: i64,
    pub last_message: String,
}

pub struct ScriptOutcome {
    pub logs: Vec<String>,
    pub queued_sql: Vec<String>,
    pub return_value: String,
}

pub struct ScriptEngine {
    pub scripts: Vec<ScriptAction>,
}

impl Default for ScriptEngine {
    fn default() -> Self {
        Self {
            scripts: vec![
                ScriptAction {
                    id: "scr_alert_logger".into(),
                    name: "Log Heuristic Matches".into(),
                    hook: TriggerHook::OnHeuristicMatch,
                    enabled: true,
                    code: r#"// Runs whenever a heuristic rule flags a condition
log("Heuristic fired on table: " + table_name + " (alerts=" + alert_count + ")");
if alert_count > 0 {
    log("Summary: " + last_message);
}
"ok""#
                        .into(),
                },
                ScriptAction {
                    id: "scr_diff_audit".into(),
                    name: "Audit Realtime Row Changes".into(),
                    hook: TriggerHook::OnRowChanged,
                    enabled: false,
                    code: r#"// Queues an audit insert when live polling detects mutations
if diff_count > 0 && table_name != "audit_events" {
    log("Detected " + diff_count + " changes on " + table_name);
    queue_sql("INSERT INTO audit_events (actor, action, severity, payload) VALUES ('rhai-hook', 'ROW_CHANGE', 'INFO', 'table=" + table_name + "');");
}
diff_count"#
                        .into(),
                },
            ],
        }
    }
}

impl ScriptEngine {
    pub fn run_hook(&self, hook: TriggerHook, ctx: &ScriptContext) -> Vec<(String, ScriptOutcome)> {
        let mut results = Vec::new();
        for script in &self.scripts {
            if script.enabled && script.hook == hook {
                results.push((script.name.clone(), Self::execute_script(script, ctx)));
            }
        }
        results
    }

    pub fn execute_script(script: &ScriptAction, ctx: &ScriptContext) -> ScriptOutcome {
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let queued_sql = Arc::new(Mutex::new(Vec::<String>::new()));

        let mut engine = Engine::new();
        let logs_clone = Arc::clone(&logs);
        engine.register_fn("log", move |msg: &str| {
            if let Ok(mut guard) = logs_clone.lock() {
                guard.push(msg.to_string());
            }
        });

        let sql_clone = Arc::clone(&queued_sql);
        engine.register_fn("queue_sql", move |stmt: &str| {
            if let Ok(mut guard) = sql_clone.lock() {
                guard.push(stmt.to_string());
            }
        });

        let mut scope = Scope::new();
        scope.push("table_name", ctx.table_name.clone());
        scope.push("row_count", ctx.row_count);
        scope.push("diff_count", ctx.diff_count);
        scope.push("alert_count", ctx.alert_count);
        scope.push("last_message", ctx.last_message.clone());

        let return_value = match engine.eval_with_scope::<Dynamic>(&mut scope, &script.code) {
            Ok(val) => val.to_string(),
            Err(err) => format!("Script error: {err}"),
        };

        let out_logs = logs.lock().map(|g| g.clone()).unwrap_or_default();
        let out_sql = queued_sql.lock().map(|g| g.clone()).unwrap_or_default();

        ScriptOutcome {
            logs: out_logs,
            queued_sql: out_sql,
            return_value,
        }
    }
}
