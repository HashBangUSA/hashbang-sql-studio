#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod ai_client;
mod app;
mod credentials;
mod db;
mod diff;
mod discovery;
mod heuristics;
mod models;
mod rest_client;
mod scripting;
mod search_index;
mod settings;

use std::sync::Arc;

fn main() -> eframe::Result<()> {
    let runtime = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to initialize Tokio runtime"),
    );

    let native_options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1480.0, 920.0])
            .with_min_inner_size([1080.0, 680.0])
            .with_title("Hash Bang SQL Studio — Hash Bang LLC"),
        ..Default::default()
    };

    eframe::run_native(
        "Hash Bang SQL Studio",
        native_options,
        Box::new(move |cc| Ok(Box::new(app::SqlStudioApp::new(cc, runtime)))),
    )
}
