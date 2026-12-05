# Hash Bang SQL Studio

An interactive, Windows-native SQL browser and database workbench written in Rust (`eframe` / `egui` + `sqlx` + `tokio`), developed by **Hash Bang LLC** ([hashbang.win](https://hashbang.win)) and licensed under **GPL-3.0-or-later**.

## Features

- **Multi-Engine SQL Browser:** Connect to **PostgreSQL**, **MySQL/MariaDB**, and **SQLite** with full table browsing, schema inspection, and interactive data grids.
- **Raw Server Responses:** Live docked console logging every SQL statement, execution duration (ms), rows affected, driver diagnostics, and raw response payloads.
- **Direct Data Push, Injection & DDL Editor:** Inline cell editing (`UPDATE` generation), single/batch row injection (`INSERT` / JSON import), visual `CREATE TABLE` designer, and `ALTER TABLE` editor.
- **Real-Time Change Highlighting:** Optional background polling with configurable interval (ms) that diffs live table snapshots and highlights added rows, modified cells, and deleted rows in real time.
- **Encrypted Connections & Certificate Import:** Configurable TLS/SSL modes (`Disable`, `Prefer`, `Require`, `VerifyCa`, `VerifyFull`) with native Windows file dialogs to import custom CA certs, client certs, and private keys.
- **Encrypted Credential Vault:** Save server addresses, usernames, passwords, and API keys locally encrypted with AES-256-GCM. Supports **Standard**, **Guest (read-only/anonymous)**, and **API Key** access modes.
- **Backup & Restore:** Export databases or individual tables to local `.sql` files and restore/execute `.sql` dumps from disk.
- **Pattern Recognition Heuristics:** Built-in heuristic scanner detecting regex patterns (e.g., PII/tokens/errors), numeric threshold breaches, statistical outliers (z-score), high null ratios, and mutation spikes.
- **Scriptable Actions with Trigger Hooks:** Embedded **Rhai** scripting engine supporting hooks (`OnConnect`, `OnQueryResult`, `OnRowChanged`, `OnHeuristicMatch`, `OnPollTick`, `Manual`).
- **Local SQL Server Discovery:** Async scanner probing localhost & LAN ports (`5432`, `3306`, `1433`, `5433`, `3307`) with banner grabbing, plus local `.sqlite`/`.db` file discovery.
- **REST Catch & Replay Client:** Built-in local HTTP Catch listener (`127.0.0.1:8787`) to capture incoming REST requests, edit headers/payloads/API keys, replay them, and inject JSON responses into SQL tables.
- **Indexed Table Search:** In-memory inverted search index across table names, columns, and cell values for instant search and jump-to-row navigation.
- **Cloud AI Integration:** Pass database schema, table metadata, sample rows, and heuristic alerts to **Google Native (Gemini API)** or any **OpenAI-compatible** endpoint (OpenAI, OpenRouter, Ollama, vLLM, etc.).
- **Customizable Appearance:** Full Settings panel with live color pickers for primary/secondary fonts, SQL keywords, change diff highlights, heuristic alerts, and font scaling.

## Building & Running in Visual Studio Code (Windows)

### Prerequisites
1. **Rust toolchain (MSVC):** Install via [rustup.rs](https://rustup.rs/) (`x86_64-pc-windows-msvc`).
2. **Visual Studio Build Tools:** Install the *Desktop development with C++* workload (for the MSVC linker).
3. **VS Code Extensions:** Open this folder in VS Code and accept the recommended extensions (`rust-analyzer`, `CodeLLDB`, `Even Better TOML`).

### Quick Start
1. Extract the `.zip` archive and open the `hashbang-sql-studio` folder in **VS Code**.
2. Press **`Ctrl+Shift+B`** to run `cargo build`.
3. Press **`F5`** to launch and debug via CodeLLDB (or run `cargo run --release` in the VS Code terminal for maximum speed).
4. Click **Quick Demo SQLite** in the top toolbar to immediately spin up a local SQLite database with sample tables and test every feature offline.

## License
Copyright (C) 2026 Hash Bang LLC — [https://hashbang.win](https://hashbang.win)  
Licensed under the **GNU General Public License v3.0** (`LICENSE`).
