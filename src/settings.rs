use egui::Color32;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct RgbaColor {
    pub r: u8,
    pub g: u8,
    pub b: u8,
    pub a: u8,
}

impl RgbaColor {
    pub const fn new(r: u8, g: u8, b: u8, a: u8) -> Self {
        Self { r, g, b, a }
    }

    pub fn to_color32(self) -> Color32 {
        Color32::from_rgba_unmultiplied(self.r, self.g, self.b, self.a)
    }

    pub fn from_color32(c: Color32) -> Self {
        Self {
            r: c.r(),
            g: c.g(),
            b: c.b(),
            a: c.a(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppSettings {
    pub font_size: f32,
    pub primary_font_color: RgbaColor,
    pub secondary_font_color: RgbaColor,
    pub sql_keyword_color: RgbaColor,
    pub highlight_added_color: RgbaColor,
    pub highlight_modified_color: RgbaColor,
    pub highlight_deleted_color: RgbaColor,
    pub highlight_heuristic_color: RgbaColor,
    pub highlight_search_color: RgbaColor,
    pub panel_bg_color: RgbaColor,
    pub polling_enabled: bool,
    pub polling_interval_ms: u64,
    pub max_rows_per_fetch: usize,
    pub rest_catch_port: u16,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            font_size: 14.0,
            primary_font_color: RgbaColor::new(230, 237, 243, 255),
            secondary_font_color: RgbaColor::new(139, 148, 158, 255),
            sql_keyword_color: RgbaColor::new(121, 192, 255, 255),
            highlight_added_color: RgbaColor::new(35, 134, 54, 110),
            highlight_modified_color: RgbaColor::new(210, 153, 34, 120),
            highlight_deleted_color: RgbaColor::new(218, 54, 51, 110),
            highlight_heuristic_color: RgbaColor::new(188, 76, 178, 125),
            highlight_search_color: RgbaColor::new(56, 139, 253, 125),
            panel_bg_color: RgbaColor::new(18, 22, 28, 255),
            polling_enabled: false,
            polling_interval_ms: 3000,
            max_rows_per_fetch: 500,
            rest_catch_port: 8787,
        }
    }
}

impl AppSettings {
    pub fn config_path() -> PathBuf {
        let mut dir = dirs::config_dir().unwrap_or_else(|| PathBuf::from("."));
        dir.push("HashBangSqlStudio");
        let _ = fs::create_dir_all(&dir);
        dir.push("settings.json");
        dir
    }

    pub fn load() -> Self {
        let path = Self::config_path();
        if let Ok(data) = fs::read_to_string(path) {
            if let Ok(parsed) = serde_json::from_str(&data) {
                return parsed;
            }
        }
        Self::default()
    }

    pub fn save(&self) -> anyhow::Result<()> {
        let path = Self::config_path();
        let json = serde_json::to_string_pretty(self)?;
        fs::write(path, json)?;
        Ok(())
    }

    pub fn apply_to_ctx(&self, ctx: &egui::Context) {
        let mut style = (*ctx.style()).clone();
        style.visuals.dark_mode = true;
        style.visuals.panel_fill = self.panel_bg_color.to_color32();
        style.visuals.override_text_color = Some(self.primary_font_color.to_color32());
        style.text_styles.insert(
            egui::TextStyle::Body,
            egui::FontId::proportional(self.font_size),
        );
        style.text_styles.insert(
            egui::TextStyle::Monospace,
            egui::FontId::monospace(self.font_size),
        );
        ctx.set_style(style);
    }
}
