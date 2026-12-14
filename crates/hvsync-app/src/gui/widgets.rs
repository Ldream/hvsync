use eframe::egui;
use hvsync_core::{EngineSnapshot, LogLevel, SyncDirection};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BottomTab {
    Activity,
    Logs,
    Conflicts,
}

/// Newest first. Shared by the Host GUI and the Guest monitor window.
pub(crate) fn draw_activity_list(ui: &mut egui::Ui, snap: &EngineSnapshot) {
    if snap.activities.is_empty() {
        ui.label(egui::RichText::new("暂无同步记录...").weak());
    }
    for act in snap.activities.iter().rev() {
        ui.horizontal(|ui| {
            ui.monospace(&act.timestamp);
            let (dir_txt, dir_col) = match act.direction {
                SyncDirection::HostToGuest => ("Host → VM", egui::Color32::from_rgb(56, 189, 248)),
                SyncDirection::GuestToHost => ("VM → Host", egui::Color32::from_rgb(168, 85, 247)),
            };
            ui.colored_label(dir_col, dir_txt);
            ui.label(format!("[{}]", act.profile_name));
            ui.label(&act.action);
            ui.monospace(&act.rel_path);
            if act.bytes > 0 {
                ui.label(egui::RichText::new(format_bytes(act.bytes)).small().weak());
            }
        });
    }
}

/// Newest first.
pub(crate) fn draw_log_list(ui: &mut egui::Ui, snap: &EngineSnapshot) {
    for log in snap.logs.iter().rev() {
        ui.horizontal(|ui| {
            ui.monospace(&log.timestamp);
            let col = match log.level {
                LogLevel::Info => egui::Color32::LIGHT_GRAY,
                LogLevel::Warn => egui::Color32::from_rgb(245, 158, 11),
                LogLevel::Error => egui::Color32::from_rgb(239, 68, 68),
            };
            ui.colored_label(col, &log.message);
        });
    }
}

pub(crate) fn draw_conflict_list(ui: &mut egui::Ui, snap: &EngineSnapshot) {
    if snap.conflicts.is_empty() {
        ui.label(egui::RichText::new("暂无并发修改冲突，一切正常。").weak());
    }
    for c in &snap.conflicts {
        ui.horizontal(|ui| {
            ui.monospace(&c.timestamp);
            ui.colored_label(
                egui::Color32::from_rgb(239, 68, 68),
                format!("[{}]", c.profile_name),
            );
            ui.monospace(&c.rel_path);
            ui.label("→ 备份:");
            ui.monospace(&c.backup_path);
        });
    }
}

pub(crate) fn format_bytes(b: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let f = b as f64;
    if f >= GB {
        format!("{:.2} GB", f / GB)
    } else if f >= MB {
        format!("{:.2} MB", f / MB)
    } else if f >= KB {
        format!("{:.1} KB", f / KB)
    } else {
        format!("{} B", b)
    }
}
