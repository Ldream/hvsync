mod modals;
mod panels;
mod tray;
mod widgets;

pub(crate) use tray::{
    configure_fonts, configure_style, create_tray, extract_win32_hwnd, TrayHolder, TrayLabels,
};
pub(crate) use widgets::{
    draw_activity_list, draw_conflict_list, draw_log_list, format_bytes, BottomTab,
};

use crate::win_helpers::set_console_visible;
use anyhow::Result;
use eframe::egui;
use hvsync_core::SyncHandle;
use hvsync_protocol::hv_socket::is_service_registered;
use hvsync_protocol::AppConfig;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub fn run_gui(config: AppConfig, config_path: PathBuf, handle: SyncHandle) -> Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("hvsync — Hyper-V 高速工程同步")
            .with_inner_size([1180.0, 740.0])
            .with_min_inner_size([900.0, 560.0]),
        ..Default::default()
    };

    eframe::run_native(
        "hvsync",
        options,
        Box::new(move |cc| {
            configure_fonts(&cc.egui_ctx);
            configure_style(&cc.egui_ctx);

            let repaint_ctx = cc.egui_ctx.clone();
            handle.set_repaint_callback(move || {
                repaint_ctx.request_repaint();
            });

            let main_hwnd = extract_win32_hwnd(cc);
            let allow_exit = Arc::new(AtomicBool::new(false));
            let show_console_flag = Arc::new(AtomicBool::new(config.show_console));
            let tray = create_tray(
                main_hwnd,
                cc.egui_ctx.clone(),
                handle.clone(),
                allow_exit.clone(),
                show_console_flag.clone(),
                TrayLabels {
                    tooltip: "hvsync — Hyper-V 高速工程同步",
                    open: "打开 hvsync 主界面",
                },
                true,
            );
            let app = HvSyncApp::new(
                config,
                config_path,
                handle,
                tray,
                allow_exit,
                show_console_flag,
            );
            Ok(Box::new(app))
        }),
    )
    .map_err(|e| anyhow::anyhow!("启动 egui 窗口失败: {}", e))
}

struct HvSyncApp {
    config: AppConfig,
    /// Last successfully persisted configuration. UI-only toggles (for example the console
    /// checkbox) save from this snapshot so unsaved profile/transport edits are not persisted
    /// silently with unrelated state.
    saved_config: AppConfig,
    config_path: PathBuf,
    handle: SyncHandle,
    tray: Option<TrayHolder>,
    selected_idx: Option<usize>,
    custom_ignore_buf: String,
    bottom_tab: BottomTab,
    show_transport_modal: bool,
    show_guest_help: bool,
    hv_registered: bool,
    last_hv_check: Instant,
    toast: Option<(String, Instant)>,
    allow_exit: Arc<AtomicBool>,
    show_console_flag: Arc<AtomicBool>,
    dirty: bool,
    pending_delete: Option<String>,
}

impl HvSyncApp {
    fn new(
        config: AppConfig,
        config_path: PathBuf,
        handle: SyncHandle,
        tray: Option<TrayHolder>,
        allow_exit: Arc<AtomicBool>,
        show_console_flag: Arc<AtomicBool>,
    ) -> Self {
        let selected_idx = if config.profiles.is_empty() {
            None
        } else {
            Some(0)
        };
        let custom_ignore_buf = selected_idx
            .and_then(|i| config.profiles.get(i))
            .map(|p| p.custom_ignores.join("\n"))
            .unwrap_or_default();
        let hv_registered = is_service_registered(&config.transport.hyperv_service_guid);
        let saved_config = config.clone();

        Self {
            config,
            saved_config,
            config_path,
            handle,
            tray,
            selected_idx,
            custom_ignore_buf,
            bottom_tab: BottomTab::Activity,
            show_transport_modal: false,
            show_guest_help: false,
            hv_registered,
            last_hv_check: Instant::now(),
            toast: None,
            allow_exit,
            show_console_flag,
            dirty: false,
            pending_delete: None,
        }
    }

    fn set_toast(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), Instant::now()));
    }

    fn select_profile(&mut self, idx: usize) {
        self.flush_custom_ignore_to_selected();
        self.selected_idx = Some(idx);
        self.custom_ignore_buf = self
            .config
            .profiles
            .get(idx)
            .map(|p| p.custom_ignores.join("\n"))
            .unwrap_or_default();
    }

    fn flush_custom_ignore_to_selected(&mut self) {
        if let Some(idx) = self.selected_idx {
            if let Some(p) = self.config.profiles.get_mut(idx) {
                p.custom_ignores = self
                    .custom_ignore_buf
                    .lines()
                    .map(|l| l.trim().to_string())
                    .filter(|l| !l.is_empty())
                    .collect();
            }
        }
    }

    fn save_and_apply(&mut self) {
        self.flush_custom_ignore_to_selected();
        match self.config.save(&self.config_path) {
            Ok(()) => {
                self.handle.reload_config(self.config.clone());
                self.saved_config = self.config.clone();
                self.dirty = false;
                self.set_toast("配置已保存并热生效（已下发至 VM）");
            }
            Err(e) => {
                self.set_toast(format!("保存配置失败: {}", e));
            }
        }
    }
}

impl eframe::App for HvSyncApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if self.allow_exit.load(Ordering::SeqCst) {
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            return;
        }

        // Minimize to system tray on window X click unless user chose "退出"
        if ctx.input(|i| i.viewport().close_requested())
            && !self.allow_exit.load(Ordering::SeqCst)
            && self.tray.is_some()
        {
            ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
            set_console_visible(false);
        }

        // Refresh HV registry badge periodically when user may have just accepted UAC
        if self.last_hv_check.elapsed() > Duration::from_secs(3) {
            self.hv_registered = is_service_registered(&self.config.transport.hyperv_service_guid);
            self.last_hv_check = Instant::now();
        }

        // Periodic light poll for tray events and live stats
        ctx.request_repaint_after(Duration::from_millis(250));

        let snap = self.handle.snapshot();
        self.draw_top_bar(ctx, &snap);
        self.draw_status_bar(ctx, &snap);
        self.draw_profile_list(ctx, &snap);
        self.draw_central_panel(ctx, &snap);
        self.draw_modals(ctx);
    }
}
