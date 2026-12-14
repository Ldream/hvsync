use crate::win_helpers::{
    elevate_register_hv, open_in_explorer, request_window_close, set_console_visible,
    show_and_focus_window,
};
use anyhow::Result;
use eframe::egui;
use hvsync_core::{EngineSnapshot, LogLevel, SyncDirection, SyncHandle};
use hvsync_protocol::hv_socket::is_service_registered;
use hvsync_protocol::{AppConfig, IgnorePreset, ProfileConfig};
use raw_window_handle::{HasWindowHandle, RawWindowHandle};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tray_icon::menu::{Menu, MenuEvent, MenuItem, PredefinedMenuItem};
use tray_icon::{Icon, MouseButton, MouseButtonState, TrayIcon, TrayIconBuilder, TrayIconEvent};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BottomTab {
    Activity,
    Logs,
    Conflicts,
}

pub(crate) struct TrayHolder {
    _tray: TrayIcon,
}

/// User-visible strings that differ between the Host tray and the Guest monitor tray.
pub(crate) struct TrayLabels {
    /// Tooltip of the tray icon.
    pub(crate) tooltip: &'static str,
    /// Menu entry that re-shows the main window.
    pub(crate) open: &'static str,
}

pub(crate) fn extract_win32_hwnd(cc: &eframe::CreationContext<'_>) -> isize {
    #[cfg(windows)]
    {
        if let Ok(wh) = cc.window_handle() {
            if let RawWindowHandle::Win32(h) = wh.as_raw() {
                return h.hwnd.get();
            }
        }
    }
    let _ = cc;
    0
}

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

pub(crate) fn configure_fonts(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();

    // Load Windows system Chinese font (Microsoft YaHei / SimHei) for crisp Chinese text
    let cjk_candidates = [
        r"C:\Windows\Fonts\msyh.ttc",
        r"C:\Windows\Fonts\msyh.ttf",
        r"C:\Windows\Fonts\simhei.ttf",
        r"C:\Windows\Fonts\Deng.ttf",
    ];
    for path in cjk_candidates {
        if let Ok(bytes) = std::fs::read(path) {
            fonts.font_data.insert(
                "win_cjk".to_owned(),
                Arc::new(egui::FontData::from_owned(bytes)),
            );
            fonts
                .families
                .entry(egui::FontFamily::Proportional)
                .or_default()
                .insert(0, "win_cjk".to_owned());
            fonts
                .families
                .entry(egui::FontFamily::Monospace)
                .or_default()
                .push("win_cjk".to_owned());
            break;
        }
    }

    if let Ok(bytes) = std::fs::read(r"C:\Windows\Fonts\consola.ttf") {
        fonts.font_data.insert(
            "consolas".to_owned(),
            Arc::new(egui::FontData::from_owned(bytes)),
        );
        fonts
            .families
            .entry(egui::FontFamily::Monospace)
            .or_default()
            .insert(0, "consolas".to_owned());
    }

    ctx.set_fonts(fonts);
}

pub(crate) fn configure_style(ctx: &egui::Context) {
    let mut style = (*ctx.style()).clone();
    style.spacing.item_spacing = egui::vec2(8.0, 6.0);
    style.spacing.button_padding = egui::vec2(10.0, 5.0);
    style.visuals.window_corner_radius = egui::CornerRadius::same(8);
    style.visuals.widgets.inactive.corner_radius = egui::CornerRadius::same(6);
    style.visuals.widgets.hovered.corner_radius = egui::CornerRadius::same(6);
    style.visuals.widgets.active.corner_radius = egui::CornerRadius::same(6);
    ctx.set_style(style);
}

fn create_tray_icon_rgba() -> Icon {
    let size = 32usize;
    let mut rgba = vec![0u8; size * size * 4];
    for y in 0..size {
        for x in 0..size {
            let dx = x as f32 - 15.5;
            let dy = y as f32 - 15.5;
            let dist = (dx * dx + dy * dy).sqrt();
            let idx = (y * size + x) * 4;
            if dist <= 14.0 {
                // Teal circle with white double-arrow accent in center
                let is_arrow = (dy.abs() < 2.2 && dx.abs() < 8.5)
                    || ((dx - 4.0).abs() + (dy + 3.0).abs() < 3.5)
                    || ((dx + 4.0).abs() + (dy - 3.0).abs() < 3.5);
                if is_arrow {
                    rgba[idx..idx + 4].copy_from_slice(&[255, 255, 255, 255]);
                } else {
                    rgba[idx..idx + 4].copy_from_slice(&[22, 163, 148, 255]);
                }
            }
        }
    }
    Icon::from_rgba(rgba, size as u32, size as u32).expect("valid tray icon")
}

fn restore_main_window(main_hwnd: isize, ctx: &egui::Context, show_console_flag: &AtomicBool) {
    show_and_focus_window(main_hwnd);
    if show_console_flag.load(Ordering::SeqCst) {
        set_console_visible(true);
    }
    ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
    ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
    ctx.request_repaint();
}

/// `with_pause` is off for the Guest monitor tray: pausing is a Host-side decision.
pub(crate) fn create_tray(
    main_hwnd: isize,
    ctx: egui::Context,
    handle: SyncHandle,
    allow_exit: Arc<AtomicBool>,
    show_console_flag: Arc<AtomicBool>,
    labels: TrayLabels,
    with_pause: bool,
) -> Option<TrayHolder> {
    let menu = Menu::new();
    let item_show = MenuItem::new(labels.open, true, None);
    let item_pause = MenuItem::new("暂停 / 恢复全部同步", true, None);
    let item_quit = MenuItem::new("退出 hvsync", true, None);

    let id_show = item_show.id().clone();
    let id_toggle_pause = item_pause.id().clone();
    let id_quit = item_quit.id().clone();

    let _ = menu.append(&item_show);
    if with_pause {
        let _ = menu.append(&item_pause);
    }
    let _ = menu.append(&PredefinedMenuItem::separator());
    let _ = menu.append(&item_quit);

    // Handle tray icon clicks directly inside the Win32 message callback so it still works
    // when the main egui window is hidden (`Visible(false)`) and `App::update` is suspended.
    let tray_ctx = ctx.clone();
    let tray_console_flag = show_console_flag.clone();
    TrayIconEvent::set_event_handler(Some(move |ev: TrayIconEvent| {
        if matches!(
            ev,
            TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } | TrayIconEvent::DoubleClick {
                button: MouseButton::Left,
                ..
            }
        ) {
            restore_main_window(main_hwnd, &tray_ctx, &tray_console_flag);
        }
    }));

    MenuEvent::set_event_handler(Some(move |ev: MenuEvent| {
        if ev.id == id_show {
            restore_main_window(main_hwnd, &ctx, &show_console_flag);
        } else if ev.id == id_toggle_pause {
            let paused = handle.snapshot().global_paused;
            handle.set_global_paused(!paused);
            ctx.request_repaint();
        } else if ev.id == id_quit {
            allow_exit.store(true, Ordering::SeqCst);
            set_console_visible(false);
            handle.shutdown();
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            request_window_close(main_hwnd);
            ctx.request_repaint();
        }
    }));

    let tray = TrayIconBuilder::new()
        .with_tooltip(labels.tooltip)
        .with_icon(create_tray_icon_rgba())
        .with_menu(Box::new(menu))
        .with_menu_on_left_click(false)
        .build()
        .ok()?;

    Some(TrayHolder { _tray: tray })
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

        // Top Bar
        egui::TopBottomPanel::top("top_bar").show(ctx, |ui| {
            ui.add_space(4.0);
            ui.horizontal(|ui| {
                ui.heading("⚡ hvsync");
                ui.separator();

                // Connection Pill
                let (dot_color, conn_text) = if snap.connected {
                    let peer = snap.peer_name.as_deref().unwrap_or("VM");
                    (
                        egui::Color32::from_rgb(34, 197, 94),
                        format!("已连接 ({}) · {}", snap.transport_label, peer),
                    )
                } else {
                    (
                        egui::Color32::from_rgb(245, 158, 11),
                        format!(
                            "等待 VM 接入 (HV:{} / TCP:{})",
                            if snap.hv_listening { "监听中" } else { "未启" },
                            if snap.tcp_listening { "监听中" } else { "未启" }
                        ),
                    )
                };
                ui.colored_label(dot_color, "●");
                ui.label(conn_text);

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui
                        .button(if snap.global_paused {
                            "▶ 恢复全局同步"
                        } else {
                            "⏸ 暂停全部"
                        })
                        .clicked()
                    {
                        self.handle.set_global_paused(!snap.global_paused);
                    }

                    if ui.button("⚙ 传输设置").clicked() {
                        self.show_transport_modal = !self.show_transport_modal;
                    }

                    if ui
                        .checkbox(&mut self.config.show_console, "显示控制台")
                        .on_hover_text("开关 CMD 日志控制台窗口（默认关闭，状态自动记住）")
                        .changed()
                    {
                        self.show_console_flag
                            .store(self.config.show_console, Ordering::SeqCst);
                        let newly = set_console_visible(self.config.show_console);
                        if newly {
                            println!("=== hvsync 控制台日志（取消勾选界面上的「显示控制台」即可隐藏）===");
                            for log in &snap.logs {
                                println!("[{}] {}", log.timestamp, log.message);
                            }
                        }
                        // Persist only this preference; save from the last saved config so
                        // unrelated unsaved edits are not committed implicitly.
                        self.saved_config.show_console = self.config.show_console;
                        if let Err(e) = self.saved_config.save(&self.config_path) {
                            self.set_toast(format!("保存控制台设置失败: {}", e));
                        }
                    }

                    if ui.button("📖 VM 启动指引").clicked() {
                        self.show_guest_help = !self.show_guest_help;
                    }

                    if self.hv_registered {
                        ui.colored_label(
                            egui::Color32::from_rgb(34, 197, 94),
                            "✓ Hyper-V Socket 已注册",
                        );
                    } else if ui
                        .button("🔑 一键注册 Hyper-V Socket")
                        .on_hover_text("首次使用需写入 1 条 HKLM 注册表，之后免 IP/防火墙高速直连")
                        .clicked()
                    {
                        match elevate_register_hv(&self.config.transport.hyperv_service_guid) {
                            Ok(()) => self.set_toast("已弹出 UAC 提权确认，确认后数秒自动生效"),
                            Err(e) => self.set_toast(format!("提权失败: {}", e)),
                        }
                    }
                });
            });
            ui.add_space(4.0);
        });

        // Bottom Status + Toast Bar
        egui::TopBottomPanel::bottom("status_bar").show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.label(format!(
                    "累计发送: {} | 配置文件: {}",
                    format_bytes(snap.tx_bytes_total),
                    self.config_path.display()
                ));
                if let Some((msg, at)) = &self.toast {
                    if at.elapsed() < Duration::from_secs(5) {
                        ui.separator();
                        ui.colored_label(egui::Color32::from_rgb(56, 189, 248), msg);
                    }
                }
            });
        });

        // Left Sidebar: Project Mapping List
        egui::SidePanel::left("profile_list")
            .default_width(250.0)
            .min_width(210.0)
            .show(ctx, |ui| {
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.strong(format!("工程目录映射 ({})", self.config.profiles.len()));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("+ 新增").clicked() {
                            self.flush_custom_ignore_to_selected();
                            let n = self.config.profiles.len() + 1;
                            self.config.profiles.push(ProfileConfig::new(
                                format!("工程 {}", n),
                                "",
                                "",
                            ));
                            let idx = self.config.profiles.len() - 1;
                            self.select_profile(idx);
                            self.dirty = true;
                        }
                    });
                });
                ui.separator();

                egui::ScrollArea::vertical().show(ui, |ui| {
                    let mut clicked_idx = None;
                    for (idx, p) in self.config.profiles.iter().enumerate() {
                        let rt = snap.profiles.iter().find(|r| r.id == p.id);
                        let is_selected = self.selected_idx == Some(idx);

                        let (status_color, status_text, synced_cnt, conflicts) = match rt {
                            Some(r) => {
                                let col = if !r.enabled || r.paused {
                                    egui::Color32::GRAY
                                } else if r.conflicts > 0 {
                                    egui::Color32::from_rgb(239, 68, 68)
                                } else if snap.connected {
                                    egui::Color32::from_rgb(34, 197, 94)
                                } else {
                                    egui::Color32::from_rgb(245, 158, 11)
                                };
                                (col, r.state.clone(), r.files_synced, r.conflicts)
                            }
                            None => (egui::Color32::GRAY, "未保存".into(), 0, 0),
                        };

                        let resp = egui::Frame::group(ui.style())
                            .fill(if is_selected {
                                ui.visuals().selection.bg_fill.gamma_multiply(0.35)
                            } else {
                                ui.visuals().faint_bg_color
                            })
                            .show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                ui.horizontal(|ui| {
                                    ui.colored_label(status_color, "●");
                                    ui.strong(&p.name);
                                    if conflicts > 0 {
                                        ui.colored_label(
                                            egui::Color32::from_rgb(239, 68, 68),
                                            format!("⚠{}", conflicts),
                                        );
                                    }
                                });
                                ui.label(
                                    egui::RichText::new(format!(
                                        "{} · 已同步 {} 次",
                                        status_text, synced_cnt
                                    ))
                                    .small()
                                    .weak(),
                                );
                            })
                            .response
                            .interact(egui::Sense::click());

                        if resp.clicked() {
                            clicked_idx = Some(idx);
                        }
                        ui.add_space(4.0);
                    }
                    if let Some(i) = clicked_idx {
                        self.select_profile(i);
                    }
                });
            });

        // Main Central Panel: Profile Details + Live Activity/Logs
        egui::CentralPanel::default().show(ctx, |ui| {
            // Top half: Selected profile editor
            if let Some(idx) = self.selected_idx {
                if idx < self.config.profiles.len() {
                    let mut remove_this = false;
                    let mut trigger_save = false;
                    let profile_id = self.config.profiles[idx].id.clone();
                    let rt_paused = snap
                        .profiles
                        .iter()
                        .find(|r| r.id == profile_id)
                        .map(|r| r.paused)
                        .unwrap_or(false);

                    egui::ScrollArea::vertical()
                        .id_salt("profile_editor_scroll")
                        .max_height(ui.available_height() * 0.58)
                        .show(ui, |ui| {
                            let prof = &mut self.config.profiles[idx];

                            ui.horizontal(|ui| {
                                ui.label("工程名称:");
                                if ui.text_edit_singleline(&mut prof.name).changed() {
                                    self.dirty = true;
                                }
                                if ui.checkbox(&mut prof.enabled, "启用").changed() {
                                    self.dirty = true;
                                }
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if ui.button("🗑 删除").clicked() {
                                            remove_this = true;
                                        }
                                        if ui
                                            .button(if rt_paused { "▶ 恢复" } else { "⏸ 暂停" })
                                            .clicked()
                                        {
                                            self.handle
                                                .set_profile_paused(profile_id.clone(), !rt_paused);
                                        }
                                        if ui.button("🔄 立即全量对账").clicked() {
                                            self.handle.trigger_reconcile(profile_id.clone());
                                        }
                                        let save_btn = if self.dirty {
                                            egui::Button::new("💾 保存并热生效 *")
                                                .fill(egui::Color32::from_rgb(14, 116, 144))
                                        } else {
                                            egui::Button::new("💾 保存并热生效")
                                        };
                                        if ui.add(save_btn).clicked() {
                                            trigger_save = true;
                                        }
                                    },
                                );
                            });

                            ui.add_space(6.0);
                            let label_w = 82.0;
                            let btn_area_w = 136.0;
                            let spacing = ui.spacing().item_spacing.x;
                            let input_w = (ui.available_width() - label_w - btn_area_w - spacing * 2.0).max(260.0);

                            ui.horizontal(|ui| {
                                ui.add_sized([label_w, 24.0], egui::Label::new("宿主机目录:"));
                                let mut resp = ui.add(
                                    egui::TextEdit::singleline(&mut prof.host_path)
                                        .desired_width(input_w)
                                        .margin(egui::Margin::symmetric(8, 5))
                                        .hint_text(r"例如 E:\projects\my-rust-app"),
                                );
                                if !prof.host_path.is_empty() {
                                    resp = resp.on_hover_text(&prof.host_path);
                                }
                                if resp.changed() {
                                    self.dirty = true;
                                }
                                if ui.button("浏览...").clicked() {
                                    if let Some(dir) = rfd::FileDialog::new().pick_folder() {
                                        let s = dir.to_string_lossy().into_owned();
                                        if prof.guest_path.trim().is_empty() {
                                            prof.guest_path = s.clone();
                                        }
                                        prof.host_path = s;
                                        self.dirty = true;
                                    }
                                }
                                if ui.button("打开").clicked() {
                                    open_in_explorer(&prof.host_path);
                                }
                            });

                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                ui.add_sized([label_w, 24.0], egui::Label::new("虚拟机目录:"));
                                let mut resp = ui.add(
                                    egui::TextEdit::singleline(&mut prof.guest_path)
                                        .desired_width(input_w)
                                        .margin(egui::Margin::symmetric(8, 5))
                                        .hint_text(r"VM 内目录（不存在时会自动创建）"),
                                );
                                if !prof.guest_path.is_empty() {
                                    resp = resp.on_hover_text(&prof.guest_path);
                                }
                                if resp.changed() {
                                    self.dirty = true;
                                }
                                if ui
                                    .button("同宿主机路径")
                                    .on_hover_text("保持双端绝对路径一致，完美兼容 git worktree")
                                    .clicked()
                                {
                                    prof.guest_path = prof.host_path.clone();
                                    self.dirty = true;
                                }
                            });

                            if prof.has_path_mismatch() {
                                ui.colored_label(
                                    egui::Color32::from_rgb(245, 158, 11),
                                    "💡 提示：双端路径不同。若使用 git worktree，建议开启 `git config worktree.useRelativePaths true` 或双端统一盘符路径。",
                                );
                            }

                            ui.add_space(6.0);
                            ui.strong("语言构建产物过滤预设（事件最前端 O(1) 过滤，绝不拖慢 Rust/Node 编译）：");
                            ui.horizontal_wrapped(|ui| {
                                for preset in IgnorePreset::all() {
                                    let mut checked = prof.presets.contains(preset);
                                    if ui.checkbox(&mut checked, preset.display_name()).changed() {
                                        if checked {
                                            if !prof.presets.contains(preset) {
                                                prof.presets.push(*preset);
                                            }
                                        } else {
                                            prof.presets.retain(|x| x != preset);
                                        }
                                        self.dirty = true;
                                    }
                                }
                            });

                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                ui.label("防抖合并窗口 (ms):");
                                if ui
                                    .add(egui::DragValue::new(&mut prof.debounce_ms).range(20..=500))
                                    .changed()
                                {
                                    self.dirty = true;
                                }
                                ui.label(
                                    egui::RichText::new(
                                        "（.git/**/*.lock 已强制屏蔽，永不同步）",
                                    )
                                    .small()
                                    .weak(),
                                );
                            });

                            ui.add_space(4.0);
                            ui.label("自定义忽略 / 白名单规则（每行一条，支持 .gitignore 与 ! 反向放行）：");
                            if ui
                                .add(
                                    egui::TextEdit::multiline(&mut self.custom_ignore_buf)
                                        .desired_rows(3)
                                        .desired_width(f32::INFINITY)
                                        .code_editor()
                                        .hint_text("例如:\n*.log\n!build/output/*.bin"),
                                )
                                .changed()
                            {
                                self.dirty = true;
                            }
                        });

                    if trigger_save {
                        self.save_and_apply();
                    }
                    if remove_this {
                        self.pending_delete = Some(profile_id.clone());
                    }
                }
            } else {
                ui.vertical_centered(|ui| {
                    ui.add_space(36.0);
                    ui.heading("欢迎使用 hvsync");
                    ui.add_space(8.0);
                    ui.label("点击左侧「+ 新增」添加一个工程目录映射，即可开始宿主机 ↔ Hyper-V 虚拟机毫秒级同步。");
                    ui.add_space(20.0);
                });
            }

            ui.separator();

            // Bottom Tabs: Activity / Logs / Conflicts
            ui.horizontal(|ui| {
                ui.selectable_value(&mut self.bottom_tab, BottomTab::Activity, "📡 实时同步动态");
                ui.selectable_value(&mut self.bottom_tab, BottomTab::Logs, "📋 系统日志");
                let conflict_label = if snap.conflicts.is_empty() {
                    "⚠ 冲突备份 (0)".to_string()
                } else {
                    format!("⚠ 冲突备份 ({})", snap.conflicts.len())
                };
                ui.selectable_value(&mut self.bottom_tab, BottomTab::Conflicts, conflict_label);

                if self.bottom_tab == BottomTab::Conflicts && !snap.conflicts.is_empty() {
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("清空冲突列表").clicked() {
                            self.handle.clear_conflicts(None);
                        }
                    });
                }
            });
            ui.add_space(4.0);

            // Newest entries first, so the list starts at the top instead of sticking to the bottom.
            egui::ScrollArea::vertical()
                .id_salt("bottom_panel_scroll")
                .show(ui, |ui| match self.bottom_tab {
                    BottomTab::Activity => draw_activity_list(ui, &snap),
                    BottomTab::Logs => draw_log_list(ui, &snap),
                    BottomTab::Conflicts => draw_conflict_list(ui, &snap),
                });
        });

        // Transport Settings Window
        if self.show_transport_modal {
            let mut open = self.show_transport_modal;
            egui::Window::new("⚙ 传输通道设置")
                .open(&mut open)
                .resizable(false)
                .show(ctx, |ui| {
                    ui.checkbox(
                        &mut self.config.transport.enable_hyperv,
                        "启用 Hyper-V Socket (AF_HYPERV 零配置高速通道)",
                    );
                    ui.horizontal(|ui| {
                        ui.label("Service GUID:");
                        ui.text_edit_singleline(&mut self.config.transport.hyperv_service_guid);
                    });
                    ui.separator();
                    ui.checkbox(
                        &mut self.config.transport.enable_tcp,
                        "启用 TCP 备选监听通道",
                    );
                    ui.horizontal(|ui| {
                        ui.label("宿主机监听地址:");
                        ui.text_edit_singleline(&mut self.config.transport.tcp_listen_addr);
                    });
                    ui.horizontal(|ui| {
                        ui.label("认证令牌 (auth_token):");
                        ui.text_edit_singleline(&mut self.config.transport.auth_token);
                    });
                    ui.add_space(6.0);
                    ui.label(
                        egui::RichText::new(
                            "注意：修改监听端口或 GUID 后请保存并重启 hvsync 生效；auth_token 保存后可立即用于后续握手。",
                        )
                            .small()
                            .weak(),
                    );
                    ui.label(
                        egui::RichText::new(
                            "非本机 TCP 连接必须两端配置相同的 auth_token；留空时仅接受 Hyper-V Socket 与本机回环连接。",
                        )
                        .small()
                        .weak(),
                    );
                    if ui.button("💾 保存传输配置").clicked() {
                        self.save_and_apply();
                    }
                });
            self.show_transport_modal = open;
        }

        // VM Guest Quick-Start Guide Window
        if self.show_guest_help {
            let mut open = self.show_guest_help;
            egui::Window::new("📖 Hyper-V 虚拟机端启动指引")
                .open(&mut open)
                .resizable(false)
                .show(ctx, |ui| {
                    ui.strong("只需把同一个 hvsync.exe 拷贝进 Hyper-V Windows 虚拟机即可：");
                    ui.add_space(6.0);
                    ui.label("1. 首次在宿主机点右上角「一键注册 Hyper-V Socket」（仅需一次）。");
                    ui.label("2. 在虚拟机内运行（免配 IP，自动连宿主机并同步所有工程）：");
                    ui.monospace("   hvsync.exe guest");
                    ui.add_space(4.0);
                    ui.label("   若暂未注册 Hyper-V Socket，也可用 TCP 直连宿主机：");
                    ui.monospace("   hvsync.exe guest --no-hv --tcp <宿主机IP>:24719");
                    ui.add_space(6.0);
                    ui.label("3. 双 Agent 交接确认命令（确认两边已 100% 落盘收敛）：");
                    ui.monospace("   hvsync.exe wait              # 宿主机侧");
                    ui.monospace("   hvsync.exe wait --role guest # 虚拟机侧");
                });
            self.show_guest_help = open;
        }

        // Deleting a mapping is destructive to configuration only, but still deserves an
        // explicit confirmation instead of a single stray click.
        if let Some(pid) = self.pending_delete.clone() {
            let mut open = true;
            let mut confirm = false;
            let mut cancel = false;
            let profile_name = self
                .config
                .profiles
                .iter()
                .find(|p| p.id == pid)
                .map(|p| p.name.clone());
            egui::Window::new("确认删除工程映射")
                .collapsible(false)
                .resizable(false)
                .open(&mut open)
                .show(ctx, |ui| {
                    if let Some(name) = &profile_name {
                        ui.label(format!("确定删除工程映射「{}」吗？", name));
                    } else {
                        ui.label("该工程映射已不存在。");
                    }
                    ui.label("只删除配置映射，不会删除磁盘上的文件。");
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        if ui.button("取消").clicked() {
                            cancel = true;
                        }
                        if ui.button("确认删除").clicked() {
                            confirm = true;
                        }
                    });
                });
            if confirm {
                if let Some(idx) = self.config.profiles.iter().position(|p| p.id == pid) {
                    self.config.profiles.remove(idx);
                    self.selected_idx = if self.config.profiles.is_empty() {
                        None
                    } else {
                        Some(idx.min(self.config.profiles.len() - 1))
                    };
                    if let Some(new_i) = self.selected_idx {
                        self.custom_ignore_buf =
                            self.config.profiles[new_i].custom_ignores.join("\n");
                    } else {
                        self.custom_ignore_buf.clear();
                    }
                    self.save_and_apply();
                }
                self.pending_delete = None;
            } else if cancel || !open {
                self.pending_delete = None;
            }
        }
    }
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
