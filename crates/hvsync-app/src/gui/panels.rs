use super::widgets::{
    draw_activity_list, draw_conflict_list, draw_log_list, format_bytes, BottomTab,
};
use super::HvSyncApp;
use crate::win_helpers::{elevate_register_hv, open_in_explorer, set_console_visible};
use eframe::egui;
use hvsync_core::EngineSnapshot;
use hvsync_protocol::{IgnorePreset, ProfileConfig};
use std::sync::atomic::Ordering;
use std::time::Duration;

impl HvSyncApp {
    pub(super) fn draw_top_bar(&mut self, ctx: &egui::Context, snap: &EngineSnapshot) {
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
    }

    pub(super) fn draw_status_bar(&mut self, ctx: &egui::Context, snap: &EngineSnapshot) {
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
    }

    pub(super) fn draw_profile_list(&mut self, ctx: &egui::Context, snap: &EngineSnapshot) {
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
    }

    pub(super) fn draw_central_panel(&mut self, ctx: &egui::Context, snap: &EngineSnapshot) {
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
                    BottomTab::Activity => draw_activity_list(ui, snap),
                    BottomTab::Logs => draw_log_list(ui, snap),
                    BottomTab::Conflicts => draw_conflict_list(ui, snap),
                });
        });
    }
}
