use super::HvSyncApp;
use eframe::egui;

impl HvSyncApp {
    pub(super) fn draw_modals(&mut self, ctx: &egui::Context) {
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
