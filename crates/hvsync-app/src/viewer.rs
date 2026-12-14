//! Read-only monitor window for the Guest side (`hvsync-slave`).
//!
//! One view, two sources: the engine running in this process (live, with tray), or an already
//! running headless daemon (`hvsync-slave-view-less`) polled over the local IPC pipe.

use crate::gui::{
    configure_fonts, configure_style, create_tray, draw_activity_list, draw_conflict_list,
    draw_log_list, extract_win32_hwnd, format_bytes, BottomTab, TrayHolder, TrayLabels,
};
use anyhow::Result;
use eframe::egui;
use hvsync_core::{ipc_request, EngineSnapshot, SyncHandle};
use hvsync_protocol::{IpcRequest, IpcResponse, PeerRole, ProfileRuntimeStatus};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::Notify;

/// Matches the GUI's own repaint cadence, so the attached view is as live as the in-process one.
const POLL_INTERVAL: Duration = Duration::from_millis(250);
/// A snapshot is a pure read; a daemon that cannot answer in time is treated as gone. The start-up
/// probe in `app` bounds itself with the same value.
pub(crate) const POLL_TIMEOUT: Duration = Duration::from_secs(2);

enum ViewSource {
    /// Engine runs in this process.
    Local(SyncHandle),
    /// Engine runs in another process; the poller keeps `latest` fresh.
    Attached {
        latest: Arc<RwLock<Option<EngineSnapshot>>>,
        /// Set once the daemon stops answering; the last snapshot stays on screen.
        lost: Arc<AtomicBool>,
    },
}

impl ViewSource {
    fn snapshot(&self) -> EngineSnapshot {
        match self {
            ViewSource::Local(handle) => handle.snapshot(),
            ViewSource::Attached { latest, .. } => latest
                .read()
                .unwrap()
                .clone()
                .unwrap_or_else(|| EngineSnapshot::new(PeerRole::Guest)),
        }
    }

    fn is_lost(&self) -> bool {
        match self {
            ViewSource::Local(_) => false,
            ViewSource::Attached { lost, .. } => lost.load(Ordering::SeqCst),
        }
    }
}

/// Keep fetching full snapshots from the running Guest daemon in the background until `stop`.
fn spawn_snapshot_poller(
    latest: Arc<RwLock<Option<EngineSnapshot>>>,
    lost: Arc<AtomicBool>,
    stop: Arc<Notify>,
) {
    std::thread::spawn(move || {
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(_) => {
                lost.store(true, Ordering::SeqCst);
                return;
            }
        };
        rt.block_on(async {
            loop {
                let alive = match tokio::time::timeout(
                    POLL_TIMEOUT,
                    ipc_request(PeerRole::Guest, IpcRequest::Snapshot),
                )
                .await
                {
                    Ok(Ok(IpcResponse::Snapshot(snap))) => {
                        *latest.write().unwrap() = Some(*snap);
                        true
                    }
                    _ => false,
                };
                lost.store(!alive, Ordering::SeqCst);

                // Pace the polling, but wake up immediately when the window closes.
                if tokio::time::timeout(POLL_INTERVAL, stop.notified())
                    .await
                    .is_ok()
                {
                    break;
                }
            }
        });
    });
}

fn status_color(p: &ProfileRuntimeStatus, connected: bool) -> egui::Color32 {
    if !p.enabled || p.paused {
        egui::Color32::GRAY
    } else if p.conflicts > 0 {
        egui::Color32::from_rgb(239, 68, 68)
    } else if connected {
        egui::Color32::from_rgb(34, 197, 94)
    } else {
        egui::Color32::from_rgb(245, 158, 11)
    }
}

struct ViewerApp {
    source: ViewSource,
    tray: Option<TrayHolder>,
    allow_exit: Arc<AtomicBool>,
    /// Profile shown in the detail header, kept by id so it survives snapshot refreshes.
    selected: Option<String>,
    bottom_tab: BottomTab,
}

impl eframe::App for ViewerApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if self.allow_exit.load(Ordering::SeqCst) {
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            return;
        }

        // Same as the Host GUI: with a tray, the X button hides the window and sync keeps running.
        if ctx.input(|i| i.viewport().close_requested())
            && !self.allow_exit.load(Ordering::SeqCst)
            && self.tray.is_some()
        {
            ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
        }

        ctx.request_repaint_after(Duration::from_millis(250));
        let snap = self.source.snapshot();

        egui::TopBottomPanel::top("viewer_top_bar").show(ctx, |ui| {
            ui.add_space(4.0);
            ui.horizontal(|ui| {
                ui.heading("⚡ hvsync");
                ui.label("虚拟机端 · 只读监视");
                ui.separator();

                let (dot_color, conn_text) = if self.source.is_lost() {
                    (
                        egui::Color32::from_rgb(239, 68, 68),
                        "后台同步进程已停止".to_string(),
                    )
                } else if snap.connected {
                    (
                        egui::Color32::from_rgb(34, 197, 94),
                        format!(
                            "已连接宿主机 ({}) · {}",
                            snap.transport_label,
                            snap.peer_name.as_deref().unwrap_or("-")
                        ),
                    )
                } else {
                    (
                        egui::Color32::from_rgb(245, 158, 11),
                        "正在连接宿主机...".to_string(),
                    )
                };
                ui.colored_label(dot_color, "●");
                ui.label(conn_text);
            });
            ui.add_space(4.0);
        });

        egui::TopBottomPanel::bottom("viewer_status_bar").show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.label(format!("累计发送: {}", format_bytes(snap.tx_bytes_total)));
                ui.separator();
                let mode = match &self.source {
                    ViewSource::Local(_) => "同步引擎运行在本程序内（关闭窗口最小化到托盘）",
                    ViewSource::Attached { .. } => {
                        "已挂接到正在运行的后台同步（关闭窗口不影响同步）"
                    }
                };
                ui.label(egui::RichText::new(mode).weak());
            });
        });

        if !snap
            .profiles
            .iter()
            .any(|p| Some(&p.id) == self.selected.as_ref())
        {
            self.selected = snap.profiles.first().map(|p| p.id.clone());
        }

        egui::SidePanel::left("viewer_profile_list")
            .default_width(250.0)
            .min_width(200.0)
            .show(ctx, |ui| {
                ui.add_space(6.0);
                ui.strong(format!("工程 ({})", snap.profiles.len()));
                ui.separator();

                egui::ScrollArea::vertical().show(ui, |ui| {
                    let mut clicked_id: Option<String> = None;
                    for p in &snap.profiles {
                        let is_selected = self.selected.as_deref() == Some(p.id.as_str());
                        let resp = egui::Frame::group(ui.style())
                            .fill(if is_selected {
                                ui.visuals().selection.bg_fill.gamma_multiply(0.35)
                            } else {
                                ui.visuals().faint_bg_color
                            })
                            .show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                ui.horizontal(|ui| {
                                    ui.colored_label(status_color(p, snap.connected), "●");
                                    ui.strong(&p.name);
                                    if p.conflicts > 0 {
                                        ui.colored_label(
                                            egui::Color32::from_rgb(239, 68, 68),
                                            format!("⚠{}", p.conflicts),
                                        );
                                    }
                                });
                                ui.label(
                                    egui::RichText::new(format!(
                                        "{} · 已同步 {} 次",
                                        p.state, p.files_synced
                                    ))
                                    .small()
                                    .weak(),
                                );
                            })
                            .response
                            .interact(egui::Sense::click());
                        if resp.clicked() {
                            clicked_id = Some(p.id.clone());
                        }
                        ui.add_space(4.0);
                    }
                    if let Some(id) = clicked_id {
                        self.selected = Some(id);
                    }
                });
            });

        egui::CentralPanel::default().show(ctx, |ui| {
            match snap
                .profiles
                .iter()
                .find(|p| Some(&p.id) == self.selected.as_ref())
            {
                Some(p) => {
                    ui.horizontal(|ui| {
                        ui.strong(&p.name);
                        ui.colored_label(status_color(p, snap.connected), format!("● {}", p.state));
                        ui.separator();
                        ui.label(format!(
                            "已同步 {} 次 ({})",
                            p.files_synced,
                            format_bytes(p.bytes_synced)
                        ));
                        ui.label(format!("待同步 {}", p.pending_events));
                        if p.conflicts > 0 {
                            ui.colored_label(
                                egui::Color32::from_rgb(239, 68, 68),
                                format!("⚠ 冲突 {}", p.conflicts),
                            );
                        }
                    });
                    ui.horizontal(|ui| {
                        ui.label("本机目录:");
                        ui.monospace(&p.local_path);
                    });
                }
                None => {
                    ui.vertical_centered(|ui| {
                        ui.add_space(24.0);
                        ui.label(if snap.connected {
                            "已连接宿主机，但尚未收到工程映射"
                        } else {
                            "连接宿主机后，将自动获取宿主机下发的工程映射"
                        });
                    });
                }
            }

            ui.separator();
            ui.horizontal(|ui| {
                ui.selectable_value(&mut self.bottom_tab, BottomTab::Activity, "📡 实时同步动态");
                ui.selectable_value(&mut self.bottom_tab, BottomTab::Logs, "📋 系统日志");
                let conflict_label = if snap.conflicts.is_empty() {
                    "⚠ 冲突备份 (0)".to_string()
                } else {
                    format!("⚠ 冲突备份 ({})", snap.conflicts.len())
                };
                ui.selectable_value(&mut self.bottom_tab, BottomTab::Conflicts, conflict_label);
            });
            ui.add_space(4.0);

            // Newest entries first, so the list starts at the top instead of sticking to the bottom.
            egui::ScrollArea::vertical()
                .id_salt("viewer_bottom_scroll")
                .show(ui, |ui| match self.bottom_tab {
                    BottomTab::Activity => draw_activity_list(ui, &snap),
                    BottomTab::Logs => draw_log_list(ui, &snap),
                    BottomTab::Conflicts => draw_conflict_list(ui, &snap),
                });
        });
    }
}

/// Monitor the engine owned by this process: live updates, tray icon, close-to-tray.
pub fn run_local_viewer(handle: SyncHandle) -> Result<()> {
    run_viewer(ViewSource::Local(handle))
}

/// Monitor an already running Guest daemon: plain window, closing it leaves the daemon alone.
/// `initial` is the snapshot fetched by the attach probe, so the first frame is already real.
pub fn run_attached_viewer(initial: EngineSnapshot) -> Result<()> {
    let latest: Arc<RwLock<Option<EngineSnapshot>>> = Arc::new(RwLock::new(Some(initial)));
    let lost = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(Notify::new());
    spawn_snapshot_poller(Arc::clone(&latest), Arc::clone(&lost), Arc::clone(&stop));
    let res = run_viewer(ViewSource::Attached { latest, lost });
    stop.notify_one();
    res
}

fn run_viewer(source: ViewSource) -> Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("hvsync — 虚拟机端监视窗（只读）")
            .with_inner_size([960.0, 620.0])
            .with_min_inner_size([720.0, 460.0]),
        ..Default::default()
    };

    let allow_exit = Arc::new(AtomicBool::new(false));

    eframe::run_native(
        "hvsync-slave",
        options,
        Box::new(move |cc| {
            configure_fonts(&cc.egui_ctx);
            configure_style(&cc.egui_ctx);

            let tray = match &source {
                ViewSource::Local(handle) => {
                    let repaint_ctx = cc.egui_ctx.clone();
                    handle.set_repaint_callback(move || repaint_ctx.request_repaint());
                    create_tray(
                        extract_win32_hwnd(cc),
                        cc.egui_ctx.clone(),
                        handle.clone(),
                        Arc::clone(&allow_exit),
                        Arc::new(AtomicBool::new(false)),
                        TrayLabels {
                            tooltip: "hvsync — 虚拟机端同步（点击打开监视窗）",
                            open: "打开 hvsync 监视窗",
                        },
                        false,
                    )
                }
                ViewSource::Attached { .. } => None,
            };

            Ok(Box::new(ViewerApp {
                source,
                tray,
                allow_exit: Arc::clone(&allow_exit),
                selected: None,
                bottom_tab: BottomTab::Activity,
            }))
        }),
    )
    .map_err(|e| anyhow::anyhow!("启动 egui 窗口失败: {}", e))
}
