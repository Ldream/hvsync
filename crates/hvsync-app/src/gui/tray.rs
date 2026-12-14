use crate::win_helpers::{request_window_close, set_console_visible, show_and_focus_window};
use eframe::egui;
use hvsync_core::SyncHandle;
use raw_window_handle::{HasWindowHandle, RawWindowHandle};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tray_icon::menu::{Menu, MenuEvent, MenuItem, PredefinedMenuItem};
use tray_icon::{Icon, MouseButton, MouseButtonState, TrayIcon, TrayIconBuilder, TrayIconEvent};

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
