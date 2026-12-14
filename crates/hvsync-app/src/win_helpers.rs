#[cfg(windows)]
mod win {
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use std::sync::atomic::{AtomicBool, Ordering};
    use windows_sys::Win32::Foundation::{HWND, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{GetFileType, FILE_TYPE_UNKNOWN};
    use windows_sys::Win32::System::Console::{
        AllocConsole, AttachConsole, GetConsoleWindow, GetStdHandle, SetConsoleCP,
        SetConsoleOutputCP, SetConsoleTitleW, ATTACH_PARENT_PROCESS, STD_OUTPUT_HANDLE,
    };
    use windows_sys::Win32::UI::Shell::ShellExecuteW;
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        DeleteMenu, GetSystemMenu, IsIconic, IsWindowVisible, MessageBoxW, PostMessageW,
        SetForegroundWindow, ShowWindow, MB_ICONERROR, MB_SETFOREGROUND, MF_BYCOMMAND, SC_CLOSE,
        SW_HIDE, SW_RESTORE, SW_SHOW, SW_SHOWNORMAL, SW_SHOWNOACTIVATE, WM_CLOSE,
    };

    static CONSOLE_ALLOCATED: AtomicBool = AtomicBool::new(false);

    /// Attach to parent console for CLI subcommands when stdout isn't already redirected to a pipe/file.
    pub fn attach_parent_console_if_needed() {
        unsafe {
            let h = GetStdHandle(STD_OUTPUT_HANDLE);
            let redirected =
                !h.is_null() && h != INVALID_HANDLE_VALUE && GetFileType(h) != FILE_TYPE_UNKNOWN;
            if !redirected {
                let _ = AttachConsole(ATTACH_PARENT_PROCESS);
            }
        }
    }

    /// Show or hide a dedicated debug console window for GUI mode.
    /// Returns `true` if a brand-new console was just allocated.
    pub fn set_console_visible(visible: bool) -> bool {
        unsafe {
            if visible {
                let mut hwnd = GetConsoleWindow();
                let mut newly_allocated = false;
                if hwnd.is_null() {
                    if AllocConsole() != 0 {
                        newly_allocated = true;
                        CONSOLE_ALLOCATED.store(true, Ordering::SeqCst);
                        let _ = SetConsoleOutputCP(65001);
                        let _ = SetConsoleCP(65001);
                        let title: Vec<u16> = OsStr::new("hvsync 控制台日志（取消勾选「显示控制台」可隐藏）")
                            .encode_wide()
                            .chain(Some(0))
                            .collect();
                        let _ = SetConsoleTitleW(title.as_ptr());
                        hwnd = GetConsoleWindow();
                        if !hwnd.is_null() {
                            // Disable the console's X button so closing it won't kill the whole app.
                            let menu = GetSystemMenu(hwnd, 0);
                            if !menu.is_null() {
                                DeleteMenu(menu, SC_CLOSE, MF_BYCOMMAND);
                            }
                        }
                    }
                }
                if !hwnd.is_null() {
                    ShowWindow(hwnd, SW_SHOW);
                }
                newly_allocated
            } else {
                let hwnd = GetConsoleWindow();
                if !hwnd.is_null() {
                    ShowWindow(hwnd, SW_HIDE);
                }
                false
            }
        }
    }

    pub fn elevate_register_hv(guid: &str) -> anyhow::Result<()> {
        let exe = std::env::current_exe()?;
        let verb: Vec<u16> = OsStr::new("runas").encode_wide().chain(Some(0)).collect();
        let file: Vec<u16> = exe.as_os_str().encode_wide().chain(Some(0)).collect();
        let params_str = format!("register-hv --guid {} --direct", guid);
        let params: Vec<u16> = OsStr::new(&params_str)
            .encode_wide()
            .chain(Some(0))
            .collect();

        let rc = unsafe {
            ShellExecuteW(
                std::ptr::null_mut(),
                verb.as_ptr(),
                file.as_ptr(),
                params.as_ptr(),
                std::ptr::null(),
                SW_SHOWNORMAL,
            )
        };
        if (rc as isize) <= 32 {
            anyhow::bail!("拉起管理员 UAC 提权窗口失败 (代码 {})", rc as isize);
        }
        Ok(())
    }

    /// Modal error box for GUI-subsystem launches, which have no console to print the error to.
    pub fn show_error_dialog(title: &str, message: &str) {
        let title: Vec<u16> = OsStr::new(title).encode_wide().chain(Some(0)).collect();
        let message: Vec<u16> = OsStr::new(message).encode_wide().chain(Some(0)).collect();
        unsafe {
            MessageBoxW(
                std::ptr::null_mut(),
                message.as_ptr(),
                title.as_ptr(),
                MB_ICONERROR | MB_SETFOREGROUND,
            );
        }
    }

    /// Show and bring the main Win32 window to the foreground even when hidden (`SW_HIDE`) or minimized.
    pub fn show_and_focus_window(hwnd: isize) {
        if hwnd == 0 {
            return;
        }
        unsafe {
            let h = hwnd as HWND;
            if IsIconic(h) != 0 {
                ShowWindow(h, SW_RESTORE);
            } else {
                ShowWindow(h, SW_SHOW);
            }
            SetForegroundWindow(h);
        }
    }

    /// Wake a potentially hidden Win32 window and post `WM_CLOSE` so eframe exits cleanly and drops the tray icon.
    pub fn request_window_close(hwnd: isize) {
        if hwnd == 0 {
            return;
        }
        unsafe {
            let h = hwnd as HWND;
            if IsWindowVisible(h) == 0 {
                ShowWindow(h, SW_SHOWNOACTIVATE);
            }
            PostMessageW(h, WM_CLOSE, 0, 0);
        }
    }
}

#[cfg(not(windows))]
mod win {
    pub fn attach_parent_console_if_needed() {}
    pub fn set_console_visible(_visible: bool) -> bool {
        false
    }
    pub fn show_error_dialog(_title: &str, _message: &str) {}
    pub fn elevate_register_hv(_guid: &str) -> anyhow::Result<()> {
        anyhow::bail!("仅支持 Windows")
    }
    pub fn show_and_focus_window(_hwnd: isize) {}
    pub fn request_window_close(_hwnd: isize) {}
}

pub use win::{
    attach_parent_console_if_needed, elevate_register_hv, request_window_close,
    set_console_visible, show_and_focus_window, show_error_dialog,
};

pub fn open_in_explorer(path: &str) {
    if path.trim().is_empty() {
        return;
    }
    #[cfg(windows)]
    {
        let _ = std::process::Command::new("explorer.exe").arg(path).spawn();
    }
}
