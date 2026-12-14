//! One sync engine per role per logon session.
//!
//! The engine entry points in `engine` are plain functions so tests can run several in one
//! process; the executables call `acquire_single_instance` before starting an engine, which
//! refuses a second process instead of letting two engines fight over the same directories,
//! state files and Host connection.

use hvsync_protocol::PeerRole;

#[cfg(windows)]
fn mutex_name(role: PeerRole) -> String {
    let role = match role {
        PeerRole::Host => "host",
        PeerRole::Guest => "guest",
    };
    format!("Local\\hvsync-{role}-engine-v1")
}

/// Holds the named mutex for as long as the engine runs; dropping it releases the lock.
#[cfg(windows)]
pub struct SingleInstanceGuard {
    handle: windows_sys::Win32::Foundation::HANDLE,
}

#[cfg(windows)]
impl Drop for SingleInstanceGuard {
    fn drop(&mut self) {
        // SAFETY: the handle was returned by `CreateMutexW` and is closed exactly once.
        unsafe {
            windows_sys::Win32::Foundation::CloseHandle(self.handle);
        }
    }
}

/// Claim the single-instance slot for `role`. Fails when another process of this session already
/// holds it (the kernel closes the handle when that process exits, so crashes release the slot).
#[cfg(windows)]
pub fn acquire_single_instance(role: PeerRole) -> anyhow::Result<SingleInstanceGuard> {
    acquire_named_mutex(&mutex_name(role), role)
}

/// Claim the mutex called `name`; `role` only picks the wording of the refusal.
#[cfg(windows)]
fn acquire_named_mutex(name: &str, role: PeerRole) -> anyhow::Result<SingleInstanceGuard> {
    use anyhow::anyhow;
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::{GetLastError, ERROR_ALREADY_EXISTS};
    use windows_sys::Win32::System::Threading::CreateMutexW;

    let name: Vec<u16> = OsStr::new(name).encode_wide().chain(Some(0)).collect();
    // SAFETY: `name` is a valid NUL-terminated wide string; the other arguments are null.
    let handle = unsafe { CreateMutexW(std::ptr::null(), 0, name.as_ptr()) };
    if handle.is_null() {
        return Err(anyhow!(
            "创建单实例互斥体失败: {}",
            std::io::Error::last_os_error()
        ));
    }
    // Must be read before any other Win32 call.
    let already_exists = unsafe { GetLastError() } == ERROR_ALREADY_EXISTS;
    if already_exists {
        // SAFETY: see above.
        unsafe {
            windows_sys::Win32::Foundation::CloseHandle(handle);
        }
        let side = match role {
            PeerRole::Host => "宿主机端",
            PeerRole::Guest => "虚拟机端",
        };
        return Err(anyhow!(
            "已有一个 hvsync {side}引擎在运行，本进程不再重复启动"
        ));
    }
    Ok(SingleInstanceGuard { handle })
}

#[cfg(not(windows))]
pub struct SingleInstanceGuard;

#[cfg(not(windows))]
pub fn acquire_single_instance(_role: PeerRole) -> anyhow::Result<SingleInstanceGuard> {
    Ok(SingleInstanceGuard)
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn second_engine_of_same_role_is_refused_until_first_drops() {
        // Names of our own: a real engine on the development machine may hold the production ones.
        let guest = format!("Local\\hvsync-test-guest-engine-{}", std::process::id());
        let host = format!("Local\\hvsync-test-host-engine-{}", std::process::id());

        let first =
            acquire_named_mutex(&guest, PeerRole::Guest).expect("first engine takes the slot");
        let Err(refused) = acquire_named_mutex(&guest, PeerRole::Guest) else {
            panic!("a second Guest engine must be refused");
        };
        assert!(
            refused.to_string().contains("虚拟机端"),
            "the refusal names the side: {refused}"
        );
        assert!(
            acquire_named_mutex(&host, PeerRole::Host).is_ok(),
            "Host and Guest slots are independent"
        );
        drop(first);
        assert!(
            acquire_named_mutex(&guest, PeerRole::Guest).is_ok(),
            "the slot is released with the guard"
        );
    }
}
