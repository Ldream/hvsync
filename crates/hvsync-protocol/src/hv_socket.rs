//! Native Windows Hyper-V Socket (`AF_HYPERV` / VMBus) listener, connector, and registry helpers.

use anyhow::{anyhow, bail, Context, Result};
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};

#[cfg(windows)]
mod imp {
    use super::*;
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Once};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use windows_sys::Win32::Foundation::ERROR_SUCCESS;
    use windows_sys::Win32::Networking::WinSock::{
        accept, bind, closesocket, connect, listen, recv, send, shutdown, socket, WSAGetLastError,
        WSAStartup, INVALID_SOCKET, SD_BOTH, SOCKADDR, SOCKET, SOCKET_ERROR, SOCK_STREAM, WSADATA,
    };
    use windows_sys::Win32::System::Registry::{
        RegCloseKey, RegCreateKeyW, RegOpenKeyExW, RegSetValueExW, HKEY, HKEY_LOCAL_MACHINE,
        KEY_READ, REG_SZ,
    };

    const AF_HYPERV: i32 = 34;
    const HV_PROTOCOL_RAW: i32 = 1;
    const BRIDGE_BUFFER_BYTES: usize = 2 * 1024 * 1024;
    const IO_CHUNK_BYTES: usize = 256 * 1024;

    /// Windows `GUID` binary layout.
    #[repr(C)]
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct WinGuid {
        pub data1: u32,
        pub data2: u16,
        pub data3: u16,
        pub data4: [u8; 8],
    }

    /// Windows `SOCKADDR_HV` (from `<hvsocket.h>`).
    #[repr(C)]
    #[derive(Clone, Copy, Debug)]
    struct SockAddrHv {
        family: u16,
        reserved: u16,
        vm_id: WinGuid,
        service_id: WinGuid,
    }

    /// `HV_GUID_WILDCARD` = `00000000-0000-0000-0000-000000000000` (accept any VM on host).
    const HV_GUID_WILDCARD: WinGuid = WinGuid {
        data1: 0,
        data2: 0,
        data3: 0,
        data4: [0; 8],
    };

    /// `HV_GUID_PARENT` = `a42e7cda-d03f-480c-9cc2-a4de20abb878` (connect to parent host from VM).
    const HV_GUID_PARENT: WinGuid = WinGuid {
        data1: 0xa42e7cda,
        data2: 0xd03f,
        data3: 0x480c,
        data4: [0x9c, 0xc2, 0xa4, 0xde, 0x20, 0xab, 0xb8, 0x78],
    };

    static WSA_INIT: Once = Once::new();

    fn ensure_winsock() {
        WSA_INIT.call_once(|| unsafe {
            let mut data: WSADATA = std::mem::zeroed();
            let _ = WSAStartup(0x0202, &mut data);
        });
    }

    pub fn parse_guid(s: &str) -> Result<WinGuid> {
        let u = uuid::Uuid::parse_str(s.trim())
            .with_context(|| format!("无效的 Hyper-V Service GUID: {}", s))?;
        let (d1, d2, d3, d4) = u.as_fields();
        Ok(WinGuid {
            data1: d1,
            data2: d2,
            data3: d3,
            data4: *d4,
        })
    }

    fn to_wide_null(s: &str) -> Vec<u16> {
        OsStr::new(s).encode_wide().chain(Some(0)).collect()
    }

    fn registry_subkey(service_guid: &str) -> Result<String> {
        let u = uuid::Uuid::parse_str(service_guid.trim())
            .with_context(|| format!("无效的 GUID: {}", service_guid))?;
        Ok(format!(
            "SOFTWARE\\Microsoft\\Windows NT\\CurrentVersion\\Virtualization\\GuestCommunicationServices\\{}",
            u.hyphenated()
        ))
    }

    /// Check whether the Hyper-V Socket Service GUID is registered on this Host machine.
    pub fn is_service_registered(service_guid: &str) -> bool {
        let Ok(subkey) = registry_subkey(service_guid) else {
            return false;
        };
        let wide = to_wide_null(&subkey);
        let mut hkey: HKEY = std::ptr::null_mut();
        let rc = unsafe {
            RegOpenKeyExW(
                HKEY_LOCAL_MACHINE,
                wide.as_ptr(),
                0,
                KEY_READ,
                &mut hkey,
            )
        };
        if rc == ERROR_SUCCESS {
            unsafe {
                RegCloseKey(hkey);
            }
            true
        } else {
            false
        }
    }

    /// Register the Hyper-V Socket Service GUID in HKLM (requires Administrator privileges).
    pub fn register_service_guid(service_guid: &str, element_name: &str) -> Result<()> {
        let subkey = registry_subkey(service_guid)?;
        let wide_subkey = to_wide_null(&subkey);
        let mut hkey: HKEY = std::ptr::null_mut();
        let rc = unsafe { RegCreateKeyW(HKEY_LOCAL_MACHINE, wide_subkey.as_ptr(), &mut hkey) };
        if rc != ERROR_SUCCESS {
            bail!(
                "无法写入 Hyper-V 注册表项 (Win32 错误码 {})，请以管理员身份运行 `hvsync register-hv`",
                rc
            );
        }

        let value_name = to_wide_null("ElementName");
        let value_data = to_wide_null(element_name);
        let byte_len = (value_data.len() * std::mem::size_of::<u16>()) as u32;

        let rc_set = unsafe {
            RegSetValueExW(
                hkey,
                value_name.as_ptr(),
                0,
                REG_SZ,
                value_data.as_ptr() as *const u8,
                byte_len,
            )
        };
        unsafe {
            RegCloseKey(hkey);
        }

        if rc_set != ERROR_SUCCESS {
            bail!("写入 ElementName 失败 (Win32 错误码 {})", rc_set);
        }
        Ok(())
    }

    struct RawSocketGuard {
        sock: SOCKET,
        closed: AtomicBool,
    }

    impl RawSocketGuard {
        fn new(sock: SOCKET) -> Arc<Self> {
            Arc::new(Self {
                sock,
                closed: AtomicBool::new(false),
            })
        }

        fn close(&self) {
            if !self.closed.swap(true, Ordering::SeqCst) {
                unsafe {
                    let _ = shutdown(self.sock, SD_BOTH);
                    let _ = closesocket(self.sock);
                }
            }
        }
    }

    impl Drop for RawSocketGuard {
        fn drop(&mut self) {
            self.close();
        }
    }

    /// Async stream wrapping a connected Windows `AF_HYPERV` socket.
    ///
    /// Uses two dedicated OS threads pumping into a 2 MiB Tokio `DuplexStream` to
    /// avoid Windows IOCP/mio quirks on VMBus sockets while saturating memory-speed throughput.
    pub struct HvSocketStream {
        duplex: DuplexStream,
        guard: Arc<RawSocketGuard>,
    }

    impl HvSocketStream {
        fn from_raw_socket(sock: SOCKET) -> Self {
            let guard = RawSocketGuard::new(sock);
            let (app_side, pump_side) = tokio::io::duplex(BRIDGE_BUFFER_BYTES);
            let (mut pump_read, mut pump_write) = tokio::io::split(pump_side);

            // Capture current Tokio runtime handle to drive async duplex I/O from dedicated OS threads.
            let handle = tokio::runtime::Handle::current();

            // Socket -> Duplex (reader thread)
            let guard_r = Arc::clone(&guard);
            let handle_r = handle.clone();
            std::thread::Builder::new()
                .name("hvsock-rx".into())
                .spawn(move || {
                    let mut buf = vec![0u8; IO_CHUNK_BYTES];
                    loop {
                        let n = unsafe {
                            recv(
                                guard_r.sock,
                                buf.as_mut_ptr(),
                                buf.len() as i32,
                                0,
                            )
                        };
                        if n <= 0 {
                            break;
                        }
                        if handle_r
                            .block_on(pump_write.write_all(&buf[..n as usize]))
                            .is_err()
                        {
                            break;
                        }
                    }
                    let _ = handle_r.block_on(pump_write.shutdown());
                    guard_r.close();
                })
                .ok();

            // Duplex -> Socket (writer thread)
            let guard_w = Arc::clone(&guard);
            std::thread::Builder::new()
                .name("hvsock-tx".into())
                .spawn(move || {
                    let mut buf = vec![0u8; IO_CHUNK_BYTES];
                    loop {
                        let Ok(n) = handle.block_on(pump_read.read(&mut buf)) else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        let mut sent = 0usize;
                        while sent < n {
                            let rc = unsafe {
                                send(
                                    guard_w.sock,
                                    buf[sent..n].as_ptr(),
                                    (n - sent) as i32,
                                    0,
                                )
                            };
                            if rc <= 0 {
                                guard_w.close();
                                return;
                            }
                            sent += rc as usize;
                        }
                    }
                    guard_w.close();
                })
                .ok();

            Self {
                duplex: app_side,
                guard,
            }
        }

        /// Guest-side connect to the parent Hyper-V Host using `HV_GUID_PARENT`.
        pub async fn connect_parent(service_guid: &str) -> Result<Self> {
            let service_id = parse_guid(service_guid)?;
            let sock = tokio::task::spawn_blocking(move || -> Result<SOCKET> {
                ensure_winsock();
                let s = unsafe { socket(AF_HYPERV, SOCK_STREAM, HV_PROTOCOL_RAW) };
                if s == INVALID_SOCKET {
                    let err = unsafe { WSAGetLastError() };
                    bail!("创建 AF_HYPERV socket 失败 (WSA {})", err);
                }

                let addr = SockAddrHv {
                    family: AF_HYPERV as u16,
                    reserved: 0,
                    vm_id: HV_GUID_PARENT,
                    service_id,
                };
                let rc = unsafe {
                    connect(
                        s,
                        &addr as *const SockAddrHv as *const SOCKADDR,
                        std::mem::size_of::<SockAddrHv>() as i32,
                    )
                };
                if rc == SOCKET_ERROR {
                    let err = unsafe { WSAGetLastError() };
                    unsafe {
                        closesocket(s);
                    }
                    bail!("AF_HYPERV 连接宿主机失败 (WSA {})", err);
                }
                Ok(s)
            })
            .await
            .map_err(|e| anyhow!("connect_parent task failed: {}", e))??;

            Ok(Self::from_raw_socket(sock))
        }
    }

    impl Drop for HvSocketStream {
        fn drop(&mut self) {
            self.guard.close();
        }
    }

    impl AsyncRead for HvSocketStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.duplex).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for HvSocketStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.duplex).poll_write(cx, buf)
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.duplex).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
        ) -> Poll<std::io::Result<()>> {
            self.guard.close();
            Pin::new(&mut self.duplex).poll_shutdown(cx)
        }
    }

    /// Host-side Hyper-V Socket listener accepting connections from any child VM.
    pub struct HvSocketListener {
        guard: Arc<RawSocketGuard>,
    }

    impl HvSocketListener {
        pub fn bind(service_guid: &str) -> Result<Self> {
            ensure_winsock();
            let service_id = parse_guid(service_guid)?;
            let s = unsafe { socket(AF_HYPERV, SOCK_STREAM, HV_PROTOCOL_RAW) };
            if s == INVALID_SOCKET {
                let err = unsafe { WSAGetLastError() };
                bail!("创建 AF_HYPERV 监听 socket 失败 (WSA {})", err);
            }

            let addr = SockAddrHv {
                family: AF_HYPERV as u16,
                reserved: 0,
                vm_id: HV_GUID_WILDCARD,
                service_id,
            };

            let rc_bind = unsafe {
                bind(
                    s,
                    &addr as *const SockAddrHv as *const SOCKADDR,
                    std::mem::size_of::<SockAddrHv>() as i32,
                )
            };
            if rc_bind == SOCKET_ERROR {
                let err = unsafe { WSAGetLastError() };
                unsafe {
                    closesocket(s);
                }
                bail!(
                    "AF_HYPERV bind 失败 (WSA {})。请确认本机已启用 Hyper-V 且未重复启动 hvsync",
                    err
                );
            }

            let rc_listen = unsafe { listen(s, 8) };
            if rc_listen == SOCKET_ERROR {
                let err = unsafe { WSAGetLastError() };
                unsafe {
                    closesocket(s);
                }
                bail!("AF_HYPERV listen 失败 (WSA {})", err);
            }

            Ok(Self {
                guard: RawSocketGuard::new(s),
            })
        }

        pub async fn accept(&self) -> Result<HvSocketStream> {
            let guard = Arc::clone(&self.guard);
            let client_sock = tokio::task::spawn_blocking(move || -> Result<SOCKET> {
                let mut addr: SockAddrHv = unsafe { std::mem::zeroed() };
                let mut len = std::mem::size_of::<SockAddrHv>() as i32;
                let s = unsafe {
                    accept(
                        guard.sock,
                        &mut addr as *mut SockAddrHv as *mut SOCKADDR,
                        &mut len,
                    )
                };
                if s == INVALID_SOCKET {
                    let err = unsafe { WSAGetLastError() };
                    bail!("AF_HYPERV accept 失败 (WSA {})", err);
                }
                Ok(s)
            })
            .await
            .map_err(|e| anyhow!("accept task failed: {}", e))??;

            Ok(HvSocketStream::from_raw_socket(client_sock))
        }
    }

    impl Drop for HvSocketListener {
        fn drop(&mut self) {
            self.guard.close();
        }
    }
}

#[cfg(not(windows))]
mod imp {
    use super::*;

    pub fn is_service_registered(_service_guid: &str) -> bool {
        false
    }

    pub fn register_service_guid(_service_guid: &str, _element_name: &str) -> Result<()> {
        bail!("Hyper-V Socket 仅支持 Windows")
    }

    pub struct HvSocketStream(DuplexStream);

    impl HvSocketStream {
        pub async fn connect_parent(_service_guid: &str) -> Result<Self> {
            bail!("Hyper-V Socket 仅支持 Windows")
        }
    }

    impl AsyncRead for HvSocketStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for HvSocketStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(cx, buf)
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }

    pub struct HvSocketListener;

    impl HvSocketListener {
        pub fn bind(_service_guid: &str) -> Result<Self> {
            bail!("Hyper-V Socket 仅支持 Windows")
        }

        pub async fn accept(&self) -> Result<HvSocketStream> {
            bail!("Hyper-V Socket 仅支持 Windows")
        }
    }
}

pub use imp::{is_service_registered, register_service_guid, HvSocketListener, HvSocketStream};
