//! Local Windows Named Pipe IPC server & client for `hvsync status` / `hvsync wait` / the monitor window.

use anyhow::{anyhow, Result};
use hvsync_protocol::{read_message, write_message, IpcRequest, IpcResponse, PeerRole};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Pipe instances kept open for clients. While one is busy with a long `wait`, the others keep
/// serving `status` and the monitor window's polling.
const PIPE_INSTANCES: usize = 4;
/// ERROR_PIPE_BUSY retry budget for clients: 50 × 20 ms = 1 s, far longer than any request takes.
const PIPE_BUSY_RETRIES: usize = 50;
const PIPE_BUSY_RETRY_DELAY: Duration = Duration::from_millis(20);

pub fn pipe_name_for_role(role: PeerRole) -> String {
    match role {
        PeerRole::Host => r"\\.\pipe\hvsync-host-v1".to_string(),
        PeerRole::Guest => r"\\.\pipe\hvsync-guest-v1".to_string(),
    }
}

#[cfg(windows)]
pub fn spawn_ipc_server<F, Fut>(role: PeerRole, handler: F)
where
    F: Fn(IpcRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = IpcResponse> + Send + 'static,
{
    use tokio::net::windows::named_pipe::ServerOptions;
    let pipe_name = pipe_name_for_role(role);

    // The very first instance is created with `first_pipe_instance(true)` so that a second engine
    // in another process is refused instead of silently sharing this pipe.
    let first = match ServerOptions::new()
        .first_pipe_instance(true)
        .create(&pipe_name)
    {
        Ok(server) => server,
        Err(e) => {
            tracing::error!(
                "无法创建本地 IPC 管道 {}（是否已有另一个 hvsync 引擎在运行？）: {}",
                pipe_name,
                e
            );
            return;
        }
    };

    let handler = Arc::new(handler);
    // One accept loop per instance. Each loop serves its client inline and only then re-creates
    // its instance, so the other instances stay open for new clients in the meantime.
    let mut first = Some(first);
    for _ in 0..PIPE_INSTANCES {
        let h = Arc::clone(&handler);
        tokio::spawn(serve_pipe(first.take(), pipe_name.clone(), move |req| {
            h(req)
        }));
    }
}

/// Accept and serve clients one at a time on a single pipe instance, re-creating it each time.
#[cfg(windows)]
async fn serve_pipe<F, Fut>(
    first: Option<tokio::net::windows::named_pipe::NamedPipeServer>,
    pipe_name: String,
    handler: F,
) where
    F: Fn(IpcRequest) -> Fut,
    Fut: Future<Output = IpcResponse>,
{
    use tokio::net::windows::named_pipe::ServerOptions;
    let mut pending = first;
    loop {
        let server = match pending.take() {
            Some(server) => server,
            None => match ServerOptions::new().create(&pipe_name) {
                Ok(server) => server,
                Err(e) => {
                    tracing::warn!("无法创建本地 IPC 管道实例 {}: {}", pipe_name, e);
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            },
        };

        if server.connect().await.is_err() {
            continue;
        }

        let mut stream = server;
        if let Ok(Some(req)) = read_message::<_, IpcRequest>(&mut stream).await {
            let resp = handler(req).await;
            let _ = write_message(&mut stream, &resp).await;
        }
    }
}

#[cfg(not(windows))]
pub fn spawn_ipc_server<F, Fut>(_role: PeerRole, _handler: F)
where
    F: Fn(IpcRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = IpcResponse> + Send + 'static,
{
}

#[cfg(windows)]
pub async fn ipc_request(role: PeerRole, req: IpcRequest) -> Result<IpcResponse> {
    let pipe_name = pipe_name_for_role(role);
    let mut client = open_pipe_client(&pipe_name).await.map_err(|e| {
        anyhow!(
            "无法连接到本地 {:?} 实例 ({}): {}。请确认 hvsync 正在运行。",
            role,
            pipe_name,
            e
        )
    })?;
    write_message(&mut client, &req).await?;
    let resp = read_message::<_, IpcResponse>(&mut client)
        .await?
        .ok_or_else(|| anyhow!("本地 IPC 连接提前关闭"))?;
    Ok(resp)
}

/// Open a pipe client, retrying briefly when every instance is busy (ERROR_PIPE_BUSY).
#[cfg(windows)]
async fn open_pipe_client(
    pipe_name: &str,
) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    use tokio::net::windows::named_pipe::ClientOptions;
    use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
    for _ in 0..PIPE_BUSY_RETRIES {
        match ClientOptions::new().open(pipe_name) {
            Ok(client) => return Ok(client),
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                tokio::time::sleep(PIPE_BUSY_RETRY_DELAY).await;
            }
            Err(e) => return Err(e),
        }
    }
    ClientOptions::new().open(pipe_name)
}

#[cfg(not(windows))]
pub async fn ipc_request(_role: PeerRole, _req: IpcRequest) -> Result<IpcResponse> {
    Err(anyhow!("本地 Named Pipe IPC 仅支持 Windows"))
}
