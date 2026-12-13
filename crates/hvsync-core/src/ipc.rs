//! Local Windows Named Pipe IPC server & client for `hvsync status` / `hvsync wait`.

use anyhow::{anyhow, Result};
use hvsync_protocol::{read_message, write_message, IpcRequest, IpcResponse, PeerRole};
use std::future::Future;
use std::sync::Arc;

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
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        let mut first = true;
        loop {
            let mut opts = ServerOptions::new();
            opts.first_pipe_instance(first);
            let server = match opts.create(&pipe_name) {
                Ok(s) => {
                    first = false;
                    s
                }
                Err(e) => {
                    tracing::warn!("无法创建本地 IPC 管道 {}: {}", pipe_name, e);
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    first = false;
                    continue;
                }
            };

            if server.connect().await.is_err() {
                continue;
            }

            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut stream = server;
                if let Ok(Some(req)) = read_message::<_, IpcRequest>(&mut stream).await {
                    let resp = h(req).await;
                    let _ = write_message(&mut stream, &resp).await;
                }
            });
        }
    });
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
    use tokio::net::windows::named_pipe::ClientOptions;
    let pipe_name = pipe_name_for_role(role);
    let mut client = ClientOptions::new().open(&pipe_name).map_err(|e| {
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

#[cfg(not(windows))]
pub async fn ipc_request(_role: PeerRole, _req: IpcRequest) -> Result<IpcResponse> {
    Err(anyhow!("本地 Named Pipe IPC 仅支持 Windows"))
}
