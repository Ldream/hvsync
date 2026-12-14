use super::session::{spawn_session_io, HeartbeatOutcome, SessionHeartbeat, SessionIo};
use super::{
    handle_ipc_request, ControlCommand, DeferredWait, EngineRuntime, RepaintCb, SessionFlow,
    SessionPhase, SharedState, SyncHandle,
};
use crate::ipc::spawn_ipc_server;
use crate::watcher::WatchBatch;
use anyhow::{anyhow, Result};
use hvsync_protocol::{
    config::AppConfig,
    message::{PeerRole, WireMessage},
    snapshot::EngineSnapshot,
    transport::TransportStream,
    LogLevel,
};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

/// Upper bound for one connect attempt. A TCP connect to an unreachable Host can otherwise hang
/// for the whole SYN timeout (~20 s on Windows).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Try Hyper-V Socket first, then TCP fallback, each bounded by `CONNECT_TIMEOUT`.
async fn connect_to_host(config: &AppConfig) -> Option<TransportStream> {
    if config.transport.enable_hyperv {
        if let Ok(Ok(s)) = tokio::time::timeout(
            CONNECT_TIMEOUT,
            TransportStream::connect_hyperv(&config.transport.hyperv_service_guid),
        )
        .await
        {
            return Some(s);
        }
    }
    if config.transport.enable_tcp {
        if let Ok(Ok(s)) = tokio::time::timeout(
            CONNECT_TIMEOUT,
            TransportStream::connect_tcp(&config.transport.tcp_connect_addr),
        )
        .await
        {
            return Some(s);
        }
    }
    None
}

/// Handle a control command that arrived while no Host is connected.
/// Returns `true` when the engine should exit.
fn handle_cmd_while_disconnected(cmd: ControlCommand) -> bool {
    match cmd {
        ControlCommand::Shutdown => true,
        // Same as the Host engine: never let `wait` hang until a Host shows up.
        ControlCommand::WaitSynced { reply, .. } => {
            let _ = reply.send(Err(anyhow!("宿主机尚未连接")));
            false
        }
        _ => false,
    }
}

/// Wait before reconnecting, still serving control commands so `shutdown`/`wait` never hang.
async fn pause_before_reconnect(
    cmd_rx: &mut mpsc::UnboundedReceiver<ControlCommand>,
    delay_ms: u64,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => false,
        Some(cmd) = cmd_rx.recv() => handle_cmd_while_disconnected(cmd),
    }
}

enum HostConnection {
    Connected(TransportStream),
    Stopped,
}

/// Connect to the Host, retrying with backoff. Control commands are answered for the whole time,
/// so `Shutdown` is immediate and `wait` fails fast even mid-connect.
async fn await_host(
    config: &AppConfig,
    cmd_rx: &mut mpsc::UnboundedReceiver<ControlCommand>,
    backoff_ms: &mut u64,
) -> HostConnection {
    loop {
        let attempt = connect_to_host(config);
        tokio::pin!(attempt);
        let got_stream = loop {
            tokio::select! {
                stream = &mut attempt => break stream,
                Some(cmd) = cmd_rx.recv() => {
                    if handle_cmd_while_disconnected(cmd) {
                        return HostConnection::Stopped;
                    }
                }
            }
        };
        if let Some(stream) = got_stream {
            return HostConnection::Connected(stream);
        }

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(*backoff_ms)) => {
                *backoff_ms = (*backoff_ms * 2).min(2000);
            }
            Some(cmd) = cmd_rx.recv() => {
                if handle_cmd_while_disconnected(cmd) {
                    return HostConnection::Stopped;
                }
            }
        }
    }
}

/// Start the Guest sync engine: headless, auto-connects to the Host via Hyper-V Socket or TCP.
pub fn start_guest_engine(
    config: AppConfig,
    state_dir: PathBuf,
    enable_ipc: bool,
) -> EngineRuntime {
    let snapshot = Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Guest)));
    let repaint_cb: RepaintCb = Arc::new(RwLock::new(None));
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<ControlCommand>();

    let handle = SyncHandle {
        cmd_tx,
        snapshot: Arc::clone(&snapshot),
        repaint_cb: Arc::clone(&repaint_cb),
    };

    if enable_ipc {
        let ipc_handle = handle.clone();
        spawn_ipc_server(PeerRole::Guest, move |req| {
            handle_ipc_request(ipc_handle.clone(), req)
        });
    }

    let task = tokio::spawn(async move {
        let mut state = SharedState::new(
            PeerRole::Guest,
            config.clone(),
            state_dir,
            Arc::clone(&snapshot),
            Arc::clone(&repaint_cb),
        );
        let (batch_tx, mut batch_rx) = mpsc::unbounded_channel::<WatchBatch>();
        let mut backoff_ms = 300u64;

        loop {
            let stream = match await_host(&config, &mut cmd_rx, &mut backoff_ms).await {
                HostConnection::Connected(stream) => stream,
                HostConnection::Stopped => break,
            };

            let label = stream.label().to_string();
            state.log(
                LogLevel::Info,
                format!("已通过 {} 连接到宿主机，等待认证握手...", label),
            );
            {
                let mut snap = snapshot.write().unwrap();
                snap.connected = false;
                snap.transport_label = label;
                snap.peer_name = None;
            }

            let io = spawn_session_io(
                stream,
                Arc::clone(&state.tx_counter),
                Arc::clone(&state.rx_counter),
            );
            let mut heartbeat = SessionHeartbeat::new(&io);
            let SessionIo {
                out_tx,
                mut msg_rx,
                tasks,
                ..
            } = io;

            state.session_phase = SessionPhase::Handshaking;
            state.session_nonce = 0;
            let mut deferred_waits: Vec<DeferredWait> = Vec::new();
            let mut should_exit = false;
            let mut session_dead = false;
            let mut handshake_confirmed = false;
            let mut tick = tokio::time::interval(Duration::from_millis(80));

            loop {
                tokio::select! {
                    maybe_msg = msg_rx.recv() => {
                        match maybe_msg {
                            Some(msg) => {
                                let is_apply = matches!(&msg, WireMessage::ApplyProfiles { .. });
                                if state
                                    .handle_wire_message(msg, &batch_tx, &out_tx)
                                    .await
                                    == SessionFlow::Close
                                {
                                    session_dead = true;
                                } else if is_apply && state.session_phase.data_ready() {
                                    handshake_confirmed = true;
                                }
                            }
                            None => {
                                state.log(LogLevel::Warn, "与宿主机连接已断开，准备自动重连...");
                                break;
                            }
                        }
                    }
                    Some(batch) = batch_rx.recv() => {
                        if state.session_phase.data_ready() {
                            if batch.rescan {
                                let pname = state
                                    .profiles
                                    .get(&batch.profile_id)
                                    .map(|p| p.name.clone())
                                    .unwrap_or_else(|| batch.profile_id.clone());
                                state.log(
                                    LogLevel::Warn,
                                    format!("[{}] 文件监听溢出或出错，请求宿主机重新对账", pname),
                                );
                                let _ = out_tx
                                    .send(WireMessage::ReconcileRequest {
                                        profile_id: batch.profile_id.clone(),
                                    })
                                    .await;
                            } else {
                                for rel in batch.rel_paths {
                                    state
                                        .send_tracked(&batch.profile_id, &rel, &out_tx, true)
                                        .await;
                                }
                            }
                            state.sync_snapshot();
                        }
                    }
                    Some(cmd) = cmd_rx.recv() => {
                        match cmd {
                            ControlCommand::WaitSynced { profile, timeout, reply } => {
                                if !state.session_phase.data_ready() {
                                    let _ = reply.send(Err(anyhow!("尚未完成与宿主机的握手")));
                                } else {
                                    deferred_waits.push((profile, Instant::now(), timeout, reply));
                                }
                            }
                            ControlCommand::Shutdown => {
                                should_exit = true;
                                break;
                            }
                            _ => {}
                        }
                    }
                    _ = tick.tick() => {
                        match heartbeat.tick(state.session_phase.data_ready(), &out_tx) {
                            HeartbeatOutcome::Alive => {}
                            HeartbeatOutcome::HandshakeTimeout => {
                                state.log(LogLevel::Warn, "与宿主机的握手超时，准备重连...");
                                session_dead = true;
                            }
                            HeartbeatOutcome::WriterDead | HeartbeatOutcome::PingTimeout => {
                                session_dead = true;
                            }
                        }
                        session_dead = state
                            .run_session_tick(
                                &out_tx,
                                &batch_rx,
                                &mut deferred_waits,
                                "同步等待期间宿主机断开连接",
                                session_dead,
                            )
                            .await;
                        state.sync_snapshot();
                    }
                }
                if session_dead {
                    break;
                }
            }

            for t in tasks {
                t.abort();
            }
            state.end_session("同步等待期间宿主机断开连接");
            for (_, _, _, reply) in deferred_waits.drain(..) {
                let _ = reply.send(Err(anyhow!("同步等待期间宿主机断开连接")));
            }
            for p in state.profiles.values() {
                p.save_baseline();
            }
            {
                let mut snap = snapshot.write().unwrap();
                snap.connected = false;
                snap.transport_label = "重连中...".into();
                snap.peer_name = None;
            }
            state.sync_snapshot();
            if should_exit {
                break;
            }
            if handshake_confirmed {
                backoff_ms = 300;
            }
            let delay_ms = backoff_ms;
            backoff_ms = backoff_ms.saturating_mul(2).min(2000);
            if pause_before_reconnect(&mut cmd_rx, delay_ms).await {
                break;
            }
        }

        for p in state.profiles.values() {
            p.save_baseline();
        }
    });

    EngineRuntime { handle, task }
}

/// Run the headless Guest daemon until `shutdown_rx` fires (forever when it is `None`).
pub async fn run_guest_daemon(
    config: AppConfig,
    state_dir: PathBuf,
    enable_ipc: bool,
    mut shutdown_rx: Option<oneshot::Receiver<()>>,
) -> Result<()> {
    let engine = start_guest_engine(config, state_dir, enable_ipc);
    let stopped = async {
        match shutdown_rx.as_mut() {
            Some(rx) => {
                let _ = rx.await;
            }
            None => std::future::pending::<()>().await,
        }
    };
    let mut task = engine.task;
    tokio::select! {
        _ = stopped => engine.handle.shutdown(),
        // The engine ended on its own; never keep waiting for a stop signal that cannot matter.
        r = &mut task => return r.map_err(|e| anyhow!("Guest 同步引擎异常退出: {}", e)),
    }
    task.await
        .map_err(|e| anyhow!("Guest 同步引擎异常退出: {}", e))
}
