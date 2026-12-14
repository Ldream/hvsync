use super::{
    handle_ipc_request, ControlCommand, DeferredWait, EngineRuntime, LastRx, PendingBarrier,
    RepaintCb, SessionFlow, SharedState, SyncHandle, WaitState, HANDSHAKE_TIMEOUT, HEARTBEAT_IDLE,
    HEARTBEAT_INTERVAL, HEARTBEAT_MISSES, OUT_QUEUE_CAPACITY, WRITE_TIMEOUT,
};
use crate::ipc::spawn_ipc_server;
use crate::watcher::WatchBatch;
use anyhow::{anyhow, Result};
use hvsync_protocol::{
    config::AppConfig,
    framing::{read_message, write_message},
    message::{PeerRole, WireMessage},
    snapshot::EngineSnapshot,
    transport::TransportStream,
    LogLevel,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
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

            let (out_tx, mut out_rx) = mpsc::channel::<WireMessage>(OUT_QUEUE_CAPACITY);
            let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<WireMessage>();
            let (mut rd, mut wr) = tokio::io::split(stream);
            let tx_cnt = Arc::clone(&state.tx_counter);
            let rx_cnt = Arc::clone(&state.rx_counter);
            let last_rx: LastRx = Arc::new(Mutex::new(Instant::now()));
            let writer_dead = Arc::new(AtomicBool::new(false));
            let reader_last_rx = Arc::clone(&last_rx);
            let writer_dead_task = Arc::clone(&writer_dead);
            let ping_reply_tx = out_tx.clone();

            let wt = tokio::spawn(async move {
                while let Some(msg) = out_rx.recv().await {
                    match tokio::time::timeout(WRITE_TIMEOUT, write_message(&mut wr, &msg)).await {
                        Ok(Ok(n)) => {
                            tx_cnt.fetch_add(n as u64, Ordering::Relaxed);
                        }
                        _ => {
                            writer_dead_task.store(true, Ordering::SeqCst);
                            break;
                        }
                    }
                }
            });
            let rt = tokio::spawn(async move {
                let mut peer_hello_seen = false;
                loop {
                    match read_message::<_, WireMessage>(&mut rd).await {
                        Ok(Some(WireMessage::Ping { seq, sent_at_ms })) if peer_hello_seen => {
                            rx_cnt.fetch_add(1, Ordering::Relaxed);
                            *reader_last_rx.lock().unwrap() = Instant::now();
                            let _ = ping_reply_tx.try_send(WireMessage::Pong { seq, sent_at_ms });
                        }
                        Ok(Some(msg)) => {
                            if matches!(&msg, WireMessage::Hello { .. }) {
                                peer_hello_seen = true;
                            }
                            rx_cnt.fetch_add(1, Ordering::Relaxed);
                            *reader_last_rx.lock().unwrap() = Instant::now();
                            if msg_tx.send(msg).is_err() {
                                break;
                            }
                        }
                        _ => break,
                    }
                }
            });

            state.session_ready = false;
            state.data_ready = false;
            state.session_nonce = 0;
            let mut deferred_waits: Vec<DeferredWait> = Vec::new();
            let mut should_exit = false;
            let mut session_dead = false;
            let session_started_at = Instant::now();
            let mut handshake_confirmed = false;
            let mut last_ping: Option<Instant> = None;
            let mut pings_without_rx: u32 = 0;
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
                                } else if is_apply && state.data_ready {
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
                        if state.data_ready {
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
                                if !state.data_ready {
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
                        if !state.data_ready
                            && session_started_at.elapsed() >= HANDSHAKE_TIMEOUT
                        {
                            state.log(LogLevel::Warn, "与宿主机的握手超时，准备重连...");
                            session_dead = true;
                        } else if writer_dead.load(Ordering::SeqCst) {
                            session_dead = true;
                        } else {
                            let silent = last_rx.lock().unwrap().elapsed();
                            if silent >= HEARTBEAT_IDLE {
                                if last_ping.is_none_or(|t| t.elapsed() >= HEARTBEAT_INTERVAL) {
                                    if pings_without_rx >= HEARTBEAT_MISSES {
                                        session_dead = true;
                                    } else if out_tx
                                        .try_send(WireMessage::Ping {
                                            seq: 0,
                                            sent_at_ms: 0,
                                        })
                                        .is_ok()
                                    {
                                        last_ping = Some(Instant::now());
                                        pings_without_rx += 1;
                                    }
                                }
                            } else {
                                last_ping = None;
                                pings_without_rx = 0;
                            }
                        }

                        let expired: Vec<u64> = state
                            .pending_barriers
                            .iter()
                            .filter(|(_, b)| b.started.elapsed() >= b.timeout)
                            .map(|(id, _)| *id)
                            .collect();
                        for bid in expired {
                            if let Some(b) = state.pending_barriers.remove(&bid) {
                                let _ = b.reply.send(Err(anyhow!("等待同步超时 ({:?})", b.timeout)));
                            }
                        }

                        if state.data_ready && !session_dead {
                            state.run_due_retries(&out_tx).await;
                        }

                        if state.data_ready && !session_dead {
                            let barriers = std::mem::take(&mut state.incoming_barriers);
                            let mut still_waiting = Vec::new();
                            for (barrier_id, prof_filter) in barriers {
                                match state.barrier_result(&prof_filter, &batch_rx) {
                                    Some(Ok(())) => {
                                        for p in state.profiles.values() {
                                            p.save_baseline();
                                        }
                                        if out_tx
                                            .send(WireMessage::SyncBarrierAck {
                                                barrier_id,
                                                ok: true,
                                                error: None,
                                            })
                                            .await
                                            .is_err()
                                        {
                                            session_dead = true;
                                            break;
                                        }
                                    }
                                    Some(Err(err)) => {
                                        if out_tx
                                            .send(WireMessage::SyncBarrierAck {
                                                barrier_id,
                                                ok: false,
                                                error: Some(err),
                                            })
                                            .await
                                            .is_err()
                                        {
                                            session_dead = true;
                                            break;
                                        }
                                    }
                                    None => still_waiting.push((barrier_id, prof_filter)),
                                }
                            }
                            if !session_dead {
                                state.incoming_barriers = still_waiting;
                            }
                        }

                        if state.data_ready && !session_dead {
                            let mut pending = std::mem::take(&mut deferred_waits);
                            let mut remaining = Vec::new();
                            while let Some((prof_filter, started, timeout, reply)) = pending.pop() {
                                if started.elapsed() >= timeout {
                                    let _ = reply.send(Err(anyhow!("等待同步超时 ({:?})", timeout)));
                                    continue;
                                }
                                match state.wait_state(&prof_filter, &batch_rx) {
                                    WaitState::NotFound => {
                                        let _ = reply.send(Err(anyhow!(
                                            "未找到同步工程: {}",
                                            prof_filter.clone().unwrap_or_default()
                                        )));
                                    }
                                    WaitState::Failed => {
                                        let _ = reply.send(Err(anyhow!(
                                            "{}",
                                            state
                                                .wait_failure_reason(&prof_filter)
                                                .unwrap_or_else(|| "同步工程状态异常".into())
                                        )));
                                    }
                                    WaitState::Idle if started.elapsed() >= Duration::from_millis(120) => {
                                        let bid = state.next_barrier_id;
                                        state.next_barrier_id += 1;
                                        if out_tx
                                            .send(WireMessage::SyncBarrier {
                                                profile_id: prof_filter,
                                                barrier_id: bid,
                                            })
                                            .await
                                            .is_err()
                                        {
                                            let _ = reply.send(Err(anyhow!(
                                                "同步等待期间宿主机断开连接"
                                            )));
                                            session_dead = true;
                                            break;
                                        }
                                        state.pending_barriers.insert(
                                            bid,
                                            PendingBarrier {
                                                started,
                                                timeout,
                                                reply,
                                            },
                                        );
                                    }
                                    _ => remaining.push((prof_filter, started, timeout, reply)),
                                }
                            }
                            if session_dead {
                                for (_, _, _, reply) in pending.into_iter().chain(remaining) {
                                    let _ = reply.send(Err(anyhow!("同步等待期间宿主机断开连接")));
                                }
                            } else {
                                deferred_waits = remaining;
                            }
                        }
                        state.sync_snapshot();
                    }
                }
                if session_dead {
                    break;
                }
            }

            wt.abort();
            rt.abort();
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
