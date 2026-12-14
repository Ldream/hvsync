use super::profile::topology_signature;
use super::protocol::machine_name;
use super::session::{spawn_session_io, HeartbeatOutcome, SessionHeartbeat, SessionIo};
use super::{
    handle_ipc_request, ControlCommand, DeferredWait, EngineRuntime, RepaintCb, SessionFlow,
    SessionPhase, SharedState, SyncHandle,
};
use crate::ipc::spawn_ipc_server;
use crate::watcher::WatchBatch;
use anyhow::anyhow;
use hvsync_protocol::{
    config::{AppConfig, PROTOCOL_VERSION},
    message::{PeerRole, WireMessage},
    snapshot::EngineSnapshot,
    transport::{TransportListener, TransportStream},
    LogLevel,
};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Start the Host sync engine (with Hyper-V Socket + optional TCP listeners + Local IPC).
pub fn start_host_engine(config: AppConfig, state_dir: PathBuf, enable_ipc: bool) -> EngineRuntime {
    let snapshot = Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Host)));
    let repaint_cb: RepaintCb = Arc::new(RwLock::new(None));
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<ControlCommand>();

    let handle = SyncHandle {
        cmd_tx: cmd_tx.clone(),
        snapshot: Arc::clone(&snapshot),
        repaint_cb: Arc::clone(&repaint_cb),
    };

    if enable_ipc {
        let ipc_handle = handle.clone();
        spawn_ipc_server(PeerRole::Host, move |req| {
            handle_ipc_request(ipc_handle.clone(), req)
        });
    }

    let task = tokio::spawn(async move {
        let mut state = SharedState::new(
            PeerRole::Host,
            config.clone(),
            state_dir,
            Arc::clone(&snapshot),
            Arc::clone(&repaint_cb),
        );
        let (batch_tx, mut batch_rx) = mpsc::unbounded_channel::<WatchBatch>();
        state.load_host_profiles(config.clone(), &batch_tx);

        // Start listeners (Hyper-V Socket & TCP) forwarding accepted streams to one channel.
        let (conn_tx, mut conn_rx) = mpsc::channel::<TransportStream>(4);

        if config.transport.enable_hyperv {
            match TransportListener::bind_hyperv(&config.transport.hyperv_service_guid) {
                Ok(listener) => {
                    snapshot.write().unwrap().hv_listening = true;
                    state.log(
                        LogLevel::Info,
                        format!(
                            "Hyper-V Socket 监听已启动 (GUID: {})",
                            config.transport.hyperv_service_guid
                        ),
                    );
                    let tx = conn_tx.clone();
                    tokio::spawn(async move {
                        while let Ok(stream) = listener.accept().await {
                            if tx.send(stream).await.is_err() {
                                break;
                            }
                        }
                    });
                }
                Err(e) => {
                    state.log(
                        LogLevel::Warn,
                        format!("Hyper-V Socket 未启用 (将使用 TCP 通道): {}", e),
                    );
                }
            }
        }

        if config.transport.enable_tcp {
            match TransportListener::bind_tcp(&config.transport.tcp_listen_addr).await {
                Ok(listener) => {
                    snapshot.write().unwrap().tcp_listening = true;
                    state.log(
                        LogLevel::Info,
                        format!("TCP 监听已启动: {}", config.transport.tcp_listen_addr),
                    );
                    let tx = conn_tx.clone();
                    tokio::spawn(async move {
                        while let Ok(stream) = listener.accept().await {
                            if tx.send(stream).await.is_err() {
                                break;
                            }
                        }
                    });
                }
                Err(e) => {
                    state.log(LogLevel::Error, format!("TCP 监听启动失败: {}", e));
                }
            }
        }

        let mut active_out_tx: Option<mpsc::Sender<WireMessage>> = None;
        let mut in_rx: Option<mpsc::UnboundedReceiver<WireMessage>> = None;
        let mut session_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();
        let mut heartbeat: Option<SessionHeartbeat> = None;
        let mut deferred_waits: Vec<DeferredWait> = Vec::new();
        let mut tick = tokio::time::interval(Duration::from_millis(80));
        let mut save_tick = tokio::time::interval(Duration::from_secs(10));
        let mut session_dead = false;

        loop {
            if session_dead {
                session_dead = false;
                state.log(LogLevel::Warn, "与 VM 的连接已失效，正在断开...");
                active_out_tx = None;
                in_rx = None;
                heartbeat = None;
                for t in session_tasks.drain(..) {
                    t.abort();
                }
                {
                    let mut snap = snapshot.write().unwrap();
                    snap.connected = false;
                    snap.transport_label = "等待连接".into();
                    snap.peer_name = None;
                }
                state.end_session("同步等待期间 VM 断开连接");
                for p in state.profiles.values() {
                    p.save_baseline();
                }
                for (_, _, _, reply) in deferred_waits.drain(..) {
                    let _ = reply.send(Err(anyhow!("同步等待期间 VM 断开连接")));
                }
                state.sync_snapshot();
            }

            tokio::select! {
                Some(stream) = conn_rx.recv() => {
                    if active_out_tx.is_some() {
                        if state.session_phase.session_ready() {
                            state.log(
                                LogLevel::Warn,
                                format!(
                                    "已有已认证的 VM 连接，拒绝新的 {} 入站连接",
                                    stream.label()
                                ),
                            );
                            continue;
                        }
                        // An unauthenticated connection must not hold the only session slot;
                        // replace it with this newer attempt (bounded by the handshake timeout).
                        state.log(
                            LogLevel::Info,
                            format!("替换尚未完成握手/认证的入站连接 ({})", stream.label()),
                        );
                        for t in session_tasks.drain(..) {
                            t.abort();
                        }
                        active_out_tx = None;
                        in_rx = None;
                        heartbeat = None;
                        state.end_session("入站握手被新的连接替换");
                        {
                            let mut snap = snapshot.write().unwrap();
                            snap.connected = false;
                            snap.transport_label = "等待连接".into();
                            snap.peer_name = None;
                        }
                        for (_, _, _, reply) in deferred_waits.drain(..) {
                            let _ = reply.send(Err(anyhow!("连接正在重新握手")));
                        }
                        state.sync_snapshot();
                    }
                    let token_configured = !state.config.transport.auth_token.is_empty();
                    if !token_configured && !stream.is_local_transport() {
                        state.log(
                            LogLevel::Error,
                            format!(
                                "拒绝来自非本机地址的 {} 未认证连接：请在双端配置相同的 [transport] auth_token",
                                stream.label()
                            ),
                        );
                        continue;
                    }
                    let label = stream.label().to_string();
                    state.log(
                        LogLevel::Info,
                        format!("VM 客户端已通过 {} 接入，等待认证握手...", label),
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
                    let hb = SessionHeartbeat::new(&io);
                    let SessionIo {
                        out_tx,
                        msg_rx,
                        tasks,
                        ..
                    } = io;

                    let nonce = uuid::Uuid::new_v4().as_u128() as u64;
                    let auth_required = token_configured;
                    if out_tx
                        .send(WireMessage::Hello {
                            role: PeerRole::Host,
                            protocol_version: PROTOCOL_VERSION,
                            machine_name: machine_name(),
                            nonce,
                            auth_required,
                            auth_proof: None,
                        })
                        .await
                        .is_err()
                    {
                        for t in tasks {
                            t.abort();
                        }
                        let mut snap = snapshot.write().unwrap();
                        snap.connected = false;
                        snap.transport_label = "等待连接".into();
                        snap.peer_name = None;
                        continue;
                    }
                    state.session_phase = SessionPhase::Handshaking;
                    state.session_nonce = nonce;
                    session_tasks = tasks;
                    active_out_tx = Some(out_tx);
                    in_rx = Some(msg_rx);
                    heartbeat = Some(hb);
                    state.sync_snapshot();
                }

                maybe_msg = async {
                    match in_rx.as_mut() {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    match maybe_msg {
                        Some(msg) => {
                            if let Some(out_tx) = active_out_tx.clone() {
                                if state
                                    .handle_wire_message(msg, &batch_tx, &out_tx)
                                    .await
                                    == SessionFlow::Close
                                {
                                    session_dead = true;
                                }
                            }
                        }
                        None => {
                            state.log(LogLevel::Warn, "VM 连接已断开，等待重新连接...");
                            active_out_tx = None;
                            in_rx = None;
                            heartbeat = None;
                            for t in session_tasks.drain(..) {
                                t.abort();
                            }
                            {
                                let mut snap = snapshot.write().unwrap();
                                snap.connected = false;
                                snap.transport_label = "等待连接".into();
                                snap.peer_name = None;
                            }
                            state.end_session("同步等待期间 VM 断开连接");
                            for p in state.profiles.values() {
                                p.save_baseline();
                            }
                            for (_, _, _, reply) in deferred_waits.drain(..) {
                                let _ = reply.send(Err(anyhow!("同步等待期间 VM 断开连接")));
                            }
                            state.sync_snapshot();
                        }
                    }
                }

                Some(batch) = batch_rx.recv() => {
                    if state.session_phase.data_ready() {
                        if let Some(out_tx) = active_out_tx.clone() {
                            if batch.rescan {
                                let pname = state
                                    .profiles
                                    .get(&batch.profile_id)
                                    .map(|p| p.name.clone())
                                    .unwrap_or_else(|| batch.profile_id.clone());
                                state.log(
                                    LogLevel::Warn,
                                    format!("[{}] 文件监听溢出或出错，触发全量对账", pname),
                                );
                                state.start_host_reconcile(&batch.profile_id, &out_tx).await;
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
                }

                Some(cmd) = cmd_rx.recv() => {
                    match cmd {
                        ControlCommand::ReloadConfig(new_cfg) => {
                            let topology_changed =
                                topology_signature(&state.config) != topology_signature(&new_cfg);
                            state.load_host_profiles(new_cfg, &batch_tx);
                            if topology_changed && active_out_tx.is_some() {
                                state.log(
                                    LogLevel::Warn,
                                    "工程路径映射已变化：断开当前会话，让双端重置基线后重新对账",
                                );
                                session_dead = true;
                            } else if let Some(out_tx) = active_out_tx.as_ref() {
                                if state.session_phase.data_ready() {
                                    state.push_profiles_to_guest(out_tx).await;
                                }
                            }
                            state.log(LogLevel::Info, "已热重载工程映射配置");
                        }
                        ControlCommand::SetGlobalPaused(paused) => {
                            state.global_paused = paused;
                            if paused {
                                state.bump_all_profile_generations();
                                state.cancel_reconciles(None);
                                state.abort_incoming_transfers(None);
                                state.clear_retries(None);
                            }
                            if let Some(out_tx) = active_out_tx.as_ref() {
                                if state.session_phase.data_ready() {
                                    state.push_profiles_to_guest(out_tx).await;
                                }
                            }
                            state.log(
                                LogLevel::Info,
                                if paused { "已全局暂停同步" } else { "已恢复全局同步" },
                            );
                            state.sync_snapshot();
                        }
                        ControlCommand::SetProfilePaused { profile_id, paused } => {
                            {
                                if let Some(p) = state.profiles.get_mut(&profile_id) {
                                    p.paused = paused;
                                    if paused {
                                        p.stop_watcher();
                                    } else {
                                        p.ensure_watcher(&batch_tx);
                                    }
                                }
                            }
                            if paused {
                                state.bump_profile_generation(&profile_id);
                                state.cancel_reconciles(Some(&profile_id));
                                state.abort_incoming_transfers(Some(&profile_id));
                                state.clear_retries(Some(&profile_id));
                            }
                            if let Some(out_tx) = active_out_tx.as_ref() {
                                if state.session_phase.data_ready() {
                                    state.push_profiles_to_guest(out_tx).await;
                                }
                            }
                            state.sync_snapshot();
                        }
                        ControlCommand::TriggerReconcile { profile_id } => {
                            if let Some(out_tx) = active_out_tx.clone() {
                                if state.session_phase.data_ready() {
                                    state.start_host_reconcile(&profile_id, &out_tx).await;
                                }
                            } else {
                                state.log(LogLevel::Warn, "VM 尚未连接，无法触发全量对账");
                            }
                        }
                        ControlCommand::ClearConflicts { profile_id } => {
                            let mut snap = snapshot.write().unwrap();
                            match &profile_id {
                                Some(pid) => snap.conflicts.retain(|c| &c.profile_id != pid),
                                None => snap.conflicts.clear(),
                            }
                            drop(snap);
                            for p in state.profiles.values_mut() {
                                if profile_id.as_ref().is_none_or(|pid| pid == &p.id) {
                                    p.conflicts = 0;
                                }
                            }
                            state.sync_snapshot();
                        }
                        ControlCommand::WaitSynced { profile, timeout, reply } => {
                            if active_out_tx.is_none() || !state.session_phase.data_ready() {
                                let _ = reply.send(Err(anyhow!("VM 尚未连接")));
                            } else {
                                deferred_waits.push((profile, Instant::now(), timeout, reply));
                            }
                        }
                        ControlCommand::Shutdown => {
                            for p in state.profiles.values() {
                                p.save_baseline();
                            }
                            for t in session_tasks.drain(..) {
                                t.abort();
                            }
                            break;
                        }
                    }
                }

                _ = tick.tick() => {
                    if let Some(out_tx) = active_out_tx.as_ref() {
                        if let Some(hb) = heartbeat.as_mut() {
                            match hb.tick(state.session_phase.session_ready(), out_tx) {
                                HeartbeatOutcome::Alive => {}
                                HeartbeatOutcome::HandshakeTimeout => {
                                    state.log(
                                        LogLevel::Warn,
                                        "入站连接在超时时间内未完成认证握手，已断开",
                                    );
                                    session_dead = true;
                                }
                                HeartbeatOutcome::WriterDead
                                | HeartbeatOutcome::PingTimeout => {
                                    session_dead = true;
                                }
                            }
                        }
                        session_dead = state
                            .run_session_tick(
                                out_tx,
                                &batch_rx,
                                &mut deferred_waits,
                                "同步等待期间 VM 断开连接",
                                session_dead,
                            )
                            .await;
                    }
                    state.sync_snapshot();
                }

                _ = save_tick.tick() => {
                    for p in state.profiles.values() {
                        p.save_baseline();
                    }
                }
            }
        }
    });

    EngineRuntime { handle, task }
}
