use super::profile::topology_signature;
use super::protocol::machine_name;
use super::{
    handle_ipc_request, ControlCommand, DeferredWait, EngineRuntime, LastRx, PendingBarrier,
    RepaintCb, SessionFlow, SharedState, SyncHandle, WaitState, HANDSHAKE_TIMEOUT, HEARTBEAT_IDLE,
    HEARTBEAT_INTERVAL, HEARTBEAT_MISSES, OUT_QUEUE_CAPACITY, RECONCILE_TIMEOUT, WRITE_TIMEOUT,
};
use crate::ipc::spawn_ipc_server;
use crate::watcher::WatchBatch;
use anyhow::anyhow;
use hvsync_protocol::{
    config::{AppConfig, PROTOCOL_VERSION},
    framing::{read_message, write_message},
    message::{PeerRole, WireMessage},
    snapshot::EngineSnapshot,
    transport::{TransportListener, TransportStream},
    LogLevel,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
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
        let mut deferred_waits: Vec<DeferredWait> = Vec::new();
        let mut tick = tokio::time::interval(Duration::from_millis(80));
        let mut save_tick = tokio::time::interval(Duration::from_secs(10));
        let mut last_rx: LastRx = Arc::new(Mutex::new(Instant::now()));
        let mut writer_dead = Arc::new(AtomicBool::new(false));
        let mut last_ping: Option<Instant> = None;
        let mut pings_without_rx: u32 = 0;
        let mut session_dead = false;
        let mut session_started_at = Instant::now();

        loop {
            if session_dead {
                session_dead = false;
                state.log(LogLevel::Warn, "与 VM 的连接已失效，正在断开...");
                active_out_tx = None;
                in_rx = None;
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
                        if state.session_ready {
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
                    let (out_tx, mut out_rx) = mpsc::channel::<WireMessage>(OUT_QUEUE_CAPACITY);
                    let (msg_tx, msg_rx) = mpsc::unbounded_channel::<WireMessage>();
                    let (mut rd, mut wr) = tokio::io::split(stream);
                    let tx_cnt = Arc::clone(&state.tx_counter);
                    let rx_cnt = Arc::clone(&state.rx_counter);
                    let new_last_rx: LastRx = Arc::new(Mutex::new(Instant::now()));
                    let new_writer_dead = Arc::new(AtomicBool::new(false));
                    let reader_last_rx = Arc::clone(&new_last_rx);
                    let writer_dead_task = Arc::clone(&new_writer_dead);
                    let ping_reply_tx = out_tx.clone();

                    session_tasks.push(tokio::spawn(async move {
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
                    }));
                    session_tasks.push(tokio::spawn(async move {
                        let mut peer_hello_seen = false;
                        loop {
                            match read_message::<_, WireMessage>(&mut rd).await {
                                Ok(Some(WireMessage::Ping { seq, sent_at_ms }))
                                    if peer_hello_seen =>
                                {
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
                    }));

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
                        for t in session_tasks.drain(..) {
                            t.abort();
                        }
                        let mut snap = snapshot.write().unwrap();
                        snap.connected = false;
                        snap.transport_label = "等待连接".into();
                        snap.peer_name = None;
                        continue;
                    }
                    state.session_ready = false;
                    state.data_ready = false;
                    state.session_nonce = nonce;
                    session_started_at = Instant::now();
                    active_out_tx = Some(out_tx);
                    in_rx = Some(msg_rx);
                    last_rx = new_last_rx;
                    writer_dead = new_writer_dead;
                    last_ping = None;
                    pings_without_rx = 0;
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
                    if state.data_ready {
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
                                if state.data_ready {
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
                                if state.data_ready {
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
                                if state.data_ready {
                                    state.push_profiles_to_guest(out_tx).await;
                                }
                            }
                            state.sync_snapshot();
                        }
                        ControlCommand::TriggerReconcile { profile_id } => {
                            if let Some(out_tx) = active_out_tx.clone() {
                                if state.data_ready {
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
                            if active_out_tx.is_none() || !state.data_ready {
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
                    if active_out_tx.is_some() {
                        if !state.session_ready
                            && session_started_at.elapsed() >= HANDSHAKE_TIMEOUT
                        {
                            state.log(
                                LogLevel::Warn,
                                "入站连接在超时时间内未完成认证握手，已断开",
                            );
                            session_dead = true;
                        } else if writer_dead.load(Ordering::SeqCst) {
                            session_dead = true;
                        } else {
                            let silent = last_rx.lock().unwrap().elapsed();
                            if silent >= HEARTBEAT_IDLE {
                                if last_ping.is_none_or(|t| t.elapsed() >= HEARTBEAT_INTERVAL) {
                                    if pings_without_rx >= HEARTBEAT_MISSES {
                                        session_dead = true;
                                    } else if let Some(out_tx) = active_out_tx.as_ref() {
                                        if out_tx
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
                                }
                            } else {
                                last_ping = None;
                                pings_without_rx = 0;
                            }
                        }
                    }

                    if let Some(out_tx) = active_out_tx.as_ref() {
                        // Expire barriers whose peer never answered.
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
                            state.expire_stale_reconciles(RECONCILE_TIMEOUT);
                            state.run_due_retries(out_tx).await;
                        }

                        if state.data_ready && !session_dead {
                            // Acknowledge remote barriers only after our own local work drained.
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

                        // Process deferred `wait` requests once local queues are idle.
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
                                                "同步等待期间 VM 断开连接"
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
                                    let _ = reply.send(Err(anyhow!("同步等待期间 VM 断开连接")));
                                }
                            } else {
                                deferred_waits = remaining;
                            }
                        }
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
