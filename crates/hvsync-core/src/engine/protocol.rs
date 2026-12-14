use super::{
    ApplyOutcome, HelloInfo, IncomingTransfer, PeerMount, SessionFlow, SessionPhase, SharedState,
};
use crate::fs_ops::{compute_blake3, make_temp_path, safe_join, scan_directory};
use crate::watcher::WatchBatch;
use anyhow::anyhow;
use hvsync_protocol::{
    config::PROTOCOL_VERSION,
    message::{PeerRole, WireMessage},
    retryable_error, user_error, LogLevel,
};
use rayon::prelude::*;
use std::fs::{self, File};
use std::io::Write;
use std::sync::Arc;
use tokio::sync::mpsc;

impl SharedState {
    async fn handle_hello(
        &mut self,
        hello: HelloInfo,
        out_tx: &mpsc::Sender<WireMessage>,
    ) -> SessionFlow {
        let HelloInfo {
            role,
            protocol_version,
            machine_name: peer_machine_name,
            nonce,
            auth_required,
            auth_proof,
        } = hello;
        if protocol_version != PROTOCOL_VERSION {
            self.log(
                LogLevel::Error,
                format!(
                    "对端 ({}) 协议版本不兼容: 本机 v{}, 对端 v{}，请两端使用相同版本的 hvsync",
                    peer_machine_name, PROTOCOL_VERSION, protocol_version
                ),
            );
            return SessionFlow::Close;
        }
        match self.role {
            PeerRole::Host => {
                if role != PeerRole::Guest {
                    self.log(LogLevel::Error, "接入方角色不是 Guest，已断开");
                    return SessionFlow::Close;
                }
                let token = self.config.transport.auth_token.clone();
                if !token.is_empty() {
                    let expected = auth_proof_for(&token, self.session_nonce);
                    if auth_proof != Some(expected) {
                        self.log(
                            LogLevel::Error,
                            format!(
                                "对端 {} 认证失败（auth_token 不匹配），已断开",
                                peer_machine_name
                            ),
                        );
                        return SessionFlow::Close;
                    }
                }
                self.session_phase = SessionPhase::Ready;
                {
                    let mut snap = self.snapshot.write().unwrap();
                    snap.connected = true;
                    snap.peer_name = Some(peer_machine_name.clone());
                }
                self.log(
                    LogLevel::Info,
                    format!(
                        "握手成功: 对端 {:?} ({})，协议 v{}",
                        role, peer_machine_name, protocol_version
                    ),
                );
                self.sync_snapshot();
                self.push_profiles_to_guest(out_tx).await;
                SessionFlow::Continue
            }
            PeerRole::Guest => {
                if role != PeerRole::Host {
                    self.log(LogLevel::Error, "对端角色不是 Host，已断开");
                    return SessionFlow::Close;
                }
                if auth_required && self.config.transport.auth_token.is_empty() {
                    self.log(
                        LogLevel::Error,
                        "宿主机要求认证，但本机未配置 [transport] auth_token，请配置相同的令牌",
                    );
                    return SessionFlow::Close;
                }
                if !auth_required && !self.config.transport.auth_token.is_empty() {
                    self.log(
                        LogLevel::Error,
                        "本机已配置 [transport] auth_token，但对端宿主机未启用认证，已拒绝连接",
                    );
                    return SessionFlow::Close;
                }
                let token = self.config.transport.auth_token.clone();
                let proof = auth_proof_for(&token, nonce);
                if out_tx
                    .send(WireMessage::Hello {
                        role: PeerRole::Guest,
                        protocol_version: PROTOCOL_VERSION,
                        machine_name: machine_name(),
                        nonce: 0,
                        auth_required: false,
                        auth_proof: Some(proof),
                    })
                    .await
                    .is_err()
                {
                    return SessionFlow::Close;
                }
                self.session_nonce = nonce;
                self.session_phase = SessionPhase::AwaitingData;
                // `connected` is only flipped once the Host accepts the proof and sends
                // ApplyProfiles; a rejected token therefore never shows as connected.
                self.snapshot.write().unwrap().peer_name = Some(peer_machine_name.clone());
                self.log(
                    LogLevel::Info,
                    format!(
                        "已向宿主机 ({}) 发送认证请求（协议 v{}），等待宿主机接受...",
                        peer_machine_name, protocol_version
                    ),
                );
                self.sync_snapshot();
                SessionFlow::Continue
            }
        }
    }

    pub(super) async fn handle_wire_message(
        &mut self,
        msg: WireMessage,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
        out_tx: &mpsc::Sender<WireMessage>,
    ) -> SessionFlow {
        if !self.session_phase.session_ready() {
            return match msg {
                WireMessage::Hello {
                    role,
                    protocol_version,
                    machine_name,
                    nonce,
                    auth_required,
                    auth_proof,
                } => {
                    self.handle_hello(
                        HelloInfo {
                            role,
                            protocol_version,
                            machine_name,
                            nonce,
                            auth_required,
                            auth_proof,
                        },
                        out_tx,
                    )
                    .await
                }
                // Nothing else is trusted before the handshake completes.
                _ => SessionFlow::Close,
            };
        }

        match msg {
            WireMessage::Hello { role, .. } => {
                self.log(
                    LogLevel::Warn,
                    format!("收到重复的握手消息，已忽略 ({:?})", role),
                );
                SessionFlow::Continue
            }
            WireMessage::Ping { seq, sent_at_ms } => {
                let _ = out_tx.send(WireMessage::Pong { seq, sent_at_ms }).await;
                SessionFlow::Continue
            }
            WireMessage::Pong { .. } => SessionFlow::Continue,
            WireMessage::ApplyProfiles { profiles } => {
                if self.role == PeerRole::Guest {
                    let first_accept = !self.snapshot.read().unwrap().connected;
                    self.snapshot.write().unwrap().connected = true;
                    self.session_phase = SessionPhase::Ready;
                    if first_accept {
                        self.log(LogLevel::Info, "握手成功：宿主机已接受连接并下发工程配置");
                    }
                    self.apply_guest_profiles(profiles, batch_tx, out_tx).await;
                }
                SessionFlow::Continue
            }
            WireMessage::ProfileAck {
                profile_id,
                ok,
                error,
            } => {
                if self.role == PeerRole::Host {
                    if let Some(prof) = self.profiles.get_mut(&profile_id) {
                        prof.peer_mount = if ok {
                            PeerMount::Mounted
                        } else {
                            PeerMount::Failed(
                                error
                                    .clone()
                                    .unwrap_or_else(|| "VM 端挂载失败（未提供原因）".into()),
                            )
                        };
                    }
                    if ok {
                        self.start_host_reconcile(&profile_id, out_tx).await;
                    } else if let Some(prof) = self.profiles.get(&profile_id) {
                        let reason = match &prof.peer_mount {
                            PeerMount::Failed(reason) => reason.clone(),
                            _ => "未知原因".into(),
                        };
                        self.log(
                            LogLevel::Error,
                            format!("VM 端挂载工程 [{}] 失败: {}", prof.name, reason),
                        );
                    }
                }
                SessionFlow::Continue
            }
            WireMessage::ManifestRequest {
                profile_id,
                reconcile_id,
            } => {
                let (entries, error) = match self.profiles.get(&profile_id) {
                    None => (Vec::new(), Some("VM 端未找到该同步工程映射".into())),
                    Some(prof) if !self.profile_accepts_remote(prof) => {
                        (Vec::new(), Some("VM 端目标工程已暂停或禁用".into()))
                    }
                    Some(prof) => {
                        if let Some(root_err) = prof.local_root_error() {
                            (Vec::new(), Some(format!("VM 端根目录不可用: {}", root_err)))
                        } else {
                            match scan_directory(&prof.root, &prof.matcher) {
                                Ok(entries) => (entries, None),
                                Err(e) => (Vec::new(), Some(format!("VM 端扫描目录失败: {}", e))),
                            }
                        }
                    }
                };
                let _ = out_tx
                    .send(WireMessage::ManifestResponse {
                        profile_id,
                        reconcile_id,
                        entries,
                        error,
                    })
                    .await;
                SessionFlow::Continue
            }
            WireMessage::ManifestResponse {
                profile_id,
                reconcile_id,
                entries,
                error,
            } => {
                self.handle_manifest_response(&profile_id, reconcile_id, entries, error, out_tx)
                    .await;
                SessionFlow::Continue
            }
            WireMessage::HashRequest {
                profile_id,
                reconcile_id,
                paths,
            } => {
                let (hashes, error) = match self.profiles.get(&profile_id) {
                    None => (Vec::new(), Some("VM 端未找到该同步工程映射".into())),
                    Some(prof) if !self.profile_accepts_remote(prof) => {
                        (Vec::new(), Some("VM 端目标工程已暂停或禁用".into()))
                    }
                    Some(prof) => {
                        if let Some(root_err) = prof.local_root_error() {
                            (Vec::new(), Some(format!("VM 端根目录不可用: {}", root_err)))
                        } else {
                            let root = prof.root.clone();
                            let hashes = paths
                                .par_iter()
                                .map(|rel| {
                                    let h = safe_join(&root, rel)
                                        .ok()
                                        .and_then(|p| compute_blake3(&p).ok());
                                    (rel.clone(), h)
                                })
                                .collect();
                            (hashes, None)
                        }
                    }
                };
                let _ = out_tx
                    .send(WireMessage::HashResponse {
                        profile_id,
                        reconcile_id,
                        hashes,
                        error,
                    })
                    .await;
                SessionFlow::Continue
            }
            WireMessage::HashResponse {
                profile_id,
                reconcile_id,
                hashes,
                error,
            } => {
                self.finalize_reconcile(&profile_id, reconcile_id, hashes, error, out_tx)
                    .await;
                SessionFlow::Continue
            }
            WireMessage::FilePullRequest {
                profile_id,
                rel_path,
            } => {
                self.send_tracked(&profile_id, &rel_path, out_tx, false)
                    .await;
                self.sync_snapshot();
                SessionFlow::Continue
            }
            WireMessage::FilePutSmall {
                profile_id,
                rel_path,
                mtime_ns,
                hash,
                base_hash,
                data,
            } => {
                let outcome = self
                    .apply_remote_file_bytes(
                        &profile_id,
                        &rel_path,
                        mtime_ns,
                        hash,
                        base_hash,
                        &data,
                        out_tx,
                    )
                    .await;
                match outcome {
                    ApplyOutcome::Applied => {
                        self.send_file_ack(out_tx, &profile_id, &rel_path, hash, true, None)
                            .await;
                    }
                    ApplyOutcome::Superseded => {
                        self.send_file_ack(
                            out_tx,
                            &profile_id,
                            &rel_path,
                            hash,
                            false,
                            Some("冲突：接收端本地版本较新，已保存冲突副本并反推最新版本".into()),
                        )
                        .await;
                    }
                    ApplyOutcome::Rejected(err) => {
                        if let Some(prof) = self.profiles.get(&profile_id) {
                            let pname = prof.name.clone();
                            self.log(
                                LogLevel::Warn,
                                format!("[{}] 拒绝接收 {}: {}", pname, rel_path, user_error(&err)),
                            );
                        }
                        self.send_file_ack(out_tx, &profile_id, &rel_path, hash, false, Some(err))
                            .await;
                    }
                }
                self.sync_snapshot();
                SessionFlow::Continue
            }
            WireMessage::FilePutStart {
                profile_id,
                transfer_id,
                rel_path,
                total_size,
                mtime_ns,
                hash,
                base_hash,
            } => {
                let (root, matcher, active, generation) = match self.profiles.get(&profile_id) {
                    Some(prof) => (
                        prof.root.clone(),
                        Arc::clone(&prof.matcher),
                        self.profile_accepts_remote(prof),
                        prof.generation,
                    ),
                    None => {
                        self.send_file_ack(
                            out_tx,
                            &profile_id,
                            &rel_path,
                            hash,
                            false,
                            Some("未找到同步工程映射".into()),
                        )
                        .await;
                        return SessionFlow::Continue;
                    }
                };
                if !active {
                    self.send_file_ack(
                        out_tx,
                        &profile_id,
                        &rel_path,
                        hash,
                        false,
                        Some("目标工程已暂停或禁用".into()),
                    )
                    .await;
                    return SessionFlow::Continue;
                }
                if matcher.is_ignored(&rel_path, false) {
                    self.send_file_ack(
                        out_tx,
                        &profile_id,
                        &rel_path,
                        hash,
                        false,
                        Some("路径被接收端忽略规则排除".into()),
                    )
                    .await;
                    return SessionFlow::Continue;
                }
                let target = match safe_join(&root, &rel_path) {
                    Ok(target) => target,
                    Err(e) => {
                        self.send_file_ack(
                            out_tx,
                            &profile_id,
                            &rel_path,
                            hash,
                            false,
                            Some(format!("非法相对路径: {}", e)),
                        )
                        .await;
                        return SessionFlow::Continue;
                    }
                };
                if target.exists() && !target.is_file() {
                    self.send_file_ack(
                        out_tx,
                        &profile_id,
                        &rel_path,
                        hash,
                        false,
                        Some(format!("目标路径已存在且不是普通文件: {}", rel_path)),
                    )
                    .await;
                    return SessionFlow::Continue;
                }
                if let Some(parent) = target.parent() {
                    if let Err(e) = fs::create_dir_all(parent) {
                        self.send_file_ack(
                            out_tx,
                            &profile_id,
                            &rel_path,
                            hash,
                            false,
                            Some(retryable_error(format!("创建目录失败: {}", e))),
                        )
                        .await;
                        return SessionFlow::Continue;
                    }
                }
                if let Some(old) = self.incoming_transfers.remove(&transfer_id) {
                    drop(old.file);
                    let _ = fs::remove_file(&old.temp_path);
                }
                let temp_path = make_temp_path(&target);
                let file = match File::create(&temp_path) {
                    Ok(file) => file,
                    Err(e) => {
                        self.send_file_ack(
                            out_tx,
                            &profile_id,
                            &rel_path,
                            hash,
                            false,
                            Some(retryable_error(format!("创建临时文件失败: {}", e))),
                        )
                        .await;
                        return SessionFlow::Continue;
                    }
                };
                self.incoming_transfers.insert(
                    transfer_id,
                    IncomingTransfer {
                        profile_id,
                        rel_path,
                        target,
                        temp_path,
                        file,
                        hasher: blake3::Hasher::new(),
                        expected_hash: hash,
                        total_size,
                        mtime_ns,
                        base_hash,
                        bytes_written: 0,
                        generation,
                    },
                );
                SessionFlow::Continue
            }
            WireMessage::FilePutChunk {
                transfer_id, data, ..
            } => {
                let mut failure: Option<(String, String, [u8; 32], String)> = None;
                let stale_gen = self
                    .incoming_transfers
                    .get(&transfer_id)
                    .is_some_and(|t| self.profile_generation(&t.profile_id) != Some(t.generation));
                if let Some(t) = self.incoming_transfers.get_mut(&transfer_id) {
                    if stale_gen {
                        failure = Some((
                            t.profile_id.clone(),
                            t.rel_path.clone(),
                            t.expected_hash,
                            "配置已变更，传输已取消".into(),
                        ));
                    } else if t.bytes_written.saturating_add(data.len() as u64) > t.total_size {
                        failure = Some((
                            t.profile_id.clone(),
                            t.rel_path.clone(),
                            t.expected_hash,
                            "分块超出声明的大文件大小".into(),
                        ));
                    } else if let Err(e) = t.file.write_all(&data) {
                        failure = Some((
                            t.profile_id.clone(),
                            t.rel_path.clone(),
                            t.expected_hash,
                            retryable_error(format!("写入临时文件失败: {}", e)),
                        ));
                    } else {
                        t.hasher.update(&data);
                        t.bytes_written += data.len() as u64;
                    }
                }
                if let Some((profile_id, rel_path, hash, err)) = failure {
                    if let Some(t) = self.incoming_transfers.remove(&transfer_id) {
                        drop(t.file);
                        let _ = fs::remove_file(&t.temp_path);
                    }
                    self.log(
                        LogLevel::Warn,
                        format!("大文件接收失败 ({}): {}", rel_path, user_error(&err)),
                    );
                    self.send_file_ack(out_tx, &profile_id, &rel_path, hash, false, Some(err))
                        .await;
                }
                SessionFlow::Continue
            }
            WireMessage::FilePutAbort { transfer_id, .. } => {
                if let Some(t) = self.incoming_transfers.remove(&transfer_id) {
                    drop(t.file);
                    let _ = fs::remove_file(&t.temp_path);
                }
                SessionFlow::Continue
            }
            WireMessage::FilePutEnd { transfer_id, .. } => {
                self.finish_incoming_transfer(transfer_id, out_tx).await;
                SessionFlow::Continue
            }
            WireMessage::FileAck {
                profile_id,
                rel_path,
                hash,
                ok,
                error,
            } => {
                self.handle_file_ack(&profile_id, &rel_path, hash, ok, error.as_deref());
                self.sync_snapshot();
                SessionFlow::Continue
            }
            WireMessage::DirCreate {
                profile_id,
                rel_path,
            } => {
                if let Some(prof) = self.profiles.get(&profile_id) {
                    if self.profile_accepts_remote(prof)
                        && !prof.matcher.is_ignored(&rel_path, true)
                    {
                        if let Ok(abs) = safe_join(&prof.root, &rel_path) {
                            let _ = fs::create_dir_all(abs);
                        }
                    }
                }
                SessionFlow::Continue
            }
            WireMessage::PathDelete {
                profile_id,
                rel_path,
                base_hash,
            } => {
                let result = self.apply_remote_delete(&profile_id, &rel_path, base_hash);
                match result {
                    Ok(_) => {
                        let _ = out_tx
                            .send(WireMessage::PathAck {
                                profile_id,
                                rel_path,
                                ok: true,
                                error: None,
                            })
                            .await;
                    }
                    Err(err) => {
                        if let Some(prof) = self.profiles.get(&profile_id) {
                            let pname = prof.name.clone();
                            self.log(
                                LogLevel::Warn,
                                format!(
                                    "[{}] 保护本地修改或删除失败，拒绝远端删除 {}: {}",
                                    pname,
                                    rel_path,
                                    user_error(&err)
                                ),
                            );
                        }
                        let _ = out_tx
                            .send(WireMessage::PathAck {
                                profile_id,
                                rel_path,
                                ok: false,
                                error: Some(err),
                            })
                            .await;
                    }
                }
                self.sync_snapshot();
                SessionFlow::Continue
            }
            WireMessage::PathAck {
                profile_id,
                rel_path,
                ok,
                error,
            } => {
                self.handle_path_ack(&profile_id, &rel_path, ok, error.as_deref());
                self.sync_snapshot();
                SessionFlow::Continue
            }
            WireMessage::SyncBarrier {
                profile_id,
                barrier_id,
            } => {
                // Acknowledge only after this side's own changes are all sent; the engine tick
                // checks local watcher/batch queues before answering.
                self.incoming_barriers.push((barrier_id, profile_id));
                SessionFlow::Continue
            }
            WireMessage::SyncBarrierAck {
                barrier_id,
                ok,
                error,
            } => {
                if let Some(barrier) = self.pending_barriers.remove(&barrier_id) {
                    let result = if ok {
                        Ok(barrier.started.elapsed().as_millis() as u64)
                    } else {
                        Err(anyhow!(
                            "{}",
                            error.unwrap_or_else(|| "对端拒绝同步屏障".into())
                        ))
                    };
                    let _ = barrier.reply.send(result);
                }
                SessionFlow::Continue
            }
            WireMessage::ReconcileRequest { profile_id } => {
                if self.role == PeerRole::Host {
                    self.start_host_reconcile(&profile_id, out_tx).await;
                }
                SessionFlow::Continue
            }
        }
    }
}

fn auth_proof_for(token: &str, nonce: u64) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(token.as_bytes());
    hasher.update(&nonce.to_le_bytes());
    *hasher.finalize().as_bytes()
}

pub(super) fn machine_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "Windows".to_string())
}
