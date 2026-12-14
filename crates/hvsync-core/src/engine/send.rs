use super::profile::SentFile;
use super::{
    RetryEntry, SendOutcome, SharedState, MAX_SEND_RETRIES, SEND_RETRY_BASE, SEND_RETRY_MAX,
};
use crate::fs_ops::{compute_blake3, metadata_mtime_ns, safe_join};
use crate::state::BaselineEntry;
use hvsync_protocol::{
    message::{
        user_error, PeerRole, WireMessage, RETRYABLE_ERROR_PREFIX, SMALL_FILE_THRESHOLD,
        STREAM_CHUNK_SIZE,
    },
    LogLevel, SyncDirection,
};
use std::fs::{self, File};
use std::io::{ErrorKind, Read};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;

impl SharedState {
    async fn send_local_path(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        out_tx: &mpsc::Sender<WireMessage>,
        check_echo: bool,
    ) -> SendOutcome {
        if self.global_paused {
            return SendOutcome::Handled;
        }
        let (root, matcher, suppressor) = {
            let Some(prof) = self.profiles.get(profile_id) else {
                return SendOutcome::Handled;
            };
            if !prof.enabled || prof.paused {
                return SendOutcome::Handled;
            }
            (
                prof.root.clone(),
                Arc::clone(&prof.matcher),
                Arc::clone(&prof.suppressor),
            )
        };
        let Ok(abs_path) = safe_join(&root, rel_path) else {
            return SendOutcome::Handled;
        };

        match fs::symlink_metadata(&abs_path) {
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // Deletion events arrive after the path is gone, so the watcher may not know
                // that it used to be a directory. Never propagate deletes for ignored paths.
                if matcher.is_ignored(rel_path, false) || matcher.is_ignored(rel_path, true) {
                    return SendOutcome::Handled;
                }
                if check_echo && suppressor.should_suppress_delete(rel_path) {
                    return SendOutcome::Handled;
                }
                let base_hash = self
                    .profiles
                    .get(profile_id)
                    .and_then(|p| p.baseline.get(rel_path))
                    .map(|b| b.hash);
                if out_tx
                    .send(WireMessage::PathDelete {
                        profile_id: profile_id.to_string(),
                        rel_path: rel_path.to_string(),
                        base_hash,
                    })
                    .await
                    .is_err()
                {
                    return SendOutcome::Retryable("发送删除消息失败：发送通道已关闭".into());
                }
                // Baseline and counters advance only when the receiver acknowledges the delete.
                SendOutcome::AwaitingAck
            }
            Err(e) => {
                // A transient access error must not be mistaken for a deletion.
                SendOutcome::Retryable(format!("读取 {} 的元数据失败: {}", rel_path, e))
            }
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return SendOutcome::Handled;
                }
                if meta.is_dir() {
                    if matcher.is_ignored(rel_path, true) {
                        return SendOutcome::Handled;
                    }
                    if out_tx
                        .send(WireMessage::DirCreate {
                            profile_id: profile_id.to_string(),
                            rel_path: rel_path.to_string(),
                        })
                        .await
                        .is_err()
                    {
                        return SendOutcome::Retryable(
                            "发送目录创建消息失败：发送通道已关闭".into(),
                        );
                    }
                    return SendOutcome::Handled;
                }
                if matcher.is_ignored(rel_path, false) {
                    return SendOutcome::Handled;
                }

                let size = meta.len();
                let mtime_ns = metadata_mtime_ns(&meta);
                let hash = match compute_blake3(&abs_path) {
                    Ok(hash) => hash,
                    Err(e) => {
                        return SendOutcome::Retryable(format!(
                            "计算 {} 的哈希失败: {}",
                            rel_path, e
                        ));
                    }
                };

                if check_echo && suppressor.should_suppress_write(rel_path, &hash) {
                    return SendOutcome::Handled;
                }

                let base_entry = self
                    .profiles
                    .get(profile_id)
                    .and_then(|p| p.baseline.get(rel_path))
                    .cloned();
                // Skip if identical to our already-synced baseline
                if check_echo {
                    if let Some(base) = &base_entry {
                        if base.hash == hash {
                            return SendOutcome::Handled;
                        }
                    }
                }
                let base_hash = base_entry.map(|b| b.hash);

                if size as usize <= SMALL_FILE_THRESHOLD {
                    let data = match fs::read(&abs_path) {
                        Ok(data) => data,
                        Err(e) => {
                            return SendOutcome::Retryable(format!(
                                "读取小文件 {} 失败: {}",
                                rel_path, e
                            ));
                        }
                    };
                    if data.len() > SMALL_FILE_THRESHOLD {
                        return SendOutcome::Retryable(format!(
                            "文件 {} 在读取期间超过小文件阈值，将改用流式传输重试",
                            rel_path
                        ));
                    }
                    let real_hash = *blake3::hash(&data).as_bytes();
                    let real_size = data.len() as u64;
                    if out_tx
                        .send(WireMessage::FilePutSmall {
                            profile_id: profile_id.to_string(),
                            rel_path: rel_path.to_string(),
                            mtime_ns,
                            hash: real_hash,
                            base_hash,
                            data,
                        })
                        .await
                        .is_err()
                    {
                        return SendOutcome::Retryable("发送小文件失败：发送通道已关闭".into());
                    }
                    if let Some(prof) = self.profiles.get_mut(profile_id) {
                        prof.sent_files.insert(
                            rel_path.to_string(),
                            SentFile {
                                size: real_size,
                                mtime_ns,
                                hash: real_hash,
                                is_large: false,
                            },
                        );
                    }
                    SendOutcome::AwaitingAck
                } else {
                    let mut file = match File::open(&abs_path) {
                        Ok(file) => file,
                        Err(e) => {
                            return SendOutcome::Retryable(format!(
                                "打开大文件 {} 失败: {}",
                                rel_path, e
                            ));
                        }
                    };
                    let transfer_id = self.next_transfer_id;
                    self.next_transfer_id += 1;

                    if out_tx
                        .send(WireMessage::FilePutStart {
                            profile_id: profile_id.to_string(),
                            transfer_id,
                            rel_path: rel_path.to_string(),
                            total_size: size,
                            mtime_ns,
                            hash,
                            base_hash,
                        })
                        .await
                        .is_err()
                    {
                        return SendOutcome::Retryable(
                            "发送大文件起始消息失败：发送通道已关闭".into(),
                        );
                    }
                    if let Some(prof) = self.profiles.get_mut(profile_id) {
                        prof.sent_files.insert(
                            rel_path.to_string(),
                            SentFile {
                                size,
                                mtime_ns,
                                hash,
                                is_large: true,
                            },
                        );
                    }

                    let mut buf = vec![0u8; STREAM_CHUNK_SIZE];
                    let mut offset = 0u64;
                    loop {
                        match file.read(&mut buf) {
                            Ok(0) => break,
                            Ok(n) => {
                                let chunk = buf[..n].to_vec();
                                if out_tx
                                    .send(WireMessage::FilePutChunk {
                                        profile_id: profile_id.to_string(),
                                        transfer_id,
                                        offset,
                                        data: chunk,
                                    })
                                    .await
                                    .is_err()
                                {
                                    let _ = out_tx
                                        .send(WireMessage::FilePutAbort {
                                            profile_id: profile_id.to_string(),
                                            transfer_id,
                                        })
                                        .await;
                                    if let Some(prof) = self.profiles.get_mut(profile_id) {
                                        if prof
                                            .sent_files
                                            .get(rel_path)
                                            .is_some_and(|sent| sent.hash == hash)
                                        {
                                            prof.sent_files.remove(rel_path);
                                        }
                                    }
                                    return SendOutcome::Retryable(
                                        "发送大文件分块失败：发送通道已关闭".into(),
                                    );
                                }
                                offset += n as u64;
                            }
                            Err(e) => {
                                let _ = out_tx
                                    .send(WireMessage::FilePutAbort {
                                        profile_id: profile_id.to_string(),
                                        transfer_id,
                                    })
                                    .await;
                                if let Some(prof) = self.profiles.get_mut(profile_id) {
                                    if prof
                                        .sent_files
                                        .get(rel_path)
                                        .is_some_and(|sent| sent.hash == hash)
                                    {
                                        prof.sent_files.remove(rel_path);
                                    }
                                }
                                return SendOutcome::Retryable(format!(
                                    "读取大文件 {} 失败: {}",
                                    rel_path, e
                                ));
                            }
                        }
                    }
                    if offset != size {
                        let _ = out_tx
                            .send(WireMessage::FilePutAbort {
                                profile_id: profile_id.to_string(),
                                transfer_id,
                            })
                            .await;
                        if let Some(prof) = self.profiles.get_mut(profile_id) {
                            if prof
                                .sent_files
                                .get(rel_path)
                                .is_some_and(|sent| sent.hash == hash)
                            {
                                prof.sent_files.remove(rel_path);
                            }
                        }
                        return SendOutcome::Retryable(format!(
                            "大文件 {} 在传输期间发生变化 (期望 {} 字节, 实际 {})",
                            rel_path, size, offset
                        ));
                    }
                    if out_tx
                        .send(WireMessage::FilePutEnd {
                            profile_id: profile_id.to_string(),
                            transfer_id,
                        })
                        .await
                        .is_err()
                    {
                        if let Some(prof) = self.profiles.get_mut(profile_id) {
                            if prof
                                .sent_files
                                .get(rel_path)
                                .is_some_and(|sent| sent.hash == hash)
                            {
                                prof.sent_files.remove(rel_path);
                            }
                        }
                        return SendOutcome::Retryable(
                            "发送大文件结束消息失败：发送通道已关闭".into(),
                        );
                    }
                    SendOutcome::AwaitingAck
                }
            }
        }
    }

    /// Send a local path and feed transient failures into the retry queue. A retry entry stays
    /// in place across dispatch (`due = None`) so its attempt count survives until the peer's
    /// ack; only a success ack, a no-op, or a permanent rejection clears it. If a forced retry
    /// (`check_echo == false`) is already pending for this path, a subsequent watcher-triggered
    /// call (`check_echo == true`) inherits `check_echo == false` so baseline or echo suppression
    /// cannot drop the forced resend.
    pub(super) async fn send_tracked(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        out_tx: &mpsc::Sender<WireMessage>,
        check_echo: bool,
    ) {
        let key = (profile_id.to_string(), rel_path.to_string());
        let effective_check_echo = self
            .retries
            .get(&key)
            .map(|r| r.check_echo && check_echo)
            .unwrap_or(check_echo);
        match self
            .send_local_path(profile_id, rel_path, out_tx, effective_check_echo)
            .await
        {
            SendOutcome::AwaitingAck => {
                if let Some(entry) = self.retries.get_mut(&key) {
                    entry.due = None;
                }
            }
            SendOutcome::Handled => {
                self.retries.remove(&key);
            }
            SendOutcome::Retryable(error) => {
                self.log(
                    LogLevel::Warn,
                    format!("发送 {} 失败，稍后重试: {}", rel_path, error),
                );
                self.schedule_retry(profile_id, rel_path, effective_check_echo, &error);
            }
        }
    }

    fn schedule_retry(&mut self, profile_id: &str, rel_path: &str, check_echo: bool, error: &str) {
        let key = (profile_id.to_string(), rel_path.to_string());
        let (previous, merged_check_echo) = self
            .retries
            .get(&key)
            .map(|r| (r.attempts, r.check_echo && check_echo))
            .unwrap_or((0, check_echo));
        if previous >= MAX_SEND_RETRIES {
            self.retries.remove(&key);
            self.log(
                LogLevel::Error,
                format!(
                    "路径 {} 连续同步失败 {} 次，已放弃自动重试（下一次对账会再次尝试）: {}",
                    rel_path,
                    previous,
                    user_error(error)
                ),
            );
            return;
        }
        let attempts = previous + 1;
        let shift = (attempts - 1).min(10);
        let delay = SEND_RETRY_BASE
            .saturating_mul(1u32 << shift)
            .min(SEND_RETRY_MAX);
        self.retries.insert(
            key,
            RetryEntry {
                attempts,
                due: Some(Instant::now() + delay),
                check_echo: merged_check_echo,
            },
        );
    }

    /// Retry local send failures whose backoff has elapsed. Called from the engine tick only while
    /// the session is data-ready.
    pub(super) async fn run_due_retries(&mut self, out_tx: &mpsc::Sender<WireMessage>) {
        let now = Instant::now();
        let keys: Vec<(String, String)> = self
            .retries
            .iter()
            .filter(|(_, entry)| entry.due.is_some_and(|due| due <= now))
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            if !self.profiles.contains_key(&key.0) {
                self.retries.remove(&key);
                continue;
            }
            // A dispatched attempt waits for the peer's ack instead of being retried on a timer.
            let check_echo = match self.retries.get_mut(&key) {
                Some(entry) => {
                    entry.due = None;
                    entry.check_echo
                }
                None => continue,
            };
            self.send_tracked(&key.0, &key.1, out_tx, check_echo).await;
        }
    }

    /// Clear a retry entry only when this ack answers the in-flight attempt (`due = None`). A
    /// scheduled retry (`due = Some`) may belong to a newer local modification and must survive
    /// an ack for the previous version.
    fn clear_inflight_retry(&mut self, profile_id: &str, rel_path: &str) {
        let key = (profile_id.to_string(), rel_path.to_string());
        if self
            .retries
            .get(&key)
            .is_some_and(|entry| entry.due.is_none())
        {
            self.retries.remove(&key);
        }
    }

    pub(super) fn handle_file_ack(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        hash: [u8; 32],
        ok: bool,
        error: Option<&str>,
    ) {
        let (pname, direction, sent) = {
            let Some(prof) = self.profiles.get(profile_id) else {
                return;
            };
            let Some(sent) = prof.sent_files.get(rel_path).copied() else {
                // An ack for a transfer that is no longer tracked (or for an older send of the
                // same path) must not move the baseline or counters.
                return;
            };
            if sent.hash != hash {
                return;
            }
            (
                prof.name.clone(),
                match self.role {
                    PeerRole::Host => SyncDirection::HostToGuest,
                    PeerRole::Guest => SyncDirection::GuestToHost,
                },
                sent,
            )
        };

        if !ok {
            if let Some(prof) = self.profiles.get_mut(profile_id) {
                if prof
                    .sent_files
                    .get(rel_path)
                    .is_some_and(|pending| pending.hash == hash)
                {
                    prof.sent_files.remove(rel_path);
                }
            }
            let reason = error.unwrap_or("未知错误");
            self.log(
                LogLevel::Warn,
                format!(
                    "[{}] 对端拒绝接收 {}: {}",
                    pname,
                    rel_path,
                    user_error(reason)
                ),
            );
            if reason.starts_with(RETRYABLE_ERROR_PREFIX) {
                self.schedule_retry(profile_id, rel_path, false, reason);
            } else {
                // Permanent rejection, or a conflict the receiver already pushed back: drop any
                // in-flight retry, but keep one scheduled for a newer version.
                self.clear_inflight_retry(profile_id, rel_path);
            }
            return;
        }

        // Advance the baseline only when the local file still holds the acknowledged content.
        if let Some(prof) = self.profiles.get_mut(profile_id) {
            if let Ok(abs) = safe_join(&prof.root, rel_path) {
                if let Ok(meta) = fs::metadata(&abs) {
                    if meta.is_file() {
                        let mtime_ns = metadata_mtime_ns(&meta);
                        // Fast path: the file is untouched since we sent it.
                        if sent.size == meta.len() && sent.mtime_ns == mtime_ns {
                            prof.baseline.upsert(
                                rel_path.to_string(),
                                BaselineEntry {
                                    size: sent.size,
                                    mtime_ns,
                                    hash,
                                },
                            );
                        } else if compute_blake3(&abs).ok() == Some(hash) {
                            prof.baseline.upsert(
                                rel_path.to_string(),
                                BaselineEntry {
                                    size: meta.len(),
                                    mtime_ns,
                                    hash,
                                },
                            );
                        }
                    }
                }
            }
            if prof
                .sent_files
                .get(rel_path)
                .is_some_and(|pending| pending.hash == hash)
            {
                prof.sent_files.remove(rel_path);
            }
            prof.files_synced += 1;
            prof.bytes_synced += sent.size;
        }
        self.clear_inflight_retry(profile_id, rel_path);
        self.record_activity(
            profile_id,
            &pname,
            rel_path,
            direction,
            if sent.is_large {
                "大文件同步"
            } else {
                "同步"
            },
            sent.size,
        );
    }

    pub(super) fn handle_path_ack(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        ok: bool,
        error: Option<&str>,
    ) {
        let (pname, direction) = {
            let Some(prof) = self.profiles.get(profile_id) else {
                return;
            };
            (
                prof.name.clone(),
                match self.role {
                    PeerRole::Host => SyncDirection::HostToGuest,
                    PeerRole::Guest => SyncDirection::GuestToHost,
                },
            )
        };
        if !ok {
            let reason = error.unwrap_or("未知错误");
            self.log(
                LogLevel::Warn,
                format!(
                    "[{}] 对端拒绝删除 {}: {}",
                    pname,
                    rel_path,
                    user_error(reason)
                ),
            );
            if reason.starts_with(RETRYABLE_ERROR_PREFIX) {
                self.schedule_retry(profile_id, rel_path, false, reason);
            } else {
                self.clear_inflight_retry(profile_id, rel_path);
            }
            return;
        }
        self.clear_inflight_retry(profile_id, rel_path);
        let still_absent = self
            .profiles
            .get(profile_id)
            .and_then(|prof| safe_join(&prof.root, rel_path).ok())
            .is_some_and(|target| !target.exists());
        if still_absent {
            if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.baseline.remove(rel_path);
                prof.baseline.remove_prefix(rel_path);
                prof.files_synced += 1;
            }
            self.record_activity(profile_id, &pname, rel_path, direction, "删除", 0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hvsync_protocol::config::AppConfig;
    use hvsync_protocol::retryable_error;
    use hvsync_protocol::snapshot::EngineSnapshot;
    use std::path::PathBuf;
    use std::sync::RwLock;

    #[test]
    fn schedule_retry_preserves_forced_send_semantics() {
        let mut state = SharedState::new(
            PeerRole::Host,
            AppConfig::default(),
            PathBuf::new(),
            Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Host))),
            Arc::new(RwLock::new(None)),
        );
        state.schedule_retry("p1", "a.txt", false, "locked");
        assert!(!state.retries[&("p1".into(), "a.txt".into())].check_echo);

        // A subsequent watcher-triggered retry (check_echo=true) must not downgrade a forced push.
        state.schedule_retry("p1", "a.txt", true, "still locked");
        assert!(!state.retries[&("p1".into(), "a.txt".into())].check_echo);
        assert_eq!(state.retries[&("p1".into(), "a.txt".into())].attempts, 2);
    }

    #[tokio::test]
    async fn send_tracked_and_run_due_retries_preserve_forced_send_when_matching_baseline() {
        use crate::engine::profile::ActiveProfile;
        use crate::engine::PeerMount;
        use crate::fs_ops::EchoSuppressor;
        use crate::ignore_rules::IgnoreMatcher;
        use crate::state::BaselineIndex;
        use std::collections::HashMap;
        use std::time::Duration;

        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("same.txt");
        fs::write(&file, b"payload").unwrap();
        let hash = compute_blake3(&file).unwrap();

        let mut state = SharedState::new(
            PeerRole::Host,
            AppConfig::default(),
            PathBuf::new(),
            Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Host))),
            Arc::new(RwLock::new(None)),
        );
        let mut baseline = BaselineIndex::default();
        baseline.upsert(
            "same.txt".into(),
            BaselineEntry {
                size: 7,
                mtime_ns: 0,
                hash,
            },
        );
        state.profiles.insert(
            "p1".into(),
            ActiveProfile {
                id: "p1".into(),
                name: "p1".into(),
                root: tmp.path().to_path_buf(),
                enabled: true,
                paused: false,
                debounce_ms: 40,
                matcher: Arc::new(IgnoreMatcher::build(&[], &[]).unwrap()),
                suppressor: Arc::new(EchoSuppressor::default()),
                baseline,
                baseline_fingerprint: String::new(),
                state_path: PathBuf::new(),
                watcher: None,
                state_label: "就绪".into(),
                files_synced: 0,
                bytes_synced: 0,
                conflicts: 0,
                reconcile_queued: false,
                generation: 1,
                peer_mount: PeerMount::Mounted,
                sent_files: HashMap::new(),
            },
        );

        let (out_tx, mut out_rx) = mpsc::channel(8);

        // 1. A watcher event (check_echo=true) arriving while a forced retry (check_echo=false)
        // is pending must inherit check_echo=false and actually send the file despite matching
        // the local baseline.
        state.schedule_retry("p1", "same.txt", false, "locked");
        state.send_tracked("p1", "same.txt", &out_tx, true).await;
        match out_rx.try_recv() {
            Ok(WireMessage::FilePutSmall { rel_path, .. }) => assert_eq!(rel_path, "same.txt"),
            other => panic!("expected forced FilePutSmall, got {other:?}"),
        }
        let entry = &state.retries[&("p1".into(), "same.txt".into())];
        assert_eq!(entry.attempts, 1);
        assert!(
            entry.due.is_none(),
            "a dispatched attempt waits for its ack"
        );

        // 2. `run_due_retries` itself must preserve check_echo=false when the backoff expires.
        state.schedule_retry("p1", "same.txt", false, "locked");
        state
            .retries
            .get_mut(&("p1".into(), "same.txt".into()))
            .unwrap()
            .due = Some(Instant::now() - Duration::from_secs(1));
        state.run_due_retries(&out_tx).await;
        match out_rx.try_recv() {
            Ok(WireMessage::FilePutSmall { rel_path, .. }) => assert_eq!(rel_path, "same.txt"),
            other => panic!("expected retried FilePutSmall, got {other:?}"),
        }
        let entry = &state.retries[&("p1".into(), "same.txt".into())];
        assert_eq!(entry.attempts, 2);
        assert!(
            entry.due.is_none(),
            "a dispatched attempt waits for its ack"
        );
    }

    #[test]
    fn rejected_transfer_is_retried_but_superseded_conflict_is_not() {
        use crate::engine::profile::ActiveProfile;
        use crate::engine::PeerMount;
        use crate::fs_ops::EchoSuppressor;
        use crate::ignore_rules::IgnoreMatcher;
        use crate::state::BaselineIndex;
        use std::collections::HashMap;
        use std::path::PathBuf;

        let tmp = tempfile::tempdir().unwrap();
        let hash = [7u8; 32];
        let mut state = SharedState::new(
            PeerRole::Host,
            AppConfig::default(),
            PathBuf::new(),
            Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Host))),
            Arc::new(RwLock::new(None)),
        );
        state.profiles.insert(
            "p1".into(),
            ActiveProfile {
                id: "p1".into(),
                name: "p1".into(),
                root: tmp.path().to_path_buf(),
                enabled: true,
                paused: false,
                debounce_ms: 40,
                matcher: Arc::new(IgnoreMatcher::build(&[], &[]).unwrap()),
                suppressor: Arc::new(EchoSuppressor::default()),
                baseline: BaselineIndex::default(),
                baseline_fingerprint: String::new(),
                state_path: PathBuf::new(),
                watcher: None,
                state_label: "就绪".into(),
                files_synced: 0,
                bytes_synced: 0,
                conflicts: 0,
                reconcile_queued: false,
                generation: 1,
                peer_mount: PeerMount::Mounted,
                sent_files: HashMap::new(),
            },
        );
        let sent = SentFile {
            size: 1,
            mtime_ns: 0,
            hash,
            is_large: false,
        };

        state
            .profiles
            .get_mut("p1")
            .unwrap()
            .sent_files
            .insert("a.txt".into(), sent);
        state.handle_file_ack(
            "p1",
            "a.txt",
            hash,
            false,
            Some(&retryable_error("落盘大文件 a.txt 失败: locked")),
        );
        let retry = state
            .retries
            .get(&("p1".into(), "a.txt".into()))
            .expect("a transient rejection must schedule a resend");
        assert!(
            !retry.check_echo,
            "the resend must bypass baseline/echo suppression"
        );
        let key = ("p1".to_string(), "a.txt".to_string());

        // A stale success ack for the old version must not cancel a retry scheduled for a newer
        // local modification.
        state
            .profiles
            .get_mut("p1")
            .unwrap()
            .sent_files
            .insert("a.txt".into(), sent);
        state.handle_file_ack("p1", "a.txt", hash, true, None);
        assert_eq!(
            state.retries[&key].attempts, 1,
            "the scheduled retry must survive the old version's success ack"
        );
        assert!(
            state.retries[&key].due.is_some(),
            "the scheduled retry must stay due"
        );

        // Once this retry is the in-flight attempt, a conflict pushback clears it.
        state.retries.get_mut(&key).unwrap().due = None;

        state
            .profiles
            .get_mut("p1")
            .unwrap()
            .sent_files
            .insert("a.txt".into(), sent);
        state.handle_file_ack("p1", "a.txt", hash, false, Some("冲突：接收端本地版本较新"));
        assert!(
            !state.retries.contains_key(&key),
            "a conflict pushback must not schedule another resend"
        );

        // Same for a permanent rejection of the in-flight attempt.
        state.schedule_retry("p1", "a.txt", false, "locked");
        state.retries.get_mut(&key).unwrap().due = None;
        state
            .profiles
            .get_mut("p1")
            .unwrap()
            .sent_files
            .insert("a.txt".into(), sent);
        state.handle_file_ack(
            "p1",
            "a.txt",
            hash,
            false,
            Some("路径被接收端忽略规则排除: a.txt"),
        );
        assert!(
            !state.retries.contains_key(&key),
            "a permanent rejection must not be retried"
        );
    }

    #[tokio::test]
    async fn retryable_rejections_back_off_and_stop_after_max_attempts() {
        use crate::engine::profile::ActiveProfile;
        use crate::engine::PeerMount;
        use crate::fs_ops::EchoSuppressor;
        use crate::ignore_rules::IgnoreMatcher;
        use crate::state::BaselineIndex;
        use std::collections::HashMap;
        use std::time::Duration;

        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("a.txt"), b"payload").unwrap();
        let hash = compute_blake3(&tmp.path().join("a.txt")).unwrap();
        let mut state = SharedState::new(
            PeerRole::Host,
            AppConfig::default(),
            PathBuf::new(),
            Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Host))),
            Arc::new(RwLock::new(None)),
        );
        state.profiles.insert(
            "p1".into(),
            ActiveProfile {
                id: "p1".into(),
                name: "p1".into(),
                root: tmp.path().to_path_buf(),
                enabled: true,
                paused: false,
                debounce_ms: 40,
                matcher: Arc::new(IgnoreMatcher::build(&[], &[]).unwrap()),
                suppressor: Arc::new(EchoSuppressor::default()),
                baseline: BaselineIndex::default(),
                baseline_fingerprint: String::new(),
                state_path: PathBuf::new(),
                watcher: None,
                state_label: "就绪".into(),
                files_synced: 0,
                bytes_synced: 0,
                conflicts: 0,
                reconcile_queued: false,
                generation: 1,
                peer_mount: PeerMount::Mounted,
                sent_files: HashMap::new(),
            },
        );
        let (out_tx, mut out_rx) = mpsc::channel(8);
        let key = ("p1".to_string(), "a.txt".to_string());

        state.send_tracked("p1", "a.txt", &out_tx, false).await;
        assert!(matches!(
            out_rx.try_recv(),
            Ok(WireMessage::FilePutSmall { .. })
        ));
        state.handle_file_ack(
            "p1",
            "a.txt",
            hash,
            false,
            Some(&retryable_error("落盘失败: locked")),
        );
        assert_eq!(state.retries[&key].attempts, 1);

        for expected_attempts in 2..=MAX_SEND_RETRIES {
            let entry = state.retries.get_mut(&key).expect("retry entry stays");
            assert_eq!(entry.attempts, expected_attempts - 1);
            entry.due = Some(Instant::now() - Duration::from_secs(1));
            state.run_due_retries(&out_tx).await;
            assert!(matches!(
                out_rx.try_recv(),
                Ok(WireMessage::FilePutSmall { .. })
            ));
            let entry = state
                .retries
                .get(&key)
                .expect("the in-flight attempt stays tracked");
            assert_eq!(
                entry.attempts,
                expected_attempts - 1,
                "dispatch must not reset the attempt count"
            );
            assert!(entry.due.is_none(), "the in-flight attempt must not be due");
            state.handle_file_ack(
                "p1",
                "a.txt",
                hash,
                false,
                Some(&retryable_error("落盘失败: locked")),
            );
            assert_eq!(state.retries[&key].attempts, expected_attempts);
        }

        // The sixth retry fails too: the queue gives up instead of looping forever.
        state.retries.get_mut(&key).unwrap().due = Some(Instant::now() - Duration::from_secs(1));
        state.run_due_retries(&out_tx).await;
        assert!(matches!(
            out_rx.try_recv(),
            Ok(WireMessage::FilePutSmall { .. })
        ));
        state.handle_file_ack(
            "p1",
            "a.txt",
            hash,
            false,
            Some(&retryable_error("落盘失败: locked")),
        );
        assert!(!state.retries.contains_key(&key));
        assert!(
            state
                .snapshot
                .read()
                .unwrap()
                .logs
                .iter()
                .any(|l| l.message.contains("已放弃自动重试")),
            "giving up must leave an error log"
        );
    }

    #[tokio::test]
    async fn rejected_transient_delete_is_retried_and_cleared_on_ack() {
        use crate::engine::profile::ActiveProfile;
        use crate::engine::PeerMount;
        use crate::fs_ops::EchoSuppressor;
        use crate::ignore_rules::IgnoreMatcher;
        use crate::state::BaselineIndex;
        use std::collections::HashMap;
        use std::time::Duration;

        let tmp = tempfile::tempdir().unwrap();
        let mut state = SharedState::new(
            PeerRole::Host,
            AppConfig::default(),
            PathBuf::new(),
            Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Host))),
            Arc::new(RwLock::new(None)),
        );
        state.profiles.insert(
            "p1".into(),
            ActiveProfile {
                id: "p1".into(),
                name: "p1".into(),
                root: tmp.path().to_path_buf(),
                enabled: true,
                paused: false,
                debounce_ms: 40,
                matcher: Arc::new(IgnoreMatcher::build(&[], &[]).unwrap()),
                suppressor: Arc::new(EchoSuppressor::default()),
                baseline: BaselineIndex::default(),
                baseline_fingerprint: String::new(),
                state_path: PathBuf::new(),
                watcher: None,
                state_label: "就绪".into(),
                files_synced: 0,
                bytes_synced: 0,
                conflicts: 0,
                reconcile_queued: false,
                generation: 1,
                peer_mount: PeerMount::Mounted,
                sent_files: HashMap::new(),
            },
        );
        let (out_tx, mut out_rx) = mpsc::channel(8);
        let key = ("p1".to_string(), "gone.txt".to_string());

        state.send_tracked("p1", "gone.txt", &out_tx, true).await;
        assert!(matches!(
            out_rx.try_recv(),
            Ok(WireMessage::PathDelete { .. })
        ));
        state.handle_path_ack(
            "p1",
            "gone.txt",
            false,
            Some(&retryable_error("删除 gone.txt 失败: locked")),
        );
        assert_eq!(state.retries[&key].attempts, 1);

        state.retries.get_mut(&key).unwrap().due = Some(Instant::now() - Duration::from_secs(1));
        state.run_due_retries(&out_tx).await;
        assert!(matches!(
            out_rx.try_recv(),
            Ok(WireMessage::PathDelete { .. })
        ));
        state.handle_path_ack("p1", "gone.txt", true, None);
        assert!(
            !state.retries.contains_key(&key),
            "a successful delete ack clears the retry entry"
        );
    }
}
