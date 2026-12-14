use crate::fs_ops::{
    atomic_write_bytes, commit_temp_file, compute_blake3, make_temp_path, metadata_mtime_ns,
    read_file_retry, safe_delete_path, safe_join, save_conflict_copy, scan_directory,
    EchoSuppressor,
};
use crate::ignore_rules::IgnoreMatcher;
use crate::ipc::spawn_ipc_server;
use crate::state::{BaselineEntry, BaselineIndex};
use crate::watcher::{ProfileWatcher, WatchBatch};
use anyhow::{anyhow, Result};
use chrono::Local;
use hvsync_protocol::{
    config::{AppConfig, GuestProfileSpec, ProfileConfig, PROTOCOL_VERSION},
    framing::{read_message, write_message},
    message::{
        FileMeta, IpcRequest, IpcResponse, PeerRole, ProfileRuntimeStatus, WireMessage,
        SMALL_FILE_THRESHOLD, STREAM_CHUNK_SIZE,
    },
    snapshot::{
        EngineSnapshot, MAX_ACTIVITY_ENTRIES, MAX_CONFLICT_ENTRIES, MAX_LOG_ENTRIES,
    },
    transport::{TransportListener, TransportStream},
    ActivityEntry, ConflictRecord, LogEntry, LogLevel, SyncDirection,
};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, Clone)]
pub enum EngineEvent {
    Updated,
}

enum ControlCommand {
    ReloadConfig(AppConfig),
    SetGlobalPaused(bool),
    SetProfilePaused { profile_id: String, paused: bool },
    TriggerReconcile { profile_id: String },
    ClearConflicts { profile_id: Option<String> },
    WaitSynced {
        profile: Option<String>,
        timeout: Duration,
        reply: oneshot::Sender<Result<u64>>,
    },
    Shutdown,
}

fn push_log(snap: &mut EngineSnapshot, level: LogLevel, message: impl Into<String>) {
    let entry = LogEntry {
        timestamp: Local::now().format("%H:%M:%S").to_string(),
        level,
        message: message.into(),
    };
    if snap.logs.len() >= MAX_LOG_ENTRIES {
        snap.logs.pop_front();
    }
    snap.logs.push_back(entry);
}

fn push_activity(snap: &mut EngineSnapshot, entry: ActivityEntry) {
    if snap.activities.len() >= MAX_ACTIVITY_ENTRIES {
        snap.activities.pop_front();
    }
    snap.activities.push_back(entry);
}

fn push_conflict(snap: &mut EngineSnapshot, rec: ConflictRecord) {
    if snap.conflicts.len() >= MAX_CONFLICT_ENTRIES {
        snap.conflicts.remove(0);
    }
    snap.conflicts.push(rec);
}

/// Handle used by GUI / CLI / tests to inspect state and control the running engine.
#[derive(Clone)]
pub struct SyncHandle {
    cmd_tx: mpsc::UnboundedSender<ControlCommand>,
    snapshot: Arc<RwLock<EngineSnapshot>>,
    repaint_cb: Arc<RwLock<Option<Arc<dyn Fn() + Send + Sync>>>>,
}

impl SyncHandle {
    pub fn snapshot(&self) -> EngineSnapshot {
        self.snapshot.read().unwrap().clone()
    }

    pub fn set_repaint_callback<F: Fn() + Send + Sync + 'static>(&self, cb: F) {
        *self.repaint_cb.write().unwrap() = Some(Arc::new(cb));
    }

    pub fn reload_config(&self, cfg: AppConfig) {
        let _ = self.cmd_tx.send(ControlCommand::ReloadConfig(cfg));
    }

    pub fn set_global_paused(&self, paused: bool) {
        let _ = self.cmd_tx.send(ControlCommand::SetGlobalPaused(paused));
    }

    pub fn set_profile_paused(&self, profile_id: String, paused: bool) {
        let _ = self.cmd_tx.send(ControlCommand::SetProfilePaused { profile_id, paused });
    }

    pub fn trigger_reconcile(&self, profile_id: String) {
        let _ = self.cmd_tx.send(ControlCommand::TriggerReconcile { profile_id });
    }

    pub fn clear_conflicts(&self, profile_id: Option<String>) {
        let _ = self.cmd_tx.send(ControlCommand::ClearConflicts { profile_id });
    }

    pub async fn wait_synced(&self, profile: Option<String>, timeout: Duration) -> Result<u64> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ControlCommand::WaitSynced {
                profile,
                timeout,
                reply: tx,
            })
            .map_err(|_| anyhow!("同步引擎已停止"))?;
        rx.await.map_err(|_| anyhow!("等待同步响应通道已关闭"))?
    }

    pub fn shutdown(&self) {
        let _ = self.cmd_tx.send(ControlCommand::Shutdown);
    }

    pub fn ipc_status(&self) -> IpcResponse {
        let snap = self.snapshot();
        IpcResponse::Status {
            role: snap.role,
            connected: snap.connected,
            transport_label: snap.transport_label,
            peer_name: snap.peer_name,
            profiles: snap.profiles,
        }
    }
}

/// Running sync engine (Host or Guest): a control/inspection handle plus its tokio task.
pub struct EngineRuntime {
    pub handle: SyncHandle,
    pub task: tokio::task::JoinHandle<()>,
}

/// Answer one local IPC request (`hvsync status` / `wait` / monitor window) against a running engine.
pub async fn handle_ipc_request(handle: SyncHandle, req: IpcRequest) -> IpcResponse {
    match req {
        IpcRequest::Status => handle.ipc_status(),
        IpcRequest::Snapshot => IpcResponse::Snapshot(Box::new(handle.snapshot())),
        IpcRequest::Wait {
            profile,
            timeout_ms,
        } => match handle
            .wait_synced(profile, Duration::from_millis(timeout_ms))
            .await
        {
            Ok(elapsed_ms) => IpcResponse::WaitOk { elapsed_ms },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
    }
}

struct ActiveProfile {
    id: String,
    name: String,
    root: PathBuf,
    enabled: bool,
    paused: bool,
    debounce_ms: u64,
    matcher: Arc<IgnoreMatcher>,
    suppressor: Arc<EchoSuppressor>,
    baseline: BaselineIndex,
    state_path: PathBuf,
    watcher: Option<ProfileWatcher>,
    state_label: String,
    files_synced: u64,
    bytes_synced: u64,
    conflicts: usize,
    reconciling: bool,
}

impl ActiveProfile {
    fn from_host_cfg(
        cfg: &ProfileConfig,
        state_dir: &Path,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
        previously_paused: bool,
    ) -> Result<Self> {
        let matcher = Arc::new(IgnoreMatcher::build(&cfg.presets, &cfg.custom_ignores)?);
        let root = PathBuf::from(&cfg.host_path);
        let state_path = BaselineIndex::state_file_path(state_dir, "host", &cfg.id);
        let baseline = BaselineIndex::load(&state_path);
        let mut active = Self {
            id: cfg.id.clone(),
            name: cfg.name.clone(),
            root,
            enabled: cfg.enabled,
            paused: previously_paused,
            debounce_ms: cfg.debounce_ms,
            matcher,
            suppressor: Arc::new(EchoSuppressor::default()),
            baseline,
            state_path,
            watcher: None,
            state_label: if cfg.enabled { "就绪".into() } else { "已禁用".into() },
            files_synced: 0,
            bytes_synced: 0,
            conflicts: 0,
            reconciling: false,
        };
        if active.enabled && !active.paused {
            active.ensure_watcher(batch_tx);
        }
        Ok(active)
    }

    fn from_guest_spec(
        spec: &GuestProfileSpec,
        state_dir: &Path,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
    ) -> Result<Self> {
        let matcher = Arc::new(IgnoreMatcher::build(&spec.presets, &spec.custom_ignores)?);
        let root = PathBuf::from(&spec.guest_path);
        if spec.enabled && !root.exists() {
            fs::create_dir_all(&root)?;
        }
        let state_path = BaselineIndex::state_file_path(state_dir, "guest", &spec.id);
        let baseline = BaselineIndex::load(&state_path);
        let mut active = Self {
            id: spec.id.clone(),
            name: spec.name.clone(),
            root,
            enabled: spec.enabled,
            paused: false,
            debounce_ms: spec.debounce_ms,
            matcher,
            suppressor: Arc::new(EchoSuppressor::default()),
            baseline,
            state_path,
            watcher: None,
            state_label: if spec.enabled { "就绪".into() } else { "已禁用".into() },
            files_synced: 0,
            bytes_synced: 0,
            conflicts: 0,
            reconciling: false,
        };
        if active.enabled {
            active.ensure_watcher(batch_tx);
        }
        Ok(active)
    }

    fn ensure_watcher(&mut self, batch_tx: &mpsc::UnboundedSender<WatchBatch>) {
        if self.watcher.is_some() || !self.enabled || self.paused {
            return;
        }
        if !self.root.exists() {
            self.state_label = "目录不存在".into();
            return;
        }
        match ProfileWatcher::start(
            self.id.clone(),
            self.root.clone(),
            Arc::clone(&self.matcher),
            self.debounce_ms,
            batch_tx.clone(),
        ) {
            Ok(w) => {
                self.watcher = Some(w);
                self.state_label = "监听中".into();
            }
            Err(e) => {
                self.state_label = format!("监听失败: {}", e);
            }
        }
    }

    fn stop_watcher(&mut self) {
        self.watcher = None;
    }

    fn pending_events(&self) -> usize {
        self.watcher.as_ref().map(|w| w.pending_count()).unwrap_or(0)
    }

    fn runtime_status(&self) -> ProfileRuntimeStatus {
        ProfileRuntimeStatus {
            id: self.id.clone(),
            name: self.name.clone(),
            local_path: self.root.display().to_string(),
            enabled: self.enabled,
            paused: self.paused,
            state: if !self.enabled {
                "已禁用".into()
            } else if self.paused {
                "已暂停".into()
            } else if self.reconciling {
                "对账中...".into()
            } else {
                self.state_label.clone()
            },
            pending_events: self.pending_events(),
            files_synced: self.files_synced,
            bytes_synced: self.bytes_synced,
            conflicts: self.conflicts,
        }
    }

    fn save_baseline(&self) {
        let _ = self.baseline.save(&self.state_path);
    }
}

struct IncomingTransfer {
    profile_id: String,
    rel_path: String,
    temp_path: PathBuf,
    file: File,
    hasher: blake3::Hasher,
    expected_hash: [u8; 32],
    mtime_ns: i64,
    base_hash: Option<[u8; 32]>,
    bytes_written: u64,
}

struct PendingReconcile {
    host_map: HashMap<String, FileMeta>,
    guest_map: HashMap<String, FileMeta>,
    host_hashes: HashMap<String, [u8; 32]>,
}

struct SharedState {
    role: PeerRole,
    state_dir: PathBuf,
    snapshot: Arc<RwLock<EngineSnapshot>>,
    repaint_cb: Arc<RwLock<Option<Arc<dyn Fn() + Send + Sync>>>>,
    profiles: HashMap<String, ActiveProfile>,
    profile_order: Vec<String>,
    config: AppConfig,
    global_paused: bool,
    tx_counter: Arc<AtomicU64>,
    rx_counter: Arc<AtomicU64>,
    next_transfer_id: u64,
    next_barrier_id: u64,
    incoming_transfers: HashMap<u64, IncomingTransfer>,
    pending_reconciles: HashMap<String, PendingReconcile>,
    pending_barriers: HashMap<u64, (Instant, oneshot::Sender<Result<u64>>)>,
}

impl SharedState {
    fn new(
        role: PeerRole,
        config: AppConfig,
        state_dir: PathBuf,
        snapshot: Arc<RwLock<EngineSnapshot>>,
        repaint_cb: Arc<RwLock<Option<Arc<dyn Fn() + Send + Sync>>>>,
    ) -> Self {
        Self {
            role,
            state_dir,
            snapshot,
            repaint_cb,
            profiles: HashMap::new(),
            profile_order: Vec::new(),
            config,
            global_paused: false,
            tx_counter: Arc::new(AtomicU64::new(0)),
            rx_counter: Arc::new(AtomicU64::new(0)),
            next_transfer_id: 1,
            next_barrier_id: 1,
            incoming_transfers: HashMap::new(),
            pending_reconciles: HashMap::new(),
            pending_barriers: HashMap::new(),
        }
    }

    fn notify_ui(&self) {
        if let Some(cb) = self.repaint_cb.read().unwrap().as_ref() {
            cb();
        }
    }

    fn log(&self, level: LogLevel, msg: impl Into<String>) {
        let msg_s = msg.into();
        match level {
            LogLevel::Info => tracing::info!("{}", msg_s),
            LogLevel::Warn => tracing::warn!("{}", msg_s),
            LogLevel::Error => tracing::error!("{}", msg_s),
        }
        push_log(&mut self.snapshot.write().unwrap(), level, msg_s);
        self.notify_ui();
    }

    fn sync_snapshot(&self) {
        let mut snap = self.snapshot.write().unwrap();
        snap.global_paused = self.global_paused;
        snap.tx_bytes_total = self.tx_counter.load(Ordering::Relaxed);
        snap.rx_bytes_total = self.rx_counter.load(Ordering::Relaxed);
        snap.profiles = self
            .profile_order
            .iter()
            .filter_map(|id| self.profiles.get(id).map(|p| p.runtime_status()))
            .collect();
        drop(snap);
        self.notify_ui();
    }

    fn record_activity(
        &self,
        profile_id: &str,
        profile_name: &str,
        rel_path: &str,
        direction: SyncDirection,
        action: &str,
        bytes: u64,
    ) {
        let entry = ActivityEntry {
            timestamp: Local::now().format("%H:%M:%S%.3f").to_string(),
            profile_id: profile_id.to_string(),
            profile_name: profile_name.to_string(),
            rel_path: rel_path.to_string(),
            direction,
            action: action.to_string(),
            bytes,
        };
        push_activity(&mut self.snapshot.write().unwrap(), entry);
    }

    fn record_conflict(&mut self, profile_id: &str, rel_path: &str, backup_path: &str) {
        let profile_name = self
            .profiles
            .get_mut(profile_id)
            .map(|p| {
                p.conflicts += 1;
                p.name.clone()
            })
            .unwrap_or_else(|| profile_id.to_string());

        let rec = ConflictRecord {
            timestamp: Local::now().format("%H:%M:%S").to_string(),
            profile_id: profile_id.to_string(),
            profile_name: profile_name.clone(),
            rel_path: rel_path.to_string(),
            backup_path: backup_path.to_string(),
        };
        push_conflict(&mut self.snapshot.write().unwrap(), rec);
        self.log(
            LogLevel::Warn,
            format!(
                "[{}] 检测到并发修改冲突: {} -> 旧版已备份为 {}",
                profile_name, rel_path, backup_path
            ),
        );
        self.sync_snapshot();
    }

    fn load_host_profiles(
        &mut self,
        cfg: AppConfig,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
    ) {
        let old_paused: HashMap<String, bool> = self
            .profiles
            .iter()
            .map(|(k, v)| (k.clone(), v.paused))
            .collect();
        let old_stats: HashMap<String, (u64, u64, usize)> = self
            .profiles
            .iter()
            .map(|(k, v)| (k.clone(), (v.files_synced, v.bytes_synced, v.conflicts)))
            .collect();

        // Save baselines of previous profiles
        for p in self.profiles.values() {
            p.save_baseline();
        }
        self.profiles.clear();
        self.profile_order.clear();

        for pcfg in &cfg.profiles {
            let paused = old_paused.get(&pcfg.id).copied().unwrap_or(false);
            match ActiveProfile::from_host_cfg(pcfg, &self.state_dir, batch_tx, paused) {
                Ok(mut active) => {
                    if let Some((f, b, c)) = old_stats.get(&pcfg.id) {
                        active.files_synced = *f;
                        active.bytes_synced = *b;
                        active.conflicts = *c;
                    }
                    self.profile_order.push(active.id.clone());
                    self.profiles.insert(active.id.clone(), active);
                }
                Err(e) => {
                    self.log(
                        LogLevel::Error,
                        format!("初始化工程 [{}] 规则失败: {}", pcfg.name, e),
                    );
                }
            }
        }
        self.config = cfg;
        self.sync_snapshot();
    }

    fn apply_guest_profiles(
        &mut self,
        specs: Vec<GuestProfileSpec>,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        // The Host re-sends the whole list on every config reload or pause toggle; keep the counters.
        let old_stats: HashMap<String, (u64, u64, usize)> = self
            .profiles
            .iter()
            .map(|(k, v)| (k.clone(), (v.files_synced, v.bytes_synced, v.conflicts)))
            .collect();

        for p in self.profiles.values() {
            p.save_baseline();
        }
        self.profiles.clear();
        self.profile_order.clear();

        for spec in specs {
            let id = spec.id.clone();
            let name = spec.name.clone();
            match ActiveProfile::from_guest_spec(&spec, &self.state_dir, batch_tx) {
                Ok(mut active) => {
                    if let Some((f, b, c)) = old_stats.get(&spec.id) {
                        active.files_synced = *f;
                        active.bytes_synced = *b;
                        active.conflicts = *c;
                    }
                    self.profile_order.push(active.id.clone());
                    self.profiles.insert(active.id.clone(), active);
                    self.log(
                        LogLevel::Info,
                        format!("已挂载同步工程 [{}] -> {}", name, spec.guest_path),
                    );
                    let _ = out_tx.try_send(WireMessage::ProfileAck {
                        profile_id: id,
                        ok: true,
                        error: None,
                    });
                }
                Err(e) => {
                    let msg = format!("挂载工程 [{}] ({}) 失败: {}", name, spec.guest_path, e);
                    self.log(LogLevel::Error, msg.clone());
                    let _ = out_tx.try_send(WireMessage::ProfileAck {
                        profile_id: id,
                        ok: false,
                        error: Some(msg),
                    });
                }
            }
        }
        self.sync_snapshot();
    }

    fn push_profiles_to_guest(&self, out_tx: &mpsc::Sender<WireMessage>) {
        let specs: Vec<GuestProfileSpec> = self
            .config
            .profiles
            .iter()
            .map(|p| {
                let mut s = p.to_guest_spec();
                if let Some(active) = self.profiles.get(&p.id) {
                    if active.paused || self.global_paused {
                        s.enabled = false;
                    }
                }
                s
            })
            .collect();
        let _ = out_tx.try_send(WireMessage::ApplyProfiles { profiles: specs });
    }

    fn send_local_path(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        out_tx: &mpsc::Sender<WireMessage>,
        check_echo: bool,
    ) {
        if self.global_paused {
            return;
        }
        let Some(prof) = self.profiles.get_mut(profile_id) else {
            return;
        };
        if !prof.enabled || prof.paused {
            return;
        }
        let Ok(abs_path) = safe_join(&prof.root, rel_path) else {
            return;
        };

        let direction = match self.role {
            PeerRole::Host => SyncDirection::HostToGuest,
            PeerRole::Guest => SyncDirection::GuestToHost,
        };

        // Check existence
        match fs::symlink_metadata(&abs_path) {
            Err(_) => {
                // Path was deleted locally
                if check_echo && prof.suppressor.should_suppress_delete(rel_path) {
                    return;
                }
                let base_hash = prof.baseline.get(rel_path).map(|b| b.hash);
                prof.baseline.remove(rel_path);
                prof.baseline.remove_prefix(rel_path);
                prof.files_synced += 1;
                let pname = prof.name.clone();
                let _ = out_tx.try_send(WireMessage::PathDelete {
                    profile_id: profile_id.to_string(),
                    rel_path: rel_path.to_string(),
                    base_hash,
                });
                self.record_activity(profile_id, &pname, rel_path, direction, "删除", 0);
            }
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return;
                }
                if meta.is_dir() {
                    if prof.matcher.is_ignored(rel_path, true) {
                        return;
                    }
                    let _ = out_tx.try_send(WireMessage::DirCreate {
                        profile_id: profile_id.to_string(),
                        rel_path: rel_path.to_string(),
                    });
                    return;
                }
                if prof.matcher.is_ignored(rel_path, false) {
                    return;
                }

                let size = meta.len();
                let mtime_ns = metadata_mtime_ns(&meta);
                let Ok(hash) = compute_blake3(&abs_path) else {
                    return;
                };

                if check_echo && prof.suppressor.should_suppress_write(rel_path, &hash) {
                    return;
                }

                // Skip if identical to our already-synced baseline
                if let Some(base) = prof.baseline.get(rel_path) {
                    if base.hash == hash && check_echo {
                        return;
                    }
                }

                let base_hash = prof.baseline.get(rel_path).map(|b| b.hash);
                let pname = prof.name.clone();

                if size as usize <= SMALL_FILE_THRESHOLD {
                    let Ok(data) = read_file_retry(&abs_path) else {
                        return;
                    };
                    let real_hash = *blake3::hash(&data).as_bytes();
                    let real_size = data.len() as u64;
                    prof.baseline.upsert(
                        rel_path.to_string(),
                        BaselineEntry {
                            size: real_size,
                            mtime_ns,
                            hash: real_hash,
                        },
                    );
                    prof.files_synced += 1;
                    prof.bytes_synced += real_size;
                    let _ = out_tx.try_send(WireMessage::FilePutSmall {
                        profile_id: profile_id.to_string(),
                        rel_path: rel_path.to_string(),
                        mtime_ns,
                        hash: real_hash,
                        base_hash,
                        data,
                    });
                    self.record_activity(profile_id, &pname, rel_path, direction, "同步", real_size);
                } else {
                    // Large file: stream in STREAM_CHUNK_SIZE chunks on a background blocking task
                    // Wait — send synchronously through bounded queue in chunks to preserve FIFO order!
                    let Ok(mut file) = File::open(&abs_path) else {
                        return;
                    };
                    let transfer_id = self.next_transfer_id;
                    self.next_transfer_id += 1;

                    let _ = out_tx.try_send(WireMessage::FilePutStart {
                        profile_id: profile_id.to_string(),
                        transfer_id,
                        rel_path: rel_path.to_string(),
                        total_size: size,
                        mtime_ns,
                        hash,
                        base_hash,
                    });

                    let mut buf = vec![0u8; STREAM_CHUNK_SIZE];
                    let mut offset = 0u64;
                    loop {
                        match file.read(&mut buf) {
                            Ok(0) => break,
                            Ok(n) => {
                                let chunk = buf[..n].to_vec();
                                let _ = out_tx.try_send(WireMessage::FilePutChunk {
                                    profile_id: profile_id.to_string(),
                                    transfer_id,
                                    offset,
                                    data: chunk,
                                });
                                offset += n as u64;
                            }
                            Err(_) => return,
                        }
                    }

                    let _ = out_tx.try_send(WireMessage::FilePutEnd {
                        profile_id: profile_id.to_string(),
                        transfer_id,
                    });

                    prof.baseline.upsert(
                        rel_path.to_string(),
                        BaselineEntry {
                            size: offset,
                            mtime_ns,
                            hash,
                        },
                    );
                    prof.files_synced += 1;
                    prof.bytes_synced += offset;
                    self.record_activity(profile_id, &pname, rel_path, direction, "大文件同步", offset);
                }
            }
        }
    }

    fn apply_remote_file_bytes(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        mtime_ns: i64,
        hash: [u8; 32],
        base_hash: Option<[u8; 32]>,
        data: &[u8],
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        let Some(prof) = self.profiles.get_mut(profile_id) else {
            return;
        };
        if !prof.enabled || prof.paused {
            return;
        }
        let Ok(target) = safe_join(&prof.root, rel_path) else {
            return;
        };

        let direction = match self.role {
            PeerRole::Host => SyncDirection::GuestToHost,
            PeerRole::Guest => SyncDirection::HostToGuest,
        };

        // Conflict check against local disk if file exists
        let mut conflict_info: Option<(String, bool)> = None; // (backup_rel, keep_local_as_winner)
        if target.is_file() {
            if let Ok(local_hash) = compute_blake3(&target) {
                if local_hash == hash {
                    // Already identical!
                    prof.baseline.upsert(
                        rel_path.to_string(),
                        BaselineEntry {
                            size: data.len() as u64,
                            mtime_ns,
                            hash,
                        },
                    );
                    return;
                }
                let base_matches_local = prof
                    .baseline
                    .get(rel_path)
                    .map(|b| b.hash == local_hash)
                    .unwrap_or(false)
                    || base_hash == Some(local_hash);

                if !base_matches_local {
                    // Both sides diverged! Newer mtime wins.
                    let local_mtime = fs::metadata(&target)
                        .map(|m| metadata_mtime_ns(&m))
                        .unwrap_or(0);
                    if local_mtime > mtime_ns {
                        // Local is newer: save incoming as conflict copy & push local back!
                        if let Ok(Some(backup_rel)) =
                            write_incoming_conflict_copy(&prof.root, rel_path, data, mtime_ns)
                        {
                            conflict_info = Some((backup_rel, true));
                        }
                    } else if let Ok(Some(backup_rel)) = save_conflict_copy(&prof.root, rel_path) {
                        conflict_info = Some((backup_rel, false));
                    }
                }
            }
        }

        if let Some((backup_rel, keep_local)) = conflict_info {
            if keep_local {
                self.record_conflict(profile_id, rel_path, &backup_rel);
                self.send_local_path(profile_id, rel_path, out_tx, false);
                return;
            } else {
                // Apply incoming over local (local was backed up)
                let Some(prof) = self.profiles.get_mut(profile_id) else {
                    return;
                };
                prof.suppressor.record_write(rel_path, hash);
                if let Err(e) = atomic_write_bytes(&prof.root, rel_path, data, mtime_ns) {
                    self.log(LogLevel::Error, format!("写入 {} 失败: {}", rel_path, e));
                    return;
                }
                prof.baseline.upsert(
                    rel_path.to_string(),
                    BaselineEntry {
                        size: data.len() as u64,
                        mtime_ns,
                        hash,
                    },
                );
                prof.files_synced += 1;
                prof.bytes_synced += data.len() as u64;
                let pname = prof.name.clone();
                self.record_activity(
                    profile_id,
                    &pname,
                    rel_path,
                    direction,
                    "冲突覆盖",
                    data.len() as u64,
                );
                self.record_conflict(profile_id, rel_path, &backup_rel);
                return;
            }
        }

        prof.suppressor.record_write(rel_path, hash);
        if let Err(e) = atomic_write_bytes(&prof.root, rel_path, data, mtime_ns) {
            self.log(LogLevel::Error, format!("写入 {} 失败: {}", rel_path, e));
            return;
        }
        prof.baseline.upsert(
            rel_path.to_string(),
            BaselineEntry {
                size: data.len() as u64,
                mtime_ns,
                hash,
            },
        );
        prof.files_synced += 1;
        prof.bytes_synced += data.len() as u64;
        let pname = prof.name.clone();
        self.record_activity(
            profile_id,
            &pname,
            rel_path,
            direction,
            "接收",
            data.len() as u64,
        );
    }

    fn apply_remote_delete(&mut self, profile_id: &str, rel_path: &str, base_hash: Option<[u8; 32]>) {
        let Some(prof) = self.profiles.get_mut(profile_id) else {
            return;
        };
        if !prof.enabled || prof.paused {
            return;
        }
        let Ok(target) = safe_join(&prof.root, rel_path) else {
            return;
        };
        // Safety guard: if local file was modified relative to base_hash, do NOT delete it!
        if target.is_file() {
            if let Ok(local_hash) = compute_blake3(&target) {
                let unchanged = prof
                    .baseline
                    .get(rel_path)
                    .map(|b| b.hash == local_hash)
                    .unwrap_or(false)
                    || base_hash == Some(local_hash);
                if !unchanged && base_hash.is_some() {
                    let pname = prof.name.clone();
                    self.log(
                        LogLevel::Warn,
                        format!(
                            "[{}] 保护本地新修改，跳过远端删除: {}",
                            pname, rel_path
                        ),
                    );
                    return;
                }
            }
        }

        prof.suppressor.record_delete(rel_path);
        match safe_delete_path(&prof.root, rel_path) {
            Ok(deleted) => {
                prof.baseline.remove(rel_path);
                prof.baseline.remove_prefix(rel_path);
                if deleted {
                    prof.files_synced += 1;
                    let pname = prof.name.clone();
                    let direction = match self.role {
                        PeerRole::Host => SyncDirection::GuestToHost,
                        PeerRole::Guest => SyncDirection::HostToGuest,
                    };
                    self.record_activity(profile_id, &pname, rel_path, direction, "远端删除", 0);
                }
            }
            Err(e) => {
                self.log(LogLevel::Error, format!("删除 {} 失败: {}", rel_path, e));
            }
        }
    }

    fn start_host_reconcile(&mut self, profile_id: &str, out_tx: &mpsc::Sender<WireMessage>) {
        if let Some(prof) = self.profiles.get_mut(profile_id) {
            if !prof.enabled || prof.paused || !prof.root.exists() {
                return;
            }
            prof.reconciling = true;
            let _ = out_tx.try_send(WireMessage::ManifestRequest {
                profile_id: profile_id.to_string(),
            });
            self.sync_snapshot();
        }
    }

    fn handle_manifest_response(
        &mut self,
        profile_id: &str,
        guest_entries: Vec<FileMeta>,
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        let Some(prof) = self.profiles.get(profile_id) else {
            return;
        };
        let host_entries = match scan_directory(&prof.root, &prof.matcher) {
            Ok(e) => e,
            Err(e) => {
                self.log(
                    LogLevel::Error,
                    format!("[{}] 扫描本地目录失败: {}", prof.name, e),
                );
                return;
            }
        };

        let host_map: HashMap<String, FileMeta> = host_entries
            .into_iter()
            .map(|e| (e.rel_path.clone(), e))
            .collect();
        let guest_map: HashMap<String, FileMeta> = guest_entries
            .into_iter()
            .map(|e| (e.rel_path.clone(), e))
            .collect();

        // Find files on both sides that need BLAKE3 comparison
        let mut need_hash_paths = Vec::new();
        for (path, hm) in &host_map {
            if hm.is_dir {
                continue;
            }
            if let Some(gm) = guest_map.get(path) {
                if gm.is_dir {
                    continue;
                }
                let base_matches_both = prof.baseline.get(path).map_or(false, |b| {
                    b.size == hm.size
                        && b.size == gm.size
                        && (b.mtime_ns - hm.mtime_ns).abs() < 2_000_000
                        && (b.mtime_ns - gm.mtime_ns).abs() < 2_000_000
                });
                if !base_matches_both {
                    need_hash_paths.push(path.clone());
                }
            }
        }

        // Also hash single-side files that exist in baseline (to tell delete vs modify)
        let mut host_only_check = Vec::new();
        for (path, hm) in &host_map {
            if !hm.is_dir && !guest_map.contains_key(path) && prof.baseline.get(path).is_some() {
                host_only_check.push(path.clone());
            }
        }
        let mut guest_only_check = Vec::new();
        for (path, gm) in &guest_map {
            if !gm.is_dir && !host_map.contains_key(path) && prof.baseline.get(path).is_some() {
                guest_only_check.push(path.clone());
            }
        }

        let root = prof.root.clone();
        let local_hash_targets: Vec<String> = need_hash_paths
            .iter()
            .chain(host_only_check.iter())
            .cloned()
            .collect();

        let host_hashes: HashMap<String, [u8; 32]> = local_hash_targets
            .par_iter()
            .filter_map(|rel| {
                let p = safe_join(&root, rel).ok()?;
                let h = compute_blake3(&p).ok()?;
                Some((rel.clone(), h))
            })
            .collect();

        let mut guest_hash_req = need_hash_paths;
        guest_hash_req.extend(guest_only_check);

        self.pending_reconciles.insert(
            profile_id.to_string(),
            PendingReconcile {
                host_map,
                guest_map,
                host_hashes,
            },
        );

        if guest_hash_req.is_empty() {
            self.finalize_reconcile(profile_id, Vec::new(), out_tx);
        } else {
            let _ = out_tx.try_send(WireMessage::HashRequest {
                profile_id: profile_id.to_string(),
                paths: guest_hash_req,
            });
        }
    }

    fn finalize_reconcile(
        &mut self,
        profile_id: &str,
        guest_hash_pairs: Vec<(String, Option<[u8; 32]>)>,
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        let Some(rec) = self.pending_reconciles.remove(profile_id) else {
            return;
        };
        let guest_hashes: HashMap<String, [u8; 32]> = guest_hash_pairs
            .into_iter()
            .filter_map(|(p, h)| h.map(|v| (p, v)))
            .collect();

        let mut all_paths: HashSet<String> = HashSet::new();
        all_paths.extend(rec.host_map.keys().cloned());
        all_paths.extend(rec.guest_map.keys().cloned());

        let mut sorted_paths: Vec<String> = all_paths.into_iter().collect();
        sorted_paths.sort();

        let mut push_list = Vec::new();
        let mut pull_list = Vec::new();
        let mut delete_on_guest = Vec::new();
        let mut delete_on_host = Vec::new();
        let mut create_dir_guest = Vec::new();
        let mut create_dir_host = Vec::new();
        let mut conflicts_to_log: Vec<(String, String)> = Vec::new();

        {
            let Some(prof) = self.profiles.get_mut(profile_id) else {
                return;
            };

            for path in sorted_paths {
                let hm = rec.host_map.get(&path);
                let gm = rec.guest_map.get(&path);

                match (hm, gm) {
                    (Some(h), None) => {
                        if h.is_dir {
                            create_dir_guest.push(path);
                        } else if let Some(base) = prof.baseline.get(&path) {
                            let h_hash = rec.host_hashes.get(&path).copied();
                            if h_hash == Some(base.hash) {
                                // Unchanged on host, absent on guest => guest deleted it
                                delete_on_host.push(path);
                            } else {
                                push_list.push(path);
                            }
                        } else {
                            push_list.push(path);
                        }
                    }
                    (None, Some(g)) => {
                        if g.is_dir {
                            create_dir_host.push(path);
                        } else if let Some(base) = prof.baseline.get(&path) {
                            let g_hash = guest_hashes.get(&path).copied();
                            if g_hash == Some(base.hash) {
                                // Unchanged on guest, absent on host => host deleted it
                                delete_on_guest.push((path, Some(base.hash)));
                            } else {
                                pull_list.push(path);
                            }
                        } else {
                            pull_list.push(path);
                        }
                    }
                    (Some(h), Some(g)) => {
                        if h.is_dir || g.is_dir {
                            continue;
                        }
                        let (Some(&hh), Some(&gh)) =
                            (rec.host_hashes.get(&path), guest_hashes.get(&path))
                        else {
                            // Fast-path matched baseline earlier
                            continue;
                        };
                        if hh == gh {
                            prof.baseline.upsert(
                                path,
                                BaselineEntry {
                                    size: h.size,
                                    mtime_ns: h.mtime_ns,
                                    hash: hh,
                                },
                            );
                        } else {
                            let base_hash = prof.baseline.get(&path).map(|b| b.hash);
                            let host_changed = base_hash != Some(hh);
                            let guest_changed = base_hash != Some(gh);

                            match (host_changed, guest_changed) {
                                (true, false) => push_list.push(path),
                                (false, true) => pull_list.push(path),
                                _ => {
                                    // True conflict (or first sync with diverging files): newer mtime wins
                                    if h.mtime_ns >= g.mtime_ns {
                                        push_list.push(path);
                                    } else {
                                        if let Ok(Some(bk)) = save_conflict_copy(&prof.root, &path) {
                                            conflicts_to_log.push((path.clone(), bk));
                                        }
                                        pull_list.push(path);
                                    }
                                }
                            }
                        }
                    }
                    (None, None) => {}
                }
            }

            // Create missing dirs on host
            for d in &create_dir_host {
                if let Ok(abs) = safe_join(&prof.root, d) {
                    let _ = fs::create_dir_all(abs);
                }
            }
            // Delete files removed on guest
            for p in &delete_on_host {
                prof.suppressor.record_delete(p);
                let _ = safe_delete_path(&prof.root, p);
                prof.baseline.remove(p);
            }
            prof.reconciling = false;
            prof.save_baseline();
        }

        for (p, bk) in conflicts_to_log {
            self.record_conflict(profile_id, &p, &bk);
        }

        for d in create_dir_guest {
            let _ = out_tx.try_send(WireMessage::DirCreate {
                profile_id: profile_id.to_string(),
                rel_path: d,
            });
        }
        for (p, bh) in delete_on_guest {
            if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.baseline.remove(&p);
            }
            let _ = out_tx.try_send(WireMessage::PathDelete {
                profile_id: profile_id.to_string(),
                rel_path: p,
                base_hash: bh,
            });
        }

        let push_cnt = push_list.len();
        let pull_cnt = pull_list.len();
        for p in push_list {
            self.send_local_path(profile_id, &p, out_tx, false);
        }
        for p in pull_list {
            let _ = out_tx.try_send(WireMessage::FilePullRequest {
                profile_id: profile_id.to_string(),
                rel_path: p,
            });
        }

        if let Some(prof) = self.profiles.get(profile_id) {
            prof.save_baseline();
            self.log(
                LogLevel::Info,
                format!(
                    "[{}] 对账完成 (推送 {} 个, 拉取 {} 个, 删除 {} 个)",
                    prof.name,
                    push_cnt,
                    pull_cnt,
                    delete_on_host.len()
                ),
            );
        }
        self.sync_snapshot();
    }

    fn handle_wire_message(
        &mut self,
        msg: WireMessage,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        match msg {
            WireMessage::Hello {
                role,
                protocol_version,
                machine_name,
            } => {
                self.snapshot.write().unwrap().peer_name = Some(machine_name.clone());
                self.log(
                    LogLevel::Info,
                    format!(
                        "握手成功: 对端 {:?} ({})，协议 v{}",
                        role, machine_name, protocol_version
                    ),
                );
                if self.role == PeerRole::Host {
                    self.push_profiles_to_guest(out_tx);
                }
                self.sync_snapshot();
            }
            WireMessage::Ping { seq, sent_at_ms } => {
                let _ = out_tx.try_send(WireMessage::Pong { seq, sent_at_ms });
            }
            WireMessage::Pong { .. } => {}
            WireMessage::ApplyProfiles { profiles } => {
                if self.role == PeerRole::Guest {
                    self.apply_guest_profiles(profiles, batch_tx, out_tx);
                }
            }
            WireMessage::ProfileAck {
                profile_id,
                ok,
                error,
            } => {
                if self.role == PeerRole::Host {
                    if ok {
                        self.start_host_reconcile(&profile_id, out_tx);
                    } else if let Some(err) = error {
                        self.log(LogLevel::Error, format!("VM 端挂载失败: {}", err));
                    }
                }
            }
            WireMessage::ManifestRequest { profile_id } => {
                if let Some(prof) = self.profiles.get(&profile_id) {
                    let entries = scan_directory(&prof.root, &prof.matcher).unwrap_or_default();
                    let _ = out_tx.try_send(WireMessage::ManifestResponse {
                        profile_id,
                        entries,
                    });
                }
            }
            WireMessage::ManifestResponse {
                profile_id,
                entries,
            } => {
                self.handle_manifest_response(&profile_id, entries, out_tx);
            }
            WireMessage::HashRequest { profile_id, paths } => {
                if let Some(prof) = self.profiles.get(&profile_id) {
                    let root = prof.root.clone();
                    let hashes: Vec<(String, Option<[u8; 32]>)> = paths
                        .par_iter()
                        .map(|rel| {
                            let h = safe_join(&root, rel)
                                .ok()
                                .and_then(|p| compute_blake3(&p).ok());
                            (rel.clone(), h)
                        })
                        .collect();
                    let _ = out_tx.try_send(WireMessage::HashResponse { profile_id, hashes });
                }
            }
            WireMessage::HashResponse { profile_id, hashes } => {
                self.finalize_reconcile(&profile_id, hashes, out_tx);
            }
            WireMessage::FilePullRequest {
                profile_id,
                rel_path,
            } => {
                self.send_local_path(&profile_id, &rel_path, out_tx, false);
                self.sync_snapshot();
            }
            WireMessage::FilePutSmall {
                profile_id,
                rel_path,
                mtime_ns,
                hash,
                base_hash,
                data,
            } => {
                self.apply_remote_file_bytes(
                    &profile_id,
                    &rel_path,
                    mtime_ns,
                    hash,
                    base_hash,
                    &data,
                    out_tx,
                );
                self.sync_snapshot();
            }
            WireMessage::FilePutStart {
                profile_id,
                transfer_id,
                rel_path,
                mtime_ns,
                hash,
                base_hash,
                ..
            } => {
                let Some(prof) = self.profiles.get(&profile_id) else {
                    return;
                };
                let Ok(target) = safe_join(&prof.root, &rel_path) else {
                    return;
                };
                if let Some(parent) = target.parent() {
                    let _ = fs::create_dir_all(parent);
                }
                let temp_path = make_temp_path(&target);
                if let Ok(file) = File::create(&temp_path) {
                    self.incoming_transfers.insert(
                        transfer_id,
                        IncomingTransfer {
                            profile_id,
                            rel_path,
                            temp_path,
                            file,
                            hasher: blake3::Hasher::new(),
                            expected_hash: hash,
                            mtime_ns,
                            base_hash,
                            bytes_written: 0,
                        },
                    );
                }
            }
            WireMessage::FilePutChunk {
                transfer_id, data, ..
            } => {
                if let Some(t) = self.incoming_transfers.get_mut(&transfer_id) {
                    if t.file.write_all(&data).is_ok() {
                        t.hasher.update(&data);
                        t.bytes_written += data.len() as u64;
                    }
                }
            }
            WireMessage::FilePutEnd { transfer_id, .. } => {
                let Some(mut t) = self.incoming_transfers.remove(&transfer_id) else {
                    return;
                };
                let _ = t.file.flush();
                drop(t.file);
                let actual = *t.hasher.finalize().as_bytes();
                if actual != t.expected_hash {
                    let _ = fs::remove_file(&t.temp_path);
                    self.log(
                        LogLevel::Error,
                        format!("大文件校验不匹配，已丢弃: {}", t.rel_path),
                    );
                    return;
                }
                let Some(prof) = self.profiles.get_mut(&t.profile_id) else {
                    let _ = fs::remove_file(&t.temp_path);
                    return;
                };
                let Ok(target) = safe_join(&prof.root, &t.rel_path) else {
                    let _ = fs::remove_file(&t.temp_path);
                    return;
                };
                // Backup conflict if target diverged locally
                let mut conflict_backup: Option<String> = None;
                if target.is_file() {
                    if let Ok(local_hash) = compute_blake3(&target) {
                        let base_ok = prof
                            .baseline
                            .get(&t.rel_path)
                            .map(|b| b.hash == local_hash)
                            .unwrap_or(false)
                            || t.base_hash == Some(local_hash);
                        if !base_ok && local_hash != actual {
                            if let Ok(Some(bk)) = save_conflict_copy(&prof.root, &t.rel_path) {
                                conflict_backup = Some(bk);
                            }
                        }
                    }
                }

                prof.suppressor.record_write(&t.rel_path, actual);
                if let Err(e) = commit_temp_file(&t.temp_path, &target, t.mtime_ns) {
                    self.log(
                        LogLevel::Error,
                        format!("落盘大文件 {} 失败: {}", t.rel_path, e),
                    );
                    return;
                }
                prof.baseline.upsert(
                    t.rel_path.clone(),
                    BaselineEntry {
                        size: t.bytes_written,
                        mtime_ns: t.mtime_ns,
                        hash: actual,
                    },
                );
                prof.files_synced += 1;
                prof.bytes_synced += t.bytes_written;
                let pname = prof.name.clone();
                let direction = match self.role {
                    PeerRole::Host => SyncDirection::GuestToHost,
                    PeerRole::Guest => SyncDirection::HostToGuest,
                };
                self.record_activity(
                    &t.profile_id,
                    &pname,
                    &t.rel_path,
                    direction,
                    "大文件接收",
                    t.bytes_written,
                );
                if let Some(bk) = conflict_backup {
                    self.record_conflict(&t.profile_id, &t.rel_path, &bk);
                }
                self.sync_snapshot();
            }
            WireMessage::DirCreate {
                profile_id,
                rel_path,
            } => {
                if let Some(prof) = self.profiles.get(&profile_id) {
                    if prof.enabled && !prof.paused {
                        if let Ok(abs) = safe_join(&prof.root, &rel_path) {
                            let _ = fs::create_dir_all(abs);
                        }
                    }
                }
            }
            WireMessage::PathDelete {
                profile_id,
                rel_path,
                base_hash,
            } => {
                self.apply_remote_delete(&profile_id, &rel_path, base_hash);
                self.sync_snapshot();
            }
            WireMessage::SyncBarrier { barrier_id, .. } => {
                // Save baselines before acking barrier
                for p in self.profiles.values() {
                    p.save_baseline();
                }
                let _ = out_tx.try_send(WireMessage::SyncBarrierAck { barrier_id });
            }
            WireMessage::SyncBarrierAck { barrier_id } => {
                if let Some((started, tx)) = self.pending_barriers.remove(&barrier_id) {
                    let _ = tx.send(Ok(started.elapsed().as_millis() as u64));
                }
            }
        }
    }

    fn is_idle_for_wait(&self, profile_filter: &Option<String>) -> bool {
        for p in self.profiles.values() {
            if !p.enabled || p.paused {
                continue;
            }
            if let Some(filter) = profile_filter {
                if &p.id != filter && &p.name != filter {
                    continue;
                }
            }
            if p.reconciling || p.pending_events() > 0 {
                return false;
            }
        }
        true
    }
}

fn write_incoming_conflict_copy(
    root: &Path,
    rel_path: &str,
    data: &[u8],
    mtime_ns: i64,
) -> Result<Option<String>> {
    let ts = Local::now().format("%Y%m%d-%H%M%S").to_string();
    let (dir, filename) = match rel_path.rsplit_once('/') {
        Some((d, f)) => (Some(d), f),
        None => (None, rel_path),
    };
    let conflict_name = match filename.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => format!("{}.conflict-{}.{}", stem, ts, ext),
        _ => format!("{}.conflict-{}", filename, ts),
    };
    let conflict_rel = match dir {
        Some(d) => format!("{}/{}", d, conflict_name),
        None => conflict_name,
    };
    atomic_write_bytes(root, &conflict_rel, data, mtime_ns)?;
    Ok(Some(conflict_rel))
}

fn machine_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "Windows".to_string())
}

/// Start the Host sync engine (with Hyper-V Socket + optional TCP listeners + Local IPC).
pub fn start_host_engine(config: AppConfig, state_dir: PathBuf, enable_ipc: bool) -> EngineRuntime {
    let snapshot = Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Host)));
    let repaint_cb: Arc<RwLock<Option<Arc<dyn Fn() + Send + Sync>>>> = Arc::new(RwLock::new(None));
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
        let mut in_rx: Option<mpsc::Receiver<WireMessage>> = None;
        let mut session_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();
        let mut deferred_waits: Vec<(Option<String>, Instant, Duration, oneshot::Sender<Result<u64>>)> =
            Vec::new();
        let mut tick = tokio::time::interval(Duration::from_millis(80));
        let mut save_tick = tokio::time::interval(Duration::from_secs(10));

        loop {
            tokio::select! {
                Some(stream) = conn_rx.recv() => {
                    // Tear down any previous connection
                    for t in session_tasks.drain(..) {
                        t.abort();
                    }
                    let label = stream.label().to_string();
                    state.log(LogLevel::Info, format!("VM 客户端已通过 {} 接入", label));
                    {
                        let mut snap = snapshot.write().unwrap();
                        snap.connected = true;
                        snap.transport_label = label;
                    }
                    let (out_tx, mut out_rx) = mpsc::channel::<WireMessage>(2048);
                    let (msg_tx, msg_rx) = mpsc::channel::<WireMessage>(2048);
                    let (mut rd, mut wr) = tokio::io::split(stream);
                    let tx_cnt = Arc::clone(&state.tx_counter);
                    let rx_cnt = Arc::clone(&state.rx_counter);

                    session_tasks.push(tokio::spawn(async move {
                        while let Some(msg) = out_rx.recv().await {
                            match write_message(&mut wr, &msg).await {
                                Ok(n) => {
                                    tx_cnt.fetch_add(n as u64, Ordering::Relaxed);
                                }
                                Err(_) => break,
                            }
                        }
                    }));
                    session_tasks.push(tokio::spawn(async move {
                        loop {
                            match read_message::<_, WireMessage>(&mut rd).await {
                                Ok(Some(msg)) => {
                                    rx_cnt.fetch_add(1, Ordering::Relaxed);
                                    if msg_tx.send(msg).await.is_err() {
                                        break;
                                    }
                                }
                                _ => break,
                            }
                        }
                    }));

                    let _ = out_tx.try_send(WireMessage::Hello {
                        role: PeerRole::Host,
                        protocol_version: PROTOCOL_VERSION,
                        machine_name: machine_name(),
                    });
                    active_out_tx = Some(out_tx);
                    in_rx = Some(msg_rx);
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
                                state.handle_wire_message(msg, &batch_tx, &out_tx);
                            }
                        }
                        None => {
                            // Peer disconnected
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
                            for (_, (_, tx)) in state.pending_barriers.drain() {
                                let _ = tx.send(Err(anyhow!("同步等待期间 VM 断开连接")));
                            }
                            state.sync_snapshot();
                        }
                    }
                }

                Some(batch) = batch_rx.recv() => {
                    if let Some(out_tx) = active_out_tx.clone() {
                        for rel in batch.rel_paths {
                            state.send_local_path(&batch.profile_id, &rel, &out_tx, true);
                        }
                        state.sync_snapshot();
                    }
                }

                Some(cmd) = cmd_rx.recv() => {
                    match cmd {
                        ControlCommand::ReloadConfig(new_cfg) => {
                            state.load_host_profiles(new_cfg, &batch_tx);
                            if let Some(out_tx) = active_out_tx.as_ref() {
                                state.push_profiles_to_guest(out_tx);
                            }
                            state.log(LogLevel::Info, "已热重载工程映射配置");
                        }
                        ControlCommand::SetGlobalPaused(paused) => {
                            state.global_paused = paused;
                            if let Some(out_tx) = active_out_tx.as_ref() {
                                state.push_profiles_to_guest(out_tx);
                            }
                            state.log(
                                LogLevel::Info,
                                if paused { "已全局暂停同步" } else { "已恢复全局同步" },
                            );
                            state.sync_snapshot();
                        }
                        ControlCommand::SetProfilePaused { profile_id, paused } => {
                            if let Some(p) = state.profiles.get_mut(&profile_id) {
                                p.paused = paused;
                                if paused {
                                    p.stop_watcher();
                                } else {
                                    p.ensure_watcher(&batch_tx);
                                }
                            }
                            if let Some(out_tx) = active_out_tx.as_ref() {
                                state.push_profiles_to_guest(out_tx);
                            }
                            state.sync_snapshot();
                        }
                        ControlCommand::TriggerReconcile { profile_id } => {
                            if let Some(out_tx) = active_out_tx.clone() {
                                state.start_host_reconcile(&profile_id, &out_tx);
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
                                if profile_id.as_ref().map_or(true, |pid| pid == &p.id) {
                                    p.conflicts = 0;
                                }
                            }
                            state.sync_snapshot();
                        }
                        ControlCommand::WaitSynced { profile, timeout, reply } => {
                            if active_out_tx.is_none() {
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
                    // Process deferred `wait` requests once local queues are idle
                    if let Some(out_tx) = active_out_tx.as_ref() {
                        let mut remaining = Vec::new();
                        for (prof_filter, started, timeout, reply) in deferred_waits.drain(..) {
                            if started.elapsed() >= timeout {
                                let _ = reply.send(Err(anyhow!("等待同步超时 ({:?})", timeout)));
                            } else if state.is_idle_for_wait(&prof_filter) && started.elapsed() >= Duration::from_millis(120) {
                                let bid = state.next_barrier_id;
                                state.next_barrier_id += 1;
                                state.pending_barriers.insert(bid, (started, reply));
                                let _ = out_tx.try_send(WireMessage::SyncBarrier {
                                    profile_id: prof_filter,
                                    barrier_id: bid,
                                });
                            } else {
                                remaining.push((prof_filter, started, timeout, reply));
                            }
                        }
                        deferred_waits = remaining;
                    }
                    // Expire timed-out barriers? (handled cleanly if peer disconnects)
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
pub fn start_guest_engine(config: AppConfig, state_dir: PathBuf, enable_ipc: bool) -> EngineRuntime {
    let snapshot = Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Guest)));
    let repaint_cb: Arc<RwLock<Option<Arc<dyn Fn() + Send + Sync>>>> = Arc::new(RwLock::new(None));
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

            backoff_ms = 300;
            let label = stream.label().to_string();
            state.log(LogLevel::Info, format!("已通过 {} 连接到宿主机", label));
            {
                let mut snap = snapshot.write().unwrap();
                snap.connected = true;
                snap.transport_label = label;
            }

            let (out_tx, mut out_rx) = mpsc::channel::<WireMessage>(2048);
            let (msg_tx, mut msg_rx) = mpsc::channel::<WireMessage>(2048);
            let (mut rd, mut wr) = tokio::io::split(stream);
            let tx_cnt = Arc::clone(&state.tx_counter);
            let rx_cnt = Arc::clone(&state.rx_counter);

            let wt = tokio::spawn(async move {
                while let Some(msg) = out_rx.recv().await {
                    match write_message(&mut wr, &msg).await {
                        Ok(n) => {
                            tx_cnt.fetch_add(n as u64, Ordering::Relaxed);
                        }
                        Err(_) => break,
                    }
                }
            });
            let rt = tokio::spawn(async move {
                loop {
                    match read_message::<_, WireMessage>(&mut rd).await {
                        Ok(Some(msg)) => {
                            rx_cnt.fetch_add(1, Ordering::Relaxed);
                            if msg_tx.send(msg).await.is_err() {
                                break;
                            }
                        }
                        _ => break,
                    }
                }
            });

            let _ = out_tx.try_send(WireMessage::Hello {
                role: PeerRole::Guest,
                protocol_version: PROTOCOL_VERSION,
                machine_name: machine_name(),
            });

            let mut deferred_waits: Vec<(Option<String>, Instant, Duration, oneshot::Sender<Result<u64>>)> =
                Vec::new();
            let mut should_exit = false;
            let mut tick = tokio::time::interval(Duration::from_millis(80));

            loop {
                tokio::select! {
                    maybe_msg = msg_rx.recv() => {
                        match maybe_msg {
                            Some(msg) => {
                                state.handle_wire_message(msg, &batch_tx, &out_tx);
                            }
                            None => {
                                state.log(LogLevel::Warn, "与宿主机连接已断开，准备自动重连...");
                                break;
                            }
                        }
                    }
                    Some(batch) = batch_rx.recv() => {
                        for rel in batch.rel_paths {
                            state.send_local_path(&batch.profile_id, &rel, &out_tx, true);
                        }
                        state.sync_snapshot();
                    }
                    Some(cmd) = cmd_rx.recv() => {
                        match cmd {
                            ControlCommand::WaitSynced { profile, timeout, reply } => {
                                deferred_waits.push((profile, Instant::now(), timeout, reply));
                            }
                            ControlCommand::Shutdown => {
                                should_exit = true;
                                break;
                            }
                            _ => {}
                        }
                    }
                    _ = tick.tick() => {
                        let mut remaining = Vec::new();
                        for (prof_filter, started, timeout, reply) in deferred_waits.drain(..) {
                            if started.elapsed() >= timeout {
                                let _ = reply.send(Err(anyhow!("等待同步超时")));
                            } else if state.is_idle_for_wait(&prof_filter) && started.elapsed() >= Duration::from_millis(120) {
                                let bid = state.next_barrier_id;
                                state.next_barrier_id += 1;
                                state.pending_barriers.insert(bid, (started, reply));
                                let _ = out_tx.try_send(WireMessage::SyncBarrier {
                                    profile_id: prof_filter,
                                    barrier_id: bid,
                                });
                            } else {
                                remaining.push((prof_filter, started, timeout, reply));
                            }
                        }
                        deferred_waits = remaining;
                        state.sync_snapshot();
                    }
                }
            }

            wt.abort();
            rt.abort();
            // Same as the Host engine: a `wait` whose barrier is still outstanding must not hang
            // until the next session (which will never acknowledge the old barrier id).
            for (_, (_, tx)) in state.pending_barriers.drain() {
                let _ = tx.send(Err(anyhow!("同步等待期间宿主机断开连接")));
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
