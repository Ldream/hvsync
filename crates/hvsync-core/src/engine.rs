use crate::fs_ops::{
    atomic_write_bytes, commit_temp_file, compute_blake3, make_temp_path, metadata_mtime_ns,
    read_file_retry, safe_delete_path, safe_join, save_conflict_copy, save_temp_conflict_copy,
    scan_directory, unique_conflict_rel_path, EchoSuppressor,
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
    snapshot::{EngineSnapshot, MAX_ACTIVITY_ENTRIES, MAX_CONFLICT_ENTRIES, MAX_LOG_ENTRIES},
    transport::{TransportListener, TransportStream},
    ActivityEntry, ConflictRecord, LogEntry, LogLevel, SyncDirection,
};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

/// Depth of the bounded Host/Guest wire send queue. File payloads use awaited sends, so this
/// only caps how far the engine may run ahead of the socket writer.
const OUT_QUEUE_CAPACITY: usize = 2048;
/// A single framed write to the peer must make progress within this time, otherwise the
/// connection is considered half-open and torn down.
const WRITE_TIMEOUT: Duration = Duration::from_secs(60);
/// Connection liveness: after this much silence we send a Ping, and after this many
/// unanswered Ping rounds we drop the connection.
const HEARTBEAT_IDLE: Duration = Duration::from_secs(20);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
const HEARTBEAT_MISSES: u32 = 3;
/// An accepted/connected peer must complete the Hello handshake within this time.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// A local send that failed transiently (usually a Windows sharing violation) is retried this
/// many times with exponential backoff before it is logged and left for the next reconciliation.
const MAX_SEND_RETRIES: u32 = 6;
const SEND_RETRY_BASE: Duration = Duration::from_millis(250);
const SEND_RETRY_MAX: Duration = Duration::from_secs(8);

type RepaintCb = Arc<RwLock<Option<Arc<dyn Fn() + Send + Sync>>>>;
type DeferredWait = (
    Option<String>,
    Instant,
    Duration,
    oneshot::Sender<Result<u64>>,
);
type LastRx = Arc<Mutex<Instant>>;

#[derive(Debug, Clone)]
pub enum EngineEvent {
    Updated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionFlow {
    Continue,
    Close,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitState {
    Idle,
    Busy,
    NotFound,
    PeerFailed,
}

#[derive(Debug)]
enum SendOutcome {
    /// A message was queued or the path was handled (including valid no-op cases such as echo
    /// suppression, an ignored path, or a deletion message).
    Handled,
    /// The local file could not be read/hashed/sent right now; the caller should retry later.
    Retryable(String),
}

#[derive(Debug)]
enum ApplyOutcome {
    /// The incoming content is now stored at the target (or was already identical).
    Applied,
    /// The incoming content lost to a newer local file and was saved as a conflict copy; the local
    /// version is being pushed back, so the sender must stop waiting for this path.
    Superseded,
    /// Nothing was written; the sender should retry or surface the error.
    Rejected(String),
}

#[derive(Debug, Clone)]
enum PeerMount {
    Pending,
    Mounted,
    Failed(String),
}

#[derive(Debug, Clone)]
struct RetryEntry {
    attempts: u32,
    due: Instant,
}

struct PendingBarrier {
    started: Instant,
    timeout: Duration,
    reply: oneshot::Sender<Result<u64>>,
}

struct HelloInfo {
    role: PeerRole,
    protocol_version: u32,
    machine_name: String,
    nonce: u64,
    auth_required: bool,
    auth_proof: Option<[u8; 32]>,
}

enum ControlCommand {
    ReloadConfig(AppConfig),
    SetGlobalPaused(bool),
    SetProfilePaused {
        profile_id: String,
        paused: bool,
    },
    TriggerReconcile {
        profile_id: String,
    },
    ClearConflicts {
        profile_id: Option<String>,
    },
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
    repaint_cb: RepaintCb,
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
        let _ = self
            .cmd_tx
            .send(ControlCommand::SetProfilePaused { profile_id, paused });
    }

    pub fn trigger_reconcile(&self, profile_id: String) {
        let _ = self
            .cmd_tx
            .send(ControlCommand::TriggerReconcile { profile_id });
    }

    pub fn clear_conflicts(&self, profile_id: Option<String>) {
        let _ = self
            .cmd_tx
            .send(ControlCommand::ClearConflicts { profile_id });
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
    baseline_fingerprint: String,
    state_path: PathBuf,
    watcher: Option<ProfileWatcher>,
    state_label: String,
    files_synced: u64,
    bytes_synced: u64,
    conflicts: usize,
    reconciling: bool,
    /// Host-side view of whether the Guest mounted this profile. Only the Host drives
    /// reconciliation and `wait`, so the Guest starts as Mounted.
    peer_mount: PeerMount,
    /// Files sent in the current session, awaiting a `FileAck`. Lets the ack path confirm an
    /// untouched local file from its (size, mtime) instead of re-hashing it on the event loop.
    sent_files: HashMap<String, SentFile>,
}

#[derive(Debug, Clone, Copy)]
struct SentFile {
    size: u64,
    mtime_ns: i64,
    hash: [u8; 32],
    is_large: bool,
}

impl ActiveProfile {
    fn from_host_cfg(
        cfg: &ProfileConfig,
        state_dir: &Path,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
        previously_paused: bool,
    ) -> Result<(Self, Option<String>)> {
        let matcher = Arc::new(IgnoreMatcher::build(&cfg.presets, &cfg.custom_ignores)?);
        let root = PathBuf::from(&cfg.host_path);
        let state_path = BaselineIndex::state_file_path(state_dir, "host", &cfg.id);
        let fingerprint = cfg.path_identity();
        let loaded = BaselineIndex::load(&state_path, &fingerprint);
        let mut active = Self {
            id: cfg.id.clone(),
            name: cfg.name.clone(),
            root,
            enabled: cfg.enabled,
            paused: previously_paused,
            debounce_ms: cfg.debounce_ms,
            matcher,
            suppressor: Arc::new(EchoSuppressor::default()),
            baseline: loaded.index,
            baseline_fingerprint: fingerprint,
            state_path,
            watcher: None,
            state_label: if cfg.enabled {
                "就绪".into()
            } else {
                "已禁用".into()
            },
            files_synced: 0,
            bytes_synced: 0,
            conflicts: 0,
            reconciling: false,
            peer_mount: PeerMount::Pending,
            sent_files: HashMap::new(),
        };
        if loaded.was_reset {
            active.save_baseline();
        }
        if active.enabled && !active.paused {
            active.ensure_watcher(batch_tx);
        }
        Ok((active, loaded.notice))
    }

    fn from_guest_spec(
        spec: &GuestProfileSpec,
        state_dir: &Path,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
    ) -> Result<(Self, Option<String>)> {
        let matcher = Arc::new(IgnoreMatcher::build(&spec.presets, &spec.custom_ignores)?);
        let root = PathBuf::from(&spec.guest_path);
        if spec.enabled && !root.exists() {
            fs::create_dir_all(&root)?;
        }
        let state_path = BaselineIndex::state_file_path(state_dir, "guest", &spec.id);
        let fingerprint = if spec.path_identity.is_empty() {
            format!("guest={}", spec.guest_path)
        } else {
            spec.path_identity.clone()
        };
        let loaded = BaselineIndex::load(&state_path, &fingerprint);
        let mut active = Self {
            id: spec.id.clone(),
            name: spec.name.clone(),
            root,
            enabled: spec.enabled,
            paused: false,
            debounce_ms: spec.debounce_ms,
            matcher,
            suppressor: Arc::new(EchoSuppressor::default()),
            baseline: loaded.index,
            baseline_fingerprint: fingerprint,
            state_path,
            watcher: None,
            state_label: if spec.enabled {
                "就绪".into()
            } else {
                "已禁用".into()
            },
            files_synced: 0,
            bytes_synced: 0,
            conflicts: 0,
            reconciling: false,
            peer_mount: PeerMount::Mounted,
            sent_files: HashMap::new(),
        };
        if loaded.was_reset {
            active.save_baseline();
        }
        if active.enabled {
            active.ensure_watcher(batch_tx);
        }
        Ok((active, loaded.notice))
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
        self.watcher
            .as_ref()
            .map(|w| w.pending_count())
            .unwrap_or(0)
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
        if let Err(e) = self
            .baseline
            .save(&self.state_path, &self.baseline_fingerprint)
        {
            tracing::error!("保存同步基线失败 ({}): {}", self.state_path.display(), e);
        }
    }
}

struct IncomingTransfer {
    profile_id: String,
    rel_path: String,
    temp_path: PathBuf,
    file: File,
    hasher: blake3::Hasher,
    expected_hash: [u8; 32],
    total_size: u64,
    mtime_ns: i64,
    base_hash: Option<[u8; 32]>,
    bytes_written: u64,
    generation: u64,
}

struct PendingReconcile {
    host_map: HashMap<String, FileMeta>,
    guest_map: HashMap<String, FileMeta>,
    host_hashes: HashMap<String, [u8; 32]>,
    generation: u64,
}

struct SharedState {
    role: PeerRole,
    state_dir: PathBuf,
    snapshot: Arc<RwLock<EngineSnapshot>>,
    repaint_cb: RepaintCb,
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
    pending_barriers: HashMap<u64, PendingBarrier>,
    /// Barriers received from the peer: acknowledged only after our own local work has drained.
    incoming_barriers: Vec<(u64, Option<String>)>,
    /// Handshake state for the current wire session.
    session_ready: bool,
    /// Data-plane readiness. On the Host this is true once the Guest passed authentication; on
    /// the Guest it flips only when the Host sends the first `ApplyProfiles`, proving the proof
    /// was accepted. Local changes and `wait` must not run before this is true.
    data_ready: bool,
    session_nonce: u64,
    /// Bumped whenever profiles are replaced or invalidated. Work tagged with an older generation
    /// (reconcile plans, incoming transfers) is discarded rather than applied to new directories.
    config_generation: u64,
    /// Local send failures waiting for a retry.
    retries: HashMap<(String, String), RetryEntry>,
}

impl SharedState {
    fn new(
        role: PeerRole,
        config: AppConfig,
        state_dir: PathBuf,
        snapshot: Arc<RwLock<EngineSnapshot>>,
        repaint_cb: RepaintCb,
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
            incoming_barriers: Vec::new(),
            session_ready: false,
            data_ready: false,
            session_nonce: 0,
            config_generation: 1,
            retries: HashMap::new(),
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

    /// Drop per-connection state when a wire session ends: in-flight uploads, pending
    /// reconcile hashes, received barriers, and waiters whose ack can never arrive.
    fn end_session(&mut self, reason: &str) {
        self.session_ready = false;
        self.data_ready = false;
        self.incoming_barriers.clear();
        self.abort_incoming_transfers(None);
        self.cancel_reconciles(None);
        self.retries.clear();
        for p in self.profiles.values_mut() {
            p.sent_files.clear();
            p.peer_mount = PeerMount::Pending;
        }
        for (_, barrier) in self.pending_barriers.drain() {
            let _ = barrier.reply.send(Err(anyhow!("{}", reason)));
        }
    }

    fn abort_incoming_transfers(&mut self, profile_filter: Option<&str>) {
        let ids: Vec<u64> = self
            .incoming_transfers
            .iter()
            .filter(|(_, t)| profile_filter.is_none_or(|pid| pid == t.profile_id))
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            if let Some(t) = self.incoming_transfers.remove(&id) {
                drop(t.file);
                let _ = fs::remove_file(&t.temp_path);
            }
        }
    }

    fn cancel_reconciles(&mut self, profile_filter: Option<&str>) {
        let ids: Vec<String> = self
            .pending_reconciles
            .keys()
            .filter(|pid| profile_filter.is_none_or(|filter| filter == pid.as_str()))
            .cloned()
            .collect();
        for pid in ids {
            self.pending_reconciles.remove(&pid);
            if let Some(p) = self.profiles.get_mut(&pid) {
                p.reconciling = false;
            }
        }
    }

    fn clear_retries(&mut self, profile_filter: Option<&str>) {
        self.retries
            .retain(|(pid, _), _| profile_filter.is_none_or(|filter| filter != pid.as_str()));
    }

    fn bump_config_generation(&mut self) {
        self.config_generation = self.config_generation.wrapping_add(1);
    }

    fn load_host_profiles(&mut self, cfg: AppConfig, batch_tx: &mpsc::UnboundedSender<WatchBatch>) {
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
        self.bump_config_generation();
        self.abort_incoming_transfers(None);
        self.cancel_reconciles(None);
        self.clear_retries(None);
        self.profiles.clear();
        self.profile_order.clear();

        for pcfg in &cfg.profiles {
            let paused = old_paused.get(&pcfg.id).copied().unwrap_or(false);
            match ActiveProfile::from_host_cfg(pcfg, &self.state_dir, batch_tx, paused) {
                Ok((mut active, baseline_notice)) => {
                    if let Some(notice) = baseline_notice {
                        self.log(LogLevel::Warn, format!("[{}] {}", pcfg.name, notice));
                    }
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

    async fn apply_guest_profiles(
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
        self.bump_config_generation();
        self.abort_incoming_transfers(None);
        self.cancel_reconciles(None);
        self.clear_retries(None);
        self.profiles.clear();
        self.profile_order.clear();

        let mut acks: Vec<(String, bool, Option<String>)> = Vec::new();
        for spec in specs {
            let id = spec.id.clone();
            let name = spec.name.clone();
            match ActiveProfile::from_guest_spec(&spec, &self.state_dir, batch_tx) {
                Ok((mut active, baseline_notice)) => {
                    if let Some(notice) = baseline_notice {
                        self.log(LogLevel::Warn, format!("[{}] 虚拟机端: {}", name, notice));
                    }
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
                    acks.push((id, true, None));
                }
                Err(e) => {
                    let msg = format!("挂载工程 [{}] ({}) 失败: {}", name, spec.guest_path, e);
                    self.log(LogLevel::Error, msg.clone());
                    acks.push((id, false, Some(msg)));
                }
            }
        }
        self.sync_snapshot();
        for (profile_id, ok, error) in acks {
            if out_tx
                .send(WireMessage::ProfileAck {
                    profile_id,
                    ok,
                    error,
                })
                .await
                .is_err()
            {
                break;
            }
        }
    }

    async fn push_profiles_to_guest(&mut self, out_tx: &mpsc::Sender<WireMessage>) {
        for p in self.profiles.values_mut() {
            p.peer_mount = PeerMount::Pending;
        }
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
        let _ = out_tx
            .send(WireMessage::ApplyProfiles { profiles: specs })
            .await;
    }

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
                SendOutcome::Handled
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
                    let data = match read_file_retry(&abs_path) {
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
                    SendOutcome::Handled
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
                    SendOutcome::Handled
                }
            }
        }
    }

    /// Send a local path and feed transient failures into the retry queue. A successful dispatch
    /// clears any pending retry for the path; counters advance only after the peer acknowledges.
    async fn send_tracked(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        out_tx: &mpsc::Sender<WireMessage>,
        check_echo: bool,
    ) {
        match self
            .send_local_path(profile_id, rel_path, out_tx, check_echo)
            .await
        {
            SendOutcome::Handled => {
                self.retries
                    .remove(&(profile_id.to_string(), rel_path.to_string()));
            }
            SendOutcome::Retryable(error) => {
                self.log(
                    LogLevel::Warn,
                    format!("发送 {} 失败，稍后重试: {}", rel_path, error),
                );
                self.schedule_retry(profile_id, rel_path, &error);
            }
        }
    }

    fn schedule_retry(&mut self, profile_id: &str, rel_path: &str, error: &str) {
        let key = (profile_id.to_string(), rel_path.to_string());
        let previous = self.retries.get(&key).map(|r| r.attempts).unwrap_or(0);
        if previous >= MAX_SEND_RETRIES {
            self.retries.remove(&key);
            self.log(
                LogLevel::Error,
                format!(
                    "文件 {} 连续发送失败 {} 次，已放弃自动重试（下一次对账会再次尝试）: {}",
                    rel_path, previous, error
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
                due: Instant::now() + delay,
            },
        );
    }

    /// Retry local send failures whose backoff has elapsed. Called from the engine tick only while
    /// the session is data-ready.
    async fn run_due_retries(&mut self, out_tx: &mpsc::Sender<WireMessage>) {
        let now = Instant::now();
        let keys: Vec<(String, String)> = self
            .retries
            .iter()
            .filter(|(_, entry)| entry.due <= now)
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            if !self.profiles.contains_key(&key.0) {
                self.retries.remove(&key);
                continue;
            }
            // Keep the attempt count while sending, but make sure the entry cannot be picked up
            // again until this attempt finishes and either clears or reschedules it.
            if let Some(entry) = self.retries.get_mut(&key) {
                entry.due = now + SEND_RETRY_MAX;
            }
            self.send_tracked(&key.0, &key.1, out_tx, true).await;
        }
    }

    /// Apply an incoming small-file payload and report whether the sender can treat the path as
    /// handled. Receiver-side checks (enabled state, ignore rules, content hash, conflict backup)
    /// all run before anything is overwritten.
    #[allow(clippy::too_many_arguments)]
    async fn apply_remote_file_bytes(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        mtime_ns: i64,
        hash: [u8; 32],
        base_hash: Option<[u8; 32]>,
        data: &[u8],
        out_tx: &mpsc::Sender<WireMessage>,
    ) -> ApplyOutcome {
        let (root, direction, matcher) = {
            let Some(prof) = self.profiles.get(profile_id) else {
                return ApplyOutcome::Rejected("未找到同步工程映射".into());
            };
            if !prof.enabled || prof.paused {
                return ApplyOutcome::Rejected("目标工程已暂停或禁用".into());
            }
            (
                prof.root.clone(),
                match self.role {
                    PeerRole::Host => SyncDirection::GuestToHost,
                    PeerRole::Guest => SyncDirection::HostToGuest,
                },
                Arc::clone(&prof.matcher),
            )
        };
        let Ok(target) = safe_join(&root, rel_path) else {
            return ApplyOutcome::Rejected(format!("非法相对路径: {}", rel_path));
        };
        if matcher.is_ignored(rel_path, false) {
            return ApplyOutcome::Rejected(format!("路径被接收端忽略规则排除: {}", rel_path));
        }
        let actual_hash = *blake3::hash(data).as_bytes();
        if actual_hash != hash {
            return ApplyOutcome::Rejected(format!("内容哈希校验失败: {}", rel_path));
        }

        // Conflict check against local disk if file exists
        let mut overwrite_backup: Option<String> = None;
        if target.is_file() {
            let local_hash = match compute_blake3(&target) {
                Ok(hash) => hash,
                Err(e) => {
                    return ApplyOutcome::Rejected(format!(
                        "读取本地文件计算哈希失败 ({}): {}",
                        rel_path, e
                    ));
                }
            };
            if local_hash == hash {
                // Already identical!
                if let Some(prof) = self.profiles.get_mut(profile_id) {
                    prof.baseline.upsert(
                        rel_path.to_string(),
                        BaselineEntry {
                            size: data.len() as u64,
                            mtime_ns,
                            hash,
                        },
                    );
                }
                return ApplyOutcome::Applied;
            }

            let base_matches_local = self
                .profiles
                .get(profile_id)
                .and_then(|p| p.baseline.get(rel_path))
                .map(|b| b.hash == local_hash)
                .unwrap_or(false)
                || base_hash == Some(local_hash);

            if !base_matches_local {
                // Both sides diverged. A failed backup must abort the overwrite; NEVER continue
                // without one, otherwise the losing version is gone for good.
                let local_mtime = fs::metadata(&target)
                    .map(|m| metadata_mtime_ns(&m))
                    .unwrap_or(0);
                if local_mtime > mtime_ns {
                    // Local is newer: save incoming as conflict copy and push local back.
                    let backup_rel =
                        match write_incoming_conflict_copy(&root, rel_path, data, mtime_ns) {
                            Ok(Some(backup_rel)) => backup_rel,
                            Ok(None) => {
                                return ApplyOutcome::Rejected(format!(
                                    "保存远端冲突副本失败 ({}): 未生成备份",
                                    rel_path
                                ));
                            }
                            Err(e) => {
                                return ApplyOutcome::Rejected(format!(
                                    "保存远端冲突副本失败 ({}): {}",
                                    rel_path, e
                                ));
                            }
                        };
                    self.record_conflict(profile_id, rel_path, &backup_rel);
                    self.send_tracked(profile_id, rel_path, out_tx, false).await;
                    return ApplyOutcome::Superseded;
                } else {
                    match save_conflict_copy(&root, rel_path) {
                        Ok(Some(backup_rel)) => overwrite_backup = Some(backup_rel),
                        Ok(None) => {
                            return ApplyOutcome::Rejected(format!(
                                "保存本地冲突副本失败 ({}): 未生成备份",
                                rel_path
                            ));
                        }
                        Err(e) => {
                            return ApplyOutcome::Rejected(format!(
                                "保存本地冲突副本失败 ({}): {}",
                                rel_path, e
                            ));
                        }
                    }
                }
            }
        } else if target.exists() {
            return ApplyOutcome::Rejected(format!("目标路径已存在且不是普通文件: {}", rel_path));
        }

        let action = if overwrite_backup.is_some() {
            "冲突覆盖"
        } else {
            "接收"
        };
        let mut write_error: Option<String> = None;
        let mut applied_name: Option<String> = None;
        {
            let Some(prof) = self.profiles.get_mut(profile_id) else {
                return ApplyOutcome::Rejected("工程映射在写入期间被移除".into());
            };
            prof.suppressor.record_write(rel_path, hash);
            match atomic_write_bytes(&prof.root, rel_path, data, mtime_ns) {
                Ok(()) => {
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
                    applied_name = Some(prof.name.clone());
                }
                Err(e) => {
                    write_error = Some(format!("写入 {} 失败: {}", rel_path, e));
                }
            }
        }
        if let Some(err) = write_error {
            self.log(LogLevel::Error, err.clone());
            return ApplyOutcome::Rejected(err);
        }
        if let Some(pname) = applied_name {
            self.record_activity(
                profile_id,
                &pname,
                rel_path,
                direction,
                action,
                data.len() as u64,
            );
        }
        if let Some(backup_rel) = overwrite_backup {
            self.record_conflict(profile_id, rel_path, &backup_rel);
        }
        ApplyOutcome::Applied
    }

    fn apply_remote_delete(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        base_hash: Option<[u8; 32]>,
    ) -> std::result::Result<bool, String> {
        let Some(prof) = self.profiles.get(profile_id) else {
            return Err("未找到同步工程映射".into());
        };
        if !prof.enabled || prof.paused {
            return Err("目标工程已暂停或禁用".into());
        }
        if prof.matcher.is_ignored(rel_path, false) || prof.matcher.is_ignored(rel_path, true) {
            return Err(format!("路径被接收端忽略规则排除: {}", rel_path));
        }
        let pname = prof.name.clone();
        let direction = match self.role {
            PeerRole::Host => SyncDirection::GuestToHost,
            PeerRole::Guest => SyncDirection::HostToGuest,
        };
        // Safety guard: never delete local work that diverged from what we last synced.
        // This also covers whole-directory deletions, unknown baselines, and local symlinks.
        local_delete_is_safe(prof, rel_path, base_hash)?;

        let mut deleted = false;
        let mut delete_error: Option<String> = None;
        {
            let Some(prof) = self.profiles.get_mut(profile_id) else {
                return Err("工程映射在删除期间被移除".into());
            };
            prof.suppressor.record_delete(rel_path);
            match safe_delete_path(&prof.root, rel_path) {
                Ok(was_deleted) => {
                    prof.baseline.remove(rel_path);
                    prof.baseline.remove_prefix(rel_path);
                    if was_deleted {
                        prof.files_synced += 1;
                    }
                    deleted = was_deleted;
                }
                Err(e) => {
                    delete_error = Some(format!("删除 {} 失败: {}", rel_path, e));
                }
            }
        }
        if let Some(err) = delete_error {
            return Err(err);
        } else if deleted {
            self.record_activity(profile_id, &pname, rel_path, direction, "远端删除", 0);
        }
        Ok(deleted)
    }

    async fn start_host_reconcile(&mut self, profile_id: &str, out_tx: &mpsc::Sender<WireMessage>) {
        if self.global_paused {
            return;
        }
        let is_host = self.role == PeerRole::Host;
        let mut refused: Option<(String, String)> = None;
        if let Some(prof) = self.profiles.get_mut(profile_id) {
            if !prof.enabled || prof.paused || !prof.root.exists() {
                return;
            }
            if is_host {
                match &prof.peer_mount {
                    PeerMount::Mounted => {}
                    PeerMount::Pending => return,
                    PeerMount::Failed(reason) => {
                        refused = Some((prof.name.clone(), reason.clone()));
                    }
                }
            }
            if refused.is_none() {
                prof.reconciling = true;
            }
        }
        if let Some((name, reason)) = refused {
            self.log(
                LogLevel::Warn,
                format!("[{}] 对端挂载失败，跳过全量对账: {}", name, reason),
            );
            return;
        }
        self.sync_snapshot();
        if out_tx
            .send(WireMessage::ManifestRequest {
                profile_id: profile_id.to_string(),
            })
            .await
            .is_err()
        {
            if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.reconciling = false;
            }
        }
    }

    async fn handle_manifest_response(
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
                let base_matches_both = prof.baseline.get(path).is_some_and(|b| {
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
                generation: self.config_generation,
            },
        );

        if guest_hash_req.is_empty() {
            self.finalize_reconcile(profile_id, Vec::new(), out_tx)
                .await;
        } else {
            let _ = out_tx
                .send(WireMessage::HashRequest {
                    profile_id: profile_id.to_string(),
                    paths: guest_hash_req,
                })
                .await;
        }
    }

    async fn finalize_reconcile(
        &mut self,
        profile_id: &str,
        guest_hash_pairs: Vec<(String, Option<[u8; 32]>)>,
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        let Some(rec) = self.pending_reconciles.remove(profile_id) else {
            return;
        };
        let profile_active = self
            .profiles
            .get(profile_id)
            .is_some_and(|p| p.enabled && !p.paused);
        if rec.generation != self.config_generation || self.global_paused || !profile_active {
            if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.reconciling = false;
            }
            self.log(
                LogLevel::Info,
                "对账已取消：配置、映射或暂停状态在往返期间发生变化".to_string(),
            );
            self.sync_snapshot();
            return;
        }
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
        let mut type_conflicts: Vec<String> = Vec::new();
        let mut reconcile_errors: Vec<String> = Vec::new();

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
                            if h.is_dir != g.is_dir {
                                type_conflicts.push(path);
                            }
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
                                        match save_conflict_copy(&prof.root, &path) {
                                            Ok(Some(bk)) => {
                                                conflicts_to_log.push((path.clone(), bk));
                                                pull_list.push(path);
                                            }
                                            Ok(None) => reconcile_errors.push(format!(
                                                "保存本地冲突副本失败 ({}): 未生成备份，已跳过覆盖",
                                                path
                                            )),
                                            Err(e) => reconcile_errors.push(format!(
                                                "保存本地冲突副本失败 ({}): {}，已跳过覆盖",
                                                path, e
                                            )),
                                        }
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
        for err in reconcile_errors {
            self.log(LogLevel::Error, err);
        }
        for p in type_conflicts {
            self.log(
                LogLevel::Warn,
                format!(
                    "路径类型冲突（一端为文件、另一端为目录），未自动处理: {}",
                    p
                ),
            );
        }

        for d in create_dir_guest {
            let _ = out_tx
                .send(WireMessage::DirCreate {
                    profile_id: profile_id.to_string(),
                    rel_path: d,
                })
                .await;
        }
        let delete_on_guest_cnt = delete_on_guest.len();
        for (p, bh) in delete_on_guest {
            // The baseline entry stays until the receiver acknowledges the delete, so a lost
            // message or a refused delete is re-evaluated by the next reconciliation instead of
            // being silently treated as done.
            let _ = out_tx
                .send(WireMessage::PathDelete {
                    profile_id: profile_id.to_string(),
                    rel_path: p.clone(),
                    base_hash: bh,
                })
                .await;
        }

        let push_cnt = push_list.len();
        let pull_cnt = pull_list.len();
        for p in push_list {
            self.send_tracked(profile_id, &p, out_tx, false).await;
        }
        for p in pull_list {
            let _ = out_tx
                .send(WireMessage::FilePullRequest {
                    profile_id: profile_id.to_string(),
                    rel_path: p,
                })
                .await;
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
                    delete_on_host.len() + delete_on_guest_cnt
                ),
            );
        }
        self.sync_snapshot();
    }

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
                self.session_ready = true;
                self.data_ready = true;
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
                self.session_ready = true;
                self.data_ready = false;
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

    fn handle_file_ack(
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
            self.log(
                LogLevel::Warn,
                format!(
                    "[{}] 对端拒绝接收 {}: {}",
                    pname,
                    rel_path,
                    error.unwrap_or("未知错误")
                ),
            );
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

    fn handle_path_ack(&mut self, profile_id: &str, rel_path: &str, ok: bool, error: Option<&str>) {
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
            self.log(
                LogLevel::Warn,
                format!(
                    "[{}] 对端拒绝删除 {}: {}",
                    pname,
                    rel_path,
                    error.unwrap_or("未知错误")
                ),
            );
            return;
        }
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

    async fn send_file_ack(
        &self,
        out_tx: &mpsc::Sender<WireMessage>,
        profile_id: &str,
        rel_path: &str,
        hash: [u8; 32],
        ok: bool,
        error: Option<String>,
    ) {
        let _ = out_tx
            .send(WireMessage::FileAck {
                profile_id: profile_id.to_string(),
                rel_path: rel_path.to_string(),
                hash,
                ok,
                error,
            })
            .await;
    }

    async fn finish_incoming_transfer(
        &mut self,
        transfer_id: u64,
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        let Some(mut t) = self.incoming_transfers.remove(&transfer_id) else {
            // The start was already rejected (and reported) or the session was reset.
            return;
        };
        let _ = t.file.flush();
        drop(t.file);
        let actual = *t.hasher.finalize().as_bytes();
        if t.generation != self.config_generation {
            let _ = fs::remove_file(&t.temp_path);
            self.send_file_ack(
                out_tx,
                &t.profile_id,
                &t.rel_path,
                t.expected_hash,
                false,
                Some("配置已变更，传输已取消".into()),
            )
            .await;
            return;
        }
        if actual != t.expected_hash {
            let _ = fs::remove_file(&t.temp_path);
            let err = format!("大文件校验不匹配: {}", t.rel_path);
            self.log(LogLevel::Error, err.clone());
            self.send_file_ack(
                out_tx,
                &t.profile_id,
                &t.rel_path,
                t.expected_hash,
                false,
                Some(err),
            )
            .await;
            return;
        }
        if t.bytes_written != t.total_size {
            let _ = fs::remove_file(&t.temp_path);
            let err = format!(
                "大文件长度不匹配: {} (期望 {}, 实际 {})",
                t.rel_path, t.total_size, t.bytes_written
            );
            self.log(LogLevel::Error, err.clone());
            self.send_file_ack(out_tx, &t.profile_id, &t.rel_path, actual, false, Some(err))
                .await;
            return;
        }
        let (active, root, matcher, pname, direction) = match self.profiles.get(&t.profile_id) {
            Some(p) => (
                p.enabled && !p.paused,
                p.root.clone(),
                Arc::clone(&p.matcher),
                p.name.clone(),
                match self.role {
                    PeerRole::Host => SyncDirection::GuestToHost,
                    PeerRole::Guest => SyncDirection::HostToGuest,
                },
            ),
            None => {
                let _ = fs::remove_file(&t.temp_path);
                self.send_file_ack(
                    out_tx,
                    &t.profile_id,
                    &t.rel_path,
                    actual,
                    false,
                    Some("未找到同步工程映射".into()),
                )
                .await;
                return;
            }
        };
        if !active {
            let _ = fs::remove_file(&t.temp_path);
            self.send_file_ack(
                out_tx,
                &t.profile_id,
                &t.rel_path,
                actual,
                false,
                Some("目标工程已暂停或禁用".into()),
            )
            .await;
            return;
        }
        if matcher.is_ignored(&t.rel_path, false) {
            let _ = fs::remove_file(&t.temp_path);
            self.send_file_ack(
                out_tx,
                &t.profile_id,
                &t.rel_path,
                actual,
                false,
                Some("路径被接收端忽略规则排除".into()),
            )
            .await;
            return;
        }
        let target = match safe_join(&root, &t.rel_path) {
            Ok(target) => target,
            Err(e) => {
                let _ = fs::remove_file(&t.temp_path);
                self.send_file_ack(
                    out_tx,
                    &t.profile_id,
                    &t.rel_path,
                    actual,
                    false,
                    Some(format!("非法相对路径: {}", e)),
                )
                .await;
                return;
            }
        };
        if target.exists() && !target.is_file() {
            let _ = fs::remove_file(&t.temp_path);
            self.send_file_ack(
                out_tx,
                &t.profile_id,
                &t.rel_path,
                actual,
                false,
                Some(format!("目标路径已存在且不是普通文件: {}", t.rel_path)),
            )
            .await;
            return;
        }

        let mut conflict_backup: Option<String> = None;
        if target.is_file() {
            let local_hash = match compute_blake3(&target) {
                Ok(hash) => hash,
                Err(e) => {
                    let _ = fs::remove_file(&t.temp_path);
                    self.send_file_ack(
                        out_tx,
                        &t.profile_id,
                        &t.rel_path,
                        actual,
                        false,
                        Some(format!("读取本地文件计算哈希失败: {}", e)),
                    )
                    .await;
                    return;
                }
            };
            if local_hash == actual {
                if let Some(prof) = self.profiles.get_mut(&t.profile_id) {
                    prof.baseline.upsert(
                        t.rel_path.clone(),
                        BaselineEntry {
                            size: t.bytes_written,
                            mtime_ns: t.mtime_ns,
                            hash: actual,
                        },
                    );
                }
                let _ = fs::remove_file(&t.temp_path);
                self.send_file_ack(out_tx, &t.profile_id, &t.rel_path, actual, true, None)
                    .await;
                self.sync_snapshot();
                return;
            }

            let base_ok = self
                .profiles
                .get(&t.profile_id)
                .and_then(|p| p.baseline.get(&t.rel_path))
                .map(|b| b.hash == local_hash)
                .unwrap_or(false)
                || t.base_hash == Some(local_hash);
            if !base_ok {
                // Same newest-mtime-wins policy as the small-file path. Any failed backup
                // aborts the overwrite instead of losing the local version.
                let local_mtime = fs::metadata(&target)
                    .map(|m| metadata_mtime_ns(&m))
                    .unwrap_or(0);
                if local_mtime > t.mtime_ns {
                    match save_temp_conflict_copy(&root, &t.rel_path, &t.temp_path, t.mtime_ns) {
                        Ok(backup_rel) => {
                            let _ = fs::remove_file(&t.temp_path);
                            self.record_conflict(&t.profile_id, &t.rel_path, &backup_rel);
                            self.send_tracked(&t.profile_id, &t.rel_path, out_tx, false)
                                .await;
                            self.send_file_ack(
                                out_tx,
                                &t.profile_id,
                                &t.rel_path,
                                actual,
                                true,
                                None,
                            )
                            .await;
                            self.sync_snapshot();
                            return;
                        }
                        Err(e) => {
                            let _ = fs::remove_file(&t.temp_path);
                            self.send_file_ack(
                                out_tx,
                                &t.profile_id,
                                &t.rel_path,
                                actual,
                                false,
                                Some(format!("保存远端冲突副本失败: {}", e)),
                            )
                            .await;
                            return;
                        }
                    }
                } else {
                    match save_conflict_copy(&root, &t.rel_path) {
                        Ok(Some(backup_rel)) => conflict_backup = Some(backup_rel),
                        Ok(None) => {
                            let _ = fs::remove_file(&t.temp_path);
                            self.send_file_ack(
                                out_tx,
                                &t.profile_id,
                                &t.rel_path,
                                actual,
                                false,
                                Some("保存本地冲突副本失败: 未生成备份".into()),
                            )
                            .await;
                            return;
                        }
                        Err(e) => {
                            let _ = fs::remove_file(&t.temp_path);
                            self.send_file_ack(
                                out_tx,
                                &t.profile_id,
                                &t.rel_path,
                                actual,
                                false,
                                Some(format!("保存本地冲突副本失败: {}", e)),
                            )
                            .await;
                            return;
                        }
                    }
                }
            }
        }

        let action = if conflict_backup.is_some() {
            "冲突覆盖"
        } else {
            "大文件接收"
        };
        let mut write_error: Option<String> = None;
        {
            let Some(prof) = self.profiles.get_mut(&t.profile_id) else {
                let _ = fs::remove_file(&t.temp_path);
                return;
            };
            prof.suppressor.record_write(&t.rel_path, actual);
            match commit_temp_file(&t.temp_path, &target, t.mtime_ns) {
                Ok(()) => {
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
                }
                Err(e) => {
                    write_error = Some(format!("落盘大文件 {} 失败: {}", t.rel_path, e));
                }
            }
        }
        if let Some(err) = write_error {
            self.log(LogLevel::Error, err.clone());
            self.send_file_ack(out_tx, &t.profile_id, &t.rel_path, actual, false, Some(err))
                .await;
            return;
        }
        self.record_activity(
            &t.profile_id,
            &pname,
            &t.rel_path,
            direction,
            action,
            t.bytes_written,
        );
        if let Some(bk) = conflict_backup {
            self.record_conflict(&t.profile_id, &t.rel_path, &bk);
        }
        self.send_file_ack(out_tx, &t.profile_id, &t.rel_path, actual, true, None)
            .await;
        self.sync_snapshot();
    }

    async fn handle_wire_message(
        &mut self,
        msg: WireMessage,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
        out_tx: &mpsc::Sender<WireMessage>,
    ) -> SessionFlow {
        if !self.session_ready {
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
                    self.data_ready = true;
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
            WireMessage::ManifestRequest { profile_id } => {
                if let Some(prof) = self.profiles.get(&profile_id) {
                    let entries = scan_directory(&prof.root, &prof.matcher).unwrap_or_default();
                    let _ = out_tx
                        .send(WireMessage::ManifestResponse {
                            profile_id,
                            entries,
                        })
                        .await;
                }
                SessionFlow::Continue
            }
            WireMessage::ManifestResponse {
                profile_id,
                entries,
            } => {
                self.handle_manifest_response(&profile_id, entries, out_tx)
                    .await;
                SessionFlow::Continue
            }
            WireMessage::HashRequest { profile_id, paths } => {
                let hashes: Vec<(String, Option<[u8; 32]>)> =
                    if let Some(prof) = self.profiles.get(&profile_id) {
                        let root = prof.root.clone();
                        paths
                            .par_iter()
                            .map(|rel| {
                                let h = safe_join(&root, rel)
                                    .ok()
                                    .and_then(|p| compute_blake3(&p).ok());
                                (rel.clone(), h)
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                let _ = out_tx
                    .send(WireMessage::HashResponse { profile_id, hashes })
                    .await;
                SessionFlow::Continue
            }
            WireMessage::HashResponse { profile_id, hashes } => {
                self.finalize_reconcile(&profile_id, hashes, out_tx).await;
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
                    ApplyOutcome::Applied | ApplyOutcome::Superseded => {
                        self.send_file_ack(out_tx, &profile_id, &rel_path, hash, true, None)
                            .await;
                    }
                    ApplyOutcome::Rejected(err) => {
                        if let Some(prof) = self.profiles.get(&profile_id) {
                            let pname = prof.name.clone();
                            self.log(
                                LogLevel::Warn,
                                format!("[{}] 拒绝接收 {}: {}", pname, rel_path, err),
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
                let (root, matcher, active) = match self.profiles.get(&profile_id) {
                    Some(prof) => (
                        prof.root.clone(),
                        Arc::clone(&prof.matcher),
                        prof.enabled && !prof.paused,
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
                            Some(format!("创建目录失败: {}", e)),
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
                            Some(format!("创建临时文件失败: {}", e)),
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
                        temp_path,
                        file,
                        hasher: blake3::Hasher::new(),
                        expected_hash: hash,
                        total_size,
                        mtime_ns,
                        base_hash,
                        bytes_written: 0,
                        generation: self.config_generation,
                    },
                );
                SessionFlow::Continue
            }
            WireMessage::FilePutChunk {
                transfer_id, data, ..
            } => {
                let mut failure: Option<(String, String, [u8; 32], String)> = None;
                if let Some(t) = self.incoming_transfers.get_mut(&transfer_id) {
                    if t.generation != self.config_generation {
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
                            format!("写入临时文件失败: {}", e),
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
                        format!("大文件接收失败 ({}): {}", rel_path, err),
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
                    if prof.enabled && !prof.paused && !prof.matcher.is_ignored(&rel_path, true) {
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
                                    pname, rel_path, err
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

    fn wait_state(&self, profile_filter: &Option<String>, batches_empty: bool) -> WaitState {
        let mut matched = 0usize;
        for p in self.profiles.values() {
            if let Some(filter) = profile_filter {
                if &p.id != filter && &p.name != filter {
                    continue;
                }
            }
            matched += 1;
            if !p.enabled || p.paused {
                continue;
            }
            if self.role == PeerRole::Host {
                match &p.peer_mount {
                    PeerMount::Pending => return WaitState::Busy,
                    PeerMount::Failed(_) => return WaitState::PeerFailed,
                    PeerMount::Mounted => {}
                }
            }
            if p.reconciling
                || p.pending_events() > 0
                || self.retries.keys().any(|(pid, _)| pid == &p.id)
            {
                return WaitState::Busy;
            }
        }
        if profile_filter.is_some() && matched == 0 {
            return WaitState::NotFound;
        }
        if !batches_empty {
            return WaitState::Busy;
        }
        WaitState::Idle
    }

    fn wait_failure_reason(&self, profile_filter: &Option<String>) -> Option<String> {
        for p in self.profiles.values() {
            if let Some(filter) = profile_filter {
                if &p.id != filter && &p.name != filter {
                    continue;
                }
            }
            if !p.enabled || p.paused {
                continue;
            }
            if self.role == PeerRole::Host {
                if let PeerMount::Failed(reason) = &p.peer_mount {
                    return Some(format!("对端工程 [{}] 挂载失败: {}", p.name, reason));
                }
            }
        }
        None
    }

    /// `None` means the local side is still busy; `Some(Ok(()))` means it is idle and can
    /// acknowledge a peer barrier; `Some(Err(_))` is a definitive failure to report to the peer.
    fn barrier_result(
        &self,
        profile_filter: &Option<String>,
        batches_empty: bool,
    ) -> Option<std::result::Result<(), String>> {
        match self.wait_state(profile_filter, batches_empty) {
            WaitState::Idle => Some(Ok(())),
            WaitState::Busy => None,
            WaitState::NotFound => Some(Err(format!(
                "未找到同步工程: {}",
                profile_filter.clone().unwrap_or_default()
            ))),
            WaitState::PeerFailed => Some(Err(self
                .wait_failure_reason(profile_filter)
                .unwrap_or_else(|| "对端工程挂载失败".into()))),
        }
    }
}

/// Identity of the configured profile topology. A change to any profile's path (or the set of
/// profiles) requires resetting both sides' baselines; the Host drops the wire session so no
/// message queued under the old mapping can be applied after the new mapping takes effect.
fn topology_signature(cfg: &AppConfig) -> Vec<(String, String, String)> {
    let mut entries: Vec<(String, String, String)> = cfg
        .profiles
        .iter()
        .map(|p| (p.id.clone(), p.host_path.clone(), p.guest_path.clone()))
        .collect();
    entries.sort();
    entries
}

fn write_incoming_conflict_copy(
    root: &Path,
    rel_path: &str,
    data: &[u8],
    mtime_ns: i64,
) -> Result<Option<String>> {
    let conflict_rel = unique_conflict_rel_path(root, rel_path)?;
    atomic_write_bytes(root, &conflict_rel, data, mtime_ns)?;
    Ok(Some(conflict_rel))
}

fn auth_proof_for(token: &str, nonce: u64) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(token.as_bytes());
    hasher.update(&nonce.to_le_bytes());
    *hasher.finalize().as_bytes()
}

/// Guard a remote delete: allow it only when every local file it would remove is unchanged
/// relative to the last synced baseline. Unknown baselines, locally modified files (including
/// files inside a directory being removed), and symlinks/junctions are protected.
fn local_delete_is_safe(
    prof: &ActiveProfile,
    rel_path: &str,
    base_hash: Option<[u8; 32]>,
) -> std::result::Result<(), String> {
    let target = safe_join(&prof.root, rel_path).map_err(|e| e.to_string())?;
    let Ok(meta) = fs::symlink_metadata(&target) else {
        return Ok(());
    };
    if meta.file_type().is_symlink() {
        return Err("目标是符号链接或联接点".into());
    }
    if meta.is_file() {
        let base = prof.baseline.get(rel_path);
        if base.is_none() && base_hash.is_none() {
            return Err("本地文件不在同步基线中".into());
        }
        let local_hash = compute_blake3(&target).map_err(|e| e.to_string())?;
        let unchanged =
            base.map(|b| b.hash == local_hash).unwrap_or(false) || base_hash == Some(local_hash);
        if !unchanged {
            return Err("本地文件有未同步修改".into());
        }
        return Ok(());
    }
    if meta.is_dir() {
        return local_dir_tree_unchanged(prof, rel_path, &target);
    }
    Err("未知的文件类型".into())
}

/// Recursively verify every file under a directory (including ignored files) is unchanged
/// relative to the baseline before a remote delete is allowed to remove the tree.
fn local_dir_tree_unchanged(
    prof: &ActiveProfile,
    rel_dir: &str,
    dir: &Path,
) -> std::result::Result<(), String> {
    let entries = fs::read_dir(dir).map_err(|e| format!("读取目录 {} 失败: {}", rel_dir, e))?;
    for entry in entries {
        let entry = entry.map_err(|e| e.to_string())?;
        let file_type = entry.file_type().map_err(|e| e.to_string())?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let rel = format!("{}/{}", rel_dir, name);
        if file_type.is_symlink() {
            return Err(format!("目录内 {} 是符号链接或联接点", rel));
        }
        if file_type.is_dir() {
            local_dir_tree_unchanged(prof, &rel, &entry.path())?;
        } else if file_type.is_file() {
            let Some(base) = prof.baseline.get(&rel) else {
                // Untracked local content (for example ignored build artifacts): refuse
                // without hashing the file first.
                return Err(format!("目录内 {} 不在同步基线中", rel));
            };
            let local_hash = compute_blake3(&entry.path()).map_err(|e| e.to_string())?;
            if base.hash != local_hash {
                return Err(format!("目录内 {} 有未同步修改", rel));
            }
        } else {
            return Err(format!("目录内 {} 是无法识别的文件类型", rel));
        }
    }
    Ok(())
}

fn machine_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "Windows".to_string())
}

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
                            state.run_due_retries(out_tx).await;
                        }

                        if state.data_ready && !session_dead {
                            // Acknowledge remote barriers only after our own local work drained.
                            let batches_empty = batch_rx.is_empty();
                            let barriers = std::mem::take(&mut state.incoming_barriers);
                            let mut still_waiting = Vec::new();
                            for (barrier_id, prof_filter) in barriers {
                                match state.barrier_result(&prof_filter, batches_empty) {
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
                            let batches_empty = batch_rx.is_empty();
                            let mut pending = std::mem::take(&mut deferred_waits);
                            let mut remaining = Vec::new();
                            while let Some((prof_filter, started, timeout, reply)) = pending.pop() {
                                if started.elapsed() >= timeout {
                                    let _ = reply.send(Err(anyhow!("等待同步超时 ({:?})", timeout)));
                                    continue;
                                }
                                match state.wait_state(&prof_filter, batches_empty) {
                                    WaitState::NotFound => {
                                        let _ = reply.send(Err(anyhow!(
                                            "未找到同步工程: {}",
                                            prof_filter.clone().unwrap_or_default()
                                        )));
                                    }
                                    WaitState::PeerFailed => {
                                        let _ = reply.send(Err(anyhow!(
                                            "{}",
                                            state
                                                .wait_failure_reason(&prof_filter)
                                                .unwrap_or_else(|| "对端工程挂载失败".into())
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
                            let batches_empty = batch_rx.is_empty();
                            let barriers = std::mem::take(&mut state.incoming_barriers);
                            let mut still_waiting = Vec::new();
                            for (barrier_id, prof_filter) in barriers {
                                match state.barrier_result(&prof_filter, batches_empty) {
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
                            let batches_empty = batch_rx.is_empty();
                            let mut pending = std::mem::take(&mut deferred_waits);
                            let mut remaining = Vec::new();
                            while let Some((prof_filter, started, timeout, reply)) = pending.pop() {
                                if started.elapsed() >= timeout {
                                    let _ = reply.send(Err(anyhow!("等待同步超时 ({:?})", timeout)));
                                    continue;
                                }
                                match state.wait_state(&prof_filter, batches_empty) {
                                    WaitState::NotFound => {
                                        let _ = reply.send(Err(anyhow!(
                                            "未找到同步工程: {}",
                                            prof_filter.clone().unwrap_or_default()
                                        )));
                                    }
                                    WaitState::PeerFailed => {
                                        let _ = reply.send(Err(anyhow!(
                                            "{}",
                                            state
                                                .wait_failure_reason(&prof_filter)
                                                .unwrap_or_else(|| "对端工程挂载失败".into())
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

#[cfg(test)]
mod tests {
    use super::*;

    fn test_profile(root: &Path) -> ActiveProfile {
        ActiveProfile {
            id: "p".into(),
            name: "p".into(),
            root: root.to_path_buf(),
            enabled: true,
            paused: false,
            debounce_ms: 60,
            matcher: Arc::new(IgnoreMatcher::build(&[], &[]).unwrap()),
            suppressor: Arc::new(EchoSuppressor::default()),
            baseline: BaselineIndex::default(),
            baseline_fingerprint: String::new(),
            state_path: PathBuf::new(),
            watcher: None,
            state_label: String::new(),
            files_synced: 0,
            bytes_synced: 0,
            conflicts: 0,
            reconciling: false,
            peer_mount: PeerMount::Mounted,
            sent_files: HashMap::new(),
        }
    }

    #[test]
    fn directory_delete_is_refused_when_any_file_diverged_from_baseline() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::create_dir_all(root.join("docs")).unwrap();
        let file = root.join("docs/a.txt");
        fs::write(&file, b"v1").unwrap();
        let mut prof = test_profile(root);
        prof.baseline.upsert(
            "docs/a.txt".into(),
            BaselineEntry {
                size: 2,
                mtime_ns: 0,
                hash: compute_blake3(&file).unwrap(),
            },
        );

        assert!(local_delete_is_safe(&prof, "docs", None).is_ok());

        fs::write(&file, b"local newer").unwrap();
        let err = local_delete_is_safe(&prof, "docs", None)
            .expect_err("modified file must block directory delete");
        assert!(err.contains("docs/a.txt"), "unexpected reason: {err}");

        // Refreshing the baseline allows the delete again.
        prof.baseline.upsert(
            "docs/a.txt".into(),
            BaselineEntry {
                size: 11,
                mtime_ns: 0,
                hash: compute_blake3(&file).unwrap(),
            },
        );
        assert!(local_delete_is_safe(&prof, "docs", None).is_ok());

        // A file with no baseline at all is unknown work and must not be deleted.
        fs::write(root.join("docs/untracked.txt"), b"?").unwrap();
        assert!(local_delete_is_safe(&prof, "docs", None).is_err());
    }

    #[test]
    fn file_delete_requires_known_unchanged_content() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(root.join("f.txt"), b"x").unwrap();
        let prof = test_profile(root);
        assert!(local_delete_is_safe(&prof, "f.txt", None).is_err());
        let h = compute_blake3(&root.join("f.txt")).unwrap();
        assert!(local_delete_is_safe(&prof, "f.txt", Some(h)).is_ok());
    }
}
