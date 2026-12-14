mod guest;
mod host;
mod profile;
mod protocol;
mod receive;
mod reconcile;
mod send;
mod session;

pub use guest::{run_guest_daemon, start_guest_engine};
pub use host::start_host_engine;

use crate::watcher::WatchBatch;
use anyhow::{anyhow, Result};
use chrono::Local;
use hvsync_protocol::{
    config::AppConfig,
    message::{FileMeta, IpcRequest, IpcResponse, PeerRole},
    snapshot::{EngineSnapshot, MAX_ACTIVITY_ENTRIES, MAX_CONFLICT_ENTRIES, MAX_LOG_ENTRIES},
    ActivityEntry, ConflictRecord, LogEntry, LogLevel, SyncDirection,
};
use profile::ActiveProfile;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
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
/// Upper bound for one reconciliation round-trip while *waiting on the peer* (manifest or hash
/// response). Local scanning/hashing time is not counted, so large trees are not cancelled.
const RECONCILE_TIMEOUT: Duration = Duration::from_secs(300);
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

/// Wire-session state. `AwaitingData` is the Guest after sending its Hello: the connection is
/// authenticated enough to accept control messages but sync work must wait for `ApplyProfiles`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum SessionPhase {
    #[default]
    Disconnected,
    Handshaking,
    AwaitingData,
    Ready,
}

impl SessionPhase {
    fn session_ready(self) -> bool {
        matches!(self, Self::AwaitingData | Self::Ready)
    }

    fn data_ready(self) -> bool {
        matches!(self, Self::Ready)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitState {
    Idle,
    Busy,
    NotFound,
    Failed,
}

#[derive(Debug)]
enum SendOutcome {
    /// A file or deletion message was queued; the peer's `FileAck`/`PathAck` retires the retry
    /// entry for this path.
    AwaitingAck,
    /// Nothing that needs an acknowledgement was sent (echo suppression, ignored path,
    /// directory creation, profile paused/disabled).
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
    /// `None` while the dispatched attempt is waiting for the peer's ack; otherwise the next
    /// time the path should be resent. Keeping the entry across dispatch preserves the attempt
    /// count until the peer confirms success.
    due: Option<Instant>,
    check_echo: bool,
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

struct IncomingTransfer {
    profile_id: String,
    rel_path: String,
    target: PathBuf,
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

struct InFlightReconcile {
    reconcile_id: u64,
    generation: u64,
    started: Instant,
}

struct PendingReconcile {
    reconcile_id: u64,
    host_map: HashMap<String, FileMeta>,
    guest_map: HashMap<String, FileMeta>,
    host_hashes: HashMap<String, [u8; 32]>,
    /// Paths the host asked the peer to hash. A missing hash at finalize therefore means the
    /// file was locked/unreadable, not that the baseline fast-path skipped hashing.
    hash_requested: HashSet<String>,
    generation: u64,
    started: Instant,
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
    next_reconcile_id: u64,
    incoming_transfers: HashMap<u64, IncomingTransfer>,
    /// In-flight `ManifestRequest`s awaiting a `ManifestResponse`, tagged with their unique
    /// `reconcile_id`, per-profile generation and start time for timeout enforcement.
    reconcile_requests: HashMap<String, InFlightReconcile>,
    pending_reconciles: HashMap<String, PendingReconcile>,
    pending_barriers: HashMap<u64, PendingBarrier>,
    /// Barriers received from the peer: acknowledged only after our own local work has drained.
    incoming_barriers: Vec<(u64, Option<String>)>,
    /// Handshake/data-plane state for the current wire session.
    session_phase: SessionPhase,
    session_nonce: u64,
    /// Monotonic counter supplying per-profile generation numbers whenever a profile is loaded,
    /// replaced, or paused. Work tagged with an older generation is discarded without affecting
    /// other untouched profiles.
    next_generation: u64,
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
            next_reconcile_id: 1,
            incoming_transfers: HashMap::new(),
            reconcile_requests: HashMap::new(),
            pending_reconciles: HashMap::new(),
            pending_barriers: HashMap::new(),
            incoming_barriers: Vec::new(),
            session_phase: SessionPhase::Disconnected,
            session_nonce: 0,
            next_generation: 1,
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
            .filter_map(|id| {
                self.profiles
                    .get(id)
                    .map(|p| p.runtime_status(self.is_reconciling(id)))
            })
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
        self.session_phase = SessionPhase::Disconnected;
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

    /// A profile is reconciling while either half of its round-trip is outstanding; no separate
    /// flag needs to be kept in sync with those maps.
    fn is_reconciling(&self, profile_id: &str) -> bool {
        self.reconcile_requests.contains_key(profile_id)
            || self.pending_reconciles.contains_key(profile_id)
    }

    fn cancel_reconciles(&mut self, profile_filter: Option<&str>) {
        let selected = |pid: &String| profile_filter.is_none_or(|filter| filter == pid.as_str());
        self.reconcile_requests.retain(|pid, _| !selected(pid));
        self.pending_reconciles.retain(|pid, _| !selected(pid));
        for p in self.profiles.values_mut() {
            if profile_filter.is_none_or(|filter| filter == p.id.as_str()) {
                p.reconcile_queued = false;
            }
        }
    }

    fn expire_stale_reconciles(&mut self, timeout: Duration) {
        let mut expired: HashSet<String> = self
            .reconcile_requests
            .iter()
            .filter(|(_, req)| req.started.elapsed() >= timeout)
            .map(|(pid, _)| pid.clone())
            .collect();
        for (pid, rec) in &self.pending_reconciles {
            if rec.started.elapsed() >= timeout {
                expired.insert(pid.clone());
            }
        }
        if expired.is_empty() {
            return;
        }
        for pid in expired {
            self.reconcile_requests.remove(&pid);
            self.pending_reconciles.remove(&pid);
            let pname = if let Some(p) = self.profiles.get_mut(&pid) {
                p.reconcile_queued = false;
                p.name.clone()
            } else {
                pid.clone()
            };
            self.log(
                LogLevel::Warn,
                format!("[{}] 全量对账超时 ({:?})，已自动取消", pname, timeout),
            );
        }
        self.sync_snapshot();
    }

    fn profile_accepts_remote(&self, prof: &ActiveProfile) -> bool {
        !self.global_paused && prof.enabled && !prof.paused
    }

    fn clear_retries(&mut self, profile_filter: Option<&str>) {
        self.retries
            .retain(|(pid, _), _| profile_filter.is_none_or(|filter| filter != pid.as_str()));
    }

    fn alloc_generation(&mut self) -> u64 {
        let gen = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1).max(1);
        gen
    }

    fn bump_profile_generation(&mut self, profile_id: &str) {
        let next = self.alloc_generation();
        if let Some(p) = self.profiles.get_mut(profile_id) {
            p.generation = next;
        }
    }

    fn bump_all_profile_generations(&mut self) {
        let next = self.alloc_generation();
        for p in self.profiles.values_mut() {
            p.generation = next;
        }
    }

    fn profile_generation(&self, profile_id: &str) -> Option<u64> {
        self.profiles.get(profile_id).map(|p| p.generation)
    }

    fn wait_state(
        &self,
        profile_filter: &Option<String>,
        batch_rx: &mpsc::UnboundedReceiver<WatchBatch>,
    ) -> WaitState {
        let mut matched = 0usize;
        for p in self.profiles.values() {
            if let Some(filter) = profile_filter {
                if &p.id != filter && &p.name != filter {
                    continue;
                }
            }
            matched += 1;
            if self.global_paused || !p.enabled || p.paused {
                continue;
            }
            if p.local_root_error().is_some() {
                return WaitState::Failed;
            }
            if self.role == PeerRole::Host {
                match &p.peer_mount {
                    PeerMount::Pending => return WaitState::Busy,
                    PeerMount::Failed(_) => return WaitState::Failed,
                    PeerMount::Mounted => {}
                }
            }
            if self.is_reconciling(&p.id)
                || p.pending_events() > 0
                || self.retries.keys().any(|(pid, _)| pid == &p.id)
            {
                return WaitState::Busy;
            }
        }
        if profile_filter.is_some() && matched == 0 {
            return WaitState::NotFound;
        }
        // Check `batch_rx.is_empty()` AFTER reading every watcher's `pending_events()` (Acquire).
        // Combined with the watcher sending into `batch_tx` BEFORE `fetch_sub(Release)`, this
        // guarantees no false-idle window during the watcher -> engine handoff.
        if !batch_rx.is_empty() {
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
            if self.global_paused || !p.enabled || p.paused {
                continue;
            }
            if let Some(err) = p.local_root_error() {
                return Some(format!("工程 [{}] 本地根目录无效: {}", p.name, err));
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
        batch_rx: &mpsc::UnboundedReceiver<WatchBatch>,
    ) -> Option<std::result::Result<(), String>> {
        match self.wait_state(profile_filter, batch_rx) {
            WaitState::Idle => Some(Ok(())),
            WaitState::Busy => None,
            WaitState::NotFound => Some(Err(format!(
                "未找到同步工程: {}",
                profile_filter.clone().unwrap_or_default()
            ))),
            WaitState::Failed => Some(Err(self
                .wait_failure_reason(profile_filter)
                .unwrap_or_else(|| "同步工程状态异常".into()))),
        }
    }
}
