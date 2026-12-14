use super::{PeerMount, SharedState};
use crate::fs_ops::EchoSuppressor;
use crate::ignore_rules::IgnoreMatcher;
use crate::state::BaselineIndex;
use crate::watcher::{ProfileWatcher, WatchBatch};
use anyhow::{anyhow, Result};
use hvsync_protocol::{
    config::{normalize_path_identity, AppConfig, GuestProfileSpec, ProfileConfig},
    message::{ProfileRuntimeStatus, WireMessage},
    LogLevel,
};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::mpsc;

pub(super) struct ActiveProfile {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) root: PathBuf,
    pub(super) enabled: bool,
    pub(super) paused: bool,
    pub(super) debounce_ms: u64,
    pub(super) matcher: Arc<IgnoreMatcher>,
    pub(super) suppressor: Arc<EchoSuppressor>,
    pub(super) baseline: BaselineIndex,
    pub(super) baseline_fingerprint: String,
    pub(super) state_path: PathBuf,
    pub(super) watcher: Option<ProfileWatcher>,
    pub(super) state_label: String,
    pub(super) files_synced: u64,
    pub(super) bytes_synced: u64,
    pub(super) conflicts: usize,
    pub(super) reconciling: bool,
    /// When a second reconcile is requested while one is already in flight, queue one follow-up
    /// run after the current one finishes instead of sending concurrent `ManifestRequest`s.
    pub(super) reconcile_queued: bool,
    /// Per-profile generation bumped whenever this profile is replaced or paused, so stale
    /// in-flight work for one profile is discarded without disrupting other profiles.
    pub(super) generation: u64,
    /// Host-side view of whether the Guest mounted this profile. Only the Host drives
    /// reconciliation and `wait`, so the Guest starts as Mounted.
    pub(super) peer_mount: PeerMount,
    /// Files sent in the current session, awaiting a `FileAck`. Lets the ack path confirm an
    /// untouched local file from its (size, mtime) instead of re-hashing it on the event loop.
    pub(super) sent_files: HashMap<String, SentFile>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct SentFile {
    pub(super) size: u64,
    pub(super) mtime_ns: i64,
    pub(super) hash: [u8; 32],
    pub(super) is_large: bool,
}

impl ActiveProfile {
    pub(super) fn from_host_cfg(
        cfg: &ProfileConfig,
        state_dir: &Path,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
        previously_paused: bool,
        generation: u64,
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
            reconcile_queued: false,
            generation,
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

    pub(super) fn from_guest_spec(
        spec: &GuestProfileSpec,
        state_dir: &Path,
        batch_tx: &mpsc::UnboundedSender<WatchBatch>,
        generation: u64,
    ) -> Result<(Self, Option<String>)> {
        let matcher = Arc::new(IgnoreMatcher::build(&spec.presets, &spec.custom_ignores)?);
        let root = PathBuf::from(&spec.guest_path);
        if spec.enabled {
            if root.exists() {
                if !root.is_dir() {
                    return Err(anyhow!("目标路径已存在且不是目录: {}", root.display()));
                }
            } else {
                fs::create_dir_all(&root)?;
            }
        }
        let state_path = BaselineIndex::state_file_path(state_dir, "guest", &spec.id);
        let fingerprint = if spec.path_identity.is_empty() {
            format!("guest={}", normalize_path_identity(&spec.guest_path))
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
            reconcile_queued: false,
            generation,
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

    pub(super) fn local_root_error(&self) -> Option<String> {
        if !self.enabled || self.paused {
            return None;
        }
        match fs::metadata(&self.root) {
            Ok(meta) if meta.is_dir() => None,
            Ok(_) => Some(format!("路径已存在且不是目录: {}", self.root.display())),
            Err(e) => Some(format!("目录不可访问 ({}): {}", self.root.display(), e)),
        }
    }

    pub(super) fn ensure_watcher(&mut self, batch_tx: &mpsc::UnboundedSender<WatchBatch>) {
        if self.watcher.is_some() || !self.enabled || self.paused {
            return;
        }
        if !self.root.exists() {
            self.state_label = "目录不存在".into();
            return;
        }
        if !self.root.is_dir() {
            self.state_label = "路径不是目录".into();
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

    pub(super) fn stop_watcher(&mut self) {
        self.watcher = None;
    }

    pub(super) fn pending_events(&self) -> usize {
        self.watcher
            .as_ref()
            .map(|w| w.pending_count())
            .unwrap_or(0)
    }

    pub(super) fn runtime_status(&self) -> ProfileRuntimeStatus {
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

    pub(super) fn save_baseline(&self) {
        if let Err(e) = self
            .baseline
            .save(&self.state_path, &self.baseline_fingerprint)
        {
            tracing::error!("保存同步基线失败 ({}): {}", self.state_path.display(), e);
        }
    }
}

impl SharedState {
    pub(super) fn load_host_profiles(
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
        let generation = self.alloc_generation();
        self.abort_incoming_transfers(None);
        self.cancel_reconciles(None);
        self.clear_retries(None);
        self.profiles.clear();
        self.profile_order.clear();

        for pcfg in &cfg.profiles {
            let paused = old_paused.get(&pcfg.id).copied().unwrap_or(false);
            match ActiveProfile::from_host_cfg(pcfg, &self.state_dir, batch_tx, paused, generation)
            {
                Ok((mut active, baseline_notice)) => {
                    if let Some(notice) = baseline_notice {
                        self.log(LogLevel::Warn, format!("[{}] {}", pcfg.name, notice));
                    }
                    if let Some(root_err) = active.local_root_error() {
                        self.log(
                            LogLevel::Error,
                            format!("[{}] 本地根目录无效: {}", pcfg.name, root_err),
                        );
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

    pub(super) async fn apply_guest_profiles(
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
        let generation = self.alloc_generation();
        self.abort_incoming_transfers(None);
        self.cancel_reconciles(None);
        self.clear_retries(None);
        self.profiles.clear();
        self.profile_order.clear();

        let mut acks: Vec<(String, bool, Option<String>)> = Vec::new();
        for spec in specs {
            let id = spec.id.clone();
            let name = spec.name.clone();
            match ActiveProfile::from_guest_spec(&spec, &self.state_dir, batch_tx, generation) {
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

    pub(super) async fn push_profiles_to_guest(&mut self, out_tx: &mpsc::Sender<WireMessage>) {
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
}

/// Identity of the configured profile topology. A change to any profile's path (or the set of
/// profiles) requires resetting both sides' baselines; the Host drops the wire session so no
/// message queued under the old mapping can be applied after the new mapping takes effect.
pub(super) fn topology_signature(cfg: &AppConfig) -> Vec<(String, String)> {
    let mut entries: Vec<(String, String)> = cfg
        .profiles
        .iter()
        .map(|p| (p.id.clone(), p.path_identity()))
        .collect();
    entries.sort();
    entries
}
