use super::{InFlightReconcile, PeerMount, PendingReconcile, SharedState};
use crate::fs_ops::{
    compute_blake3, safe_delete_path, safe_join, save_conflict_copy, scan_directory,
};
use crate::state::BaselineEntry;
use hvsync_protocol::{
    message::{FileMeta, PeerRole, WireMessage},
    LogLevel,
};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;

impl SharedState {
    pub(super) async fn start_host_reconcile(
        &mut self,
        profile_id: &str,
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        if self.global_paused {
            return;
        }
        let is_host = self.role == PeerRole::Host;
        let reconciling = self.is_reconciling(profile_id);
        let mut refused: Option<(String, String)> = None;
        let mut root_err: Option<(String, String)> = None;
        let mut generation: Option<u64> = None;
        if let Some(prof) = self.profiles.get_mut(profile_id) {
            if !prof.enabled || prof.paused {
                return;
            }
            if let Some(err) = prof.local_root_error() {
                root_err = Some((prof.name.clone(), err));
            } else if reconciling {
                // Never issue concurrent ManifestRequests for the same profile: queue one
                // follow-up reconciliation to run once the active round finishes.
                prof.reconcile_queued = true;
                return;
            } else {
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
                    prof.reconcile_queued = false;
                    generation = Some(prof.generation);
                }
            }
        }
        if let Some((name, err)) = root_err {
            self.log(
                LogLevel::Error,
                format!("[{}] 本地根目录无效，跳过全量对账: {}", name, err),
            );
            return;
        }
        if let Some((name, reason)) = refused {
            self.log(
                LogLevel::Warn,
                format!("[{}] 对端挂载失败，跳过全量对账: {}", name, reason),
            );
            return;
        }
        let Some(generation) = generation else {
            return;
        };
        let reconcile_id = self.next_reconcile_id;
        self.next_reconcile_id += 1;
        self.reconcile_requests.insert(
            profile_id.to_string(),
            InFlightReconcile {
                reconcile_id,
                generation,
                started: Instant::now(),
            },
        );
        self.pending_reconciles.remove(profile_id);
        self.sync_snapshot();
        if out_tx
            .send(WireMessage::ManifestRequest {
                profile_id: profile_id.to_string(),
                reconcile_id,
            })
            .await
            .is_err()
        {
            if self
                .reconcile_requests
                .get(profile_id)
                .is_some_and(|req| req.reconcile_id == reconcile_id)
            {
                self.reconcile_requests.remove(profile_id);
            }
            if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.reconcile_queued = false;
            }
            self.sync_snapshot();
        }
    }

    pub(super) async fn handle_manifest_response(
        &mut self,
        profile_id: &str,
        reconcile_id: u64,
        guest_entries: Vec<FileMeta>,
        error: Option<String>,
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        // Peek first so a stale response from an older reconcile_id never consumes the currently
        // active request.
        let matches_active = self
            .reconcile_requests
            .get(profile_id)
            .is_some_and(|req| req.reconcile_id == reconcile_id);
        if !matches_active {
            return;
        }
        let Some(req) = self.reconcile_requests.remove(profile_id) else {
            return;
        };
        if let Some(err) = error {
            let pname = if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.reconcile_queued = false;
                prof.name.clone()
            } else {
                profile_id.to_string()
            };
            self.log(
                LogLevel::Error,
                format!(
                    "[{}] 对端清单获取失败，已取消对账（保留本地文件）: {}",
                    pname, err
                ),
            );
            self.sync_snapshot();
            return;
        }
        let valid_profile = self
            .profiles
            .get(profile_id)
            .is_some_and(|p| p.generation == req.generation && self.profile_accepts_remote(p));
        if !valid_profile {
            if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.reconcile_queued = false;
            }
            self.log(
                LogLevel::Info,
                "对账已取消：配置、映射或暂停状态在清单往返期间发生变化".to_string(),
            );
            self.sync_snapshot();
            return;
        }
        let (pname, root, matcher) = {
            let Some(prof) = self.profiles.get(profile_id) else {
                return;
            };
            (
                prof.name.clone(),
                prof.root.clone(),
                Arc::clone(&prof.matcher),
            )
        };
        let host_entries = match scan_directory(&root, &matcher) {
            Ok(e) => e,
            Err(e) => {
                if let Some(prof) = self.profiles.get_mut(profile_id) {
                    prof.reconcile_queued = false;
                }
                self.log(
                    LogLevel::Error,
                    format!("[{}] 扫描本地目录失败: {}", pname, e),
                );
                self.sync_snapshot();
                return;
            }
        };
        let Some(prof) = self.profiles.get(profile_id) else {
            return;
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
        let hash_requested: HashSet<String> = guest_hash_req.iter().cloned().collect();

        self.pending_reconciles.insert(
            profile_id.to_string(),
            PendingReconcile {
                reconcile_id,
                host_map,
                guest_map,
                host_hashes,
                hash_requested,
                generation: req.generation,
                // The manifest round-trip is done; start a fresh clock for the hash round-trip.
                started: Instant::now(),
            },
        );

        if guest_hash_req.is_empty() {
            self.finalize_reconcile(profile_id, reconcile_id, Vec::new(), None, out_tx)
                .await;
        } else if out_tx
            .send(WireMessage::HashRequest {
                profile_id: profile_id.to_string(),
                reconcile_id,
                paths: guest_hash_req,
            })
            .await
            .is_err()
        {
            if self
                .pending_reconciles
                .get(profile_id)
                .is_some_and(|rec| rec.reconcile_id == reconcile_id)
            {
                self.pending_reconciles.remove(profile_id);
            }
            if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.reconcile_queued = false;
            }
            self.sync_snapshot();
        }
    }

    pub(super) async fn finalize_reconcile(
        &mut self,
        profile_id: &str,
        reconcile_id: u64,
        guest_hash_pairs: Vec<(String, Option<[u8; 32]>)>,
        error: Option<String>,
        out_tx: &mpsc::Sender<WireMessage>,
    ) {
        // Peek first so a stale HashResponse from an older reconcile_id never consumes the
        // currently active pending reconcile.
        let matches_active = self
            .pending_reconciles
            .get(profile_id)
            .is_some_and(|rec| rec.reconcile_id == reconcile_id);
        if !matches_active {
            return;
        }
        let Some(rec) = self.pending_reconciles.remove(profile_id) else {
            return;
        };
        if let Some(err) = error {
            let pname = if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.reconcile_queued = false;
                prof.name.clone()
            } else {
                profile_id.to_string()
            };
            self.log(
                LogLevel::Error,
                format!(
                    "[{}] 对端哈希校验失败，已取消对账（保留本地文件）: {}",
                    pname, err
                ),
            );
            self.sync_snapshot();
            return;
        }
        let valid_profile = self
            .profiles
            .get(profile_id)
            .is_some_and(|p| p.generation == rec.generation && self.profile_accepts_remote(p));
        if !valid_profile {
            if let Some(prof) = self.profiles.get_mut(profile_id) {
                prof.reconcile_queued = false;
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
                            if rec.hash_requested.contains(&path) {
                                reconcile_errors.push(format!(
                                    "无法读取 {} 计算哈希（文件被占用或不可读），本轮跳过，等待下次对账",
                                    path
                                ));
                            }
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
                match safe_delete_path(&prof.root, p) {
                    Ok(_) => {
                        prof.baseline.remove(p);
                    }
                    Err(e) => reconcile_errors.push(format!(
                        "删除本机已移除的文件 {} 失败（保留基线以便下次对账重试）: {}",
                        p, e
                    )),
                }
            }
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
        let run_queued = self
            .profiles
            .get_mut(profile_id)
            .map(|p| std::mem::take(&mut p.reconcile_queued))
            .unwrap_or(false);
        if run_queued {
            self.start_host_reconcile(profile_id, out_tx).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::profile::ActiveProfile;
    use crate::fs_ops::EchoSuppressor;
    use crate::ignore_rules::IgnoreMatcher;
    use crate::state::BaselineIndex;
    use hvsync_protocol::config::AppConfig;
    use hvsync_protocol::snapshot::EngineSnapshot;
    use std::path::PathBuf;
    use std::sync::RwLock;
    use std::time::Duration;

    fn make_state_with_profile(root: PathBuf, id: &str) -> SharedState {
        let mut state = SharedState::new(
            PeerRole::Host,
            AppConfig::default(),
            PathBuf::new(),
            Arc::new(RwLock::new(EngineSnapshot::new(PeerRole::Host))),
            Arc::new(RwLock::new(None)),
        );
        let prof = ActiveProfile {
            id: id.into(),
            name: id.into(),
            root,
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
            generation: 2,
            peer_mount: PeerMount::Mounted,
            sent_files: HashMap::new(),
        };
        state.profile_order.push(id.into());
        state.profiles.insert(id.into(), prof);
        state
    }

    #[test]
    fn expire_stale_reconciles_clears_timed_out_requests_and_resets_flag() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = make_state_with_profile(tmp.path().to_path_buf(), "p1");
        state.reconcile_requests.insert(
            "p1".into(),
            InFlightReconcile {
                reconcile_id: 7,
                generation: 2,
                started: Instant::now() - Duration::from_secs(60),
            },
        );
        state.expire_stale_reconciles(Duration::from_secs(30));
        assert!(!state.reconcile_requests.contains_key("p1"));
        assert!(!state.is_reconciling("p1"));
    }

    #[tokio::test]
    async fn stale_reconcile_id_does_not_consume_active_reconcile() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = make_state_with_profile(tmp.path().to_path_buf(), "p1");
        state.reconcile_requests.insert(
            "p1".into(),
            InFlightReconcile {
                reconcile_id: 2,
                generation: 2,
                started: Instant::now(),
            },
        );
        let (out_tx, _out_rx) = mpsc::channel(16);
        // Response for older reconcile_id=1 must be ignored without removing active id=2.
        state
            .handle_manifest_response("p1", 1, Vec::new(), None, &out_tx)
            .await;
        assert_eq!(state.reconcile_requests["p1"].reconcile_id, 2);
        assert!(state.is_reconciling("p1"));

        // Same for HashResponse with stale reconcile_id=1 when pending is id=2.
        state.reconcile_requests.remove("p1");
        state.pending_reconciles.insert(
            "p1".into(),
            PendingReconcile {
                reconcile_id: 2,
                host_map: HashMap::new(),
                guest_map: HashMap::new(),
                host_hashes: HashMap::new(),
                hash_requested: HashSet::new(),
                generation: 2,
                started: Instant::now(),
            },
        );
        state
            .finalize_reconcile("p1", 1, Vec::new(), None, &out_tx)
            .await;
        assert_eq!(state.pending_reconciles["p1"].reconcile_id, 2);
        assert!(state.is_reconciling("p1"));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn failed_host_delete_keeps_baseline_instead_of_recreating_the_file() {
        use hvsync_protocol::FileMeta;
        use std::os::windows::fs::OpenOptionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("locked.txt");
        std::fs::write(&file, b"v1").unwrap();
        let hash = compute_blake3(&file).unwrap();
        let meta = std::fs::metadata(&file).unwrap();
        let size = meta.len();
        let mtime_ns = crate::fs_ops::metadata_mtime_ns(&meta);

        let mut state = make_state_with_profile(tmp.path().to_path_buf(), "p1");
        {
            let prof = state.profiles.get_mut("p1").unwrap();
            prof.state_path = tmp.path().join("p1.state");
            prof.baseline.upsert(
                "locked.txt".into(),
                BaselineEntry {
                    size,
                    mtime_ns,
                    hash,
                },
            );
        }
        // Hold the file open without sharing so deletion fails with a sharing violation.
        let locked = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&file)
            .unwrap();

        state.pending_reconciles.insert(
            "p1".into(),
            PendingReconcile {
                reconcile_id: 9,
                host_map: HashMap::from([(
                    "locked.txt".into(),
                    FileMeta {
                        rel_path: "locked.txt".into(),
                        is_dir: false,
                        size,
                        mtime_ns,
                        hash: None,
                    },
                )]),
                guest_map: HashMap::new(),
                host_hashes: HashMap::from([("locked.txt".into(), hash)]),
                hash_requested: HashSet::from(["locked.txt".to_string()]),
                generation: 2,
                started: Instant::now(),
            },
        );
        let (out_tx, _out_rx) = mpsc::channel(16);
        state
            .finalize_reconcile("p1", 9, Vec::new(), None, &out_tx)
            .await;

        assert!(file.exists(), "the locked file is still on disk");
        assert!(
            state.profiles["p1"].baseline.get("locked.txt").is_some(),
            "the baseline must be kept so the file is not resurrected by the next reconcile"
        );
        assert!(
            state
                .snapshot
                .read()
                .unwrap()
                .logs
                .iter()
                .any(|l| l.message.contains("删除本机已移除的文件")),
            "the failed deletion must be reported"
        );
        drop(locked);
    }

    #[tokio::test]
    async fn missing_hash_for_requested_path_is_reported_not_treated_as_fast_path() {
        use hvsync_protocol::FileMeta;

        let tmp = tempfile::tempdir().unwrap();
        let mut state = make_state_with_profile(tmp.path().to_path_buf(), "p1");
        state.profiles.get_mut("p1").unwrap().state_path = tmp.path().join("p1.state");
        let meta = |size: u64, mtime_ns: i64| FileMeta {
            rel_path: "f.txt".into(),
            is_dir: false,
            size,
            mtime_ns,
            hash: None,
        };
        state.pending_reconciles.insert(
            "p1".into(),
            PendingReconcile {
                reconcile_id: 1,
                host_map: HashMap::from([("f.txt".into(), meta(1, 10))]),
                guest_map: HashMap::from([("f.txt".into(), meta(2, 20))]),
                host_hashes: HashMap::new(),
                hash_requested: HashSet::from(["f.txt".to_string()]),
                generation: 2,
                started: Instant::now(),
            },
        );
        let (out_tx, _out_rx) = mpsc::channel(16);
        state
            .finalize_reconcile("p1", 1, vec![("f.txt".into(), None)], None, &out_tx)
            .await;

        assert!(
            state
                .snapshot
                .read()
                .unwrap()
                .logs
                .iter()
                .any(|l| l.message.contains("计算哈希")),
            "a hash that was requested but could not be read must be reported"
        );
    }
}
