use super::profile::ActiveProfile;
use super::{ApplyOutcome, SharedState};
use crate::fs_ops::{
    atomic_write_bytes, commit_temp_file, compute_blake3, metadata_mtime_ns, safe_delete_path,
    safe_join, save_conflict_copy, save_temp_conflict_copy, unique_conflict_rel_path,
};
use crate::state::BaselineEntry;
use anyhow::Result;
use hvsync_protocol::{
    message::{PeerRole, WireMessage},
    LogLevel, SyncDirection,
};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::mpsc;

impl SharedState {
    /// Apply an incoming small-file payload and report whether the sender can treat the path as
    /// handled. Receiver-side checks (enabled state, ignore rules, content hash, conflict backup)
    /// all run before anything is overwritten.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn apply_remote_file_bytes(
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
            if !self.profile_accepts_remote(prof) {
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

    pub(super) fn apply_remote_delete(
        &mut self,
        profile_id: &str,
        rel_path: &str,
        base_hash: Option<[u8; 32]>,
    ) -> std::result::Result<bool, String> {
        let Some(prof) = self.profiles.get(profile_id) else {
            return Err("未找到同步工程映射".into());
        };
        if !self.profile_accepts_remote(prof) {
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

    pub(super) async fn send_file_ack(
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

    pub(super) async fn finish_incoming_transfer(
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
        if self.profile_generation(&t.profile_id) != Some(t.generation) {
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
                self.profile_accepts_remote(p),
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
                                false,
                                Some(
                                    "冲突：接收端本地版本较新，已保存冲突副本并反推最新版本".into(),
                                ),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::PeerMount;
    use crate::fs_ops::EchoSuppressor;
    use crate::ignore_rules::IgnoreMatcher;
    use crate::state::BaselineIndex;
    use std::collections::HashMap;
    use std::path::PathBuf;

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
            reconcile_queued: false,
            generation: 1,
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
