use crate::fs_ops::normalize_rel_path;
use crate::ignore_rules::IgnoreMatcher;
use anyhow::{Context, Result};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

/// Debounced batch of changed relative paths for a single profile.
#[derive(Debug, Clone)]
pub struct WatchBatch {
    pub profile_id: String,
    pub rel_paths: Vec<String>,
}

/// Watches a single project directory, drops ignored paths (e.g. `target/`) on the OS watcher thread,
/// and emits short-debounced batches ordered safely for `.git` transitions.
pub struct ProfileWatcher {
    _watcher: RecommendedWatcher,
    _abort_tx: tokio::sync::oneshot::Sender<()>,
    pending_count: Arc<AtomicUsize>,
}

impl ProfileWatcher {
    pub fn start(
        profile_id: String,
        root: PathBuf,
        matcher: Arc<IgnoreMatcher>,
        debounce_ms: u64,
        batch_tx: mpsc::UnboundedSender<WatchBatch>,
    ) -> Result<Self> {
        let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<String>();
        let pending_count = Arc::new(AtomicUsize::new(0));
        let pending_cb = Arc::clone(&pending_count);
        let root_cb = root.clone();
        let matcher_cb = Arc::clone(&matcher);

        let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            let Ok(event) = res else {
                return;
            };
            // Skip pure access/metadata-only noise if no modification/create/remove happened.
            if matches!(event.kind, EventKind::Access(_)) {
                return;
            }
            for path in event.paths {
                let Some(rel) = normalize_rel_path(&root_cb, &path) else {
                    continue;
                };
                // Drop ignored files (`target/`, `node_modules/`, `.git/*.lock`) IMMEDIATELY
                // on the notify callback thread before touching any async channel!
                let is_dir = path.is_dir();
                if matcher_cb.is_ignored(&rel, is_dir) {
                    continue;
                }
                pending_cb.fetch_add(1, Ordering::Relaxed);
                let _ = raw_tx.send(rel);
            }
        })
        .with_context(|| format!("创建文件监听器失败: {}", root.display()))?;

        watcher
            .watch(&root, RecursiveMode::Recursive)
            .with_context(|| format!("监听目录失败: {}", root.display()))?;

        let (abort_tx, mut abort_rx) = tokio::sync::oneshot::channel::<()>();
        let pending_task = Arc::clone(&pending_count);
        let debounce = Duration::from_millis(debounce_ms.clamp(20, 1000));

        tokio::spawn(async move {
            let mut set = BTreeSet::<String>::new();
            let sleep = tokio::time::sleep(Duration::from_secs(3600));
            tokio::pin!(sleep);
            let mut armed = false;

            loop {
                tokio::select! {
                    _ = &mut abort_rx => break,
                    maybe_path = raw_rx.recv() => {
                        match maybe_path {
                            Some(p) => {
                                set.insert(p);
                                if !armed {
                                    sleep.as_mut().reset(tokio::time::Instant::now() + debounce);
                                    armed = true;
                                }
                            }
                            None => break,
                        }
                    }
                    _ = &mut sleep, if armed => {
                        armed = false;
                        if !set.is_empty() {
                            let mut paths: Vec<String> = set.iter().cloned().collect();
                            set.clear();
                            // Order `.git/index` and `.git/HEAD` last so git refs/objects arrive first.
                            paths.sort_by_key(|p| {
                                if p == ".git/HEAD" {
                                    3u8
                                } else if p == ".git/index" {
                                    2u8
                                } else if p.starts_with(".git/") {
                                    1u8
                                } else {
                                    0u8
                                }
                            });
                            pending_task.store(0, Ordering::Relaxed);
                            let _ = batch_tx.send(WatchBatch {
                                profile_id: profile_id.clone(),
                                rel_paths: paths,
                            });
                        }
                    }
                }
            }
        });

        Ok(Self {
            _watcher: watcher,
            _abort_tx: abort_tx,
            pending_count,
        })
    }

    pub fn pending_count(&self) -> usize {
        self.pending_count.load(Ordering::Relaxed)
    }
}
