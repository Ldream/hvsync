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
    /// The OS watcher reported an error/overflow and may have dropped events. The engine should
    /// trigger a full reconciliation instead of trusting the collected paths alone.
    pub rescan: bool,
}

enum WatchSignal {
    Path(String),
    /// A watcher error means one or more events may have been lost (for example buffer
    /// overflow), so the engine must reconcile rather than silently ignore the gap.
    Rescan,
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
        let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<WatchSignal>();
        let pending_count = Arc::new(AtomicUsize::new(0));
        let pending_cb = Arc::clone(&pending_count);
        let root_cb = root.clone();
        let matcher_cb = Arc::clone(&matcher);

        let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            let event = match res {
                Ok(event) => event,
                Err(e) => {
                    tracing::warn!(
                        "目录监听出错或缓冲区溢出，将触发全量对账 ({}): {}",
                        root_cb.display(),
                        e
                    );
                    pending_cb.fetch_add(1, Ordering::Relaxed);
                    let _ = raw_tx.send(WatchSignal::Rescan);
                    return;
                }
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
                let _ = raw_tx.send(WatchSignal::Path(rel));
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
            let mut rescan = false;
            let mut consumed_events = 0usize;

            loop {
                tokio::select! {
                        _ = &mut abort_rx => break,
                        maybe_signal = raw_rx.recv() => {
                            match maybe_signal {
                                Some(WatchSignal::Path(p)) => {
                                    consumed_events += 1;
                                    set.insert(p);
                                    if !armed {
                                        sleep.as_mut().reset(tokio::time::Instant::now() + debounce);
                                        armed = true;
                                    }
                                }
                                Some(WatchSignal::Rescan) => {
                                    consumed_events += 1;
                                    rescan = true;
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
                            if !set.is_empty() || rescan {
                                let mut paths: Vec<String> = set.iter().cloned().collect();
                                set.clear();
                                let want_rescan = rescan;
                                rescan = false;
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
                                // Only subtract the events actually folded into this batch; events
                                // that reached the channel concurrently must keep pending_count > 0
                                // so `wait` cannot observe a false idle.
                                let consumed = std::mem::take(&mut consumed_events);
                                pending_task.fetch_sub(consumed, Ordering::Relaxed);
                                let _ = batch_tx.send(WatchBatch {
                                    profile_id: profile_id.clone(),
                                    rel_paths: paths,
                                    rescan: want_rescan,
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
