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
                                // Enqueue the batch before decrementing pending_count so `wait`
                                // (which checks pending_count with Acquire before batch_rx.is_empty)
                                // can never observe both zero and empty across the handoff.
                                let consumed = std::mem::take(&mut consumed_events);
                                let _ = batch_tx.send(WatchBatch {
                                    profile_id: profile_id.clone(),
                                    rel_paths: paths,
                                    rescan: want_rescan,
                                });
                                pending_task.fetch_sub(consumed, Ordering::Release);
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
        self.pending_count.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn watcher_queues_batch_before_clearing_pending_count() {
        let tmp = tempfile::tempdir().unwrap();
        let matcher = Arc::new(IgnoreMatcher::build(&[], &[]).unwrap());
        let (batch_tx, mut batch_rx) = mpsc::unbounded_channel();
        let watcher =
            ProfileWatcher::start("p1".into(), tmp.path().to_path_buf(), matcher, 30, batch_tx)
                .unwrap();

        std::fs::write(tmp.path().join("probe.txt"), b"hello").unwrap();

        // Poll until either pending_count drops back to 0 after rising, or a batch arrives; once
        // pending_count is 0 after the batch was flushed, batch_rx must already contain the batch.
        let batch = tokio::time::timeout(Duration::from_secs(5), batch_rx.recv())
            .await
            .expect("watcher must emit batch")
            .expect("channel open");
        assert!(batch.rel_paths.iter().any(|p| p == "probe.txt"));

        // Drain any trailing OS duplicate events and confirm pending_count settles to 0.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while watcher.pending_count() > 0 && tokio::time::Instant::now() < deadline {
            let _ = batch_rx.try_recv();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(watcher.pending_count(), 0);
    }
}
