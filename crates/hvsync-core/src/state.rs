use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

/// Magic prefix for versioned baseline state files. Legacy state files have no prefix.
const BASELINE_MAGIC: [u8; 4] = *b"HVSB";
/// Version 2 stores the path-pair fingerprint alongside the entries.
const BASELINE_FORMAT_VERSION: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaselineEntry {
    pub size: u64,
    pub mtime_ns: i64,
    pub hash: [u8; 32],
}

/// On-disk baseline envelope. The fingerprint binds the entries to the host/guest path pair they
/// were built for, so remapping a profile can never turn old entries into inferred deletions.
#[derive(Debug, Serialize, Deserialize)]
struct BaselineFile {
    magic: [u8; 4],
    version: u32,
    fingerprint: String,
    entries: HashMap<String, BaselineEntry>,
}

/// Result of loading a baseline file.
pub struct LoadedBaseline {
    pub index: BaselineIndex,
    /// User-visible explanation when entries had to be discarded.
    pub notice: Option<String>,
    pub was_reset: bool,
}

fn reset_with(notice: impl Into<String>) -> LoadedBaseline {
    LoadedBaseline {
        index: BaselineIndex::default(),
        notice: Some(notice.into()),
        was_reset: true,
    }
}

/// Persisted last-synced baseline for accurate 3-way reconciliation & conflict detection.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct BaselineIndex {
    entries: HashMap<String, BaselineEntry>,
}

impl BaselineIndex {
    pub fn state_file_path(state_dir: &Path, role_tag: &str, profile_id: &str) -> PathBuf {
        let safe_id: String = profile_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        state_dir.join(format!("{}_{}.state.bin", role_tag, safe_id))
    }

    /// Load the baseline for `fingerprint`.
    ///
    /// A missing file is a fresh profile (no notice). Legacy, corrupt, version-mismatched or
    /// path-mismatched files are reset to an empty baseline and reported, which makes the next
    /// reconciliation a merge-only pass: without baseline entries nothing can be inferred deleted.
    pub fn load(path: &Path, fingerprint: &str) -> LoadedBaseline {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                return LoadedBaseline {
                    index: Self::default(),
                    notice: None,
                    was_reset: false,
                };
            }
            Err(e) => {
                return reset_with(format!(
                    "读取同步基线 {} 失败，已重置（本次对账仅合并，不推断删除）: {}",
                    path.display(),
                    e
                ));
            }
        };

        if bytes.len() >= BASELINE_MAGIC.len() && bytes[..BASELINE_MAGIC.len()] == BASELINE_MAGIC {
            return match bincode::deserialize::<BaselineFile>(&bytes) {
                Ok(file) if file.magic == BASELINE_MAGIC => {
                    if file.version != BASELINE_FORMAT_VERSION {
                        reset_with(format!(
                            "同步基线格式版本不兼容 (v{})，已重置（本次对账仅合并，不推断删除）",
                            file.version
                        ))
                    } else if file.fingerprint != fingerprint {
                        reset_with("同步路径已变化，基线已重置（本次对账仅合并，不推断删除）")
                    } else {
                        LoadedBaseline {
                            index: BaselineIndex {
                                entries: file.entries,
                            },
                            notice: None,
                            was_reset: false,
                        }
                    }
                }
                _ => reset_with("同步基线文件损坏，已重置（本次对账仅合并，不推断删除）"),
            };
        }

        // Legacy files are a raw bincode BaselineIndex without a path fingerprint. They cannot
        // prove which directories the entries belong to, so always start from an empty baseline.
        reset_with("同步基线已升级为带路径指纹的格式，已重置（本次对账仅合并，不推断删除）")
    }

    pub fn save(&self, path: &Path, fingerprint: &str) -> Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let file = BaselineFile {
            magic: BASELINE_MAGIC,
            version: BASELINE_FORMAT_VERSION,
            fingerprint: fingerprint.to_string(),
            entries: self.entries.clone(),
        };
        let bytes = bincode::serialize(&file)?;
        let tmp = path.with_extension("bin.tmp");
        fs::write(&tmp, bytes)?;
        fs::rename(&tmp, path).or_else(|_| {
            let _ = fs::remove_file(path);
            fs::rename(&tmp, path)
        })?;
        Ok(())
    }

    pub fn get(&self, rel_path: &str) -> Option<&BaselineEntry> {
        self.entries.get(rel_path)
    }

    pub fn upsert(&mut self, rel_path: String, entry: BaselineEntry) {
        self.entries.insert(rel_path, entry);
    }

    pub fn remove(&mut self, rel_path: &str) {
        self.entries.remove(rel_path);
    }

    pub fn remove_prefix(&mut self, dir_prefix: &str) {
        let prefix = format!("{}/", dir_prefix);
        self.entries
            .retain(|k, _| k != dir_prefix && !k.starts_with(&prefix));
    }

    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.entries.keys()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry() -> BaselineEntry {
        BaselineEntry {
            size: 3,
            mtime_ns: 123,
            hash: [9u8; 32],
        }
    }

    #[test]
    fn same_fingerprint_roundtrips_and_path_change_resets() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("host_p.state.bin");
        let mut index = BaselineIndex::default();
        index.upsert("a.txt".into(), entry());
        index.save(&path, "host=c:\\a\nguest=d:\\a").unwrap();

        let same = BaselineIndex::load(&path, "host=c:\\a\nguest=d:\\a");
        assert!(!same.was_reset);
        assert!(same.notice.is_none());
        assert_eq!(same.index.get("a.txt"), Some(&entry()));

        let moved = BaselineIndex::load(&path, "host=c:\\b\nguest=d:\\a");
        assert!(moved.was_reset);
        assert!(moved.index.get("a.txt").is_none());
        assert!(moved.notice.unwrap().contains("路径已变化"));
    }

    #[test]
    fn legacy_and_corrupt_baselines_reset_safely() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("host_p.state.bin");
        let legacy = BaselineIndex {
            entries: HashMap::from([("old.txt".to_string(), entry())]),
        };
        fs::write(&path, bincode::serialize(&legacy).unwrap()).unwrap();
        let loaded = BaselineIndex::load(&path, "anything");
        assert!(loaded.was_reset);
        assert!(loaded.index.get("old.txt").is_none());

        fs::write(&path, b"HVSB not a real state file").unwrap();
        let corrupt = BaselineIndex::load(&path, "anything");
        assert!(corrupt.was_reset);
        assert!(corrupt.index.get("old.txt").is_none());
    }
}
