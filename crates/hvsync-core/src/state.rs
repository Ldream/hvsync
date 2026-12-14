use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaselineEntry {
    pub size: u64,
    pub mtime_ns: i64,
    pub hash: [u8; 32],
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

    pub fn load(path: &Path) -> Self {
        let Ok(bytes) = fs::read(path) else {
            return Self::default();
        };
        bincode::deserialize(&bytes).unwrap_or_default()
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let bytes = bincode::serialize(self)?;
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
