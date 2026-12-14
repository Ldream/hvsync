use crate::ignore_rules::IgnoreMatcher;
use anyhow::{bail, Context, Result};
use chrono::Local;
use filetime::FileTime;
use hvsync_protocol::FileMeta;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufReader, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, UNIX_EPOCH};
use walkdir::WalkDir;

const ECHO_TTL: Duration = Duration::from_millis(3000);
const RETRY_DELAYS_MS: &[u64] = &[15, 40, 100, 220, 450];

/// Normalize an absolute path under `root` to a forward-slash relative path.
pub fn normalize_rel_path(root: &Path, abs_path: &Path) -> Option<String> {
    let rel = abs_path.strip_prefix(root).ok()?;
    let mut parts = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(s) => parts.push(s.to_string_lossy().into_owned()),
            Component::CurDir => {}
            _ => return None,
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("/"))
    }
}

/// Safely resolve a forward-slash relative path under `root`, rejecting any path traversal.
pub fn safe_join(root: &Path, rel_path: &str) -> Result<PathBuf> {
    if rel_path.is_empty() {
        bail!("空的相对路径");
    }
    let mut out = root.to_path_buf();
    for seg in rel_path.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." || seg.contains('\\') || seg.contains(':') {
            bail!("非法相对路径: {}", rel_path);
        }
        out.push(seg);
    }
    Ok(out)
}

pub fn metadata_mtime_ns(meta: &fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

pub fn set_mtime_ns(path: &Path, mtime_ns: i64) {
    if mtime_ns <= 0 {
        return;
    }
    let secs = mtime_ns / 1_000_000_000;
    let nanos = (mtime_ns % 1_000_000_000).unsigned_abs() as u32;
    let _ = filetime::set_file_mtime(path, FileTime::from_unix_time(secs, nanos));
}

fn is_retryable_win_err(err: &std::io::Error) -> bool {
    if err.kind() == std::io::ErrorKind::PermissionDenied {
        return true;
    }
    #[cfg(windows)]
    {
        if let Some(code) = err.raw_os_error() {
            // ERROR_ACCESS_DENIED (5), ERROR_SHARING_VIOLATION (32), ERROR_LOCK_VIOLATION (33)
            return matches!(code, 5 | 32 | 33);
        }
    }
    false
}

fn retry_io<T, F>(mut f: F) -> std::io::Result<T>
where
    F: FnMut() -> std::io::Result<T>,
{
    let mut attempt = 0;
    loop {
        match f() {
            Ok(v) => return Ok(v),
            Err(e) if is_retryable_win_err(&e) && attempt < RETRY_DELAYS_MS.len() => {
                std::thread::sleep(Duration::from_millis(RETRY_DELAYS_MS[attempt]));
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Streaming BLAKE3 hash with Windows transient-lock retry.
pub fn compute_blake3(path: &Path) -> Result<[u8; 32]> {
    let hash = retry_io(|| {
        let file = File::open(path)?;
        let mut reader = BufReader::with_capacity(256 * 1024, file);
        let mut hasher = blake3::Hasher::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = reader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(*hasher.finalize().as_bytes())
    })
    .with_context(|| format!("计算 BLAKE3 失败: {}", path.display()))?;
    Ok(hash)
}

/// Read entire small file with Windows lock retry.
pub fn read_file_retry(path: &Path) -> Result<Vec<u8>> {
    retry_io(|| fs::read(path)).with_context(|| format!("读取文件失败: {}", path.display()))
}

/// Fast recursive directory scan that prunes ignored subtrees immediately.
pub fn scan_directory(root: &Path, matcher: &IgnoreMatcher) -> Result<Vec<FileMeta>> {
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut entries = Vec::new();
    let walker = WalkDir::new(root)
        .follow_links(false)
        .into_iter()
        .filter_entry(|e| {
            if e.depth() == 0 {
                return true;
            }
            let Some(rel) = normalize_rel_path(root, e.path()) else {
                return false;
            };
            let is_dir = e.file_type().is_dir();
            if is_dir {
                !matcher.can_prune_dir(&rel)
            } else {
                !matcher.is_ignored(&rel, false)
            }
        });

    for entry in walker {
        let Ok(entry) = entry else {
            continue;
        };
        if entry.depth() == 0 {
            continue;
        }
        let ft = entry.file_type();
        if ft.is_symlink() {
            continue;
        }
        let Some(rel_path) = normalize_rel_path(root, entry.path()) else {
            continue;
        };
        let is_dir = ft.is_dir();
        if matcher.is_ignored(&rel_path, is_dir) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        entries.push(FileMeta {
            rel_path,
            is_dir,
            size: if is_dir { 0 } else { meta.len() },
            mtime_ns: metadata_mtime_ns(&meta),
            hash: None,
        });
    }
    Ok(entries)
}

/// Create a unique hidden temp file path in the same directory as `target`.
pub fn make_temp_path(target: &Path) -> PathBuf {
    let parent = target.parent().unwrap_or_else(|| Path::new("."));
    let stem = target
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file".to_string());
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    parent.join(format!(".{}.{}.hvsync.tmp", stem, &nonce[..8]))
}

#[cfg(windows)]
fn replace_file_atomic(tmp: &Path, target: &Path) -> std::io::Result<()> {
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
    };

    let tmp_w: Vec<u16> = OsStr::new(tmp).encode_wide().chain(Some(0)).collect();
    let dst_w: Vec<u16> = OsStr::new(target).encode_wide().chain(Some(0)).collect();
    let ok = unsafe {
        MoveFileExW(
            tmp_w.as_ptr(),
            dst_w.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if ok != 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(windows))]
fn replace_file_atomic(tmp: &Path, target: &Path) -> std::io::Result<()> {
    fs::rename(tmp, target)
}

/// Commit a completed temporary file atomically onto `target`, preserving `mtime_ns`.
pub fn commit_temp_file(tmp: &Path, target: &Path, mtime_ns: i64) -> Result<()> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    set_mtime_ns(tmp, mtime_ns);
    let res = retry_io(|| replace_file_atomic(tmp, target));
    if let Err(e) = res {
        let _ = fs::remove_file(tmp);
        return Err(e).with_context(|| format!("原子替换文件失败: {}", target.display()));
    }
    Ok(())
}

/// Write bytes atomically into `root / rel_path`.
pub fn atomic_write_bytes(root: &Path, rel_path: &str, data: &[u8], mtime_ns: i64) -> Result<()> {
    let target = safe_join(root, rel_path)?;
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = make_temp_path(&target);
    let write_res = (|| -> std::io::Result<()> {
        let mut f = File::create(&tmp)?;
        f.write_all(data)?;
        f.flush()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("写入临时文件失败: {}", tmp.display()));
    }
    commit_temp_file(&tmp, &target, mtime_ns)
}

/// Delete a file or directory tree safely with Windows lock retry.
pub fn safe_delete_path(root: &Path, rel_path: &str) -> Result<bool> {
    let target = safe_join(root, rel_path)?;
    if !target.exists() {
        return Ok(false);
    }
    retry_io(|| {
        if target.is_dir() {
            fs::remove_dir_all(&target)
        } else {
            fs::remove_file(&target)
        }
    })
    .with_context(|| format!("删除路径失败: {}", target.display()))?;
    Ok(true)
}

/// Build a conflict-copy relative path that does not exist yet, so two conflicts on the same
/// file within the same second never overwrite each other's backup.
pub fn unique_conflict_rel_path(root: &Path, rel_path: &str) -> Result<String> {
    let ts = Local::now().format("%Y%m%d-%H%M%S").to_string();
    let (dir, filename) = match rel_path.rsplit_once('/') {
        Some((d, f)) => (Some(d), f),
        None => (None, rel_path),
    };
    let (stem, ext) = match filename.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => (stem, Some(ext)),
        _ => (filename, None),
    };
    for suffix in 0u32..10_000 {
        let counter = if suffix == 0 {
            String::new()
        } else {
            format!("-{}", suffix)
        };
        let conflict_name = match ext {
            Some(ext) => format!("{}.conflict-{}{}.{}", stem, ts, counter, ext),
            None => format!("{}.conflict-{}{}", filename, ts, counter),
        };
        let conflict_rel = match dir {
            Some(d) => format!("{}/{}", d, conflict_name),
            None => conflict_name,
        };
        let dst = safe_join(root, &conflict_rel)?;
        if !dst.exists() {
            return Ok(conflict_rel);
        }
    }
    bail!("无法为 {} 生成唯一的冲突备份文件名", rel_path)
}

/// Save a conflict backup copy of `root / rel_path` before overwriting it.
/// Returns the conflict copy's relative path if created.
pub fn save_conflict_copy(root: &Path, rel_path: &str) -> Result<Option<String>> {
    let src = safe_join(root, rel_path)?;
    if !src.is_file() {
        return Ok(None);
    }
    let conflict_rel = unique_conflict_rel_path(root, rel_path)?;
    let dst = safe_join(root, &conflict_rel)?;
    retry_io(|| fs::copy(&src, &dst).map(|_| ()))
        .with_context(|| format!("创建冲突备份失败: {}", dst.display()))?;
    Ok(Some(conflict_rel))
}

/// Save a completed temp file as a conflict copy of `rel_path` without moving the temp file.
/// Used when the incoming (already downloaded) version loses to a newer local file.
pub fn save_temp_conflict_copy(
    root: &Path,
    rel_path: &str,
    temp_path: &Path,
    mtime_ns: i64,
) -> Result<String> {
    let conflict_rel = unique_conflict_rel_path(root, rel_path)?;
    let dst = safe_join(root, &conflict_rel)?;
    retry_io(|| fs::copy(temp_path, &dst).map(|_| ()))
        .with_context(|| format!("保存远端冲突副本失败: {}", dst.display()))?;
    set_mtime_ns(&dst, mtime_ns);
    Ok(conflict_rel)
}

#[derive(Debug, Clone)]
struct SuppressedEntry {
    /// `Some(hash)` for remote write, `None` for remote delete.
    expected_hash: Option<[u8; 32]>,
    recorded_at: Instant,
}

/// Prevents echo loops when a remote change written to disk triggers our own `ReadDirectoryChangesW`.
#[derive(Default)]
pub struct EchoSuppressor {
    inner: Mutex<HashMap<String, SuppressedEntry>>,
}

impl EchoSuppressor {
    pub fn record_write(&self, rel_path: &str, hash: [u8; 32]) {
        let mut map = self.inner.lock().unwrap();
        map.insert(
            rel_path.to_string(),
            SuppressedEntry {
                expected_hash: Some(hash),
                recorded_at: Instant::now(),
            },
        );
    }

    pub fn record_delete(&self, rel_path: &str) {
        let mut map = self.inner.lock().unwrap();
        map.insert(
            rel_path.to_string(),
            SuppressedEntry {
                expected_hash: None,
                recorded_at: Instant::now(),
            },
        );
    }

    /// Returns `true` if a local file change with `actual_hash` matches a recent remote write.
    pub fn should_suppress_write(&self, rel_path: &str, actual_hash: &[u8; 32]) -> bool {
        let mut map = self.inner.lock().unwrap();
        Self::gc(&mut map);
        if let Some(entry) = map.get(rel_path) {
            if entry.expected_hash.as_ref() == Some(actual_hash) {
                return true;
            }
        }
        false
    }

    /// Returns `true` if a local deletion matches a recent remote deletion.
    pub fn should_suppress_delete(&self, rel_path: &str) -> bool {
        let mut map = self.inner.lock().unwrap();
        Self::gc(&mut map);
        if let Some(entry) = map.get(rel_path) {
            if entry.expected_hash.is_none() {
                return true;
            }
        }
        false
    }

    fn gc(map: &mut HashMap<String, SuppressedEntry>) {
        let now = Instant::now();
        map.retain(|_, v| now.duration_since(v.recorded_at) <= ECHO_TTL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflict_paths_do_not_collide_within_the_same_second() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(root.join("a.txt"), b"x").unwrap();

        let first = unique_conflict_rel_path(root, "a.txt").unwrap();
        fs::write(root.join(&first), b"1").unwrap();
        let second = unique_conflict_rel_path(root, "a.txt").unwrap();
        assert_ne!(first, second, "two conflicts must not share a backup name");
        assert!(first.contains(".conflict-"));

        fs::create_dir_all(root.join("src")).unwrap();
        fs::write(root.join("src/main.rs"), b"x").unwrap();
        let nested = unique_conflict_rel_path(root, "src/main.rs").unwrap();
        assert!(nested.starts_with("src/main.conflict-"));
        assert!(nested.ends_with(".rs"));
    }
}
