use crate::config::GuestProfileSpec;
use crate::snapshot::EngineSnapshot;
use serde::{Deserialize, Serialize};

/// Threshold below which files are sent in a single message (512 KiB).
pub const SMALL_FILE_THRESHOLD: usize = 512 * 1024;
/// Chunk size for streaming larger files (256 KiB).
pub const STREAM_CHUNK_SIZE: usize = 256 * 1024;
/// Prefix on a `FileAck` / `PathAck` error that marks a transient local condition on the
/// receiver (locked file, antivirus scan, disk hiccup). The sender retries only these.
pub const RETRYABLE_ERROR_PREFIX: &str = "retryable: ";

/// Build an ack error that tells the sender the rejection is worth retrying.
pub fn retryable_error(message: impl std::fmt::Display) -> String {
    format!("{RETRYABLE_ERROR_PREFIX}{message}")
}

/// User-facing text of an ack error, with the internal retryable marker stripped for logs.
pub fn user_error(message: &str) -> &str {
    message
        .strip_prefix(RETRYABLE_ERROR_PREFIX)
        .unwrap_or(message)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerRole {
    Host,
    Guest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileMeta {
    /// Forward-slash normalized relative path (e.g. "src/main.rs").
    pub rel_path: String,
    pub is_dir: bool,
    pub size: u64,
    pub mtime_ns: i64,
    /// Optional BLAKE3 hash (populated when requested or already known).
    pub hash: Option<[u8; 32]>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireMessage {
    Hello {
        role: PeerRole,
        protocol_version: u32,
        machine_name: String,
        /// Challenge chosen by the Host when accepting a connection (0 on the Guest echo).
        nonce: u64,
        /// Host -> Guest: whether the Host expects an authentication proof.
        auth_required: bool,
        /// BLAKE3(auth_token || nonce) presented by the connecting Guest.
        auth_proof: Option<[u8; 32]>,
    },
    Ping {
        seq: u64,
        sent_at_ms: u64,
    },
    Pong {
        seq: u64,
        sent_at_ms: u64,
    },
    /// Host -> Guest: full desired list of active profiles.
    ApplyProfiles {
        profiles: Vec<GuestProfileSpec>,
    },
    /// Guest -> Host: acknowledgement after mounting/updating a profile directory.
    ProfileAck {
        profile_id: String,
        ok: bool,
        error: Option<String>,
    },
    /// Request full manifest of tracked files in a profile.
    ManifestRequest {
        profile_id: String,
        reconcile_id: u64,
    },
    ManifestResponse {
        profile_id: String,
        reconcile_id: u64,
        entries: Vec<FileMeta>,
        /// Non-`None` when the Guest failed to scan or access the profile root; the Host must
        /// abort the reconciliation and never infer deletions from an empty entry list.
        error: Option<String>,
    },
    /// Request BLAKE3 hashes for specific relative paths whose (size, mtime) differ.
    HashRequest {
        profile_id: String,
        reconcile_id: u64,
        paths: Vec<String>,
    },
    HashResponse {
        profile_id: String,
        reconcile_id: u64,
        hashes: Vec<(String, Option<[u8; 32]>)>,
        /// Non-`None` when the Guest could not serve the hash request (e.g. profile missing/paused
        /// or root inaccessible).
        error: Option<String>,
    },
    /// Request peer to push a specific file.
    FilePullRequest {
        profile_id: String,
        rel_path: String,
    },
    /// Fast path for files <= SMALL_FILE_THRESHOLD.
    FilePutSmall {
        profile_id: String,
        rel_path: String,
        mtime_ns: i64,
        hash: [u8; 32],
        base_hash: Option<[u8; 32]>,
        data: Vec<u8>,
    },
    /// Streaming transfer for larger files.
    FilePutStart {
        profile_id: String,
        transfer_id: u64,
        rel_path: String,
        total_size: u64,
        mtime_ns: i64,
        hash: [u8; 32],
        base_hash: Option<[u8; 32]>,
    },
    FilePutChunk {
        profile_id: String,
        transfer_id: u64,
        offset: u64,
        data: Vec<u8>,
    },
    FilePutEnd {
        profile_id: String,
        transfer_id: u64,
    },
    /// Sender -> Receiver: abandon an in-flight large-file transfer and remove its temp file.
    FilePutAbort {
        profile_id: String,
        transfer_id: u64,
    },
    /// Receiver -> Sender: result of a file transfer. On success the content with this hash is
    /// stored on the receiver and the sender may advance its synced baseline; on failure `error`
    /// explains why the transfer was rejected.
    FileAck {
        profile_id: String,
        rel_path: String,
        hash: [u8; 32],
        ok: bool,
        error: Option<String>,
    },
    DirCreate {
        profile_id: String,
        rel_path: String,
    },
    PathDelete {
        profile_id: String,
        rel_path: String,
        base_hash: Option<[u8; 32]>,
    },
    /// Receiver -> Sender: result of a `PathDelete`.
    PathAck {
        profile_id: String,
        rel_path: String,
        ok: bool,
        error: Option<String>,
    },
    /// End-to-end sync barrier for `hvsync wait`.
    SyncBarrier {
        profile_id: Option<String>,
        barrier_id: u64,
    },
    SyncBarrierAck {
        barrier_id: u64,
        ok: bool,
        error: Option<String>,
    },
    /// Guest -> Host: ask the Host to run a full reconciliation for this profile. Sent when the
    /// Guest's file watcher reports an overflow/error and may have missed local changes.
    ReconcileRequest {
        profile_id: String,
    },
}

/// Local IPC messages between CLI (`hvsync status` / `hvsync wait`), the monitor window and running daemon/GUI.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum IpcRequest {
    Status,
    /// Full UI snapshot (connection, per-profile stats, activity, logs, conflicts).
    Snapshot,
    Wait {
        /// Optional profile name or ID; None waits for all enabled profiles.
        profile: Option<String>,
        timeout_ms: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileRuntimeStatus {
    pub id: String,
    pub name: String,
    /// Directory this side syncs for the profile (host path on Host, guest path on Guest).
    pub local_path: String,
    pub enabled: bool,
    pub paused: bool,
    pub state: String,
    pub pending_events: usize,
    pub files_synced: u64,
    pub bytes_synced: u64,
    pub conflicts: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum IpcResponse {
    Status {
        role: PeerRole,
        connected: bool,
        transport_label: String,
        peer_name: Option<String>,
        profiles: Vec<ProfileRuntimeStatus>,
    },
    Snapshot(Box<EngineSnapshot>),
    WaitOk {
        elapsed_ms: u64,
    },
    Error {
        message: String,
    },
}
