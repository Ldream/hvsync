//! Engine state snapshots: rendered by the in-process GUI and shipped over local IPC to the monitor window.

use crate::message::{PeerRole, ProfileRuntimeStatus};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

pub const MAX_LOG_ENTRIES: usize = 300;
pub const MAX_ACTIVITY_ENTRIES: usize = 200;
pub const MAX_CONFLICT_ENTRIES: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncDirection {
    HostToGuest,
    GuestToHost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LogLevel {
    Info,
    Warn,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub timestamp: String,
    pub level: LogLevel,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivityEntry {
    pub timestamp: String,
    pub profile_id: String,
    pub profile_name: String,
    pub rel_path: String,
    pub direction: SyncDirection,
    pub action: String,
    pub bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConflictRecord {
    pub timestamp: String,
    pub profile_id: String,
    pub profile_name: String,
    pub rel_path: String,
    pub backup_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineSnapshot {
    pub role: PeerRole,
    pub connected: bool,
    pub transport_label: String,
    pub peer_name: Option<String>,
    pub global_paused: bool,
    pub hv_listening: bool,
    pub tcp_listening: bool,
    pub tx_bytes_total: u64,
    pub rx_bytes_total: u64,
    pub profiles: Vec<ProfileRuntimeStatus>,
    pub activities: VecDeque<ActivityEntry>,
    pub logs: VecDeque<LogEntry>,
    pub conflicts: Vec<ConflictRecord>,
}

impl EngineSnapshot {
    pub fn new(role: PeerRole) -> Self {
        Self {
            role,
            connected: false,
            transport_label: "未连接".into(),
            peer_name: None,
            global_paused: false,
            hv_listening: false,
            tcp_listening: false,
            tx_bytes_total: 0,
            rx_bytes_total: 0,
            profiles: Vec::new(),
            activities: VecDeque::with_capacity(MAX_ACTIVITY_ENTRIES),
            logs: VecDeque::with_capacity(MAX_LOG_ENTRIES),
            conflicts: Vec::new(),
        }
    }
}
