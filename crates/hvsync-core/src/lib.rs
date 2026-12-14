pub mod engine;
pub mod fs_ops;
pub mod ignore_rules;
pub mod ipc;
pub mod single_instance;
pub mod state;
pub mod watcher;

pub use engine::{
    handle_ipc_request, run_guest_daemon, start_guest_engine, start_host_engine, EngineEvent,
    EngineRuntime, SyncHandle,
};
pub use hvsync_protocol::{
    ActivityEntry, ConflictRecord, EngineSnapshot, LogEntry, LogLevel, SyncDirection,
};
pub use ignore_rules::IgnoreMatcher;
pub use ipc::{ipc_request, pipe_name_for_role};
pub use single_instance::{acquire_single_instance, SingleInstanceGuard};
