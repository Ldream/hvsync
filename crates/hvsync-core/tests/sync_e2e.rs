use hvsync_core::{run_guest_daemon, start_host_engine};
use hvsync_protocol::{AppConfig, IgnorePreset, ProfileConfig, TransportConfig};
use std::fs;
use std::net::TcpListener;
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn free_local_addr() -> String {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

async fn wait_connected(handle: &hvsync_core::SyncHandle, timeout: Duration) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if handle.snapshot().connected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("timed out waiting for guest connection");
}

async fn wait_file_content(path: &std::path::Path, expected: &[u8], timeout: Duration) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(bytes) = fs::read(path) {
            if bytes == expected {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let actual = fs::read(path).ok();
    panic!(
        "timed out waiting for {:?}: expected {:?} bytes, actual {:?}",
        path,
        expected.len(),
        actual.map(|v| v.len())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_multi_project_rust_storm_embedded_whitelist_large_file_and_git_lock() {
    let tmp = TempDir::new().unwrap();
    let host_rust = tmp.path().join("host_rust");
    let guest_rust = tmp.path().join("guest_rust");
    let host_emb = tmp.path().join("host_emb");
    let guest_emb = tmp.path().join("guest_emb");
    let host_state = tmp.path().join("host_state");
    let guest_state = tmp.path().join("guest_state");

    fs::create_dir_all(host_rust.join("src")).unwrap();
    fs::create_dir_all(host_rust.join(".git")).unwrap();
    fs::create_dir_all(host_emb.join("build/release")).unwrap();

    // Seed initial files on host before connecting
    fs::write(host_rust.join("src/main.rs"), b"fn main() { println!(\"v1\"); }").unwrap();
    fs::write(host_rust.join(".git/HEAD"), b"ref: refs/heads/main\n").unwrap();
    fs::write(host_rust.join(".git/index.lock"), b"SHOULD_NOT_SYNC").unwrap();
    fs::write(host_emb.join("build/release/app.o"), b"OBJECT_IGNORED").unwrap();
    fs::write(host_emb.join("build/release/firmware.bin"), b"FIRMWARE_V1").unwrap();

    let addr = free_local_addr();
    let mut p_rust = ProfileConfig::new(
        "rust-demo",
        host_rust.to_string_lossy(),
        guest_rust.to_string_lossy(),
    );
    p_rust.presets = vec![IgnorePreset::Rust];
    p_rust.debounce_ms = 40;

    let mut p_emb = ProfileConfig::new(
        "stm32-fw",
        host_emb.to_string_lossy(),
        guest_emb.to_string_lossy(),
    );
    p_emb.presets = vec![IgnorePreset::Embedded, IgnorePreset::EmbeddedFirmwareAllow];
    p_emb.debounce_ms = 40;

    let host_cfg = AppConfig {
        show_console: false,
        transport: TransportConfig {
            enable_hyperv: false,
            hyperv_service_guid: hvsync_protocol::config::DEFAULT_HV_SERVICE_GUID.into(),
            enable_tcp: true,
            tcp_listen_addr: addr.clone(),
            tcp_connect_addr: addr.clone(),
        },
        profiles: vec![p_rust, p_emb],
    };

    let guest_cfg = AppConfig {
        show_console: false,
        transport: TransportConfig {
            enable_hyperv: false,
            hyperv_service_guid: hvsync_protocol::config::DEFAULT_HV_SERVICE_GUID.into(),
            enable_tcp: true,
            tcp_listen_addr: addr.clone(),
            tcp_connect_addr: addr.clone(),
        },
        profiles: vec![],
    };

    let host_rt = start_host_engine(host_cfg, host_state, false);
    let (guest_stop_tx, guest_stop_rx) = tokio::sync::oneshot::channel();
    let guest_task = tokio::spawn(async move {
        run_guest_daemon(guest_cfg, guest_state, false, Some(guest_stop_rx))
            .await
            .unwrap();
    });

    wait_connected(&host_rt.handle, Duration::from_secs(5)).await;

    // 1. Initial reconciliation across BOTH projects
    wait_file_content(
        &guest_rust.join("src/main.rs"),
        b"fn main() { println!(\"v1\"); }",
        Duration::from_secs(5),
    )
    .await;
    wait_file_content(
        &guest_rust.join(".git/HEAD"),
        b"ref: refs/heads/main\n",
        Duration::from_secs(5),
    )
    .await;
    wait_file_content(
        &guest_emb.join("build/release/firmware.bin"),
        b"FIRMWARE_V1",
        Duration::from_secs(5),
    )
    .await;

    // Verify `.git/index.lock` and `build/release/app.o` were NEVER synced!
    assert!(!guest_rust.join(".git/index.lock").exists());
    assert!(!guest_emb.join("build/release/app.o").exists());

    // 2. Simulate Rust `cargo build` writing 300 tiny files in `target/` + editing `src/lib.rs`
    let target_dir = host_rust.join("target/debug/deps");
    fs::create_dir_all(&target_dir).unwrap();
    let t0 = Instant::now();
    for i in 0..300 {
        fs::write(target_dir.join(format!("dep_{}.rlib", i)), b"tiny_build_artifact").unwrap();
    }
    fs::write(host_rust.join("src/lib.rs"), b"pub fn answer() -> i32 { 42 }").unwrap();

    wait_file_content(
        &guest_rust.join("src/lib.rs"),
        b"pub fn answer() -> i32 { 42 }",
        Duration::from_secs(5),
    )
    .await;
    let sync_ms = t0.elapsed().as_millis();
    assert!(
        sync_ms < 2500,
        "Rust target/ storm should not slow down src/ sync (took {} ms)",
        sync_ms
    );
    assert!(
        !guest_rust.join("target").exists(),
        "target/ directory must never be synced"
    );

    // 3. Bidirectional edit: Guest modifies `src/main.rs` -> synced back to Host
    fs::write(
        guest_rust.join("src/main.rs"),
        b"fn main() { println!(\"edited_by_vm_agent\"); }",
    )
    .unwrap();
    wait_file_content(
        &host_rust.join("src/main.rs"),
        b"fn main() { println!(\"edited_by_vm_agent\"); }",
        Duration::from_secs(5),
    )
    .await;

    // 4. Large file (> 512 KiB streaming chunked transfer) Host -> Guest
    let big_payload: Vec<u8> = (0..(1200 * 1024)).map(|i| (i % 251) as u8).collect();
    fs::write(host_emb.join("build/release/firmware.elf"), &big_payload).unwrap();
    wait_file_content(
        &guest_emb.join("build/release/firmware.elf"),
        &big_payload,
        Duration::from_secs(8),
    )
    .await;

    // 5. Sync barrier (`wait_synced`) completes cleanly
    let barrier_ms = host_rt
        .handle
        .wait_synced(None, Duration::from_secs(5))
        .await
        .expect("wait_synced should succeed");
    assert!(barrier_ms < 4000);

    // 6. Deletion propagates cleanly
    fs::remove_file(guest_rust.join("src/lib.rs")).unwrap();
    let start_del = Instant::now();
    while host_rust.join("src/lib.rs").exists() && start_del.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(!host_rust.join("src/lib.rs").exists());

    host_rt.handle.shutdown();
    let _ = guest_stop_tx.send(());
    let _ = host_rt.task.await;
    let _ = guest_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_conflict_preserves_backup_and_converges_on_newer() {
    let tmp = TempDir::new().unwrap();
    let host_dir = tmp.path().join("host_c");
    let guest_dir = tmp.path().join("guest_c");
    let host_state = tmp.path().join("host_state_c");
    let guest_state = tmp.path().join("guest_state_c");
    fs::create_dir_all(&host_dir).unwrap();
    fs::create_dir_all(&guest_dir).unwrap();

    // Both sides start with divergent versions of the SAME file (guest version is newer)
    fs::write(host_dir.join("notes.txt"), b"host older edit").unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    fs::write(guest_dir.join("notes.txt"), b"guest newer edit").unwrap();

    let addr = free_local_addr();
    let p = ProfileConfig::new(
        "conflict-demo",
        host_dir.to_string_lossy(),
        guest_dir.to_string_lossy(),
    );
    let host_cfg = AppConfig {
        show_console: false,
        transport: TransportConfig {
            enable_hyperv: false,
            hyperv_service_guid: hvsync_protocol::config::DEFAULT_HV_SERVICE_GUID.into(),
            enable_tcp: true,
            tcp_listen_addr: addr.clone(),
            tcp_connect_addr: addr.clone(),
        },
        profiles: vec![p],
    };
    let guest_cfg = AppConfig {
        show_console: false,
        transport: host_cfg.transport.clone(),
        profiles: vec![],
    };

    let host_rt = start_host_engine(host_cfg, host_state, false);
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let guest_task = tokio::spawn(async move {
        run_guest_daemon(guest_cfg, guest_state, false, Some(stop_rx))
            .await
            .unwrap();
    });

    wait_connected(&host_rt.handle, Duration::from_secs(5)).await;

    // Host should converge to newer guest content
    wait_file_content(&host_dir.join("notes.txt"), b"guest newer edit", Duration::from_secs(5)).await;

    // And host's older version must be preserved as `notes.conflict-*.txt`
    let has_backup = fs::read_dir(&host_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            name.starts_with("notes.conflict-")
                && name.ends_with(".txt")
                && fs::read(e.path()).ok().as_deref() == Some(b"host older edit")
        });
    assert!(has_backup, "older local file must be backed up as .conflict-*.txt");

    host_rt.handle.shutdown();
    let _ = stop_tx.send(());
    let _ = host_rt.task.await;
    let _ = guest_task.await;
}
