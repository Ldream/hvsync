use hvsync_core::{handle_ipc_request, run_guest_daemon, start_guest_engine, start_host_engine};
use hvsync_protocol::{
    read_message, write_message, AppConfig, IgnorePreset, IpcRequest, IpcResponse, PeerRole,
    ProfileConfig, TransportConfig, WireMessage,
};
use std::fs;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tempfile::TempDir;

fn free_local_addr() -> String {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

async fn connect_and_read_host_hello(addr: &str) -> (tokio::net::TcpStream, bool, u64) {
    loop {
        let Ok(mut stream) = tokio::net::TcpStream::connect(addr).await else {
            tokio::time::sleep(Duration::from_millis(30)).await;
            continue;
        };
        match tokio::time::timeout(
            Duration::from_secs(1),
            read_message::<_, WireMessage>(&mut stream),
        )
        .await
        {
            Ok(Ok(Some(WireMessage::Hello {
                nonce,
                auth_required,
                ..
            }))) => return (stream, auth_required, nonce),
            _ => tokio::time::sleep(Duration::from_millis(30)).await,
        }
    }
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
    fs::write(
        host_rust.join("src/main.rs"),
        b"fn main() { println!(\"v1\"); }",
    )
    .unwrap();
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
            auth_token: String::new(),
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
            auth_token: String::new(),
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
        fs::write(
            target_dir.join(format!("dep_{}.rlib", i)),
            b"tiny_build_artifact",
        )
        .unwrap();
    }
    fs::write(
        host_rust.join("src/lib.rs"),
        b"pub fn answer() -> i32 { 42 }",
    )
    .unwrap();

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
            auth_token: String::new(),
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
    wait_file_content(
        &host_dir.join("notes.txt"),
        b"guest newer edit",
        Duration::from_secs(5),
    )
    .await;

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
    assert!(
        has_backup,
        "older local file must be backed up as .conflict-*.txt"
    );

    // Waiting for a profile that does not exist must fail instead of reporting success.
    let err = host_rt
        .handle
        .wait_synced(Some("no-such-profile".into()), Duration::from_secs(3))
        .await
        .expect_err("wait for an unknown profile must be rejected");
    assert!(
        err.to_string().contains("未找到同步工程"),
        "unexpected error: {err:#}"
    );

    host_rt.handle.shutdown();
    let _ = stop_tx.send(());
    let _ = host_rt.task.await;
    let _ = guest_task.await;
}

/// A loopback port that was bound a moment ago and is closed again: connects are refused at once.
fn closed_local_addr() -> String {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

/// Shared checks for a Guest engine that cannot reach any Host.
async fn assert_disconnected_guest_engine(cfg: AppConfig) {
    let tmp = TempDir::new().unwrap();
    let engine = start_guest_engine(cfg, tmp.path().join("guest_state"), false);

    let resp = handle_ipc_request(engine.handle.clone(), IpcRequest::Snapshot).await;
    let IpcResponse::Snapshot(snap) = resp else {
        panic!("expected a Snapshot response");
    };
    assert_eq!(snap.role, PeerRole::Guest);
    assert!(!snap.connected);

    // The monitor window receives snapshots over the same framed channel as the CLI.
    let (mut a, mut b) = tokio::io::duplex(64 * 1024);
    let writer = tokio::spawn(async move {
        write_message(&mut a, &IpcResponse::Snapshot(snap))
            .await
            .unwrap()
    });
    let round_tripped: IpcResponse = read_message(&mut b).await.unwrap().unwrap();
    writer.await.unwrap();
    assert!(matches!(
        round_tripped,
        IpcResponse::Snapshot(s) if s.role == PeerRole::Guest
    ));

    // `wait` must fail fast while disconnected instead of hanging until a Host appears.
    let wait = tokio::time::timeout(
        Duration::from_secs(2),
        engine.handle.wait_synced(None, Duration::from_secs(30)),
    )
    .await
    .expect("wait must not hang while disconnected");
    assert!(wait.is_err());

    // Shutdown must be honoured while disconnected, i.e. without a Host connection to ride on.
    engine.handle.shutdown();
    tokio::time::timeout(Duration::from_secs(3), engine.task)
        .await
        .expect("engine must exit on shutdown while disconnected")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guest_engine_without_transports_serves_snapshot_fails_wait_and_stops() {
    // No transport at all: the engine never leaves its reconnect loop.
    assert_disconnected_guest_engine(AppConfig {
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: false,
            ..TransportConfig::default()
        },
        ..AppConfig::default()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guest_engine_refused_by_host_serves_snapshot_fails_wait_and_stops() {
    // TCP towards a port nobody listens on: every connect attempt is refused, then backed off.
    assert_disconnected_guest_engine(AppConfig {
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: true,
            tcp_connect_addr: closed_local_addr(),
            ..TransportConfig::default()
        },
        ..AppConfig::default()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guest_wait_fails_when_host_disconnects_before_acking_barrier() {
    let tmp = TempDir::new().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    // A Host stand-in that drops the connection as soon as the barrier request arrives.
    let host = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut rd, mut wr) = stream.into_split();
        write_message(
            &mut wr,
            &WireMessage::Hello {
                role: PeerRole::Host,
                protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
                machine_name: "FAKE-HOST".into(),
                nonce: 0,
                auth_required: false,
                auth_proof: None,
            },
        )
        .await
        .unwrap();
        loop {
            match read_message::<_, WireMessage>(&mut rd).await {
                Ok(Some(WireMessage::Hello { .. })) => {
                    // Accept the handshake so the Guest marks itself connected.
                    write_message(
                        &mut wr,
                        &WireMessage::ApplyProfiles {
                            profiles: Vec::new(),
                        },
                    )
                    .await
                    .unwrap();
                }
                Ok(Some(WireMessage::SyncBarrier { .. })) | Ok(None) | Err(_) => break,
                Ok(Some(_)) => {}
            }
        }
        // Dropping the halves closes the connection without ever sending `SyncBarrierAck`.
    });

    let cfg = AppConfig {
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: true,
            tcp_connect_addr: addr,
            ..TransportConfig::default()
        },
        ..AppConfig::default()
    };
    let engine = start_guest_engine(cfg, tmp.path().join("guest_state"), false);

    // Issue the `wait` only once connected: before that it is rejected outright instead of
    // turning into a barrier.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !engine.handle.snapshot().connected {
        assert!(
            Instant::now() < deadline,
            "engine never connected to the Host stand-in"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        engine.handle.wait_synced(None, Duration::from_secs(60)),
    )
    .await
    .expect("a `wait` whose barrier is cut off by a disconnect must fail, not hang");
    let err = outcome.expect_err("`wait` must fail when its barrier is never acknowledged");
    assert!(
        err.to_string().contains("断开连接"),
        "unexpected failure reason: {err:#}"
    );

    tokio::time::timeout(Duration::from_secs(5), host)
        .await
        .expect("Host stand-in never saw the barrier request")
        .unwrap();
    engine.handle.shutdown();
    tokio::time::timeout(Duration::from_secs(3), engine.task)
        .await
        .expect("engine must exit on shutdown while disconnected")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guest_wait_times_out_when_host_never_acks_barrier() {
    let tmp = TempDir::new().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    // A Host stand-in that completes the handshake but never answers a sync barrier.
    let host = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut rd, mut wr) = stream.into_split();
        write_message(
            &mut wr,
            &WireMessage::Hello {
                role: PeerRole::Host,
                protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
                machine_name: "SILENT-HOST".into(),
                nonce: 7,
                auth_required: false,
                auth_proof: None,
            },
        )
        .await
        .unwrap();
        while let Ok(Ok(Some(msg))) = tokio::time::timeout(
            Duration::from_secs(10),
            read_message::<_, WireMessage>(&mut rd),
        )
        .await
        {
            match msg {
                WireMessage::Hello { .. } => {
                    write_message(
                        &mut wr,
                        &WireMessage::ApplyProfiles {
                            profiles: Vec::new(),
                        },
                    )
                    .await
                    .unwrap();
                }
                WireMessage::SyncBarrier { .. } => {
                    // Stay connected without acknowledging the barrier.
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
                _ => {}
            }
        }
    });

    let cfg = AppConfig {
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: true,
            tcp_connect_addr: addr,
            ..TransportConfig::default()
        },
        ..AppConfig::default()
    };
    let engine = start_guest_engine(cfg, tmp.path().join("guest_state"), false);

    let deadline = Instant::now() + Duration::from_secs(5);
    while !engine.handle.snapshot().connected {
        assert!(Instant::now() < deadline, "engine never connected");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let started = Instant::now();
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        engine.handle.wait_synced(None, Duration::from_millis(400)),
    )
    .await
    .expect("an unacknowledged barrier must not outlive the wait timeout");
    let err = outcome.expect_err("wait must time out");
    assert!(
        err.to_string().contains("超时"),
        "unexpected failure reason: {err:#}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "wait did not respect its own timeout"
    );

    host.abort();
    engine.handle.shutdown();
    tokio::time::timeout(Duration::from_secs(3), engine.task)
        .await
        .expect("engine must exit on shutdown")
        .unwrap();
}

fn auth_proof(token: &str, nonce: u64) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(token.as_bytes());
    hasher.update(&nonce.to_le_bytes());
    *hasher.finalize().as_bytes()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_rejects_a_wrong_token_and_accepts_the_right_one() {
    let tmp = TempDir::new().unwrap();
    let addr = free_local_addr();
    let host_cfg = AppConfig {
        show_console: false,
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: true,
            tcp_listen_addr: addr.clone(),
            tcp_connect_addr: addr.clone(),
            auth_token: "secret".into(),
            ..TransportConfig::default()
        },
        profiles: vec![],
    };
    let host_rt = start_host_engine(host_cfg, tmp.path().join("host_state"), false);

    // Connect and read the Host's challenge.
    let mut stream = loop {
        match tokio::net::TcpStream::connect(&addr).await {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    };
    let hello: WireMessage = read_message(&mut stream).await.unwrap().unwrap();
    let _nonce = match hello {
        WireMessage::Hello {
            nonce,
            auth_required,
            ..
        } => {
            assert!(auth_required);
            nonce
        }
        other => panic!("expected Host Hello, got {other:?}"),
    };

    // Wrong proof: the Host must close the connection without applying anything.
    write_message(
        &mut stream,
        &WireMessage::Hello {
            role: PeerRole::Guest,
            protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
            machine_name: "INTRUDER".into(),
            nonce: 0,
            auth_required: false,
            auth_proof: Some([0u8; 32]),
        },
    )
    .await
    .unwrap();
    let next = tokio::time::timeout(
        Duration::from_secs(3),
        read_message::<_, WireMessage>(&mut stream),
    )
    .await
    .expect("host did not close the rejected connection");
    match next {
        Ok(None) | Err(_) => {}
        Ok(Some(other)) => panic!("unexpected message after bad auth: {other:?}"),
    }

    // Correct proof: retry until the old session has been torn down, then expect ApplyProfiles.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut accepted = false;
    while Instant::now() < deadline && !accepted {
        let Ok(mut stream) = tokio::net::TcpStream::connect(&addr).await else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let Ok(Ok(Some(hello))) = tokio::time::timeout(
            Duration::from_secs(1),
            read_message::<_, WireMessage>(&mut stream),
        )
        .await
        else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let WireMessage::Hello {
            nonce,
            auth_required,
            ..
        } = hello
        else {
            continue;
        };
        assert!(auth_required);
        let proof = auth_proof("secret", nonce);
        let _ = write_message(
            &mut stream,
            &WireMessage::Hello {
                role: PeerRole::Guest,
                protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
                machine_name: "LEGIT".into(),
                nonce: 0,
                auth_required: false,
                auth_proof: Some(proof),
            },
        )
        .await;
        match tokio::time::timeout(
            Duration::from_secs(1),
            read_message::<_, WireMessage>(&mut stream),
        )
        .await
        {
            Ok(Ok(Some(WireMessage::ApplyProfiles { .. }))) => accepted = true,
            _ => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    assert!(
        accepted,
        "Host never accepted the correctly authenticated Guest"
    );

    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_guest_backs_off_instead_of_spinning() {
    let tmp = TempDir::new().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let accepts = std::sync::Arc::new(AtomicUsize::new(0));
    let accepts_task = std::sync::Arc::clone(&accepts);
    let host = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            accepts_task.fetch_add(1, Ordering::SeqCst);
            // Drop immediately: simulates an auth/protocol rejection before any Hello.
            drop(stream);
        }
    });

    let cfg = AppConfig {
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: true,
            tcp_connect_addr: addr,
            ..TransportConfig::default()
        },
        ..AppConfig::default()
    };
    let engine = start_guest_engine(cfg, tmp.path().join("guest_state"), false);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let count = accepts.load(Ordering::SeqCst);
    assert!(count >= 1, "guest never attempted to connect");
    assert!(
        count <= 5,
        "guest reconnected in a tight loop: {count} attempts within 1.2s"
    );

    host.abort();
    engine.handle.shutdown();
    tokio::time::timeout(Duration::from_secs(2), engine.task)
        .await
        .expect("engine must stop promptly during reconnect backoff")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_applies_auth_token_reload_without_restart() {
    let tmp = TempDir::new().unwrap();
    let addr = free_local_addr();
    let mut cfg = AppConfig {
        show_console: false,
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: true,
            tcp_listen_addr: addr.clone(),
            tcp_connect_addr: addr.clone(),
            auth_token: String::new(),
            ..TransportConfig::default()
        },
        profiles: vec![],
    };
    let host_rt = start_host_engine(cfg.clone(), tmp.path().join("host_state"), false);

    let (stream, auth_required, _nonce) = connect_and_read_host_hello(&addr).await;
    assert!(
        !auth_required,
        "a host without auth_token must not demand authentication"
    );
    drop(stream);

    // Fill in a token through the same hot-reload path the GUI uses.
    cfg.transport.auth_token = "hot-secret".into();
    host_rt.handle.reload_config(cfg.clone());
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut accepted = None;
    while Instant::now() < deadline && accepted.is_none() {
        let (mut stream, auth_required, nonce) = connect_and_read_host_hello(&addr).await;
        if auth_required {
            let proof = auth_proof("hot-secret", nonce);
            write_message(
                &mut stream,
                &WireMessage::Hello {
                    role: PeerRole::Guest,
                    protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
                    machine_name: "HOT".into(),
                    nonce: 0,
                    auth_required: false,
                    auth_proof: Some(proof),
                },
            )
            .await
            .unwrap();
            if let Ok(Ok(Some(WireMessage::ApplyProfiles { .. }))) = tokio::time::timeout(
                Duration::from_secs(1),
                read_message::<_, WireMessage>(&mut stream),
            )
            .await
            {
                accepted = Some(stream);
            }
        } else {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let stream = accepted.expect("reloaded auth_token was not applied to handshakes");
    drop(stream);

    // Clearing the token must also take effect without a restart.
    cfg.transport.auth_token.clear();
    host_rt.handle.reload_config(cfg);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut cleared = false;
    while Instant::now() < deadline && !cleared {
        let (mut stream, auth_required, nonce) = connect_and_read_host_hello(&addr).await;
        if !auth_required {
            let proof = auth_proof("", nonce);
            write_message(
                &mut stream,
                &WireMessage::Hello {
                    role: PeerRole::Guest,
                    protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
                    machine_name: "CLEARED".into(),
                    nonce: 0,
                    auth_required: false,
                    auth_proof: Some(proof),
                },
            )
            .await
            .unwrap();
            if let Ok(Ok(Some(WireMessage::ApplyProfiles { .. }))) = tokio::time::timeout(
                Duration::from_secs(1),
                read_message::<_, WireMessage>(&mut stream),
            )
            .await
            {
                cleared = true;
                drop(stream);
            }
        } else {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    assert!(
        cleared,
        "cleared auth_token still demanded authentication after hot reload"
    );

    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unauthenticated_connection_cannot_hold_the_host_slot() {
    let tmp = TempDir::new().unwrap();
    let addr = free_local_addr();
    let host_cfg = AppConfig {
        show_console: false,
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: true,
            tcp_listen_addr: addr.clone(),
            tcp_connect_addr: addr.clone(),
            ..TransportConfig::default()
        },
        profiles: vec![],
    };
    let host_rt = start_host_engine(host_cfg, tmp.path().join("host_state"), false);

    // First client reads the Hello but never answers it.
    let (mut first, _, _) = connect_and_read_host_hello(&addr).await;

    // A legitimate second client must be able to replace the unauthenticated slot.
    let (mut second, auth_required, nonce) = connect_and_read_host_hello(&addr).await;
    assert!(!auth_required);
    write_message(
        &mut second,
        &WireMessage::Hello {
            role: PeerRole::Guest,
            protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
            machine_name: "LEGIT".into(),
            nonce: 0,
            auth_required: false,
            auth_proof: Some(auth_proof("", nonce)),
        },
    )
    .await
    .unwrap();
    let resp = tokio::time::timeout(
        Duration::from_secs(2),
        read_message::<_, WireMessage>(&mut second),
    )
    .await
    .expect("replacement client was not served");
    assert!(matches!(resp, Ok(Some(WireMessage::ApplyProfiles { .. }))));
    assert!(
        host_rt.handle.snapshot().connected,
        "host must report connected only after the handshake succeeds"
    );

    // The first (unauthenticated) client must have been disconnected.
    let first_closed = tokio::time::timeout(Duration::from_secs(2), async {
        while let Ok(Some(_)) = read_message::<_, WireMessage>(&mut first).await {}
    })
    .await;
    assert!(
        first_closed.is_ok(),
        "unauthenticated connection was not dropped when replaced"
    );

    // A fresh silent connection must be closed by the handshake timeout.
    drop(second);
    let (mut silent, _, _) = connect_and_read_host_hello(&addr).await;
    let started = Instant::now();
    let closed = tokio::time::timeout(Duration::from_secs(9), async {
        while let Ok(Some(_)) = read_message::<_, WireMessage>(&mut silent).await {}
    })
    .await;
    assert!(
        closed.is_ok(),
        "connection that never completes the handshake was not closed"
    );
    assert!(
        started.elapsed() >= Duration::from_secs(4),
        "handshake timeout fired too early ({:?})",
        started.elapsed()
    );
    assert!(!host_rt.handle.snapshot().connected);

    // A pre-handshake Ping must not keep a connection alive: it is not trusted yet.
    let (mut pinger, _, _) = connect_and_read_host_hello(&addr).await;
    write_message(
        &mut pinger,
        &WireMessage::Ping {
            seq: 1,
            sent_at_ms: 0,
        },
    )
    .await
    .unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        while let Ok(Some(_)) = read_message::<_, WireMessage>(&mut pinger).await {}
    })
    .await;
    assert!(
        closed.is_ok(),
        "pre-handshake Ping kept an unauthenticated connection alive"
    );

    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guest_with_token_rejects_an_unauthenticated_host() {
    let tmp = TempDir::new().unwrap();
    let addr = free_local_addr();
    let host_cfg = AppConfig {
        show_console: false,
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: true,
            tcp_listen_addr: addr.clone(),
            tcp_connect_addr: addr.clone(),
            auth_token: String::new(),
            ..TransportConfig::default()
        },
        profiles: vec![],
    };
    let host_rt = start_host_engine(host_cfg.clone(), tmp.path().join("host_state"), false);

    let guest_cfg = AppConfig {
        transport: TransportConfig {
            enable_hyperv: false,
            enable_tcp: true,
            tcp_connect_addr: addr,
            auth_token: "guest-secret".into(),
            ..TransportConfig::default()
        },
        ..AppConfig::default()
    };
    let guest = start_guest_engine(guest_cfg, tmp.path().join("guest_state"), false);

    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        !guest.handle.snapshot().connected,
        "a Guest with auth_token must not accept a Host that has auth disabled"
    );
    assert!(!host_rt.handle.snapshot().connected);

    guest.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), guest.task).await;
    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}
