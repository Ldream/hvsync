use crate::common::{free_local_addr, read_file_ack, wait_connected, wait_file_content};
use hvsync_core::{run_guest_daemon, start_guest_engine, start_host_engine};
use hvsync_protocol::{
    read_message, write_message, AppConfig, GuestProfileSpec, PeerRole, ProfileConfig,
    TransportConfig, WireMessage,
};
use std::fs;
use std::time::{Duration, Instant};
use tempfile::TempDir;

async fn assert_path_remap_merges_instead_of_deleting(remap_host_path: bool) {
    let tmp = TempDir::new().unwrap();
    let host_old = tmp.path().join("host_old");
    let host_new = tmp.path().join("host_new");
    let guest_old = tmp.path().join("guest_old");
    let guest_new = tmp.path().join("guest_new");
    fs::create_dir_all(&host_old).unwrap();
    fs::create_dir_all(&host_new).unwrap();
    fs::write(host_old.join("doc.txt"), b"v1").unwrap();

    let addr = free_local_addr();
    let mut profile = ProfileConfig::new(
        "remap",
        host_old.to_string_lossy(),
        guest_old.to_string_lossy(),
    );
    profile.debounce_ms = 40;
    let transport = TransportConfig {
        enable_hyperv: false,
        enable_tcp: true,
        tcp_listen_addr: addr.clone(),
        tcp_connect_addr: addr.clone(),
        auth_token: String::new(),
        ..TransportConfig::default()
    };
    let host_cfg = AppConfig {
        transport: transport.clone(),
        profiles: vec![profile.clone()],
        ..AppConfig::default()
    };
    let guest_cfg = AppConfig {
        transport: transport.clone(),
        profiles: Vec::new(),
        ..AppConfig::default()
    };
    let host_rt = start_host_engine(host_cfg, tmp.path().join("host_state"), false);
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let guest_task = tokio::spawn(async move {
        run_guest_daemon(
            guest_cfg,
            tmp.path().join("guest_state"),
            false,
            Some(stop_rx),
        )
        .await
        .unwrap();
    });

    wait_connected(&host_rt.handle, Duration::from_secs(5)).await;
    wait_file_content(&guest_old.join("doc.txt"), b"v1", Duration::from_secs(5)).await;
    host_rt
        .handle
        .wait_synced(Some("remap".into()), Duration::from_secs(8))
        .await
        .expect("the initial file must be acknowledged before the path is remapped");

    if remap_host_path {
        profile.host_path = host_new.to_string_lossy().into_owned();
    } else {
        profile.guest_path = guest_new.to_string_lossy().into_owned();
    }
    host_rt.handle.reload_config(AppConfig {
        transport,
        profiles: vec![profile],
        ..AppConfig::default()
    });

    if remap_host_path {
        // The old baseline must not be applied to the new host directory: the guest's file is
        // merged into the new host root instead of being interpreted as deleted by the guest.
        wait_file_content(&host_new.join("doc.txt"), b"v1", Duration::from_secs(10)).await;
        assert!(
            guest_old.join("doc.txt").is_file(),
            "remapping host_path must not delete the guest's file"
        );
    } else {
        // The guest must reset its baseline when its root changes, so its new empty directory
        // pulls files from the host instead of the host inferring the guest deleted them.
        wait_file_content(&guest_new.join("doc.txt"), b"v1", Duration::from_secs(10)).await;
        assert!(
            host_old.join("doc.txt").is_file(),
            "remapping guest_path must not delete the host's file"
        );
    }
    host_rt
        .handle
        .wait_synced(Some("remap".into()), Duration::from_secs(10))
        .await
        .expect("the merge after a path remap must converge");

    host_rt.handle.shutdown();
    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), host_rt.task).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), guest_task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remapping_host_path_merges_instead_of_deleting_guest_files() {
    assert_path_remap_merges_instead_of_deleting(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remapping_guest_path_merges_instead_of_deleting_host_files() {
    assert_path_remap_merges_instead_of_deleting(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_wait_reports_a_guest_mount_failure() {
    let tmp = TempDir::new().unwrap();
    let host_dir = tmp.path().join("host");
    fs::create_dir_all(&host_dir).unwrap();
    // A file where a directory component is required makes the Guest's create_dir_all fail.
    let blocker = tmp.path().join("blocker");
    fs::write(&blocker, b"not a directory").unwrap();
    let invalid_guest_path = blocker.join("sub");

    let addr = free_local_addr();
    let mut profile = ProfileConfig::new(
        "bad-mount",
        host_dir.to_string_lossy(),
        invalid_guest_path.to_string_lossy(),
    );
    profile.debounce_ms = 40;
    let transport = TransportConfig {
        enable_hyperv: false,
        enable_tcp: true,
        tcp_listen_addr: addr.clone(),
        tcp_connect_addr: addr.clone(),
        auth_token: String::new(),
        ..TransportConfig::default()
    };
    let host_rt = start_host_engine(
        AppConfig {
            transport: transport.clone(),
            profiles: vec![profile],
            ..AppConfig::default()
        },
        tmp.path().join("host_state"),
        false,
    );
    let guest = start_guest_engine(
        AppConfig {
            transport,
            profiles: Vec::new(),
            ..AppConfig::default()
        },
        tmp.path().join("guest_state"),
        false,
    );
    wait_connected(&host_rt.handle, Duration::from_secs(5)).await;

    let outcome = tokio::time::timeout(
        Duration::from_secs(8),
        host_rt
            .handle
            .wait_synced(Some("bad-mount".into()), Duration::from_secs(20)),
    )
    .await
    .expect("wait must fail fast when the Guest cannot mount the profile");
    let err = outcome.expect_err("a failed Guest mount must fail wait");
    assert!(
        err.to_string().contains("挂载失败"),
        "unexpected wait failure: {err:#}"
    );

    guest.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), guest.task).await;
    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guest_rejects_bad_hash_and_ignored_paths_with_a_negative_file_ack() {
    let tmp = TempDir::new().unwrap();
    let guest_dir = tmp.path().join("guest");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let spec = GuestProfileSpec {
        id: "p1".into(),
        name: "profile".into(),
        guest_path: guest_dir.to_string_lossy().into_owned(),
        path_identity: "host=c:\\host\nguest=c:\\guest".into(),
        enabled: true,
        presets: Vec::new(),
        custom_ignores: vec!["*.log".into()],
        debounce_ms: 40,
    };

    let host = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut rd, mut wr) = stream.into_split();
        write_message(
            &mut wr,
            &WireMessage::Hello {
                role: PeerRole::Host,
                protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
                machine_name: "TEST-HOST".into(),
                nonce: 21,
                auth_required: false,
                auth_proof: None,
            },
        )
        .await
        .unwrap();

        loop {
            match tokio::time::timeout(
                Duration::from_secs(3),
                read_message::<_, WireMessage>(&mut rd),
            )
            .await
            {
                Ok(Ok(Some(WireMessage::Hello { .. }))) => break,
                Ok(Ok(Some(_))) => continue,
                other => panic!("Guest never sent its Hello: {other:?}"),
            }
        }
        write_message(
            &mut wr,
            &WireMessage::ApplyProfiles {
                profiles: vec![spec],
            },
        )
        .await
        .unwrap();
        loop {
            match tokio::time::timeout(
                Duration::from_secs(3),
                read_message::<_, WireMessage>(&mut rd),
            )
            .await
            {
                Ok(Ok(Some(WireMessage::ProfileAck {
                    profile_id,
                    ok,
                    error,
                }))) => {
                    assert_eq!(profile_id, "p1");
                    assert!(ok, "Guest failed to mount the profile: {error:?}");
                    break;
                }
                Ok(Ok(Some(_))) => continue,
                other => panic!("Guest never acknowledged the profile: {other:?}"),
            }
        }

        let data = b"hello";
        let good_hash = *blake3::hash(data).as_bytes();
        let put = |rel_path: &str, hash: [u8; 32], data: &[u8]| WireMessage::FilePutSmall {
            profile_id: "p1".into(),
            rel_path: rel_path.into(),
            mtime_ns: 123,
            hash,
            base_hash: None,
            data: data.to_vec(),
        };

        // 1. A valid payload aimed at an ignored path must be rejected, not written.
        write_message(&mut wr, &put("ignored.log", good_hash, data))
            .await
            .unwrap();
        let (ok, error) = read_file_ack(&mut rd, "ignored.log").await;
        assert!(!ok, "an ignored path must not be accepted");
        assert!(
            error.unwrap_or_default().contains("忽略"),
            "the rejection should explain the ignore rule"
        );

        // 2. A payload whose bytes do not match the declared hash must be rejected.
        write_message(&mut wr, &put("bad.txt", [0u8; 32], data))
            .await
            .unwrap();
        let (ok, error) = read_file_ack(&mut rd, "bad.txt").await;
        assert!(!ok, "a mismatched hash must not be accepted");
        assert!(
            error.unwrap_or_default().contains("哈希"),
            "the rejection should mention the hash check"
        );

        // 3. A valid payload on a tracked path is applied and acknowledged positively.
        write_message(&mut wr, &put("good.txt", good_hash, data))
            .await
            .unwrap();
        let (ok, error) = read_file_ack(&mut rd, "good.txt").await;
        assert!(ok, "a valid file must be acknowledged: {error:?}");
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
    tokio::time::timeout(Duration::from_secs(15), host)
        .await
        .expect("Host stand-in timed out")
        .unwrap();
    assert!(
        !guest_dir.join("ignored.log").exists(),
        "ignored path must not be written"
    );
    assert!(
        !guest_dir.join("bad.txt").exists(),
        "hash-mismatched payload must not be written"
    );
    assert_eq!(
        fs::read(guest_dir.join("good.txt")).unwrap(),
        b"hello",
        "valid payload must be stored"
    );

    engine.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), engine.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_pause_rejects_remote_writes_deletes_and_stale_manifests() {
    let tmp = TempDir::new().unwrap();
    let host_dir = tmp.path().join("host");
    fs::create_dir_all(&host_dir).unwrap();
    let keep_data = b"keep-me";
    let keep_hash = *blake3::hash(keep_data).as_bytes();
    fs::write(host_dir.join("keep.txt"), keep_data).unwrap();

    let addr = free_local_addr();
    let mut profile = ProfileConfig::new("p1", host_dir.to_string_lossy(), r"C:\virtual\guest");
    let profile_id = profile.id.clone();
    profile.debounce_ms = 40;
    let host_rt = start_host_engine(
        AppConfig {
            transport: TransportConfig {
                enable_hyperv: false,
                enable_tcp: true,
                tcp_listen_addr: addr.clone(),
                tcp_connect_addr: addr.clone(),
                auth_token: String::new(),
                ..TransportConfig::default()
            },
            profiles: vec![profile],
            ..AppConfig::default()
        },
        tmp.path().join("host_state"),
        false,
    );

    // Connect a fake Guest and complete the handshake + ProfileAck so Host issues ManifestRequest.
    let stream = loop {
        if let Ok(s) = tokio::net::TcpStream::connect(&addr).await {
            break s;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    };
    let (mut rd, mut wr) = stream.into_split();
    let _hello = tokio::time::timeout(
        Duration::from_secs(3),
        read_message::<_, WireMessage>(&mut rd),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    write_message(
        &mut wr,
        &WireMessage::Hello {
            role: PeerRole::Guest,
            protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
            machine_name: "FAKE-GUEST".into(),
            nonce: 0,
            auth_required: false,
            auth_proof: None,
        },
    )
    .await
    .unwrap();

    // Wait for ApplyProfiles, reply ProfileAck(ok), and wait for ManifestRequest.
    let first_reconcile_id = loop {
        match tokio::time::timeout(
            Duration::from_secs(3),
            read_message::<_, WireMessage>(&mut rd),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        {
            WireMessage::ApplyProfiles { .. } => {
                write_message(
                    &mut wr,
                    &WireMessage::ProfileAck {
                        profile_id: profile_id.clone(),
                        ok: true,
                        error: None,
                    },
                )
                .await
                .unwrap();
            }
            WireMessage::ManifestRequest {
                profile_id: pid,
                reconcile_id,
            } if pid == profile_id => break reconcile_id,
            _ => continue,
        }
    };

    // Pause globally while ManifestRequest is still in flight.
    host_rt.handle.set_global_paused(true);
    let pause_deadline = Instant::now() + Duration::from_secs(3);
    while !host_rt.handle.snapshot().global_paused {
        assert!(
            Instant::now() < pause_deadline,
            "Host never flipped global_paused"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 1. Send a stale empty ManifestResponse: must be discarded and reconciling must stay false.
    write_message(
        &mut wr,
        &WireMessage::ManifestResponse {
            profile_id: profile_id.clone(),
            reconcile_id: first_reconcile_id,
            entries: Vec::new(),
            error: None,
        },
    )
    .await
    .unwrap();

    // 2. Send FilePutSmall, FilePutStart, DirCreate and PathDelete while globally paused: all must
    // be rejected or ignored without touching disk.
    let new_data = b"blocked-while-paused";
    let new_hash = *blake3::hash(new_data).as_bytes();
    write_message(
        &mut wr,
        &WireMessage::FilePutSmall {
            profile_id: profile_id.clone(),
            rel_path: "blocked.txt".into(),
            mtime_ns: 999,
            hash: new_hash,
            base_hash: None,
            data: new_data.to_vec(),
        },
    )
    .await
    .unwrap();
    let (put_ok, put_err) = read_file_ack(&mut rd, "blocked.txt").await;
    assert!(
        !put_ok,
        "FilePutSmall must be rejected while globally paused"
    );
    assert!(
        put_err.unwrap_or_default().contains("暂停"),
        "expected pause rejection reason"
    );

    write_message(
        &mut wr,
        &WireMessage::FilePutStart {
            profile_id: profile_id.clone(),
            transfer_id: 77,
            rel_path: "blocked_large.bin".into(),
            total_size: 1024 * 1024,
            mtime_ns: 999,
            hash: [3u8; 32],
            base_hash: None,
        },
    )
    .await
    .unwrap();
    let (large_ok, large_err) = read_file_ack(&mut rd, "blocked_large.bin").await;
    assert!(
        !large_ok,
        "FilePutStart must be rejected while globally paused"
    );
    assert!(
        large_err.unwrap_or_default().contains("暂停"),
        "expected pause rejection reason for large file"
    );

    write_message(
        &mut wr,
        &WireMessage::DirCreate {
            profile_id: profile_id.clone(),
            rel_path: "blocked_dir".into(),
        },
    )
    .await
    .unwrap();

    write_message(
        &mut wr,
        &WireMessage::PathDelete {
            profile_id: profile_id.clone(),
            rel_path: "keep.txt".into(),
            base_hash: Some(keep_hash),
        },
    )
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "timed out waiting for PathAck");
        match tokio::time::timeout(rem, read_message::<_, WireMessage>(&mut rd))
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            WireMessage::PathAck {
                rel_path,
                ok,
                error,
                ..
            } if rel_path == "keep.txt" => {
                assert!(!ok, "PathDelete must be rejected while globally paused");
                assert!(error.unwrap_or_default().contains("暂停"));
                break;
            }
            _ => continue,
        }
    }

    assert!(!host_dir.join("blocked.txt").exists());
    assert!(!host_dir.join("blocked_large.bin").exists());
    assert!(!host_dir.join("blocked_dir").exists());
    assert_eq!(fs::read(host_dir.join("keep.txt")).unwrap(), keep_data);
    let prof_snap = host_rt
        .handle
        .snapshot()
        .profiles
        .into_iter()
        .find(|p| p.id == profile_id)
        .unwrap();
    assert_ne!(prof_snap.state, "对账中...");

    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn superseded_conflict_sends_negative_ack_and_pushes_newer_local() {
    let tmp = TempDir::new().unwrap();
    let guest_dir = tmp.path().join("guest");
    fs::create_dir_all(&guest_dir).unwrap();
    let newer_local = b"guest-newer-content";
    fs::write(guest_dir.join("c.txt"), newer_local).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let spec = GuestProfileSpec {
        id: "p1".into(),
        name: "profile".into(),
        guest_path: guest_dir.to_string_lossy().into_owned(),
        path_identity: "host=c:\\host\nguest=c:\\guest".into(),
        enabled: true,
        presets: Vec::new(),
        custom_ignores: Vec::new(),
        debounce_ms: 40,
    };

    let host = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut rd, mut wr) = stream.into_split();
        write_message(
            &mut wr,
            &WireMessage::Hello {
                role: PeerRole::Host,
                protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
                machine_name: "TEST-HOST".into(),
                nonce: 33,
                auth_required: false,
                auth_proof: None,
            },
        )
        .await
        .unwrap();
        loop {
            if matches!(
                tokio::time::timeout(
                    Duration::from_secs(3),
                    read_message::<_, WireMessage>(&mut rd),
                )
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
                WireMessage::Hello { .. }
            ) {
                break;
            }
        }
        write_message(
            &mut wr,
            &WireMessage::ApplyProfiles {
                profiles: vec![spec],
            },
        )
        .await
        .unwrap();
        loop {
            if matches!(
                tokio::time::timeout(
                    Duration::from_secs(3),
                    read_message::<_, WireMessage>(&mut rd),
                )
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
                WireMessage::ProfileAck { ok: true, .. }
            ) {
                break;
            }
        }

        // Send an older conflicting payload (mtime_ns = 1 << current time).
        let older_remote = b"host-older-content";
        let older_hash = *blake3::hash(older_remote).as_bytes();
        write_message(
            &mut wr,
            &WireMessage::FilePutSmall {
                profile_id: "p1".into(),
                rel_path: "c.txt".into(),
                mtime_ns: 1,
                hash: older_hash,
                base_hash: None,
                data: older_remote.to_vec(),
            },
        )
        .await
        .unwrap();

        let mut got_pushback = false;
        let mut got_nack = false;
        let deadline = Instant::now() + Duration::from_secs(5);
        while !(got_pushback && got_nack) {
            let rem = deadline.saturating_duration_since(Instant::now());
            assert!(
                !rem.is_zero(),
                "timed out waiting for pushback and negative ack"
            );
            match tokio::time::timeout(rem, read_message::<_, WireMessage>(&mut rd))
                .await
                .unwrap()
                .unwrap()
                .unwrap()
            {
                WireMessage::FilePutSmall { rel_path, data, .. } if rel_path == "c.txt" => {
                    assert_eq!(data, newer_local);
                    got_pushback = true;
                }
                WireMessage::FileAck {
                    rel_path,
                    hash,
                    ok,
                    error,
                    ..
                } if rel_path == "c.txt" && hash == older_hash => {
                    assert!(
                        !ok,
                        "superseded conflict must not return ok=true (would advance loser baseline)"
                    );
                    assert!(error.unwrap_or_default().contains("冲突"));
                    got_nack = true;
                }
                _ => continue,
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
    tokio::time::timeout(Duration::from_secs(12), host)
        .await
        .expect("Host stand-in timed out")
        .unwrap();
    assert_eq!(fs::read(guest_dir.join("c.txt")).unwrap(), newer_local);
    let has_backup = fs::read_dir(&guest_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_string_lossy().contains(".conflict-"));
    assert!(
        has_backup,
        "older incoming version must be saved as a conflict copy"
    );

    engine.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), engine.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_wait_reports_guest_mount_failure_when_guest_path_is_a_file() {
    let tmp = TempDir::new().unwrap();
    let host_dir = tmp.path().join("host");
    fs::create_dir_all(&host_dir).unwrap();
    let existing_file = tmp.path().join("not_a_dir.txt");
    fs::write(&existing_file, b"plain file").unwrap();

    let addr = free_local_addr();
    let mut profile = ProfileConfig::new(
        "file-as-root",
        host_dir.to_string_lossy(),
        existing_file.to_string_lossy(),
    );
    profile.debounce_ms = 40;
    let transport = TransportConfig {
        enable_hyperv: false,
        enable_tcp: true,
        tcp_listen_addr: addr.clone(),
        tcp_connect_addr: addr.clone(),
        auth_token: String::new(),
        ..TransportConfig::default()
    };
    let host_rt = start_host_engine(
        AppConfig {
            transport: transport.clone(),
            profiles: vec![profile],
            ..AppConfig::default()
        },
        tmp.path().join("host_state"),
        false,
    );
    let guest = start_guest_engine(
        AppConfig {
            transport,
            profiles: Vec::new(),
            ..AppConfig::default()
        },
        tmp.path().join("guest_state"),
        false,
    );
    wait_connected(&host_rt.handle, Duration::from_secs(5)).await;

    let outcome = tokio::time::timeout(
        Duration::from_secs(8),
        host_rt
            .handle
            .wait_synced(Some("file-as-root".into()), Duration::from_secs(20)),
    )
    .await
    .expect("wait must fail fast when guest_path is an existing regular file");
    let err = outcome.expect_err("mounting a regular file as root must fail wait");
    assert!(
        err.to_string().contains("挂载失败"),
        "unexpected wait failure: {err:#}"
    );

    guest.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), guest.task).await;
    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}
