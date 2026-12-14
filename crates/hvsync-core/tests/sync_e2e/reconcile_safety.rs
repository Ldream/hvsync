use crate::common::{free_local_addr, wait_connected};
use hvsync_core::{start_guest_engine, start_host_engine};
use hvsync_protocol::{
    read_message, write_message, AppConfig, FileMeta, PeerRole, ProfileConfig, TransportConfig,
    WireMessage,
};
use std::fs;
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn guest_scan_failure_aborts_reconcile_without_deleting_host_files() {
    let tmp = TempDir::new().unwrap();
    let host_dir = tmp.path().join("host");
    fs::create_dir_all(&host_dir).unwrap();
    let file_data = b"must-survive";
    let file_hash = *blake3::hash(file_data).as_bytes();
    fs::write(host_dir.join("important.txt"), file_data).unwrap();
    let meta = fs::metadata(host_dir.join("important.txt")).unwrap();
    let mtime_ns = meta
        .modified()
        .unwrap()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;

    let addr = free_local_addr();
    let mut profile = ProfileConfig::new("scan-guard", host_dir.to_string_lossy(), r"C:\v\guest");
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

    // 1. Complete an initial reconciliation so Host records `important.txt` in its baseline.
    loop {
        match tokio::time::timeout(
            Duration::from_secs(5),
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
            } if pid == profile_id => {
                write_message(
                    &mut wr,
                    &WireMessage::ManifestResponse {
                        profile_id: profile_id.clone(),
                        reconcile_id,
                        entries: vec![FileMeta {
                            rel_path: "important.txt".into(),
                            size: file_data.len() as u64,
                            mtime_ns,
                            is_dir: false,
                            hash: None,
                        }],
                        error: None,
                    },
                )
                .await
                .unwrap();
            }
            WireMessage::HashRequest {
                profile_id: pid,
                reconcile_id,
                ..
            } if pid == profile_id => {
                write_message(
                    &mut wr,
                    &WireMessage::HashResponse {
                        profile_id: profile_id.clone(),
                        reconcile_id,
                        hashes: vec![("important.txt".into(), Some(file_hash))],
                        error: None,
                    },
                )
                .await
                .unwrap();
                break;
            }
            _ => continue,
        }
    }
    let baseline_deadline = Instant::now() + Duration::from_secs(5);
    while !host_rt
        .handle
        .snapshot()
        .logs
        .iter()
        .any(|l| l.message.contains("对账完成"))
    {
        assert!(Instant::now() < baseline_deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 2. Trigger a second reconcile where the Guest reports a scan failure with empty entries.
    // Host MUST abort the reconcile and keep `important.txt` intact (never treat error as empty).
    host_rt.handle.trigger_reconcile(profile_id.clone());
    loop {
        match tokio::time::timeout(
            Duration::from_secs(5),
            read_message::<_, WireMessage>(&mut rd),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        {
            WireMessage::ManifestRequest {
                profile_id: pid,
                reconcile_id,
            } if pid == profile_id => {
                write_message(
                    &mut wr,
                    &WireMessage::ManifestResponse {
                        profile_id: profile_id.clone(),
                        reconcile_id,
                        entries: Vec::new(),
                        error: Some("VM 端扫描目录失败: Access denied".into()),
                    },
                )
                .await
                .unwrap();
                break;
            }
            _ => continue,
        }
    }

    let abort_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let snap = host_rt.handle.snapshot();
        let logged_abort = snap
            .logs
            .iter()
            .any(|l| l.message.contains("对端清单获取失败"));
        let not_reconciling = snap
            .profiles
            .iter()
            .find(|p| p.id == profile_id)
            .is_some_and(|p| p.state != "对账中...");
        if logged_abort && not_reconciling {
            break;
        }
        assert!(
            Instant::now() < abort_deadline,
            "Host never aborted reconcile on Guest scan error"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(
        fs::read(host_dir.join("important.txt")).unwrap(),
        file_data,
        "Host file must NOT be deleted when Guest manifest scan fails"
    );

    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guest_reports_explicit_error_when_manifest_profile_is_missing_or_disabled() {
    let tmp = TempDir::new().unwrap();
    let guest_dir = tmp.path().join("guest");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let host = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut rd, mut wr) = stream.into_split();
        write_message(
            &mut wr,
            &WireMessage::Hello {
                role: PeerRole::Host,
                protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
                machine_name: "TEST-HOST".into(),
                nonce: 41,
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
                profiles: vec![hvsync_protocol::GuestProfileSpec {
                    id: "disabled-p".into(),
                    name: "disabled".into(),
                    guest_path: guest_dir.to_string_lossy().into_owned(),
                    path_identity: "host=c:\\h\nguest=c:\\g".into(),
                    enabled: false,
                    presets: Vec::new(),
                    custom_ignores: Vec::new(),
                    debounce_ms: 40,
                }],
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
                WireMessage::ProfileAck { .. }
            ) {
                break;
            }
        }

        // 1. Missing profile_id must return ManifestResponse with explicit error (never hang).
        write_message(
            &mut wr,
            &WireMessage::ManifestRequest {
                profile_id: "nonexistent".into(),
                reconcile_id: 10,
            },
        )
        .await
        .unwrap();
        match tokio::time::timeout(
            Duration::from_secs(3),
            read_message::<_, WireMessage>(&mut rd),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        {
            WireMessage::ManifestResponse {
                profile_id,
                reconcile_id,
                entries,
                error,
            } => {
                assert_eq!(profile_id, "nonexistent");
                assert_eq!(reconcile_id, 10);
                assert!(entries.is_empty());
                assert!(
                    error.is_some(),
                    "missing profile must report explicit error"
                );
            }
            other => panic!("expected ManifestResponse error, got {other:?}"),
        }

        // 2. Disabled profile must also return explicit error instead of empty Ok manifest.
        write_message(
            &mut wr,
            &WireMessage::ManifestRequest {
                profile_id: "disabled-p".into(),
                reconcile_id: 11,
            },
        )
        .await
        .unwrap();
        match tokio::time::timeout(
            Duration::from_secs(3),
            read_message::<_, WireMessage>(&mut rd),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        {
            WireMessage::ManifestResponse {
                profile_id,
                reconcile_id,
                entries,
                error,
            } => {
                assert_eq!(profile_id, "disabled-p");
                assert_eq!(reconcile_id, 11);
                assert!(entries.is_empty());
                assert!(error.unwrap_or_default().contains("暂停或禁用"));
            }
            other => panic!("expected ManifestResponse error, got {other:?}"),
        }
    });

    let engine = start_guest_engine(
        AppConfig {
            transport: TransportConfig {
                enable_hyperv: false,
                enable_tcp: true,
                tcp_connect_addr: addr,
                ..TransportConfig::default()
            },
            ..AppConfig::default()
        },
        tmp.path().join("guest_state"),
        false,
    );
    tokio::time::timeout(Duration::from_secs(10), host)
        .await
        .expect("Host stand-in timed out")
        .unwrap();

    engine.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), engine.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_manifest_response_from_old_reconcile_id_does_not_cancel_new_reconcile() {
    let tmp = TempDir::new().unwrap();
    let host_dir = tmp.path().join("host");
    fs::create_dir_all(&host_dir).unwrap();
    let doc_bytes = b"keep-doc";
    fs::write(host_dir.join("doc.txt"), doc_bytes).unwrap();
    let doc_meta = fs::metadata(host_dir.join("doc.txt")).unwrap();
    let doc_size = doc_meta.len();
    let doc_mtime = doc_meta
        .modified()
        .unwrap()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;

    let addr = free_local_addr();
    let mut profile = ProfileConfig::new("id-check", host_dir.to_string_lossy(), r"C:\v\guest");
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

    // Wait for first ManifestRequest (id1).
    let id1 = loop {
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

    // Pause and resume so Host invalidates id1 and issues a newer ManifestRequest (id2).
    host_rt.handle.set_profile_paused(profile_id.clone(), true);
    tokio::time::sleep(Duration::from_millis(120)).await;
    host_rt.handle.set_profile_paused(profile_id.clone(), false);

    let id2 = loop {
        match tokio::time::timeout(
            Duration::from_secs(5),
            read_message::<_, WireMessage>(&mut rd),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        {
            WireMessage::ApplyProfiles { profiles } => {
                if profiles.iter().any(|p| p.id == profile_id && p.enabled) {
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
            }
            WireMessage::ManifestRequest {
                profile_id: pid,
                reconcile_id,
            } if pid == profile_id && reconcile_id != id1 => break reconcile_id,
            _ => continue,
        }
    };

    // Send a stale error/empty response for id1 AFTER id2 is already active: it must be ignored
    // without consuming id2.
    write_message(
        &mut wr,
        &WireMessage::ManifestResponse {
            profile_id: profile_id.clone(),
            reconcile_id: id1,
            entries: Vec::new(),
            error: Some("stale error for old id".into()),
        },
    )
    .await
    .unwrap();

    // Now answer id2 with the real manifest and confirm Host proceeds to HashRequest(id2).
    write_message(
        &mut wr,
        &WireMessage::ManifestResponse {
            profile_id: profile_id.clone(),
            reconcile_id: id2,
            entries: vec![FileMeta {
                rel_path: "doc.txt".into(),
                size: doc_size,
                mtime_ns: doc_mtime,
                is_dir: false,
                hash: None,
            }],
            error: None,
        },
    )
    .await
    .unwrap();

    loop {
        match tokio::time::timeout(
            Duration::from_secs(5),
            read_message::<_, WireMessage>(&mut rd),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        {
            WireMessage::HashRequest {
                profile_id: pid,
                reconcile_id,
                paths,
            } if pid == profile_id => {
                assert_eq!(reconcile_id, id2, "HashRequest must carry active id2");
                assert_eq!(paths, vec!["doc.txt".to_string()]);
                // First send a stale HashResponse for id1 (must be ignored), then valid id2.
                write_message(
                    &mut wr,
                    &WireMessage::HashResponse {
                        profile_id: profile_id.clone(),
                        reconcile_id: id1,
                        hashes: Vec::new(),
                        error: Some("stale hash error".into()),
                    },
                )
                .await
                .unwrap();
                write_message(
                    &mut wr,
                    &WireMessage::HashResponse {
                        profile_id: profile_id.clone(),
                        reconcile_id: id2,
                        hashes: vec![("doc.txt".into(), Some(*blake3::hash(doc_bytes).as_bytes()))],
                        error: None,
                    },
                )
                .await
                .unwrap();
                break;
            }
            _ => continue,
        }
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let snap = host_rt.handle.snapshot();
        if snap.logs.iter().any(|l| l.message.contains("对账完成")) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "reconcile id2 should complete after stale id1 responses were ignored"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(fs::read(host_dir.join("doc.txt")).unwrap(), doc_bytes);

    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_wait_fails_when_host_path_is_a_regular_file() {
    let tmp = TempDir::new().unwrap();
    let host_file = tmp.path().join("host_is_a_file.txt");
    fs::write(&host_file, b"not a directory").unwrap();
    let guest_dir = tmp.path().join("guest");

    let addr = free_local_addr();
    let mut profile = ProfileConfig::new(
        "bad-host-root",
        host_file.to_string_lossy(),
        guest_dir.to_string_lossy(),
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
            .wait_synced(Some("bad-host-root".into()), Duration::from_secs(20)),
    )
    .await
    .expect("wait must fail fast when host_path is a regular file");
    let err = outcome.expect_err("invalid host_path must fail wait");
    assert!(
        err.to_string().contains("本地根目录无效"),
        "unexpected wait failure: {err:#}"
    );

    guest.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), guest.task).await;
    host_rt.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), host_rt.task).await;
}
