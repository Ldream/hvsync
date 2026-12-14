use crate::common::closed_local_addr;
use hvsync_core::{handle_ipc_request, start_guest_engine};
use hvsync_protocol::{
    read_message, write_message, AppConfig, IpcRequest, IpcResponse, PeerRole, TransportConfig,
    WireMessage,
};
use std::time::{Duration, Instant};
use tempfile::TempDir;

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
