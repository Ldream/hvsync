use crate::common::{auth_proof, connect_and_read_host_hello, free_local_addr};
use hvsync_core::{start_guest_engine, start_host_engine};
use hvsync_protocol::{
    read_message, write_message, AppConfig, PeerRole, TransportConfig, WireMessage,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tempfile::TempDir;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guest_drops_an_unaccepted_handshake_instead_of_sending_data_forever() {
    let tmp = TempDir::new().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    // A Host stand-in that sends its Hello but never accepts the Guest by sending ApplyProfiles.
    let host = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut rd, mut wr) = stream.into_split();
        write_message(
            &mut wr,
            &WireMessage::Hello {
                role: PeerRole::Host,
                protocol_version: hvsync_protocol::config::PROTOCOL_VERSION,
                machine_name: "HALF-OPEN-HOST".into(),
                nonce: 11,
                auth_required: false,
                auth_proof: None,
            },
        )
        .await
        .unwrap();
        let Ok(Ok(Some(WireMessage::Hello { .. }))) = tokio::time::timeout(
            Duration::from_secs(3),
            read_message::<_, WireMessage>(&mut rd),
        )
        .await
        else {
            panic!("Guest never sent its Hello");
        };

        // Nothing else may be sent after Hello until ApplyProfiles arrives. The Guest must close
        // this unaccepted session after the handshake timeout (5 s), not keep it open forever.
        let start = Instant::now();
        match tokio::time::timeout(
            Duration::from_secs(8),
            read_message::<_, WireMessage>(&mut rd),
        )
        .await
        {
            Ok(Ok(None)) | Ok(Err(_)) => start.elapsed(),
            Ok(Ok(Some(_))) => {
                // The handshake timeout is only 5 s; anything else is unexpected before
                // ApplyProfiles and would indicate the data plane is open too early.
                panic!("Guest sent data before the Host accepted the handshake");
            }
            Err(_) => panic!("Guest kept an unaccepted handshake open past the timeout"),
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
    let closed_after = tokio::time::timeout(Duration::from_secs(12), host)
        .await
        .expect("Host stand-in timed out waiting for the Guest to close the handshake")
        .unwrap();
    assert!(
        closed_after >= Duration::from_secs(3),
        "Guest closed an unaccepted handshake too eagerly: {:?}",
        closed_after
    );

    engine.handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), engine.task).await;
}
