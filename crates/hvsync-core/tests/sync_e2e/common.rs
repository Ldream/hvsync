use hvsync_protocol::{read_message, WireMessage};
use std::fs;
use std::net::TcpListener;
use std::time::{Duration, Instant};

pub fn free_local_addr() -> String {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

pub async fn connect_and_read_host_hello(addr: &str) -> (tokio::net::TcpStream, bool, u64) {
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

pub async fn wait_connected(handle: &hvsync_core::SyncHandle, timeout: Duration) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if handle.snapshot().connected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("timed out waiting for guest connection");
}

pub async fn wait_file_content(path: &std::path::Path, expected: &[u8], timeout: Duration) {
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

/// A loopback port that was bound a moment ago and is closed again: connects are refused at once.
pub fn closed_local_addr() -> String {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

pub fn auth_proof(token: &str, nonce: u64) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(token.as_bytes());
    hasher.update(&nonce.to_le_bytes());
    *hasher.finalize().as_bytes()
}

pub async fn read_file_ack(
    rd: &mut tokio::net::tcp::OwnedReadHalf,
    rel_path: &str,
) -> (bool, Option<String>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for FileAck for {rel_path}"
        );
        match tokio::time::timeout(remaining, read_message::<_, WireMessage>(rd)).await {
            Ok(Ok(Some(WireMessage::FileAck {
                rel_path: acked,
                ok,
                error,
                ..
            }))) if acked == rel_path => return (ok, error),
            Ok(Ok(Some(_))) => continue,
            other => panic!("unexpected state while waiting for FileAck {rel_path}: {other:?}"),
        }
    }
}
