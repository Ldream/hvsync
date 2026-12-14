use anyhow::{bail, Context, Result};
use bincode::Options;
use serde::{de::DeserializeOwned, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024; // 32 MiB hard safety limit
/// Upper bound for the decompressed representation of a single frame, so a tiny malicious
/// LZ4 frame cannot trigger an unbounded allocation.
const MAX_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;
const COMPRESS_THRESHOLD: usize = 1024;
const FLAG_LZ4: u8 = 0x01;

/// Write a length-prefixed, optionally LZ4-compressed binary frame.
pub async fn write_message<W, T>(writer: &mut W, msg: &T) -> Result<usize>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let raw = bincode::options()
        .with_fixint_encoding()
        .serialize(msg)
        .context("bincode serialize failed")?;
    let (flags, payload): (u8, Vec<u8>) = if raw.len() >= COMPRESS_THRESHOLD {
        let compressed = lz4_flex::compress_prepend_size(&raw);
        if compressed.len() * 10 < raw.len() * 9 {
            (FLAG_LZ4, compressed)
        } else {
            (0, raw)
        }
    } else {
        (0, raw)
    };

    if payload.len() > MAX_FRAME_BYTES {
        bail!(
            "frame payload too large: {} bytes (limit {})",
            payload.len(),
            MAX_FRAME_BYTES
        );
    }

    let mut header = [0u8; 5];
    header[0..4].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    header[4] = flags;

    writer.write_all(&header).await?;
    writer.write_all(&payload).await?;
    writer.flush().await?;
    Ok(5 + payload.len())
}

/// Read a length-prefixed frame. Returns `Ok(None)` on clean EOF.
pub async fn read_message<R, T>(reader: &mut R) -> Result<Option<T>>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut header = [0u8; 5];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }

    let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let flags = header[4];

    if len > MAX_FRAME_BYTES {
        bail!("incoming frame too large: {} bytes", len);
    }
    if flags & !FLAG_LZ4 != 0 {
        bail!("unsupported frame flags: {:#04x}", flags);
    }

    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;

    let raw = if flags & FLAG_LZ4 != 0 {
        if payload.len() < 4 {
            bail!("truncated lz4 frame");
        }
        let declared =
            u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
        if declared > MAX_DECOMPRESSED_BYTES {
            bail!(
                "compressed frame expands to {} bytes (limit {})",
                declared,
                MAX_DECOMPRESSED_BYTES
            );
        }
        lz4_flex::decompress_size_prepended(&payload).context("lz4 decompress failed")?
    } else {
        payload
    };
    if raw.len() > MAX_DECOMPRESSED_BYTES {
        bail!(
            "frame payload too large after decoding: {} bytes",
            raw.len()
        );
    }

    let msg = bincode::options()
        .with_fixint_encoding()
        .with_limit(MAX_DECOMPRESSED_BYTES as u64)
        .deserialize(&raw)
        .context("bincode deserialize failed")?;
    Ok(Some(msg))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{PeerRole, WireMessage};

    #[tokio::test]
    async fn roundtrip_small_and_compressed_messages() {
        let (mut a, mut b) = tokio::io::duplex(2 * 1024 * 1024);

        let hello = WireMessage::Hello {
            role: PeerRole::Host,
            protocol_version: 1,
            machine_name: "HOST-PC".into(),
            nonce: 0,
            auth_required: false,
            auth_proof: None,
        };
        let big = WireMessage::FilePutSmall {
            profile_id: "p1".into(),
            rel_path: "src/main.rs".into(),
            mtime_ns: 123456789,
            hash: [7u8; 32],
            base_hash: None,
            data: vec![b'a'; 64 * 1024],
        };

        let w = tokio::spawn(async move {
            let n1 = write_message(&mut a, &hello).await.unwrap();
            let n2 = write_message(&mut a, &big).await.unwrap();
            (n1, n2)
        });

        let r1: WireMessage = read_message(&mut b).await.unwrap().unwrap();
        let r2: WireMessage = read_message(&mut b).await.unwrap().unwrap();
        let r3: Option<WireMessage> = read_message(&mut b).await.unwrap();
        let (_, big_wire_len) = w.await.unwrap();

        assert!(matches!(r1, WireMessage::Hello { .. }));
        assert!(matches!(r2, WireMessage::FilePutSmall { .. }));
        assert!(r3.is_none());
        // Verify LZ4 compression actually shrank repetitive payload
        assert!(big_wire_len < 2048);
    }

    #[tokio::test]
    async fn rejects_oversized_decompressed_frame() {
        let declared = (MAX_DECOMPRESSED_BYTES as u32 + 1).to_le_bytes();
        let mut wire = Vec::new();
        wire.extend_from_slice(&(declared.len() as u32).to_be_bytes());
        wire.push(FLAG_LZ4);
        wire.extend_from_slice(&declared);

        let mut reader: &[u8] = &wire;
        let err = read_message::<_, WireMessage>(&mut reader)
            .await
            .expect_err("a frame declaring an oversized expansion must be rejected");
        assert!(
            err.to_string().contains("expands to"),
            "unexpected error: {err:#}"
        );
    }
}
