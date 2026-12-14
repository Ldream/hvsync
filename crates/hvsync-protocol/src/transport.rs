use crate::hv_socket::{HvSocketListener, HvSocketStream};
use anyhow::{Context, Result};
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};

/// Unified async stream over either Hyper-V Socket (`AF_HYPERV`) or TCP.
pub enum TransportStream {
    HyperV(HvSocketStream),
    Tcp(TcpStream),
}

impl TransportStream {
    pub fn label(&self) -> &'static str {
        match self {
            TransportStream::HyperV(_) => "Hyper-V Socket",
            TransportStream::Tcp(_) => "TCP",
        }
    }

    /// True when the transport is inherently local to this machine: VMBus (Hyper-V Socket)
    /// or a TCP connection whose peer address is a loopback address.
    pub fn is_local_transport(&self) -> bool {
        match self {
            TransportStream::HyperV(_) => true,
            TransportStream::Tcp(s) => s
                .peer_addr()
                .map(|addr| addr.ip().is_loopback())
                .unwrap_or(false),
        }
    }

    pub async fn connect_hyperv(service_guid: &str) -> Result<Self> {
        let s = HvSocketStream::connect_parent(service_guid).await?;
        Ok(TransportStream::HyperV(s))
    }

    pub async fn connect_tcp(addr: &str) -> Result<Self> {
        let s = TcpStream::connect(addr)
            .await
            .with_context(|| format!("TCP 连接 {} 失败", addr))?;
        let _ = s.set_nodelay(true);
        Ok(TransportStream::Tcp(s))
    }
}

impl AsyncRead for TransportStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            TransportStream::HyperV(s) => Pin::new(s).poll_read(cx, buf),
            TransportStream::Tcp(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for TransportStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            TransportStream::HyperV(s) => Pin::new(s).poll_write(cx, buf),
            TransportStream::Tcp(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            TransportStream::HyperV(s) => Pin::new(s).poll_flush(cx),
            TransportStream::Tcp(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            TransportStream::HyperV(s) => Pin::new(s).poll_shutdown(cx),
            TransportStream::Tcp(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

pub enum TransportListener {
    HyperV(HvSocketListener),
    Tcp(TcpListener),
}

impl TransportListener {
    pub fn bind_hyperv(service_guid: &str) -> Result<Self> {
        Ok(TransportListener::HyperV(HvSocketListener::bind(
            service_guid,
        )?))
    }

    pub async fn bind_tcp(addr: &str) -> Result<Self> {
        let l = TcpListener::bind(addr)
            .await
            .with_context(|| format!("TCP 监听 {} 失败", addr))?;
        Ok(TransportListener::Tcp(l))
    }

    pub fn label(&self) -> &'static str {
        match self {
            TransportListener::HyperV(_) => "Hyper-V Socket",
            TransportListener::Tcp(_) => "TCP",
        }
    }

    pub async fn accept(&self) -> Result<TransportStream> {
        match self {
            TransportListener::HyperV(l) => Ok(TransportStream::HyperV(l.accept().await?)),
            TransportListener::Tcp(l) => {
                let (s, _) = l.accept().await?;
                let _ = s.set_nodelay(true);
                Ok(TransportStream::Tcp(s))
            }
        }
    }
}
