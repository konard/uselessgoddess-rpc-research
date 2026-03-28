use std::io;
use std::net::SocketAddr;

use bytes::Bytes;
use futures::StreamExt;
use tokio_util::codec::FramedRead;
use tower::{Service, ServiceExt};

use super::Error;
use crate::IntoTransport;
use crate::router::Router;
use crate::rpc::Frame;
use crate::transport::Extensions;
use crate::transport::codec::{self, FrameCodec};

/// Write a [`Frame`] to a QUIC send stream without an intermediate encoding buffer.
async fn write_frame(send: &mut quinn::SendStream, frame: Frame) -> Result<(), Error> {
    let payload_len = frame.payload.len();
    if payload_len > FrameCodec::DEFAULT_MAX_SIZE {
        return Err(Error::PayloadTooLarge(payload_len));
    }

    let mut header = [0u8; FrameCodec::HEADER_SIZE];
    codec::encode_header(&frame, payload_len, &mut header);
    let mut chunks = [Bytes::copy_from_slice(&header), frame.payload];
    send.write_all_chunks(&mut chunks).await?;
    send.finish()?;
    Ok(())
}

pub struct Endpoint {
    inner: quinn::Endpoint,
}

impl Endpoint {
    pub fn server(addr: SocketAddr, config: quinn::ServerConfig) -> io::Result<Self> {
        let inner = quinn::Endpoint::server(config, addr)?;
        Ok(Self { inner })
    }

    pub fn client(addr: SocketAddr, config: quinn::ClientConfig) -> io::Result<Self> {
        let mut inner = quinn::Endpoint::client(addr)?;
        inner.set_default_client_config(config);
        Ok(Self { inner })
    }

    pub fn local_addr(&self) -> Result<SocketAddr, io::Error> {
        self.inner.local_addr()
    }

    pub async fn connect(&self, addr: SocketAddr, name: &str) -> Result<Peer, super::Error> {
        let conn = self.inner.connect(addr, name)?.await?;
        Ok(Peer { conn, ext: Extensions::new() })
    }

    /// Accept the next incoming connection. `None` if the endpoint is closed.
    pub async fn accept(&self) -> Option<Result<Peer, super::Error>> {
        let incoming = self.inner.accept().await?;
        Some(incoming.await.map(|conn| Peer { conn, ext: Extensions::new() }).map_err(Into::into))
    }

    /// Accept loop with a per-connection [`Peer::serve_incoming`] task. For lifecycle hooks,
    /// prefer [`Self::accept`] and spawning yourself.
    pub async fn serve<S>(&self, router: Router<S>)
    where
        S: Clone + Send + Sync + 'static,
    {
        while let Some(incoming) = self.inner.accept().await {
            let router = router.clone();
            tokio::spawn(async move {
                match incoming.await {
                    Ok(conn) => {
                        Peer { conn, ext: Extensions::new() }.serve_incoming(router).await;
                    }
                    Err(e) => tracing::error!("Connection failed: {e}"),
                }
            });
        }
    }
}

#[derive(Clone)]
pub struct Peer {
    pub conn: quinn::Connection,
    pub ext: Extensions,
}

impl Peer {
    pub(crate) async fn exchange_frame(&self, frame: Frame) -> crate::Result<Frame> {
        let (mut send, recv) =
            self.conn.open_bi().await.map_err(Error::Connection).into_transport()?;
        write_frame(&mut send, frame).await.into_transport()?;

        FramedRead::new(recv, FrameCodec::new())
            .next()
            .await
            .unwrap_or_else(|| Err(io::Error::new(io::ErrorKind::UnexpectedEof, "Stream closed")))
            .into_transport()
    }

    /// Runs until the QUIC connection is closed. Does not spawn; use `tokio::spawn` if needed.
    pub async fn serve_incoming<S>(self, router: Router<S>)
    where
        S: Clone + Send + Sync + 'static,
    {
        let peer = crate::Peer::from(self.clone());

        while let Ok((mut send_stream, recv_stream)) = self.conn.accept_bi().await {
            let mut router = router.clone();

            let peer = peer.clone();
            tokio::spawn(async move {
                let mut framed_recv = FramedRead::new(recv_stream, FrameCodec::new());

                if let Some(Ok(frame)) = framed_recv.next().await {
                    match router.ready().await.unwrap().call((peer, frame)).await {
                        Ok(resp_frame) => {
                            let _ = write_frame(&mut send_stream, resp_frame).await;
                        }
                        Err(e) => tracing::error!("Router error: {}", e),
                    }
                }
            });
        }
    }
}
