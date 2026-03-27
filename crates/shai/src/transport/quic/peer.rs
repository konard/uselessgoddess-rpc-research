use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use tokio_util::codec::FramedRead;
use tower::{Service, ServiceExt};

use super::Error;
use crate::router::Router;
use crate::rpc::Frame;
use crate::transport::codec::FrameCodec;
use crate::util::BoxFuture;
use crate::{IntoTransport, peer};

/// Write a [`Frame`] to a QUIC send stream without an intermediate encoding buffer.
///
/// The 24-byte header is assembled on the stack and wrapped in a tiny `Bytes`
/// allocation; the payload [`Bytes`] is the original serialised data.  Both
/// are queued via a single `write_all_chunks` call — one mutex acquisition,
/// no copy of the payload into an intermediate `BytesMut`.
async fn write_frame(send: &mut quinn::SendStream, frame: Frame) -> Result<(), Error> {
    let mut header = [0u8; FrameCodec::HEADER_SIZE];
    let payload_len = frame.payload.len() as u32;
    header[0..2].copy_from_slice(&frame.id.as_u16().to_le_bytes());
    header[2] = frame.flags.as_u8();
    header[3] = frame.status.as_u8();
    header[4..8].copy_from_slice(&payload_len.to_le_bytes());
    header[8..24].copy_from_slice(&frame.trace_id);
    let header_bytes = Bytes::copy_from_slice(&header);
    let mut chunks = [header_bytes, frame.payload];
    send.write_all_chunks(&mut chunks).await?;
    send.finish()?;
    Ok(())
}

pub struct Endpoint {
    inner: quinn::Endpoint,
}

impl Endpoint {
    pub fn bind(addr: SocketAddr, config: quinn::ServerConfig) -> io::Result<Self> {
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
        Ok(Peer { conn })
    }

    pub async fn serve<S>(self, router: Router<S>)
    where
        S: Clone + Send + Sync + 'static,
    {
        while let Some(incoming) = self.inner.accept().await {
            let router = router.clone();
            tokio::spawn(async move {
                match incoming.await {
                    Ok(conn) => {
                        Arc::new(Peer { conn }).serve_background(router).await;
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
}

impl Peer {
    pub async fn serve_background<S>(self: Arc<Self>, router: Router<S>)
    where
        S: Clone + Send + Sync + 'static,
    {
        let peer = crate::Peer::from(self.clone() as Arc<dyn peer::Session>);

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

impl peer::Session for Peer {
    fn id(&self) -> u64 {
        self.conn.stable_id() as u64
    }

    fn remote_addr(&self) -> SocketAddr {
        self.conn.remote_address()
    }

    fn call_frame(&self, frame: Frame) -> BoxFuture<'static, crate::Result<Frame>> {
        let conn = self.conn.clone();
        Box::pin(async move {
            let (mut send, recv) =
                conn.open_bi().await.map_err(Error::Connection).into_transport()?;

            write_frame(&mut send, frame).await.into_transport()?;

            let mut framed_recv = FramedRead::new(recv, FrameCodec::new());
            Ok(framed_recv
                .next()
                .await
                .unwrap_or_else(|| {
                    Err(io::Error::new(io::ErrorKind::UnexpectedEof, "Stream closed"))
                })
                .into_transport()?)
        })
    }
}
