use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use futures::{SinkExt, StreamExt};
use tokio_util::codec::{FramedRead, FramedWrite};
use tower::{Service, ServiceExt};

use super::Error;
use crate::router::Router;
use crate::rpc::{self, Frame};
use crate::transport::codec::FrameCodec;
use crate::util::BoxFuture;
use crate::{IntoTransport, peer};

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

        while let Ok((send_stream, recv_stream)) = self.conn.accept_bi().await {
            let mut router = router.clone();

            let peer = peer.clone();
            tokio::spawn(async move {
                let mut framed_recv = FramedRead::new(recv_stream, FrameCodec::new());
                let mut framed_send = FramedWrite::new(send_stream, FrameCodec::new());

                if let Some(Ok(frame)) = framed_recv.next().await {
                    match router.ready().await.unwrap().call((peer, frame)).await {
                        Ok(resp_frame) => {
                            let _ = framed_send.send(resp_frame).await;
                            let _ = framed_send.into_inner().finish();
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
            let (send, recv) = conn.open_bi().await.map_err(Error::Connection).into_transport()?;

            let mut framed_send = FramedWrite::new(send, FrameCodec::new());
            let mut framed_recv = FramedRead::new(recv, FrameCodec::new());

            framed_send.send(frame).await.map_err(|_| rpc::Error::Encode)?;
            framed_send.into_inner().finish().map_err(|_| rpc::Error::Encode)?;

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
