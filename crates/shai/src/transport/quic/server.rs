use std::io;
use std::net::SocketAddr;

use futures::{SinkExt, StreamExt};
use tokio_util::codec::{FramedRead, FramedWrite};
use tower::ServiceExt;

use crate::router::Router;
use crate::transport::codec::FrameCodec;

pub struct Server {
    endpoint: quinn::Endpoint,
}

impl Server {
    pub fn bind(addr: SocketAddr, config: quinn::ServerConfig) -> Result<Self, io::Error> {
        let endpoint = quinn::Endpoint::server(config, addr)?;
        Ok(Self { endpoint })
    }

    pub fn endpoint(&self) -> &quinn::Endpoint {
        &self.endpoint
    }

    pub async fn serve<S>(self, router: Router<S>)
    where
        S: Clone + Send + Sync + 'static,
    {
        while let Some(incoming) = self.endpoint.accept().await {
            let router = router.clone();

            tokio::spawn(async move {
                match incoming.await {
                    Ok(connection) => Self::handle_connection(connection, router).await,
                    Err(e) => tracing::error!("connection failed: {e}"),
                }
            });
        }
    }

    async fn handle_connection<S>(conn: quinn::Connection, router: Router<S>)
    where
        S: Clone + Send + Sync + 'static,
    {
        while let Ok((send_stream, recv_stream)) = conn.accept_bi().await {
            let router = router.clone();

            tokio::spawn(async move {
                if let Err(e) = Self::handle_stream(send_stream, recv_stream, router).await {
                    tracing::error!("Stream error: {}", e);
                }
            });
        }
    }

    async fn handle_stream<S>(
        send: quinn::SendStream,
        recv: quinn::RecvStream,
        router: Router<S>,
    ) -> Result<(), super::Error>
    where
        S: Clone + Send + Sync + 'static,
    {
        let mut framed_recv = FramedRead::new(recv, FrameCodec::new());
        let mut framed_send = FramedWrite::new(send, FrameCodec::new());

        if let Some(req_frame) = framed_recv.next().await.transpose()? {
            let frame = router.oneshot(req_frame).await.unwrap();

            framed_send.send(frame).await?;
            framed_send.into_inner().finish()?;
        }

        Ok(())
    }
}
