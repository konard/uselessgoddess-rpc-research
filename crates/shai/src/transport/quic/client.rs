use std::net::SocketAddr;

use futures::{SinkExt, StreamExt};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::Error;
use crate::rpc::{self, Flags, Frame, Message, Status};
use crate::transport::codec::FrameCodec;

#[derive(Clone)]
pub struct Client {
    conn: quinn::Connection,
}

impl Client {
    pub async fn connect(
        endpoint: &mut quinn::Endpoint,
        addr: SocketAddr,
        name: &str,
    ) -> Result<Self, super::Error> {
        let conn = endpoint.connect(addr, name)?.await?;
        Ok(Self { conn })
    }

    pub async fn call<M: Message>(&self, req: &M) -> Result<M::Response, Error>
    where
        M::Response: rpc::Deserialize<rpc::Error>,
    {
        self.call_with_trace(req, [0; 16]).await
    }

    pub async fn call_with_trace<M: Message>(
        &self,
        req: &M,
        trace_id: [u8; 16],
    ) -> Result<M::Response, super::Error>
    where
        M::Response: rpc::Deserialize<rpc::Error>,
    {
        let payload = req.serialize_to_bytes().map_err(Error::Serialization)?;

        let frame = Frame::new(M::ID, Flags::EMPTY, Status::Ok, payload).with_trace(trace_id);

        let (send, recv) = self.conn.open_bi().await?;

        let mut framed_send = FramedWrite::new(send, FrameCodec::new());
        let mut framed_recv = FramedRead::new(recv, FrameCodec::new());

        framed_send.send(frame).await?;
        framed_send.into_inner().finish()?;

        let frame = framed_recv.next().await.ok_or(Error::UnexpectedEnd)??;

        if frame.status != Status::Ok {
            return Err(Error::Rpc { status: frame.status, payload: frame.payload });
        }

        use crate::rpc::{Archive, Deserialize};

        let archived = M::Response::access_bytes(&frame.payload).map_err(Error::Deserialization)?;

        M::Response::deserialize(archived).map_err(Error::Deserialization)
    }
}
