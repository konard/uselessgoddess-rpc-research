use std::net::SocketAddr;
use std::sync::Arc;

use crate::rpc::Frame;
use crate::util::BoxFuture;
use crate::{Error, rpc};

pub trait Session: Send + Sync + 'static {
    fn id(&self) -> u64;

    fn remote_addr(&self) -> SocketAddr;

    fn call_frame(&self, frame: Frame) -> BoxFuture<'static, Result<Frame, Error>>;
}

#[derive(Clone)]
pub struct Peer {
    sess: Arc<dyn Session>,
}

impl Peer {
    pub fn new<S: Session>(session: S) -> Self {
        Self { sess: Arc::new(session) }
    }

    pub fn id(&self) -> u64 {
        self.sess.id()
    }

    pub fn remote_addr(&self) -> SocketAddr {
        self.sess.remote_addr()
    }

    pub async fn call<M: rpc::Message>(&self, req: &M) -> crate::Result<M::Response>
    where
        M::Response: rpc::Deserialize<rpc::Error>,
    {
        self.call_with_trace(req, [0; 16]).await
    }

    // TODO: make request builder to avooid this explicit trace id
    pub async fn call_with_trace<M: rpc::Message>(
        &self,
        req: &M,
        trace_id: [u8; 16],
    ) -> crate::Result<M::Response>
    where
        M::Response: rpc::Deserialize<rpc::Error>,
    {
        let payload = req.serialize_to_bytes().map_err(|_| rpc::Error::Encode)?;

        let frame = self
            .sess
            .call_frame(
                Frame::new(M::ID, rpc::Flags::EMPTY, rpc::Status::Ok, payload).with_trace(trace_id),
            )
            .await?;

        if frame.status != rpc::Status::Ok {
            return Err(Error::Status { status: frame.status, payload: frame.payload });
        }

        use crate::rpc::{Archive, Deserialize};

        let archived = M::Response::access_bytes(&frame.payload).map_err(|_| rpc::Error::Decode)?;
        Ok(M::Response::deserialize(archived).map_err(|_| rpc::Error::Decode)?)
    }
}

impl From<Arc<dyn Session>> for Peer {
    fn from(sess: Arc<dyn Session>) -> Self {
        Self { sess }
    }
}
