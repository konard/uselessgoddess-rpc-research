use std::net::SocketAddr;

use crate::rpc::Frame;
use crate::{Error, Extensions, local, rpc};

#[derive(Clone)]
enum PeerInner {
    Quic(super::quic::Peer),
    Fake(local::Peer),
}

#[derive(Clone)]
pub struct Peer {
    inner: PeerInner,
}

impl Peer {
    pub fn id(&self) -> u64 {
        match &self.inner {
            PeerInner::Quic(p) => p.conn.stable_id() as u64,
            PeerInner::Fake(p) => p.id,
        }
    }

    pub fn remote_addr(&self) -> SocketAddr {
        match &self.inner {
            PeerInner::Quic(p) => p.conn.remote_address(),
            PeerInner::Fake(p) => p.addr,
        }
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

        let frame =
            Frame::new(M::ID, rpc::Flags::EMPTY, rpc::Status::Ok, payload).with_trace(trace_id);

        let frame = match &self.inner {
            PeerInner::Quic(p) => p.exchange_frame(frame).await?,
            PeerInner::Fake(p) => p.exchange_frame(frame).await?,
        };

        if frame.status != rpc::Status::Ok {
            return Err(Error::Status { status: frame.status, payload: frame.payload });
        }

        use crate::rpc::{Archive, Deserialize};

        let archived = M::Response::access_bytes(&frame.payload).map_err(|_| rpc::Error::Decode)?;
        Ok(M::Response::deserialize(archived).map_err(|_| rpc::Error::Decode)?)
    }

    fn ext(&self) -> &Extensions {
        match &self.inner {
            PeerInner::Quic(p) => &p.ext,
            PeerInner::Fake(p) => &p.ext,
        }
    }

    pub fn get_extension<T: Clone + Sync + Send + 'static>(&self) -> Option<T> {
        self.ext().read().get::<T>().cloned()
    }

    pub fn insert_extension<T: Clone + Send + Sync + 'static>(&self, val: T) {
        let _ = self.ext().write().insert(val);
    }
}

impl From<super::quic::Peer> for Peer {
    fn from(peer: super::quic::Peer) -> Self {
        Self { inner: PeerInner::Quic(peer) }
    }
}

impl From<local::Peer> for Peer {
    fn from(sess: local::Peer) -> Self {
        Self { inner: PeerInner::Fake(sess) }
    }
}
