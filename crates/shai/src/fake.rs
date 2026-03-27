use std::io;
use std::net::SocketAddr;

use crate::rpc::Frame;
use crate::util::BoxFuture;
use crate::{Error, Peer, peer};

#[derive(Clone, Debug)]
pub struct Session {
    id: u64,
    remote_addr: SocketAddr,
}

impl Default for Session {
    fn default() -> Self {
        Self::new()
    }
}

impl Session {
    pub fn new() -> Self {
        Self { id: 0, remote_addr: SocketAddr::from(([127, 0, 0, 1], 0)) }
    }

    pub fn with_id(mut self, id: u64) -> Self {
        self.id = id;
        self
    }

    pub fn with_remote_addr(mut self, addr: SocketAddr) -> Self {
        self.remote_addr = addr;
        self
    }

    pub fn into_peer(self) -> Peer {
        Peer::new(self)
    }
}

impl peer::Session for Session {
    fn id(&self) -> u64 {
        self.id
    }

    fn remote_addr(&self) -> SocketAddr {
        self.remote_addr
    }

    fn call_frame(&self, _: Frame) -> BoxFuture<'static, crate::Result<Frame>> {
        Box::pin(std::future::ready(Err(Error::transport(io::Error::other(
            "MockSession::call_frame is not used in router-only tests",
        )))))
    }
}
