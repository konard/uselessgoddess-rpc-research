use std::io;
use std::net::SocketAddr;

use crate::Error;
use crate::rpc::Frame;
use crate::util::BoxFuture;

#[derive(Clone, Debug)]
pub struct Peer {
    pub id: u64,
    pub addr: SocketAddr,
}

impl Default for Peer {
    fn default() -> Self {
        Self::new()
    }
}

impl Peer {
    pub fn new() -> Self {
        Self { id: 0, addr: SocketAddr::from(([127, 0, 0, 1], 0)) }
    }

    pub fn with_id(mut self, id: u64) -> Self {
        self.id = id;
        self
    }

    pub fn with_addr(mut self, addr: SocketAddr) -> Self {
        self.addr = addr;
        self
    }
}
