mod client;
mod server;

use bytes::Bytes;
pub use client::Client;
pub use server::Server;

use crate::rpc::{self, Status};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("QUIC connect error: {0}")]
    Connect(#[from] quinn::ConnectError),

    #[error("QUIC connection error: {0}")]
    Connection(#[from] quinn::ConnectionError),

    #[error("QUIC stream write error: {0}")]
    Write(#[from] quinn::WriteError),

    #[error("QUIC stream read error: {0}")]
    Read(#[from] quinn::ReadError),

    #[error("QUIC close stream: {0}")]
    Closed(#[from] quinn::ClosedStream),

    #[error("IO/Codec error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(rpc::Error),

    #[error("Deserialization error: {0}")]
    Deserialization(rpc::Error),

    #[error("Stream closed unexpectedly before reading response")]
    UnexpectedEnd,

    #[error("RPC Error - Status: {status:?}, Details: {payload:?}")]
    Rpc { status: Status, payload: Bytes },
}
