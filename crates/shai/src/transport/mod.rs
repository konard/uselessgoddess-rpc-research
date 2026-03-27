pub mod codec;
mod peer;
pub mod quic;

pub use peer::Peer;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("QUIC error: {0}")]
    Quic(#[from] quic::Error),
}
