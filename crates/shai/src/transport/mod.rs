pub mod codec;
pub mod local;
pub mod quic;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("QUIC error: {0}")]
    Quic(#[from] quic::Error),
}
