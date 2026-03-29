#![feature(never_type)]

mod archive;
pub mod local;
mod router;
pub mod rpc;
pub mod transport;
pub mod util;

pub use archive::Archive;
pub use router::{FromRequest, Handler, RequestContext, Router, extract};
pub use rpc::Message;
pub use transport::{Extensions, Peer};

#[macro_export]
macro_rules! rpc {
    ( $( $id:literal : $req:ty => $res:ty ),* $(,)? ) => {$(
        impl $crate::rpc::Message for $req {
            const ID: $crate::rpc::MessageId = $crate::rpc::MessageId::request($id);
            type Response = $res;
        }

        impl $crate::rpc::Message for $res {
            const ID: $crate::rpc::MessageId = $crate::rpc::MessageId::response($id);
            type Response = ();
        }
    )*};
}

use std::error::Error as StdError;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Error - status: {status:?}, details: {payload:?}")]
    Status { status: rpc::Status, payload: bytes::Bytes },

    #[error("RPC error: {0}")]
    Rpc(#[from] rpc::Error),

    #[error("Transport error: {0}")]
    Transport(#[source] Box<dyn StdError + Send + Sync + 'static>),
}

impl Error {
    pub fn transport<E>(err: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self::Transport(Box::new(err))
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub trait IntoTransport<T> {
    fn into_transport(self) -> crate::Result<T>;
}

impl<T, E> IntoTransport<T> for std::result::Result<T, E>
where
    E: StdError + Send + Sync + 'static,
{
    #[inline]
    fn into_transport(self) -> crate::Result<T> {
        self.map_err(crate::Error::transport)
    }
}
