#![feature(never_type)]

mod router;
pub mod rpc;
pub mod transport;

pub use router::{Handler, Router, extract};
pub use rpc::Message;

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
