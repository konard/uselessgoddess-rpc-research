#![feature(never_type)]

mod router;
pub mod rpc;

pub use router::{Handler, Router, extract};
pub use rpc::Message;

#[macro_export]
macro_rules! rpc {
    ( $( $id:literal : $req:ty => $res:ty ),* $(,)? ) => {$(
        impl $crate::rpc::Message for $req {
            const ID: u16 = $id;
            type Response = $res;
        }

        impl $crate::rpc::Message for $res {
            const ID: u16 = $id | 0x8000;
            type Response = ();
        }
    )*};
}
