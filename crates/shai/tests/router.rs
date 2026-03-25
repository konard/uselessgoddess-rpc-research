use std::sync::Arc;

use bytes::Bytes;
use shai::extract::{Archive, State};
use shai::rpc::Message;
use shai::{Router, rpc};
use tower::ServiceExt;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[derive(Debug, PartialEq)]
pub struct Ping(u64);

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[derive(Debug, PartialEq)]
pub struct Pong(u64);

rpc! {
    1: Ping => Pong,
}

async fn handle_ping(State(counter): State<u64>, req: Archive<Ping>) -> rpc::Result<Pong> {
    Ok(Pong(req.0 + counter))
}

#[tokio::test]
async fn test_router_ping_pong() {
    let router = Router::new(10u64).route::<Ping, _, _>(handle_ping);

    let request_data = Ping(32);
    let payload = rpc::Serialize::serialize_to_bytes(&request_data).unwrap();

    let response_frame = router
        .oneshot(rpc::Frame { id: Ping::ID, flags: 0, status: 0, payload })
        .await
        .expect("RPC failed");

    assert_eq!(response_frame.id, Pong::ID);

    let archived = <Pong as rpc::Archive>::access_bytes(&response_frame.payload).unwrap();

    assert_eq!(archived.0, 42);
}

#[tokio::test]
async fn test_not_found() {
    let router = Router::new(Arc::new(()));

    let ghost_frame = rpc::Frame { id: 999, flags: 0, status: 0, payload: Bytes::new() };

    let result = router.oneshot(ghost_frame).await;

    match result {
        Err(rpc::Error::NotFound(id)) => assert_eq!(id, 999),
        _ => panic!("Should return NotFound error"),
    }
}
