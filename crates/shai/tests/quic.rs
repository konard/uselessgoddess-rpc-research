use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use shai::Router;
use shai::extract::{Archive, State};
use shai::rpc::{self, Message};
use shai::transport::quic;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[derive(Debug, PartialEq)]
pub struct FarmTask {
    node_id: u32,
    task_size: u64,
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[derive(Debug, PartialEq)]
pub struct FarmResult {
    processed: u64,
}

shai::rpc! {
    1: FarmTask => FarmResult,
}

async fn handle(State(multiplier): State<u64>, req: Archive<FarmTask>) -> rpc::Result<FarmResult> {
    if req.node_id == 999 {
        return Err(rpc::Error::Internal("Bad node ID".to_string()));
    }

    Ok(FarmResult { processed: req.task_size * multiplier })
}

fn generate_dummy_tls() -> (quinn::ServerConfig, quinn::ClientConfig) {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_der = CertificateDer::from(cert.cert.der().to_vec());
    let key_der = PrivateKeyDer::try_from(cert.key_pair.serialize_der()).unwrap();

    let mut server_crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone()], key_der)
        .unwrap();
    server_crypto.alpn_protocols = vec![b"shai-rpc".to_vec()];

    let quic_server_crypto =
        quinn::crypto::rustls::QuicServerConfig::try_from(server_crypto).unwrap();
    let server_config = quinn::ServerConfig::with_crypto(Arc::new(quic_server_crypto));

    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(cert_der).unwrap();

    let mut client_crypto =
        rustls::ClientConfig::builder().with_root_certificates(root_store).with_no_client_auth();
    client_crypto.alpn_protocols = vec![b"shai-rpc".to_vec()];

    let quic_client_crypto =
        quinn::crypto::rustls::QuicClientConfig::try_from(client_crypto).unwrap();
    let client_config = quinn::ClientConfig::new(Arc::new(quic_client_crypto));

    (server_config, client_config)
}

#[tokio::test]
async fn test_quic_e2e_rpc() {
    let (server_config, client_config) = generate_dummy_tls();

    let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0));
    let server = quic::Server::bind(addr, server_config).expect("Failed to bind server");

    let bound_addr = server.endpoint().local_addr().unwrap();

    let router = Router::new(10u64).route::<FarmTask, _, _>(handle);
    tokio::spawn(async move {
        server.serve(router).await;
    });

    let mut client_endpoint =
        quinn::Endpoint::client(SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))).unwrap();
    client_endpoint.set_default_client_config(client_config);

    let client = quic::Client::connect(&mut client_endpoint, bound_addr, "localhost")
        .await
        .expect("Failed to connect");

    let request = FarmTask { node_id: 1, task_size: 5 };
    let trace_id = [7u8; 16];

    let response = client.call_with_trace(&request, trace_id).await.expect("RPC call failed");
    assert_eq!(response.processed, 50);

    let bad_request = FarmTask { node_id: 999, task_size: 5 };
    let bad_response = client.call(&bad_request).await;

    match bad_response {
        Err(quic::Error::Rpc { status, payload }) => {
            assert_eq!(status, rpc::Status::InternalError);
            assert_eq!(payload.as_ref(), b"Bad node ID");
        }
        _ => panic!("Expected RPC Internal Error"),
    }
}
