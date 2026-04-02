use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;

use parking_lot::RwLock;
use rcgen::{Certificate, CertificateParams, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use shai::extract::State;
use shai::transport::quic;
use shai::util::HashSet;
use shai::{Archive, FromRequest, RequestContext, Router, rpc};

#[shai::message]
mod farm {
    pub struct Req;

    pub struct Res {
        pub success: bool,
    }
}

#[shai::message]
mod bootstrap {
    pub struct Req {
        pub provision_token: String,
    }

    pub struct Res {
        pub cert_der: Vec<u8>,
        pub priv_key_der: Vec<u8>,
    }
}

shai::rpc! {
    1: bootstrap::Req => Result<bootstrap::Res, String>,
    2: farm::Req => farm::Res,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkerFingerprint(u64);

pub struct CertState {
    pub ca_key: KeyPair,
    pub ca_cert: Certificate,
    pub workers: RwLock<HashSet<WorkerFingerprint>>,
}

pub struct VerifiedWorker {
    pub id: WorkerFingerprint,
}

impl<S: Send + Sync + 'static> FromRequest<S> for VerifiedWorker {
    type Reject = rpc::Error;

    async fn from_request(ctx: &RequestContext<S>) -> Result<Self, Self::Reject> {
        let certs = ctx.peer.certs().ok_or({
            rpc::Error::Reject(rpc::Rejection::MissingExtension(
                "No mTLS cert found. Anonymous connections not allowed here.",
            ))
        })?;

        let entity_cert = certs.first().ok_or_else(|| {
            rpc::Error::Reject(rpc::Rejection::MissingExtension(
                "mTLS chain is empty. Invalid TLS state.",
            ))
        })?;

        let mut hasher = DefaultHasher::new();
        entity_cert.as_ref().hash(&mut hasher);

        Ok(VerifiedWorker { id: WorkerFingerprint(hasher.finish()) })
    }
}

async fn handle_bootstrap(
    State(state): State<Arc<CertState>>,
    req: Archive<bootstrap::Req>,
) -> Result<bootstrap::Res, String> {
    if req.provision_token != "super-secret-token" {
        return Err("Invalid token".into());
    }

    let worker_key = KeyPair::generate().map_err(|_| "Key gen failed".to_string())?;

    let params = CertificateParams::new(vec!["worker.farm.local".to_string()])
        .map_err(|_| "Cert params failed".to_string())?;

    let worker_cert = params
        .signed_by(&worker_key, &state.ca_cert, &state.ca_key)
        .map_err(|_| "Sign failed".to_string())?;

    let cert_der = worker_cert.der().to_vec();

    let mut hasher = DefaultHasher::new();
    cert_der.hash(&mut hasher);
    let fingerprint = WorkerFingerprint(hasher.finish());

    state.workers.write().insert(fingerprint);

    Ok(bootstrap::Res { cert_der, priv_key_der: worker_key.serialize_der() })
}

async fn handle_farm(
    State(state): State<Arc<CertState>>,
    worker: VerifiedWorker,
    _req: Archive<farm::Req>,
) -> farm::Res {
    if !state.workers.read().contains(&worker.id) {
        return farm::Res { success: false };
    }

    farm::Res { success: true }
}

fn setup_master_crypto() -> (Arc<CertState>, quinn::ServerConfig) {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(vec!["farm-ca".to_string()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let master_key = KeyPair::generate().unwrap();
    let master_params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let master_cert = master_params.signed_by(&master_key, &ca_cert, &ca_key).unwrap();

    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(ca_cert.der().clone()).unwrap();

    let verifier =
        WebPkiClientVerifier::builder(root_store.into()).allow_unauthenticated().build().unwrap();

    let mut server_crypto = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(
            vec![master_cert.der().clone()],
            PrivateKeyDer::try_from(master_key.serialize_der()).unwrap(),
        )
        .unwrap();
    server_crypto.alpn_protocols = vec![b"shai-rpc".to_vec()];

    let server_config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server_crypto).unwrap(),
    ));

    let state = Arc::new(CertState { ca_cert, ca_key, workers: RwLock::new(HashSet::default()) });

    (state, server_config)
}

fn create_client_config(
    root_der: Vec<u8>,
    mtls: Option<(Vec<u8>, Vec<u8>)>,
) -> quinn::ClientConfig {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(CertificateDer::from(root_der)).unwrap();

    let builder = rustls::ClientConfig::builder().with_root_certificates(root_store);

    let mut client_crypto = match mtls {
        None => builder.with_no_client_auth(), // Анонимный клиент
        Some((cert_der, key_der)) => builder
            .with_client_auth_cert(
                vec![CertificateDer::from(cert_der)],
                PrivateKeyDer::try_from(key_der).unwrap(),
            )
            .unwrap(),
    };
    client_crypto.alpn_protocols = vec![b"shai-rpc".to_vec()];

    quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(client_crypto).unwrap(),
    ))
}

#[tokio::test]
async fn mtls_bootstrap() {
    let (state, server_config) = setup_master_crypto();
    let root_ca_der = state.ca_cert.der().to_vec();

    let master_endpoint = quic::Endpoint::server(
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
        server_config,
    )
    .unwrap();
    let master_addr = master_endpoint.local_addr().unwrap();

    let router = Router::new(state.clone())
        .route::<bootstrap::Req, _, _>(handle_bootstrap)
        .route::<farm::Req, _, _>(handle_farm);

    tokio::spawn(async move {
        master_endpoint.serve(router).await;
    });

    // first stage

    let anon_client_config = create_client_config(root_ca_der.clone(), None);
    let anon_endpoint = quic::Endpoint::client(
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
        anon_client_config,
    )
    .unwrap();

    let anon_peer =
        shai::Peer::from(anon_endpoint.connect(master_addr, "localhost").await.unwrap());

    let rejected_res = anon_peer.call(&farm::Req).await;
    assert!(rejected_res.is_err(), "Anon request is forbidden");

    let req = bootstrap::Req { provision_token: "super-secret-token".into() };
    let bootstrap_res = anon_peer.call(&req).await.unwrap().deserialize().unwrap();

    drop(anon_peer);
    drop(anon_endpoint);

    // second stage

    let mtls_client_config = create_client_config(
        root_ca_der,
        Some((bootstrap_res.cert_der, bootstrap_res.priv_key_der)),
    );
    let mtls_endpoint = quic::Endpoint::client(
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)),
        mtls_client_config,
    )
    .unwrap();

    let mtls_peer =
        shai::Peer::from(mtls_endpoint.connect(master_addr, "localhost").await.unwrap());

    let farm_res = mtls_peer.call(&farm::Req).await.unwrap().deserialize();
    assert!(farm_res.success, "Worker must have access");

    // third stage

    state.workers.write().clear();

    let banned_res = mtls_peer.call(&farm::Req).await.unwrap().deserialize();
    assert!(!banned_res.success, "Worker must be banned");
}
