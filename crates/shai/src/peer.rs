use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::task::{Context, Poll};
use std::time::Duration;

use rustls::pki_types::CertificateDer;

use crate::router::Router;
use crate::rpc::{Frame, Trace};
use crate::transport::{local, quic};
use crate::{Archive, Error, Extensions, FromRequest, Message, RequestContext, Result, rpc};

#[derive(Clone)]
enum PeerInner {
    Quic(quic::Peer),
    Local(local::Peer),
}

#[derive(Clone)]
pub struct Peer {
    inner: PeerInner,
}

impl Peer {
    pub fn id(&self) -> u64 {
        match &self.inner {
            PeerInner::Quic(p) => p.conn.stable_id() as u64,
            PeerInner::Local(p) => p.id,
        }
    }

    pub fn remote_addr(&self) -> SocketAddr {
        match &self.inner {
            PeerInner::Quic(p) => p.conn.remote_address(),
            PeerInner::Local(p) => p.addr,
        }
    }

    pub fn certs(&self) -> Option<Vec<CertificateDer<'static>>> {
        let identity = match &self.inner {
            crate::peer::PeerInner::Quic(quic::Peer { conn, .. }) => conn.peer_identity()?,
            crate::peer::PeerInner::Local(_) => return None,
        };
        Some(*identity.downcast::<Vec<CertificateDer<'static>>>().ok()?)
    }

    pub fn call<'a, M: rpc::Message>(&'a self, req: &'a M) -> CallBuilder<'a, Self, M> {
        CallBuilder {
            service: self.clone(),
            req,
            trace: Trace::none(),
            sampled: false,
            timeout: None,
        }
    }

    // TODO: make request builder to avooid this explicit trace id
    pub async fn request_raw<M: Message>(
        &self,
        req: &M,
        trace: Trace,
    ) -> crate::Result<Archive<M::Response>> {
        let payload = req.serialize_to_bytes().map_err(|_| rpc::Error::Encode)?;

        let frame =
            Frame::new(M::ID, rpc::Flags::EMPTY, rpc::Status::Ok, payload).with_trace(trace, true);

        let frame = match &self.inner {
            PeerInner::Quic(p) => p.exchange_frame(frame).await?,
            PeerInner::Local(p) => p.exchange_frame(frame).await?,
        };

        if frame.status != rpc::Status::Ok {
            return Err(Error::Status { status: frame.status, payload: frame.payload });
        }

        Archive::new(frame.payload).map_err(Into::into)
    }

    fn ext(&self) -> &Extensions {
        match &self.inner {
            PeerInner::Quic(p) => &p.ext,
            PeerInner::Local(p) => &p.ext,
        }
    }

    pub fn get_extension<T: Clone + Sync + Send + 'static>(&self) -> Option<T> {
        self.ext().read().get::<T>().cloned()
    }

    pub fn insert_extension<T: Clone + Send + Sync + 'static>(&self, val: T) {
        let _ = self.ext().write().insert(val);
    }
    pub async fn serve<S>(&self, router: Router<S>) -> crate::Result<()>
    where
        S: Clone + Send + Sync + 'static,
    {
        match &self.inner {
            PeerInner::Quic(p) => {
                p.clone().serve_incoming(router).await.map_err(crate::Error::transport)
            }
            PeerInner::Local(_) => Ok(()),
        }
    }
}

impl From<quic::Peer> for Peer {
    fn from(peer: quic::Peer) -> Self {
        Self { inner: PeerInner::Quic(peer) }
    }
}

impl From<local::Peer> for Peer {
    fn from(sess: local::Peer) -> Self {
        Self { inner: PeerInner::Local(sess) }
    }
}

impl<S: Send + Sync + 'static> FromRequest<S> for Peer {
    type Reject = Infallible;

    async fn from_request(ctx: &RequestContext<S>) -> Result<Self, Self::Reject> {
        Ok(ctx.peer.clone())
    }
}

pub struct CallBuilder<'a, S, M: Message> {
    service: S,
    req: &'a M,
    trace: Trace,
    sampled: bool,
    timeout: Option<Duration>,
}

impl<'a, S, M: Message> CallBuilder<'a, S, M>
where
    S: tower::Service<Frame, Response = Frame, Error = Error>,
    S::Future: Send,
    M: Message,
{
    pub fn trace(mut self, trace: Trace) -> Self {
        self.trace = trace;
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    #[allow(unexpected_cfgs)]
    pub fn in_context(mut self) -> Self {
        if let Some((trace, sampled)) = crate::util::current_trace() {
            self.trace = trace;
            self.sampled = sampled;
        }
        self
    }

    fn prepare_frame(&self) -> Result<Frame> {
        let payload = self.req.serialize_to_bytes().map_err(|_| rpc::Error::Encode)?;

        Ok(Frame::new(M::ID, rpc::Flags::EMPTY, rpc::Status::Ok, payload)
            .with_trace(self.trace, self.sampled))
    }

    async fn send_raw(mut self, frame: Frame) -> Result<Frame> {
        use tower::ServiceExt;

        let svc = self.service.ready().await?;

        let fut = svc.call(frame);

        let frame = match self.timeout {
            Some(duration) => tokio::time::timeout(duration, fut).await.map_err(|_| {
                Error::transport(io::Error::new(io::ErrorKind::TimedOut, "RPC call timed out"))
            })?,
            None => fut.await,
        }?;

        if frame.status != rpc::Status::Ok {
            return Err(Error::Status { status: frame.status, payload: frame.payload });
        }

        Ok(frame)
    }

    pub async fn send(self) -> crate::Result<Archive<M::Response>> {
        let frame = self.prepare_frame()?;
        let frame = self.send_raw(frame).await?;
        Archive::new(frame.payload).map_err(Into::into)
    }
}

impl<'a, S, M: Message> IntoFuture for CallBuilder<'a, S, M>
where
    S: tower::Service<Frame, Response = Frame, Error = Error> + Clone + Send + 'static,
    S::Future: Send,
    M: Message,
{
    type Output = crate::Result<Archive<M::Response>>;

    type IntoFuture = impl Future<Output = Self::Output> + Send + 'a;

    #[inline(always)]
    fn into_future(self) -> Self::IntoFuture {
        self.send()
    }
}

impl tower::Service<Frame> for Peer {
    type Response = Frame;
    type Error = Error;
    type Future = impl Future<Output = Result<Self::Response, Self::Error>> + Send;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, frame: Frame) -> Self::Future {
        let peer = self.clone();
        async move {
            match peer.inner {
                PeerInner::Quic(p) => p.exchange_frame(frame).await,
                PeerInner::Local(p) => p.exchange_frame(frame).await,
            }
        }
    }
}

#[derive(Clone)]
pub struct TypedClient<S> {
    service: S,
}

impl<S> TypedClient<S>
where
    S: tower::Service<Frame, Response = Frame, Error = Error> + Clone + Send + 'static,
    S::Future: Send,
{
    pub fn new(service: S) -> Self {
        Self { service }
    }

    pub fn call<'a, M: Message>(&'a self, req: &'a M) -> CallBuilder<'a, S, M> {
        CallBuilder {
            service: self.service.clone(),
            req,
            trace: Trace::none(),
            sampled: false,
            timeout: None,
        }
    }
}
