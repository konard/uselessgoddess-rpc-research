use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use crate::router::Router;
use crate::rpc::{Frame, Trace};
use crate::transport::{local, quic};
use crate::{Archive, Error, Extensions, FromRequest, RequestContext, rpc};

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

    pub fn call<'a, M: rpc::Message>(&'a self, req: &'a M) -> CallBuilder<'a, M> {
        CallBuilder { peer: self, req, trace: Trace::none(), timeout: None }
    }

    // TODO: make request builder to avooid this explicit trace id
    pub async fn request_raw<M: rpc::Message>(
        &self,
        req: &M,
        trace: Trace,
    ) -> crate::Result<Archive<M::Response>> {
        let payload = req.serialize_to_bytes().map_err(|_| rpc::Error::Encode)?;

        let frame =
            Frame::new(M::ID, rpc::Flags::EMPTY, rpc::Status::Ok, payload).with_trace(trace);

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

pub struct CallBuilder<'a, M: rpc::Message> {
    peer: &'a Peer,
    req: &'a M,
    trace: Trace,
    timeout: Option<Duration>,
}

impl<'a, M: rpc::Message> CallBuilder<'a, M> {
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
        #[cfg(any(feature = "tracing", true))] // TODO: make tracing optional in future
        if let Some(trace) = crate::util::current_trace() {
            self.trace = trace;
        }
        self
    }

    pub async fn send(self) -> crate::Result<Archive<M::Response>> {
        let fut = self.peer.request_raw(self.req, self.trace);

        match self.timeout {
            Some(timeout) => tokio::time::timeout(timeout, fut).await.map_err(|_| {
                crate::Error::transport(io::Error::new(io::ErrorKind::TimedOut, "RPC timeout"))
            })?,
            None => fut.await,
        }
    }
}

impl<'a, M: rpc::Message> IntoFuture for CallBuilder<'a, M> {
    type Output = crate::Result<Archive<M::Response>>;

    type IntoFuture = impl Future<Output = Self::Output> + Send + 'a;

    #[inline(always)]
    fn into_future(self) -> Self::IntoFuture {
        self.send()
    }
}
