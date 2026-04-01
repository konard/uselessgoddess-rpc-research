mod context;
pub mod extract;

use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
pub use context::{Handler, RequestContext, TypedHandler};
pub use extract::FromRequest;
use tower::{Layer, Service, ServiceExt};

use crate::rpc::{self, Flags, MessageId, Status};
use crate::util::BoxFuture;

trait ErasedRoute<S>: Send + Sync {
    fn clone_box(&self) -> Box<dyn ErasedRoute<S>>;
    fn call_route(&self, ctx: RequestContext<S>) -> BoxFuture<'static, rpc::Result<Bytes>>;
}

impl<S: Send + 'static, T: Send + Sync + 'static> ErasedRoute<S> for T
where
    T: Service<RequestContext<S>, Response = Bytes, Error = rpc::Error> + Clone,
    T::Future: Send + 'static,
{
    fn clone_box(&self) -> Box<dyn ErasedRoute<S>> {
        Box::new(self.clone())
    }

    fn call_route(&self, ctx: RequestContext<S>) -> BoxFuture<'static, rpc::Result<Bytes>> {
        let svc = self.clone();
        Box::pin(async move { svc.oneshot(ctx).await })
    }
}

pub struct Route<S>(Box<dyn ErasedRoute<S>>);

impl<S: Send + Sync + 'static> Service<RequestContext<S>> for Route<S> {
    type Response = Bytes;
    type Error = rpc::Error;
    type Future = BoxFuture<'static, rpc::Result<Bytes>>;

    #[inline]
    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    #[inline]
    fn call(&mut self, req: RequestContext<S>) -> Self::Future {
        self.0.call_route(req)
    }
}
type Routes<S> = rustc_hash::FxHashMap<MessageId, Route<S>>;

#[derive(Clone)]
pub struct Router<S> {
    routes: Arc<Routes<S>>,
    state: S,
}

impl<S> Clone for Route<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone_box())
    }
}

impl<S: Send + Sync + 'static> Router<S> {
    pub fn new(state: S) -> Self {
        Self { routes: Arc::new(Routes::default()), state }
    }

    pub fn route<M, T, H>(mut self, handler: H) -> Self
    where
        M: rpc::Message,
        H: Handler<M, S, T>,
        T: 'static,
    {
        let svc = TypedHandler::<M, H, T>::new(handler);
        let route = Route(Box::new(svc));

        Arc::get_mut(&mut self.routes)
            .expect("Cannot add routes after router is shared")
            .insert(M::ID, route);

        self
    }

    #[rustfmt::skip]
    pub fn layer<L>(mut self, layer: L) -> Self
    where
        L: Layer<Route<S>> + Clone + Send + Sync + 'static,
        L::Service: Service<RequestContext<S>, Response = Bytes, Error = rpc::Error> + Clone + Send + Sync + 'static,
        <L::Service as Service<RequestContext<S>>>::Future: Send + 'static,
    {
         let routes =
            Arc::get_mut(&mut self.routes).expect("Cannot add layers after router is shared");

        for (_, route) in routes.iter_mut() {
            *route = Route(Box::new(layer.clone().layer(route.clone())));
        }
        self
    }
}

// TODO: use alternative of `axum::FromRef` to avoid explicit `Clone`
impl<S: Clone + Send + Sync + 'static> Service<(crate::Peer, rpc::Frame)> for Router<S> {
    type Response = rpc::Frame;
    type Error = rpc::Error;
    type Future = impl Future<Output = Result<Self::Response, Self::Error>> + Send;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, (peer, req): (crate::Peer, rpc::Frame)) -> Self::Future {
        let (routes, state) = (self.routes.clone(), self.state.clone());

        let mut frame = rpc::Frame {
            id: req.id.into_response(),
            flags: Flags::EMPTY,
            status: Status::Ok,
            trace: req.trace,
            payload: Bytes::new(),
        };

        async move {
            if let Some(route) = routes.get(&req.id) {
                let ctx = RequestContext { peer, frame: req, state };
                match route.clone().oneshot(ctx).await {
                    Ok(payload) => frame.payload = payload,
                    Err(err) => {
                        frame.status = Status::from(&err);
                        if let rpc::Error::Internal(msg) = err {
                            frame.payload = Bytes::from(msg);
                        }
                    }
                }
            } else {
                frame.status = rpc::Status::NotFound;
            }

            Ok(frame)
        }
    }
}
