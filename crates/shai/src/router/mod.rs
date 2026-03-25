mod context;
pub mod extract;
mod util;

use std::sync::Arc;
use std::task::{Context, Poll};

use context::ErasedHandler;
pub use context::{Handler, RequestContext, TypedHandler};
pub use extract::FromRequest;

use crate::rpc;

type Routes<S> = rustc_hash::FxHashMap<u16, Arc<dyn ErasedHandler<S>>>;

#[derive(Clone)]
pub struct Router<S> {
    routes: Arc<Routes<S>>,
    state: S,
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
        let erased = Arc::new(TypedHandler::<M, H, T>::new(handler));

        Arc::get_mut(&mut self.routes)
            .expect("Cannot add routes after router is shared")
            .insert(M::ID, erased);

        self
    }
}

// TODO: use alternative of `axum::FromRef` to avoid explicit `Clone`
impl<S: Clone + Send + Sync + 'static> tower::Service<rpc::Frame> for Router<S> {
    type Response = rpc::Frame;
    type Error = rpc::Error;
    type Future = util::BoxFuture<'static, rpc::Result<rpc::Frame>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: rpc::Frame) -> Self::Future {
        if let Some(handler) = self.routes.get(&req.id) {
            let handler = Arc::clone(handler);
            let ctx = RequestContext { frame: req, state: self.state.clone() };

            Box::pin(async move { handler.handle(ctx).await })
        } else {
            Box::pin(std::future::ready(Err(rpc::Error::NotFound(req.id))))
        }
    }
}
