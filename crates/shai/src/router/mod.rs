mod context;
pub mod extract;

use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
pub use context::{Handler, RequestContext, TypedHandler};
pub use extract::FromRequest;

use crate::Request;
use crate::rpc::{self, Flags, MessageId, Status};
use crate::util::HashMap;

type Routes<S> = HashMap<MessageId, Arc<dyn context::ErasedHandler<S>>>;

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
        let routes =
            Arc::get_mut(&mut self.routes).expect("Cannot add routes after router is shared");

        if let Entry::Vacant(_) = routes.entry(M::ID) {
            routes.insert(M::ID, Arc::new(TypedHandler::<M, H, T>::new(handler)));
        } else {
            panic!(
                "Duplicate route: MessageId({}) already registered. \
             Check your shai::rpc! macro invocations.",
                M::ID.as_u16()
            );
        }

        self
    }
}

// TODO: use alternative of `axum::FromRef` to avoid explicit `Clone`
impl<S: Clone + Send + Sync + 'static> tower::Service<Request> for Router<S> {
    type Response = rpc::Frame;
    type Error = rpc::Error;
    type Future = impl Future<Output = Result<Self::Response, Self::Error>> + Send;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, Request { peer, frame: req }: Request) -> Self::Future {
        let (routes, state) = (self.routes.clone(), self.state.clone());

        let mut frame = rpc::Frame {
            id: req.id.into_response(),
            flags: Flags::EMPTY,
            status: Status::Ok,
            trace: req.trace,
            payload: Bytes::new(),
        };

        async move {
            if let Some(handler) = routes.get(&req.id) {
                let ctx = RequestContext { peer, frame: req, state };
                match handler.handle(ctx).await {
                    Ok(payload) => frame.payload = payload,
                    Err(err) => {
                        frame.status = Status::from(&err);
                        match err {
                            rpc::Error::Internal(msg) => frame.payload = Bytes::from(msg),
                            rpc::Error::Reject(rej) => frame.payload = Bytes::from(rej.to_string()),
                            _ => {}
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
