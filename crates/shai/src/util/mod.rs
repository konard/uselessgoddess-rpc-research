mod extensions;

use std::pin::Pin;

pub use extensions::Extensions;

pub type HashMap<K, V> = rustc_hash::FxHashMap<K, V>;
pub type HashSet<V> = rustc_hash::FxHashSet<V>;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

use crate::rpc;

pub fn current_trace() -> Option<rpc::Trace> {
    tracing::Span::current().id().map(|id| {
        let raw = id.into_u64();
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&raw.to_le_bytes());
        rpc::Trace::new(bytes)
    })
}
