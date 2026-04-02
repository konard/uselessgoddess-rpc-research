mod extensions;

use std::pin::Pin;

pub use extensions::Extensions;

pub type HashMap<K, V> = rustc_hash::FxHashMap<K, V>;
pub type HashSet<V> = rustc_hash::FxHashSet<V>;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

use crate::rpc;

#[cfg(feature = "opentelemetry")]
pub fn current_trace() -> Option<(rpc::Trace, bool)> {
    use opentelemetry::trace::TraceContextExt;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    let context = tracing::Span::current().context();
    let span = context.span();
    let span_context = span.span_context();

    if span_context.is_valid() {
        let trace = rpc::Trace {
            trace_id: span_context.trace_id().to_bytes(),
            span_id: span_context.span_id().to_bytes(),
        };
        let sampled = (span_context.trace_flags().to_u8() & 1) != 0;
        Some((trace, sampled))
    } else {
        None
    }
}

#[cfg(not(feature = "opentelemetry"))]
pub fn current_trace() -> Option<(rpc::Trace, bool)> {
    None
}
