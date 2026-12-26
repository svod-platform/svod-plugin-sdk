use tonic::{Request, Status, metadata::MetadataMap};

use crate::trace::{self, REQUEST_ID, TRACEPARENT, TraceContext};

pub(crate) fn incoming_context(headers: &MetadataMap) -> Option<TraceContext> {
    TraceContext::from_headers(
        headers
            .get_all(TRACEPARENT)
            .iter()
            .map(|value| value.as_bytes()),
    )
}

pub(crate) fn incoming_request_id(headers: &MetadataMap) -> Option<uuid::Uuid> {
    trace::parse_request_id(
        headers
            .get_all(REQUEST_ID)
            .iter()
            .map(|value| value.as_bytes()),
    )
}

pub(crate) fn inject(headers: &mut MetadataMap) {
    if let Some(context) = trace::current()
        && let Ok(value) = context.to_string().parse()
    {
        headers.insert(TRACEPARENT, value);
    }
    if let Some(id) = trace::request_id() {
        let mut buffer = uuid::Uuid::encode_buffer();
        if let Ok(value) = id.simple().encode_lower(&mut buffer).parse() {
            headers.insert(REQUEST_ID, value);
        }
    }
}

pub(crate) async fn receive<T, R, F: Future<Output = Result<R, Status>>>(
    operation: &'static str,
    request: Request<T>,
    handle: impl FnOnce(Request<T>) -> F,
) -> Result<R, Status> {
    let context = TraceContext::start(incoming_context(request.metadata()));
    let request_id = incoming_request_id(request.metadata());
    trace::with_request_id(
        request_id,
        context.run(operation, handle(request), status_outcome),
    )
    .await
}
pub(crate) fn status_outcome<T>(result: &Result<T, Status>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(status) if status.code() == tonic::Code::DeadlineExceeded => "timeout",
        Err(status) if status.code() == tonic::Code::Cancelled => "cancelled",
        Err(_) => "error",
    }
}
