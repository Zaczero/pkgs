//! Private native dispatch on the loop that accepted registration.
//!
//! Only the top-level application can opt in, during successful startup.
//! On buffered requests or negotiated body probes, h2corn invokes the vtable
//! in a copy of the loop callback's context without allocating ASGI scope,
//! headers, receive/send wrappers, coroutines, or an `asyncio.Task`. A handler
//! that instead prepares a task transfers a Python payload, never a borrowed
//! request. The pump constructs and supervises the task as it does for ASGI.
//!
//! Ordinary ASGI is selected before dispatch. Once entered, the only way to
//! defer the decision is [`FAST_WAIT`] on an untouched pending-body probe.

use std::ffi::c_void;

use bytes::Bytes;
use h2corn_fast::{
    BODY_PENDING, CAPSULE_NAME, FAST_ERROR, FAST_HANDLED, FAST_WAIT, FastHandle, FastHeader,
    FastHttpRequest, FastHttpV1, FastSlice,
};
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyDict};
use smallvec::SmallVec;

use crate::bridge::{ApplicationResponseHeaderBuilder, CompleteResponse, PayloadBytes};
use crate::http::app::{CompleteSendOutcome, CompleteSendWaiter, HttpRequestBody, HttpSendState};
use crate::http::header::RESPONSE_DEFAULT_BUILTIN_SLOTS;
use crate::http::scope::{ScopeRequest, scope_scheme};
use crate::http::types::{
    FinalResponseStatus, HttpStatusCode, RequestHeaderRef, ResponseHeaderName, ResponseHeaderValue,
};
use crate::runtime::RequestContext;

// One registration per loop. In-flight requests can outlive the shard's
// application reference, including through reentrant Python calls. Keep
// all Python edges visible to the collector, never inside the capsule.
#[pyclass(frozen, immutable_type, name = "_FastHttpHandler")]
pub(crate) struct FastHttpHandler {
    capsule: Py<PyAny>,
    handle: FastHandle,
    context: Py<PyAny>,
    task: Py<PyAny>,
    asgi_task: Py<PyAny>,
    state: Py<PyDict>,
}

impl FastHttpHandler {
    fn checked_handle(obj: &Bound<'_, PyAny>) -> PyResult<FastHandle> {
        let capsule = obj
            .cast::<PyCapsule>()
            .map_err(|_| PyTypeError::new_err("invalid native HTTP dispatch capsule"))?;
        let ptr = capsule
            .pointer_checked(Some(CAPSULE_NAME))?
            .cast::<FastHttpV1>();
        if !ptr.is_aligned() {
            return Err(PyValueError::new_err(
                "native HTTP dispatch pointer is not aligned for its struct",
            ));
        }
        // SAFETY: the capsule name promises at least the two size words and
        // storage aligned for the table. Don't yet borrow a full table.
        let [struct_size, request_size] = unsafe { ptr.cast::<[u32; 2]>().read() };
        let expected = size_of::<FastHttpV1>();
        if struct_size as usize != expected {
            return Err(PyValueError::new_err(format!(
                "invalid native HTTP dispatch struct_size: expected {expected}, got {struct_size}"
            )));
        }
        let expected = size_of::<FastHttpRequest>();
        if request_size as usize != expected {
            return Err(PyValueError::new_err(format!(
                "invalid native HTTP dispatch request_size: expected {expected}, got {request_size}"
            )));
        }
        // SAFETY: size and alignment match. A capsule with this name and
        // sizes promises a valid immutable v1 table until destruction.
        let vtable = unsafe { ptr.as_ref() };
        let Some(handle) = vtable.handle else {
            return Err(PyValueError::new_err(
                "native HTTP dispatch handle function pointer must not be null",
            ));
        };
        Ok(handle)
    }
}

#[pymethods]
impl FastHttpHandler {
    #[classattr]
    const fn dispatch_key() -> &'static str {
        h2corn_fast::DISPATCH_KEY
    }

    #[new]
    fn new<'py>(
        capsule: Bound<'py, PyAny>,
        context: Py<PyAny>,
        task: Bound<'py, PyAny>,
        asgi_task: Bound<'py, PyAny>,
        state: Py<PyDict>,
    ) -> PyResult<Self> {
        let handle = Self::checked_handle(&capsule)?;
        if !task.is_callable() || !asgi_task.is_callable() {
            return Err(PyTypeError::new_err(
                "native HTTP task entries must be callable",
            ));
        }
        Ok(Self {
            capsule: capsule.unbind(),
            handle,
            context,
            task: task.unbind(),
            asgi_task: asgi_task.unbind(),
            state,
        })
    }

    #[expect(
        clippy::same_name_method,
        reason = "PyO3 requires this name for the generated GC traversal slot"
    )]
    fn __traverse__(&self, visit: pyo3::PyVisit<'_>) -> Result<(), pyo3::PyTraverseError> {
        visit.call(&self.capsule)?;
        visit.call(&self.context)?;
        visit.call(&self.task)?;
        visit.call(&self.asgi_task)?;
        visit.call(&self.state)
    }
}

/// The handler has one attempt to emit a response or prepare a task.
enum Sink<'a> {
    Open(&'a HttpSendState),
    Rejected,
    Task(Py<PyAny>),
    AsgiTask(Py<PyAny>),
    Emitted(Option<Box<CompleteSendWaiter>>),
}

impl<'a> Sink<'a> {
    /// Close before validation so any early error prevents redispatch.
    /// A duplicate call must leave the first outcome intact.
    fn begin(&mut self) -> Option<&'a HttpSendState> {
        let Self::Open(state) = *self else {
            return None;
        };
        *self = Self::Rejected;
        Some(state)
    }
}

/// Retain the match without running any application code. The supplied
/// operation selects the callback. A provider cannot relabel its payload.
unsafe extern "C" fn prepare_task<const ASGI: bool>(
    sink_ptr: *mut c_void,
    data: *mut c_void,
) -> i32 {
    if sink_ptr.is_null() {
        return FAST_ERROR;
    }
    // SAFETY: the provider must pass this request's sink synchronously and
    // exclusively, just as for emit, on the same attached loop thread.
    let sink = unsafe { &mut *sink_ptr.cast::<Sink<'_>>() };
    if sink.begin().is_none() || data.is_null() {
        return FAST_ERROR;
    }
    // SAFETY: the provider lends a live Python object for this call on an
    // attached thread. Retain one reference until the task takes it or fails.
    let data = unsafe { Bound::from_borrowed_ptr(Python::assume_attached(), data.cast()) }.unbind();
    *sink = if ASGI {
        Sink::AsgiTask(data)
    } else {
        Sink::Task(data)
    };
    FAST_HANDLED
}

unsafe extern "C" fn emit_response(
    sink_ptr: *mut c_void,
    status: u16,
    headers_ptr: *const FastHeader,
    headers_len: usize,
    body_ptr: *const u8,
    body_len: usize,
) -> i32 {
    if sink_ptr.is_null() {
        return FAST_ERROR;
    }
    // SAFETY: `dispatch` passes a valid `&mut Sink` pointer that stays
    // exclusively borrowed for the duration of `emit_response`.
    let sink = unsafe { &mut *sink_ptr.cast::<Sink<'_>>() };
    let Some(send_state) = sink.begin() else {
        return FAST_ERROR;
    };
    let Some(final_status) = HttpStatusCode::new(status).and_then(FinalResponseStatus::new) else {
        return FAST_ERROR;
    };
    let raw_headers = if headers_len == 0 {
        &[]
    } else if headers_ptr.is_null() {
        return FAST_ERROR;
    } else {
        // SAFETY: foreign caller guarantees `headers_ptr` points to
        // `headers_len` initialized `FastHeader` entries for this call.
        unsafe { std::slice::from_raw_parts(headers_ptr, headers_len) }
    };
    let mut header_builder = ApplicationResponseHeaderBuilder::with_capacity(
        raw_headers
            .len()
            .saturating_add(RESPONSE_DEFAULT_BUILTIN_SLOTS),
    );
    for header in raw_headers {
        // SAFETY: foreign caller guarantees each header slice is valid for this call.
        let Some(name_bytes) = (unsafe { header.name.as_bytes() }) else {
            return FAST_ERROR;
        };
        // SAFETY: foreign caller guarantees each header slice is valid for this call.
        let Some(value_bytes) = (unsafe { header.value.as_bytes() }) else {
            return FAST_ERROR;
        };
        let Some(name) = ResponseHeaderName::from_bytes(name_bytes) else {
            return FAST_ERROR;
        };
        let Some(value) = ResponseHeaderValue::from_bytes(value_bytes) else {
            return FAST_ERROR;
        };
        if header_builder.push_field(name, value).is_err() {
            return FAST_ERROR;
        }
    }
    let Ok((headers, directive)) = header_builder.finish() else {
        return FAST_ERROR;
    };
    let body_bytes = if body_len == 0 {
        Bytes::new()
    } else if body_ptr.is_null() {
        return FAST_ERROR;
    } else {
        // SAFETY: foreign caller guarantees `body_ptr` is valid for `body_len` bytes.
        Bytes::copy_from_slice(unsafe { std::slice::from_raw_parts(body_ptr, body_len) })
    };
    let response = CompleteResponse {
        status: final_status,
        headers,
        directive,
        body: PayloadBytes::Rust(body_bytes),
    };
    *sink = Sink::Emitted(match send_state.try_push_complete(response) {
        CompleteSendOutcome::Sent => None,
        CompleteSendOutcome::Backpressured(waiter) => Some(waiter),
        CompleteSendOutcome::Rejected(_) => return FAST_ERROR,
    });
    FAST_HANDLED
}

/// A handled request whose response is waiting for response credit. The
/// request stays unfinished until [`deliver`](Self::deliver) returns.
pub(crate) struct DeferredResponse {
    response: Box<CompleteSendWaiter>,
    /// The handler's outcome, reported after delivery as for an inline reply.
    result: PyResult<()>,
}

impl DeferredResponse {
    /// Wait for response credit and admit the response. A response closed in
    /// the meantime is dropped, like a send after a disconnect.
    pub(crate) async fn deliver(self) -> PyResult<()> {
        let _delivery = self.response.send().await;
        self.result
    }
}

pub(crate) enum FastDispatchOutcome<'a, 'request> {
    Handled,
    Wait(usize),
    Task {
        start: &'a Py<PyAny>,
        data: Py<PyAny>,
    },
    AsgiTask {
        start: &'a Py<PyAny>,
        state: &'a Py<PyDict>,
        data: Py<PyAny>,
        scope: ScopeRequest<'request>,
    },
    Deferred(DeferredResponse),
}

/// Only known, small uploads can be collected. The protocol reader still
/// owns framing, Content-Length enforcement, byte accounting and deadlines.
#[derive(Clone, Copy)]
pub(crate) enum FastBody<'a> {
    Buffered(&'a [u8]),
    Pending(usize),
}

impl<'a> FastBody<'a> {
    pub(crate) fn for_request(ctx: &RequestContext, body: &'a HttpRequestBody) -> Option<Self> {
        match body {
            HttpRequestBody::NoBody => Some(Self::Buffered(&[])),
            HttpRequestBody::Single(bytes) => Some(Self::Buffered(bytes)),
            HttpRequestBody::Stream { .. } => {
                let size = usize::try_from(ctx.request.content_length()?).ok()?;
                if !(1..=crate::bridge::HTTP_RECEIVE_COALESCE_MAX_BYTES).contains(&size)
                    || ctx.request.header_meta.has_expect()
                {
                    return None;
                }
                Some(Self::Pending(size))
            },
        }
    }
}

/// Select the response or task before constructing an ASGI scope.
pub(crate) fn dispatch<'a, 'request>(
    py: Python<'_>,
    handler: &'a FastHttpHandler,
    ctx: &'request RequestContext,
    body: FastBody<'_>,
    send_state: &HttpSendState,
) -> PyResult<FastDispatchOutcome<'a, 'request>> {
    let (flags, body_slice) = match body {
        FastBody::Buffered(bytes) => (0, bytes),
        FastBody::Pending(_) => (BODY_PENDING, &[][..]),
    };
    let mut scope = ScopeRequest::resolve(ctx);
    let request = &ctx.request;
    let mut headers: SmallVec<[FastHeader; 16]> = SmallVec::with_capacity(request.headers.len());
    let to_fast = |header: RequestHeaderRef<'_>| FastHeader {
        name: FastSlice::from_bytes(header.name().as_bytes()),
        value: FastSlice::from_bytes(header.value()),
    };
    if let Some(filtered) = scope.filtered_headers() {
        headers.extend(filtered.map(to_fast));
    } else {
        headers.extend(request.headers.iter().map(to_fast));
    }

    let path = &scope.path;
    let scheme = scope_scheme::<true>(&scope.view.scheme);
    let mut sink = Sink::Open(send_state);
    let req = FastHttpRequest {
        flags,
        method: FastSlice::from_bytes(request.method.as_str().as_bytes()),
        path: FastSlice::from_bytes(path.decoded.as_bytes()),
        raw_path: FastSlice::from_bytes(path.raw.as_bytes()),
        query: FastSlice::from_bytes(path.query.as_bytes()),
        scheme: FastSlice::from_bytes(scheme.as_bytes()),
        root_path: FastSlice::from_bytes(scope.view.root_path.as_bytes()),
        headers_ptr: headers.as_ptr(),
        headers_len: headers.len(),
        body: FastSlice::from_bytes(body_slice),
        sink: (&raw mut sink).cast(),
        emit: emit_response,
        prepare_task: prepare_task::<false>,
        prepare_asgi_task: prepare_task::<true>,
    };
    // SAFETY: the validated handler retains the original capsule; the request,
    // borrowed storage and sink remain live through this synchronous call.
    let rc = unsafe { (handler.handle)(handler.context.as_ptr().cast(), &raw const req) };
    // A provider that left an exception cannot authorize a retry or a task,
    // even if its integer result claims success. Clear the indicator now.
    let result = match (PyErr::take(py), rc) {
        (Some(error), _) => Err(error),
        (None, FAST_HANDLED) => match sink {
            Sink::Emitted(_) => Ok(()),
            Sink::Task(data) => {
                return Ok(FastDispatchOutcome::Task {
                    start: &handler.task,
                    data,
                });
            },
            Sink::AsgiTask(data) => {
                // Filtering can only remove fields. When none were removed,
                // ASGI can use the exact-length typed iterator directly.
                scope.filter_headers = headers.len() != request.headers.len();
                return Ok(FastDispatchOutcome::AsgiTask {
                    start: &handler.asgi_task,
                    state: &handler.state,
                    data,
                    scope,
                });
            },
            Sink::Open(_) | Sink::Rejected => Err(PyRuntimeError::new_err(
                "native HTTP dispatch returned HANDLED without an accepted operation",
            )),
        },
        (None, FAST_WAIT) => match body {
            FastBody::Pending(size) if matches!(sink, Sink::Open(_)) => {
                return Ok(FastDispatchOutcome::Wait(size));
            },
            FastBody::Buffered(_) | FastBody::Pending(_) => Err(PyRuntimeError::new_err(
                "native HTTP dispatch WAIT requires BODY_PENDING and no operation attempted",
            )),
        },
        (None, FAST_ERROR) => Err(PyRuntimeError::new_err(
            "native HTTP dispatch handler returned error status",
        )),
        (None, other) => Err(PyRuntimeError::new_err(format!(
            "native HTTP dispatch handler returned invalid status code: {other}"
        ))),
    };
    // An emitted response is delivered even if the handler then fails.
    if let Sink::Emitted(Some(response)) = sink {
        Ok(FastDispatchOutcome::Deferred(DeferredResponse {
            response,
            result,
        }))
    } else {
        result.map(|()| FastDispatchOutcome::Handled)
    }
}

#[cfg(test)]
mod tests {
    use std::ptr::NonNull;

    use super::*;
    use crate::bridge::HttpOutboundEvent;
    use crate::http::header::ResponseConnectionDirective;
    use crate::http::response::ResponseByteBudget;

    unsafe extern "C" fn dummy_handle(_context: *mut c_void, _req: *const FastHttpRequest) -> i32 {
        FAST_ERROR
    }

    fn valid_capsule(py: Python<'_>) -> Bound<'_, PyCapsule> {
        PyCapsule::new_with_value(py, FastHttpV1::new(dummy_handle), CAPSULE_NAME).unwrap()
    }

    impl FastHttpHandler {
        pub(crate) fn test_handler<'py>(task: &Bound<'py, PyAny>) -> Bound<'py, Self> {
            let py = task.py();
            let handler = Self::new(
                valid_capsule(py).into_any(),
                py.None(),
                task.clone(),
                py.get_type::<PyDict>().into_any(),
                PyDict::new(py).unbind(),
            )
            .unwrap();
            Bound::new(py, handler).unwrap()
        }
    }

    #[test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "sink borrows send_state through raw pointer calls across the test block"
    )]
    fn emit_validates_status_and_headers_without_touching_send_state() {
        let (send_state, mut buffer) = HttpSendState::new();
        {
            let mut sink = Sink::Open(&send_state);

            // Invalid status 100 (informational) rejected
            // SAFETY: `sink` is exclusively borrowed for this synchronous call.
            let rc = unsafe {
                emit_response(
                    (&raw mut sink).cast(),
                    100,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                )
            };
            assert_eq!(rc, FAST_ERROR);
            assert!(matches!(sink, Sink::Rejected));

            // Invalid header value with CR/LF rejected
            let mut sink = Sink::Open(&send_state);
            let bad_hdr = FastHeader {
                name: FastSlice::from_bytes(b"x-test"),
                value: FastSlice::from_bytes(b"bad\r\nvalue"),
            };
            // SAFETY: `sink` and `bad_hdr` are valid for this synchronous call.
            let rc = unsafe {
                emit_response(
                    (&raw mut sink).cast(),
                    200,
                    &raw const bad_hdr,
                    1,
                    std::ptr::null(),
                    0,
                )
            };
            assert_eq!(rc, FAST_ERROR);
            assert!(matches!(sink, Sink::Rejected));

            let mut sink = Sink::Open(&send_state);
            let hdrs = [
                FastHeader {
                    name: FastSlice::from_bytes(b"Content-Type"),
                    value: FastSlice::from_bytes(b" text/plain "),
                },
                FastHeader {
                    name: FastSlice::from_bytes(b"connection"),
                    value: FastSlice::from_bytes(b"close"),
                },
            ];
            let small_body = b"ok";
            // SAFETY: `sink`, `hdrs`, and `small_body` are valid for this synchronous call.
            let rc = unsafe {
                emit_response(
                    (&raw mut sink).cast(),
                    200,
                    hdrs.as_ptr(),
                    hdrs.len(),
                    small_body.as_ptr(),
                    small_body.len(),
                )
            };
            assert_eq!(rc, FAST_HANDLED);
            assert!(matches!(sink, Sink::Emitted(None)));

            // Duplicate emit is rejected
            // SAFETY: `sink` is valid for this synchronous call.
            let rc = unsafe {
                emit_response(
                    (&raw mut sink).cast(),
                    200,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                )
            };
            assert_eq!(rc, FAST_ERROR);
            assert!(matches!(sink, Sink::Emitted(None)));
        }

        // Verify normalized header and Connection: close directive in buffer
        let first = buffer.take_ready().expect("start event");
        match first.into_event() {
            HttpOutboundEvent::Start {
                status,
                headers,
                directive,
                ..
            } => {
                assert_eq!(status.get().get(), 200);
                assert_eq!(directive, ResponseConnectionDirective::Close);
                assert_eq!(headers.len(), 1);
                assert_eq!(headers[0].0.as_bytes(), b"content-type");
                assert_eq!(headers[0].1.as_bytes(), b"text/plain");
            },
            other @ (HttpOutboundEvent::Body { .. }
            | HttpOutboundEvent::PathSend { .. }
            | HttpOutboundEvent::ZeroCopySend { .. }
            | HttpOutboundEvent::Trailers { .. }
            | HttpOutboundEvent::EarlyHint(_)) => {
                panic!("expected Start, got {other:?}")
            },
        }
    }

    /// Emit `200 ok` while the connection has no response credit left.
    fn emit_without_credit(send_state: &HttpSendState) -> DeferredResponse {
        let mut sink = Sink::Open(send_state);
        let body = b"ok";
        // SAFETY: `sink` and `body` are valid for this synchronous call.
        let rc = unsafe {
            emit_response(
                (&raw mut sink).cast(),
                200,
                std::ptr::null(),
                0,
                body.as_ptr(),
                body.len(),
            )
        };
        assert_eq!(rc, FAST_HANDLED);
        let Sink::Emitted(Some(response)) = sink else {
            panic!("exhausted budget defers the response")
        };
        DeferredResponse {
            response,
            result: Ok(()),
        }
    }

    #[tokio::test]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the deferred response is consumed by the delivery task"
    )]
    async fn emit_without_credit_delivers_once_credit_returns() {
        Python::initialize();
        let budget = ResponseByteBudget::new(4);
        let (send_state, mut buffer) = HttpSendState::with_response_budget(budget.clone());
        let held = budget.try_acquire(4).expect("acquire full budget");
        let deferred = emit_without_credit(&send_state);
        assert!(buffer.take_ready().is_none(), "nothing is admitted inline");

        let delivery = tokio::spawn(deferred.deliver());
        tokio::task::yield_now().await;
        assert!(!delivery.is_finished(), "the body waits for credit");
        assert!(buffer.take_ready().is_none(), "start also waits for credit");

        drop(held);
        let start = buffer.wait_ready().await.expect("start event");
        assert!(matches!(
            start.into_event(),
            HttpOutboundEvent::Start { .. }
        ));
        let body = buffer.take_ready().expect("body admitted with start");
        assert!(matches!(
            body.into_event(),
            HttpOutboundEvent::Body {
                body: PayloadBytes::Rust(bytes),
                more_body: false,
            } if bytes.as_ref() == b"ok"
        ));
        delivery.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn deferred_delivery_ends_when_the_response_closes() {
        Python::initialize();
        let budget = ResponseByteBudget::new(4);
        let (send_state, buffer) = HttpSendState::with_response_budget(budget.clone());
        let _held = budget.try_acquire(4).expect("acquire full budget");
        let delivery = tokio::spawn(emit_without_credit(&send_state).deliver());
        tokio::task::yield_now().await;
        assert!(!delivery.is_finished());

        drop(buffer);
        delivery.await.unwrap().unwrap();
    }

    #[test]
    fn capsule_header_is_checked_before_the_struct_is_borrowed() {
        static STORAGE: [u64; 4] = [0; 4];

        Python::initialize();
        Python::attach(|py| {
            // Only the two header words exist behind this pointer.
            let short = PyCapsule::new_with_value(py, [8_u32, 0], CAPSULE_NAME).unwrap();
            let error = FastHttpHandler::checked_handle(short.as_any())
                .err()
                .unwrap();
            assert!(error.to_string().contains("struct_size"), "{error}");

            let misaligned = NonNull::from(&STORAGE)
                .cast::<u8>()
                // SAFETY: four bytes stays inside `STORAGE`.
                .map_addr(|addr| addr.saturating_add(4))
                .cast::<c_void>();
            // SAFETY: the pointer refers to static storage.
            let capsule =
                unsafe { PyCapsule::new_with_pointer(py, misaligned, CAPSULE_NAME) }.unwrap();
            let error = FastHttpHandler::checked_handle(capsule.as_any())
                .err()
                .unwrap();
            assert!(error.to_string().contains("aligned"), "{error}");
        });
    }
}
