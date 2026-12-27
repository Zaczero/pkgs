//! Closed ownership states for one ASGI application invocation.
//!
//! HTTP and WebSocket calls move different Rust resources onto the Python
//! event-loop thread. The public constructors are the only way to create a
//! call state, so protocol resources cannot be crossed accidentally. The
//! enum is boxed once at the queue boundary, keeping the record pointer-sized
//! without a fat pointer or duplicated monomorphized builder code.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use pyo3::prelude::*;
use pyo3::types::PyDict;
use tokio::sync::mpsc;

use crate::bridge::{
    PyHttpReceive, PyHttpSend, PyWebSocketReceive, PyWebSocketSend, WebSocketInboundReceiver,
    WebSocketOutboundEvent, WebSocketSendState,
};
use crate::http::app::{HttpRequestBody, HttpSendState};
use crate::http::scope::{ScopeRequest, build_websocket_scope};
use crate::pyloop::{RequestSlot, Shard};
use crate::runtime::RequestContext;
use crate::websocket::RequestedSubprotocols;

/// The scope may outlive its request. It must not pin the admission permit,
/// task, connection, or event loop after the application has returned.
#[pyclass(frozen, immutable_type, name = "_DisableCancellation", freelist = 64)]
pub(crate) struct DisableCancellation(pub(crate) Weak<RequestSlot>);

#[pymethods]
impl DisableCancellation {
    fn __call__(&self) {
        self.disable();
    }
}

impl DisableCancellation {
    pub(crate) fn disable(&self) {
        if let Some(slot) = self.0.upgrade() {
            slot.finish_on_disconnect.store(true, Ordering::Release);
        }
    }
}

pub(crate) struct BuiltAppCall<'py> {
    pub(crate) scope: Bound<'py, PyDict>,
    pub(crate) receive: Bound<'py, PyAny>,
    pub(crate) send: Bound<'py, PyAny>,
}

pub(crate) struct HttpAppCall {
    pub(crate) ctx: Box<RequestContext>,
    pub(crate) body: HttpRequestBody,
    pub(crate) send_state: HttpSendState,
}

pub(crate) struct WebSocketAppCall {
    ctx: Box<RequestContext>,
    subprotocols: RequestedSubprotocols,
    receive: WebSocketInboundReceiver,
    send_state: WebSocketSendState,
    send: mpsc::Sender<WebSocketOutboundEvent>,
}

/// The exhaustive Rust-owned argument shapes accepted by the app pump.
/// Boxing keeps the queue record pointer-sized while the enum prevents a
/// mismatched protocol state from entering the invocation path.
///
/// Measured: removing this outer box is a wash (+0.05 % instructions per
/// request, inside a 0.2 % spread) — the malloc/free it saves is paid back
/// copying the enum through the queue twice — and it would double
/// `PumpEvent` to 64 bytes for every event, including the small ones.
///
/// The WebSocket state is boxed separately: it is three times the size of an
/// HTTP call, and an unboxed variant would make every HTTP request allocate
/// for state only a WebSocket upgrade uses. A WebSocket pays one extra
/// allocation, once per connection.
pub(crate) enum AppCallArgs {
    Http(HttpAppCall),
    WebSocket(Box<WebSocketAppCall>),
}

impl AppCallArgs {
    #[expect(
        clippy::unnecessary_box_returns,
        reason = "the box is the queue record: it keeps PumpEvent at 32 bytes, and \
                  removing it measured as a wash (see the type comment)"
    )]
    pub(crate) fn http(
        ctx: Box<RequestContext>,
        body: HttpRequestBody,
        send_state: HttpSendState,
    ) -> Box<Self> {
        Box::new(Self::Http(HttpAppCall {
            ctx,
            body,
            send_state,
        }))
    }

    #[expect(
        clippy::unnecessary_box_returns,
        reason = "the box is the queue record: it keeps PumpEvent at 32 bytes, and \
                  removing it measured as a wash (see the type comment)"
    )]
    pub(crate) fn websocket(
        ctx: Box<RequestContext>,
        subprotocols: RequestedSubprotocols,
        receive: WebSocketInboundReceiver,
        send_state: WebSocketSendState,
        send: mpsc::Sender<WebSocketOutboundEvent>,
    ) -> Box<Self> {
        Box::new(Self::WebSocket(Box::new(WebSocketAppCall {
            ctx,
            subprotocols,
            receive,
            send_state,
            send,
        })))
    }

    pub(crate) fn build<'py>(
        self,
        py: Python<'py>,
        shard: &Shard,
        state: Option<Bound<'py, PyDict>>,
        slot: &Arc<RequestSlot>,
    ) -> PyResult<BuiltAppCall<'py>> {
        match self {
            Self::Http(call) => {
                let scope = ScopeRequest::resolve(&call.ctx).build_http(
                    py,
                    state,
                    DisableCancellation(Arc::downgrade(slot)),
                )?;
                call.build(py, shard, scope, slot)
            },
            Self::WebSocket(call) => call.build(py, shard, state),
        }
    }
}

impl HttpAppCall {
    /// Share the ordinary request reader and sender. The provider chooses
    /// which fields to keep, not a second set of body or cancellation rules.
    pub(crate) fn start_provider_task<'py>(
        self,
        py: Python<'py>,
        shard: &Shard,
        slot: &Arc<RequestSlot>,
        start: &Py<PyAny>,
        data: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let disable = Bound::new(py, DisableCancellation(Arc::downgrade(slot)))?;
        let (receive, send) = self.callbacks(py, shard, slot)?;
        start.bind(py).call1((data, receive, send, disable))
    }

    pub(crate) fn build<'py>(
        self,
        py: Python<'py>,
        shard: &Shard,
        scope: Bound<'py, PyDict>,
        slot: &Arc<RequestSlot>,
    ) -> PyResult<BuiltAppCall<'py>> {
        let (receive, send) = self.callbacks(py, shard, slot)?;
        Ok(BuiltAppCall {
            scope,
            receive,
            send,
        })
    }

    fn callbacks<'py>(
        self,
        py: Python<'py>,
        shard: &Shard,
        slot: &Arc<RequestSlot>,
    ) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyAny>)> {
        self.send_state
            .bind_request(DisableCancellation(Arc::downgrade(slot)));
        let receive = match self.body {
            HttpRequestBody::NoBody => {
                PyHttpReceive::new_buffered(shard, bytes::Bytes::new(), self.send_state.clone())
            },
            HttpRequestBody::Single(body) => {
                PyHttpReceive::new_buffered(shard, body, self.send_state.clone())
            },
            HttpRequestBody::Stream { rx, disconnect } => {
                PyHttpReceive::new_stream(shard, rx, disconnect)
            },
        };
        let receive = Py::new(py, receive)?.into_bound(py).into_any();
        let send = Py::new(py, PyHttpSend::new(py, shard, self.send_state))?
            .into_bound(py)
            .into_any();
        Ok((receive, send))
    }
}

impl WebSocketAppCall {
    fn build<'py>(
        self,
        py: Python<'py>,
        shard: &Shard,
        state: Option<Bound<'py, PyDict>>,
    ) -> PyResult<BuiltAppCall<'py>> {
        let scope = build_websocket_scope(py, &self.ctx, self.subprotocols.as_ref(), state)?;
        let receive = Py::new(py, PyWebSocketReceive::new_stream(shard, self.receive))?
            .into_bound(py)
            .into_any();
        let send = Py::new(
            py,
            PyWebSocketSend::new(py, shard, self.send_state, self.send, self.subprotocols),
        )?
        .into_bound(py)
        .into_any();
        Ok(BuiltAppCall {
            scope,
            receive,
            send,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{AppCallArgs, HttpAppCall};

    /// Every HTTP request allocates one `AppCallArgs`, and an enum is as large
    /// as its largest variant — so a WebSocket-only field growing unboxed
    /// would silently enlarge every HTTP request's allocation.
    #[test]
    fn app_call_args_stay_sized_for_http() {
        assert!(
            size_of::<AppCallArgs>() <= size_of::<HttpAppCall>() + size_of::<usize>(),
            "AppCallArgs is {} bytes for a {}-byte HTTP call; box the larger variant",
            size_of::<AppCallArgs>(),
            size_of::<HttpAppCall>(),
        );
    }
}
