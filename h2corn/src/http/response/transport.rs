use std::sync::Arc;

use crate::bridge::{HttpOutboundEvent, RequestInputShared};
use crate::error::H2CornError;
use crate::http::app::{AdmittedHttpOutboundEvent, HttpSendBuffer, HttpSendState};
use crate::http::response::ResponseBytePermit;
use crate::http::response::actions::{ResponseAction, ResponseActions};

pub(crate) trait HttpResponseTransport {
    fn log_format(&self) -> crate::config::LogFormat;

    /// HTTP/1 has no cross-stream body backlog. HTTP/2 overrides this with a
    /// connection-wide byte ledger before the ASGI callable is constructed.
    fn new_http_send_state(
        &self,
        input: Option<Arc<RequestInputShared>>,
    ) -> (HttpSendState, HttpSendBuffer) {
        HttpSendState::with_control(input, None, None)
    }

    /// Charge an event that did not come through `HttpSendState` to the
    /// connection's byte budget.
    ///
    /// Static responses and WebSocket denials never pass the ASGI
    /// admission that charges an ordinary response body. HTTP/1 has no
    /// connection budget and keeps the default.
    async fn admit_outbound_event(
        &self,
        event: HttpOutboundEvent,
    ) -> Result<AdmittedHttpOutboundEvent, H2CornError> {
        Ok(AdmittedHttpOutboundEvent::unbounded(event))
    }

    /// A path queued by the application owns neither bytes nor a descriptor.
    /// Charge the worker that opens it, before dispatching blocking work.
    async fn reserve_pathsend(&self) -> Result<Option<ResponseBytePermit>, H2CornError> {
        Ok(None)
    }

    /// Put one action on the wire.
    ///
    /// The action enum is the whole vocabulary of a response, so a transport
    /// says how it writes each kind and nothing else. Everything the response
    /// machinery emits arrives here.
    async fn apply_response_action(&mut self, action: ResponseAction) -> Result<(), H2CornError>;

    /// Push anything still buffered to the peer.
    ///
    /// Called once a batch of actions has been applied, which is exactly the
    /// moment the application has nothing more ready to send. Chunks within a
    /// batch still coalesce, so throughput streaming keeps its one write per
    /// batch, while a server-sent-events app that emits one small event and
    /// then waits does not leave that event sitting in a buffer.
    async fn flush_buffered(&mut self) -> Result<(), H2CornError>;

    /// Unlike ordinary admission, wait for the last file byte to be flushed.
    async fn apply_file_actions(
        &mut self,
        actions: &mut ResponseActions,
    ) -> Result<(), H2CornError> {
        self.apply_response_actions(actions).await
    }

    /// HTTP/1 writes inline and closes on error. Stop a separate writer too.
    fn abort_file(&self) {}

    async fn apply_response_actions(
        &mut self,
        actions: &mut ResponseActions,
    ) -> Result<(), H2CornError> {
        let applied = !actions.is_empty();
        for action in actions.drain(..) {
            self.apply_response_action(action).await?;
        }
        if applied {
            self.flush_buffered().await?;
        }
        Ok(())
    }
}
