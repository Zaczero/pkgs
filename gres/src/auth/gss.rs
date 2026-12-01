//! PostgreSQL owns token framing; one system initiator moves between serialized blocking steps.
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::failure::Failure;
use crate::provider::Credentials;
use crate::wire::packet;

pub(super) enum Step {
    Start {
        service: String,
        host: String,
        negotiate: bool,
    },
    Continue {
        context: Py<PyAny>,
        challenge: Vec<u8>,
    },
}
impl Step {
    /// Moving the context into the job keeps it and its startup reservation alive on cancellation.
    pub(super) async fn run(
        self,
        credentials: &Credentials,
    ) -> Result<(super::Phase, Vec<u8>), Failure> {
        credentials
            .blocking(move || {
                Python::attach(|py| {
                    let initial = matches!(self, Self::Start { .. });
                    let call = || -> PyResult<_> {
                        let (context, input) = match self {
                            Self::Start {
                                service,
                                host,
                                negotiate,
                            } => (
                                py.import("gres._kerberos")?
                                    .getattr("Context")?
                                    .call1((service, host, negotiate))?
                                    .unbind(),
                                None,
                            ),
                            Self::Continue { context, challenge } => {
                                (context, Some(PyBytes::new(py, &challenge)))
                            },
                        };
                        let (token, complete): (Vec<u8>, bool) =
                            context.call_method1(py, "step", (input,))?.extract(py)?;
                        Ok((context, zeroize::Zeroizing::new(token), complete))
                    };
                    let (context, token, complete) =
                        call().map_err(|e| Failure::Provider(e.into_value(py)))?;
                    if token.is_empty() && (initial || !complete) {
                        return Err(Failure::Protocol(
                            "system security context produced no required authentication token",
                        ));
                    }
                    let response = if token.is_empty() {
                        Vec::new()
                    } else {
                        packet(Some(b'p'), &[token.as_slice()])?
                    };
                    Ok((
                        if complete {
                            super::Phase::Verified
                        } else {
                            super::Phase::Gss(context)
                        },
                        response,
                    ))
                })
            })
            .await
    }
}
