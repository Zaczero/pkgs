//! Own credential work until it actually finishes, independently of the lifetime of the waiting connection attempt.
use std::sync::{Arc, Mutex};

use pyo3::exceptions::PyBaseException;
use pyo3::prelude::*;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinSet;
use zeroize::Zeroizing;

use crate::failure::Failure;

/// Open before checking metadata, without waiting for a FIFO writer. Inspect and read the
/// same descriptor so a path replacement cannot bypass a file or permission check.
pub(crate) fn open_file(
    path: &std::path::Path,
) -> std::io::Result<(std::fs::File, std::fs::Metadata)> {
    let mut options = std::fs::File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits().cast_signed());
    }
    let file = options.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "credential path is not a regular file",
        ));
    }
    Ok((file, meta))
}

/// Database-password and key-passphrase callbacks captured by the Python resource at opening.
pub(crate) type Callbacks = (Option<Py<PyAny>>, Option<Py<PyAny>>, Option<Py<PyAny>>);

/// A gate belongs to one physical opening, not to all connections sharing a provider.
pub(crate) struct Credentials {
    database: Option<Py<PyAny>>,
    key: Option<Py<PyAny>>,
    oauth: Option<Py<PyAny>>,
    sync_callbacks: bool,
    gate: Arc<Semaphore>,
}
type Secret = Zeroizing<Vec<u8>>;
type Answer = Result<Option<Secret>, Failure>;
struct Pending {
    answer: oneshot::Sender<Answer>,
    _reservation: OwnedSemaphorePermit,
}
/// The provider task releases its reservation on completion, even if the waiter has gone away.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct CredentialReply(Mutex<Option<Pending>>);
impl CredentialReply {
    fn finish(&self, answer: Answer) {
        let pending = self.0.lock().expect("credential completion").take();
        if let Some(p) = pending {
            let _delivered = p.answer.send(answer);
        }
    }
}
#[pymethods]
impl CredentialReply {
    #[getter]
    fn abandoned(&self) -> bool {
        self.0
            .lock()
            .expect("credential completion")
            .as_ref()
            .is_none_or(|p| p.answer.is_closed())
    }
    fn complete(&self, value: Option<Vec<u8>>) {
        self.finish(Ok(value.map(Zeroizing::new)));
    }
    fn failed(&self, cause: Py<PyBaseException>) {
        self.finish(Err(Failure::Provider(cause)));
    }
    fn cancelled(&self) {
        self.finish(Err(Failure::Interface("credential request abandoned")));
    }
}
/// Dropping the pending native future requests cancellation but never releases the Python task's reservation.
struct Cancel(Option<Py<PyAny>>);
impl Drop for Cancel {
    fn drop(&mut self) {
        if let Some(cancel) = self.0.take() {
            Python::try_attach(|py| {
                let _scheduled = cancel.call0(py);
            });
        }
    }
}
impl Credentials {
    pub(crate) fn new((database, key, oauth): Callbacks, sync_callbacks: bool) -> Self {
        Self {
            database,
            key,
            oauth,
            sync_callbacks,
            gate: Arc::new(Semaphore::new(1)),
        }
    }
    pub(crate) const fn has_password(&self) -> bool {
        self.database.is_some()
    }
    pub(crate) const fn has_key_password(&self) -> bool {
        self.key.is_some()
    }
    async fn reserve(&self) -> OwnedSemaphorePermit {
        Arc::clone(&self.gate)
            .acquire_owned()
            .await
            .expect("startup reservation remains open")
    }
    /// A started blocking operation cannot be cancelled. Its reservation follows the worker,
    /// not the future awaiting its result, so physical capacity cannot be released early.
    pub(crate) async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T, Failure> + Send + 'static,
    ) -> Result<T, Failure> {
        let reservation = self.reserve().await;
        let mut tasks = JoinSet::new();
        tasks.spawn_blocking(move || {
            let _reservation = reservation;
            work()
        });
        // Dropping the set aborts queued work. A running worker retains its own reservation.
        tasks
            .join_next()
            .await
            .expect("one blocking task")
            .map_err(|_| Failure::Interface("startup preparation interrupted"))?
    }
    /// Keep only the capacity reservation after opening, never the credential providers.
    pub(crate) fn drain(self) -> impl Future<Output = ()> + 'static {
        let gate = self.gate;
        async move {
            drop(
                gate.acquire()
                    .await
                    .expect("startup reservation remains open"),
            );
        }
    }
    pub(crate) async fn password(
        &self,
        target: &crate::startup::Endpoint,
        mechanism: &str,
    ) -> Result<Secret, Failure> {
        if self.sync_callbacks {
            let cb = Python::attach(|py| {
                self.database
                    .as_ref()
                    .expect("database callback selected")
                    .clone_ref(py)
            });
            let host = target.0.clone();
            let addr = target.1.clone();
            let port = target.2;
            let mech = mechanism.to_owned();
            return self
                .call_sync(move |py| cb.call1(py, (host, addr, port, mech)))
                .await?
                .ok_or(Failure::Input("credential provider returned no secret"));
        }
        self.request(|py, reply| {
            self.database
                .as_ref()
                .expect("database callback selected")
                .call1(
                    py,
                    (reply, &target.0, target.1.as_deref(), target.2, mechanism),
                )
        })
        .await?
        .ok_or(Failure::Input("credential provider returned no secret"))
    }
    pub(crate) async fn key_password(&self, path: &std::path::Path) -> Result<Secret, Failure> {
        if self.sync_callbacks {
            let cb = Python::attach(|py| {
                self.key
                    .as_ref()
                    .expect("key callback selected")
                    .clone_ref(py)
            });
            let path = path.to_path_buf();
            return self
                .call_sync(move |py| cb.call1(py, (path,)))
                .await?
                .ok_or(Failure::Input("credential provider returned no secret"));
        }
        self.request(|py, reply| {
            self.key
                .as_ref()
                .expect("key callback selected")
                .call1(py, (reply, path))
        })
        .await?
        .ok_or(Failure::Input("credential provider returned no secret"))
    }
    pub(crate) const fn has_oauth(&self) -> bool {
        self.oauth.is_some()
    }
    pub(crate) async fn oauth_token(
        &self,
        target: &crate::startup::Endpoint,
        discovery: Option<&crate::auth::Discovery>,
    ) -> Answer {
        if self.sync_callbacks {
            let cb = Python::attach(|py| {
                self.oauth
                    .as_ref()
                    .expect("OAuth provider selected")
                    .clone_ref(py)
            });
            let host = target.0.clone();
            let addr = target.1.clone();
            let port = target.2;
            let url = discovery.map(|d| d.url.clone());
            let scope = discovery.and_then(|d| d.scope.clone());
            return self
                .call_sync(move |py| cb.call1(py, (host, addr, port, url, scope)))
                .await;
        }
        self.request(|py, reply| {
            self.oauth.as_ref().expect("OAuth provider selected").call1(
                py,
                (
                    reply,
                    &target.0,
                    target.1.as_deref(),
                    target.2,
                    discovery.map(|d| d.url.as_str()),
                    discovery.and_then(|d| d.scope.as_deref()),
                ),
            )
        })
        .await
    }
    async fn call_sync(
        &self,
        invoke: impl FnOnce(Python<'_>) -> PyResult<Py<PyAny>> + Send + 'static,
    ) -> Answer {
        self.blocking(move || {
            Python::attach(|py| {
                let value = invoke(py).map_err(|e| Failure::Provider(e.into_value(py)))?;
                let bound = value.bind(py);
                if bound.is_none() {
                    return Ok(None);
                }
                let bytes = bound
                    .extract::<Vec<u8>>()
                    .map_err(|e| Failure::Provider(e.into_value(py)))?;
                Ok(Some(Zeroizing::new(bytes)))
            })
        })
        .await
    }
    async fn request(
        &self,
        start: impl FnOnce(Python<'_>, CredentialReply) -> PyResult<Py<PyAny>> + Send,
    ) -> Answer {
        let permit = self.reserve().await;
        let (answer, wait) = oneshot::channel();
        let reply = CredentialReply(Mutex::new(Some(Pending {
            answer,
            _reservation: permit,
        })));
        let cancel = Python::attach(|py| start(py, reply))
            .map_err(|e| Python::attach(|py| Failure::Provider(e.into_value(py))))?;
        let mut on_drop = Cancel(Some(cancel));
        let value = wait
            .await
            .map_err(|_| Failure::Interface("credential provider did not complete"))?;
        on_drop.0 = None;
        value
    }
}
