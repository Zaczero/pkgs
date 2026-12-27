//! Python FFI entry: config extraction, serve_fds, and related helpers.

pub(crate) mod errors;

use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::mpsc::channel;
use std::time::Duration;

use bytes::Bytes;
use pyo3::exceptions::{PyOSError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCFunction, PyDict, PySequence, PyString, PyTuple};
use smallvec::SmallVec;
use tokio::runtime::Builder as TokioRuntimeBuilder;
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::{JoinError, JoinSet, spawn_blocking};

use crate::config;
use crate::config::{
    BindTarget, ClientCertMode, ConfiguredResponseHeader, ForwardedFields, Http1Config,
    Http2Config, ProxyConfig, ResponseHeaderConfig, ServerConfig, TlsConfig, WebSocketConfig,
};
use crate::error::{ConfigError, H2CornError, unexpected_join_error};
use crate::http::header::{configured_response_field_is_forbidden, lowercase_header_name_is_valid};
use crate::http::header_value::header_value_is_valid;
use crate::http::policy::{RequestPolicies, ResolvedRequestPolicy};
use crate::http::static_responses::StaticResponses;
use crate::log::emit_banner as emit_access_banner;
use crate::proxy_protocol::{ProxyProtocolMode, TrustedPeer, parse_trusted_peer};
use crate::pyapi::errors::{IntoPyResult as _, into_pyerr};
use crate::pyloop::{
    LoopAction, PumpEvent, ResolvePayload, SecondaryLoopFactory, Shard, ShardHandle, ShardThread,
    SlotFuture, call_on_loop, init_runtime, new_rust_future, release_app,
    report_shard_thread_panic, runtime, spawn_shard_thread,
};
use crate::runtime::{AppRuntime, AppRuntimeHandle, RuntimeLimits};
use crate::server::{
    ListenerFd, OwnFdsError, PythonRawHandle, QuiesceFd, Shutdown, own_serve_fds, serve_from_fds,
};
use crate::tls::{TlsMaterial, build_tls_config};

const TOKIO_EVENT_INTERVAL: u32 = 31;
const TOKIO_GLOBAL_QUEUE_INTERVAL: u32 = 31;

/// Validated native settings and optional TLS acceptor shared by workers.
///
/// Built while the process can still read the key files; workers reuse the
/// same value after privilege drop and never reopen the paths.
#[pyclass(frozen, immutable_type, name = "_PreparedConfig")]
#[derive(Clone)]
pub(crate) struct PreparedConfig {
    server: Arc<ServerConfig>,
    startup_timeout: Option<f64>,
    shutdown_timeout: Option<f64>,
}

struct PyConfig<'py>(&'py Bound<'py, PyAny>);

#[derive(Clone, Copy)]
struct ApplicationPreparationConfig {
    required: bool,
    startup_timeout: Option<f64>,
    shutdown_timeout: Option<f64>,
}

/// The runner handed into Rust ownership, and the startup it is waiting on.
type ApplicationStart = (
    oneshot::Receiver<PyResult<Py<PyAny>>>,
    SlotFuture<PyResult<Py<PyAny>>>,
);

struct PreparedLoop {
    index: usize,
    shard: Shard,
    runner: Py<PyAny>,
}

struct ServeTask {
    app: AppRuntimeHandle,
    fds: Box<[ListenerFd]>,
    config: Arc<ServerConfig>,
    startup_shutdown: Py<PyAny>,
    shutdown_trigger: Py<PyAny>,
    ready_trigger: Option<Py<PyAny>>,
    quiesce_fd: Option<QuiesceFd>,
    preparation_config: ApplicationPreparationConfig,
    secondary_factories: Vec<Py<PyAny>>,
    drain_trigger: Option<Py<PyAny>>,
    pending_trigger: Option<Py<PyAny>>,
    shard_threads: Vec<ShardThread>,
}

impl<'py> PyConfig<'py> {
    fn attr(&self, name: &str) -> PyResult<Bound<'py, PyAny>> {
        self.0.getattr(name)
    }

    fn get<T>(&self, name: &str) -> PyResult<T>
    where
        T: FromPyObjectOwned<'py>,
    {
        self.attr(name)?.extract::<T>().map_err(Into::into)
    }

    fn nonzero_u64(&self, name: &str) -> PyResult<Option<NonZeroU64>> {
        self.get::<Option<u64>>(name)?.map_or(Ok(None), |value| {
            NonZeroU64::new(value)
                .map(Some)
                .ok_or_else(|| PyValueError::new_err(format!("{name} must be > 0 or None")))
        })
    }

    fn nonzero_usize(&self, name: &str) -> PyResult<Option<NonZeroUsize>> {
        self.get::<Option<usize>>(name)?.map_or(Ok(None), |value| {
            NonZeroUsize::new(value)
                .map(Some)
                .ok_or_else(|| PyValueError::new_err(format!("{name} must be > 0 or None")))
        })
    }

    fn duration(&self, name: &'static str) -> PyResult<Duration> {
        duration_from_seconds(name, self.get::<f64>(name)?)
    }

    fn optional_duration(&self, name: &'static str) -> PyResult<Option<Duration>> {
        self.get::<Option<f64>>(name)?
            .map(|seconds| positive_duration_from_seconds(name, seconds))
            .transpose()
    }

    /// The `Server` value this configuration sends, resolved once here so the
    /// response path only has a value to push or not.
    fn server_header(&self) -> PyResult<Option<Bytes>> {
        match self.attr("server_header")?.extract::<&str>()? {
            "off" => Ok(None),
            "on" => Ok(Some(Bytes::from_static(config::SERVER_NAME.as_bytes()))),
            "full" => Ok(Some(Bytes::from_static(
                config::SERVER_NAME_AND_VERSION.as_bytes(),
            ))),
            value => Err(into_pyerr(ConfigError::invalid_server_header_mode(value))),
        }
    }

    fn proxy_protocol(&self) -> PyResult<ProxyProtocolMode> {
        match self.attr("proxy_protocol")?.extract::<&str>()? {
            "off" => Ok(ProxyProtocolMode::Off),
            "v1" => Ok(ProxyProtocolMode::V1),
            "v2" => Ok(ProxyProtocolMode::V2),
            value => Err(into_pyerr(ConfigError::invalid_proxy_protocol_mode(value))),
        }
    }

    fn client_cert_mode(&self) -> PyResult<ClientCertMode> {
        match self.attr("client_cert_mode")?.extract::<&str>()? {
            "none" => Ok(ClientCertMode::None),
            "optional" => Ok(ClientCertMode::Optional),
            "required" => Ok(ClientCertMode::Required),
            value => Err(into_pyerr(ConfigError::invalid_client_cert_mode(value))),
        }
    }

    fn trusted_peers(&self) -> PyResult<Box<[TrustedPeer]>> {
        let peers = self
            .attr("trusted_peers")?
            .try_iter()?
            .map(|item| {
                let item = item?;
                parse_trusted_peer(item.extract::<&str>()?).into_pyresult()
            })
            .collect::<PyResult<SmallVec<[TrustedPeer; 4]>>>()?;
        Ok(peers.into_vec().into_boxed_slice())
    }

    fn forwarded_fields(&self) -> PyResult<ForwardedFields> {
        let mut fields = ForwardedFields::empty();
        for item in self.attr("forwarded_fields")?.try_iter()? {
            let item = item?;
            let field = item.extract::<&str>()?;
            let flag = match field {
                "for" => ForwardedFields::FOR,
                "proto" => ForwardedFields::PROTO,
                "host" => ForwardedFields::HOST,
                "port" => ForwardedFields::PORT,
                "prefix" => ForwardedFields::PREFIX,
                "stripped-prefix" => ForwardedFields::STRIPPED_PREFIX,
                "forwarded" => ForwardedFields::FORWARDED,
                other => {
                    return Err(PyValueError::new_err(format!(
                        "invalid forwarded_fields entry: {other:?}"
                    )));
                },
            };
            fields.insert(flag);
        }
        Ok(fields)
    }

    fn binds(&self) -> PyResult<Box<[BindTarget]>> {
        parse_config_sequence(&self.attr("bind")?, parse_bind_target)
    }

    fn http1(&self) -> PyResult<Http1Config> {
        Ok(Http1Config {
            enabled: self.get("http1")?,
            limit_request_head_size: self.nonzero_usize("limit_request_head_size")?,
            limit_request_line_size: self.nonzero_usize("limit_request_line_size")?,
            limit_request_field_size: self.nonzero_usize("limit_request_field_size")?,
        })
    }

    fn http2(&self) -> PyResult<Http2Config> {
        Ok(Http2Config {
            extended_connect: self.get("h2_extended_connect")?,
            max_concurrent_streams: self.get("h2_max_concurrent_streams")?,
            max_header_list_size: match self.get::<Option<u32>>("h2_max_header_list_size")? {
                None => None,
                Some(value) => Some(NonZeroUsize::new(value as usize).ok_or_else(|| {
                    PyValueError::new_err("h2_max_header_list_size must be > 0 or None")
                })?),
            },
            max_header_block_size: self.nonzero_usize("h2_max_header_block_size")?,
            max_inbound_frame_size: NonZeroU32::new(self.get("h2_max_inbound_frame_size")?)
                .expect("configured inbound frame size is non-zero"),
            fixed_stream_window: self.get("h2_initial_stream_window_size")?,
            initial_connection_window_size: NonZeroU32::new(
                self.get("h2_initial_connection_window_size")?,
            )
            .expect("configured connection window is non-zero"),
            timeout_write: self.optional_duration("timeout_h2_write")?,
        })
    }

    fn request_policies(&self) -> PyResult<RequestPolicies> {
        let grpc_enabled = self.get("grpc")?;
        let default = ResolvedRequestPolicy {
            limit_request_body_size: self.nonzero_u64("limit_request_body_size")?,
            timeout_request_body_idle: self.optional_duration("timeout_request_body_idle")?,
            timeout_response_stall: self.optional_duration("timeout_response_stall")?,
        };
        let mut rules = Vec::new();
        for item in self.attr("request_policies")?.try_iter()? {
            let item = item?;
            let py = item.py();
            let path = item
                .getattr(pyo3::intern!(py, "path"))?
                .extract::<String>()?;
            let limit_request_body_size = item
                .getattr(pyo3::intern!(py, "limit_request_body_size"))?
                .extract::<Option<u64>>()?
                .map_or(default.limit_request_body_size, NonZeroU64::new);
            let timeout_request_body_idle = match item
                .getattr(pyo3::intern!(py, "timeout_request_body_idle"))?
                .extract::<Option<f64>>()?
            {
                None => default.timeout_request_body_idle,
                Some(seconds) => policy_optional_duration("timeout_request_body_idle", seconds)?,
            };
            let timeout_response_stall = match item
                .getattr(pyo3::intern!(py, "timeout_response_stall"))?
                .extract::<Option<f64>>()?
            {
                None => default.timeout_response_stall,
                Some(seconds) => policy_optional_duration("timeout_response_stall", seconds)?,
            };
            rules.push((path, ResolvedRequestPolicy {
                limit_request_body_size,
                timeout_request_body_idle,
                timeout_response_stall,
            }));
        }
        RequestPolicies::new(grpc_enabled, default, rules).map_err(PyValueError::new_err)
    }

    fn websocket(&self) -> PyResult<WebSocketConfig> {
        let keep_alive = match self.optional_duration("websocket_ping_interval")? {
            None => None,
            Some(interval) => Some(crate::config::WebSocketKeepAlive {
                interval,
                timeout: self.optional_duration("timeout_websocket_ping")?,
            }),
        };
        Ok(WebSocketConfig {
            max_message_size: self.nonzero_usize("websocket_max_message_size")?,
            per_message_deflate: self.get("websocket_per_message_deflate")?,
            keep_alive,
        })
    }

    fn proxy(&self) -> PyResult<ProxyConfig> {
        Ok(ProxyConfig {
            trust_headers: self.get("proxy_headers")?,
            trusted_peers: self.trusted_peers()?,
            forwarded_fields: self.forwarded_fields()?,
            protocol: self.proxy_protocol()?,
        })
    }

    fn response_headers(&self) -> PyResult<ResponseHeaderConfig> {
        let extra_headers = parse_config_sequence(&self.attr("response_headers")?, |raw| {
            let (name, value) = parse_response_header(raw)?;
            Ok(ConfiguredResponseHeader::new(
                Bytes::copy_from_slice(name),
                Bytes::copy_from_slice(value),
            ))
        })?;
        Ok(ResponseHeaderConfig {
            server_header: self.server_header()?,
            date_header: self.get("date_header")?,
            extra_headers,
        })
    }

    /// Build the acceptor from already-read material.
    ///
    /// `Config.__post_init__` owns every "these settings go together" rule,
    /// so nothing is re-checked here: this turns bytes into an acceptor.
    fn tls(&self, material: &TlsMaterial, http1: bool) -> PyResult<TlsConfig> {
        let client_cert_mode = self.client_cert_mode()?;
        self.0
            .py()
            .detach(|| {
                build_tls_config(material, client_cert_mode, http1).map_err(H2CornError::from)
            })
            .map_err(into_pyerr)
    }

    fn server_config(&self, tls: Option<TlsConfig>) -> PyResult<ServerConfig> {
        let binds = self.binds()?;
        let http1 = self.http1()?;
        let request_policies = self.request_policies()?;
        let mut root_path = self.get::<String>("stripped_prefix")?;
        let stripped_prefix_len = root_path.len();
        root_path.push_str(self.attr("root_path")?.extract::<&str>()?);

        Ok(ServerConfig {
            binds,
            backlog: self.get("backlog")?,
            access_log: self.get("access_log")?,
            log_format: self.get("log_format")?,
            root_path: root_path.into_boxed_str(),
            stripped_prefix_len,
            root_path_scope: pyo3::sync::PyOnceLock::new(),
            limit_request_fields: self.nonzero_usize("limit_request_fields")?,
            http1,
            http2: self.http2()?,
            request_policies,
            timeout_graceful_shutdown: self.duration("timeout_graceful_shutdown")?,
            timeout_keep_alive: self.optional_duration("timeout_keep_alive")?,
            timeout_request_header: self.optional_duration("timeout_request_header")?,
            limit_concurrency: self.nonzero_usize("limit_concurrency")?,
            limit_connections: self.nonzero_usize("limit_connections")?,
            max_requests: self.nonzero_u64("max_requests")?,
            runtime_threads: self.get("runtime_threads")?,
            loop_threads: self.get("loop_threads")?,
            websocket: self.websocket()?,
            proxy: self.proxy()?,
            tls,
            timeout_handshake: self.optional_duration("timeout_handshake")?,
            response_headers: self.response_headers()?,
        })
    }
}

/// Config normalizes to exact tuples. Borrow those entries directly, but honor
/// iterator overrides on subclasses without asking Python for a size estimate.
fn parse_config_sequence<T, C: FromIterator<T>>(
    entries: &Bound<'_, PyAny>,
    parse: impl Fn(&str) -> PyResult<T>,
) -> PyResult<C> {
    if let Ok(tuple) = entries.cast_exact::<PyTuple>() {
        return tuple
            .iter_borrowed()
            .map(|item| parse(item.extract::<&str>()?))
            .collect();
    }
    if entries.is_instance_of::<PyString>() {
        return Err(PyTypeError::new_err("Can't extract `str` to `Vec`"));
    }
    // Keep sequence-protocol admission, including unregistered __getitem__ providers.
    // SAFETY: entries is a live object bound to the attached interpreter.
    if unsafe { pyo3::ffi::PySequence_Check(entries.as_ptr()) } == 0 {
        return Err(pyo3::CastError::new(
            entries.as_borrowed(),
            entries.py().get_type::<PySequence>().into_any(),
        )
        .into());
    }
    let mut iter = entries.try_iter()?;
    // Expose only next(), so collection cannot query a cursor's __length_hint__.
    std::iter::from_fn(|| iter.next())
        .map(|item| parse(item?.extract::<&str>()?))
        .collect()
}

fn parse_response_header(raw: &str) -> PyResult<(&[u8], &[u8])> {
    let Some((name, value)) = raw.split_once(':') else {
        return Err(into_pyerr(ConfigError::invalid_response_header_format(raw)));
    };
    let name = name.trim();
    let value = value.trim();
    if !lowercase_header_name_is_valid(name.as_bytes())
        || configured_response_field_is_forbidden(name.as_bytes())
    {
        return Err(into_pyerr(ConfigError::invalid_response_header_name(name)));
    }
    if !header_value_is_valid(value.as_bytes()) {
        return Err(into_pyerr(ConfigError::invalid_response_header_value(name)));
    }
    Ok((name.as_bytes(), value.as_bytes()))
}

/// Check configured response header syntax without retaining a native copy.
///
/// Args:
///     headers: Strings in lowercase ``name: value`` form.
///
/// Raises:
///     ValueError: A header has an invalid or reserved name or a malformed value.
#[pyfunction]
pub(crate) fn validate_response_headers(headers: &Bound<'_, PyAny>) -> PyResult<()> {
    parse_config_sequence(headers, |raw| parse_response_header(raw).map(|_| ()))
}

/// Convert only seconds representable both as a Duration and as a deadline.
fn checked_duration(seconds: f64) -> Option<Duration> {
    let duration = Duration::try_from_secs_f64(seconds).ok()?;
    std::time::Instant::now().checked_add(duration)?;
    Some(duration)
}

/// Check whether a duration can be added to the current monotonic time.
///
/// Args:
///     seconds: Duration in seconds.
///
/// Returns:
///     True if seconds can form a native monotonic deadline; otherwise False.
#[pyfunction]
pub(crate) fn duration_fits_monotonic_clock(seconds: f64) -> bool {
    checked_duration(seconds).is_some()
}

fn duration_from_seconds(name: &'static str, seconds: f64) -> PyResult<Duration> {
    checked_duration(seconds).ok_or_else(|| into_pyerr(ConfigError::invalid_duration(name, false)))
}

fn positive_duration_from_seconds(name: &'static str, seconds: f64) -> PyResult<Duration> {
    let duration = if seconds > 0.0 {
        checked_duration(seconds)
    } else {
        None
    };
    duration.ok_or_else(|| into_pyerr(ConfigError::invalid_duration(name, true)))
}

fn policy_optional_duration(name: &'static str, seconds: f64) -> PyResult<Option<Duration>> {
    if seconds == 0.0 {
        return Ok(None);
    }
    duration_from_seconds(name, seconds).map(Some)
}

fn parse_bind_target(raw: &str) -> PyResult<BindTarget> {
    if let Some(path) = raw.strip_prefix("unix:") {
        if path.is_empty() {
            return Err(into_pyerr(ConfigError::invalid_bind_target(
                "unix",
                raw,
                "path must not be empty",
            )));
        }
        return Ok(BindTarget::Unix {
            path: Box::from(path),
        });
    }
    if let Some(fd) = raw.strip_prefix("fd://") {
        let fd = fd.parse::<i64>().map_err(|_| {
            into_pyerr(ConfigError::invalid_bind_target("fd", raw, "invalid value"))
        })?;
        if fd < 0 {
            return Err(into_pyerr(ConfigError::invalid_bind_target(
                "fd",
                raw,
                "must be non-negative",
            )));
        }
        return Ok(BindTarget::Fd);
    }
    let (host, port) = if let Some(rest) = raw.strip_prefix('[') {
        let (host, port) = rest.rsplit_once("]:").ok_or_else(|| {
            into_pyerr(ConfigError::invalid_bind_target(
                "TCP",
                raw,
                "expected host:port",
            ))
        })?;
        (host, port)
    } else {
        raw.rsplit_once(':').ok_or_else(|| {
            into_pyerr(ConfigError::invalid_bind_target(
                "TCP",
                raw,
                "expected host:port",
            ))
        })?
    };
    if host.is_empty() {
        return Err(into_pyerr(ConfigError::invalid_bind_target(
            "TCP",
            raw,
            "host must not be empty",
        )));
    }
    Ok(BindTarget::Tcp {
        host: Box::from(host),
        port: port.parse::<u16>().map_err(|_| {
            into_pyerr(ConfigError::invalid_bind_target("TCP", raw, "invalid port"))
        })?,
    })
}

fn init_tokio_runtime(worker_threads: usize) -> Result<(), ConfigError> {
    init_runtime(worker_threads, |worker_threads| {
        TokioRuntimeBuilder::new_multi_thread()
            .worker_threads(worker_threads)
            .event_interval(TOKIO_EVENT_INTERVAL)
            .global_queue_interval(TOKIO_GLOBAL_QUEUE_INTERVAL)
            .enable_all()
            .build()
            .expect("tokio runtime construction succeeds")
    })
    .map_err(|initialized_threads| {
        ConfigError::runtime_threads_already_initialized(initialized_threads, worker_threads)
    })
}

#[pyfunction]
#[pyo3(signature = (config, tls_material=None))]
/// Prepare native settings and optional TLS material once, before forking.
///
/// Runs the same `server_config` extraction serving uses so `--check-config`
/// rejects bad cert/key/CA bytes before any worker starts.
///
/// Args:
///     config: The server configuration to extract from.
///     tls_material: PEM certificate, key and CA bytes; `None` serves plaintext.
///
/// Returns:
///     Native configuration to share with every worker.
///
/// Raises:
///     ValueError: If `config` contains an invalid native setting or
///         `tls_material` contains invalid PEM certificates, private key, or
///         CA bundle data.
pub(crate) fn prepare_config(
    config: &Bound<'_, PyAny>,
    tls_material: Option<TlsMaterial>,
) -> PyResult<PreparedConfig> {
    let py_config = PyConfig(config);
    let tls = match tls_material {
        Some(material) => Some(py_config.tls(&material, py_config.get("http1")?)?),
        None => None,
    };
    Ok(PreparedConfig {
        server: Arc::new(py_config.server_config(tls)?),
        startup_timeout: py_config.get("timeout_lifespan_startup")?,
        shutdown_timeout: py_config.get("timeout_lifespan_shutdown")?,
    })
}

#[pyfunction]
/// Print the actual bound endpoints using the prepared server's presentation settings.
///
/// Args:
///     addresses: Resolved listener addresses in Config.bind string form.
///     config: Prepared configuration; no files or configuration are reopened.
pub(crate) fn emit_banner(py: Python<'_>, addresses: Vec<String>, config: &PreparedConfig) {
    let format = config.server.log_format;
    let http1 = config.server.http1.enabled;
    let tls = config.server.tls.is_some();
    py.detach(|| emit_access_banner(addresses, format, http1, tls));
}

fn effective_loop_count(
    gil_enabled: bool,
    requested: usize,
    factory: SecondaryLoopFactory,
) -> PyResult<usize> {
    if gil_enabled {
        return Ok(1);
    }
    if requested > 1 && matches!(factory, SecondaryLoopFactory::Custom) {
        return Err(PyValueError::new_err(
            "loop_threads > 1 requires loop='asyncio' or loop='uvloop'; the running custom event loop cannot be recreated safely on secondary threads",
        ));
    }
    Ok(requested)
}

fn install_prepared_application(
    py: Python<'_>,
    prepared: &Bound<'_, PyAny>,
    shard: &Shard,
) -> PyResult<()> {
    let responses = prepared.getattr("static_responses")?;
    if !responses.is_none() {
        let responses = responses.cast::<StaticResponses>()?;
        shard
            .static_responses
            .set(Arc::clone(&responses.get().0))
            .map_err(|_| PyRuntimeError::new_err("static responses already initialized"))?;
    }
    shard.install_application(
        py,
        prepared.getattr("app")?.unbind(),
        prepared.getattr("state")?.extract()?,
        prepared.getattr("notify_drain")?.extract()?,
        prepared.getattr("fast_handler")?.extract()?,
    )
}

fn start_secondary_application(
    shard: Shard,
    new_owner: Py<PyAny>,
    failure: Arc<Notify>,
    config: ApplicationPreparationConfig,
) -> ApplicationStart {
    let (owner_tx, owner_rx) = oneshot::channel();
    let start = call_on_loop(shard, move |py, _shard| {
        let module = py.import("h2corn._lifespan")?;
        // The supervisor owns its pipe writer. A failed secondary cannot
        // depend on a busy primary loop to wake the native accept task.
        let stop = PyCFunction::new_closure(py, None, None, move |_, _| {
            failure.notify_one();
        })?;
        let runner = new_owner.call1(py, (stop,))?.into_bound(py);
        // Cross the runner into Rust ownership before its startup awaitable
        // begins, so rollback can stop/discard it even when startup fails or
        // outlives a peer failure.
        let owned = runner.clone().unbind();
        if owner_tx.send(Ok(owned)).is_err() {
            return Err(PyRuntimeError::new_err(
                "secondary lifespan owner channel closed before delivery",
            ));
        }
        let kwargs = PyDict::new(py);
        kwargs.set_item("required", config.required)?;
        kwargs.set_item("startup_timeout", config.startup_timeout)?;
        let startup = module
            .getattr("start_prepared_application")?
            .call((runner,), Some(&kwargs))?;
        Ok(LoopAction::Coroutine(startup.unbind()))
    });
    (owner_rx, start)
}

async fn stop_secondary_application(
    shard: Shard,
    runner: Py<PyAny>,
    shutdown_timeout: Option<f64>,
) -> Result<(), H2CornError> {
    call_on_loop(shard, move |py, _| {
        let stop = runner.bind(py).call_method1("stop", (shutdown_timeout,))?;
        Ok(LoopAction::Coroutine(stop.unbind()))
    })
    .await
    .map(drop)
    .map_err(H2CornError::from)
}

/// Map a lifespan `JoinSet` failure back to the secondary loop index recorded
/// at spawn time.
fn secondary_loop_index(task_indices: &[(tokio::task::Id, usize)], err: &JoinError) -> usize {
    let id = err.id();
    task_indices
        .iter()
        .find_map(|&(task_id, index)| (task_id == id).then_some(index))
        .expect("every joined secondary lifespan has a recorded loop index")
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "the pinned shutdown watcher and select temporaries retain startup cancellation through every owner handoff"
)]
async fn start_secondary_applications(
    shards: &[Shard],
    apps: Vec<Py<PyAny>>,
    config: ApplicationPreparationConfig,
    shutdown_trigger: Py<PyAny>,
    failure: &Arc<Notify>,
) -> (Vec<PreparedLoop>, Option<H2CornError>, bool) {
    if apps.is_empty() {
        return (Vec::new(), None, false);
    }
    let mut starts = JoinSet::new();
    let (cancel, _) = watch::channel(false);
    let shutdown = call_on_loop(
        Arc::clone(shards.first().expect("primary shard exists")),
        move |py, _| {
            let signal = py
                .import("asyncio")?
                .call_method1("shield", (shutdown_trigger,))?;
            Ok(LoopAction::Future(signal.unbind()))
        },
    );
    let shutdown = async {
        tokio::select! {
            _ = shutdown => {},
            () = failure.notified() => {},
        }
    };
    tokio::pin!(shutdown);
    let mut stopped = false;
    let mut task_indices = Vec::with_capacity(apps.len());
    for (index, (shard, app)) in shards.iter().skip(1).cloned().zip(apps).enumerate() {
        let (owner_rx, mut start) =
            start_secondary_application(Arc::clone(&shard), app, Arc::clone(failure), config);
        let mut cancelled = cancel.subscribe();
        let fail = cancel.clone();
        let task = starts.spawn(async move {
            // Retain every delivered owner before awaiting startup so a peer
            // failure can still roll this runner back.
            let owner = match owner_rx.await {
                Ok(Ok(runner)) => Some(runner),
                Ok(Err(err)) => {
                    fail.send_replace(true);
                    return (index, shard, None, Err(H2CornError::from(err)));
                },
                Err(_) => {
                    fail.send_replace(true);
                    return (
                        index,
                        shard,
                        None,
                        Err(H2CornError::from(PyRuntimeError::new_err(
                            "secondary lifespan owner was not delivered",
                        ))),
                    );
                },
            };
            let result = tokio::select! {
                biased;
                _ = cancelled.wait_for(|value| *value) => {
                    drop(start);
                    return (index, shard, owner, Ok(()));
                }
                result = &mut start => result,
            };
            let result = match result {
                Ok(runner) => call_on_loop(Arc::clone(&shard), move |py, shard| {
                    install_prepared_application(py, runner.bind(py), &shard)?;
                    Ok(LoopAction::Complete)
                })
                .await
                .map(drop)
                .map_err(H2CornError::from),
                Err(error) => Err(H2CornError::from(error)),
            };
            if result.is_err() {
                fail.send_replace(true);
            }
            (index, shard, owner, result)
        });
        task_indices.push((task.id(), index));
    }

    // Retain every published owner even when a peer fails or stop wins.
    let mut outcomes = Vec::with_capacity(starts.len());
    while !starts.is_empty() {
        let joined = tokio::select! {
            joined = starts.join_next_with_id() => joined.expect("nonempty startup set"),
            () = &mut shutdown, if !stopped => {
                stopped = true;
                cancel.send_replace(true);
                continue;
            }
        };
        match joined {
            Ok((_, outcome)) => outcomes.push(outcome),
            Err(err) => {
                let Some(err) = unexpected_join_error(err) else {
                    continue;
                };
                let index = secondary_loop_index(&task_indices, &err);
                if let Some(shard) = shards.get(1..).and_then(|secondary| secondary.get(index)) {
                    outcomes.push((index, Arc::clone(shard), None, Err(err.into())));
                }
            },
        }
    }
    outcomes.sort_unstable_by_key(|(index, ..)| *index);

    let mut runners = Vec::with_capacity(outcomes.len());
    let mut startup_errors = Vec::new();
    for (index, shard, owner, outcome) in outcomes {
        if let Some(runner) = owner {
            // A published owner needs rollback even when its startup failed.
            runners.push(PreparedLoop {
                index,
                shard,
                runner,
            });
        } else if outcome.is_ok() {
            startup_errors.push(H2CornError::from(PyRuntimeError::new_err(
                "secondary lifespan completed startup without an owner",
            )));
            continue;
        }
        if let Err(err) = outcome {
            startup_errors.push(err);
        }
    }

    // Outcomes are already ordered by loop index, including startup failures.
    let mut startup_errors = startup_errors.into_iter();
    let first_startup_error = startup_errors.next();
    for err in startup_errors {
        crate::server::report_failure(
            shards.first().expect("primary shard exists").log_format,
            "secondary lifespan startup",
            Err(err),
        );
    }
    (runners, first_startup_error, stopped)
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "prepared owners transfer into shutdown tasks after all startup settlement completes"
)]
async fn stop_secondary_applications(
    runners: Vec<PreparedLoop>,
    shutdown_timeout: Option<f64>,
    log_format: crate::config::LogFormat,
) -> Option<H2CornError> {
    let mut settlements = JoinSet::new();
    for PreparedLoop {
        index,
        shard,
        runner,
    } in runners
    {
        settlements.spawn(async move {
            let settled = call_on_loop(Arc::clone(&shard), move |py, _| {
                let settle = runner.bind(py).call_method0("settle_startup")?;
                Ok(LoopAction::Coroutine(settle.unbind()))
            })
            .await;
            (index, shard, settled)
        });
    }
    let mut runners = Vec::new();
    let mut settlement_result = Ok(());
    while let Some(outcome) = settlements.join_next().await {
        match outcome {
            Ok((index, shard, Ok(runner))) => runners.push(PreparedLoop {
                index,
                shard,
                runner,
            }),
            Ok((_, _, Err(error))) => {
                record_shutdown_failure(
                    log_format,
                    &mut settlement_result,
                    "application startup settlement",
                    error.into(),
                );
            },
            Err(error) => {
                if let Some(error) = unexpected_join_error(error) {
                    record_shutdown_failure(
                        log_format,
                        &mut settlement_result,
                        "application startup settlement",
                        error.into(),
                    );
                }
            },
        }
    }
    let mut stops = JoinSet::new();
    let mut task_indices = Vec::with_capacity(runners.len());
    for PreparedLoop {
        index,
        shard,
        runner,
    } in runners
    {
        let task = stops.spawn(async move {
            let outcome = stop_secondary_application(shard, runner, shutdown_timeout).await;
            (index, outcome)
        });
        task_indices.push((task.id(), index));
    }

    let mut outcomes = Vec::with_capacity(stops.len());
    let mut errors = Vec::new();
    while let Some(joined) = stops.join_next_with_id().await {
        match joined {
            Ok((_, outcome)) => outcomes.push(outcome),
            Err(err) => {
                let Some(err) = unexpected_join_error(err) else {
                    continue;
                };
                let index = secondary_loop_index(&task_indices, &err);
                errors.push((index, err.into()));
            },
        }
    }
    outcomes.sort_unstable_by_key(|(index, _)| *index);
    for (index, outcome) in outcomes {
        if let Err(err) = outcome {
            errors.push((index, err));
        }
    }
    errors.sort_unstable_by_key(|(index, _)| *index);
    let mut errors = errors.into_iter().map(|(_, err)| err);
    let first = settlement_result.err().or_else(|| errors.next());
    for err in errors {
        crate::server::report_failure(log_format, "secondary lifespan shutdown", Err(err));
    }
    first
}

fn record_shutdown_failure(
    log_format: crate::config::LogFormat,
    result: &mut Result<(), H2CornError>,
    subject: &str,
    failure: H2CornError,
) {
    if result.is_ok() {
        *result = Err(failure);
    } else {
        crate::server::report_failure(log_format, subject, Err(failure));
    }
}

async fn notify_serve_result(
    main_shard: Shard,
    trigger: Py<PyAny>,
    result: Result<(), H2CornError>,
) -> Result<(), H2CornError> {
    call_on_loop(main_shard, move |py, _| {
        let result = result.into_pyresult();
        if let Err(notification_error) = trigger.bind(py).call1((result
            .as_ref()
            .err()
            .map(|error| error.clone_ref(py).into_value(py)),))
        {
            notification_error.write_unraisable(py, Some(trigger.bind(py)));
        }
        result.map(|()| LoopAction::Complete)
    })
    .await
    .map(drop)
    .map_err(H2CornError::from)
}

async fn cleanup_exceeded_deadline(pending: &Notify, settled: impl Future<Output = ()>) -> bool {
    let overrun = pending.notified();
    tokio::pin!(overrun);
    // An overrun precedes the final owner release, but can arrive between
    // the two polls in select. Inspect the same notification on settlement.
    tokio::select! {
        biased;
        () = &mut overrun => true,
        () = settled => overrun.as_mut().enable(),
    }
}

async fn run_serve_task(task: ServeTask) -> (Result<(), H2CornError>, Option<Arc<RuntimeLimits>>) {
    let ServeTask {
        app,
        fds,
        config,
        shutdown_trigger,
        startup_shutdown,
        mut ready_trigger,
        quiesce_fd,
        preparation_config,
        secondary_factories,
        drain_trigger,
        pending_trigger,
        shard_threads,
    } = task;
    let main_shard = app.main_shard();
    let log_format = config.log_format;
    let mut fds = Some(fds);
    // Bind secondary owners where startup runs, not via declare-then-reassign.
    // One consumer in two phases. notify_one stores a permit even if the
    // failure races the handoff from secondary startup to live acceptance.
    let failure = Arc::new(Notify::new());
    let (secondary_runners, startup_error, stopped) = start_secondary_applications(
        &app.shards,
        secondary_factories,
        preparation_config,
        startup_shutdown,
        &failure,
    )
    .await;
    let mut result = startup_error.map_or(Ok(()), Err);
    if result.is_err() {
        drop(fds.take());
        if let Some(trigger) = ready_trigger.take() {
            result = notify_serve_result(Arc::clone(&main_shard), trigger, result).await;
        }
    } else if stopped {
        drop(fds.take());
    }
    if result.is_ok() && !stopped {
        let pending = (pending_trigger.is_some() && config.timeout_graceful_shutdown.is_zero())
            .then(|| Arc::new(Notify::new()));
        result = serve_from_fds(
            Arc::clone(&app),
            fds.take()
                .expect("listener ownership is transferred exactly once"),
            config,
            Shutdown {
                trigger: shutdown_trigger,
                failure: &failure,
                overrun: pending.as_ref(),
            },
            ready_trigger,
            quiesce_fd,
        )
        .await;
        if let Some(trigger) = pending_trigger {
            // Publish an accept failure before cleanup can mask it. For zero
            // grace report an overrun only on outstanding Python work, never
            // on a native owner that is still dispatching cancellation.
            let report = if result.is_err() {
                true
            } else if let Some(pending) = pending {
                cleanup_exceeded_deadline(&pending, app.wait_for_scoped_owners()).await
            } else {
                false
            };
            if report {
                result = notify_serve_result(Arc::clone(&main_shard), trigger, result).await;
            }
        }
    }
    // Connection joins settle native ownership, but a hard-aborted H2 child
    // can still be mid-destruction, and dropping a request SlotFuture only
    // queues Task.cancel() on its Python loop. Wait until every scoped
    // AppRuntime owner is gone before lifespan shutdown or loop teardown;
    // applications may catch CancelledError and perform async cleanup before
    // acknowledging completion.
    app.wait_for_scoped_owners().await;
    crate::log::flush_log_sink();
    // Let embedded serve distinguish a drained request budget from pending
    // secondary lifespan cleanup, which can outlive its public timeout.
    // Preserve an earlier failure.
    if let Some(trigger) = drain_trigger {
        result = notify_serve_result(Arc::clone(&main_shard), trigger, result).await;
    }
    {
        let shutdown_error = stop_secondary_applications(
            secondary_runners,
            preparation_config.shutdown_timeout,
            log_format,
        )
        .await;
        if let Some(err) = shutdown_error {
            record_shutdown_failure(log_format, &mut result, "secondary lifespan shutdown", err);
        }
    }

    let mut releases = JoinSet::new();
    for shard in &app.shards {
        let shard = Arc::clone(shard);
        releases.spawn(async move {
            call_on_loop(shard, |py, shard| {
                shard.release_application(py);
                Ok(LoopAction::Complete)
            })
            .await
            .map(drop)
        });
    }
    while let Some(released) = releases.join_next().await {
        match released {
            Ok(Ok(())) => {},
            Ok(Err(error)) => {
                record_shutdown_failure(
                    log_format,
                    &mut result,
                    "loop application release",
                    error.into(),
                );
            },
            Err(error) => {
                if let Some(error) = unexpected_join_error(error) {
                    record_shutdown_failure(
                        log_format,
                        &mut result,
                        "loop application release",
                        error.into(),
                    );
                }
            },
        }
    }

    // Every connection, request, and secondary lifespan has drained. Drop
    // shard Arc copies before stopping their loop threads; retain Python
    // values for main-loop destruction.
    let loop_owned = match Arc::try_unwrap(app) {
        Ok(shared) => {
            let (limits, shards) = shared.into_teardown();
            drop(shards);
            limits
        },
        Err(app) => {
            let owners = Arc::strong_count(&app);
            record_shutdown_failure(
                log_format,
                &mut result,
                "server teardown",
                H2CornError::from(PyRuntimeError::new_err(format!(
                    "server teardown retained {owners} AppRuntime owners after draining"
                ))),
            );
            if let Err(err) = release_app(Arc::clone(&main_shard), app).await {
                record_shutdown_failure(log_format, &mut result, "application release", err);
            }
            None
        },
    };
    if !shard_threads.is_empty() {
        match spawn_blocking(move || {
            shard_threads
                .into_iter()
                .filter_map(|thread| thread.shutdown().err())
                .collect::<Vec<_>>()
        })
        .await
        {
            Ok(errors) => {
                for detail in errors {
                    report_shard_thread_panic(log_format, &detail);
                    record_shutdown_failure(
                        log_format,
                        &mut result,
                        "shard thread shutdown",
                        H2CornError::from(PyRuntimeError::new_err(format!(
                            "shard thread panicked: {detail}"
                        ))),
                    );
                }
            },
            Err(error) => {
                if let Some(error) = unexpected_join_error(error) {
                    record_shutdown_failure(
                        log_format,
                        &mut result,
                        "shard thread shutdown",
                        H2CornError::from(error),
                    );
                }
            },
        }
    }
    (result, loop_owned)
}

#[pyfunction]
#[pyo3(signature = (prepared_application, fds, config, shutdown_trigger, retire_trigger=None, ready_trigger=None, quiesce_fd=None, *, worker_max_requests=None, drain_trigger=None, pending_trigger=None))]
/// Adopt listener file descriptors and run one worker until shutdown.
///
/// Borrows every descriptor in `fds` and `quiesce_fd` for this synchronous call,
/// duplicating them before returning the awaitable. The caller retains and may
/// close the sources immediately after return; native duplicates are closed
/// when serving ends or startup fails.
///
/// Native settings and TLS are extracted once by `prepare_config` and
/// reused here. There is no path that reopens certificate files in a worker.
///
/// Args:
///     prepared_application: The primary loop's prepared app and source.
///     fds: Listener descriptors to borrow and duplicate.
///     config: The validated server configuration.
///     shutdown_trigger: Awaited to begin a graceful shutdown.
///     retire_trigger: Requests replacement at the worker request limit, before drain.
///     ready_trigger: Called with `None` when the worker accepts connections,
///         or a startup error before retained rollback.
///     quiesce_fd: Descriptor signalling quiesce; borrowed and duplicated on Unix.
///     worker_max_requests: Retirement budget including per-worker jitter.
///     drain_trigger: Called after requests release, before secondary lifespan shutdown.
///     pending_trigger: Called with a serving failure or `None` for zero-grace cleanup still pending.
///
/// Returns:
///     Completes when the worker has stopped serving.
///
/// Raises:
///     ValueError: If `fds` or `config` contains an invalid value,
///         `runtime_threads` differs from an earlier call in the same process,
///         or `loop_threads > 1` is requested on a custom event loop.
///     OSError: If duplicating or adopting a listener or quiesce descriptor
///         fails.
///     RuntimeError: If no asyncio event loop is running, loop-thread startup
///         fails, or the server task panics.
#[expect(
    clippy::significant_drop_tightening,
    reason = "startup owners transfer together into ServeTask, while each fallible exit releases them before detaching the loop"
)]
pub(crate) fn serve_fds<'py>(
    prepared_application: &Bound<'py, PyAny>,
    fds: Vec<PythonRawHandle>,
    config: &PreparedConfig,
    shutdown_trigger: Py<PyAny>,
    retire_trigger: Option<Py<PyAny>>,
    ready_trigger: Option<Py<PyAny>>,
    quiesce_fd: Option<PythonRawHandle>,
    worker_max_requests: Option<NonZeroU64>,
    drain_trigger: Option<Py<PyAny>>,
    pending_trigger: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let py = prepared_application.py();
    // Acquire RAII ownership before any fallible parsing/runtime setup. Every
    // early return and partial listener adoption now closes the remainder.
    let (fds, quiesce_fd) = own_serve_fds(fds, quiesce_fd).map_err(|error| match error {
        OwnFdsError::Structural(message) => PyValueError::new_err(message),
        OwnFdsError::Io(error) => PyOSError::new_err(error),
    })?;
    let startup_timeout = config.startup_timeout;
    let shutdown_timeout = config.shutdown_timeout;
    let config = Arc::clone(&config.server);
    py.detach(|| init_tokio_runtime(config.runtime_threads))
        .map_err(into_pyerr)?;

    let (main_shard, loop_factory) = ShardHandle::from_running_loop(py, config.log_format)?;
    let preparation = (|| {
        install_prepared_application(py, prepared_application, &main_shard)?;
        Ok::<_, PyErr>((
            prepared_application.getattr("secondary")?.unbind(),
            ApplicationPreparationConfig {
                required: prepared_application
                    .getattr("mode")?
                    .cast::<pyo3::types::PyString>()?
                    .to_str()?
                    == "on",
                startup_timeout,
                shutdown_timeout,
            },
        ))
    })();
    let (new_owner, preparation_config) = match preparation {
        Ok(preparation) => preparation,
        Err(error) => {
            main_shard.detach(py);
            return Err(error);
        },
    };
    let limits = RuntimeLimits::new(
        config.limit_concurrency,
        worker_max_requests.or(config.max_requests),
        &main_shard,
        retire_trigger,
    )
    .map(Arc::new);

    // Extra loop shards only run on free-threaded builds; on a GIL build the
    // loop_threads setting is a no-op (the GIL would serialize the loops
    // anyway), so it is silently capped to the single main loop.
    let gil_enabled = match pyo3_extra::types::runtime_gil_enabled(py) {
        Ok(enabled) => enabled,
        Err(err) => {
            main_shard.detach(py);
            return Err(err);
        },
    };
    let loop_count = match effective_loop_count(gil_enabled, config.loop_threads, loop_factory) {
        Ok(count) => count,
        Err(err) => {
            main_shard.detach(py);
            return Err(err);
        },
    };
    let shard_threads = if loop_count > 1 {
        match py.detach(|| {
            (1..loop_count)
                .map(|index| spawn_shard_thread(index, loop_factory, config.log_format))
                .collect::<PyResult<Vec<_>>>()
        }) {
            Ok(threads) => threads,
            Err(error) => {
                main_shard.detach(py);
                return Err(error);
            },
        }
    } else {
        Vec::new()
    };
    let secondary_factories = shard_threads
        .iter()
        .map(|_| new_owner.clone_ref(py))
        .collect::<Vec<_>>();
    let app: AppRuntimeHandle = Arc::new(AppRuntime::new(
        std::iter::once(Arc::clone(&main_shard))
            .chain(
                shard_threads
                    .iter()
                    .map(|thread| Arc::clone(thread.shard())),
            )
            .collect(),
        limits,
    ));

    // The Python side awaits this duck future; it resolves when the server
    // future completes (shutdown or fatal error).
    let server_done = match new_rust_future(py, &main_shard) {
        Ok(future) => future,
        Err(err) => {
            drop(app);
            py.detach(move || drop(shard_threads));
            main_shard.detach(py);
            return Err(err);
        },
    };
    // Normalize once at admission, including the owning-loop check. The pump
    // observes this future directly throughout startup and serving.
    let shutdown_trigger = match py.import("asyncio").and_then(|asyncio| {
        let kwargs = PyDict::new(py);
        kwargs.set_item("loop", main_shard.event_loop())?;
        asyncio.call_method("ensure_future", (shutdown_trigger,), Some(&kwargs))
    }) {
        Ok(trigger) => trigger.unbind(),
        Err(error) => {
            drop(app);
            py.detach(move || drop(shard_threads));
            main_shard.detach(py);
            return Err(error);
        },
    };
    let task = ServeTask {
        app,
        fds,
        config,
        startup_shutdown: shutdown_trigger.clone_ref(py),
        shutdown_trigger,
        ready_trigger,
        quiesce_fd,
        preparation_config,
        secondary_factories,
        drain_trigger,
        pending_trigger,
        shard_threads,
    };
    let resolve_fut = server_done.clone_ref(py);
    runtime().spawn(async move {
        // Complete the Python future only after the joined task has dropped
        // its native owners. Publishing from inside that task left a separate
        // panic observer holding a strong reference to the serving future.
        let (result, loop_owned) = match runtime().spawn(run_serve_task(task)).await {
            Ok(outcome) => outcome,
            Err(error) => {
                let Some(error) = unexpected_join_error(error) else {
                    return;
                };
                (
                    Err(PyRuntimeError::new_err(format!("server task panicked: {error}")).into()),
                    None,
                )
            },
        };
        // The pump can see Detach before the publisher finishes ringing.
        // Transfer its shard handle before completing the future, and drop
        // the handle on the Python loop. Windows notification may itself
        // enter Python, so the pump waits with the interpreter detached.
        let (release, publisher) = channel();
        main_shard.push(PumpEvent::Detach {
            fut: resolve_fut,
            payload: ResolvePayload::Simple(Box::new(move |py| {
                drop(py.detach(|| publisher.recv().ok()));
                drop(loop_owned);
                result.into_pyresult().map(|()| py.None())
            })),
        });
        if let Err(abandoned) = release.send(main_shard) {
            // The future was cancelled and the pump discarded the payload.
            // Do not defer the shard's last Python decrefs to another call.
            Python::attach(|_| drop(abandoned));
        }
    });
    Ok(server_done.into_bound(py).into_any())
}

/// Require a full collection before checking *either* survival or release.
/// CPython returns zero without collecting while another thread is collecting.
/// Add an unreachable control cycle so even a test expecting no garbage can
/// tell that its collection ran, independently of the object under test.
#[cfg(test)]
pub(crate) fn collect_cycles(py: Python<'_>) {
    let collect = py.import("gc").unwrap().getattr("collect").unwrap();
    for _ in 0..1000 {
        let control = pyo3::types::PyList::empty(py);
        control.append(&control).unwrap();
        drop(control);
        if collect.call0().unwrap().is_truthy().unwrap() {
            return;
        }
        py.detach(|| std::thread::sleep(Duration::from_millis(1)));
    }
    panic!("no full collection observed");
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};
    use std::process::Command;
    use std::sync::Barrier;

    use http::Method;

    use super::*;
    use crate::config::LogFormat;
    use crate::http::fast::{FastBody, FastHttpHandler};
    use crate::http::header_meta::RequestHeaderMeta;
    use crate::http::types::{
        BytesStr, HttpVersion, KnownRequestHeaderName, RequestHead, RequestHeaders, RequestTarget,
    };
    use crate::proxy_protocol::Cidr;
    use crate::pyloop::RequestApplication;

    #[tokio::test(flavor = "current_thread")]
    async fn overrun_before_final_settlement_is_not_lost_between_polls() {
        let pending = Notify::new();
        assert!(!cleanup_exceeded_deadline(&pending, async {}).await);
        let last_owner = async { pending.notify_one() };
        assert!(cleanup_exceeded_deadline(&pending, last_owner).await);
    }

    fn config_stub(py: Python<'_>) -> Bound<'_, PyAny> {
        let builtins = PyModule::import(py, "builtins").expect("builtins imports");
        let ty = builtins.getattr("type").expect("type builtin exists");
        let cls = ty
            .call1(("ConfigStub", PyTuple::empty(py), PyDict::new(py)))
            .expect("stub class is created");
        cls.call0().expect("stub config is instantiated")
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn timeout_admission_rejects_duration_beyond_monotonic_deadline_range() {
        Python::initialize();
        Python::attach(|py| {
            let seconds = 2.0_f64.powi(63);
            Duration::try_from_secs_f64(seconds).expect("duration itself is representable");
            let error = duration_from_seconds("timeout_read", seconds).unwrap_err();
            assert!(error.is_instance_of::<pyo3::exceptions::PyValueError>(py));
            assert_eq!(
                duration_from_seconds("timeout_read", 60.0).unwrap(),
                Duration::from_secs(60),
            );
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn runtime_gil_detection_matches_the_interpreter() {
        Python::initialize();
        Python::attach(|py| {
            let detected = pyo3_extra::types::runtime_gil_enabled(py).unwrap();
            let expected = std::cfg_select! {
                Py_GIL_DISABLED => py
                    .import("sys")
                    .unwrap()
                    .getattr("_is_gil_enabled")
                    .unwrap()
                    .call0()
                    .unwrap()
                    .extract::<bool>()
                    .unwrap(),
                _ => true,
            };
            assert_eq!(detected, expected);
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn concurrent_runtime_initialization_admits_one_worker_count() {
        if std::env::var_os("H2CORN_RUNTIME_INIT_RACE_CHILD").is_some() {
            Python::initialize();
            let start = Arc::new(Barrier::new(3));
            let threads = [1, 2].map(|worker_threads| {
                let start = Arc::clone(&start);
                std::thread::spawn(move || {
                    start.wait();
                    init_tokio_runtime(worker_threads)
                        .map(|()| worker_threads)
                        .map_err(|error| {
                            Python::attach(|py| {
                                let error = into_pyerr(error);
                                (
                                    error.is_instance_of::<PyValueError>(py),
                                    error.value(py).str().unwrap().to_string(),
                                )
                            })
                        })
                })
            });

            start.wait();
            let outcomes = threads.map(|thread| thread.join().unwrap());
            let mut admitted = outcomes.iter().filter_map(|outcome| outcome.as_ref().ok());
            let admitted_threads = *admitted.next().expect("one runtime initializer succeeds");
            assert!(
                admitted.next().is_none(),
                "both concurrent runtime initializers succeeded: {outcomes:?}"
            );
            let rejected_threads = if admitted_threads == 1 { 2 } else { 1 };
            let rejection = outcomes
                .iter()
                .find_map(|outcome| outcome.as_ref().err())
                .expect("one runtime initializer receives a mismatch");
            assert!(
                rejection.0,
                "runtime thread mismatch must stay a ValueError"
            );
            assert_eq!(
                rejection.1,
                format!(
                    "runtime_threads is process-global and was already initialized with \
                     {admitted_threads}; cannot change it to {rejected_threads}"
                )
            );
            assert_eq!(runtime().metrics().num_workers(), admitted_threads);
            return;
        }

        let test_name = std::thread::current().name().unwrap().to_owned();
        for attempt in 0..32 {
            let output = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg(&test_name)
                .arg("--nocapture")
                .env("H2CORN_RUNTIME_INIT_RACE_CHILD", "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "runtime initialization race attempt {attempt} failed:\n{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    fn unsupported_custom_multiloop_is_rejected_and_gil_builds_stay_single_loop() {
        effective_loop_count(false, 4, SecondaryLoopFactory::Custom).unwrap_err();
        assert_eq!(
            effective_loop_count(true, 4, SecondaryLoopFactory::Asyncio).unwrap(),
            1
        );
        assert_eq!(
            effective_loop_count(false, 4, SecondaryLoopFactory::Uvloop).unwrap(),
            4
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn shutdown_failure_becomes_primary_only_without_an_existing_error() {
        Python::initialize();
        Python::attach(|py| {
            let mut result = Ok(());
            record_shutdown_failure(
                crate::config::LogFormat::Text,
                &mut result,
                "test cleanup",
                H2CornError::from(PyRuntimeError::new_err("cleanup failed")),
            );
            let error = result.into_pyresult().unwrap_err();
            assert!(error.is_instance_of::<PyRuntimeError>(py));
            assert_eq!(
                error.value(py).str().unwrap().to_string_lossy(),
                "cleanup failed"
            );

            let mut result = Err(H2CornError::from(PyRuntimeError::new_err("serving failed")));
            record_shutdown_failure(
                crate::config::LogFormat::Text,
                &mut result,
                "test cleanup",
                H2CornError::from(PyRuntimeError::new_err("cleanup failed")),
            );
            let error = result.unwrap_err();
            assert!(error.to_string().contains("serving failed"));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn prepared_application_installs_the_matching_callable_and_state() {
        Python::initialize();
        Python::attach(|py| {
            let original = config_stub(py).unbind();
            let state = PyDict::new(py);
            state.set_item("ready", true).unwrap();
            let prepared = config_stub(py);
            prepared.setattr("app", original.bind(py)).unwrap();
            prepared.setattr("state", state).unwrap();
            prepared.setattr("notify_drain", py.None()).unwrap();
            prepared.setattr("static_responses", py.None()).unwrap();
            prepared.setattr("fast_handler", py.None()).unwrap();
            let shard = ShardHandle::test_stub(py);

            install_prepared_application(py, &prepared, &shard).unwrap();
            let RequestApplication::Asgi { app, state } = shard
                .application_for_request(py, Some(FastBody::Buffered(&[])))
                .unwrap()
            else {
                panic!("no handler installed")
            };
            assert!(app.bind(py).is(original.bind(py)));
            assert!(
                state
                    .unwrap()
                    .get_item("ready")
                    .unwrap()
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            drop(shard);
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn release_application_drops_fast_handler_while_shard_survives() {
        Python::initialize();
        Python::attach(|py| {
            let shard = ShardHandle::test_stub(py);
            let weak = {
                let task = py.eval(c"lambda: None", None, None).unwrap();
                let handler = FastHttpHandler::test_handler(&task);
                // A cycle must stay live while installed, then become collectible.
                task.setattr("handler", &handler).unwrap();
                let prepared = config_stub(py);
                prepared.setattr("app", py.None()).unwrap();
                prepared.setattr("state", py.None()).unwrap();
                prepared.setattr("notify_drain", py.None()).unwrap();
                prepared.setattr("static_responses", py.None()).unwrap();
                prepared.setattr("fast_handler", handler).unwrap();
                install_prepared_application(py, &prepared, &shard).unwrap();
                pyo3::types::PyWeakrefReference::new(&task).unwrap()
            };
            collect_cycles(py);
            assert!(weak.upgrade().is_some());
            let RequestApplication::Fast(request, _) = shard
                .application_for_request(py, Some(FastBody::Buffered(&[])))
                .unwrap()
            else {
                panic!("expected a fast handler")
            };
            shard.release_application(py);
            assert!(
                shard
                    .application_for_request(py, Some(FastBody::Buffered(&[])))
                    .is_err()
            );
            collect_cycles(py);
            assert!(weak.upgrade().is_some());
            drop(request);
            collect_cycles(py);
            assert!(weak.upgrade().is_none());
            // The loop released its Python owners before the last shard.
            drop(shard);
        });
    }

    fn set_core_options(config: &Bound<'_, PyAny>, py: Python<'_>) {
        config.setattr("bind", ("127.0.0.9:48123",)).unwrap();
        config.setattr("backlog", 1024).unwrap();
        config.setattr("grpc", true).unwrap();
        config.setattr("max_requests", 41).unwrap();
        config.setattr("max_requests_jitter", 7).unwrap();
        config
            .setattr("timeout_worker_healthcheck", py.None())
            .unwrap();
        config.setattr("access_log", false).unwrap();
        config.setattr("log_format", "json").unwrap();
        config.setattr("root_path", "/api").unwrap();
        config.setattr("stripped_prefix", "/edge").unwrap();
        config.setattr("limit_request_body_size", 987_654).unwrap();
        config.setattr("runtime_threads", 7).unwrap();
        config.setattr("loop_threads", 1).unwrap();
    }

    fn set_http_options(config: &Bound<'_, PyAny>) {
        config.setattr("http1", false).unwrap();
        config.setattr("limit_request_head_size", 8_193).unwrap();
        config.setattr("limit_request_line_size", 4_097).unwrap();
        config.setattr("limit_request_fields", 17).unwrap();
        config.setattr("limit_request_field_size", 211).unwrap();
        config.setattr("h2_extended_connect", false).unwrap();
        config.setattr("h2_max_concurrent_streams", 321).unwrap();
        config.setattr("h2_max_header_list_size", 65_432).unwrap();
        config.setattr("h2_max_header_block_size", 76_543).unwrap();
        config
            .setattr("h2_max_inbound_frame_size", 0x0001_0000)
            .unwrap();
        config
            .setattr("h2_initial_stream_window_size", 0x0008_0000)
            .unwrap();
        config
            .setattr("h2_initial_connection_window_size", 0x0010_0000)
            .unwrap();
    }

    fn set_timeout_and_limit_options(config: &Bound<'_, PyAny>) {
        config.setattr("timeout_handshake", 1.25).unwrap();
        config.setattr("timeout_graceful_shutdown", 12.5).unwrap();
        config.setattr("timeout_keep_alive", 2.5).unwrap();
        config.setattr("timeout_request_header", 4.5).unwrap();
        config.setattr("timeout_request_body_idle", 5.5).unwrap();
        config.setattr("timeout_response_stall", 6.0).unwrap();
        config.setattr("timeout_h2_write", 7.0).unwrap();
        config.setattr("timeout_lifespan_startup", 6.5).unwrap();
        config.setattr("timeout_lifespan_shutdown", 8.5).unwrap();
        config.setattr("limit_concurrency", 23).unwrap();
        config.setattr("limit_connections", 29).unwrap();
    }

    fn set_websocket_and_proxy_options(config: &Bound<'_, PyAny>, py: Python<'_>) {
        config
            .setattr("websocket_max_message_size", 54_321)
            .unwrap();
        config
            .setattr("websocket_per_message_deflate", false)
            .unwrap();
        config.setattr("websocket_ping_interval", 9.5).unwrap();
        config.setattr("timeout_websocket_ping", 11.5).unwrap();
        config.setattr("proxy_headers", true).unwrap();
        config
            .setattr("trusted_peers", ("127.0.0.1", "10.0.0.0/8", "unix"))
            .unwrap();
        config
            .setattr(
                "forwarded_fields",
                ("for", "proto", "host", "port", "prefix"),
            )
            .unwrap();
        config.setattr("proxy_protocol", "v2").unwrap();
        config.setattr("certfile", py.None()).unwrap();
        config.setattr("keyfile", py.None()).unwrap();
        config.setattr("cafile", py.None()).unwrap();
        config.setattr("client_cert_mode", "none").unwrap();
        config.setattr("server_header", "on").unwrap();
        config.setattr("date_header", false).unwrap();
        config
            .setattr("response_headers", ("x-demo: 1", "x-extra: 2"))
            .unwrap();
    }

    fn assert_core_config(extracted: &ServerConfig) {
        match &extracted.binds[..] {
            [BindTarget::Tcp { host, port }] => {
                assert_eq!(host.as_ref(), "127.0.0.9");
                assert_eq!(*port, 48_123);
            },
            _ => panic!("expected one TCP bind"),
        }
        assert!(!extracted.access_log);
        assert_eq!(extracted.log_format, LogFormat::Json);
        assert_eq!(extracted.root_path.as_ref(), "/edge/api");
        assert_eq!(extracted.stripped_prefix_len, "/edge".len());
        assert_eq!(
            extracted
                .request_policies
                .default_policy()
                .limit_request_body_size
                .map(NonZeroU64::get),
            Some(987_654)
        );
        assert_eq!(extracted.max_requests.map(NonZeroU64::get), Some(41));
        assert_eq!(extracted.runtime_threads, 7);
    }

    fn assert_http_config(extracted: &ServerConfig) {
        assert!(!extracted.http1.enabled);
        assert_eq!(
            extracted
                .http1
                .limit_request_head_size
                .map(NonZeroUsize::get),
            Some(8_193),
        );
        assert_eq!(
            extracted
                .http1
                .limit_request_line_size
                .map(NonZeroUsize::get),
            Some(4_097),
        );
        assert_eq!(
            extracted.limit_request_fields.map(NonZeroUsize::get),
            Some(17)
        );
        assert_eq!(
            extracted
                .http1
                .limit_request_field_size
                .map(NonZeroUsize::get),
            Some(211),
        );
        assert!(!extracted.http2.extended_connect);
        assert_eq!(extracted.http2.max_concurrent_streams.get(), 321);
        assert_eq!(
            extracted.http2.max_header_list_size.map(NonZeroUsize::get),
            Some(65_432),
        );
        assert_eq!(
            extracted.http2.max_header_block_size.map(NonZeroUsize::get),
            Some(76_543),
        );
        assert_eq!(extracted.http2.max_inbound_frame_size.get(), 0x0001_0000);
        assert_eq!(extracted.http2.initial_stream_window().get(), 0x0008_0000);
        assert_eq!(
            extracted.http2.initial_connection_window_size.get(),
            0x0010_0000
        );
    }

    fn assert_timeout_and_limit_config(extracted: &ServerConfig) {
        assert_eq!(
            extracted.timeout_handshake,
            Some(Duration::from_secs_f64(1.25))
        );
        assert_eq!(
            extracted.timeout_graceful_shutdown,
            Duration::from_secs_f64(12.5),
        );
        assert_eq!(
            extracted.timeout_keep_alive,
            Some(Duration::from_secs_f64(2.5))
        );
        assert_eq!(
            extracted.timeout_request_header,
            Some(Duration::from_secs_f64(4.5))
        );
        assert_eq!(
            extracted
                .request_policies
                .default_policy()
                .timeout_request_body_idle,
            Some(Duration::from_secs_f64(5.5))
        );
        assert_eq!(
            extracted
                .request_policies
                .default_policy()
                .timeout_response_stall,
            Some(Duration::from_secs_f64(6.0))
        );
        assert_eq!(extracted.http2.timeout_write, Some(Duration::from_secs(7)));
        assert_eq!(extracted.limit_concurrency.map(NonZeroUsize::get), Some(23));
        assert_eq!(extracted.limit_connections.map(NonZeroUsize::get), Some(29));
    }

    fn assert_websocket_and_proxy_config(extracted: &ServerConfig) {
        assert_eq!(
            extracted.websocket.max_message_size.map(NonZeroUsize::get),
            Some(54_321),
        );
        assert!(!extracted.websocket.per_message_deflate);
        let keep_alive = extracted
            .websocket
            .keep_alive
            .as_ref()
            .expect("ping interval 9.5 enables keepalive");
        assert_eq!(keep_alive.interval, Duration::from_secs_f64(9.5));
        assert_eq!(keep_alive.timeout, Some(Duration::from_secs_f64(11.5)));
        assert!(extracted.proxy.trust_headers);
        assert_eq!(
            extracted.proxy.forwarded_fields,
            ForwardedFields::FOR
                | ForwardedFields::PROTO
                | ForwardedFields::HOST
                | ForwardedFields::PORT
                | ForwardedFields::PREFIX,
        );
        assert_eq!(extracted.proxy.protocol, ProxyProtocolMode::V2);
        assert_eq!(extracted.proxy.trusted_peers.len(), 3);
        assert_eq!(
            extracted.response_headers.server_header.as_deref(),
            Some(config::SERVER_NAME.as_bytes())
        );
        assert!(!extracted.response_headers.date_header);
        assert_eq!(extracted.response_headers.extra_headers.len(), 2);
        assert!(matches!(
            extracted.proxy.trusted_peers[0],
            TrustedPeer::Ip(IpAddr::V4(Ipv4Addr::LOCALHOST))
        ));
        assert!(matches!(
            extracted.proxy.trusted_peers[1],
            TrustedPeer::Cidr(Cidr::V4 {
                network: 0x0A00_0000,
                mask: 0xFF00_0000,
            })
        ));
        assert!(matches!(
            extracted.proxy.trusted_peers[2],
            TrustedPeer::Unix
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn extract_server_config_matches_public_configuration() {
        Python::initialize();
        Python::attach(|py| {
            let config = config_stub(py);
            set_core_options(&config, py);
            set_http_options(&config);
            set_timeout_and_limit_options(&config);
            set_websocket_and_proxy_options(&config, py);
            let policy = config_stub(py);
            policy.setattr("path", "/example.Chat/*").unwrap();
            policy.setattr("limit_request_body_size", 123_456).unwrap();
            policy.setattr("timeout_request_body_idle", 1.25).unwrap();
            policy.setattr("timeout_response_stall", 2.5).unwrap();
            // The public classes call into `h2corn._lib` while validating.
            // Serve it from this test binary so the check exercises this
            // build, not whichever extension the interpreter could import.
            py.import("sys")
                .and_then(|sys| sys.getattr("modules"))
                .and_then(|modules| {
                    modules.set_item(
                        "h2corn._lib",
                        pyo3::wrap_pymodule!(crate::init_lib_module)(py),
                    )
                })
                .expect("in-process extension module is registered");
            let module = py.import("h2corn").expect("public h2corn package imports");
            let policy = module
                .getattr("RequestPolicy")
                .unwrap()
                .call(
                    (),
                    Some(
                        policy
                            .getattr("__dict__")
                            .unwrap()
                            .cast::<PyDict>()
                            .unwrap(),
                    ),
                )
                .expect("public request policy accepts the configuration");
            config
                .setattr("request_policies", PyTuple::new(py, [policy]).unwrap())
                .unwrap();
            let config = module
                .getattr("Config")
                .unwrap()
                .call(
                    (),
                    Some(
                        config
                            .getattr("__dict__")
                            .unwrap()
                            .cast::<PyDict>()
                            .unwrap(),
                    ),
                )
                .expect("public configuration accepts the native options");

            let extracted = PyConfig(&config)
                .server_config(None)
                .expect("config extraction succeeds");

            assert_core_config(&extracted);
            assert_http_config(&extracted);
            assert_timeout_and_limit_config(&extracted);
            assert_websocket_and_proxy_config(&extracted);
            let mut request = RequestHead {
                http_version: HttpVersion::Http2,
                method: Method::POST,
                target: RequestTarget::normal(
                    BytesStr::from_static("https"),
                    BytesStr::from_static("/example.Chat/Converse"),
                ),
                headers: RequestHeaders::default(),
                header_meta: RequestHeaderMeta::default(),
            };
            request.header_meta.observe_known_header_slice(
                KnownRequestHeaderName::ContentType,
                b"application/grpc",
                0,
                false,
            );
            let policy = extracted
                .request_policies
                .resolve(&request)
                .expect("Config.grpc enables native gRPC admission");
            assert_eq!(
                policy.limit_request_body_size.map(NonZeroU64::get),
                Some(123_456)
            );
            assert_eq!(
                policy.timeout_request_body_idle,
                Some(Duration::from_secs_f64(1.25))
            );
            assert_eq!(
                policy.timeout_response_stall,
                Some(Duration::from_secs_f64(2.5))
            );
        });
    }

    #[test]
    fn bracketed_unix_is_a_tcp_host_not_a_socket_path() {
        assert!(matches!(
            parse_bind_target("[unix]:0").unwrap(),
            BindTarget::Tcp { host, port: 0 } if host.as_ref() == "unix"
        ));
        assert!(matches!(
            parse_bind_target("unix:0").unwrap(),
            BindTarget::Unix { path } if path.as_ref() == "0"
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn parse_bind_target_rejects_empty_unix_path_and_negative_fd() {
        Python::initialize();
        Python::attach(|_| {
            parse_bind_target("unix:").unwrap_err();
            parse_bind_target("fd://-1").unwrap_err();
            parse_bind_target(":8080").unwrap_err();
        });
    }
}
