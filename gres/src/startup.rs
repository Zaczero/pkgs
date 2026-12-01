//! Establish one physical session from an ordered endpoint list; never retry SQL on a replacement session.
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs as _};
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pyo3::prelude::*;
use rand::seq::SliceRandom as _;

use crate::failure::Failure;
use crate::query;
use crate::session::Session;
use crate::transport::Destination;
use crate::wire::Observation;

/// Logical hostname, optional numeric connect address, and port. TLS verifies the hostname.
pub(crate) type Endpoint = (String, Option<String>, u16);

/// Immutable wire startup packet shared by all physical connections of an open resource.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Parameters {
    pub(crate) user: String,
    pub(crate) database: String,
    pub(crate) packet: Vec<u8>,
    /// Oldest protocol minor version accepted from `NegotiateProtocolVersion`.
    pub(crate) min_minor: u16,
}
#[pymethods]
impl Parameters {
    #[new]
    fn new(
        user: String,
        database: String,
        app: &str,
        options: &str,
        encoding: &str,
        mut settings: std::collections::BTreeMap<String, String>,
        protocol: (u16, u16),
    ) -> PyResult<Self> {
        let invalid = |message| Failure::Input(message).python(false, false);
        let (min_minor, max_minor) = protocol;
        if !utf8_name(encoding) {
            return Err(invalid("Gres requires UTF8 client_encoding"));
        }
        let override_app = settings.remove("application_name");
        let app = override_app.as_deref().unwrap_or(app);
        let mut options_value = String::from("-c DateStyle=ISO -c IntervalStyle=postgres");
        if !options.is_empty() {
            options_value.push(' ');
            options_value.push_str(options);
        }
        // Major version 3 in the high 16 bits; the minor version the caller allows.
        let version = ((3_u32 << 16) | u32::from(max_minor)).to_be_bytes();
        let mut fields: Vec<&[u8]> = vec![&version];
        for (key, value) in [
            ("user", user.as_str()),
            ("database", database.as_str()),
            ("options", options_value.as_str()),
            ("application_name", app),
            ("client_encoding", "UTF8"),
        ] {
            if value.as_bytes().contains(&0) {
                return Err(invalid("startup setting contains NUL"));
            }
            fields.extend([key.as_bytes(), b"\0", value.as_bytes(), b"\0"]);
        }
        for (key, value) in &settings {
            if key.is_empty() || key.as_bytes().contains(&0) || value.as_bytes().contains(&0) {
                return Err(invalid(
                    "server_settings requires nonempty names and NUL-free names and values",
                ));
            }
            if matches!(
                key.as_str(),
                "options" | "user" | "database" | "replication"
            ) || key.starts_with("_pq_.")
            {
                return Err(invalid(
                    "server_settings must contain session parameters, not protocol fields",
                ));
            }
            if key.eq_ignore_ascii_case("client_encoding") {
                if !utf8_name(value) {
                    return Err(invalid("Gres requires UTF8 client_encoding"));
                }
                continue;
            }
            fields.extend([key.as_bytes(), b"\0", value.as_bytes(), b"\0"]);
        }
        fields.push(b"\0");
        let packet = crate::wire::packet(None, &fields).map_err(|e| e.python(false, false))?;
        Ok(Self {
            user,
            database,
            packet,
            min_minor,
        })
    }
}
const fn utf8_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("UTF8")
        || name.eq_ignore_ascii_case("UTF-8")
        || name.eq_ignore_ascii_case("UNICODE")
}

/// Candidate order and eligibility are immutable for all physical connections of an open pool.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Route {
    pub(crate) tcp: crate::transport::TcpOptions,
    endpoints: Vec<Endpoint>,
    attrs: String,
    random: bool,
    timeout: Option<Duration>,
}
#[pymethods]
impl Route {
    #[new]
    fn new(
        endpoints: Vec<Endpoint>,
        attrs: String,
        random: bool,
        connect_timeout: Option<f64>,
        tcp: &crate::transport::TcpOptions,
    ) -> PyResult<Self> {
        let timeout = connect_timeout
            .map(Duration::try_from_secs_f64)
            .transpose()
            .map_err(|_| Failure::Input("invalid connect_timeout").python(false, false))?;
        Ok(Self {
            tcp: *tcp,
            endpoints,
            attrs,
            random,
            timeout,
        })
    }
}
pub(crate) struct Startup {
    pub(crate) route: Py<Route>,
    pub(crate) tls: Option<Py<crate::tls::Tls>>,
    pub(crate) parameters: Py<Parameters>,
    pub(crate) oauth_pinned: std::sync::atomic::AtomicBool,
    pub(crate) oauth_token: Option<zeroize::Zeroizing<String>>,
    pub(crate) password: Option<crate::auth::PasswordSource>,
    pub(crate) binding: String,
    pub(crate) krbsrvname: String,
    pub(crate) require_auth: crate::auth::Permitted,
    pub(crate) credentials: crate::provider::Credentials,
}
impl Startup {
    /// A bearer exchange or its discovery deadline must not advance the host-selection loop.
    pub(crate) fn pin_oauth(&self) {
        self.oauth_pinned
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
    fn retryable(&self, error: &Failure) -> bool {
        !self.oauth_pinned.load(std::sync::atomic::Ordering::Relaxed) && retryable(error)
    }

    /// Drop paths, settings and secrets; keep any abandoned work charged until physical retirement.
    pub(crate) fn into_drain(self) -> impl Future<Output = ()> + 'static {
        self.credentials.drain()
    }

    pub(crate) async fn open(&self, observation: &Arc<Observation>) -> Result<Session, Failure> {
        let route = self.route.get();
        let first = if route.attrs == "prefer-standby" {
            "standby"
        } else {
            route.attrs.as_str()
        };
        let passes =
            std::iter::once(first).chain((route.attrs == "prefer-standby").then_some("any"));
        let order = route.random.then(|| {
            let mut indices: Vec<_> = (0..route.endpoints.len()).collect();
            indices.shuffle(&mut rand::rng());
            indices
        });
        let mut last = None;
        for attrs in passes {
            for i in 0..route.endpoints.len() {
                let index = order.as_ref().map_or(i, |indices| {
                    *indices.get(i).expect("shuffled endpoint permutation")
                });
                let endpoint = route
                    .endpoints
                    .get(index)
                    .expect("index from endpoint range");
                let work = self.try_host(endpoint, attrs, observation);
                let result = if let Some(t) = route.timeout {
                    tokio::time::timeout(t, work)
                        .await
                        .unwrap_or(Err(Failure::ConnectTimeout))
                } else {
                    work.await
                };
                match result {
                    Ok(session) => return Ok(session),
                    Err(e) if self.retryable(&e) => {
                        last = Some(e);
                    },
                    Err(e) => return Err(e),
                }
            }
        }
        Err(last.unwrap_or(Failure::Input("no PostgreSQL endpoints")))
    }
    /// One host's timeout covers DNS, all resolved addresses, authentication and eligibility.
    async fn try_host(
        &self,
        (host, address, port): &Endpoint,
        attrs: &str,
        observation: &Arc<Observation>,
    ) -> Result<Session, Failure> {
        #[cfg(unix)]
        if address.is_none()
            && (std::path::Path::new(host).is_absolute()
                || (cfg!(target_os = "linux") && host.starts_with('@')))
        {
            let dir = host
                .strip_prefix('@')
                .map_or_else(|| PathBuf::from(host), |s| PathBuf::from(format!("\0{s}")));
            return self
                .candidate(
                    Destination::Unix {
                        path: dir.join(format!(".s.PGSQL.{port}")),
                        host,
                        port: *port,
                    },
                    attrs,
                    observation,
                )
                .await;
        }
        let name = address.as_deref().unwrap_or(host);
        if let Ok(ip) = name.parse::<IpAddr>() {
            return self
                .candidate(
                    Destination::Tcp {
                        host,
                        addr: SocketAddr::new(ip, *port),
                    },
                    attrs,
                    observation,
                )
                .await;
        }
        let name = name.to_owned();
        let port = *port;
        // getaddrinfo can outlive cancellation just like a credential-file read.
        let mut resolved = self
            .credentials
            .blocking(move || Ok((name.as_str(), port).to_socket_addrs()?.collect::<Vec<_>>()))
            .await?;
        if self.route.get().random {
            resolved.shuffle(&mut rand::rng());
        }
        self.try_addresses(host, resolved.into_iter(), attrs, observation)
            .await
    }
    async fn try_addresses(
        &self,
        host: &str,
        resolved: impl Iterator<Item = SocketAddr>,
        attrs: &str,
        observation: &Arc<Observation>,
    ) -> Result<Session, Failure> {
        let mut last = None;
        for addr in resolved {
            match self
                .candidate(Destination::Tcp { host, addr }, attrs, observation)
                .await
            {
                Ok(session) => return Ok(session),
                Err(e) if self.retryable(&e) => last = Some(e),
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or_else(|| io::Error::other("host resolved to no addresses").into()))
    }
    async fn candidate(
        &self,
        destination: Destination<'_>,
        attrs: &str,
        observation: &Arc<Observation>,
    ) -> Result<Session, Failure> {
        let mut session = Session::open(self, destination, Arc::clone(observation)).await?;
        let rows = query::catalog(&mut session.wire, "SELECT pg_catalog.current_setting('extra_float_digits'), pg_catalog.current_setting('in_hot_standby'), pg_catalog.current_setting('default_transaction_read_only'), pg_catalog.current_setting('DateStyle'), pg_catalog.current_setting('IntervalStyle'), pg_catalog.current_setting('client_encoding')", &[],false).await?;
        let [row] = rows.as_slice() else {
            return Err(Failure::Protocol("invalid session baseline response"));
        };
        let [
            Some(digits),
            Some(recovery),
            Some(readonly),
            Some(dates),
            Some(intervals),
            Some(encoding),
        ] = row.as_slice()
        else {
            return Err(Failure::Protocol("missing session baseline fields"));
        };
        for (key, value) in [
            ("client_encoding", encoding),
            ("DateStyle", dates),
            ("IntervalStyle", intervals),
        ] {
            crate::wire::check_format(key.as_bytes(), value.as_bytes())?;
        }
        if !digits.parse::<i32>().is_ok_and(|n| n > 0) {
            return Err(Failure::Input("Gres requires positive extra_float_digits"));
        }
        if attrs != "any" {
            let standby = match recovery.as_str() {
                "on" => true,
                "off" => false,
                _ => return Err(Failure::Protocol("invalid recovery state")),
            };
            let readonly = match readonly.as_str() {
                "on" => true,
                "off" => false,
                _ => return Err(Failure::Protocol("invalid transaction read-only setting")),
            };
            let matches = match attrs {
                "primary" => !standby,
                "standby" => standby,
                "read-only" => standby || readonly,
                "read-write" => !standby && !readonly,
                _ => return Err(Failure::Input("unknown target_session_attrs")),
            };
            if !matches {
                // This endpoint authenticated successfully. Start a new, independent
                // exchange for the requested role; no provider result crosses endpoints.
                self.oauth_pinned
                    .store(false, std::sync::atomic::Ordering::Relaxed);
                return Err(
                    io::Error::other("endpoint does not satisfy target_session_attrs").into(),
                );
            }
        }
        Ok(session)
    }
}

/// Do not try another backend after an authentication rejection or a protocol violation.
fn retryable(e: &Failure) -> bool {
    matches!(e, Failure::Io(_) | Failure::ConnectTimeout)
        || matches!(e, Failure::Server{code,..} if matches!(code.as_str(), "57P03" | "53300"))
}
