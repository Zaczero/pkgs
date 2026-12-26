//! Apply the same TCP liveness policy to each new data or cancellation socket.
use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;

use pyo3::prelude::*;
use socket2::{SockRef, TcpKeepalive};
use tokio::net::TcpStream;

use crate::failure::Failure;

/// Keepalive and user-timeout policy parsed from libpq's connection parameters.
///
/// libpq reserves zero in `keepalives_idle`, `keepalives_interval`, `keepalives_count` and
/// `tcp_user_timeout` for "use the operating system default". The constructor translates that
/// marker once, so `None` means the socket option is left untouched.
#[pyclass(frozen, module = "gres._lib")]
#[derive(Clone, Copy)]
pub(crate) struct TcpOptions {
    enabled: bool,
    idle_secs: Option<NonZeroU32>,
    interval_secs: Option<NonZeroU32>,
    count: Option<NonZeroU32>,
    user_timeout_ms: Option<NonZeroU32>,
}
#[pymethods]
impl TcpOptions {
    /// Takes seconds for `idle` and `interval` and milliseconds for `user_timeout`; zero selects
    /// the system default for each.
    #[new]
    const fn new(enabled: bool, idle: u32, interval: u32, count: u32, user_timeout: u32) -> Self {
        Self {
            enabled,
            idle_secs: NonZeroU32::new(idle),
            interval_secs: NonZeroU32::new(interval),
            count: NonZeroU32::new(count),
            user_timeout_ms: NonZeroU32::new(user_timeout),
        }
    }
}
impl TcpOptions {
    pub(super) async fn connect(self, addr: SocketAddr) -> Result<TcpStream, Failure> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let socket = SockRef::from(&stream);
        if self.enabled
            && (self.idle_secs.is_some() || self.interval_secs.is_some() || self.count.is_some())
        {
            let mut config = TcpKeepalive::new();
            if let Some(idle) = self.idle_secs {
                config = config.with_time(Duration::from_secs(NonZeroU64::from(idle).get()));
            }
            if let Some(interval) = self.interval_secs {
                config =
                    config.with_interval(Duration::from_secs(NonZeroU64::from(interval).get()));
            }
            if let Some(count) = self.count {
                config = config.with_retries(count.get());
            }
            socket
                .set_tcp_keepalive(&config)
                .map_err(|_| Failure::Input("operating system rejected TCP keepalive settings"))?;
        } else {
            socket.set_keepalive(self.enabled)?;
        }
        #[cfg(target_os = "linux")]
        if let Some(ms) = self.user_timeout_ms {
            socket
                .set_tcp_user_timeout(Some(Duration::from_millis(NonZeroU64::from(ms).get())))
                .map_err(|_| Failure::Input("operating system rejected tcp_user_timeout"))?;
        }
        #[cfg(not(target_os = "linux"))]
        if self.user_timeout_ms.is_some() {
            return Err(Failure::Input(
                "tcp_user_timeout is not supported on this platform",
            ));
        }
        Ok(stream)
    }
}
