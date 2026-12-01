//! Apply the same TCP liveness policy to each new data or cancellation socket.
use std::net::SocketAddr;
use std::time::Duration;

use pyo3::prelude::*;
use socket2::{SockRef, TcpKeepalive};
use tokio::net::TcpStream;

use crate::failure::Failure;

#[pyclass(frozen, module = "gres._lib")]
#[derive(Clone, Copy)]
pub(crate) struct TcpOptions {
    enabled: bool,
    idle: u32,
    interval: u32,
    count: u32,
    user_timeout: u32,
}
#[pymethods]
impl TcpOptions {
    #[new]
    const fn new(enabled: bool, idle: u32, interval: u32, count: u32, user_timeout: u32) -> Self {
        Self {
            enabled,
            idle,
            interval,
            count,
            user_timeout,
        }
    }
}
impl TcpOptions {
    pub(super) async fn connect(self, addr: SocketAddr) -> Result<TcpStream, Failure> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let socket = SockRef::from(&stream);
        if self.enabled && (self.idle != 0 || self.interval != 0 || self.count != 0) {
            let mut config = TcpKeepalive::new();
            if self.idle != 0 {
                config = config.with_time(Duration::from_secs(u64::from(self.idle)));
            }
            if self.interval != 0 {
                config = config.with_interval(Duration::from_secs(u64::from(self.interval)));
            }
            if self.count != 0 {
                config = config.with_retries(self.count);
            }
            socket
                .set_tcp_keepalive(&config)
                .map_err(|_| Failure::Input("operating system rejected TCP keepalive settings"))?;
        } else {
            socket.set_keepalive(self.enabled)?;
        }
        if self.user_timeout != 0 {
            #[cfg(target_os = "linux")]
            socket
                .set_tcp_user_timeout(Some(Duration::from_millis(u64::from(self.user_timeout))))
                .map_err(|_| Failure::Input("operating system rejected tcp_user_timeout"))?;
            #[cfg(not(target_os = "linux"))]
            return Err(Failure::Input(
                "tcp_user_timeout is not supported on this platform",
            ));
        }
        Ok(stream)
    }
}
