//! PostgreSQL inet and cidr. Preserve the prefix separately from the address, even for a host mask.
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyType;

use crate::failure::Failure;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum NetworkKind {
    Inet,
    Cidr,
}
#[derive(Clone, Copy)]
pub(crate) struct Network {
    kind: NetworkKind,
    address: IpAddr,
    pub(crate) prefix: u8,
}
impl NetworkKind {
    pub(super) fn python_classes(self, py: Python<'_>) -> PyResult<Vec<Bound<'_, PyType>>> {
        Ok(vec![
            class(py, false, self)?.clone(),
            class(py, true, self)?.clone(),
        ])
    }
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Inet => "inet",
            Self::Cidr => "cidr",
        }
    }
    pub(crate) fn parts(self, address: IpAddr, prefix: u8) -> Option<Network> {
        let (bits, width) = match address {
            IpAddr::V4(a) => (u128::from(a.to_bits()), 32_u8),
            IpAddr::V6(a) => (a.to_bits(), 128),
        };
        let host = width.checked_sub(prefix)?;
        if self == Self::Cidr && bits.trailing_zeros() < u32::from(host) {
            return None;
        }
        Some(Network {
            kind: self,
            address,
            prefix,
        })
    }
    pub(crate) fn packed(self, bytes: &[u8], prefix: u8) -> Option<Network> {
        let addr = match bytes.len() {
            4 => IpAddr::V4(Ipv4Addr::from(<[u8; 4]>::try_from(bytes).ok()?)),
            16 => IpAddr::V6(Ipv6Addr::from(<[u8; 16]>::try_from(bytes).ok()?)),
            _ => return None,
        };
        self.parts(addr, prefix)
    }
    pub(crate) fn unpack(self, bytes: &[u8]) -> Result<Network, Failure> {
        let bad = || Failure::Protocol("invalid PostgreSQL network address");
        let ([family, prefix, cidr, width], addr) =
            bytes.split_first_chunk::<4>().ok_or_else(bad)?;
        if !matches!((*family, *width), (2, 4) | (3, 16))
            || addr.len() != usize::from(*width)
            || *cidr != u8::from(self == Self::Cidr)
        {
            return Err(bad());
        }
        self.packed(addr, *prefix).ok_or_else(bad)
    }
    pub(crate) fn parse(self, s: &str) -> Result<Network, Failure> {
        let bad = || Failure::Decoding("invalid PostgreSQL network text");
        let (a, p) = s.split_once('/').map_or((s, None), |(a, p)| (a, Some(p)));
        let addr: IpAddr = a.parse().map_err(|_| bad())?;
        let prefix = p
            .map(str::parse::<u8>)
            .transpose()
            .map_err(|_| bad())?
            .unwrap_or_else(|| if addr.is_ipv4() { 32 } else { 128 });
        self.parts(addr, prefix).ok_or_else(bad)
    }
    pub(crate) fn bind(self, value: &Bound<'_, PyAny>) -> PyResult<Network> {
        let v = Network::extract(value)?.ok_or_else(|| {
            Failure::Encoding(
                "network parameter requires an ipaddress address, interface, network or str",
            )
            .python(false, false)
        })?;
        self.parts(v.address, v.prefix).ok_or_else(|| {
            Failure::Encoding("cidr cannot discard host bits; pass the network explicitly")
                .python(false, false)
        })
    }
}
fn class(py: Python<'_>, v6: bool, kind: NetworkKind) -> PyResult<&Bound<'_, PyType>> {
    static I4: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static I6: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static N4: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static N6: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let (cache, name) = match (v6, kind) {
        (false, NetworkKind::Inet) => (&I4, "IPv4Interface"),
        (true, NetworkKind::Inet) => (&I6, "IPv6Interface"),
        (false, NetworkKind::Cidr) => (&N4, "IPv4Network"),
        (true, NetworkKind::Cidr) => (&N6, "IPv6Network"),
    };
    cache.import(py, "ipaddress", name)
}
impl Network {
    pub(crate) const fn kind(self) -> NetworkKind {
        self.kind
    }
    pub(crate) fn octets<T>(self, write: impl FnOnce(&[u8]) -> T) -> T {
        match self.address {
            IpAddr::V4(v) => write(&v.octets()),
            IpAddr::V6(v) => write(&v.octets()),
        }
    }
    pub(crate) fn wire<T>(self, write: impl FnOnce(&[u8], &[u8]) -> T) -> T {
        self.octets(|addr| {
            write(
                &[
                    if self.address.is_ipv4() { 2 } else { 3 },
                    self.prefix,
                    u8::from(self.kind == NetworkKind::Cidr),
                    addr.len() as u8,
                ],
                addr,
            )
        })
    }
    pub(crate) fn extract(value: &Bound<'_, PyAny>) -> PyResult<Option<Self>> {
        static A4: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        static A6: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        let py = value.py();
        let (addr, prefix, kind) =
            if value.is_instance(A4.import(py, "ipaddress", "IPv4Address")?)?
                || value.is_instance(A6.import(py, "ipaddress", "IPv6Address")?)?
            {
                let ip = value.extract::<IpAddr>()?;
                let v6 = ip.is_ipv6();
                if v6
                    && !value
                        .getattr(pyo3::intern!(value.py(), "scope_id"))?
                        .is_none()
                {
                    return Err(Failure::Encoding(
                        "PostgreSQL inet cannot store an IPv6 scope identifier",
                    )
                    .python(false, false));
                }
                let prefix = if value.is_instance(class(py, v6, NetworkKind::Inet)?)? {
                    value
                        .getattr(pyo3::intern!(value.py(), "network"))?
                        .getattr(pyo3::intern!(value.py(), "prefixlen"))?
                        .extract()?
                } else if v6 {
                    128
                } else {
                    32
                };
                (ip, prefix, NetworkKind::Inet)
            } else if value.is_instance(class(py, false, NetworkKind::Cidr)?)?
                || value.is_instance(class(py, true, NetworkKind::Cidr)?)?
            {
                let a = value.getattr(pyo3::intern!(value.py(), "network_address"))?;
                let ip = a.extract::<IpAddr>()?;
                if ip.is_ipv6() && !a.getattr(pyo3::intern!(value.py(), "scope_id"))?.is_none() {
                    return Err(Failure::Encoding(
                        "PostgreSQL cidr cannot store an IPv6 scope identifier",
                    )
                    .python(false, false));
                }
                (
                    ip,
                    value
                        .getattr(pyo3::intern!(value.py(), "prefixlen"))?
                        .extract()?,
                    NetworkKind::Cidr,
                )
            } else {
                return Ok(None);
            };
        kind.parts(addr, prefix).map(Some).ok_or_else(|| {
            Failure::Encoding("invalid ipaddress prefix or network address").python(false, false)
        })
    }
}
impl fmt::Display for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.address, self.prefix)
    }
}
impl<'py> IntoPyObject<'py> for Network {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        let cls = class(py, self.address.is_ipv6(), self.kind)?;
        match self.address {
            IpAddr::V4(a) => cls.call1(((a.to_bits(), self.prefix),)),
            IpAddr::V6(a) => cls.call1(((a.to_bits(), self.prefix),)),
        }
    }
}
