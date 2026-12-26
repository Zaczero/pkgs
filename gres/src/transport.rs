//! Connect and reconnect for cancellation under the same endpoint and trust policy.
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::PathBuf;

use rustls::pki_types::ServerName;
use sha2::{Digest as _, Sha224, Sha256, Sha384, Sha512};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio_rustls::TlsConnector;
use x509_cert::Certificate;
use x509_cert::der::{self, Decode as _, Reader as _, TagMode, TagNumber};
use x509_cert::spki::AlgorithmIdentifierRef;

pub(crate) mod bounded;
#[cfg(unix)]
pub(crate) mod direct;
mod tcp;
pub(crate) use tcp::TcpOptions;

use crate::failure::Failure;
use crate::tls::{Selection, Tls};
use crate::wire::packet;

pub(crate) trait Transport: AsyncRead + AsyncWrite + Unpin + Send + Sync {
    /// Detach the underlying socket from Tokio into a non-blocking direct transport.
    #[cfg(unix)]
    fn into_direct(self: Box<Self>) -> std::io::Result<(Box<dyn Transport>, direct::DirectHandle)> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "transport does not support direct I/O",
        ))
    }
}

#[cfg(unix)]
impl Transport for UnixStream {
    fn into_direct(self: Box<Self>) -> std::io::Result<(Box<dyn Transport>, direct::DirectHandle)> {
        let (direct, handle) = direct::DirectTransport::from_unix((*self).into_std()?)?;
        Ok((Box::new(direct), handle))
    }
}

impl Transport for TcpStream {
    #[cfg(unix)]
    fn into_direct(self: Box<Self>) -> std::io::Result<(Box<dyn Transport>, direct::DirectHandle)> {
        let (direct, handle) = direct::DirectTransport::from_tcp((*self).into_std()?)?;
        Ok((Box::new(direct), handle))
    }
}

impl Transport for tokio_rustls::client::TlsStream<TcpStream> {
    #[cfg(unix)]
    fn into_direct(self: Box<Self>) -> std::io::Result<(Box<dyn Transport>, direct::DirectHandle)> {
        let (tcp, conn) = (*self).into_inner();
        let (direct, handle) = direct::DirectTransport::from_tls(tcp.into_std()?, conn)?;
        Ok((Box::new(direct), handle))
    }
}

impl Transport for bounded::Bounded {}
impl Transport for tokio::io::Empty {}

#[cfg(test)]
impl Transport for tokio::io::DuplexStream {}

/// A single connectable address, paired with the original identity used by TLS.
#[derive(Clone)]
pub(crate) enum Destination<'a> {
    #[cfg(unix)]
    Unix {
        path: PathBuf,
        host: &'a str,
        port: u16,
    },
    Tcp {
        host: &'a str,
        addr: SocketAddr,
    },
}
impl Destination<'_> {
    pub(crate) fn target(&self) -> (String, Option<String>, u16) {
        match self {
            #[cfg(unix)]
            Self::Unix { host, port, .. } => ((*host).to_owned(), None, *port),
            Self::Tcp { host, addr } => {
                ((*host).to_owned(), Some(addr.ip().to_string()), addr.port())
            },
        }
    }
}
pub(crate) struct SecurePeer {
    connector: TlsConnector,
    name: ServerName<'static>,
    verifies_identity: bool,
    required_identity: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    direct: bool,
}
/// Actual address and TLS identity of the backend that issued the session's key.
pub(crate) enum Peer {
    #[cfg(unix)]
    Unix(PathBuf),
    Tcp {
        addr: SocketAddr,
        tls: Option<SecurePeer>,
        options: TcpOptions,
    },
}
impl Peer {
    pub(crate) async fn connect(
        destination: &Destination<'_>,
        policy: Option<&Tls>,
        options: TcpOptions,
        credentials: &crate::provider::Credentials,
    ) -> Result<(Self, Box<dyn Transport>, Option<Vec<u8>>), Failure> {
        let (host, addr) = match destination {
            #[cfg(unix)]
            Destination::Unix { path, .. } => {
                if policy.is_some_and(|p| p.require_client || p.direct) {
                    return Err(Failure::Input(
                        "required client certificates and direct TLS need a TCP connection",
                    ));
                }
                let socket = UnixStream::connect(path).await?;
                return Ok((Self::Unix(path.clone()), Box::new(socket), None));
            },
            Destination::Tcp { host, addr } => (*host, *addr),
        };
        let mut socket = options.connect(addr).await?;
        let plain = |socket| -> (Self, Box<dyn Transport>, Option<Vec<u8>>) {
            (
                Self::Tcp {
                    addr,
                    tls: None,
                    options,
                },
                Box::new(socket),
                None,
            )
        };
        let Some(policy) = policy else {
            return Ok(plain(socket));
        };
        if !policy.direct && !request_tls(&mut socket).await? {
            if policy.selection == Selection::Prefer && !policy.require_client {
                return Ok(plain(socket));
            }
            return Err(Failure::TlsDeclined);
        }
        let name = ServerName::try_from(host.to_owned())
            .map_err(|_| Failure::Input("invalid TLS server name"))?;
        let (connector, proof) = policy.connector(credentials).await?;
        let peer = SecurePeer {
            connector,
            name,
            verifies_identity: policy.verifies_identity(),
            required_identity: proof,
            direct: policy.direct,
        };
        let (wire, binding) = Self::handshake(socket, &peer).await?;
        Ok((
            Self::Tcp {
                addr,
                tls: Some(peer),
                options,
            },
            wire,
            binding,
        ))
    }
    async fn handshake(
        socket: TcpStream,
        peer: &SecurePeer,
    ) -> Result<(Box<dyn Transport>, Option<Vec<u8>>), Failure> {
        // Handshakes for a physical session are sequential. Require a fresh client-cert
        // request on each socket rather than accepting the preceding handshake's proof.
        if let Some(proof) = &peer.required_identity {
            proof.store(false, std::sync::atomic::Ordering::Release);
        }
        let secure = peer.connector.connect(peer.name.clone(), socket).await?;
        if peer
            .required_identity
            .as_ref()
            .is_some_and(|p| !p.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(Failure::Input(
                "sslcertmode=require but server did not request a usable client certificate",
            ));
        }
        if peer.direct && secure.get_ref().1.alpn_protocol() != Some(b"postgresql".as_slice()) {
            return Err(Failure::Protocol(
                "direct TLS did not negotiate PostgreSQL ALPN",
            ));
        }
        let binding = secure
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|cs| cs.first())
            .and_then(|c| endpoint_hash(c.as_ref()));
        Ok((Box::new(secure), binding))
    }
    pub(crate) const fn permits_bearer(&self) -> bool {
        match self {
            #[cfg(unix)]
            Self::Unix(_) => true,
            Self::Tcp {
                tls: Some(peer), ..
            } => peer.verifies_identity,
            Self::Tcp { tls: None, .. } => false,
        }
    }
    /// Authenticate another socket using the same resolved address and loaded TLS identity.
    pub(crate) async fn reconnect(&self) -> Result<(Box<dyn Transport>, Option<Vec<u8>>), Failure> {
        match self {
            #[cfg(unix)]
            Self::Unix(path) => Ok((Box::new(UnixStream::connect(path).await?), None)),
            Self::Tcp { addr, tls, options } => {
                let mut socket = options.connect(*addr).await?;
                let Some(peer) = tls else {
                    return Ok((Box::new(socket), None));
                };
                // A cancellation key must never cross a weaker transport than the session that issued it.
                if !peer.direct && !request_tls(&mut socket).await? {
                    return Err(Failure::TlsDeclined);
                }
                Self::handshake(socket, peer).await
            },
        }
    }
}

/// Only an explicit PostgreSQL N response permits a plaintext fallback.
async fn request_tls(socket: &mut TcpStream) -> Result<bool, Failure> {
    socket
        .write_all(&packet(None, &[&80_877_103_u32.to_be_bytes()])?)
        .await?;
    match socket.read_u8().await? {
        b'S' => Ok(true),
        b'N' => Ok(false),
        _ => Err(Failure::Protocol("invalid PostgreSQL SSLRequest response")),
    }
}

/// RFC 5929 tls-server-end-point for common single-hash certificate signatures.
/// Unknown signature algorithms do not authorize guessing the channel-binding bytes.
fn endpoint_hash(der: &[u8]) -> Option<Vec<u8>> {
    let certificate = Certificate::from_der(der).ok()?;
    let signature = certificate.signature_algorithm();
    Some(match signature.oid.to_string().as_str() {
        "1.2.840.113549.1.1.10" => {
            // RFC 4055: only hashAlgorithm selects the certificate digest. The
            // independently chosen MGF and salt length do not change the binding.
            let hash = signature
                .parameters
                .as_ref()?
                .sequence(|r| -> der::Result<_> {
                    let hash = r.context_specific::<AlgorithmIdentifierRef<'_>>(
                        TagNumber(0),
                        TagMode::Explicit,
                    )?;
                    let _mask = r.context_specific::<AlgorithmIdentifierRef<'_>>(
                        TagNumber(1),
                        TagMode::Explicit,
                    )?;
                    let _salt = r.context_specific::<u32>(TagNumber(2), TagMode::Explicit)?;
                    let _trailer = r.context_specific::<u32>(TagNumber(3), TagMode::Explicit)?;
                    Ok(hash)
                })
                .ok()?;
            if hash
                .as_ref()
                .is_some_and(|h| h.parameters.is_some_and(|p| !p.is_null()))
            {
                return None;
            }
            match hash.map(|h| h.oid.to_string()).as_deref() {
                None | Some("1.3.14.3.2.26" | "2.16.840.1.101.3.4.2.1") => {
                    Sha256::digest(der).to_vec()
                },
                Some("2.16.840.1.101.3.4.2.4") => Sha224::digest(der).to_vec(),
                Some("2.16.840.1.101.3.4.2.2") => Sha384::digest(der).to_vec(),
                Some("2.16.840.1.101.3.4.2.3") => Sha512::digest(der).to_vec(),
                _ => return None,
            }
        },
        "1.2.840.113549.1.1.14" | "1.2.840.10045.4.3.1" => Sha224::digest(der).to_vec(),
        "1.2.840.113549.1.1.12" | "1.2.840.10045.4.3.3" => Sha384::digest(der).to_vec(),
        "1.2.840.113549.1.1.13" | "1.2.840.10045.4.3.4" => Sha512::digest(der).to_vec(),
        "1.2.840.113549.1.1.4"
        | "1.2.840.113549.1.1.5"
        | "1.2.840.10045.4.1"
        | "1.2.840.113549.1.1.11"
        | "1.2.840.10045.4.3.2" => Sha256::digest(der).to_vec(),
        _ => return None,
    })
}
