//! Build a verified TLS client from the selected CA and optional client credentials. Open files per physical connection.
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::prelude::*;
use rustls::client::ResolvesClientCert;
use rustls::crypto::aws_lc_rs;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::sign::CertifiedKey;
use rustls::{ClientConfig, SignatureScheme};
use rustls_platform_verifier::BuilderVerifierExt as _;
use tokio_rustls::TlsConnector;
use zeroize::Zeroizing;

use crate::failure::Failure;
mod verification;
use verification::Trust;

/// Whether opening a TCP endpoint can attempt a different transport before authentication.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Selection {
    Encrypted,
    Prefer,
    Allow,
}
/// Paths and policy are frozen at resource opening; certificates and signing keys are not.
#[derive(Clone)]
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Tls {
    pub(crate) selection: Selection,
    trust: Trust,
    identity: Option<(PathBuf, PathBuf)>,
    password: Option<Zeroizing<Vec<u8>>>,
    pub(crate) require_client: bool,
    pub(crate) direct: bool,
    sni: bool,
    version: Option<&'static rustls::SupportedProtocolVersion>,
}
#[pymethods]
impl Tls {
    #[new]
    #[pyo3(signature=(mode,roots,identity,password,require_client,direct,sni,version,crl))]
    fn new(
        mode: &str,
        roots: Option<PathBuf>,
        identity: Option<(PathBuf, PathBuf)>,
        password: Option<Vec<u8>>,
        require_client: bool,
        direct: bool,
        sni: bool,
        version: Option<&str>,
        crl: Option<PathBuf>,
    ) -> PyResult<Self> {
        let version = match version {
            None => None,
            Some("TLSv1.2") => Some(&rustls::version::TLS12),
            Some("TLSv1.3") => Some(&rustls::version::TLS13),
            _ => return Err(Failure::Input("unsupported TLS version").python(false, false)),
        };
        let selection = match mode {
            "allow" => Selection::Allow,
            "prefer" => Selection::Prefer,
            _ => Selection::Encrypted,
        };
        Ok(Self {
            selection,
            trust: Trust::new(mode, roots, crl).map_err(|e| e.python(false, false))?,
            identity,
            password: password.map(Zeroizing::new),
            require_client,
            direct,
            sni,
            version,
        })
    }
}
#[derive(Debug)]
struct Identity {
    key: Arc<CertifiedKey>,
    used: Arc<AtomicBool>,
}
impl ResolvesClientCert for Identity {
    fn resolve(&self, _hints: &[&[u8]], schemes: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        self.key.key.choose_scheme(schemes)?;
        self.used.store(true, Ordering::Release);
        Some(Arc::clone(&self.key))
    }
    fn has_certs(&self) -> bool {
        true
    }
}
impl Tls {
    pub(crate) const fn verifies_identity(&self) -> bool {
        matches!(
            self.trust,
            Trust::Platform
                | Trust::File {
                    verify_name: true,
                    ..
                }
        )
    }
    pub(crate) async fn connector(
        &self,
        credentials: &crate::provider::Credentials,
    ) -> Result<(TlsConnector, Option<Arc<AtomicBool>>), Failure> {
        let policy = self.clone();
        let key = if let Some((_, path)) = &self.identity {
            let selected = path.clone();
            let material = credentials.blocking(move || private_key(&selected)).await?;
            let password = if matches!(material, KeyMaterial::Encrypted(_))
                && credentials.has_key_password()
            {
                Some(credentials.key_password(path).await?)
            } else {
                None
            };
            Some((material, password))
        } else {
            None
        };
        credentials.blocking(move || policy.build(key)).await
    }
    fn build(
        &self,
        key: Option<(KeyMaterial, Option<Zeroizing<Vec<u8>>>)>,
    ) -> Result<(TlsConnector, Option<Arc<AtomicBool>>), Failure> {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(
                self.version
                    .as_ref()
                    .map_or(rustls::DEFAULT_VERSIONS, std::slice::from_ref),
            )
            .map_err(io::Error::other)?;
        let builder = if let Some(verifier) = self.trust.verifier(&provider)? {
            builder
                .dangerous()
                .with_custom_certificate_verifier(verifier)
        } else {
            builder.with_platform_verifier().map_err(io::Error::other)?
        };
        let mut proof = None;
        let mut config = if let Some((cert, _)) = &self.identity {
            let chain = CertificateDer::pem_reader_iter(
                crate::provider::open_file(cert)
                    .map_err(|_| Failure::Input("cannot open client certificate file"))?
                    .0,
            )
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Failure::Input("invalid PEM client certificate chain"))?;
            if chain.is_empty() {
                return Err(Failure::Input(
                    "client certificate file contains no certificates",
                ));
            }
            let (material, provided) = key.expect("material read from the configured identity");
            let key = CertifiedKey::from_der(
                chain,
                material.unlock(
                    provided
                        .as_ref()
                        .or(self.password.as_ref())
                        .map(|s| s.as_slice()),
                )?,
                &provider,
            )
            .map_err(|_| {
                Failure::Input("invalid or mismatched client certificate and private key")
            })?;
            key.keys_match()
                .map_err(|_| Failure::Input("cannot verify client certificate and key match"))?;
            let used = Arc::new(AtomicBool::new(false));
            if self.require_client {
                proof = Some(Arc::clone(&used));
            }
            builder.with_client_cert_resolver(Arc::new(Identity {
                key: Arc::new(key),
                used,
            }))
        } else if self.require_client {
            return Err(Failure::Input(
                "sslcertmode=require needs a client certificate and key",
            ));
        } else {
            builder.with_no_client_auth()
        };
        if self.require_client {
            config.resumption = rustls::client::Resumption::disabled();
        }
        config.enable_sni = self.sni;
        if self.direct {
            config.alpn_protocols.push(b"postgresql".to_vec());
        }
        Ok((TlsConnector::from(Arc::new(config)), proof))
    }
}
enum KeyMaterial {
    Plain(PrivateKeyDer<'static>),
    Encrypted(pkcs8::SecretDocument),
}
fn private_key(path: &Path) -> Result<KeyMaterial, Failure> {
    let (mut file, meta) = crate::provider::open_file(path)
        .map_err(|_| Failure::Input("cannot open client private key as a regular file"))?;
    #[cfg(not(unix))]
    drop(meta);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let owner = meta.uid();
        let forbidden = if owner == 0 { 0o037 } else { 0o077 };
        if (owner != 0 && owner != rustix::process::geteuid().as_raw())
            || meta.mode() & forbidden != 0
        {
            return Err(Failure::Input(
                "client private key has unsafe ownership or permissions",
            ));
        }
    }
    let mut pem = Zeroizing::new(Vec::new());
    #[expect(
        clippy::verbose_file_reads,
        reason = "read the same open descriptor whose owner and permissions were verified"
    )]
    file.read_to_end(&mut pem)
        .map_err(|_| Failure::Input("cannot read client private key"))?;
    if let Ok(key) = PrivateKeyDer::from_pem_slice(&pem) {
        return Ok(KeyMaterial::Plain(key));
    }
    let invalid = || Failure::Input("unsupported private key: expected PKCS#8, PKCS#1 or SEC1 PEM");
    let (label, doc) =
        pkcs8::SecretDocument::from_pem(str::from_utf8(&pem).map_err(|_| invalid())?)
            .map_err(|_| invalid())?;
    if label != "ENCRYPTED PRIVATE KEY" {
        return Err(invalid());
    }
    pkcs8::EncryptedPrivateKeyInfoRef::try_from(doc.as_bytes()).map_err(|_| invalid())?;
    Ok(KeyMaterial::Encrypted(doc))
}
impl KeyMaterial {
    fn unlock(self, password: Option<&[u8]>) -> Result<PrivateKeyDer<'static>, Failure> {
        match self {
            Self::Plain(key) => Ok(key),
            Self::Encrypted(doc) => {
                let info = pkcs8::EncryptedPrivateKeyInfoRef::try_from(doc.as_bytes())
                    .expect("validated encrypted key");
                let plain = info.decrypt(password.ok_or(Failure::Input("encrypted private key requires sslpassword"))?).map_err(|_| Failure::Input("cannot decrypt client private key with supplied password and encryption scheme"))?;
                Ok(PrivatePkcs8KeyDer::from(plain.as_bytes().to_vec()).into())
            },
        }
    }
}
