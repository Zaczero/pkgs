//! Certificate trust is independent of encryption. Even encryption-only TLS verifies the peer's handshake signature.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{
    CryptoProvider, WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature,
};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, CertificateRevocationListDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, Error, RootCertStore, SignatureScheme};

use crate::failure::Failure;

#[derive(Clone)]
pub(super) enum Trust {
    Platform,
    File {
        roots: PathBuf,
        crl: Option<PathBuf>,
        verify_name: bool,
    },
    EncryptionOnly,
}
impl Trust {
    pub(super) fn new(
        mode: &str,
        roots: Option<PathBuf>,
        crl: Option<PathBuf>,
    ) -> Result<Self, Failure> {
        match (mode, roots, crl) {
            ("verify-full", None, None) => Ok(Self::Platform),
            ("verify-full" | "verify-ca", Some(roots), crl) => Ok(Self::File {
                roots,
                crl,
                verify_name: mode == "verify-full",
            }),
            ("require" | "allow" | "prefer", None, None) => Ok(Self::EncryptionOnly),
            _ => Err(Failure::Input("incompatible PostgreSQL TLS trust settings")),
        }
    }
    pub(super) fn verifier(
        &self,
        provider: &CryptoProvider,
    ) -> Result<Option<Arc<dyn ServerCertVerifier>>, Failure> {
        let chain = match self {
            Self::Platform => return Ok(None),
            Self::EncryptionOnly => None,
            Self::File {
                roots,
                crl,
                verify_name,
            } => Some(FileChain::load(roots, crl.as_deref(), *verify_name)?),
        };
        Ok(Some(Arc::new(Verifier {
            chain,
            algorithms: provider.signature_verification_algorithms,
        })))
    }
}
#[derive(Debug)]
struct FileChain {
    roots: RootCertStore,
    crls: Vec<webpki::CertRevocationList<'static>>,
    verify_name: bool,
}
impl FileChain {
    fn load(roots: &Path, crl: Option<&Path>, verify_name: bool) -> Result<Self, Failure> {
        let mut store = RootCertStore::empty();
        for cert in CertificateDer::pem_reader_iter(
            crate::provider::open_file(roots)
                .map_err(|_| Failure::Input("cannot open CA certificate file"))?
                .0,
        ) {
            store
                .add(cert.map_err(|_| Failure::Input("invalid PEM CA certificate"))?)
                .map_err(|_| Failure::Input("invalid CA certificate"))?;
        }
        if store.is_empty() {
            return Err(Failure::Input("selected CA file contains no certificates"));
        }
        let mut crls = Vec::new();
        if let Some(path) = crl {
            for der in CertificateRevocationListDer::pem_reader_iter(
                crate::provider::open_file(path)
                    .map_err(|_| Failure::Input("cannot open certificate revocation list"))?
                    .0,
            ) {
                let list = webpki::OwnedCertRevocationList::from_der(
                    &der.map_err(|_| Failure::Input("invalid PEM certificate revocation list"))?,
                )
                .map_err(|_| Failure::Input("invalid certificate revocation list"))?;
                crls.push(list.into());
            }
            if crls.is_empty() {
                return Err(Failure::Input(
                    "selected CRL file contains no revocation lists",
                ));
            }
        }
        Ok(Self {
            roots: store,
            crls,
            verify_name,
        })
    }
    fn verify(
        &self,
        algorithms: &WebPkiSupportedAlgorithms,
        cert: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        now: UnixTime,
    ) -> Result<(), webpki::Error> {
        let cert = webpki::EndEntityCert::try_from(cert)?;
        let lists = self.crls.iter().collect::<Vec<_>>();
        let revocation = (!lists.is_empty()).then(|| {
            webpki::RevocationOptionsBuilder::new(&lists)
                .expect("nonempty revocation lists")
                .with_expiration_policy(webpki::ExpirationPolicy::Enforce)
                .build()
        });
        cert.verify_for_usage(
            algorithms.all,
            &self.roots.roots,
            intermediates,
            now,
            webpki::KeyUsage::server_auth(),
            revocation,
            None,
        )?;
        if self.verify_name {
            cert.verify_is_valid_for_subject_name(name)?;
        }
        Ok(())
    }
}
#[derive(Debug)]
struct Verifier {
    chain: Option<FileChain>,
    algorithms: WebPkiSupportedAlgorithms,
}
impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        _ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if let Some(chain) = &self.chain {
            chain
                .verify(&self.algorithms, cert, intermediates, name, now)
                .map_err(|e| {
                    Error::General(format!("server certificate verification failed: {e}"))
                })?;
        }
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(message, cert, signature, &self.algorithms)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(message, cert, signature, &self.algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}
