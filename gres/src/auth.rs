//! Ordered PostgreSQL password challenges; SCRAM proofs are verified before accepting AuthenticationOk.
mod gss;
mod oauth;
mod passfile;
pub(crate) use oauth::Discovery;
use postgres_protocol::authentication::md5_hash;
use postgres_protocol::authentication::sasl::{
    ChannelBinding, SCRAM_SHA_256, SCRAM_SHA_256_PLUS, ScramSha256,
};

use crate::failure::Failure;
use crate::wire::packet;

/// Fallback when no asynchronous password provider was configured. Python sends text for a
/// literal password and a pathlib.Path for a file; do not retry with a different source.
#[derive(Clone, pyo3::FromPyObject)]
pub(crate) enum PasswordSource {
    #[pyo3(transparent)]
    Literal(String),
    #[pyo3(transparent)]
    File(std::path::PathBuf),
}

/// Settings resolved by the Python connection before startup, independent of per-peer challenges.
#[derive(Clone, pyo3::FromPyObject)]
pub(crate) struct Options {
    pub(crate) password: Option<PasswordSource>,
    pub(crate) oauth_token: Option<String>,
    pub(crate) binding: String,
    pub(crate) krbsrvname: String,
    pub(crate) require_auth: String,
}

/// libpq's `require_auth`: the authentication methods a server may use, checked before any
/// credential is sent. An empty list permits every method.
#[derive(Clone, Copy)]
pub(crate) struct Permitted(u8);
impl Permitted {
    const PASSWORD: Self = Self(1);
    const MD5: Self = Self(1 << 1);
    const GSS: Self = Self(1 << 2);
    const SSPI: Self = Self(1 << 3);
    const SCRAM: Self = Self(1 << 4);
    const OAUTH: Self = Self(1 << 5);
    const NONE: Self = Self(1 << 6);
    const ALL: Self = Self(
        Self::PASSWORD.0
            | Self::MD5.0
            | Self::GSS.0
            | Self::SSPI.0
            | Self::SCRAM.0
            | Self::OAUTH.0
            | Self::NONE.0,
    );

    /// Parse a comma-separated method list. Prefixing every method with `!` lists the
    /// methods to refuse instead; mixing both forms is rejected, as in libpq.
    pub(crate) fn parse(spec: &str) -> Result<Self, Failure> {
        if spec.is_empty() {
            return Ok(Self::ALL);
        }
        let mut negated = None;
        let mut listed = Self(0);
        for item in spec.split(',') {
            let (refused, name) = item.strip_prefix('!').map_or((false, item), |n| (true, n));
            if *negated.get_or_insert(refused) != refused {
                return Err(Failure::Input(
                    "require_auth cannot mix refused (!) and required methods",
                ));
            }
            let method = match name {
                "password" => Self::PASSWORD,
                "md5" => Self::MD5,
                "gss" => Self::GSS,
                "sspi" => Self::SSPI,
                "scram-sha-256" => Self::SCRAM,
                "oauth" => Self::OAUTH,
                "none" => Self::NONE,
                _ => return Err(Failure::Input("unknown require_auth method")),
            };
            if listed.permits(method) {
                return Err(Failure::Input("require_auth lists a method twice"));
            }
            listed.0 |= method.0;
        }
        Ok(if negated == Some(true) {
            Self(Self::ALL.0 & !listed.0)
        } else {
            listed
        })
    }
    const fn permits(self, method: Self) -> bool {
        self.0 & method.0 != 0
    }
    const fn check(self, method: Self, refusal: &'static str) -> Result<(), Failure> {
        if self.permits(method) {
            Ok(())
        } else {
            Err(Failure::Input(refusal))
        }
    }
}

enum Phase {
    Initial,
    OAuthRetry(zeroize::Zeroizing<Vec<u8>>),
    Discovering,
    Discovered(Discovery),
    Gss(pyo3::Py<pyo3::PyAny>),
    BearerSent,
    BearerRejected,
    PasswordSent,
    First(ScramSha256),
    Final(ScramSha256),
    Verified,
}
/// One startup's challenge state; never retained by a ready session.
pub(crate) struct Authentication<'a> {
    phase: Phase,
    startup: &'a crate::startup::Startup,
    target: crate::startup::Endpoint,
    binding: Option<Vec<u8>>,
    require_binding: bool,
    bearer_transport: bool,
}
impl<'a> Authentication<'a> {
    pub(crate) fn new(
        startup: &'a crate::startup::Startup,
        target: crate::startup::Endpoint,
        binding: Option<Vec<u8>>,
        require_binding: bool,
        bearer_transport: bool,
        token: Option<zeroize::Zeroizing<Vec<u8>>>,
    ) -> Self {
        Self {
            phase: token.map_or(Phase::Initial, Phase::OAuthRetry),
            startup,
            target,
            binding,
            require_binding,
            bearer_transport,
        }
    }
    /// Discovery is usable only after a complete, deliberately failed metadata exchange.
    pub(crate) fn into_discovery(self) -> Option<Discovery> {
        if let Phase::Discovered(info) = self.phase {
            Some(info)
        } else {
            None
        }
    }
    pub(crate) async fn respond(&mut self, data: &[u8]) -> Result<Option<Vec<u8>>, Failure> {
        let Some((kind, body)) = data.split_first_chunk::<4>() else {
            return Err(Failure::Protocol("short authentication message"));
        };
        let startup = self.startup;
        let target = &self.target;
        let password = async |mechanism: &str| -> Result<zeroize::Zeroizing<Vec<u8>>, Failure> {
            if startup.credentials.has_password() {
                startup.credentials.password(target, mechanism).await
            } else {
                match &startup.password {
                    Some(PasswordSource::Literal(s)) => {
                        Ok(zeroize::Zeroizing::new(s.as_bytes().to_vec()))
                    },
                    Some(PasswordSource::File(path)) => passfile::password(
                        &startup.credentials,
                        path,
                        &target.0,
                        target.2,
                        &startup.parameters.get().database,
                        &startup.parameters.get().user,
                    )
                    .await?
                    .ok_or(Failure::Input("the server requires a password")),
                    None => Err(Failure::Input("the server requires a password")),
                }
            }
        };
        let permitted = startup.require_auth;
        let reply = match (i32::from_be_bytes(*kind), &mut self.phase) {
            (0, Phase::Initial) if body.is_empty() && !self.require_binding => {
                permitted.check(
                    Permitted::NONE,
                    "require_auth refuses a server that did not request authentication",
                )?;
                return Ok(None);
            },
            (0, Phase::Initial | Phase::PasswordSent) if self.require_binding => {
                return Err(Failure::Input(
                    "channel_binding=require needs SCRAM-SHA-256-PLUS",
                ));
            },
            (0, Phase::Initial | Phase::PasswordSent | Phase::Verified | Phase::BearerSent)
                if body.is_empty() =>
            {
                return Ok(None);
            },
            (kind @ (7 | 9), Phase::Initial) if body.is_empty() => {
                if kind == 7 {
                    permitted
                        .check(Permitted::GSS, "require_auth refuses GSSAPI authentication")?;
                } else {
                    permitted.check(Permitted::SSPI, "require_auth refuses SSPI authentication")?;
                }
                if self.require_binding {
                    return Err(Failure::Input(
                        "channel_binding=require needs SCRAM-SHA-256-PLUS",
                    ));
                }
                if target.1.is_none() {
                    return Err(Failure::Input(
                        "GSS authentication needs a TCP host for its service principal",
                    ));
                }
                if kind == 9 && !cfg!(windows) {
                    return Err(Failure::Input(
                        "PostgreSQL SSPI authentication requires Windows",
                    ));
                }
                let step = gss::Step::Start {
                    service: startup.krbsrvname.clone(),
                    host: target.0.clone(),
                    negotiate: kind == 9,
                };
                let (phase, response) = step.run(&startup.credentials).await?;
                self.phase = phase;
                response
            },
            (8, Phase::Gss(_)) if !body.is_empty() => {
                let Phase::Gss(context) = std::mem::replace(&mut self.phase, Phase::Initial) else {
                    unreachable!()
                };
                let (phase, response) = gss::Step::Continue {
                    context,
                    challenge: body.to_vec(),
                }
                .run(&startup.credentials)
                .await?;
                self.phase = phase;
                response
            },
            (3 | 5, Phase::Initial) if self.require_binding => {
                return Err(Failure::Input("refusing unbound password authentication"));
            },
            (3, Phase::Initial) if body.is_empty() => {
                permitted.check(
                    Permitted::PASSWORD,
                    "require_auth refuses cleartext password authentication",
                )?;
                let pw = password("password").await?;
                if pw.as_slice().contains(&0) {
                    return Err(Failure::Input("password contains NUL"));
                }
                self.phase = Phase::PasswordSent;
                packet(Some(b'p'), &[pw.as_slice(), b"\0"])?
            },
            (5, Phase::Initial) if body.len() == 4 => {
                permitted.check(
                    Permitted::MD5,
                    "require_auth refuses MD5 password authentication",
                )?;
                let hash = md5_hash(
                    startup.parameters.get().user.as_bytes(),
                    password("md5").await?.as_slice(),
                    body.try_into().expect("four-byte MD5 salt"),
                );
                self.phase = Phase::PasswordSent;
                packet(Some(b'p'), &[hash.as_bytes(), b"\0"])?
            },
            (10, Phase::Initial | Phase::OAuthRetry(_)) => {
                let names = body
                    .strip_suffix(b"\0\0")
                    .ok_or(Failure::Protocol("invalid SASL mechanism list"))?;
                let offered = |name: &str| names.split(|&c| c == 0).any(|s| s == name.as_bytes());
                if offered(oauth::MECHANISM)
                    && (startup.oauth_token.is_some() || startup.credentials.has_oauth())
                    && !self.require_binding
                    && permitted.permits(Permitted::OAUTH)
                {
                    if !self.bearer_transport {
                        return Err(Failure::Input(
                            "PostgreSQL OAuth requires verified TLS or a trusted Unix socket",
                        ));
                    }
                    startup.pin_oauth();
                    let token = if let Phase::OAuthRetry(token) =
                        std::mem::replace(&mut self.phase, Phase::Initial)
                    {
                        Some(token)
                    } else if let Some(token) = &startup.oauth_token {
                        Some(zeroize::Zeroizing::new(token.as_bytes().to_vec()))
                    } else {
                        startup.credentials.oauth_token(target, None).await?
                    };
                    self.phase = if token.is_some() {
                        Phase::BearerSent
                    } else {
                        Phase::Discovering
                    };
                    return Ok(Some(oauth::initial(token.as_deref().map(Vec::as_slice))?));
                }
                if matches!(self.phase, Phase::OAuthRetry(_)) {
                    return Err(Failure::Protocol("endpoint no longer offers OAUTHBEARER"));
                }
                if offered(SCRAM_SHA_256) || offered(SCRAM_SHA_256_PLUS) {
                    permitted.check(
                        Permitted::SCRAM,
                        "require_auth refuses SCRAM authentication",
                    )?;
                } else if offered(oauth::MECHANISM) {
                    permitted.check(
                        Permitted::OAUTH,
                        "require_auth refuses OAuth authentication",
                    )?;
                }
                let (name, binding) =
                    if let Some(bytes) = self.binding.take_if(|_| offered(SCRAM_SHA_256_PLUS)) {
                        (
                            SCRAM_SHA_256_PLUS,
                            ChannelBinding::tls_server_end_point(bytes),
                        )
                    } else if self.require_binding || !offered(SCRAM_SHA_256) {
                        return Err(Failure::Input(
                            "server offers no compatible SCRAM mechanism",
                        ));
                    } else {
                        (
                            SCRAM_SHA_256,
                            if self.binding.is_some() {
                                ChannelBinding::unrequested()
                            } else {
                                ChannelBinding::unsupported()
                            },
                        )
                    };
                let mechanism = if name == SCRAM_SHA_256_PLUS {
                    "scram-sha-256-plus"
                } else {
                    "scram-sha-256"
                };
                let scram = ScramSha256::new(password(mechanism).await?.as_slice(), binding);
                let message = scram.message();
                let len = i32::try_from(message.len())
                    .map_err(|_| Failure::Input("SCRAM message too long"))?;
                let reply = packet(Some(b'p'), &[
                    name.as_bytes(),
                    b"\0",
                    &len.to_be_bytes(),
                    message,
                ])?;
                self.phase = Phase::First(scram);
                reply
            },
            (11, Phase::Discovering) => {
                self.phase = Phase::Discovered(Discovery::parse(body)?);
                packet(Some(b'p'), &[b"\x01"])?
            },
            (11, Phase::BearerSent) => {
                self.phase = Phase::BearerRejected;
                packet(Some(b'p'), &[b"\x01"])?
            },
            (11, Phase::First(_)) => {
                let Phase::First(mut scram) = std::mem::replace(&mut self.phase, Phase::Initial)
                else {
                    unreachable!()
                };
                scram.update(body)?;
                let reply = packet(Some(b'p'), &[scram.message()])?;
                self.phase = Phase::Final(scram);
                reply
            },
            (12, Phase::Final(scram)) => {
                scram.finish(body)?;
                self.phase = Phase::Verified;
                return Ok(Some(Vec::new()));
            },
            _ => {
                return Err(Failure::Protocol(
                    "unsupported or out-of-sequence authentication challenge",
                ));
            },
        };
        Ok(Some(reply))
    }
}
