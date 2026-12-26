//! Startup and simple-query completion on an exclusively owned backend session.
use crate::auth::Authentication;
use crate::failure::Failure;
use crate::startup::Startup;
use crate::transport::{Destination, Peer};
#[cfg(unix)]
use crate::wire::NonblockingSend;
use crate::wire::{Wire, packet};

// DiscardAll() order; a startup search_path must not shadow the catalog function.
const RESET_COMPONENTS_SQL: &[u8] = b"CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ALL; \
    UNLISTEN *; SELECT pg_catalog.pg_advisory_unlock_all(); DISCARD TEMP; \
    DISCARD SEQUENCES\0";
const RESET_DISCARD_ALL_SQL: &[u8] = b"DISCARD ALL\0";

#[cfg(unix)]
static RESET_COMPONENTS_PACKET: std::sync::LazyLock<Vec<u8>> = std::sync::LazyLock::new(|| {
    packet(Some(b'Q'), &[RESET_COMPONENTS_SQL]).expect("static reset packet")
});
#[cfg(unix)]
static RESET_DISCARD_ALL_PACKET: std::sync::LazyLock<Vec<u8>> = std::sync::LazyLock::new(|| {
    packet(Some(b'Q'), &[RESET_DISCARD_ALL_SQL]).expect("static reset packet")
});

#[cfg(unix)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResetKind {
    Components,
    DiscardAll,
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct PendingReset {
    pub(crate) kind: ResetKind,
    pub(crate) flushed: bool,
}

pub(crate) struct Session {
    pub(crate) wire: Wire,
    cancel: std::sync::Arc<Canceller>,
}
/// The backend's address and cancellation key. It outlives any borrow of the session's
/// socket, so an interrupted exchange can be cancelled while its messages are still read.
pub(crate) struct Canceller {
    peer: Peer,
    key: Option<Vec<u8>>,
}
impl Canceller {
    /// Send PostgreSQL's CancelRequest and wait until the server closes that connection.
    ///
    /// The server signals the backend before closing, and a backend already waiting for
    /// the next command ignores the signal, so once this returns the request cannot
    /// interrupt a later statement. `Ok(false)` means the server issued no key.
    pub(crate) async fn send(&self) -> Result<bool, Failure> {
        if let Some(key) = &self.key {
            let (socket, _) = self.peer.reconnect().await?;
            Wire::new(socket, None).cancel_request(key).await?;
            return Ok(true);
        }
        Ok(false)
    }
}
impl Session {
    pub(crate) fn is_unix(&self) -> bool {
        #[cfg(unix)]
        {
            matches!(&self.cancel.peer, Peer::Unix(_))
        }
        #[cfg(not(unix))]
        {
            false
        }
    }
    pub(crate) async fn open(
        startup: &Startup,
        destination: Destination<'_>,
        observation: std::sync::Arc<crate::wire::Observation>,
    ) -> Result<Self, Failure> {
        let tls = startup.tls.as_ref().map(pyo3::Py::get);
        let plain_first = matches!(destination, Destination::Tcp { .. })
            && tls.is_some_and(|tls| {
                tls.selection == crate::tls::Selection::Allow && !tls.require_client
            })
            && startup.binding != "require";
        let mut policy = if plain_first { None } else { tls };
        let mut rejected = None;
        let mut oauth_retry: Option<(Peer, zeroize::Zeroizing<Vec<u8>>)> = None;
        loop {
            let ((peer, transport, server_hash), token) =
                if let Some((peer, token)) = oauth_retry.take() {
                    let (socket, binding) = peer.reconnect().await?;
                    ((peer, socket, binding), Some(token))
                } else {
                    (
                        match Peer::connect(
                            &destination,
                            policy,
                            startup.route.get().tcp,
                            &startup.credentials,
                        )
                        .await
                        {
                            Ok(connected) => connected,
                            Err(Failure::TlsDeclined) if let Some(error) = rejected => {
                                return Err(error);
                            },
                            Err(error) => return Err(error),
                        },
                        None,
                    )
                };
            let mut wire = Wire::new(transport, Some(std::sync::Arc::clone(&observation)));
            let mut auth = Authentication::new(
                startup,
                destination.target(),
                server_hash.filter(|_| startup.binding != "disable"),
                startup.binding == "require",
                peer.permits_bearer(),
                token,
            );
            wire.send(&startup.parameters.get().packet).await?;
            let mut may_retry = plain_first && rejected.is_none();
            let mut key = None;
            let mut authed = false;
            loop {
                let (tag, len) = wire.header().await?;
                if tag == b'N' {
                    wire.notice(len).await?;
                    continue;
                }
                let data = wire.payload(len).await?;
                match tag {
                    b'R' if !authed => {
                        may_retry = false;
                        match auth.respond(&data).await? {
                            None => authed = true,
                            Some(response) if response.is_empty() => {},
                            Some(response) => wire.send(&zeroize::Zeroizing::new(response)).await?,
                        }
                    },
                    // Peers encode the 3.0 downgrade as either the minor or full protocol number.
                    // We sent no protocol extensions; the unrecognized-options count must be zero.
                    b'v' if matches!(data.as_slice(), [0, 0 | 3, 0, 0, 0, 0, 0, 0]) => {
                        if startup.parameters.get().min_minor > 0 {
                            return Err(Failure::Input(
                                "min_protocol_version refuses a server that supports only protocol 3.0",
                            ));
                        }
                    },
                    b'K' if (8..=260).contains(&len) => key = Some(data),
                    b'E' if may_retry => {
                        rejected = Some(Failure::startup_error(&data)?);
                        policy = tls;
                        break;
                    },
                    b'E' => {
                        let error = Failure::startup_error(&data)?;
                        if matches!(&error,Failure::Server{code,..} if code=="28000")
                            && let Some(info) = auth.into_discovery()
                        {
                            drop(wire);
                            oauth_retry = Some((
                                peer,
                                startup
                                    .credentials
                                    .oauth_token(&destination.target(), Some(&info))
                                    .await?
                                    .ok_or(Failure::Input(
                                        "OAuth provider returned no token after discovery",
                                    ))?,
                            ));
                            break;
                        }
                        return Err(error);
                    },
                    b'Z' if data == b"I" && authed => {
                        if let Some(pid) = key
                            .as_deref()
                            .and_then(|k| k.first_chunk::<4>())
                            .map(|&b| i32::from_be_bytes(b))
                        {
                            observation.set_backend_pid(pid);
                        }
                        return Ok(Self {
                            wire,
                            cancel: std::sync::Arc::new(Canceller { peer, key }),
                        });
                    },
                    _ => return Err(Failure::Protocol("unexpected startup response")),
                }
            }
        }
    }
    pub(crate) fn canceller(&self) -> std::sync::Arc<Canceller> {
        std::sync::Arc::clone(&self.cancel)
    }
    pub(crate) async fn execute(&mut self, query: &[u8]) -> Result<String, (Failure, bool)> {
        self.wire.admit_target().map_err(|e| (e, false))?;
        self.wire.send(query).await.map_err(|e| (e, true))?;
        self.completion::<true>().await.map_err(|e| (e, true))
    }
    /// Roll back while the backend is attached, then clear session state for the next borrower.
    ///
    /// Only a session-affine connection passes `clean`, the statement generation the previous
    /// reset left: an idle transaction-pooler connection can change backends. If nothing since
    /// then invalidated statements and only Gres's automatic statements exist, the reset is
    /// DISCARD ALL without DEALLOCATE ALL and DISCARD PLANS, so those statements stay prepared.
    /// Its own SET, RESET and DISCARD tags are expected and must not invalidate them. Otherwise
    /// DISCARD ALL releases every statement.
    pub(crate) async fn reset(
        &mut self,
        in_transaction: bool,
        clean: Option<&mut u64>,
    ) -> Result<(), Failure> {
        if in_transaction {
            self.reset_command::<true>(b"ROLLBACK\0", "ROLLBACK")
                .await?;
        }
        let Some(clean) = clean else {
            return Ok(());
        };
        let observation = self.wire.session_observation();
        if observation.statement_generation() == *clean && observation.only_automatic_statements() {
            // Ignore only our known command tags, never ParameterStatus or ReadyForQuery.
            self.reset_command::<false>(RESET_COMPONENTS_SQL, "DISCARD SEQUENCES")
                .await?;
        } else {
            self.reset_command::<true>(RESET_DISCARD_ALL_SQL, "DISCARD ALL")
                .await?;
            self.wire.session_observation().deallocated_all();
        }
        // Both paths discard temporary objects; the first does not observe its tags.
        self.wire.session_observation().discard_temporary_types();
        *clean = self.wire.statement_generation();
        Ok(())
    }

    /// Attempt to send the session-affinity pool reset query non-blockingly on release.
    ///
    /// Caller must ensure `!self.wire.in_transaction()` and session-affinity mode.
    #[cfg(unix)]
    pub(crate) fn try_start_reset(&mut self, clean: u64) -> Result<Option<PendingReset>, Failure> {
        let observation = self.wire.session_observation();
        let (kind, bytes) = if observation.statement_generation() == clean
            && observation.only_automatic_statements()
        {
            (ResetKind::Components, RESET_COMPONENTS_PACKET.as_slice())
        } else {
            (ResetKind::DiscardAll, RESET_DISCARD_ALL_PACKET.as_slice())
        };
        match self.wire.try_send_nonblocking(bytes)? {
            NonblockingSend::Sent => Ok(Some(PendingReset {
                kind,
                flushed: true,
            })),
            NonblockingSend::PendingFlush => Ok(Some(PendingReset {
                kind,
                flushed: false,
            })),
            NonblockingSend::WouldBlock => Ok(None),
        }
    }

    /// Finish an in-flight pipelined reset by flushing (if needed) and draining its reply.
    #[cfg(unix)]
    pub(crate) async fn finish_pending_reset(
        &mut self,
        pending: PendingReset,
        clean: &mut u64,
    ) -> Result<(), Failure> {
        let res = self.finish_pending_reset_inner(pending, clean).await;
        self.wire
            .session_observation()
            .reset_running
            .store(false, std::sync::atomic::Ordering::Release);
        res
    }
    #[cfg(unix)]
    async fn finish_pending_reset_inner(
        &mut self,
        pending: PendingReset,
        clean: &mut u64,
    ) -> Result<(), Failure> {
        if !pending.flushed {
            self.wire.flush().await?;
        }
        match pending.kind {
            ResetKind::Components => {
                if self.completion::<false>().await? != "DISCARD SEQUENCES" {
                    return Err(Failure::Protocol("unexpected session reset command tag"));
                }
                if self.wire.in_transaction() {
                    return Err(Failure::Protocol(
                        "session reset left an active transaction",
                    ));
                }
            },
            ResetKind::DiscardAll => {
                if self.completion::<true>().await? != "DISCARD ALL" {
                    return Err(Failure::Protocol("unexpected session reset command tag"));
                }
                if self.wire.in_transaction() {
                    return Err(Failure::Protocol(
                        "session reset left an active transaction",
                    ));
                }
                self.wire.session_observation().deallocated_all();
            },
        }
        self.wire.session_observation().discard_temporary_types();
        *clean = self.wire.statement_generation();
        Ok(())
    }
    async fn reset_command<const OBSERVE_TAGS: bool>(
        &mut self,
        sql: &[u8],
        tag: &str,
    ) -> Result<(), Failure> {
        self.wire.send(&packet(Some(b'Q'), &[sql])?).await?;
        if self.completion::<OBSERVE_TAGS>().await? != tag {
            return Err(Failure::Protocol("unexpected session reset command tag"));
        }
        if self.wire.in_transaction() {
            return Err(Failure::Protocol(
                "session reset left an active transaction",
            ));
        }
        Ok(())
    }
    async fn completion<const OBSERVE_TAGS: bool>(&mut self) -> Result<String, Failure> {
        let mut failure = None;
        let mut command = None;
        loop {
            let (tag, len) = self.wire.header().await?;
            match tag {
                b'D' => match self.wire.discard_row(len).await {
                    Ok(()) => {},
                    Err(e) if e.is_decoding() => {
                        failure.get_or_insert(e);
                    },
                    Err(e) => return Err(e),
                },
                b'N' => self.wire.notice(len).await?,
                b'T' | b'A' => self.wire.skip(len).await?,
                b'I' if len == 0 => {
                    command.get_or_insert_with(String::new);
                },
                b'C' => {
                    let tag = if OBSERVE_TAGS {
                        self.wire.command_tag(len).await?
                    } else {
                        self.wire.read_command_tag(len).await?
                    };
                    command = Some(tag);
                },
                b'E' => {
                    let err = Failure::server(&self.wire.payload(len).await?)?;
                    failure.get_or_insert(err);
                },
                b'G' => {
                    self.wire.skip(len).await?;
                    self.wire
                        .send(&packet(Some(b'f'), &[b"use copy_in for client input\0"])?)
                        .await?;
                    failure = Some(Failure::Shape("execute cannot supply COPY input"));
                },
                b'H' | b'W' => {
                    return Err(Failure::CopyStream(
                        "unexpected COPY stream; session closed",
                    ));
                },
                b'Z' if len == 1 => {
                    self.wire.read_status(len).await?;
                    return failure.map_or_else(
                        || command.ok_or(Failure::Protocol("missing command completion")),
                        Err,
                    );
                },
                _ => return Err(Failure::Protocol("unexpected query response")),
            }
        }
    }
}
