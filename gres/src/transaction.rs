//! Managed PostgreSQL transactions. The lexical handle owns the session lease;
//! the protocol worker chooses each command, validates its reply and keeps the
//! receipt alive even when the caller stops waiting for it.
#[cfg(test)]
mod tests;
use std::sync::atomic::{AtomicU8, Ordering};

use pyo3::prelude::*;

use crate::failure::Failure;
use crate::wire::{Wire, packet};

/// The caller's intent; a failed savepoint can force rollback on normal exit.
#[derive(Clone, Copy)]
pub(crate) enum Action {
    Begin,
    Commit,
    Rollback,
}

enum Start {
    Begin,
    Configured(Box<[u8]>),
    Savepoint,
}

/// One control per transaction or savepoint. There are no Python back-references.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct TransactionControl {
    start: Start,
    receipt: AtomicU8,
}

const PENDING_COMMIT_OR_RELEASE: u8 = 1;
const PENDING_ROLLBACK: u8 = 2;

#[pymethods]
impl TransactionControl {
    #[new]
    #[pyo3(signature=(isolation=None, read_only=None, deferrable=None))]
    fn new(
        isolation: Option<&str>,
        read_only: Option<bool>,
        deferrable: Option<bool>,
    ) -> PyResult<Self> {
        if isolation.is_none() && read_only.is_none() && deferrable.is_none() {
            return Ok(Self::with_start(Start::Begin));
        }
        // Validate at declaration, not after checking out a pool session. There
        // is no arbitrary SQL interpolation, including from string subclasses.
        let mut sql = String::from("BEGIN");
        if let Some(level) = isolation {
            sql.push_str(" ISOLATION LEVEL ");
            sql.push_str(match level {
                "read_uncommitted" => "READ UNCOMMITTED",
                "read_committed" => "READ COMMITTED",
                "repeatable_read" => "REPEATABLE READ",
                "serializable" => "SERIALIZABLE",
                _ => {
                    return Err(
                        Failure::Input("unsupported transaction isolation").python(false, false)
                    );
                },
            });
        }
        if let Some(read_only) = read_only {
            sql.push_str(if read_only {
                " READ ONLY"
            } else {
                " READ WRITE"
            });
        }
        if let Some(deferrable) = deferrable {
            sql.push_str(if deferrable {
                " DEFERRABLE"
            } else {
                " NOT DEFERRABLE"
            });
        }
        let query =
            packet(Some(b'Q'), &[sql.as_bytes(), b"\0"]).map_err(|e| e.python(false, false))?;
        Ok(Self::with_start(Start::Configured(
            query.into_boxed_slice(),
        )))
    }
    #[staticmethod]
    const fn savepoint() -> Self {
        Self::with_start(Start::Savepoint)
    }
    #[getter]
    fn outcome(&self) -> Option<&'static str> {
        match self.receipt.load(Ordering::Acquire) {
            b'C' => Some("committed"),
            b'R' => Some("rolled_back"),
            b'S' => Some("released"),
            _ => None,
        }
    }
}

impl TransactionControl {
    const fn with_start(start: Start) -> Self {
        Self {
            start,
            receipt: AtomicU8::new(0),
        }
    }
    pub(crate) const fn nested(&self) -> bool {
        matches!(self.start, Start::Savepoint)
    }
    /// A complete write and flush allows a bounded read of a late receipt. A
    /// partial write is possibly sent too, but must never be resumed on cancel.
    pub(crate) fn flushed(&self) -> bool {
        self.receipt.load(Ordering::Acquire) != 0
    }
    /// Only COMMIT and RELEASE can spend a new cleanup allowance on a late
    /// receipt. ROLLBACK (including an aborted savepoint's implicit ROLLBACK
    /// TO) is already cleanup. A definitive tag needs no further waiting.
    #[cfg(unix)]
    pub(crate) fn awaiting_commit_or_release(&self) -> bool {
        self.receipt.load(Ordering::Acquire) == PENDING_COMMIT_OR_RELEASE
    }
    pub(crate) fn report(&self, counters: &crate::metrics::Counters) {
        use crate::metrics::Event;
        if !self.nested() && self.flushed() {
            counters.add(
                match self.outcome() {
                    Some("committed") => Event::Committed,
                    Some("rolled_back") => Event::RolledBack,
                    _ => Event::Unknown,
                },
                1,
            );
        }
    }
    pub(crate) async fn execute(
        &self,
        wire: &mut Wire,
        action: Action,
    ) -> Result<(), (Failure, bool)> {
        let command = match (&self.start, action) {
            (Start::Begin, Action::Begin) => Command::Begin(BEGIN),
            (Start::Configured(query), Action::Begin) => Command::Begin(query),
            (Start::Savepoint, Action::Begin) => Command::Savepoint,
            // RELEASE cannot succeed in a failed subtransaction. Undo only
            // this savepoint, without discarding the enclosing transaction.
            (Start::Savepoint, Action::Commit)
                if !wire.session_observation().transaction_failed() =>
            {
                Command::Release
            },
            (Start::Savepoint, Action::Rollback | Action::Commit) => Command::RollbackTo,
            (_, Action::Commit) => Command::Commit,
            (_, Action::Rollback) => Command::Rollback,
        };
        // Admission precedes the first possible write, not its acknowledgement.
        wire.admit_target().map_err(|e| (e, false))?;
        wire.send(command.query()).await.map_err(|e| (e, true))?;
        if command.finishes() {
            let pending = if matches!(command, Command::Commit | Command::Release) {
                PENDING_COMMIT_OR_RELEASE
            } else {
                PENDING_ROLLBACK
            };
            self.receipt.store(pending, Ordering::Release);
        }
        self.receive(wire, command).await.map_err(|e| (e, true))?;
        // A successful finish guarantees the requested effect. Only classify
        // a substituted rollback after synchronization: never mask a server
        // error, missing RELEASE or lost ReadyForQuery with this diagnosis.
        if matches!(action, Action::Commit) && self.receipt.load(Ordering::Acquire) == b'R' {
            let message = if self.nested() {
                "PostgreSQL aborted the savepoint; scope rolled back"
            } else {
                "PostgreSQL rolled back the aborted transaction instead of committing"
            };
            return Err((Failure::RolledBack(message), true));
        }
        Ok(())
    }
    async fn receive(&self, wire: &mut Wire, command: Command<'_>) -> Result<(), Failure> {
        let mut expected = command.tags();
        let mut error = None;
        loop {
            let (tag, len) = wire.header().await?;
            match tag {
                b'N' => wire.notice(len).await?,
                b'A' => wire.skip(len).await?,
                b'C' if error.is_none() => {
                    let Some((&next, rest)) = expected.split_first() else {
                        return Err(UNEXPECTED);
                    };
                    let mut buffer = [0; b"SAVEPOINT\0".len()];
                    let text = wire.read_control_tag(len, &mut buffer).await?;
                    // COMMIT in an aborted transaction responds with ROLLBACK.
                    if text != next && !(next == "COMMIT" && text == "ROLLBACK") {
                        return Err(UNEXPECTED);
                    }
                    wire.observe_command_tag(text);
                    // The first acknowledgement is definitive, even on loss of
                    // ReadyForQuery or of RELEASE following ROLLBACK TO.
                    if command.finishes() && expected.len() == command.tags().len() {
                        let outcome = match text {
                            "COMMIT" => b'C',
                            "ROLLBACK" => b'R',
                            "RELEASE" => b'S',
                            _ => return Err(UNEXPECTED),
                        };
                        self.receipt.store(outcome, Ordering::Release);
                    }
                    expected = rest;
                },
                b'E' if error.is_none() && !expected.is_empty() => {
                    let response = Failure::server(&wire.payload(len).await?);
                    // Idle-in-transaction termination precedes execution of the
                    // next command. This FATAL has no following ReadyForQuery.
                    if command.finishes()
                        && let Err(Failure::Server { code, .. }) = &response
                        && code == "25P03"
                    {
                        self.receipt.store(b'R', Ordering::Release);
                    }
                    error = Some(response?);
                },
                b'Z' => {
                    let status = wire.read_status(len).await?;
                    if let Some(error) = error {
                        if status == b'I' && command.finishes() {
                            // E.g. a deferred constraint error has no command tag.
                            self.receipt.store(b'R', Ordering::Release);
                        }
                        return Err(error);
                    }
                    if !expected.is_empty() || status != command.status() {
                        return Err(UNEXPECTED);
                    }
                    if status == b'T' {
                        // Both ROLLBACK and ROLLBACK TO have a ROLLBACK tag.
                        // Resume watching the parent only after synchronization.
                        wire.session_observation().begin_observation();
                    }
                    return Ok(());
                },
                _ => return Err(UNEXPECTED),
            }
        }
    }
}

const UNEXPECTED: Failure = Failure::Protocol("unexpected PostgreSQL transaction response");

#[derive(Clone, Copy)]
enum Command<'a> {
    Begin(&'a [u8]),
    Savepoint,
    Commit,
    Rollback,
    Release,
    RollbackTo,
}
impl<'a> Command<'a> {
    const fn finishes(self) -> bool {
        !matches!(self, Self::Begin(_) | Self::Savepoint)
    }
    const fn status(self) -> u8 {
        match self {
            Self::Commit | Self::Rollback => b'I',
            Self::Begin(_) | Self::Savepoint | Self::Release | Self::RollbackTo => b'T',
        }
    }
    const fn tags(self) -> &'static [&'static str] {
        match self {
            Self::Begin(_) => &["BEGIN"],
            Self::Savepoint => &["SAVEPOINT"],
            Self::Commit => &["COMMIT"],
            Self::Rollback => &["ROLLBACK"],
            Self::Release => &["RELEASE"],
            Self::RollbackTo => &["ROLLBACK", "RELEASE"],
        }
    }
    const fn query(self) -> &'a [u8] {
        match self {
            Self::Begin(bytes) => bytes,
            Self::Savepoint => SAVEPOINT,
            Self::Commit => COMMIT,
            Self::Rollback => ROLLBACK,
            Self::Release => RELEASE,
            Self::RollbackTo => ROLLBACK_TO,
        }
    }
}

// A Simple Query has a type byte, a length including the length field,
// and a NUL-terminated SQL string. Frame constant commands once at compile time.
macro_rules! query {
    ($sql:expr) => {{
        const SQL: &[u8] = concat!($sql, "\0").as_bytes();
        const BYTES: [u8; 5 + SQL.len()] = {
            let mut bytes = [0; 5 + SQL.len()];
            bytes[0] = b'Q';
            let (header, body) = bytes.split_at_mut(5);
            let (_, size) = header.split_at_mut(1);
            size.copy_from_slice(&((4 + SQL.len()) as u32).to_be_bytes());
            body.copy_from_slice(SQL);
            bytes
        };
        &BYTES
    }};
}
const BEGIN: &[u8] = query!("BEGIN");
const COMMIT: &[u8] = query!("COMMIT");
const ROLLBACK: &[u8] = query!("ROLLBACK");
// PostgreSQL resolves a repeated name to the innermost active savepoint.
const SAVEPOINT: &[u8] = query!("SAVEPOINT __gres_scope");
const RELEASE: &[u8] = query!("RELEASE SAVEPOINT __gres_scope");
const ROLLBACK_TO: &[u8] =
    query!("ROLLBACK TO SAVEPOINT __gres_scope; RELEASE SAVEPOINT __gres_scope");
