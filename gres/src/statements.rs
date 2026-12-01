//! Bounded protocol preparation. A held backend can reuse its descriptor; a transaction proxy can only track a name.
use std::hash::{BuildHasher as _, RandomState};
use std::sync::{Arc, Mutex};

use bytes::BytesMut;
use postgres_protocol::message::frontend as fe;

use crate::failure::Failure;
use crate::metrics::Event;
use crate::query::{self, Boundary, Description, ResultMode, Statement, Target};
use crate::wire::{Observation, Wire};

/// These are bounds on optional retained SQL, not limits on accepted SQL.
const SLOTS: usize = 64;
const MAX_SQL: usize = 16 * 1024;
const MAX_SIGNATURE: usize = 64 * 1024;
#[derive(Default)]
struct Slot {
    candidate: Option<u64>,
    entry: Option<Arc<Entry>>,
}
struct Entry {
    sql: String,
    name: Arc<str>,
    cached: Option<(ResultMode, u64, Arc<query::Signature>)>,
}
/// Each slot has one owner. A collision evicts a preparation, never changes the SQL selected.
/// Names are never recycled within a client, even after eviction or a failed Parse.
pub(crate) struct Statements {
    slots: Box<[Slot; SLOTS]>,
    hash: RandomState,
    next: u64,
}
impl Default for Statements {
    fn default() -> Self {
        Self {
            slots: Box::new(std::array::from_fn(|_| Slot::default())),
            hash: RandomState::new(),
            next: 0,
        }
    }
}
/// The actual protocol boundary matters on caller-side conversion or rejection: a cache
/// hit sent nothing, even when the caller requested a dependent description.
pub(crate) async fn describe(
    wire: &mut Wire,
    sql: String,
    result: ResultMode,
    boundary: Boundary,
    session_affinity: bool,
    tracked: Option<&mut Option<Statements>>,
) -> Result<(Description, Boundary), Failure> {
    let description = match tracked {
        Some(_) if session_affinity => {
            let observation = Arc::clone(wire.session_observation());
            return observation
                .session_statements
                .describe(wire, sql, result, boundary)
                .await;
        },
        Some(cache) if !wire.in_transaction() => {
            cache
                .get_or_insert_with(Statements::default)
                .describe(wire, sql, result, boundary)
                .await?
        },
        _ if session_affinity || wire.in_transaction() => {
            query::describe(wire, Statement::Unnamed(&sql), result, boundary).await?
        },
        _ => query::describe_released(wire, sql, result, boundary).await?,
    };
    Ok((description, boundary))
}
impl Statements {
    fn name(&mut self) -> Result<Arc<str>, Failure> {
        self.next = self
            .next
            .checked_add(1)
            .ok_or(Failure::Protocol("exhausted statement identifiers"))?;
        Ok(format!("__gres_{:016x}_{:x}", self.hash.hash_one(0_u8), self.next).into())
    }
    /// Only a proxy promising named protocol tracking can retain names across idle Sync.
    async fn describe(
        &mut self,
        wire: &mut Wire,
        sql: String,
        mode: ResultMode,
        boundary: Boundary,
    ) -> Result<Description, Failure> {
        if sql.len() > MAX_SQL {
            wire.count(Event::StatementBypass);
            return query::describe_released(wire, sql, mode, boundary).await;
        }
        let index = self.hash.hash_one(&sql) as usize % SLOTS;
        let slot = &mut self
            .slots
            .get_mut(index)
            .expect("index modulo slot count")
            .entry;
        if let Some(entry) = slot
            && entry.sql == sql
        {
            let result = query::describe(wire, Statement::Named(&entry.name), mode, boundary).await;
            match result {
                Ok(mut description) => {
                    wire.count(Event::StatementHit);
                    description.target = Target::Tracked(Arc::clone(&entry.name));
                    return Ok(description);
                },
                Err(error) => {
                    if matches!(&error, Failure::Server {code,..} if code == "26000") {
                        wire.count(Event::StatementStale);
                        *slot = None;
                    }
                    return Err(error);
                },
            }
        }
        wire.count(Event::StatementMiss);
        let old = slot.take();
        if old.is_some() {
            wire.count(Event::StatementEvicted);
        }
        let name = self.name()?;
        let mut registered = false;
        let result = query::describe(
            wire,
            Statement::Register {
                sql: &sql,
                name: &name,
                registered: &mut registered,
                evict: old.as_ref().map(|old| &*old.name),
            },
            mode,
            boundary,
        )
        .await;
        if registered {
            self.slots
                .get_mut(index)
                .expect("index modulo slot count")
                .entry = Some(Arc::new(Entry {
                sql,
                name: Arc::clone(&name),
                cached: None,
            }));
        }
        result.map(|mut desc| {
            desc.target = Target::Tracked(name);
            desc
        })
    }
}
/// Only discard-only commands may skip result admission on an untracked proxy. Retain
/// built-in input types, never a backend name or a result layout to decode on another backend.
/// The worker owns these slots. Explicit invalidation can race the first description, so
/// snapshot the generation before sending it, not when publishing its result.
pub(crate) struct CommandTypes {
    slots: [Option<(String, u64, Arc<query::Signature>)>; SLOTS],
    hash: RandomState,
}
impl Default for CommandTypes {
    fn default() -> Self {
        Self {
            slots: std::array::from_fn(|_| None),
            hash: RandomState::new(),
        }
    }
}
impl CommandTypes {
    pub(crate) async fn describe(
        &mut self,
        wire: &mut Wire,
        sql: String,
    ) -> Result<Description, Failure> {
        let mode = ResultMode::Discard;
        let boundary = Boundary::Checkpoint;
        if sql.len() > MAX_SQL {
            return query::describe_released(wire, sql, mode, boundary).await;
        }
        let generation = wire.statement_generation();
        let slot = self
            .slots
            .get_mut(self.hash.hash_one(&sql) as usize % SLOTS)
            .expect("index modulo slot count");
        if let Some((key, epoch, signature)) = slot
            && *epoch == generation
            && *key == sql
        {
            return Ok(Description {
                origins: None,
                signature: Arc::clone(signature),
                target: Target::Inferred(sql, generation),
            });
        }
        let desc = query::describe_released(wire, sql, mode, boundary).await?;
        if let Target::Released(sql) = &desc.target
            && desc.retained_bytes() <= MAX_SIGNATURE
            && desc
                .params
                .iter()
                .all(|&id| crate::rows::Codec::from_oid(id).is_some())
        {
            *slot = Some((sql.clone(), generation, Arc::clone(&desc.signature)));
        }
        Ok(desc)
    }
}
/// An immutable statement reference admitted on the caller. The worker still owns Close and Bind.
pub(crate) struct Cached {
    entry: Arc<Entry>,
    slot: usize,
}
impl Cached {
    pub(crate) fn name(&self) -> &str {
        &self.entry.name
    }
    pub(crate) fn sql(&self) -> &str {
        &self.entry.sql
    }
    pub(crate) fn current(&self, wire: &Wire, catalog_dependent: bool) -> Result<bool, Failure> {
        let obs = wire.session_observation();
        if self
            .entry
            .cached
            .as_ref()
            .is_none_or(|(_, generation, _)| *generation != obs.statement_generation())
        {
            // An ALTER TYPE can change a composite's fields without changing its OID.
            // A new statement description alone cannot validate a converted catalog value.
            return if catalog_dependent {
                Err(Failure::Shape(
                    "type metadata invalidated during conversion",
                ))
            } else {
                Ok(false)
            };
        }
        Ok(obs
            .session_statements
            .0
            .lock()
            .expect("statement cache")
            .as_ref()
            .and_then(|t| t.slots.get(self.slot)?.entry.as_ref())
            .is_some_and(|e| Arc::ptr_eq(e, &self.entry)))
    }
}
/// Execute a statement-cache hit through its registered name, and count it.
fn execute_hit(wire: &Wire, mut desc: Description) -> Description {
    if let Target::Cached(hit) = &desc.target {
        desc.target = Target::Prepared(Arc::clone(&hit.entry.name), None);
    }
    wire.count(Event::StatementHit);
    desc
}
/// Admit a hit the caller read on its own thread, if the same entry still holds its slot at
/// the current generation. This replaces the worker's own lookup; `None` means describe anew.
pub(crate) fn admit_hit(wire: &Wire, desc: Description) -> Option<Description> {
    let Target::Cached(hit) = &desc.target else {
        return None;
    };
    matches!(hit.current(wire, false), Ok(true)).then(|| execute_hit(wire, desc))
}
/// Only a session-affine worker publishes entries. Lock scopes contain no I/O or Python callbacks.
#[derive(Default)]
pub(crate) struct SessionStatements(Mutex<Option<Statements>>);
impl SessionStatements {
    pub(crate) fn reset(&self) {
        if let Some(t) = self.0.lock().expect("statement cache").as_mut() {
            t.slots.fill_with(Slot::default);
        }
    }
    pub(crate) fn lookup(
        &self,
        sql: &str,
        mode: ResultMode,
        observation: &Observation,
    ) -> Option<Description> {
        if sql.len() > MAX_SQL {
            return None;
        }
        let locked = self.0.lock().expect("statement cache");
        let t = locked.as_ref()?;
        let hash = t.hash.hash_one((sql, mode));
        let index = hash as usize % SLOTS;
        let slot = t.slots.get(index)?;
        let e = slot.entry.as_ref()?;
        let (m, g, sig) = e.cached.as_ref()?;
        if *m != mode || *g != observation.statement_generation() || e.sql != sql {
            return None;
        }
        let signature = Arc::clone(sig);
        let entry = Arc::clone(e);
        drop(locked);
        Some(Description {
            origins: None,
            signature,
            target: Target::Cached(Cached { entry, slot: index }),
        })
    }
    async fn describe(
        &self,
        wire: &mut Wire,
        sql: String,
        mode: ResultMode,
        boundary: Boundary,
    ) -> Result<(Description, Boundary), Failure> {
        if sql.len() > MAX_SQL {
            wire.count(Event::StatementBypass);
            return Ok((
                query::describe(wire, Statement::Unnamed(&sql), mode, boundary).await?,
                boundary,
            ));
        }
        if let Some(desc) = self.lookup(&sql, mode, wire.session_observation()) {
            return Ok((execute_hit(wire, desc), Boundary::Checkpoint));
        }
        wire.count(Event::StatementMiss);
        let (hash, index, registration) = {
            let mut lock = self.0.lock().expect("statement cache");
            let t = lock.get_or_insert_with(Statements::default);
            let hash = t.hash.hash_one((&sql, mode));
            let index = hash as usize % SLOTS;
            let slot = t.slots.get_mut(index).expect("slot index");
            let registration = if slot.candidate == Some(hash) {
                let old = slot.entry.take();
                Some((old, t.name()?))
            } else {
                None
            };
            drop(lock);
            (hash, index, registration)
        };
        let Some((old, name)) = registration else {
            let desc = query::describe(wire, Statement::Unnamed(&sql), mode, boundary).await?;
            self.0
                .lock()
                .expect("statement cache")
                .as_mut()
                .expect("initialized table")
                .slots
                .get_mut(index)
                .expect("slot index")
                .candidate = (desc.retained_bytes() <= MAX_SIGNATURE).then_some(hash);
            return Ok((desc, boundary));
        };
        if old.is_some() {
            wire.count(Event::StatementEvicted);
        }
        let generation = wire.statement_generation();
        let mut registered = false;
        match query::describe(
            wire,
            Statement::Register {
                sql: &sql,
                name: &name,
                registered: &mut registered,
                evict: old.as_ref().map(|old| &*old.name),
            },
            mode,
            boundary,
        )
        .await
        {
            Ok(mut desc) => {
                let cached = (desc.retained_bytes() <= MAX_SIGNATURE)
                    .then(|| (mode, generation, Arc::clone(&desc.signature)));
                let mut lock = self.0.lock().expect("statement cache");
                let slot = lock
                    .as_mut()
                    .expect("initialized table")
                    .slots
                    .get_mut(index)
                    .expect("slot index");
                slot.candidate = cached.as_ref().map(|_| hash);
                slot.entry = Some(Arc::new(Entry {
                    sql,
                    name: Arc::clone(&name),
                    cached,
                }));
                drop(lock);
                desc.target = Target::Prepared(name, None);
                Ok((desc, boundary))
            },
            Err(e) => {
                if registered && !e.retires() {
                    close(wire, &name).await?;
                }
                Err(e)
            },
        }
    }
}
/// Build one explicit session-local statement and release it on a post-Parse admission failure.
pub(crate) async fn prepare(
    wire: &mut Wire,
    sql: &str,
    named: bool,
    checks: Option<pyo3::Py<crate::literal::LiteralChecks>>,
) -> Result<Description, Failure> {
    if let Some(checks) = &checks {
        checks.get().confirm(wire).await?;
    }
    let name: Arc<str> = format!("__gres_q_{:032x}", rand::random::<u128>()).into();
    let mut registered = false;
    match query::describe(
        wire,
        Statement::Register {
            sql,
            name: &name,
            registered: &mut registered,
            evict: None,
        },
        ResultMode::RowsOrCommand { named },
        Boundary::Checkpoint,
    )
    .await
    {
        Ok(mut desc) => {
            wire.session_observation().opened_explicit_statement();
            desc.target = Target::Prepared(name, checks);
            Ok(desc)
        },
        Err(error) => {
            if registered && !error.retires() {
                close(wire, &name).await?;
            }
            Err(error)
        },
    }
}
/// Release a standalone statement. A user may already have deallocated it.
pub(crate) async fn close(wire: &mut Wire, name: &str) -> Result<(), Failure> {
    let mut buf = BytesMut::new();
    fe::close(b'S', name, &mut buf)?;
    fe::sync(&mut buf);
    wire.send(&buf).await?;
    let mut closed = false;
    loop {
        let (tag, len) = wire.header().await?;
        match tag {
            b'3' if len == 0 => closed = true,
            b'E' => {
                let err = Failure::server(&wire.payload(len).await?)?;
                if matches!(&err, Failure::Server {code,..} if code == "26000") {
                    closed = true;
                } else {
                    return Err(Failure::Protocol("could not release prepared statement"));
                }
            },
            b'Z' if closed => {
                return wire.read_status(len).await.map(drop);
            },
            b'N' => wire.notice(len).await?,
            b'A' => wire.skip(len).await?,
            _ => {
                return Err(Failure::Protocol(
                    "unexpected tracked statement close response",
                ));
            },
        }
    }
}
