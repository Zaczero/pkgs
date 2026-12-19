//! While a caller is suspended, all exports from one invocation share a
//! registration order. If any can recur, keep the whole sequence on one
//! stack: an action may post to a more distant caller after its loop ends.
//! Acyclic invocations use only statically ordered guarded actions.
use expansion::FrameId;
use jai_jir::StorageScopeId;

use super::*;

mod bindings;
pub(super) use bindings::BindingsId;
mod captures;
mod drain;
mod storage;
pub(super) use storage::ResourceId;

#[derive(Default)]
pub(super) struct Cycles<'a>(FxHashMap<(Instance<'a>, CleanupCycle), bool>);

impl<'a> Cycles<'a> {
    pub(super) fn require(&mut self, body: &'a CheckedBody, cycle: CleanupCycle, locals: bool) {
        *self.0.entry((Instance(body), cycle)).or_default() |= locals;
    }
}

#[derive(Default)]
pub(super) struct Repeated {
    active: Vec<StorageScopeId>,
    groups: Vec<Group>,
    sites: Vec<Site>,
    reading: Option<Environment>,
    bindings: bindings::Locals,
    homes: captures::Homes,
    origins: FxHashMap<PlaceId, PlaceId>,
    drains: Vec<drain::Drain>,
    // A spliced Once action still resolves names and targets in its authored
    // frame, but work it posts to that same scope goes on the executing stack.
    moved_once: Vec<(FrameId, FrameId)>,
    resources: IndexVec<ResourceId, storage::Resource>,
    publications: Vec<storage::Publication>,
}

struct Group {
    frame: FrameId,
    cycle: CleanupCycle,
    // Checked destination and capture owner, not the marker's execution frame.
    owner: FrameId,
    head: PlaceId,
    entry: BlockId,
    locals: bool,
    exports_cells: bool,
    sites: Vec<SiteId>,
    tags: usize,
    resource: Option<ResourceId>,
    // Groups that outlive this one are visible when an action posts work
    // to a more distant caller, even after the registering loop is over.
    enclosing: Vec<StorageScopeId>,
    // Early exits are patched once all possible registrations are known.
    collecting: Option<Vec<(BlockId, BlockId)>>,
}

pub(super) struct CleanupDestination {
    pub(super) lexical: FrameId,
    pub(super) owner: FrameId,
    pub(super) child: FrameId,
    pub(super) scope: Option<StorageScopeId>,
}

#[derive(Clone, Copy)]
pub(super) enum Action {
    Defer(DeferredStmt),
    Restore(ValueId),
}

// Every site starts a distinct continuation block in the same JIR function.
jai_core::define_index!(pub(super) struct SiteId, unordered);

struct Site {
    action: Action,
    owner: FrameId,
    register: BlockId,
    // Declarations inside the cleanup are not captured.
    places: usize,
    parent: Option<Environment>,
    destination: Destination,
    captures: Vec<captures::Capture>,
}

#[derive(Clone, Copy)]
enum Destination {
    Once,
    Repeated { scope: StorageScopeId, tag: usize },
}

#[derive(Clone, Copy)]
struct Environment {
    site: SiteId,
    record: Option<ValueId>,
}

const PREVIOUS: usize = 0;
const TAG: usize = 1;
pub(super) const FIELDS: usize = 2;

impl Repeated {
    pub(super) fn in_cycle(&self) -> bool {
        !self.active.is_empty()
    }

    fn group(&self, id: StorageScopeId) -> &Group {
        &self.groups[id.0 as usize]
    }
    fn group_mut(&mut self, id: StorageScopeId) -> &mut Group {
        &mut self.groups[id.0 as usize]
    }
}

impl Body<'_, '_, '_> {
    /// Reserve the destination before any registration. A return preceding
    /// the first site in source order can owe work from a previous iteration.
    pub(super) fn with_cycle<T>(
        &mut self,
        cycle: CleanupCycle,
        lower: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let Some(&locals) = self
            .inline
            .cycles
            .0
            .get(&(Instance(self.frame.checked), cycle))
        else {
            return lower(self);
        };
        let owner = match cycle {
            CleanupCycle::Invocation => self.ancestor(1)?,
            CleanupCycle::WhileTest(_) => self.frame_id,
        };
        let scope = StorageScopeId(self.repeated.groups.len() as u32);
        // Sibling control flow can skip this invocation but still exit its owner.
        let head = self.pointer_slot(BlockId(0), TypeId::PTR_VOID)?;
        self.repeated.groups.push(Group {
            frame: self.frame_id,
            cycle,
            owner,
            head,
            entry: self.here()?,
            locals,
            exports_cells: false,
            tags: 0,
            resource: None,
            collecting: Some(Vec::new()),
            enclosing: self.repeated.active.clone(),
            sites: vec![],
        });
        // A single repeated drain can also lend bindings to a one-shot
        // caller action. Plan its exits before we see any registrations.
        if locals {
            self.repeated.drain_resource(scope);
        }
        self.repeated.active.push(scope);
        self.with_capture(owner, |this, _| {
            this.frame.cleanups.push(Cleanup::Drain(scope));
            Ok(())
        })?;
        let result = lower(self);
        self.repeated.active.pop();
        let exits = self
            .repeated
            .group_mut(scope)
            .collecting
            .take()
            .expect("open cycle");
        if !exits.is_empty() {
            let saved = self.block;
            self.with_capture(owner, |this, _| {
                let index = this
                    .frame
                    .cleanups
                    .iter()
                    .position(|c| matches!(c, Cleanup::Drain(id) if *id == scope))
                    .ok_or(invalid("missing caller cleanup"))?;
                let suffix = this.frame.cleanups.split_off(index);
                for (from, next) in exits {
                    this.block = Some(from);
                    this.drain(scope)?;
                    this.branch(next, vec![])?;
                }
                this.frame.cleanups.extend(suffix);
                Ok(())
            })?;
            self.block = saved;
        }
        result
    }

    pub(super) fn cleanup_destination(
        &self,
        depth: u8,
        cycle: Option<CleanupCycle>,
    ) -> Result<CleanupDestination> {
        if depth == 0 {
            return Ok(CleanupDestination {
                lexical: self.frame_id,
                owner: self.frame_id,
                child: self.frame_id,
                scope: None,
            });
        }
        let child = self.ancestor(depth - 1)?;
        let owner = self
            .frame_at(child)
            .parent
            .ok_or(invalid("missing cleanup owner"))?;
        // A single-shot sibling also joins a repeated invocation. Never fold
        // a while body's cleanups into that same owner's condition stack.
        let boundary = cycle.unwrap_or(CleanupCycle::Invocation);
        let frame = match boundary {
            CleanupCycle::Invocation => child,
            CleanupCycle::WhileTest(_) => owner,
        };
        let scope = self.repeated.active.iter().rev().copied().find(|&id| {
            let group = self.repeated.group(id);
            group.frame == frame && group.cycle == boundary
        });
        if cycle.is_some() && scope.is_none() {
            return Err(invalid("missing activation for a repeated cleanup"));
        }
        let lexical = owner;
        let owner = if scope.is_none() {
            self.repeated
                .moved_once
                .iter()
                .rev()
                .find_map(|&(lexical, executing)| (lexical == owner).then_some(executing))
                .unwrap_or(owner)
        } else {
            owner
        };
        Ok(CleanupDestination {
            lexical,
            owner,
            child,
            scope,
        })
    }

    pub(super) fn register(&mut self, scope: StorageScopeId, action: Action) -> Result<()> {
        self.capture_site(Some(scope), action, self.repeated.group(scope).owner)?;
        Ok(())
    }

    pub(super) fn capture_site(
        &mut self,
        scope: Option<StorageScopeId>,
        action: Action,
        owner: FrameId,
    ) -> Result<SiteId> {
        let register = self.here()?;
        let id = SiteId::from_u32(
            self.repeated
                .sites
                .len()
                .try_into()
                .expect("site within block domain"),
        );
        let destination = if let Some(scope) = scope {
            let group = self.repeated.group_mut(scope);
            let tag = group.tags;
            group.tags += 1;
            if let Some(drain) = self
                .repeated
                .drains
                .iter_mut()
                .rev()
                .find(|d| d.scope == scope)
            {
                // The arm is reachable only from this copy of the drain.
                drain.pending.push(id);
            } else {
                self.repeated.group_mut(scope).sites.push(id);
            }
            Destination::Repeated { scope, tag }
        } else {
            Destination::Once
        };
        self.repeated.sites.push(Site {
            action,
            owner,
            register,
            places: self.builder.draft().places.len(),
            parent: self.repeated.reading,
            destination,
            captures: vec![],
        });
        // Complete the registration after all exits have disclosed their
        // actual captures. The following code cannot precede those stores.
        let next = self.builder.create_block();
        self.branch(next, vec![])?;
        self.block = Some(next);
        Ok(id)
    }

    pub(super) fn run_site(&mut self, site: SiteId, record: Option<ValueId>) -> Result<()> {
        let registered = &self.repeated.sites[site.index()];
        match registered.action {
            Action::Restore(_) => {
                let node = self.record_tail(record.expect("repeated restore"), FIELDS)?;
                self.restore_context(ContextRestore::Linked(node))
            },
            Action::Defer(stmt) => {
                let moved = matches!(registered.destination, Destination::Once)
                    && registered.owner != self.frame_id;
                if moved {
                    self.repeated
                        .moved_once
                        .push((registered.owner, self.frame_id));
                }
                let prev = self.repeated.reading.replace(Environment { site, record });
                let result = self.run_deferred(stmt);
                self.repeated.reading = prev;
                if moved {
                    self.repeated.moved_once.pop();
                }
                result
            },
        }
    }
}
