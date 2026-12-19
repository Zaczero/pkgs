//! A defer or hook can be emitted at several exits. Its own declarations
//! belong to that copy, including when a nested action reads them later.
//! Keep the lexical lookup path separate from runtime address capture.
use super::*;

jai_core::define_index!(pub(in super::super) struct BindingsId, unordered);

struct Bindings {
    outer: Option<BindingsId>,
    slots: FxHashMap<(FrameId, LocalSlotId), PlaceId>,
}

#[derive(Clone, Copy)]
enum Layer {
    Inherited(Option<BindingsId>),
    Own(BindingsId),
}

struct Replay {
    frames: usize,
    layer: Layer,
}

#[derive(Default)]
pub(super) struct Locals {
    active: Option<Replay>,
    layers: IndexVec<BindingsId, Bindings>,
}

impl Body<'_, '_, '_> {
    pub(in super::super) fn with_deferred_bindings<T>(
        &mut self,
        outer: Option<BindingsId>,
        lower: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let saved = self.repeated.bindings.active.replace(Replay {
            frames: self.suspended.len(),
            layer: Layer::Inherited(outer),
        });
        let result = lower(self);
        self.repeated.bindings.active = saved;
        result
    }

    pub(in super::super) fn deferred_bindings(&self) -> Option<BindingsId> {
        match self.repeated.bindings.active.as_ref()?.layer {
            Layer::Inherited(outer) => outer,
            Layer::Own(id) => Some(id),
        }
    }

    pub(in super::super) fn bind_local(&mut self, slot: LocalSlotId, place: PlaceId) {
        let bindings = &mut self.repeated.bindings;
        // New child frames already have disjoint locals. In particular a
        // default recipe can release its frame IDs as soon as it returns.
        if let Some(copy) = &mut bindings.active
            && self.frame_id.index() < copy.frames
        {
            let id = match copy.layer {
                Layer::Inherited(outer) => {
                    let id = bindings.layers.push(Bindings {
                        outer,
                        slots: FxHashMap::default(),
                    });
                    copy.layer = Layer::Own(id);
                    id
                },
                Layer::Own(id) => id,
            };
            bindings.layers[id]
                .slots
                .insert((self.frame_id, slot), place);
        } else {
            self.frame.locals[slot] = Some(place);
        }
    }

    pub(in super::super) fn bound_local(&self, slot: LocalSlotId) -> Option<PlaceId> {
        let mut layer = self.deferred_bindings();
        while let Some(id) = layer {
            let bindings = &self.repeated.bindings.layers[id];
            if let Some(&place) = bindings.slots.get(&(self.frame_id, slot)) {
                return Some(place);
            }
            layer = bindings.outer;
        }
        self.frame.locals.get(slot).copied().flatten()
    }
}
