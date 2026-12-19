//! Definite-initialization analysis over places.

use std::borrow::Cow;

use super::*;
use crate::dense_ids::IdMarks;

fn initialization_topological_order(function: &Function) -> Option<Vec<BlockId>> {
    if function
        .blocks
        .iter()
        .enumerate()
        .any(|(index, block)| block.id.0 as usize != index)
    {
        return None;
    }
    fn successors(block: &Block) -> impl Iterator<Item = BlockId> + '_ {
        block.terminator.iter().flat_map(terminator_successors)
    }
    let entry = function.blocks.first()?.id;
    let mut reachable = vec![false; function.blocks.len()];
    let mut pending = VecDeque::from([entry]);
    while let Some(block) = pending.pop_front() {
        let reachable = reachable.get_mut(block.0 as usize)?;
        if *reachable {
            continue;
        }
        *reachable = true;
        pending.extend(successors(function.blocks.get(block.0 as usize)?));
    }
    let mut indegree = vec![0usize; function.blocks.len()];
    for (index, block) in function.blocks.iter().enumerate() {
        if !reachable[index] {
            continue;
        }
        for target in successors(block) {
            if reachable.get(target.0 as usize).copied() == Some(true) {
                *indegree.get_mut(target.0 as usize)? += 1;
            }
        }
    }
    let mut pending = indegree
        .iter()
        .enumerate()
        .filter_map(|(index, degree)| {
            (reachable[index] && *degree == 0).then_some(BlockId(index as u32))
        })
        .collect::<VecDeque<_>>();
    let reachable_count = reachable.iter().filter(|reachable| **reachable).count();
    let mut order = Vec::with_capacity(reachable_count);
    while let Some(block) = pending.pop_front() {
        order.push(block);
        for target in successors(function.blocks.get(block.0 as usize)?) {
            if !reachable.get(target.0 as usize).copied().unwrap_or(false) {
                continue;
            }
            let degree = indegree.get_mut(target.0 as usize)?;
            *degree -= 1;
            if *degree == 0 {
                pending.push_back(target);
            }
        }
    }
    (order.len() == reachable_count).then_some(order)
}

#[derive(Clone, Debug)]
pub(crate) enum InitializationRequirement<'a> {
    /// A void marker has no payload to read. It must not count as a
    /// write to the containing storage (in particular, a union).
    Marker,
    Fields(std::rc::Rc<[&'a str]>),
    // A tagged value can be transported with just its discriminator; it may
    // have no binding or an explicitly uninitialized payload. Reads of a
    // particular payload require independent evidence.
    Union {
        members: std::rc::Rc<[&'a str]>,
        tag: Option<&'a str>,
    },
    FixedArray(u64),
}

impl InitializationRequirement<'_> {
    pub(crate) fn for_type(ty: &Type) -> Option<Self> {
        match ty {
            Type::Primitive(jai_semantic_model::PrimitiveType::Void) => Some(Self::Marker),
            Type::FixedArray { length, .. } => Some(Self::FixedArray(*length)),
            _ => None,
        }
    }
}

pub(crate) type InitializationRequirements<'a> = Vec<Option<InitializationRequirement<'a>>>;

fn requirement_at<'a, 'types>(
    requirements: &'a [Option<InitializationRequirement<'types>>],
    place: PlaceId,
) -> Option<&'a InitializationRequirement<'types>> {
    requirements.get(place.0 as usize).and_then(Option::as_ref)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum InitializationChildKey<'a> {
    Field(&'a str),
    Tag(&'a str),
    Index(u64),
}

// A transfer queries projected places after nearly every element store. Keep
// their static parent relations once so initializedness does not rescan the
// whole place table for each query.
struct InitializationIndex<'a> {
    storage_paths: Vec<Vec<InitializationProjection<'a>>>,
    representative: Vec<PlaceId>,
    parent: Vec<Option<PlaceId>>,
    child_key: Vec<Option<InitializationChildKey<'a>>>,
    ancestors: Vec<Vec<PlaceId>>,
    complete_ancestor_count: Vec<usize>,
    tagged_unions: IdMarks,
    local_copy_values: IdMarks,
    cross_block_copy_values: IdMarks,
    empty_requirements: Vec<PlaceId>,
    // Direct place whose typed storage path this read denotes, if known.
    // This redirects queries, not stores or their lifetimes.
    read_place: Vec<Option<PlaceId>>,
    // Resolve each pointer at its defining instruction, once per place.
    locations: Vec<Option<InitializationLocation<'a>>>,
}

enum LocalDefinition {
    Exact(ValueId),
    Opaque,
}

struct InitializationStores {
    sites: Vec<Option<(BlockId, u32)>>,
    direct: Vec<Vec<InstId>>,
    outside: BTreeMap<PlaceId, Vec<InstId>>,
    indirect: Vec<InstId>,
    addressed_roots: IdMarks,
    predecessors: Vec<Vec<BlockId>>,
}

impl InitializationStores {
    fn new(function: &Function) -> Self {
        let mut stores = Self {
            sites: vec![None; function.instructions.len()],
            direct: vec![Vec::new(); function.places.len()],
            outside: BTreeMap::new(),
            indirect: Vec::new(),
            addressed_roots: IdMarks::default(),
            predecessors: vec![Vec::new(); function.blocks.len()],
        };
        stores.addressed_roots.reset(function.places.len());
        // A callee can name shared storage without an address in this body.
        for place in &function.places {
            if !matches!(place.root, PlaceRoot::Stack | PlaceRoot::Pointer { .. }) {
                stores.addressed_roots.insert(place.storage_root.0 as usize);
            }
        }
        for block in &function.blocks {
            for successor in block.terminator.iter().flat_map(terminator_successors) {
                if let Some(preds) = stores.predecessors.get_mut(successor.0 as usize) {
                    preds.push(block.id);
                }
            }
            for (position, &id) in block.instructions.iter().enumerate() {
                let Some(slot) = stores.sites.get_mut(id.0 as usize) else {
                    continue;
                };
                *slot = Some((block.id, position as u32));
                let instruction = &function.instructions[id.0 as usize];
                match instruction.kind {
                    InstructionKind::Store { .. }
                    | InstructionKind::AtomicStoreRelease { .. }
                    | InstructionKind::AtomicCmpXchg { .. }
                    | InstructionKind::ContextLocalDefaults { .. }
                    | InstructionKind::CompileTime(CompileTimeOp::CompilerGetVersionInfo {
                        ..
                    }) => {
                        instruction
                            .kind
                            .visit_places(|place| stores.write(function, id, place));
                    },
                    InstructionKind::InlineAsm { ref region, .. } => {
                        for binding in &region.bindings {
                            if let InlineAsmBindingDestination::Place(place) = binding.destination {
                                stores.write(function, id, place);
                            }
                        }
                        stores.indirect.push(id);
                    },
                    // These may write through pointers, including earlier escapes.
                    // A direct call's local effect summary omits callee effects.
                    InstructionKind::Call { .. }
                    | InstructionKind::ByteTransfer { .. }
                    | InstructionKind::ExecutionResource(_)
                    | InstructionKind::CompileTime(CompileTimeOp::RuntimeService { .. })
                    | InstructionKind::RawBytes { .. } => stores.indirect.push(id),
                    InstructionKind::AddressOf { place, .. }
                    | InstructionKind::ArrayData { place }
                    | InstructionKind::ArrayViewFromPlace { place, .. }
                    | InstructionKind::ArrayViewFromArray { place, .. }
                    | InstructionKind::StringData { place } => {
                        if let Some(descriptor) = function.places.get(place.0 as usize)
                            && !matches!(descriptor.root, PlaceRoot::Pointer { .. })
                        {
                            stores
                                .addressed_roots
                                .insert(descriptor.storage_root.0 as usize);
                        }
                    },
                    _ => {},
                }
            }
        }
        stores
    }

    fn write(&mut self, function: &Function, id: InstId, place: PlaceId) {
        let Some(descriptor) = function.places.get(place.0 as usize) else {
            return;
        };
        if matches!(descriptor.root, PlaceRoot::Pointer { .. }) {
            self.indirect.push(id);
        } else {
            let root = descriptor.storage_root;
            self.direct
                .get_mut(root.0 as usize)
                .unwrap_or_else(|| self.outside.entry(root).or_default())
                .push(id);
        }
    }

    fn block(&self, id: InstId) -> Option<BlockId> {
        self.sites[id.0 as usize].map(|(block, _)| block)
    }

    fn direct(&self, root: PlaceId) -> &[InstId] {
        self.direct
            .get(root.0 as usize)
            .or_else(|| self.outside.get(&root))
            .map_or(&[], Vec::as_slice)
    }

    /// Merge the two store lists backwards, using block instruction order,
    /// not arena insertion order. An unaddressed root needs only its own list.
    fn before(
        &self,
        root: PlaceId,
        block: BlockId,
        position: u32,
    ) -> impl Iterator<Item = InstId> + '_ {
        let site = move |id: &InstId| self.sites[id.0 as usize];
        let earlier = |id: &InstId| site(id) < Some((block, position));
        let direct = self.direct(root);
        let mut direct = direct[..direct.partition_point(earlier)]
            .iter()
            .rev()
            .peekable();
        let end = if self.addressed_roots.contains(root.0 as usize) {
            self.indirect.partition_point(earlier)
        } else {
            0
        };
        let mut indirect = self.indirect[..end].iter().rev().peekable();
        std::iter::from_fn(move || {
            if direct.peek().and_then(|id| site(id)) > indirect.peek().and_then(|id| site(id)) {
                direct.next().copied()
            } else {
                indirect.next().copied()
            }
        })
        .take_while(move |id| self.block(*id) == Some(block))
    }

    /// Only unconditional scalar assignments can supply a pointer value.
    /// All other indexed writes are opaque barriers for the queried root.
    fn store(function: &Function, id: InstId) -> Option<(PlaceId, ValueId)> {
        match function.instructions[id.0 as usize].kind {
            InstructionKind::Store { place, value }
            | InstructionKind::AtomicStoreRelease { place, value } => Some((place, value)),
            _ => None,
        }
    }
}

impl<'a> InitializationIndex<'a> {
    fn new(
        function: &'a Function,
        requirements: &[Option<InitializationRequirement<'_>>],
        constants: Option<&ConstantInterner>,
    ) -> Self {
        // Canonicalize direct storage paths before inserting facts or meeting CFG states.
        // Different projection instructions (with or without a tag guard) can write
        // the same member on different paths.
        let storage_paths: Vec<_> = function
            .places
            .iter()
            .map(|place| initialization_storage_path(function, constants, place))
            .collect();
        let mut paths = BTreeMap::new();
        let representative = function
            .places
            .iter()
            .zip(&storage_paths)
            .map(|(place, path)| {
                *paths
                    .entry((place.storage_root, path.as_slice()))
                    .or_insert(place.id)
            })
            .collect();
        let mut parent = vec![None; function.places.len()];
        let mut child_key = vec![None; function.places.len()];
        let mut static_place = vec![true; function.places.len()];
        for (place, path) in function.places.iter().zip(&storage_paths) {
            let id = place.id.0 as usize;
            if matches!(place.root, PlaceRoot::Pointer { .. })
                || path
                    .iter()
                    .any(|step| matches!(step, InitializationProjection::Dereference(_)))
            {
                static_place[id] = false;
                continue;
            }
            if let Some(projection) = place.projections.last() {
                child_key[id] = initialization_child_key(function, constants, projection);
                parent[id] = paths
                    .get(&(place.storage_root, &path[..path.len() - 1]))
                    .copied();
            }
        }

        let mut tagged_unions = IdMarks::default();
        tagged_unions.reset(function.places.len());
        for (key, parent) in child_key.iter().zip(&parent) {
            if let (Some(InitializationChildKey::Tag(_)), Some(parent)) = (key, parent) {
                tagged_unions.insert(parent.0 as usize);
            }
        }

        let mut ancestors = vec![Vec::new(); function.places.len()];
        let mut complete_ancestor_count = vec![0; function.places.len()];
        for place in &function.places {
            let id = place.id.0 as usize;
            let mut child = place.id;
            let mut can_inherit_completion = true;
            while let Some(ancestor) = parent[child.0 as usize] {
                // A whole value written to storage covers its projections. A union
                // merely completed by child stores does not cover sibling payloads,
                // even when enclosed in another completed aggregate.
                if (tagged_unions.contains(ancestor.0 as usize)
                    || matches!(
                        requirement_at(requirements, ancestor),
                        Some(InitializationRequirement::Union { tag: Some(_), .. })
                    ))
                    && matches!(
                        function.places[child.0 as usize].projections.last(),
                        Some(Projection::Member { .. })
                    )
                {
                    can_inherit_completion = false;
                }
                ancestors[id].push(ancestor);
                if can_inherit_completion {
                    complete_ancestor_count[id] += 1;
                }
                child = ancestor;
            }
            if place.projections.len() != ancestors[id].len() {
                static_place[id] = false;
            }
        }

        let stores = InitializationStores::new(function);
        let tagged_types = function
            .places
            .iter()
            .enumerate()
            .filter_map(|(index, place)| {
                (tagged_unions.contains(index)
                    || matches!(
                        requirement_at(requirements, PlaceId(index as u32)),
                        Some(InitializationRequirement::Union { tag: Some(_), .. })
                    ))
                .then_some(place.ty)
            })
            .collect::<BTreeSet<_>>();
        let empty_requirements = requirements
            .iter()
            .enumerate()
            .filter_map(|(index, requirement)| {
                requirement
                    .as_ref()
                    .is_some_and(|requirement| {
                        requirement_is_complete(requirement, &BTreeSet::new())
                    })
                    .then_some(PlaceId(index as u32))
            })
            .collect();
        let mut local_copy_values = IdMarks::default();
        local_copy_values.reset(function.values.len());
        let mut cross_block_copy_values = IdMarks::default();
        cross_block_copy_values.reset(function.values.len());
        for inst in &function.instructions {
            let InstructionKind::Store { place, value } = inst.kind else {
                continue;
            };
            if !is_whole_stack_place(function, place) {
                continue;
            }
            let Some(ValueDefinition::Instruction { instruction, .. }) = function
                .values
                .get(value.0 as usize)
                .map(|value| value.definition)
            else {
                continue;
            };
            let Some(InstructionKind::Load { place: source }) = function
                .instructions
                .get(instruction.0 as usize)
                .map(|instruction| &instruction.kind)
            else {
                continue;
            };
            if is_whole_stack_place(function, *source)
                && tagged_types.contains(&function.places[source.0 as usize].ty)
            {
                local_copy_values.insert(value.0 as usize);
                if stores.block(inst.id) != stores.block(instruction) {
                    cross_block_copy_values.insert(value.0 as usize);
                }
            }
        }

        let mut resolver = PointerLocations {
            function,
            constants,
            stores: &stores,
            values: BTreeMap::new(),
        };
        let locations: Vec<_> = function
            .places
            .iter()
            .map(|place| resolver.place(place.id))
            .collect();
        let read_place = function
            .places
            .iter()
            .zip(&locations)
            .map(|(place, location)| {
                if static_place[place.id.0 as usize] {
                    return Some(place.id);
                }
                let location = location.as_ref()?;
                let path: Vec<_> = location
                    .projections
                    .iter()
                    .map(|projection| {
                        InitializationProjection::new(function, constants, projection)
                    })
                    .collect();
                let direct = *paths.get(&(location.storage_root, path.as_slice()))?;
                (static_place[direct.0 as usize]
                    && function.places[direct.0 as usize].ty == place.ty)
                    .then_some(direct)
            })
            .collect();
        drop(paths);

        Self {
            storage_paths,
            representative,
            parent,
            child_key,
            ancestors,
            complete_ancestor_count,
            tagged_unions,
            empty_requirements,
            local_copy_values,
            cross_block_copy_values,
            read_place,
            locations,
        }
    }
}

fn is_whole_stack_place(function: &Function, place: PlaceId) -> bool {
    function
        .places
        .get(place.0 as usize)
        .is_some_and(|place| matches!(place.root, PlaceRoot::Stack) && place.projections.is_empty())
}

fn initialization_storage_path<'a>(
    function: &Function,
    constants: Option<&ConstantInterner>,
    place: &'a Place,
) -> Vec<InitializationProjection<'a>> {
    place
        .projections
        .iter()
        .map(|projection| InitializationProjection::new(function, constants, projection))
        .collect()
}

fn initialization_child_key<'a>(
    function: &Function,
    constants: Option<&ConstantInterner>,
    projection: &'a Projection,
) -> Option<InitializationChildKey<'a>> {
    match projection {
        Projection::Member { field, .. } => Some(InitializationChildKey::Field(field)),
        Projection::Tag { field, .. } => Some(InitializationChildKey::Tag(field)),
        Projection::Index { index, .. } => {
            constant_index(function, constants?, *index).map(InitializationChildKey::Index)
        },
        Projection::Dereference { .. } => None,
    }
}

/// A readable tagged value may carry only the discriminator. An opaque ABI
/// input or independently whole-initialized local retains its existing contract.
type TaggedPaths<'a> = BTreeSet<Vec<InitializationProjection<'a>>>;

#[derive(Clone, PartialEq, Eq)]
enum TaggedCopy<'a> {
    Whole,
    Named(TaggedPaths<'a>),
}

impl<'a> TaggedCopy<'a> {
    fn meet(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Whole, value) | (value, Self::Whole) => value.clone(),
            (Self::Named(left), Self::Named(right)) => Self::Named(
                left.iter()
                    .filter(|path| path_is_written(right, path))
                    .chain(right.iter().filter(|path| path_is_written(left, path)))
                    .cloned()
                    .collect(),
            ),
        }
    }
}

fn path_is_written<'a>(paths: &TaggedPaths<'a>, path: &[InitializationProjection<'a>]) -> bool {
    (1..=path.len()).any(|length| paths.contains(&path[..length]))
}

#[derive(Clone, Default, PartialEq, Eq)]
struct InitializationState<'a> {
    // Canonical storage paths, including on the entry edge. CFG joins only
    // intersect these facts; they never need to canonicalize them again.
    initialized: BTreeSet<PlaceId>,
    copied_tagged: BTreeMap<PlaceId, TaggedPaths<'a>>,
    copy_inputs: BTreeMap<ValueId, TaggedCopy<'a>>,
}

impl<'a> InitializationState<'a> {
    fn meet(&self, other: &Self, function: &Function, index: &InitializationIndex<'a>) -> Self {
        // Compare semantic paths where either side arrived via a copy. A direct
        // write and a copy of the same member prove the same initializedness.
        let roots = self
            .copied_tagged
            .keys()
            .chain(other.copied_tagged.keys())
            .copied()
            .collect::<BTreeSet<_>>();
        let copied_tagged = roots
            .into_iter()
            .filter_map(|root| {
                let left = tagged_copy_at(
                    function,
                    index,
                    &self.initialized,
                    &self.copied_tagged,
                    root,
                )?;
                let right = tagged_copy_at(
                    function,
                    index,
                    &other.initialized,
                    &other.copied_tagged,
                    root,
                )?;
                match left.meet(&right) {
                    TaggedCopy::Named(paths) => Some((root, paths)),
                    TaggedCopy::Whole => None,
                }
            })
            .collect();
        Self {
            initialized: self
                .initialized
                .intersection(&other.initialized)
                .copied()
                .collect(),
            copied_tagged,
            copy_inputs: self
                .copy_inputs
                .iter()
                .filter_map(|(value, copy)| {
                    Some((*value, copy.meet(other.copy_inputs.get(value)?)))
                })
                .collect(),
        }
    }
}

fn tagged_copy_at<'a>(
    function: &Function,
    index: &InitializationIndex<'a>,
    initialized: &BTreeSet<PlaceId>,
    copied: &BTreeMap<PlaceId, TaggedPaths<'a>>,
    root: PlaceId,
) -> Option<TaggedCopy<'a>> {
    if initialized.contains(&root) {
        return Some(TaggedCopy::Whole);
    }
    let mut has_tag = copied.contains_key(&root);
    let mut paths = copied.get(&root).cloned().unwrap_or_default();
    for id in initialized {
        let place = function.places.get(id.0 as usize)?;
        if place.storage_root != root
            || place.projections.is_empty()
            || index.read_place[id.0 as usize] != Some(*id)
        {
            continue;
        }
        let path = &index.storage_paths[id.0 as usize];
        has_tag |= matches!(path.as_slice(), [InitializationProjection::Tag { .. }]);
        if !path.iter().any(|step| {
            matches!(step, InitializationProjection::Index {
                index: InitializationIndexOperand::Value(_),
                ..
            })
        }) {
            paths.insert(path.clone());
        }
    }
    has_tag.then_some(TaggedCopy::Named(paths))
}

// Block-local facts. Direct writes and their projections need only the
// incoming set. Derive child completion and pointer aliases on the first
// unresolved read, then keep them current until a storage root is cleared.
struct InitializationFacts<'a> {
    function: &'a Function,
    index: &'a InitializationIndex<'a>,
    requirements: &'a [Option<InitializationRequirement<'a>>],
    constants: Option<&'a ConstantInterner>,
    initialized: BTreeSet<PlaceId>,
    copied_tagged: BTreeMap<PlaceId, TaggedPaths<'a>>,
    derived: Option<CompletionFacts<'a>>,
}

#[derive(Default)]
struct CompletionFacts<'a> {
    complete: BTreeSet<PlaceId>,
    initialized_children: BTreeMap<PlaceId, BTreeSet<InitializationChildKey<'a>>>,
    // Only these roots can gain initialization through a stored pointer alias.
    pointer_initialized_roots: BTreeSet<PlaceId>,
}

impl<'a> InitializationFacts<'a> {
    fn new(
        function: &'a Function,
        index: &'a InitializationIndex<'a>,
        state: InitializationState<'a>,
        requirements: &'a [Option<InitializationRequirement<'a>>],
        constants: Option<&'a ConstantInterner>,
    ) -> Self {
        Self {
            function,
            index,
            requirements,
            constants,
            initialized: state.initialized,
            copied_tagged: state.copied_tagged,
            derived: None,
        }
    }

    fn into_state(self, copy_inputs: BTreeMap<ValueId, TaggedCopy<'a>>) -> InitializationState<'a> {
        InitializationState {
            initialized: self.initialized,
            copied_tagged: self.copied_tagged,
            copy_inputs,
        }
    }

    fn store(&mut self, place: PlaceId, copy: Option<&TaggedCopy<'a>>, tracked_copy: bool) {
        if is_whole_stack_place(self.function, place) {
            let root = self.index.representative[place.0 as usize];
            if tracked_copy {
                match copy {
                    Some(TaggedCopy::Whole) => {},
                    other => {
                        self.clear_storage_root(root);
                        if let Some(TaggedCopy::Named(paths)) = other {
                            self.copied_tagged.insert(root, paths.clone());
                        }
                        return;
                    },
                }
            }
            self.copied_tagged.remove(&root);
        }
        self.insert(place);
    }

    fn is_initialized(&mut self, place: PlaceId) -> bool {
        let Some(target) = self.function.places.get(place.0 as usize) else {
            return false;
        };
        if matches!(
            requirement_at(self.requirements, place),
            Some(InitializationRequirement::Marker)
        ) || binder_input_read(self.function, &self.index.locations, target)
        {
            return true;
        }
        if let Some(direct) = self.index.read_place[place.0 as usize] {
            let id = direct.0 as usize;
            let target = &self.function.places[id];
            if let Some(paths) = self.copied_tagged.get(&target.storage_root) {
                let path = &self.index.storage_paths[id];
                if path.is_empty() || path_is_written(paths, path) {
                    return true;
                }
            }
            let representative = self.index.representative[id];
            let ancestors = &self.index.ancestors[id];
            if self.initialized.contains(&representative)
                || ancestors
                    .iter()
                    .any(|ancestor| self.initialized.contains(ancestor))
            {
                return true;
            }
            let derived = self.derived.get_or_insert_with(|| {
                CompletionFacts::new(
                    self.function,
                    self.index,
                    self.requirements,
                    &self.initialized,
                )
            });
            if derived.complete.contains(&representative)
                || ancestors[..self.index.complete_ancestor_count[id]]
                    .iter()
                    .any(|ancestor| derived.complete.contains(ancestor))
            {
                return true;
            }
            if !derived
                .pointer_initialized_roots
                .contains(&target.storage_root)
            {
                return false;
            }
        }
        place_is_initialized(
            self.function,
            &self.index.locations,
            &self.initialized,
            place,
            self.requirements,
            self.constants,
        )
    }

    fn insert(&mut self, place: PlaceId) {
        let Some(&place) = self.index.representative.get(place.0 as usize) else {
            return;
        };
        if self.initialized.insert(place)
            && let Some(derived) = &mut self.derived
        {
            derived.record(self.function, self.index, self.requirements, place);
        }
    }

    fn clear_storage_root(&mut self, root: PlaceId) {
        self.copied_tagged.remove(&root);
        let before = self.initialized.len();
        self.initialized.retain(|candidate| {
            self.function
                .places
                .get(candidate.0 as usize)
                .is_none_or(|place| {
                    place.initialization == PlaceInitialization::ExplicitlyUninitialized
                        || place.storage_root != root
                })
        });
        if self.initialized.len() != before {
            self.derived = None;
        }
    }
}

impl<'a> CompletionFacts<'a> {
    fn new(
        function: &'a Function,
        index: &InitializationIndex<'a>,
        requirements: &[Option<InitializationRequirement<'a>>],
        initialized: &BTreeSet<PlaceId>,
    ) -> Self {
        let mut facts = Self::default();
        for &place in initialized {
            facts.record(function, index, requirements, place);
        }
        for &place in &index.empty_requirements {
            let place = index.representative[place.0 as usize];
            if facts.complete.insert(place) {
                facts.propagate_completion(index, requirements, place);
            }
        }
        facts
    }

    fn record(
        &mut self,
        function: &'a Function,
        index: &InitializationIndex<'a>,
        requirements: &[Option<InitializationRequirement<'a>>],
        place: PlaceId,
    ) {
        if let Some(target) = function
            .places
            .get(place.0 as usize)
            .filter(|place| matches!(place.root, PlaceRoot::Pointer { .. }))
        {
            self.pointer_initialized_roots.insert(target.storage_root);
            if let Some(location) = index
                .locations
                .get(place.0 as usize)
                .and_then(Option::as_ref)
            {
                self.pointer_initialized_roots.insert(location.storage_root);
            }
        }
        self.propagate_completion(index, requirements, place);
    }

    fn propagate_completion(
        &mut self,
        index: &InitializationIndex<'a>,
        requirements: &[Option<InitializationRequirement<'a>>],
        mut child: PlaceId,
    ) {
        while let Some(parent) = index.parent.get(child.0 as usize).copied().flatten() {
            let Some(key) = index.child_key.get(child.0 as usize).copied().flatten() else {
                break;
            };
            if index.tagged_unions.contains(parent.0 as usize) {
                if matches!(key, InitializationChildKey::Tag(_)) && self.complete.insert(parent) {
                    child = parent;
                    continue;
                }
                break;
            }
            let Some(requirement) = requirement_at(requirements, parent) else {
                break;
            };
            if !requirement_accepts_child(requirement, &key) {
                break;
            }
            let keys = self.initialized_children.entry(parent).or_default();
            if !keys.insert(key) {
                break;
            }
            if !requirement_is_complete(requirement, keys) || !self.complete.insert(parent) {
                break;
            }
            child = parent;
        }
    }
}

fn requirement_accepts_child(
    requirement: &InitializationRequirement<'_>,
    key: &InitializationChildKey<'_>,
) -> bool {
    match (requirement, key) {
        (InitializationRequirement::Fields(fields), InitializationChildKey::Field(field)) => {
            fields.binary_search(field).is_ok()
        },
        (
            InitializationRequirement::Union { members, .. },
            InitializationChildKey::Field(field),
        ) => members.binary_search(field).is_ok(),
        (InitializationRequirement::Union { tag, .. }, InitializationChildKey::Tag(field)) => {
            tag.as_ref() == Some(field)
        },
        (InitializationRequirement::FixedArray(length), InitializationChildKey::Index(index)) => {
            *index < *length
        },
        _ => false,
    }
}

fn requirement_is_complete(
    requirement: &InitializationRequirement<'_>,
    initialized: &BTreeSet<InitializationChildKey<'_>>,
) -> bool {
    match requirement {
        InitializationRequirement::Marker => false,
        // The transfer only adds children accepted by this requirement.
        InitializationRequirement::Fields(fields) => initialized.len() == fields.len(),
        InitializationRequirement::Union { tag, .. } => tag
            .map_or(!initialized.is_empty(), |tag| {
                initialized.contains(&InitializationChildKey::Tag(tag))
            }),
        InitializationRequirement::FixedArray(length) => {
            usize::try_from(*length).is_ok_and(|length| initialized.len() == length)
        },
    }
}

pub(crate) fn verify_initialization_impl(
    function: &Function,
    requirements: &[Option<InitializationRequirement<'_>>],
    constants: Option<&ConstantInterner>,
) -> Result<(), Vec<VerifyError>> {
    let index = InitializationIndex::new(function, requirements, constants);
    let mut allocated_roots = IdMarks::default();
    allocated_roots.reset(function.places.len());
    for instruction in &function.instructions {
        if let InstructionKind::AllocStack { place } = instruction.kind
            && let Some(place) = function.places.get(place.0 as usize)
        {
            allocated_roots.insert(place.storage_root.0 as usize);
        }
    }
    // Stack roots without an AllocStack are incoming ABI storage; local
    // roots are cleared when their explicit allocation executes.
    let initial = function
        .places
        .iter()
        .filter(|place| {
            place.initialization == PlaceInitialization::ExplicitlyUninitialized
                || (!matches!(place.root, PlaceRoot::Pointer { .. })
                    && (place.address_space != AddressSpace::Stack
                        || !allocated_roots.contains(place.storage_root.0 as usize)))
        })
        .filter_map(|place| index.representative.get(place.id.0 as usize).copied())
        .collect();
    let mut incoming = vec![None; function.blocks.len()];
    if let Some(entry) = function.blocks.first() {
        incoming[entry.id.0 as usize] = Some(InitializationState {
            initialized: initial,
            ..Default::default()
        });
    }
    let order = initialization_topological_order(function);
    // Only a plain DAG has no fixed-point iteration or diagnostic replay.
    let single_pass = order.is_some() && index.local_copy_values.is_empty();
    let mut transfer_block = |block_id: BlockId,
                              errors: &mut Vec<VerifyError>,
                              mut changed: Option<&mut Vec<BlockId>>| {
        let Some(block) = function.blocks.get(block_id.0 as usize) else {
            return;
        };
        let slot = &mut incoming[block_id.0 as usize];
        let input = if single_pass {
            slot.take()
        } else {
            slot.clone()
        };
        let Some(input) = input else {
            return;
        };
        let mut state = transfer_initialization(
            function,
            block,
            input,
            errors,
            requirements,
            constants,
            &index,
        );
        let mut targets = block
            .terminator
            .iter()
            .flat_map(terminator_successors)
            .peekable();
        while let Some(target) = targets.next() {
            let Some(slot) = incoming.get_mut(target.0 as usize) else {
                continue;
            };
            let next = match slot.as_ref() {
                Some(previous) => previous.meet(&state, function, &index),
                // An unconditional branch can hand off its facts without a copy.
                None if targets.peek().is_none() => std::mem::take(&mut state),
                None => state.clone(),
            };
            if let Some(changed) = &mut changed
                && slot.as_ref() != Some(&next)
            {
                changed.push(target);
            }
            *slot = Some(next);
        }
    };

    let mut errors = Vec::new();
    if let Some(order) = order {
        if single_pass {
            // Plain initialized-place facts meet by intersection. All incoming
            // facts are final on the first visit. Buffer only failed transfers
            // to preserve block-ID diagnostic order.
            let mut block_errors = Vec::new();
            for block_id in order {
                transfer_block(block_id, &mut errors, None);
                if !errors.is_empty() {
                    block_errors.push((block_id, std::mem::take(&mut errors)));
                }
            }
            block_errors.sort_unstable_by_key(|(block, _)| *block);
            errors.extend(block_errors.into_iter().flat_map(|(_, errors)| errors));
        } else {
            // Keep the diagnostic replay for tagged-copy states, whose meet
            // reconciles facts encoded in two different representations.
            for block_id in order {
                errors.clear();
                transfer_block(block_id, &mut errors, None);
            }
            errors.clear();
            for block in &function.blocks {
                transfer_block(block.id, &mut errors, None);
            }
        }
    } else {
        if let Some(entry) = function.blocks.first() {
            let mut pending = VecDeque::from([entry.id]);
            let mut queued = vec![false; function.blocks.len()];
            if let Some(queued) = queued.get_mut(entry.id.0 as usize) {
                *queued = true;
            }
            let mut ignored_errors = Vec::new();
            let mut changed_targets = Vec::new();
            while let Some(block_id) = pending.pop_front() {
                if let Some(queued) = queued.get_mut(block_id.0 as usize) {
                    *queued = false;
                }
                ignored_errors.clear();
                transfer_block(block_id, &mut ignored_errors, Some(&mut changed_targets));
                for target in changed_targets.drain(..) {
                    let Some(queued) = queued.get_mut(target.0 as usize) else {
                        continue;
                    };
                    if !*queued {
                        *queued = true;
                        pending.push_back(target);
                    }
                }
            }
        }
        for block in &function.blocks {
            transfer_block(block.id, &mut errors, None);
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

fn transfer_initialization<'a>(
    function: &'a Function,
    block: &Block,
    mut state: InitializationState<'a>,
    errors: &mut Vec<VerifyError>,
    requirements: &'a [Option<InitializationRequirement<'a>>],
    constants: Option<&'a ConstantInterner>,
    index: &'a InitializationIndex<'a>,
) -> InitializationState<'a> {
    let mut copied_values = std::mem::take(&mut state.copy_inputs);
    let mut facts = InitializationFacts::new(function, index, state, requirements, constants);
    for instruction_id in &block.instructions {
        let Some(instruction) = function.instructions.get(instruction_id.0 as usize) else {
            continue;
        };
        let reads = match &instruction.kind {
            InstructionKind::Load { place }
            | InstructionKind::AtomicLoadAcquire { place }
            | InstructionKind::AtomicCmpXchg { place, .. }
            | InstructionKind::ArrayCount { place }
            | InstructionKind::ArrayData { place }
            | InstructionKind::ArrayViewFromPlace { place, .. }
            | InstructionKind::ArrayViewFromArray { place, .. }
            | InstructionKind::StringData { place } => Some(*place),
            InstructionKind::Store { .. }
            | InstructionKind::AtomicStoreRelease { .. }
            | InstructionKind::ObserveBinder { .. }
            | InstructionKind::AllocStack { .. }
            | InstructionKind::AcquireScoped { .. }
            | InstructionKind::PromoteScope { .. }
            | InstructionKind::ReleaseScope { .. }
            | InstructionKind::AcquireTemporary { .. }
            | InstructionKind::ReleaseTemporary { .. }
            | InstructionKind::RetainTemporary { .. }
            | InstructionKind::AddressOf { .. }
            | InstructionKind::ProjectMember { .. }
            | InstructionKind::ProjectIndex { .. }
            | InstructionKind::ProjectDereference { .. }
            | InstructionKind::FunctionRef { .. }
            | InstructionKind::Constant { .. }
            | InstructionKind::Binary { .. }
            | InstructionKind::PointerMask { .. }
            | InstructionKind::PointerOffset { .. }
            | InstructionKind::Compare { .. }
            | InstructionKind::Select { .. }
            | InstructionKind::Cast { .. }
            | InstructionKind::Check { .. }
            | InstructionKind::ContextPush { .. }
            | InstructionKind::ContextRestore { .. }
            | InstructionKind::StringFromData { .. }
            | InstructionKind::ArrayViewFromData { .. }
            | InstructionKind::ContextCreate { .. }
            | InstructionKind::ContextLocalDefaults { .. }
            | InstructionKind::Call { .. }
            | InstructionKind::InlineAsm { .. }
            | InstructionKind::RawBytes { .. }
            | InstructionKind::ExecutionResource(_)
            | InstructionKind::ByteCompare { .. }
            | InstructionKind::ByteTransfer { .. }
            | InstructionKind::ScalarIntrinsic { .. }
            | InstructionKind::DebugBreak
            | InstructionKind::DebugValue { .. }
            | InstructionKind::CompileTime(_) => None,
        };
        if let Some(place) = reads
            && !facts.is_initialized(place)
        {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::UninitializedPlace {
                    instruction: instruction.id,
                    place,
                },
            ));
        }
        match &instruction.kind {
            InstructionKind::AllocStack { place } => {
                let root = function
                    .places
                    .get(place.0 as usize)
                    .map(|place| place.storage_root)
                    .unwrap_or(*place);
                facts.clear_storage_root(root);
            },
            InstructionKind::Load { place }
                if let Some(value) = instruction.results.first()
                    && index.local_copy_values.contains(value.0 as usize)
                    && let Some(copy) = tagged_copy_at(
                        function,
                        index,
                        &facts.initialized,
                        &facts.copied_tagged,
                        index.representative[place.0 as usize],
                    ) =>
            {
                copied_values.insert(*value, copy);
            },
            InstructionKind::Store { place, value }
            | InstructionKind::AtomicStoreRelease { place, value } => {
                facts.store(
                    *place,
                    copied_values.get(value),
                    index.local_copy_values.contains(value.0 as usize),
                );
            },
            InstructionKind::ContextLocalDefaults { writes } => {
                // Success writes all selected lanes, including zero for a
                // deferred own result. A failed query does not continue.
                for (_, place) in writes {
                    facts.insert(*place);
                }
            },
            InstructionKind::CompileTime(CompileTimeOp::CompilerGetVersionInfo { out_info }) => {
                facts.insert(*out_info);
            },
            _ => {},
        }
    }
    copied_values.retain(|id, _| index.cross_block_copy_values.contains(id.0 as usize));
    facts.into_state(copied_values)
}

fn binder_input_read(
    function: &Function,
    locations: &[Option<InitializationLocation<'_>>],
    target: &Place,
) -> bool {
    let root = locations
        .get(target.id.0 as usize)
        .and_then(Option::as_ref)
        .map_or(target.storage_root, |location| location.storage_root);
    function
        .places
        .get(root.0 as usize)
        .is_some_and(|root| matches!(root.initialization, PlaceInitialization::BinderInput(_)))
}

fn place_is_initialized(
    function: &Function,
    locations: &[Option<InitializationLocation<'_>>],
    initialized: &BTreeSet<PlaceId>,
    place: PlaceId,
    requirements: &[Option<InitializationRequirement<'_>>],
    constants: Option<&ConstantInterner>,
) -> bool {
    let Some(target) = function.places.get(place.0 as usize) else {
        return false;
    };
    if binder_input_read(function, locations, target) {
        return true;
    }
    let location = |place: PlaceId| locations.get(place.0 as usize).and_then(Option::as_ref);
    let target_location = location(place);
    if target_location.is_none() && matches!(target.root, PlaceRoot::Pointer { .. }) {
        // Pointer arithmetic and opaque incoming pointers are checked against
        // their live allocation by the executor. Initialization certification
        // cannot name the pointee without a statically recoverable location.
        return true;
    }
    let is_child = |candidate: &Place| {
        let direct = candidate.storage_root == target.storage_root
            && candidate.projections.len() == target.projections.len() + 1
            && projection_prefix_matches(
                function,
                constants,
                &candidate.projections,
                &target.projections,
            );
        direct
            || target_location.as_ref().is_some_and(|target_location| {
                location(candidate.id).is_some_and(|candidate_location| {
                    candidate_location.storage_root == target_location.storage_root
                        && candidate_location.projections.len()
                            == target_location.projections.len() + 1
                        && projection_prefix_matches(
                            function,
                            constants,
                            &candidate_location.projections,
                            &target_location.projections,
                        )
                })
            })
    };
    if initialized.iter().any(|candidate| {
        let direct = function
            .places
            .get(candidate.0 as usize)
            .is_some_and(|source| {
                source.storage_root == target.storage_root
                    && source.projections.len() <= target.projections.len()
                    && projection_prefix_matches(
                        function,
                        constants,
                        &source.projections,
                        &target.projections,
                    )
            });
        direct
            || target_location.as_ref().is_some_and(|target_location| {
                location(*candidate).is_some_and(|source_location| {
                    initialization_location_is_prefix(
                        function,
                        constants,
                        source_location,
                        target_location,
                    )
                })
            })
    }) {
        return true;
    }
    let field_initialized = |field: &&str| {
        function
            .places
            .iter()
            .filter(|candidate| {
                is_child(candidate)
                    && candidate
                        .projections
                        .last()
                        .is_some_and(|projection| match projection {
                            Projection::Member {
                                field: candidate, ..
                            }
                            | Projection::Tag {
                                field: candidate, ..
                            } => candidate == *field,
                            _ => false,
                        })
            })
            .map(|candidate| candidate.id)
            .any(|candidate| {
                place_is_initialized(
                    function,
                    locations,
                    initialized,
                    candidate,
                    requirements,
                    constants,
                )
            })
    };
    match requirement_at(requirements, target.id) {
        Some(InitializationRequirement::Fields(fields)) => {
            return fields.iter().all(field_initialized);
        },
        Some(InitializationRequirement::Union { members, tag }) => {
            return tag
                .as_ref()
                .map_or_else(|| members.iter().any(field_initialized), field_initialized);
        },
        _ => {},
    }
    let Some(InitializationRequirement::FixedArray(length)) =
        requirement_at(requirements, target.id)
    else {
        return false;
    };
    let indices = function
        .places
        .iter()
        .filter_map(|candidate| {
            is_child(candidate)
                .then(|| match candidate.projections.last() {
                    Some(Projection::Index { index, .. }) => {
                        constant_index(function, constants?, *index)
                            .filter(|index| index < length)
                            .filter(|_| {
                                place_is_initialized(
                                    function,
                                    locations,
                                    initialized,
                                    candidate.id,
                                    requirements,
                                    constants,
                                )
                            })
                    },
                    _ => None,
                })
                .flatten()
        })
        .collect::<BTreeSet<_>>();
    usize::try_from(*length).is_ok_and(|length| indices.len() == length)
}

fn constant_index(
    function: &Function,
    constants: &ConstantInterner,
    value: ValueId,
) -> Option<u64> {
    let ValueDefinition::Instruction { instruction, .. } =
        function.values.get(value.0 as usize)?.definition
    else {
        return None;
    };
    let InstructionKind::Constant { constant } =
        function.instructions.get(instruction.0 as usize)?.kind
    else {
        return None;
    };
    match constants.get(constant)? {
        ConstantValue::Integer(value) => value.to_u64(),
        _ => None,
    }
}

/// Initialization uses the addressed subobject, not its access requirements.
/// In particular a member's discriminator check is not part of its storage
/// path. Preserve declaration and layout identity so overlap alone never aliases.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum InitializationProjection<'a> {
    Member {
        field: &'a str,
        member: Option<&'a ProjectedMemberId>,
        ty: TypeId,
        byte_offset: u64,
        byte_size: u64,
        role: &'a jai_semantic_model::LayoutFieldRole,
    },
    Tag {
        field: &'a str,
        ty: TypeId,
        byte_offset: u64,
        byte_size: u64,
    },
    Index {
        index: InitializationIndexOperand,
        ty: TypeId,
        element_size: u64,
    },
    Dereference(TypeId),
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum InitializationIndexOperand {
    Constant(u64),
    Value(ValueId),
}

impl<'a> InitializationProjection<'a> {
    fn new(
        function: &Function,
        constants: Option<&ConstantInterner>,
        projection: &'a Projection,
    ) -> Self {
        match projection {
            Projection::Member {
                field,
                member,
                ty,
                byte_offset,
                byte_size,
                role,
                union_tag: _,
            } => Self::Member {
                field,
                member: member.as_ref(),
                ty: *ty,
                byte_offset: *byte_offset,
                byte_size: *byte_size,
                role,
            },
            Projection::Tag {
                field,
                ty,
                byte_offset,
                byte_size,
            } => Self::Tag {
                field,
                ty: *ty,
                byte_offset: *byte_offset,
                byte_size: *byte_size,
            },
            Projection::Index {
                index,
                ty,
                element_size,
            } => Self::Index {
                index: constants
                    .and_then(|constants| constant_index(function, constants, *index))
                    .map_or(
                        InitializationIndexOperand::Value(*index),
                        InitializationIndexOperand::Constant,
                    ),
                ty: *ty,
                element_size: *element_size,
            },
            Projection::Dereference { ty } => Self::Dereference(*ty),
        }
    }

    /// A storage identity for a field in a declared overlay, independent of
    /// spelling. Compare it only inside the same parent and at the same type.
    fn overlay_cell(
        &self,
    ) -> Option<(&'a jai_semantic_model::LayoutOverlayGroup, TypeId, u64, u64)> {
        let Self::Member {
            ty,
            byte_offset,
            byte_size,
            role,
            ..
        } = self
        else {
            return None;
        };
        Some((role.overlay_group()?, *ty, *byte_offset, *byte_size))
    }
}

fn projection_prefix_matches(
    function: &Function,
    constants: Option<&ConstantInterner>,
    candidate: &[Projection],
    target: &[Projection],
) -> bool {
    candidate.iter().zip(target).all(|(candidate, target)| {
        InitializationProjection::new(function, constants, candidate)
            == InitializationProjection::new(function, constants, target)
    })
}

/// A pointer load observes the last write through any identical overlay of
/// the cell. This relation is only for finding that write: it cannot prove
/// initialization of another field or stand in for tagged payload identity.
fn pointer_cell_definition(
    function: &Function,
    constants: Option<&ConstantInterner>,
    write: &[Projection],
    cell: &[Projection],
    value: ValueId,
) -> Option<LocalDefinition> {
    let mut exact = write.len() == cell.len();
    for (write, cell) in write.iter().zip(cell) {
        let write = InitializationProjection::new(function, constants, write);
        let cell = InitializationProjection::new(function, constants, cell);
        if write == cell
            || write
                .overlay_cell()
                .is_some_and(|key| cell.overlay_cell() == Some(key))
        {
            continue;
        }
        // Different SSA values may select the same element. Keep checking
        // the remaining projections: a sibling field is still disjoint.
        use InitializationProjection::{Index, Member, Tag};
        match (write, cell) {
            (Index { index: left, .. }, Index { index: right, .. }) => {
                if let (
                    InitializationIndexOperand::Constant(a),
                    InitializationIndexOperand::Constant(b),
                ) = (left, right)
                    && a != b
                {
                    return None;
                }
                exact = false;
            },
            (
                Member {
                    byte_offset: a,
                    byte_size: sa,
                    ..
                }
                | Tag {
                    byte_offset: a,
                    byte_size: sa,
                    ..
                },
                Member {
                    byte_offset: b,
                    byte_size: sb,
                    ..
                }
                | Tag {
                    byte_offset: b,
                    byte_size: sb,
                    ..
                },
            ) => {
                // Distinct fields can still share storage in a union or overlay.
                if (a < b && sa <= b - a) || (b < a && sb <= a - b) {
                    return None;
                }
                return Some(LocalDefinition::Opaque);
            },
            _ => return Some(LocalDefinition::Opaque),
        }
    }
    Some(if exact {
        LocalDefinition::Exact(value)
    } else {
        LocalDefinition::Opaque
    })
}

#[derive(Clone, Debug)]
struct InitializationLocation<'a> {
    storage_root: PlaceId,
    // Direct paths live in the function. Only joining projections across
    // a pointer boundary can require a new path.
    projections: Cow<'a, [Projection]>,
}

// Dereference places get fresh PlaceIds, so initialization must compare their
// addressed storage path rather than the synthetic place identity.
fn initialization_location_is_prefix(
    function: &Function,
    constants: Option<&ConstantInterner>,
    prefix: &InitializationLocation<'_>,
    target: &InitializationLocation<'_>,
) -> bool {
    prefix.storage_root == target.storage_root
        && prefix.projections.len() <= target.projections.len()
        && projection_prefix_matches(
            function,
            constants,
            &prefix.projections,
            &target.projections,
        )
}

fn initialization_locations_equal(
    function: &Function,
    constants: Option<&ConstantInterner>,
    left: &InitializationLocation<'_>,
    right: &InitializationLocation<'_>,
) -> bool {
    left.storage_root == right.storage_root
        && left.projections.len() == right.projections.len()
        && projection_prefix_matches(function, constants, &left.projections, &right.projections)
}

struct PointerLocations<'a, 's> {
    function: &'a Function,
    constants: Option<&'s ConstantInterner>,
    stores: &'s InitializationStores,
    values: BTreeMap<ValueId, Option<InitializationLocation<'a>>>,
}

impl<'a> PointerLocations<'a, '_> {
    fn place(&mut self, place: PlaceId) -> Option<InitializationLocation<'a>> {
        let descriptor = self.function.places.get(place.0 as usize)?;
        let PlaceRoot::Pointer { value } = &descriptor.root else {
            return Some(InitializationLocation {
                storage_root: descriptor.storage_root,
                projections: Cow::Borrowed(&descriptor.projections),
            });
        };
        let dereference = descriptor
            .projections
            .iter()
            .position(|projection| matches!(projection, Projection::Dereference { .. }))?;
        let mut location = self.value(*value)?;
        let suffix = &descriptor.projections[dereference + 1..];
        if !suffix.is_empty() {
            match &mut location.projections {
                Cow::Borrowed([]) => location.projections = Cow::Borrowed(suffix),
                Cow::Borrowed(prefix) => {
                    location.projections = Cow::Owned([*prefix, suffix].concat())
                },
                Cow::Owned(path) => path.extend_from_slice(suffix),
            }
        }
        Some(location)
    }

    fn value(&mut self, value: ValueId) -> Option<InitializationLocation<'a>> {
        if let Some(result) = self.values.get(&value) {
            return result.clone();
        }
        // Every consulted pointer is a required dependency: an unknown store
        // destination blocks the proof, never gets skipped. Re-entering this
        // value therefore makes the whole dependency cycle unknown.
        self.values.insert(value, None);
        let result = self.definition(value)?;
        self.values.insert(value, Some(result.clone()));
        Some(result)
    }

    fn definition(&mut self, value: ValueId) -> Option<InitializationLocation<'a>> {
        let definition = self.function.values.get(value.0 as usize)?.definition;
        let ValueDefinition::Instruction { instruction, .. } = definition else {
            return None;
        };
        match self.function.instructions.get(instruction.0 as usize)?.kind {
            InstructionKind::AddressOf { place, .. } => self.place(place),
            // A retyped pointer can project a different layout over the same
            // bytes. Such a write blocks a proof, even for an unrelated field name.
            InstructionKind::Cast {
                value: source,
                kind: CastKind::Pointer,
                to,
            } if self.function.values.get(source.0 as usize)?.ty == to => self.value(source),
            InstructionKind::Load { place } => {
                let cell = self.place(place)?;
                self.load(instruction, &cell)
            },
            _ => None,
        }
    }

    fn local_definition(
        &mut self,
        block: BlockId,
        position: u32,
        cell: &InitializationLocation<'_>,
    ) -> Option<LocalDefinition> {
        if position == u32::MAX
            && self
                .stores
                .addressed_roots
                .contains(cell.storage_root.0 as usize)
            && matches!(&self.function.blocks.get(block.0 as usize)?.terminator, Some(Terminator::HostEffect(effect)) if matches!(effect.request, HostEffectRequest::CallForeignByName { .. }))
        {
            return Some(LocalDefinition::Opaque);
        }
        for id in self.stores.before(cell.storage_root, block, position) {
            let Some((place, value)) = InitializationStores::store(self.function, id) else {
                return Some(LocalDefinition::Opaque);
            };
            let Some(source) = self.place(place) else {
                // The destination may be this addressed cell. Do not credit
                // an earlier store through a possibly clobbered pointer.
                return Some(LocalDefinition::Opaque);
            };
            if source.storage_root == cell.storage_root
                && let Some(definition) = pointer_cell_definition(
                    self.function,
                    self.constants,
                    &source.projections,
                    &cell.projections,
                    value,
                )
            {
                return Some(definition);
            }
        }
        None
    }

    /// A load snapshots the last covering store on each incoming path. On a
    /// back edge the entire load block may reach its own entry, so visit that
    /// separately from the prefix ending at the load.
    fn load(
        &mut self,
        load: InstId,
        cell: &InitializationLocation<'_>,
    ) -> Option<InitializationLocation<'a>> {
        let (block, position) = self.stores.sites[load.0 as usize]?;
        if let Some(local) = self.local_definition(block, position, cell) {
            return match local {
                LocalDefinition::Exact(value) => self.value(value),
                LocalDefinition::Opaque => None,
            };
        }
        // The initial invocation has no predecessor, even if a back edge
        // also enters the first block.
        if block == BlockId(0) {
            return None;
        }
        let mut pending = self.stores.predecessors.get(block.0 as usize)?.clone();
        let mut seen = BTreeSet::new();
        let mut resolved = None;
        while let Some(block) = pending.pop() {
            if !seen.insert(block) {
                continue;
            }
            match self.local_definition(block, u32::MAX, cell) {
                Some(LocalDefinition::Exact(value)) => {
                    let target = self.value(value)?;
                    if let Some(previous) = &resolved
                        && !initialization_locations_equal(
                            self.function,
                            self.constants,
                            previous,
                            &target,
                        )
                    {
                        return None;
                    }
                    resolved = Some(target);
                },
                Some(LocalDefinition::Opaque) => return None,
                None if block == BlockId(0) => return None,
                None => pending.extend(self.stores.predecessors.get(block.0 as usize)?),
            }
        }
        resolved
    }
}
