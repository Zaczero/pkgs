use jai_base::HashMap;

use super::{LayoutFieldRole, LayoutId, LayoutIdentity, LayoutOverlayGroup, LayoutStore};
use crate::{AggregateStore, SemanticFingerprint, SemanticStoresImage, TypeId, TypeInterner};

type DigestAndHeight = ([u8; 32], usize);

impl LayoutStore {
    /// Persistent identity of a target-specific layout. The target contract,
    /// stable type identity, byte shape, field offsets, and child layouts all
    /// participate; `LayoutId` and `TypeId` never do.
    pub fn stable_fingerprint(
        &self,
        id: LayoutId,
        types: &TypeInterner,
        aggregates: &AggregateStore,
    ) -> Option<SemanticFingerprint> {
        self.fingerprint_with(id, &|ty| {
            types.stable_fingerprint_with_aggregates(ty, aggregates)
        })
    }

    /// Fingerprint a layout computed from this exact sealed image's stores.
    /// Its selected nominal records can identify types in a stored procedure
    /// signature without supplying (or authorizing) their physical members.
    pub fn stable_fingerprint_for_image(
        &self,
        id: LayoutId,
        image: &SemanticStoresImage,
    ) -> Option<SemanticFingerprint> {
        let records = image.image_records();
        self.fingerprint_with(id, &|ty| records.stable_type_fingerprint(ty))
    }

    pub(super) fn fingerprint_with(
        &self,
        id: LayoutId,
        type_fingerprint: &impl Fn(TypeId) -> Option<SemanticFingerprint>,
    ) -> Option<SemanticFingerprint> {
        self.stable_fingerprint_inner(id, type_fingerprint, &mut HashMap::default(), 0)
            .map(|(digest, _)| SemanticFingerprint(digest))
    }

    fn stable_fingerprint_inner(
        &self,
        id: LayoutId,
        type_fingerprint: &impl Fn(TypeId) -> Option<SemanticFingerprint>,
        nodes: &mut HashMap<LayoutId, Option<DigestAndHeight>>,
        depth: usize,
    ) -> Option<DigestAndHeight> {
        if depth > crate::MAX_TYPE_NESTING {
            return None;
        }
        // None marks the active path. A completed digest still consumes its
        // whole subtree's nesting budget when replayed at a deeper field.
        if let Some(node) = nodes.get(&id) {
            return node.filter(|(_, height)| depth + height <= crate::MAX_TYPE_NESTING);
        }
        nodes.insert(id, None);
        let mut height = 0;
        let layout = self.get(id)?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-layout-fingerprint-v1\0");
        fn bytes(hasher: &mut blake3::Hasher, value: &[u8]) {
            hasher.update(&(value.len() as u64).to_le_bytes());
            hasher.update(value);
        }
        let target = &layout.target;
        bytes(&mut hasher, target.name().as_bytes());
        bytes(&mut hasher, match target.float_format() {
            crate::FloatFormat::Binary32 => b"binary32",
            crate::FloatFormat::Binary64 => b"binary64",
        });
        for value in [
            target.pointer_size(),
            target.pointer_align(),
            target.bool_size(),
            target.int_size(),
            target.i128_align(),
            target.string_size(),
            target.array_view_size(),
            target.resizable_array_size(),
            target.semantic_handle_size(),
        ] {
            hasher.update(&value.to_le_bytes());
        }
        match &layout.identity {
            LayoutIdentity::Semantic(type_id) => {
                hasher.update(b"semantic\0");
                bytes(&mut hasher, &type_fingerprint(*type_id)?.0);
            },
            LayoutIdentity::Pointer => {
                hasher.update(b"pointer\0");
            },
            LayoutIdentity::TargetInteger => {
                hasher.update(b"target-integer\0");
            },
            LayoutIdentity::PhysicalAggregate(kind) => {
                hasher.update(b"physical-aggregate\0");
                hasher.update(&[*kind as u8]);
            },
        }
        hasher.update(&layout.size.to_le_bytes());
        hasher.update(&layout.align.to_le_bytes());
        hasher.update(&(layout.fields.len() as u64).to_le_bytes());
        for field in &layout.fields {
            bytes(&mut hasher, field.name.as_bytes());
            hasher.update(&field.offset.to_le_bytes());
            match &field.role {
                LayoutFieldRole::Physical { overlay_group } => {
                    hasher.update(b"physical\0");
                    Self::fingerprint_overlay_group(&mut hasher, overlay_group.as_deref());
                },
                LayoutFieldRole::OverlayAlias {
                    overlay_group,
                    backing,
                } => {
                    hasher.update(match backing {
                        super::OverlayBacking::Typed => b"overlay-alias\0",
                        super::OverlayBacking::Marker => b"marker-view\0",
                    });
                    Self::fingerprint_overlay_group(&mut hasher, Some(overlay_group));
                },
            }
            hasher.update(b"field\0");
            let (digest, child_height) =
                self.stable_fingerprint_inner(field.layout, type_fingerprint, nodes, depth + 1)?;
            bytes(&mut hasher, &digest);
            height = height.max(1 + child_height);
        }
        let completed = Some((*hasher.finalize().as_bytes(), height));
        nodes.insert(id, completed);
        completed
    }

    fn fingerprint_overlay_group(hasher: &mut blake3::Hasher, group: Option<&LayoutOverlayGroup>) {
        match group {
            Some(group) => {
                hasher.update(&[1]);
                hasher.update(&(group.anchor.len() as u64).to_le_bytes());
                hasher.update(group.anchor.as_bytes());
                hasher.update(&group.offset.to_le_bytes());
                hasher.update(&group.size.to_le_bytes());
            },
            None => {
                hasher.update(&[0]);
            },
        }
    }
}
