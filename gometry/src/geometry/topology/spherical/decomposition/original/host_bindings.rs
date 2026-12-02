//! Face and departure correspondences, with open point hosts for one comparison.

use super::super::super::world::WorldCells;
use super::{HostSide, OriginalAtlas, Result, Work};

/// A partial bijection of open semantic faces in the two compared worlds.
/// Each relation retains the first directed occurrence that proved it.
pub(super) struct HostBindings {
    images: Vec<Option<(u32, HostSide)>>,
    origins: Vec<Option<(u32, HostSide)>>,
}

impl HostBindings {
    /// Allocate both semantic face banks before observing directed evidence.
    pub(super) fn new(original: &WorldCells, drawn: &WorldCells) -> Self {
        Self {
            images: vec![None; original.face_count()],
            origins: vec![None; drawn.face_count()],
        }
    }

    /// Images in original-face order, including any unbound originals.
    pub(super) fn images(&self) -> &[Option<(u32, HostSide)>] {
        &self.images
    }

    /// If either issued face is already bound differently, return its original witness.
    #[expect(
        clippy::indexing_slicing,
        reason = "the original and drawn worlds size their own respective face rows"
    )]
    pub(super) fn bind(
        &mut self,
        original: u32,
        drawn: u32,
        witness: HostSide,
    ) -> Option<HostSide> {
        let image = &mut self.images[original as usize];
        let origin = &mut self.origins[drawn as usize];
        if let Some((_, contrary)) = image
            .filter(|&(prior, _)| prior != drawn)
            .or_else(|| origin.filter(|&(prior, _)| prior != original))
        {
            return Some(contrary);
        }
        image.get_or_insert((drawn, witness));
        origin.get_or_insert((original, witness));
        None
    }

    /// Established image of a face in the original world.
    #[expect(
        clippy::indexing_slicing,
        reason = "an original face addresses the original image row"
    )]
    pub(super) fn image(&self, original: u32) -> Option<u32> {
        self.images[original as usize].map(|(face, _)| face)
    }

    /// Established original of a face in the drawn world.
    #[expect(
        clippy::indexing_slicing,
        reason = "a drawn face addresses the drawn origin row"
    )]
    pub(super) fn original(&self, drawn: u32) -> Option<u32> {
        self.origins[drawn as usize].map(|(face, _)| face)
    }
}

/// Open hosts indexed by event ID in the drawn semantic world.
pub(super) struct PointHosts(Vec<Option<u32>>);

impl PointHosts {
    /// Only actual isolated original points publish host rows.
    #[expect(
        clippy::indexing_slicing,
        reason = "the point-host records and nodes share the drawn event bank"
    )]
    pub(super) fn collect(drawn: &OriginalAtlas, work: &mut impl Work) -> Result<Self> {
        work.charge_product_into_error(drawn.events.events().len(), 1)?;
        let mut hosts = vec![None; drawn.events.events().len()];
        for host in &drawn.semantic.point_hosts {
            work.charge_into_error(1)?;
            hosts[host.node as usize] = Some(host.face);
        }
        Ok(Self(hosts))
    }

    /// Open host of one issued semantic node, if isolated.
    #[expect(
        clippy::indexing_slicing,
        reason = "the host bank covers every semantic event in this drawing"
    )]
    pub(super) fn at(&self, node: u32) -> Option<u32> {
        self.0[node as usize]
    }
}

/// The image of a directed original traversal; twins reverse the two ends.
pub(super) type DartImage = (usize, usize);

/// Route images in original departure order, with optional refined successors.
/// Refinement adds slots only when a child gap must splice the original fan.
pub(super) struct DartImages<'a> {
    original: &'a WorldCells,
    images: Vec<Option<DartImage>>,
    successors: Vec<usize>,
}

impl<'a> DartImages<'a> {
    /// Begin an empty correspondence in the original world's departure order.
    pub(super) fn new(original: &'a WorldCells) -> Self {
        Self {
            original,
            images: Vec::with_capacity(original.darts().len()),
            successors: Vec::new(),
        }
    }

    /// Append the forward and reverse images in the original span's order.
    pub(super) fn append(&mut self, pair: [Option<DartImage>; 2]) {
        self.images.extend(pair);
    }

    /// Issued images in order, including refined slots if they were needed.
    pub(super) fn images(&self) -> &[Option<DartImage>] {
        &self.images
    }

    /// An issued departure's route (absent for a proved removal or fold).
    #[expect(
        clippy::indexing_slicing,
        reason = "review follows admitted original and refined successor ordinals"
    )]
    pub(super) fn at(&self, dart: usize) -> Option<DartImage> {
        self.images[dart]
    }

    /// Seed refinable slots from the preserved original rotation once.
    pub(super) fn begin_refinement(&mut self) {
        self.successors
            .extend(self.original.darts().iter().map(|dart| dart.next as usize));
    }

    /// Follow the original or refined rotation in the namespace that issued the dart.
    #[expect(
        clippy::indexing_slicing,
        reason = "refined successors and route images have exactly the same issued slots"
    )]
    pub(super) fn next(&self, dart: usize) -> usize {
        if self.successors.is_empty() {
            self.original.dart_at(dart).next as usize
        } else {
            self.successors[dart]
        }
    }

    /// Replace this child slot and, unless it is terminal, issue one more slot.
    #[expect(
        clippy::indexing_slicing,
        reason = "each child starts in its admitted original slot or the preceding refinement's new slot"
    )]
    pub(super) fn child(
        &mut self,
        slot: usize,
        image: Option<DartImage>,
        after: usize,
        last: bool,
    ) -> usize {
        let next = if last { after } else { self.successors.len() };
        self.images[slot] = image;
        self.successors[slot] = next;
        if !last {
            self.images.push(None);
            self.successors.push(after);
        }
        next
    }

    /// Splice the exits of the two proved opposite removed children.
    pub(super) fn sew_exits(&mut self, left: usize, right: usize) {
        self.successors.swap(left, right);
    }
}
