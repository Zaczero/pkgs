//! Site and cell ownership carried through Voronoi publication.

#[derive(Clone, Debug)]
pub(in crate::geometry) struct VoronoiDiagramReceipt {
    pub(in crate::geometry) sites: Vec<VoronoiSiteReceipt>,
    pub(in crate::geometry) cells: Vec<VoronoiCellReceipt>,
}

impl VoronoiDiagramReceipt {
    pub(in crate::geometry) const fn empty() -> Self {
        Self {
            sites: Vec::new(),
            cells: Vec::new(),
        }
    }

    pub(in crate::geometry) fn has_site(&self, id: u32) -> bool {
        self.sites
            .get(id as usize)
            .is_some_and(|site| site.id == id)
    }
}

#[derive(Clone, Debug)]
pub(in crate::geometry) struct VoronoiSiteReceipt {
    pub(in crate::geometry) id: u32,
    pub(in crate::geometry) source_ordinal: usize,
}

#[derive(Clone, Debug)]
pub(in crate::geometry) struct VoronoiCellReceipt {
    pub(in crate::geometry) owner: u32,
}

#[derive(Clone, Debug)]
pub(in crate::geometry) struct VoronoiRingEdgeRole {
    pub(in crate::geometry) edge: Option<u32>,
}
