//! Owning polygon boundaries and geographic interior selection.
//!
//! A planar polygon keeps its bounded shell/hole interpretation. Geographic
//! boundaries retain which side belongs to the polygon independently of their
//! stored traversal, while coordinate-free Full has no artificial ring.

use std::iter::{Chain, Once};
use std::slice;

use super::{CoordSeq, GeometryErrorKind, Ring, SharedSlice};
use crate::error::Result;
use crate::geometry::{compare_point_slices, constructive, points_equal_exact};

/// The polygon's interior side of a directed geographic boundary.
///
/// A shell selects this side. A hole excludes the opposite side.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum SurfaceSide {
    Left,
    Right,
}

impl SurfaceSide {
    /// Preserve the selected region when boundary traversal reverses.
    pub(crate) const fn reversed(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}

/// A closed coordinate ring with its retained geographic interior side.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct SurfaceRing {
    pub(crate) ring: Ring,
    pub(crate) interior: SurfaceSide,
}

impl SurfaceRing {
    /// Admit an already closed ring with an explicitly selected side.
    pub(crate) const fn new(ring: Ring, interior: SurfaceSide) -> Self {
        Self { ring, interior }
    }

    /// Replace coordinates while preserving selection through traversal changes.
    const fn with_traversal(&self, ring: Ring, reversed: bool) -> Self {
        Self {
            ring,
            interior: if reversed {
                self.interior.reversed()
            } else {
                self.interior
            },
        }
    }
}

/// A polygon's authoritative areal interpretation and stored boundaries.
///
/// Full is a geographic surface value, not an empty polygon. Empty polygons
/// remain the ordinary typed-empty `Shape` variant. Surface ring selection is
/// retained across operations rather than reapplying an import convention.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Polygon {
    pub(crate) region: PolygonRegion,
}

/// Boundary storage and selection that are valid together.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) enum PolygonRegion {
    Planar {
        shell: Ring,
        holes: SharedSlice<Ring>,
    },
    Surface {
        shell: SurfaceRing,
        holes: SharedSlice<SurfaceRing>,
    },
    Full,
}

impl Polygon {
    /// Whether both polygons retain the same immutable boundary records and selection.
    /// Separately allocated equal rings need not match.
    pub(crate) fn shares_boundary_records(&self, other: &Self) -> bool {
        let same_ring = |a: &Ring, b: &Ring| {
            a.coords()
                .shared_point_run_key()
                .is_some_and(|key| Some(key) == b.coords().shared_point_run_key())
        };
        match (&self.region, &other.region) {
            (
                PolygonRegion::Planar {
                    shell: a,
                    holes: ah,
                },
                PolygonRegion::Planar {
                    shell: b,
                    holes: bh,
                },
            ) => same_ring(a, b) && std::ptr::eq(ah.as_slice(), bh.as_slice()),
            (
                PolygonRegion::Surface {
                    shell: a,
                    holes: ah,
                },
                PolygonRegion::Surface {
                    shell: b,
                    holes: bh,
                },
            ) => {
                a.interior == b.interior
                    && same_ring(&a.ring, &b.ring)
                    && std::ptr::eq(ah.as_slice(), bh.as_slice())
            },
            _ => false,
        }
    }

    /// Construct a planar polygon from closed shell and hole coordinates.
    pub fn new(shell: Ring, holes: Vec<Ring>) -> Self {
        Self {
            region: PolygonRegion::Planar {
                shell,
                holes: SharedSlice::from_vec(holes),
            },
        }
    }

    /// Construct a geographic polygon from already selected boundaries.
    pub(crate) fn surface(shell: SurfaceRing, holes: Vec<SurfaceRing>) -> Self {
        Self {
            region: PolygonRegion::Surface {
                shell,
                holes: SharedSlice::from_vec(holes),
            },
        }
    }

    /// Select geographic polygon-interior sides for an existing planar ring layout.
    pub(crate) fn with_surface_sides(self, sides: Vec<SurfaceSide>) -> Result<Self> {
        let ring_count = self.rings().len();
        let PolygonRegion::Planar { shell, holes } = self.region else {
            return Err(GeometryErrorKind::message(
                "selected ring sides can only be assigned to Planar polygons",
            ));
        };
        if sides.len() != ring_count {
            return Err(GeometryErrorKind::Invalid(
                "selected sides do not match the polygon's stored rings".into(),
            )
            .into());
        }
        let mut sides = sides.into_iter();
        let shell = SurfaceRing::new(
            shell,
            sides
                .next()
                .expect("the shell contributes one selected side"),
        );
        let holes = holes
            .iter()
            .cloned()
            .map(|ring| {
                SurfaceRing::new(
                    ring,
                    sides
                        .next()
                        .expect("each hole contributes one selected side"),
                )
            })
            .collect();
        Ok(Self::surface(shell, holes))
    }

    /// Reverse boundaries as needed to put every geographic polygon interior
    /// on the left without changing the selected shell or hole regions.
    pub(crate) fn directed_left(&self) -> Result<Self> {
        let PolygonRegion::Surface { shell, holes } = &self.region else {
            return match &self.region {
                PolygonRegion::Full => Ok(Self::full()),
                PolygonRegion::Planar { .. } => Err(GeometryErrorKind::message(
                    "geographic ring conventions require a geographic Space",
                )),
                PolygonRegion::Surface { .. } => unreachable!("matched Surface region above"),
            };
        };
        let orient = |boundary: &SurfaceRing| -> Result<SurfaceRing> {
            if boundary.interior == SurfaceSide::Left {
                return Ok(boundary.clone());
            }
            Ok(boundary.with_traversal(boundary.ring.reversed()?, true))
        };
        let shell = orient(shell)?;
        let holes = holes.iter().map(orient).collect::<Result<Vec<_>>>()?;
        Ok(Self::surface(shell, holes))
    }

    /// Give planar rings their first geographic directed-Left selection.
    ///
    /// Existing geographic selections are retained. The caller has resolved
    /// geographic coordinate construction or explicitly requested reinterpretation
    /// of a Planar value.
    pub(crate) fn into_directed_surface(self) -> Self {
        match self.region {
            PolygonRegion::Planar { shell, holes } => {
                let shell = SurfaceRing::new(shell, SurfaceSide::Left);
                let holes = holes
                    .iter()
                    .map(|ring| SurfaceRing::new(ring.clone(), SurfaceSide::Left))
                    .collect();
                Self::surface(shell, holes)
            },
            region @ (PolygonRegion::Surface { .. } | PolygonRegion::Full) => Self { region },
        }
    }

    /// Retain an admitted bounded surface selection as planar shell and holes.
    ///
    /// The caller must first establish that every selected ring side matches
    /// the bounded Planar shell/hole interpretation.
    pub(crate) fn into_planar(self) -> Result<Self> {
        match self.region {
            region @ PolygonRegion::Planar { .. } => Ok(Self { region }),
            PolygonRegion::Surface { shell, holes } => Ok(Self::new(
                shell.ring,
                holes.iter().map(|hole| hole.ring.clone()).collect(),
            )),
            PolygonRegion::Full => Err(GeometryErrorKind::FullRequiresGeographicSpace.into()),
        }
    }

    /// Construct coordinate-free Full; publication requires geographic Space.
    pub(crate) const fn full() -> Self {
        Self {
            region: PolygonRegion::Full,
        }
    }

    /// Whether this value selects the entire geographic surface.
    pub(crate) const fn is_full(&self) -> bool {
        matches!(self.region, PolygonRegion::Full)
    }

    /// Whether this value retains a selected physical surface rather than a
    /// coordinate-plane fill. Stored bounds alone do not enclose that selection.
    pub(crate) const fn is_surface(&self) -> bool {
        match self.region {
            PolygonRegion::Planar { .. } => false,
            PolygonRegion::Surface { .. } | PolygonRegion::Full => true,
        }
    }

    /// Stored shell followed by holes, without interpreting their coordinates.
    pub(crate) fn rings(&self) -> StoredRings<'_> {
        match &self.region {
            PolygonRegion::Planar { shell, holes } => {
                StoredRings::Planar(std::iter::once(shell).chain(holes.iter()))
            },
            PolygonRegion::Surface { shell, holes } => {
                StoredRings::Surface(std::iter::once(shell).chain(holes.iter()))
            },
            PolygonRegion::Full => StoredRings::Full,
        }
    }

    /// Retained polygon-interior side of an admitted stored ring index.
    ///
    /// Planar rings have no selected surface side. Full has no stored indices.
    pub(crate) fn ring_interior(&self, index: usize) -> Option<SurfaceSide> {
        debug_assert!(index < self.rings().len());
        match &self.region {
            PolygonRegion::Planar { .. } | PolygonRegion::Full => None,
            PolygonRegion::Surface { shell, holes } => Some(if index == 0 {
                shell.interior
            } else {
                holes
                    .get(index.wrapping_sub(1))
                    .expect("stored surface ring index was admitted")
                    .interior
            }),
        }
    }

    /// Stored exterior coordinates; Full has no exterior coordinate record.
    pub(crate) const fn shell(&self) -> Option<&Ring> {
        match &self.region {
            PolygonRegion::Planar { shell, .. } => Some(shell),
            PolygonRegion::Surface { shell, .. } => Some(&shell.ring),
            PolygonRegion::Full => None,
        }
    }

    /// Stored hole coordinates, independent of geographic side selection.
    pub(crate) fn holes(&self) -> impl ExactSizeIterator<Item = &Ring> {
        self.rings().skip(1)
    }

    /// Transform closed coordinate columns without changing boundary traversal.
    ///
    /// The caller owns transport of physical selection for a map that changes
    /// surface orientation or model. This operation carries the stored side;
    /// it does not reinterpret transformed coordinates as fresh directed input.
    pub(in crate::geometry) fn try_map_ring_seqs<E>(
        &self,
        mut transform: impl FnMut(&CoordSeq) -> Result<CoordSeq, E>,
    ) -> Result<Self, E>
    where
        E: From<crate::error::Error>,
    {
        self.try_map_stored_rings(|ring, _| {
            Ok((Ring::try_from_closed(transform(ring.coords())?)?, false))
        })
    }

    /// Rebuild raw callback records, preserving the side of each surviving ring.
    ///
    /// Empty callback sequences remove records under the coordinate-layout
    /// contract. Removing the shell while retaining a hole is rejected. All
    /// callbacks run before that layout check; ring-admission and provider
    /// errors retain their ordinary traversal precedence. Full has no records.
    pub(in crate::geometry) fn try_map_coordinate_sequences<E>(
        &self,
        transform: &mut impl FnMut(&CoordSeq) -> Result<CoordSeq, E>,
    ) -> Result<Option<Self>, E>
    where
        E: From<crate::error::Error>,
    {
        let mut map_ring = |ring: &Ring| -> Result<Option<Ring>, E> {
            let coordinates = transform(ring.coords())?;
            if coordinates.is_empty() {
                Ok(None)
            } else {
                Ok(Some(Ring::closed_coordseq(coordinates)?))
            }
        };
        Ok(match &self.region {
            PolygonRegion::Planar { shell, holes } => {
                map_coordinate_boundary_layout(shell, holes, &mut map_ring)?
                    .map(|(shell, holes)| Self::new(shell, holes))
            },
            PolygonRegion::Surface { shell, holes } => {
                map_coordinate_boundary_layout(shell, holes, &mut |boundary: &SurfaceRing| {
                    map_ring(&boundary.ring)
                        .map(|ring| ring.map(|ring| boundary.with_traversal(ring, false)))
                })?
                .map(|(shell, holes)| Self::surface(shell, holes))
            },
            PolygonRegion::Full => Some(Self::full()),
        })
    }

    /// Map coordinate records with shell-collapse semantics, retaining each
    /// surviving geographic side. A removed shell removes the polygon before
    /// visiting holes; removed holes are omitted. Full invokes no callback.
    pub(crate) fn map_rings_collapsing(
        &self,
        mut transform: impl FnMut(&CoordSeq) -> Result<Option<CoordSeq>>,
    ) -> Result<Option<Self>> {
        let mut map_ring = |ring: &Ring| {
            transform(ring.coords()).map(|coordinates| coordinates.and_then(Ring::from_closed))
        };
        Ok(match &self.region {
            PolygonRegion::Planar { shell, holes } => {
                map_collapsing_boundaries(shell, holes, &mut map_ring)?
                    .map(|(shell, holes)| Self::new(shell, holes))
            },
            PolygonRegion::Surface { shell, holes } => {
                map_collapsing_boundaries(shell, holes, &mut |boundary: &SurfaceRing| {
                    map_ring(&boundary.ring)
                        .map(|ring| ring.map(|ring| boundary.with_traversal(ring, false)))
                })?
                .map(|(shell, holes)| Self::surface(shell, holes))
            },
            PolygonRegion::Full => Some(Self::full()),
        })
    }

    /// Map each ring with a receipt identifying whether its traversal reversed.
    ///
    /// The callback receives the ring's hole role and returns the replacement
    /// with its traversal-reversal receipt. Full has no stored records and
    /// invokes no callback. Side transport belongs here, before publication.
    pub(in crate::geometry) fn try_map_stored_rings<E>(
        &self,
        mut transform: impl FnMut(&Ring, bool) -> Result<(Ring, bool), E>,
    ) -> Result<Self, E> {
        Ok(match &self.region {
            PolygonRegion::Planar { shell, holes } => {
                let (shell, _) = transform(shell, false)?;
                let mut output = Vec::with_capacity(holes.len());
                for hole in holes.iter() {
                    output.push(transform(hole, true)?.0);
                }
                Self::new(shell, output)
            },
            PolygonRegion::Surface { shell, holes } => {
                let (ring, reversed) = transform(&shell.ring, false)?;
                let shell = shell.with_traversal(ring, reversed);
                let mut output = Vec::with_capacity(holes.len());
                for hole in holes.iter() {
                    let (ring, reversed) = transform(&hole.ring, true)?;
                    output.push(hole.with_traversal(ring, reversed));
                }
                Self::surface(shell, output)
            },
            PolygonRegion::Full => Self::full(),
        })
    }

    /// Reverse stored traversal while retaining the represented surface region.
    pub(in crate::geometry) fn reverse(&self) -> Result<Self> {
        self.try_map_stored_rings(|ring, _| Ok((ring.reversed()?, true)))
    }

    /// Orient stored shell and holes without changing their selected interiors.
    pub(in crate::geometry) fn orient(&self, exterior_cw: bool) -> Result<Self> {
        self.try_map_stored_rings(|ring, hole| {
            constructive::oriented_ring(ring, exterior_cw ^ hole)
        })
    }

    /// Canonical coordinate order with retained geographic side selection.
    pub(in crate::geometry) fn normalize(&self) -> Result<Self> {
        let canonical = |ring: &Ring, hole| {
            let (coords, reversed) = constructive::canonical_ring_seq(ring.coords(), hole)?;
            Ok::<_, crate::error::Error>((Ring::try_from_closed(coords)?, reversed))
        };
        Ok(match &self.region {
            PolygonRegion::Planar { shell, holes } => {
                let shell = canonical(shell, false)?.0;
                let mut output = Vec::with_capacity(holes.len());
                for hole in holes.iter() {
                    output.push(canonical(hole, true)?.0);
                }
                output.sort_unstable_by(compare_point_slices);
                Self::new(shell, output)
            },
            PolygonRegion::Surface { shell, holes } => {
                let (ring, reversed) = canonical(&shell.ring, false)?;
                let shell = shell.with_traversal(ring, reversed);
                let mut output = Vec::with_capacity(holes.len());
                for hole in holes.iter() {
                    let (ring, reversed) = canonical(&hole.ring, true)?;
                    output.push(hole.with_traversal(ring, reversed));
                }
                output.sort_unstable_by(|left, right| {
                    compare_point_slices(&left.ring, &right.ring)
                        .then_with(|| left.interior.cmp(&right.interior))
                });
                Self::surface(shell, output)
            },
            PolygonRegion::Full => Self::full(),
        })
    }

    /// Compare stored coordinates and areal interpretation at a coordinate tolerance.
    pub(in crate::geometry) fn equals_exact_impl<const Z: bool, const M: bool>(
        &self,
        other: &Self,
        tolerance: f64,
    ) -> bool {
        match (&self.region, &other.region) {
            (
                PolygonRegion::Planar {
                    shell: left,
                    holes: left_holes,
                },
                PolygonRegion::Planar {
                    shell: right,
                    holes: right_holes,
                },
            ) => {
                points_equal_exact::<Z, M, _, _>(left, right, tolerance)
                    && left_holes.len() == right_holes.len()
                    && left_holes
                        .iter()
                        .zip(right_holes.iter())
                        .all(|(left, right)| {
                            points_equal_exact::<Z, M, _, _>(left, right, tolerance)
                        })
            },
            (
                PolygonRegion::Surface {
                    shell: left,
                    holes: left_holes,
                },
                PolygonRegion::Surface {
                    shell: right,
                    holes: right_holes,
                },
            ) => {
                let equal = |left: &SurfaceRing, right: &SurfaceRing| {
                    left.interior == right.interior
                        && points_equal_exact::<Z, M, _, _>(&left.ring, &right.ring, tolerance)
                };
                equal(left, right)
                    && left_holes.len() == right_holes.len()
                    && left_holes
                        .iter()
                        .zip(right_holes.iter())
                        .all(|(left, right)| equal(left, right))
            },
            (PolygonRegion::Full, PolygonRegion::Full) => true,
            (PolygonRegion::Planar { .. }, PolygonRegion::Surface { .. } | PolygonRegion::Full)
            | (PolygonRegion::Surface { .. }, PolygonRegion::Planar { .. } | PolygonRegion::Full)
            | (PolygonRegion::Full, PolygonRegion::Planar { .. } | PolygonRegion::Surface { .. }) => {
                false
            },
        }
    }

    pub(crate) fn heap_bytes_saturating(&self) -> usize {
        match &self.region {
            PolygonRegion::Planar { shell, holes } => {
                shell.coords().heap_bytes_saturating().saturating_add(
                    holes.heap_bytes_with(|ring| ring.coords().heap_bytes_saturating()),
                )
            },
            PolygonRegion::Surface { shell, holes } => {
                shell.ring.coords().heap_bytes_saturating().saturating_add(
                    holes.heap_bytes_with(|ring| ring.ring.coords().heap_bytes_saturating()),
                )
            },
            PolygonRegion::Full => 0,
        }
    }

    pub(crate) fn logical_heap_bytes_saturating(&self) -> usize {
        match &self.region {
            PolygonRegion::Planar { shell, holes } => shell
                .coords()
                .logical_heap_bytes_saturating()
                .saturating_add(
                    holes.heap_bytes_with(|ring| ring.coords().logical_heap_bytes_saturating()),
                ),
            PolygonRegion::Surface { shell, holes } => shell
                .ring
                .coords()
                .logical_heap_bytes_saturating()
                .saturating_add(
                    holes
                        .heap_bytes_with(|ring| ring.ring.coords().logical_heap_bytes_saturating()),
                ),
            PolygonRegion::Full => 0,
        }
    }
}

impl AsRef<Self> for Polygon {
    fn as_ref(&self) -> &Self {
        self
    }
}

impl crate::HeapSize for Polygon {
    fn heap_bytes(&self) -> usize {
        self.heap_bytes_saturating()
    }
}

/// Raw sequence replacement keeps shell/hole layout independent of ring storage.
fn map_coordinate_boundary_layout<B, E>(
    shell: &B,
    holes: &[B],
    transform: &mut impl FnMut(&B) -> Result<Option<B>, E>,
) -> Result<Option<(B, Vec<B>)>, E>
where
    E: From<crate::error::Error>,
{
    let shell = transform(shell)?;
    let mut output = Vec::with_capacity(holes.len());
    for hole in holes {
        if let Some(hole) = transform(hole)? {
            output.push(hole);
        }
    }
    match shell {
        Some(shell) => Ok(Some((shell, output))),
        None if output.is_empty() => Ok(None),
        None => Err(GeometryErrorKind::message(
            "mapped polygon has nonempty holes but an empty shell",
        )
        .into()),
    }
}

/// Map stored boundaries until shell removal; holes retain their original order.
fn map_collapsing_boundaries<T>(
    shell: &T,
    holes: &[T],
    transform: &mut impl FnMut(&T) -> Result<Option<T>>,
) -> Result<Option<(T, Vec<T>)>> {
    let Some(shell) = transform(shell)? else {
        return Ok(None);
    };
    let mut output = Vec::with_capacity(holes.len());
    for hole in holes {
        if let Some(hole) = transform(hole)? {
            output.push(hole);
        }
    }
    Ok(Some((shell, output)))
}

/// Allocation-free coordinate iteration over either boundary representation.
pub(crate) enum StoredRings<'a> {
    Planar(Chain<Once<&'a Ring>, slice::Iter<'a, Ring>>),
    Surface(Chain<Once<&'a SurfaceRing>, slice::Iter<'a, SurfaceRing>>),
    Full,
}

impl<'a> Iterator for StoredRings<'a> {
    type Item = &'a Ring;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Planar(rings) => rings.next(),
            Self::Surface(rings) => rings.next().map(|selected| &selected.ring),
            Self::Full => None,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Planar(rings) => rings.size_hint(),
            Self::Surface(rings) => rings.size_hint(),
            Self::Full => (0, Some(0)),
        }
    }

    fn count(self) -> usize {
        self.len()
    }

    fn nth(&mut self, index: usize) -> Option<Self::Item> {
        match self {
            Self::Planar(rings) => rings.nth(index),
            Self::Surface(rings) => rings.nth(index).map(|selected| &selected.ring),
            Self::Full => None,
        }
    }
}

impl ExactSizeIterator for StoredRings<'_> {
    fn len(&self) -> usize {
        // One shell plus a physically retained slice cannot overflow usize.
        self.size_hint().0
    }
}

impl std::iter::FusedIterator for StoredRings<'_> {}
