//! Attempt-local original side receipts for actual bounded Chart fragments.
//!
//! A receipt names original connected faces on this oriented fragment only.
//! In particular it does not relabel the generated exterior of either graph.

use super::{HostIntervalUse, JointRenderDrawing, TileGroup};
use crate::error::Result;
use crate::geometry::embedding_completion::rounding::PlanarInputCells as _;
use crate::geometry::graph::{CellTopology as _, forward_dart};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::space_conversion::regions::RegionSource as _;
use crate::geometry::space_conversion::regions::coverage::interfaces::OriginalCoverageFace;
use crate::geometry::space_conversion::regions::coverage::relation::PairSide;
use crate::geometry::space_conversion::regions::coverage::shared::RetainedSharedInterval;
use crate::geometry::space_conversion::regions::source_location::OriginalGeometryLocation;
use crate::geometry::topology::SelectedChartComplex;
use crate::geometry::{ExactRational, OriginalSource, TileGrid};

type Chord = [[ExactRational; 2]; 2];
type Faces = [OriginalCoverageFace; 2];

pub(super) enum LocalFaces {
    /// The ordinary transport path is authoritative for this fragment.
    Inapplicable,
    Unresolved,
    Conflict,
    Known(Faces),
}

impl JointRenderDrawing<'_, '_, '_, '_, '_> {
    /// Use complete connected transport, or resolve its missing sides on this
    /// canonical mixed chord only. Local evidence never relabels a mixed face.
    pub(super) fn chart_host_faces(
        &self,
        [carrier, foreign]: [usize; 2],
        fragment: &HostIntervalUse,
        transported: [Option<OriginalCoverageFace>; 2],
    ) -> Result<LocalFaces> {
        if let [Some(left), Some(right)] = transported {
            // Complete transport already considered every carrier input. A
            // local query can decline at a computational cut even when both
            // sectors have known connected original ancestry.
            return Ok(LocalFaces::Known([left, right]));
        }
        let [source, other] = [carrier, foreign].map(|group| self.source.stages.group(group));
        if matches!(&source.group.source, OriginalSource::Planar(_))
            && matches!(&other.group.source, OriginalSource::Chart(_))
        {
            return self.projected_wall_hosts([carrier, foreign], fragment, transported);
        }
        let (OriginalSource::Chart(chart), OriginalSource::Chart(_)) =
            (&source.group.source, &other.group.source)
        else {
            return Ok(LocalFaces::Inapplicable);
        };
        if !source.stage.restricts_original_support() && !other.stage.restricts_original_support() {
            return Ok(LocalFaces::Inapplicable);
        }
        let mut direct = [None; 2];
        let mut carrier_input = false;
        let mut missing = false;
        for native in self.cells.input_uses(fragment.mixed_span) {
            for use_ in self.inputs.edge_uses(native.input) {
                if use_.group != carrier {
                    continue;
                }
                carrier_input = true;
                let mut faces = source
                    .stage
                    .original_interval_faces(use_.interval.span)
                    .map(|face| face.map(|face| source.group.geometry.face(face)));
                if native.reversed ^ use_.reversed {
                    faces.reverse();
                }
                for ((known, actual), from_transport) in
                    direct.iter_mut().zip(faces).zip(transported)
                {
                    if let Some(actual) = actual {
                        if known.is_some_and(|old| old != actual)
                            || from_transport.is_some_and(|old| old != actual)
                        {
                            return Ok(LocalFaces::Conflict);
                        }
                        *known = Some(actual);
                    } else {
                        missing = true;
                    }
                }
            }
        }
        if carrier_input {
            return Ok(match direct {
                [Some(left), Some(right)] if !missing => LocalFaces::Known([left, right]),
                _ => LocalFaces::Unresolved,
            });
        }
        let tile = self.mixed_chord(fragment.mixed_span);
        let local = if let Some((native, reversed)) = source.stage.chart_fragment_preimage(&tile)? {
            chart
                .area_query()?
                .exact_directed_fragment_faces(&native)?
                .map(|mut faces| {
                    if reversed {
                        faces.reverse();
                    }
                    faces.map(|face| source.group.geometry.face(face))
                })
        } else {
            // The current rendering extent can end before the other source's
            // guard. Independently qualify the held forward map on the named
            // ORIGINAL wall, not on an extrapolation of the current map.
            let mut found = None;
            for (groups, shared) in self.source.samples.directory().shared_intervals() {
                if groups != [carrier, foreign]
                    || !matches!(
                        shared,
                        RetainedSharedInterval::ExactIdentity(_)
                            | RetainedSharedInterval::FixedAffine(_)
                    )
                {
                    continue;
                }
                let [
                    OriginalGeometryLocation::NativeSpan { span, .. },
                    OriginalGeometryLocation::NativeSpan { span: last, .. },
                ] = &fragment.original
                else {
                    continue;
                };
                if span != last
                    || !shared
                        .originals()
                        .foreign_native
                        .iter()
                        .any(|binding| binding.span == *span)
                {
                    continue;
                }
                for binding in &shared.originals().carriers {
                    if let Some(value) =
                        forward_wall(source, chart, binding.span, &tile, self.source.stages.grid)?
                    {
                        if found.is_some_and(|old| old != value) {
                            return Ok(LocalFaces::Conflict);
                        }
                        found = Some(value);
                    }
                }
            }
            found
        };
        Ok(match local {
            Some(faces)
                if transported
                    .into_iter()
                    .zip(faces)
                    .any(|(old, actual)| old.is_some_and(|old| old != actual)) =>
            {
                LocalFaces::Conflict
            },
            Some(faces) => LocalFaces::Known(faces),
            None => LocalFaces::Unresolved,
        })
    }

    /// Read the sides of a retained literal wall when its current image ended
    /// before the Chart's conservative clipping boundary. The native fragment
    /// must be on the admitted axis and its actual chord must lie within that
    /// same original wall. This supplies neither a current Planar edge nor an
    /// endpoint receipt for a different Chart port.
    fn projected_wall_hosts(
        &self,
        groups: [usize; 2],
        fragment: &HostIntervalUse,
        transported: [Option<OriginalCoverageFace>; 2],
    ) -> Result<LocalFaces> {
        let [plane, chart] = groups.map(|group| self.source.stages.group(group));
        if !chart.stage.restricts_original_support()
            || !plane.request.is_coordinate_identity()
            || !chart.request.is_raw_web_mercator_forward()
            || !matches!(chart.request.source_coordinate_sheet(),
                crate::crs::SourceCoordinateSheet::Geographic(frame)
                    if frame == crate::geographic::GeographicFrame::crs84())
        {
            return Ok(LocalFaces::Inapplicable);
        }
        let [
            OriginalGeometryLocation::NativeSpan { span, parameter: a },
            OriginalGeometryLocation::NativeSpan {
                span: last,
                parameter: b,
            },
        ] = &fragment.original
        else {
            return Ok(LocalFaces::Inapplicable);
        };
        if span != last {
            return Ok(LocalFaces::Inapplicable);
        }
        let grid = self.source.stages.grid;
        let tile = self.mixed_chord(fragment.mixed_span);
        let mut found = None;
        for (pair, shared) in self.source.samples.directory().shared_intervals() {
            let RetainedSharedInterval::MercatorAxis(axis) = shared else {
                continue;
            };
            if pair != groups || axis.is_parallel() {
                continue;
            }
            if axis.chart_side() != PairSide::Foreign {
                continue;
            }
            for binding in axis
                .native_occurrences(PairSide::Foreign)
                .iter()
                .filter(|binding| binding.span == *span)
            {
                if !within(binding.parameters.each_ref(), a)?
                    || !within(binding.parameters.each_ref(), b)?
                {
                    continue;
                }
                // Do not extrapolate from coincident or rounded target points:
                // the foreign source must replay this actual mixed chord on
                // the held raw map in its own original native clock.
                let [first, last] = fragment.original.each_ref().map(|address| {
                    let [x, y] = chart.group.geometry_at(address)?;
                    let mapped =
                        chart
                            .request
                            .map_sample_xy(crate::geometry::Point::new_raw_xy(
                                x.round()?,
                                y.round()?,
                            ))?;
                    grid.position_exact(
                        &ExactRational::from_f64(mapped.x),
                        &ExactRational::from_f64(mapped.y),
                    )
                });
                let replay = [first?, last?];
                if replay != tile && replay.iter().rev().ne(&tile) {
                    continue;
                }
                for binding in axis.native_occurrences(PairSide::Carrier) {
                    let ends = binding.parameters.each_ref().map(|parameter| {
                        let [x, y] = plane.group.sample_geometry(binding.span, parameter)?;
                        grid.position_exact(&x, &y)
                    });
                    let [first, last] = ends;
                    let line = [first?, last?];
                    // This receipt is only for the retained bounded meridian,
                    // not its infinite axis or an extension past a true vertex.
                    let y = [&line[0][1], &line[1][1]];
                    if tile.iter().any(|p| p[0] != line[0][0])
                        || !within(y, &tile[0][1])?
                        || !within(y, &tile[1][1])?
                    {
                        continue;
                    }
                    let reverse =
                        tile[0][1].try_cmp(&tile[1][1])? != line[0][1].try_cmp(&line[1][1])?;
                    let mut faces = plane.group.original_span_faces(binding.span);
                    if reverse
                        ^ binding.parameters[0]
                            .try_cmp(&binding.parameters[1])?
                            .is_gt()
                    {
                        faces.reverse();
                    }
                    if found.is_some_and(|old| old != faces)
                        || transported
                            .iter()
                            .zip(faces)
                            .any(|(old, face)| old.is_some_and(|old| old != face))
                    {
                        return Ok(LocalFaces::Conflict);
                    }
                    found = Some(faces);
                }
            }
        }
        Ok(found.map_or(LocalFaces::Inapplicable, LocalFaces::Known))
    }

    /// Canonical mixed dart in the continuous downward tile frame.
    #[expect(
        clippy::indexing_slicing,
        reason = "the mixed drawing owns both node namespaces"
    )]
    fn mixed_chord(&self, span: usize) -> Chord {
        self.cells.span_nodes(span).map(|node| {
            let port =
                self.inputs.vertices[self.cells.input_node_ordinals()[node as usize] as usize];
            self.source.coordinates(port.group, port.port).clone()
        })
    }
}

/// Closed containment in a directed native interval.
fn within([a, b]: [&ExactRational; 2], point: &ExactRational) -> Result<bool> {
    let a = point.try_cmp(a)?;
    let b = point.try_cmp(b)?;
    Ok(a.is_eq() || b.is_eq() || a != b)
}

fn dart(span: usize) -> u32 {
    forward_dart(span)
}

/// A named original native wall supplies sectors only after its complete
/// independently qualified forward image contains the actual mixed chord.
fn forward_wall(
    source: &TileGroup<'_, '_, '_>,
    chart: &SelectedChartComplex,
    span: usize,
    tile: &Chord,
    grid: &TileGrid,
) -> Result<Option<Faces>> {
    let dart = dart(span);
    let Some(bounds) = chart.native_span_coordinate_cover(dart)? else {
        return Ok(None);
    };
    let Some(law) = source
        .request
        .chart_to_cartesian_affine(|| Ok(Some(bounds)))?
    else {
        return Ok(None);
    };
    let project = |[x, y]: [ExactRational; 2]| -> Result<_> {
        let point = [x, y];
        let Some((image, _)) = law.image_xy_box_exact(&point, &point)? else {
            return Ok(None);
        };
        grid.position_exact(&image[0], &image[1]).map(Some)
    };
    let [a, b] = chart
        .conversion_ordinary_exact_span_points(dart)?
        .map(|p| project([p.x, p.y]));
    let Some(line) = a?.zip(b?).map(Into::into) else {
        return Ok(None);
    };
    let Some(reverse) = contained_direction(&line, tile)? else {
        return Ok(None);
    };
    let Some(reversed_xy) = law.xy_reversed()? else {
        return Ok(None);
    };
    // The parameter order above compares both chords in the same Down tile
    // coordinates, so their common Y reflection does not change `reverse`.
    // Mixed faces are labeled in the Up frame: graph admission reflects Y
    // back, leaving positive per-axis grid scales and the held law's sign.
    let dart = dart ^ u32::from(reverse ^ reversed_xy);
    Ok(Some(
        [dart, dart ^ 1].map(|d| source.group.geometry.face(chart.left_face(d))),
    ))
}

fn contained_direction(line: &Chord, fragment: &Chord) -> Result<Option<bool>> {
    if line[0] == line[1] || fragment[0] == fragment[1] {
        return Ok(None);
    }
    let [a, b] = fragment
        .each_ref()
        .map(|point| project_rational_segment(line, point));
    let [a, b] = [a?, b?];
    for (u, point) in [&a, &b].into_iter().zip(fragment) {
        if interpolate_rational_segment(line, u)? != *point {
            return Ok(None);
        }
    }
    Ok(Some(a.try_cmp(&b)?.is_gt()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::space_conversion::regions::coverage::interfaces::OriginalGroupGeometry;
    use crate::geometry::{ExpansionBudget, TopologyDomain};

    #[test]
    fn chart_host_open_fragment_cannot_cross_an_original_wall() {
        let polygon = crate::io::parse_wkt("POLYGON((1 1,4 1,4 4,1 4,1 1))").unwrap();
        let factor =
            crate::geographic::AngularFactor::try_new("degree", std::f64::consts::PI / 180.0)
                .unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(factor, factor, 0.0).unwrap();
        let OriginalSource::Chart(chart) = OriginalSource::build_rows(
            TopologyDomain::Chart(frame),
            &[polygon],
            &mut ExpansionBudget::for_input("coverage", "original Chart host proof"),
        )
        .unwrap() else {
            unreachable!()
        };
        let query = chart.area_query().unwrap();
        let faces = |points: [[f64; 2]; 2]| {
            query
                .exact_directed_fragment_faces(&points.map(|p| p.map(ExactRational::from_f64)))
                .unwrap()
        };
        // The retained Chart mesh has a transparent computational meridian
        // at longitude 2.5. Positive controls stay in one original cell.
        let interior = faces([[1.25, 2.0], [1.75, 2.0]]).unwrap();
        assert_eq!(interior[0], interior[1]);
        let wall = faces([[1.25, 1.0], [1.75, 1.0]]).unwrap();
        assert_eq!(wall[0], interior[0]);
        assert_ne!(wall[0], wall[1]);
        assert_eq!(faces([[1.75, 1.0], [1.25, 1.0]]), Some([wall[1], wall[0]]));
        assert!(faces([[1.5, 0.5], [1.5, 2.0]]).is_none());
        // The same local query declines across the transparent meridian, but
        // the connected coverage face does not change there.
        let other = faces([[3.25, 2.0], [3.75, 2.0]]).unwrap();
        let geometry =
            OriginalGroupGeometry::build(&OriginalSource::Chart(std::sync::Arc::clone(&chart)));
        assert_eq!(
            interior.map(|face| geometry.face(face)),
            other.map(|face| geometry.face(face))
        );
        assert!(faces([[2.0, 2.0], [3.0, 2.0]]).is_none());
    }
}
