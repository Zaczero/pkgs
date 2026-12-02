//! Bounded original polygon-member paths in one held rational tile image.
//!
//! Layouts come from the original native member-support owner. Target
//! publication rooting orders their shells; generated components never become
//! original member identities.

#[cfg(test)]
use std::collections::BTreeMap;

use super::{FieldSample, TileFieldRecipients, TileSourceImage};
use crate::error::Result;
#[cfg(test)]
use crate::geometry::Shape;
use crate::geometry::graph::{ArealLayout, SelectedLayout, try_forward_dart};
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::space_conversion::regions::{
    RefinementInterval, RegionAccounts, RegionSource, RegionWalks,
};
#[cfg(test)]
use crate::geometry::tile_grid::GridCoverageRow;
use crate::geometry::tile_grid::{
    CoverageEligibilityPath, CoveragePolygonPaths, GridSourceEdge, GridSourceVisit,
};
use crate::geometry::{CoordinateAxes, ExactRational};

/// A source-established bounded view of an original member.
///
/// The supplying owner retains the original selected-side and restriction
/// semantics. An actual restriction can bound original Full support with native
/// closure guards. An unrestricted Full background is not an empty boundary list.
pub(super) struct PolygonMember<'source> {
    row: usize,
    polygon: usize,
    axes: CoordinateAxes,
    layout: &'source SelectedLayout,
}

impl<'source> PolygonMember<'source> {
    /// Bind this original member when it has bounded or empty native support.
    ///
    /// `None` retains an undivided Full obligation with the supplying controller;
    /// it must obtain an admitted target background rather than invent an outline.
    pub(super) fn bounded(
        row: usize,
        polygon: usize,
        axes: CoordinateAxes,
        layout: &'source SelectedLayout,
    ) -> Option<Self> {
        (!matches!(layout.areal, ArealLayout::Full)).then_some(Self {
            row,
            polygon,
            axes,
            layout,
        })
    }
}

/// Original-member ownership behind one supplied fill or eligibility path.
struct PolygonPathBinding {
    polygon: usize,
    axes: CoordinateAxes,
    ports: Vec<usize>,
    intervals: Vec<Option<RefinementInterval>>,
}

impl PolygonPathBinding {
    /// Retained sampling receipt of an edge issued by this path, if it has one.
    #[expect(
        clippy::indexing_slicing,
        reason = "the common grid's input edge addresses this aligned path interval census"
    )]
    fn interval(&self, edge: usize) -> Option<&RefinementInterval> {
        self.intervals[edge].as_ref()
    }

    /// Source port at an endpoint of an edge issued by this path.
    #[expect(
        clippy::indexing_slicing,
        reason = "the grid issues endpoint indices in the original collected path"
    )]
    fn port(&self, endpoint: usize) -> usize {
        self.ports[endpoint]
    }

    /// Match an interval sample against its actual port in the path traversal.
    fn aligned_endpoint<'interval>(
        &self,
        edge: usize,
        interval: &'interval RefinementInterval,
        end: bool,
    ) -> Option<&'interval super::super::SpanSample> {
        let [first, last] = interval.samples.each_ref();
        let sample = if end { last } else { first };
        // Callers already found this edge in the allocated interval census.
        (self.ports.get(edge.wrapping_add(usize::from(end))) == Some(&sample.port))
            .then_some(sample)
    }
}

/// Original member/interval bindings for the collected grid input paths.
///
/// Path indices are local to the containing request-borrowed source stage.
/// Combining groups rebases only that input directory, never original IDs.
pub(in crate::geometry::space_conversion::regions) struct PolygonGridBindings {
    paths: Vec<PolygonPathBinding>,
}

/// One stage's occupied geometry and independent field-interest grid input.
///
/// Input path IDs flatten polygon rings first, then eligibility paths. Only the
/// existing common grid decides which original members/sites remain recipients.
pub(in crate::geometry::space_conversion::regions) struct PolygonGridInput {
    pub(in crate::geometry::space_conversion::regions) polygons: Vec<CoveragePolygonPaths>,
    pub(in crate::geometry::space_conversion::regions) eligibility: Vec<CoverageEligibilityPath>,
    pub(in crate::geometry::space_conversion::regions) bindings: PolygonGridBindings,
}

impl PolygonGridBindings {
    /// Every actual collected path edge for this same directed source occurrence.
    /// Reversal is allowed by the ring walk; equal port numbers alone are not.
    pub(in crate::geometry::space_conversion::regions) fn occurrence_edges<'a>(
        &'a self,
        interval: &'a RefinementInterval,
    ) -> impl Iterator<Item = (usize, usize)> + 'a {
        let same = |a: &super::super::SpanSample, b: &super::super::SpanSample| {
            a.port == b.port && a.parameter == b.parameter
        };
        self.paths
            .iter()
            .enumerate()
            .flat_map(move |(path, binding)| {
                binding
                    .intervals
                    .iter()
                    .enumerate()
                    .filter_map(move |(edge, candidate)| {
                        let candidate = candidate.as_ref()?;
                        let [a, b] = candidate.samples.each_ref();
                        let [c, d] = interval.samples.each_ref();
                        (candidate.span == interval.span
                            && (same(a, c) && same(b, d) || same(a, d) && same(b, c)))
                        .then_some((path, edge))
                    })
            })
    }

    /// Endpoint port in the supplied ring traversal, only for a genuine Event.
    pub(in crate::geometry::space_conversion::regions) fn event_port(
        &self,
        path: usize,
        edge: usize,
        end: bool,
    ) -> Option<usize> {
        let binding = self.paths.get(path)?;
        let interval = binding.intervals.get(edge)?.as_ref()?;
        let sample = binding.aligned_endpoint(edge, interval, end)?;
        sample.parameter.event()?;
        Some(sample.port)
    }

    /// Confirm that this actual routed candidate is a real endpoint image of
    /// the identified input edge, rather than a grid anchor or center probe.
    pub(in crate::geometry::space_conversion::regions) fn has_endpoint_visit(
        &self,
        path: usize,
        visit: &GridSourceVisit,
        origin: &GridSourceEdge,
    ) -> bool {
        let Some(binding) = self.paths.get(path) else {
            return false;
        };
        let Some(Some(interval)) = binding.intervals.get(origin.input_edge) else {
            return false;
        };
        visit
            .endpoints
            .into_iter()
            .zip(&origin.parameters)
            .any(|(image, p)| {
                if !image {
                    return false;
                }
                let end = if p.is_zero() {
                    false
                } else if p.is_one() {
                    true
                } else {
                    return false;
                };
                binding
                    .aligned_endpoint(origin.input_edge, interval, end)
                    .is_some()
            })
    }

    /// Number of flattened input paths in this stage's grid directory.
    pub(in crate::geometry::space_conversion::regions) const fn path_count(&self) -> usize {
        self.paths.len()
    }
}

impl<C: RegionSource> TileSourceImage<'_, '_, '_, '_, '_, C> {
    /// Finish native polygon recipients whose current source views are bounded.
    ///
    /// `None` leaves the complete set with the enclosing controller for native
    /// Full/background admission. A bounded restriction of original Full uses its
    /// actual admitted closure, not an invented original outline or target Full.
    /// No bounded sibling is published on the deferred path.
    /// Member IDs and field axes come from the original catalog, not generated
    /// union components or a caller-supplied assignment.
    #[cfg(test)]
    pub(super) fn finish_bounded_original_polygons(
        &mut self,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<Option<Vec<GridCoverageRow>>> {
        use crate::geometry::tile_grid::GridFeatureBudgets;

        let Some(PolygonGridInput {
            polygons,
            eligibility,
            bindings,
        }) = self.collect_bounded_original_polygons()?
        else {
            return Ok(None);
        };
        let row_count = self.mapped.complex.source_catalog().row_count;
        let routed = self
            .mapped
            .geometry
            .sampling
            .grid()
            .prepare_coverage_paths(
                polygons,
                eligibility,
                row_count,
                buffer,
                clip,
                track_collapse,
                GridFeatureBudgets::Feature(self.mapped.budget),
            )?;
        self.finish_polygon_fields(
            &bindings,
            routed
                .visits
                .iter()
                .map(|visit| (visit.path, visit, routed.visit_origin(visit))),
        )?;
        Ok(Some(routed.rows))
    }
}

impl<C: RegionSource, Accounts: RegionAccounts> TileSourceImage<'_, '_, '_, '_, '_, C, Accounts> {
    /// Collect bounded original members for a common grid shared with other stages.
    ///
    /// The paths and bindings are owned attempt scratch. Their port/interval
    /// indices still name this stage; final field work resumes that SAME stage.
    pub(in crate::geometry::space_conversion::regions) fn collect_bounded_original_polygons(
        &mut self,
    ) -> Result<Option<PolygonGridInput>> {
        self.collect_bounded_original_polygons_using(None)
    }

    /// Collect a checked joint assignment without replacing source observations.
    ///
    /// Coordinates name current ports in the continuous downward-tile frame and
    /// affect both fill and field-interest paths. Missing ports retain their mapped
    /// positions. The candidate supplies its own regional rooting; mixed drawing
    /// and host admission still belongs to the enclosing controller.
    /// Original field inputs, source intervals and port identities remain with
    /// this unchanged image.
    pub(in crate::geometry::space_conversion::regions) fn collect_bounded_original_polygons_with_candidate(
        &mut self,
        candidate: &super::super::construction::CheckedConstruction<[ExactRational; 2]>,
    ) -> Result<Option<PolygonGridInput>> {
        self.collect_bounded_original_polygons_using(Some(candidate))
    }

    /// Build the same path/binding directory for native and checked coordinates.
    fn collect_bounded_original_polygons_using(
        &mut self,
        candidate: Option<&super::super::construction::CheckedConstruction<[ExactRational; 2]>>,
    ) -> Result<Option<PolygonGridInput>> {
        let recipients = self.recipients;
        let layouts = &recipients.polygons;
        let catalog = self.mapped.complex.source_catalog();
        let faces = self
            .mapped
            .complex
            .polygon_faces()
            .expect("original-source construction retains member support");
        if !self.mapped.complex.restricts_original_support()
            && (0..catalog.polygons.len()).any(|polygon| faces.native_full(polygon))
        {
            // Opening a whole source chart is not a source restriction or target
            // background admission. Real restricted views already own their
            // bounded closed support, including its source-free closure guards.
            return Ok(None);
        }
        debug_assert_eq!(layouts.len(), catalog.polygons.len());
        let members = layouts
            .iter()
            .zip(&catalog.polygons)
            .enumerate()
            .map(|(polygon, (layout, original))| {
                let axes = polygon_axes(catalog, polygon);
                PolygonMember::bounded(original.row, polygon, axes, layout)
            })
            .collect::<Option<Vec<_>>>();
        let Some(members) = members else {
            return Ok(None);
        };
        let (polygons, mut bindings) = self.collect_polygons(&members, candidate)?;
        let eligibility = self.collect_field_interest(&mut bindings, &|port, point| {
            candidate
                .and_then(|checked| checked.coordinates().get(&port))
                .unwrap_or(point)
                .clone()
        })?;
        Ok(Some(PolygonGridInput {
            polygons,
            eligibility,
            bindings,
        }))
    }

    /// Collect source-established polygon members without choosing a grid pass.
    fn collect_polygons(
        &mut self,
        members: &[PolygonMember<'_>],
        candidate: Option<&super::super::construction::CheckedConstruction<[ExactRational; 2]>>,
    ) -> Result<(Vec<CoveragePolygonPaths>, PolygonGridBindings)> {
        let mut polygons = Vec::new();
        let mut bindings = Vec::new();
        for member in members {
            let boundaries = match &member.layout.areal {
                ArealLayout::Boundaries(boundaries) => boundaries,
                ArealLayout::Empty => continue,
                ArealLayout::Full => {
                    unreachable!("the member constructor excludes an undivided background")
                },
            };
            let mut walks = RegionWalks {
                rings: Vec::with_capacity(boundaries.len()),
                lines: Vec::new(),
                points: Vec::new(),
            };
            // Rooting only permutes complete rings. Key the attempt-local
            // payload by its actual supplied port sequence, not target XY or a
            // guessed original component number.
            let mut intervals = std::collections::BTreeMap::new();
            for (region, walk) in boundaries {
                let mut edges = Vec::new();
                let mut ports = self
                    .mapped
                    .walk_with_intervals(walk.darts(), |interval| edges.push(interval))?;
                if self.reference.reverse_native() {
                    ports.reverse();
                    edges.reverse();
                    for interval in edges.iter_mut().flatten() {
                        interval.samples.reverse();
                    }
                }
                intervals.insert(ports.clone(), edges);
                walks.rings.push((*region, ports));
            }
            let publication = match candidate {
                Some(checked) => checked.publication(),
                None => self.mapped.image.publication.as_ref(),
            };
            if let Some(publication) = publication {
                self.reference.order_image_walks(
                    self.mapped.complex,
                    member.layout,
                    &mut walks,
                    publication,
                )?;
            }
            for group in walks.rings.chunk_by(|left, right| left.0 == right.0) {
                let mut rings = Vec::with_capacity(group.len());
                for (_, ports) in group {
                    rings.push(
                        ports
                            .iter()
                            .map(|&port| {
                                candidate
                                    .and_then(|checked| checked.coordinates().get(&port))
                                    .unwrap_or_else(|| {
                                        self.mapped.image.point(port).tile_coordinates()
                                    })
                                    .clone()
                            })
                            .collect(),
                    );
                    bindings.push(PolygonPathBinding {
                        polygon: member.polygon,
                        axes: member.axes,
                        ports: ports.clone(),
                        intervals: intervals
                            .remove(ports)
                            .expect("rooting retains this actual source ring"),
                    });
                }
                polygons.push(CoveragePolygonPaths {
                    row: member.row,
                    member: member.polygon,
                    rings,
                });
            }
        }
        Ok((polygons, PolygonGridBindings { paths: bindings }))
    }

    /// Collect source-only nominations through this same stage's image/bindings.
    fn collect_field_interest(
        &mut self,
        bindings: &mut PolygonGridBindings,
        position: &impl Fn(usize, &[ExactRational; 2]) -> [ExactRational; 2],
    ) -> Result<Vec<CoverageEligibilityPath>> {
        let fields = &self.recipients.fields;
        let source = self.mapped.complex;
        let catalog = source.source_catalog();
        let mut output = Vec::with_capacity(fields.spans.len().wrapping_add(fields.points.len()));
        bindings.paths.reserve(output.capacity());
        for field in &fields.spans {
            let dart = try_forward_dart(field.span)?;
            let mut intervals = Vec::new();
            let ports = self
                .mapped
                .walk_with_intervals(&[dart], |interval| intervals.push(interval))?;
            output.push(CoverageEligibilityPath {
                row: catalog.polygon_row(field.polygon),
                member: field.polygon,
                points: ports
                    .iter()
                    .map(|&port| position(port, self.mapped.image.point(port).tile_coordinates()))
                    .collect(),
            });
            bindings.paths.push(PolygonPathBinding {
                polygon: field.polygon,
                axes: polygon_axes(catalog, field.polygon),
                ports,
                intervals,
            });
        }
        for field in &fields.points {
            let port = self.mapped.node(field.node);
            let point = position(port, self.mapped.image.point(port).tile_coordinates());
            // A duplicated point carrier lets the ordinary source-edge visitor
            // retain this actual native site's requests. It creates no source
            // span or occupied face.
            output.push(CoverageEligibilityPath {
                row: catalog.polygon_row(field.polygon),
                member: field.polygon,
                points: vec![point.clone(), point],
            });
            bindings.paths.push(PolygonPathBinding {
                polygon: field.polygon,
                axes: polygon_axes(catalog, field.polygon),
                ports: vec![port, port],
                intervals: vec![None],
            });
        }
        Ok(output)
    }

    /// Execute this stage's final eligible original fields after the common grid.
    ///
    /// Each tuple names a LOCAL binding path plus its actual global-grid visit
    /// and anchored original edge. A joint directory indexes visits once rather
    /// than rescanning all groups' sites for every source.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion::regions) fn finish_polygon_fields<'visits>(
        &self,
        bindings: &PolygonGridBindings,
        visits: impl IntoIterator<Item = (usize, &'visits GridSourceVisit, &'visits GridSourceEdge)>,
    ) -> Result<()> {
        self.finish_polygon_fields_with_endpoints(
            bindings,
            visits
                .into_iter()
                .map(|(path, visit, origin)| (path, visit, origin, false)),
        )
    }

    /// Complete field uses, keeping every required endpoint receipt separate.
    pub(in crate::geometry::space_conversion::regions) fn finish_polygon_fields_with_endpoints<
        'visits,
    >(
        &self,
        bindings: &PolygonGridBindings,
        visits: impl IntoIterator<
            Item = (
                usize,
                &'visits GridSourceVisit,
                &'visits GridSourceEdge,
                bool,
            ),
        >,
    ) -> Result<()> {
        let sources = self.mapped.field_sources();
        let mut fields = std::collections::BTreeMap::new();
        for (path, visit, origin, required_endpoint) in visits {
            #[expect(
                clippy::indexing_slicing,
                reason = "joint grid visits have been rebased to this source stage's local path census"
            )]
            let binding = &bindings.paths[path];
            if !binding.axes.has_z() {
                continue;
            }
            let samples = fields
                .entry((binding.polygon, visit.point.clone()))
                .or_insert_with(Vec::new);
            self.polygon_field_samples(
                &sources,
                binding,
                origin,
                visit,
                required_endpoint,
                samples,
            )?;
        }
        let mut recipients = TileFieldRecipients::default();
        for samples in fields.into_values() {
            recipients.push(samples);
        }
        recipients.execute(
            self.mapped.complex.source_catalog(),
            self.mapped.geometry.sampling.coordinate_request(),
            self.mapped.context,
        )
    }

    fn polygon_field_samples(
        &self,
        sources: &super::super::output::FieldSources<'_, C, super::TilePosition>,
        binding: &PolygonPathBinding,
        origin: &GridSourceEdge,
        visit: &GridSourceVisit,
        required_endpoint: bool,
        output: &mut Vec<FieldSample>,
    ) -> Result<()> {
        let before = output.len();
        let interval = binding.interval(origin.input_edge);
        for (is_image, parameter) in visit.endpoints.into_iter().zip(&origin.parameters) {
            if !is_image {
                continue;
            }
            let endpoint = if parameter.is_zero() {
                Some(origin.input_edge)
            } else if parameter.is_one() {
                Some(origin.input_edge.wrapping_add(1))
            } else {
                None
            };
            if let Some(endpoint) = endpoint {
                let port = binding.port(endpoint);
                let previous = output.len();
                let accepts = |root| {
                    OriginalScope::Polygon(binding.polygon)
                        .includes_root(self.mapped.complex.source_catalog(), root)
                };
                self.port_field_samples(sources, port, accepts, output)?;
                // Only this actual source occurrence can qualify an alias's
                // receipt. Neither a neighboring edge at this pixel nor an
                // interior visit gives access to the endpoint's field records.
                if let Some(interval) = interval
                    && interval.samples.iter().any(|sample| sample.port == port)
                {
                    for &alias in sources.span_endpoint_aliases(interval.span, port) {
                        self.port_field_samples(sources, alias, accepts, output)?;
                    }
                }
                if required_endpoint && output.len() == previous {
                    return Err(crate::geometry::GeometryErrorKind::message(
                        "a routed endpoint has no eligible original field receipt",
                    ));
                }
            }
        }
        if output.len() != before {
            // This pixel is an actual port image. Its source-issued row retains
            // bank brackets that a new center projection cannot reconstruct.
            return Ok(());
        }
        if required_endpoint {
            return Err(crate::geometry::GeometryErrorKind::message(
                "a routed endpoint has no eligible original field receipt",
            ));
        }
        if let Some(interval) = interval {
            self.interval_field_samples(
                interval,
                &visit.parameter,
                |root| {
                    OriginalScope::Polygon(binding.polygon)
                        .includes_root(self.mapped.complex.source_catalog(), root)
                },
                output,
            )?;
        }
        Ok(())
    }
}

/// Declared axes of this original member, never borrowed from a sibling row.
fn polygon_axes(catalog: &SourceCatalog, polygon: usize) -> CoordinateAxes {
    catalog
        .polygon_paths(polygon)
        .first()
        .map_or(CoordinateAxes::XY, |path| path.coordinates.axes())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::super::field_interest::FieldDemand;
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{GeodesicMetric, SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::overlay::{ExactSourceInventory, FrozenPlanarComplex};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::ConversionPrecision;
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::{
        Bounds, ExpansionBudget, SourceArcContext, TileGrid, ordinates, tile_grid,
    };

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn routed_meridian_station_keeps_only_its_independent_field_receipts() {
        use crate::geometry::OriginalSource;
        use crate::geometry::graph::CellTopology as _;
        use crate::geometry::space::GeometryModel;
        use crate::geometry::space_conversion::regions::source_location::OriginalGeometryLocation;
        use crate::geometry::space_conversion::regions::{
            SelectedRegionSource, select_region_source,
        };
        use crate::geometry::space_conversion::{RequestedImage, SpaceShapeTransform};

        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source = Space::new(frame, GeometryModel::Spherical).unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=laea +lat_0=10 +lon_0=10 +datum=WGS84 +units=m +type=crs",
        )));
        let transform =
            SpaceShapeTransform::new(&source, target, TransformOptions::default(), None, false)
                .unwrap();
        let operation = &transform.coordinates;
        let Shape::Polygon(polygon) =
            crate::io::parse_wkt("POLYGON Z ((0 0 1,1 0 2,1 30 3,0 30 4,0 0 1))").unwrap()
        else {
            unreachable!()
        };
        let shape = Shape::Polygon(polygon.with_surface_sides(vec![SurfaceSide::Left]).unwrap());
        let mut budget = ExpansionBudget::for_input("meridian fields", "original");
        let original =
            OriginalSource::build_rows(operation.source_domain(), &[shape], &mut budget).unwrap();
        let OriginalSource::Spherical(sphere) = &original else {
            unreachable!()
        };
        let xy = [1.0, 15.0].map(ExactRational::from_f64);
        let span = (0..sphere.span_count())
            .find(|&span| {
                super::super::super::source_placement::original_coordinate_circle_wall(
                    sphere, span, &xy,
                )
                .unwrap()
                .is_some()
            })
            .unwrap();
        let half = ExactRational::from_f64(0.5);
        let metric = || transform.source_metric();
        let context =
            SourceArcContext::<GeodesicMetric>::new(operation.source_domain(), Some(&metric));
        let mut budget = ExpansionBudget::new("MVT", "generated records");
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([-1_000_000.0, 0.0, -950_000.0, 500_000.0], 256).unwrap(),
        ));
        operation.with_request(|coordinates| coordinates.with_stable_selection(|| {
            let SelectedRegionSource::Spherical(seed) = select_region_source(
                CoordinateAxes::XYZ, original.clone(), coordinates, FieldDemand::GridEligibility,
                &context, &precision, &RequestedImage::Whole, &mut budget,
            )? else { panic!("the unmodified native spherical source supplies this carrier") };
            super::super::with_selected_tile_image(seed, &context, &precision, &mut budget, |image| {
                image.insert_original_geometry(&original, &[OriginalGeometryLocation::NativeSpan {
                    span, parameter: half.clone(),
                }])?;
                let before = image.mapped.image.geometry_pairs(image.mapped.image.span(span).unwrap())
                    .map(|pair| pair.map(|sample| sample.port)).collect::<Vec<_>>();
                let len = image.mapped.image.points().len();
                image.insert_original_geometry(&original, &[OriginalGeometryLocation::CoordinateCircleWall {
                    span, coordinates: Box::new(xy.clone()),
                }])?;
                let data = &mut image.mapped.image;
                let span_image = data.span(span).unwrap();
                assert_eq!(data.geometry_pairs(span_image).map(|pair| pair.map(|sample| sample.port)).collect::<Vec<_>>(), before,
                    "a station alias retains exactly the same proof chords in order");
                let alias = span_image.samples.iter().find(|sample| sample.port >= len && matches!(&sample.parameter, super::super::super::SourceSampleParameter::AxisContact(_))).unwrap().port;
                let station = data.station(alias);
                assert_ne!(data.field_row(alias), station);
                let pair = data.geometry_pairs(span_image).find(|pair| data.station(pair[0].port) == station).unwrap();
                let port = pair[0].port;
                let binding = PolygonPathBinding {
                    polygon: 0,
                    axes: CoordinateAxes::XYZ,
                    ports: pair.map(|sample| sample.port).to_vec(),
                    intervals: vec![Some(RefinementInterval { span, samples: pair.map(Clone::clone) })],
                };
                let bindings = PolygonGridBindings { paths: vec![binding] };
                let origin = GridSourceEdge { input_edge: 0, parameters: [ExactRational::zero(), ExactRational::one()] };
                let visit = GridSourceVisit {
                    path: 0, edge: 0, point: [tile_grid::GridCoordinate::Small(0), tile_grid::GridCoordinate::Small(0)],
                    parameter: ExactRational::zero(), endpoints: [true, false],
                };
                // Isolate the nonrepresentative receipt without changing the route or the station.
                let row = data.field_row(port);
                data.request_row_mut(row).requests.clear();
                let row = data.field_row(alias);
                assert!(!data.request_row(row).requests.is_empty());
                image.finish_polygon_fields_with_endpoints(&bindings, [(0, &visit, &origin, true)])?;
                image.mapped.image.request_row_mut(row).requests.clear();
                assert!(image.finish_polygon_fields_with_endpoints(&bindings, [(0, &visit, &origin, true)]).is_err(),
                    "geometric correspondence alone cannot act as an endpoint field receipt");
                Ok(())
            })
        })).unwrap();
    }

    #[rstest::rstest]
    #[case::partial_source_view([-0.5, -0.5, 0.5, 0.5], [64.0, 64.0, 192.0, 192.0])]
    #[case::covers_tile([-2.0, -2.0, 2.0, 2.0], [0.0, 0.0, 256.0, 256.0])]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn restricted_original_full_uses_its_admitted_native_closure(
        #[case] window: [f64; 4],
        #[case] expected: [f64; 4],
    ) {
        let shape = Shape::Polygon(crate::geometry::Polygon::full());
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let target = Space::planar(frame);
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let mut construction = ExpansionBudget::new("to_space", "generated records");
        let crate::geometry::OriginalSource::Chart(original) =
            crate::geometry::OriginalSource::build_rows(
                operation.source_domain(),
                &[shape],
                &mut construction,
            )
            .unwrap()
        else {
            panic!("the full original retains native chart support");
        };
        let context = SourceArcContext::<GeodesicMetric>::new(operation.source_domain(), None);
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([-1.0, -1.0, 1.0, 1.0], 256).unwrap(),
        ));
        let mut budget = construction.continue_for("to_space", "generated records");
        let rows = operation
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let selected = super::super::super::select_window_sources(
                        super::super::super::CanonicalRegion::Chart(Arc::clone(&original)),
                        &[Bounds::new_raw(window[0], window[1], window[2], window[3])],
                        CoordinateAxes::XY,
                        coordinates,
                        &context,
                        &precision,
                        FieldDemand::GridEligibility,
                        &mut budget,
                    )?;
                    let super::super::super::SelectedRegionSource::ChartWindow(seed) = selected
                    else {
                        panic!("the prescribed restriction keeps the original chart source");
                    };
                    super::super::with_selected_tile_image(
                        seed,
                        &context,
                        &precision,
                        &mut budget,
                        |image| {
                            assert!(image.mapped.complex.restricts_original_support());
                            assert!(
                                image.mapped.complex.polygon_faces().unwrap().native_full(0),
                                "restriction must not erase the original member's Full state",
                            );
                            assert!(matches!(
                                image.recipients.polygons[0].areal,
                                ArealLayout::Boundaries(_),
                            ));
                            assert!(
                                image.mapped.complex.source_catalog().paths.is_empty(),
                                "source guards must not become original outlines",
                            );
                            ordinates::reset_root_work_counters();
                            let rows = image
                                .finish_bounded_original_polygons(
                                    &ExactRational::zero(),
                                    true,
                                    true,
                                )?
                                .expect("this actual source view is bounded");
                            assert_eq!(
                                ordinates::root_work_counters().root_catalog_resolutions,
                                0,
                                "a Full source has no invented original fields",
                            );
                            Ok(rows)
                        },
                    )
                })
            })
            .unwrap();
        let [(Some(Shape::Polygon(polygon)), collapsed)] = rows.as_slice() else {
            panic!("the same original Full member supplies one bounded source-view image");
        };
        assert!(!collapsed);
        let bounds = Shape::Polygon(polygon.clone()).bounds().unwrap();
        assert_eq!(
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
            expected,
            "a restricted original Full does not imply target Full",
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn held_polygon_finish_preserves_original_hole_and_fields_before_tile_publication() {
        let shape = crate::io::parse_wkt(
            "POLYGON Z((-1 -0.5 7,1 -0.5 7,1 0.5 7,-1 0.5 7,-1 -0.5 7),\
             (-0.5 -0.25 11,-0.5 0.25 11,0.5 0.25 11,0.5 -0.25 11,-0.5 -0.25 11))",
        )
        .unwrap();
        let mut construction = ExpansionBudget::new("to_space", "generated records");
        let original = Arc::new(
            FrozenPlanarComplex::build(
                ExactSourceInventory::from_shapes(&[&shape]).unwrap(),
                "to_space",
                &mut construction,
            )
            .unwrap(),
        );
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([0.0, -1.0, f64::from_bits(1), 1.0], 256).unwrap(),
        ));
        let mut budget = construction.continue_for("to_space", "generated records");
        let rows = operation
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
            let selected = super::super::super::select_window_sources(
                super::super::super::CanonicalRegion::Planar(Arc::clone(&original)),
                &[Bounds::new_raw(-2.0, -1.0, 2.0, 1.0)],
                shape.axes(), coordinates, &context, &precision,
                FieldDemand::GridEligibility, &mut budget,
            )?;
            let super::super::super::SelectedRegionSource::PlanarWindow(seed) = selected else {
                panic!("identity source restriction stays on its original Cartesian owner");
            };
            super::super::with_selected_tile_image(
                seed, &context, &precision, &mut budget, |image| {
                    assert!(image.mapped.image.points().iter().any(|point| {
                        point.tile_coordinates()[0].round().is_err()
                    }));
                    ordinates::reset_root_work_counters();
                    let rows = image.finish_bounded_original_polygons(
                        &ExactRational::zero(), true, true,
                    )?.expect("the original bounded polygon needs no undivided background");
                    assert!(
                        ordinates::root_work_counters().root_catalog_resolutions > 0,
                        "surviving original shell/hole fields must finish before XY publication",
                    );
                    Ok(rows)
                },
            )
        })
            })
            .unwrap();
        let [(Some(Shape::MultiPolygon(polygons)), collapsed)] = rows.as_slice() else {
            panic!("the original hole separates two finite clipped polygon pieces");
        };
        assert!(!collapsed);
        assert_eq!(polygons.len(), 2);
        let mut boxes = polygons
            .iter()
            .map(|polygon| {
                assert_eq!(polygon.rings().count(), 1);
                let bounds = Shape::Polygon(polygon.clone()).bounds().unwrap();
                let mut points = polygon
                    .rings()
                    .next()
                    .unwrap()
                    .iter()
                    .map(|point| {
                        assert_eq!(point.axes, CoordinateAxes::XY);
                        [point.x, point.y]
                    })
                    .collect::<Vec<_>>();
                points.sort_unstable_by(|left, right| {
                    left[0]
                        .total_cmp(&right[0])
                        .then(left[1].total_cmp(&right[1]))
                });
                points.dedup();
                assert_eq!(points, [
                    [0.0, bounds.miny()],
                    [0.0, bounds.maxy()],
                    [256.0, bounds.miny()],
                    [256.0, bounds.maxy()],
                ]);
                [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
            })
            .collect::<Vec<_>>();
        boxes.sort_unstable_by(|left, right| left[1].total_cmp(&right[1]));
        assert_eq!(boxes, [[0.0, 64.0, 256.0, 96.0], [
            0.0, 160.0, 256.0, 192.0
        ]]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn hidden_original_polygon_is_mapped_without_becoming_an_extra_feature() {
        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION Z(\
             POLYGON Z((0 0 7,10 0 7,10 10 7,0 10 7,0 0 7)),\
             POLYGON Z((2 2 11,4 2 11,4 4 11,2 4 11,2 2 11)))",
        )
        .unwrap();
        let mut construction = ExpansionBudget::new("to_space", "generated records");
        let original = Arc::new(
            FrozenPlanarComplex::build(
                ExactSourceInventory::from_shapes(&[&shape]).unwrap(),
                "to_space",
                &mut construction,
            )
            .unwrap(),
        );
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([0.0, 0.0, 10.0, 10.0], 10).unwrap(),
        ));
        let mut budget = construction.continue_for("to_space", "generated records");
        let rows =
            operation
                .with_request(|coordinates| {
                    coordinates.with_stable_selection(|| {
            let selected = super::super::super::select_window_sources(
                super::super::super::CanonicalRegion::Planar(Arc::clone(&original)),
                &[Bounds::new_raw(-1.0, -1.0, 11.0, 11.0)],
                shape.axes(), coordinates, &context, &precision,
                FieldDemand::GridEligibility, &mut budget,
            )?;
            let super::super::super::SelectedRegionSource::PlanarWindow(seed) = selected else {
                panic!("the complete source uses its native Cartesian restriction");
            };
            super::super::with_selected_tile_image(
                seed, &context, &precision, &mut budget, |image| {
                    let recipients = image.recipients;
                    assert_eq!(recipients.rows.len(), 1);
                    assert_eq!(recipients.polygons.len(), 2);
                    let ArealLayout::Boundaries(boundaries) = &recipients.polygons[1].areal else {
                        panic!("the hidden original polygon retains its own bounded support");
                    };
                    let mut points = Vec::new();
                    for (_, walk) in boundaries {
                        let ports = image.mapped.walk(walk.darts())?;
                        points.extend(ports.iter().map(|&port| {
                            image.mapped.image.point(port).tile_coordinates().clone()
                        }));
                    }
                    points.sort_unstable_by(|a, b| {
                        a[0].try_cmp(&b[0]).unwrap().then(a[1].try_cmp(&b[1]).unwrap())
                    });
                    points.dedup();
                    assert_eq!(points, [
                        [2.0, 6.0], [2.0, 8.0], [4.0, 6.0], [4.0, 8.0],
                    ].map(|point| point.map(ExactRational::from_f64)));
                    image.finish_bounded_original_polygons(
                        &ExactRational::zero(), true, false,
                    ).map(|rows| rows.expect("both original members are bounded"))
                },
            )
        })
                })
                .unwrap();
        let [(Some(Shape::Polygon(polygon)), collapsed)] = rows.as_slice() else {
            panic!("union publication keeps the one original feature row");
        };
        assert!(!collapsed);
        assert_eq!(polygon.rings().count(), 1);
        let bounds = Shape::Polygon(polygon.clone()).bounds().unwrap();
        assert_eq!(
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
            [0.0, 0.0, 10.0, 10.0]
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn checked_coordinates_reach_fill_and_fields_without_replacing_source_bindings() {
        let shape = crate::io::parse_wkt(
            "POLYGON Z((0 0 11,2 0 11,2 2 11,0 2 11,0 0 11),\
             (2.01 0.9 23,2.02 1 23,2.01 1.1 23,2.01 0.9 23))",
        )
        .unwrap();
        let mut construction = ExpansionBudget::new("to_space", "generated records");
        let original = Arc::new(
            FrozenPlanarComplex::build(
                ExactSourceInventory::from_shapes(&[&shape]).unwrap(),
                "to_space",
                &mut construction,
            )
            .unwrap(),
        );
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([0.0, 0.0, 3.0, 3.0], 12).unwrap(),
        ));
        let mut budget = construction.continue_for("to_space", "generated records");
        operation
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let selected = super::super::super::select_window_sources(
                        super::super::super::CanonicalRegion::Planar(Arc::clone(&original)),
                        &[Bounds::new_raw(-1.0, -1.0, 4.0, 4.0)],
                        shape.axes(),
                        coordinates,
                        &context,
                        &precision,
                        FieldDemand::GridEligibility,
                        &mut budget,
                    )?;
                    let super::super::super::SelectedRegionSource::PlanarWindow(seed) = selected
                    else {
                        panic!("the original Cartesian view supplies its polygon and raw fields");
                    };
                    super::super::with_selected_tile_image(
                        seed,
                        &context,
                        &precision,
                        &mut budget,
                        |image| {
                            let native = image
                                .mapped
                                .image.points()
                                .iter()
                                .map(|point| point.tile_coordinates().clone())
                                .collect::<Vec<_>>();
                            let ordinary = image.collect_bounded_original_polygons()?.unwrap();
                            assert!(!ordinary.polygons.is_empty());
                            assert!(!ordinary.eligibility.is_empty());
                            let mut assignment = native
                                .iter()
                                .enumerate()
                                .map(|(port, point)| {
                                    Ok((port, [
                                        point[0].try_add(&ExactRational::from_f64(0.25))?,
                                        point[1].try_subtract(&ExactRational::from_f64(0.5))?,
                                    ]))
                                })
                                .collect::<Result<BTreeMap<_, _>>>()?;
                            let unchanged = ordinary.bindings.paths[0].ports[0];
                            assignment.remove(&unchanged);
                            assert!(!assignment.is_empty());
                            let super::super::super::construction::ConstructionCheck::Admitted(candidate) =
                                image.check_construction(assignment.clone())?
                            else {
                                panic!("the shifted literal candidate preserves this source construction");
                            };
                            let changed = image
                                .collect_bounded_original_polygons_with_candidate(&candidate)?
                                .unwrap();
                            let paths = |input: PolygonGridInput| {
                                let points = input
                                    .polygons
                                    .into_iter()
                                    .flat_map(|polygon| polygon.rings)
                                    .chain(input.eligibility.into_iter().map(|field| field.points))
                                    .collect::<Vec<_>>();
                                (points, input.bindings)
                            };
                            let (ordinary, bindings) = paths(ordinary);
                            let (changed, changed_bindings) = paths(changed);
                            assert_eq!(ordinary.len(), changed.len());
                            assert_eq!(bindings.paths.len(), changed_bindings.paths.len());
                            assert_eq!(ordinary.len(), bindings.paths.len());
                            for ((before, after), (binding, changed_binding)) in ordinary
                                .iter()
                                .zip(&changed)
                                .zip(bindings.paths.iter().zip(&changed_bindings.paths))
                            {
                                assert_eq!(binding.polygon, changed_binding.polygon);
                                assert_eq!(binding.axes, changed_binding.axes);
                                assert_eq!(binding.ports, changed_binding.ports);
                                assert_eq!(
                                    binding.intervals.len(),
                                    changed_binding.intervals.len()
                                );
                                for (before, after) in
                                    binding.intervals.iter().zip(&changed_binding.intervals)
                                {
                                    match (before, after) {
                                        (Some(before), Some(after)) => {
                                            assert_eq!(before.span, after.span);
                                            for (before, after) in
                                                before.samples.iter().zip(&after.samples)
                                            {
                                                assert_eq!(before.port, after.port);
                                                assert!(before.parameter == after.parameter);
                                            }
                                        },
                                        (None, None) => {},
                                        _ => panic!(
                                            "coordinate lookup cannot change source intervals"
                                        ),
                                    }
                                }
                                assert_eq!(before.len(), binding.ports.len());
                                assert_eq!(before.len(), after.len());
                                for ((&port, before), after) in
                                    binding.ports.iter().zip(before).zip(after)
                                {
                                    assert_eq!(before, &native[port]);
                                    assert_eq!(
                                        after,
                                        assignment.get(&port).unwrap_or(&native[port])
                                    );
                                }
                            }
                            assert!(
                                image
                                    .mapped
                                    .image.points()
                                    .iter()
                                    .zip(&native)
                                    .all(|(point, native)| { point.tile_coordinates() == native }),
                                "borrowed drawing coordinates never replace source observations",
                            );
                            Ok(())
                        },
                    )
                })
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::surviving_member_external_hole(
        "POLYGON Z((0 0 11,2 0 11,2 2 11,0 2 11,0 0 11),\
         (2.01 0.9 23,2.02 1 23,2.01 1.1 23,2.01 0.9 23))",
        true
    )]
    #[case::cancelled_sibling(
        "MULTIPOLYGON Z(\
         ((0 0 11,2 0 11,2 2 11,0 2 11,0 0 11)),\
         ((2.01 0.9 23,2.02 1 23,2.01 1.1 23,2.01 0.9 23),\
          (2.01 0.9 23,2.02 1 23,2.01 1.1 23,2.01 0.9 23)))",
        false
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn independent_original_fields_follow_final_member_liveness(
        #[case] text: &str,
        #[case] external_field_survives: bool,
    ) {
        let shape = crate::io::parse_wkt(text).unwrap();
        let mut construction = ExpansionBudget::new("to_space", "generated records");
        let original = Arc::new(
            FrozenPlanarComplex::build(
                ExactSourceInventory::from_shapes(&[&shape]).unwrap(),
                "to_space",
                &mut construction,
            )
            .unwrap(),
        );
        let external_roots = original.source_catalog().paths[1].edges.clone();
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision =
            ConversionPrecision::Tile(Box::new(TileGrid::custom([0.0, 0.0, 2.0, 2.0], 4).unwrap()));
        let mut budget = construction.continue_for("to_space", "generated records");
        operation
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let selected = super::super::super::select_window_sources(
                        super::super::super::CanonicalRegion::Planar(Arc::clone(&original)),
                        &[Bounds::new_raw(-1.0, -1.0, 3.0, 3.0)],
                        shape.axes(), coordinates, &context, &precision,
                        FieldDemand::GridEligibility, &mut budget,
                    )?;
                    let super::super::super::SelectedRegionSource::PlanarWindow(seed) = selected else {
                        panic!("the original Cartesian view owns its raw field linework");
                    };
                    super::super::with_selected_tile_image(
                        seed, &context, &precision, &mut budget, |image| {
                            let PolygonGridInput { polygons, eligibility, bindings } =
                                image.collect_bounded_original_polygons()?.unwrap();
                            assert!(!eligibility.is_empty(), "the raw external ring is not fill");
                            assert_eq!(polygons.len(), 1, "field interest adds no occupied member");
                            let routed = image.mapped.geometry.sampling.grid().prepare_coverage_paths(
                                polygons, eligibility, 1, &ExactRational::zero(), true, false,
                                tile_grid::GridFeatureBudgets::Feature(
                                    image.mapped.budget,
                                ),
                            )?;
                            let mut samples = Vec::new();
                            let sources = image.mapped.field_sources();
                            for visit in &routed.visits {
                                image.polygon_field_samples(
                                    &sources,
                                    &bindings.paths[visit.path],
                                    routed.visit_origin(visit),
                                    visit,
                                    false,
                                    &mut samples,
                                )?;
                            }
                            assert_eq!(
                                samples.iter().any(|sample| {
                                    external_roots.contains(&sample.request.root().index())
                                }),
                                external_field_survives,
                                "a raw ring can lend fields only through its surviving original member",
                            );
                            ordinates::reset_root_work_counters();
                            image.finish_polygon_fields(
                                &bindings,
                                routed.visits.iter().map(|visit| {
                                    (visit.path, visit, routed.visit_origin(visit))
                                }),
                            )?;
                            assert!(
                                ordinates::root_work_counters()
                                    .root_catalog_resolutions > 0,
                                "the final visits execute original fields before the reader guard",
                            );
                            assert!(matches!(&routed.rows[..], [(Some(_), false)]));
                            Ok(())
                        },
                    )
                })
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::pending_standalone(true)]
    #[case::admitted_incumbent(false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn joint_regional_candidate_roots_shells_and_keeps_each_rows_fields(#[case] pending: bool) {
        use crate::geometry::space_conversion::regions::construction::ConstructionCheck;
        use crate::geometry::space_conversion::regions::sampling::SourceSiteSampler as _;
        use crate::geometry::space_conversion::regions::{
            RegionReference, RequestedAdmission, RequiredAdmission, TargetAdmission,
        };
        use crate::geometry::space_conversion::resolve_records;

        let (west, east, height, target, grid): (f64, f64, f64, &str, TileGrid) = if pending {
            // Every native orthographic X rounds to one in this thin interior
            // rectangle: sin(longitude) and cos(latitude) both round to one.
            // The continuous map is regular, but its literal observation table
            // cannot represent the annulus before a joint construction.
            (
                89.999_999_6,
                89.999_999_8,
                1e-8,
                "+proj=ortho +R=1 +lat_0=0 +lon_0=0 +units=m +type=crs",
                TileGrid::custom(
                    [0.999_999_999_999_999, -1e-9, 1.000_000_000_000_001, 1e-9],
                    64,
                )
                .unwrap(),
            )
        } else {
            (
                -4.0,
                4.0,
                4.0,
                "EPSG:3857",
                TileGrid::custom([-8.0, -8.0, 8.0, 8.0], 64).unwrap(),
            )
        };
        let middle = west.midpoint(east);
        let hole_west = west.midpoint(middle);
        let hole_east = middle.midpoint(east);
        let outer = [
            [west, -height],
            [east, -height],
            [east, height],
            [west, height],
            [west, -height],
        ];
        let hole = [
            [hole_west, -height / 2.0],
            [hole_west, height / 2.0],
            [hole_east, height / 2.0],
            [hole_east, -height / 2.0],
            [hole_west, -height / 2.0],
        ];
        let shape = |z, m| {
            let ring = |points: &[[f64; 2]]| {
                points
                    .iter()
                    .map(|[x, y]| format!("{x} {y} {z} {m}"))
                    .collect::<Vec<_>>()
                    .join(",")
            };
            crate::io::parse_wkt(&format!("POLYGON ZM(({}),({}))", ring(&outer), ring(&hole)))
                .unwrap()
        };
        let shapes = [shape(7.0, 17.0), shape(23.0, 91.0)];
        let mut work = ExpansionBudget::new("MVT", "joint regional publication");
        let original = Arc::new(
            FrozenPlanarComplex::build(
                ExactSourceInventory::from_shapes(&[&shapes[0], &shapes[1]]).unwrap(),
                "MVT",
                &mut work,
            )
            .unwrap(),
        );
        let source = Space::planar(Frame::Crs(if pending {
            "+proj=longlat +R=1 +type=crs".into()
        } else {
            crs_arc_static("EPSG:3857")
        }));
        let target = Space::planar(Frame::Crs(target.into()));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Tile(Box::new(grid));
        let rows = operation.with_request(|coordinates| coordinates.with_stable_selection(|| {
            let bounds = Bounds::new_raw(west, -height, east, height);
            assert!(coordinates.coordinate_box_regularity(bounds)?.is_some(),
                "this compact source has a real continuous regular coordinate map");
            let selected = super::super::super::select_window_sources(
                super::super::super::CanonicalRegion::Planar(Arc::clone(&original)),
                &[Bounds::new_raw(west - (east - west), -2.0 * height, east + (east - west), 2.0 * height)],
                CoordinateAxes::XYZM, coordinates, &context, &precision,
                FieldDemand::GridEligibility, &mut work,
            )?;
            let super::super::super::SelectedRegionSource::PlanarWindow(mut seed) = selected else {
                panic!("the actual Cartesian source window owns its original recipients")
            };
            let selected = seed.complex.closed_geometry_selection()?;
            seed.reference = RegionReference::regional(
                &seed.complex, &seed.layout, selected.faces.into_iter(), false,
            )?;
            seed.admission = RequestedAdmission::Known(TargetAdmission::RegionalPlane { reverse_native: false });
            let stage = super::super::prepare_tile_region(seed, &context, &precision, &mut work)?;
            let (_, rows) = stage.with_tile_image(&context, &mut work, |image| {
                if pending {
                    assert!(matches!(&image.state, RequiredAdmission::NeedsConstruction(_)),
                        "the actual standalone observed table is pending");
                } else {
                    assert!(matches!(&image.state, RequiredAdmission::Admitted(_)));
                    // A rejected collapsed table must not replace the incumbent
                    // coordinates or its regional root. Re-admission after any
                    // genuine feedback uses only the retained observations.
                    let rejected = (0..image.mapped.image.points().len()).map(|port| (
                        port, [ExactRational::from_f64(32.0), ExactRational::from_f64(32.0)],
                    )).collect();
                    let ConstructionCheck::SourceFeedback(progress) = image.check_construction(rejected)? else {
                        panic!("a collapsed annulus cannot replace the incumbent")
                    };
                    if progress.geometry_changed() {
                        assert!(matches!(image.refine_source_intervals(Vec::new())?,
                            super::super::super::source_location::SourceCutAdmission::Admitted(_)));
                    }
                    let incumbent = image.collect_bounded_original_polygons()?.unwrap();
                    assert_eq!(incumbent.polygons.len(), 2);
                    for polygon in &incumbent.polygons {
                        let first = &polygon.rings[0];
                        assert!(first.iter().any(|point| point[0] == ExactRational::from_f64(16.0)),
                            "rejection retains the incumbent source shell");
                    }
                }

                let mut inputs = BTreeMap::new();
                for (port, &node) in image.mapped.image.live.iter().enumerate() {
                    inputs.insert(port, image.mapped.complex.site_sampler(node).sample_exact_xy()?);
                }
                for (span, arc) in image.mapped.image.span_images().iter().enumerate() {
                    if let Some(arc) = arc {
                        for sample in &arc.samples {
                            inputs.insert(sample.port, image.mapped.complex.parameter_sampler(
                                span, arc.sampling, &sample.parameter,
                            ).sample_exact_xy()?);
                        }
                    }
                }
                let w = ExactRational::from_f64(west);
                let e = ExactRational::from_f64(east);
                let two = ExactRational::from_f64(2.0);
                let center = w.try_add(&e)?.try_quotient(&two)?;
                let half_width = e.try_subtract(&w)?.try_quotient(&two)?;
                let abs = |value: &ExactRational| -> Result<ExactRational> {
                    if value.try_cmp(&ExactRational::zero())?.is_lt() {
                        ExactRational::zero().try_subtract(value)
                    } else { Ok(value.clone()) }
                };
                // Reciprocal square-radius with conjugation preserves the
                // selected annulus while exchanging which source ring is shell.
                let nomination = inputs.into_iter().map(|(port, point)| {
                    let u = point[0].try_subtract(&center)?.try_quotient(&half_width)?;
                    let v = point[1].try_quotient(&ExactRational::from_f64(height))?;
                    let [a, b] = [abs(&u)?, abs(&v)?];
                    let radius = if a.try_cmp(&b)?.is_gt() { a } else { b };
                    let square = radius.try_product(&radius)?;
                    let coordinate = |value: &ExactRational| ExactRational::from_f64(32.0).try_add(
                        &value.try_product(&ExactRational::from_f64(12.0))?.try_quotient(&square)?,
                    );
                    Ok((port, [coordinate(&u)?, coordinate(&v)?]))
                }).collect::<Result<BTreeMap<_, _>>>()?;
                let ConstructionCheck::Admitted(candidate) = image.check_construction(nomination)? else {
                    panic!("the real joint annulus assignment must admit regional publication")
                };
                if pending {
                    assert!(matches!(&image.state, RequiredAdmission::NeedsConstruction(_)),
                        "joint admission must not mint a standalone RegionBase");
                }
                let input = image.collect_bounded_original_polygons_with_candidate(&candidate)?.unwrap();
                for polygon in &input.polygons {
                    assert_eq!(polygon.rings.len(), 2);
                    let width = |ring: &[[ExactRational; 2]]| {
                        let xs = ring.iter().map(|point| point[0].round().unwrap());
                        let (lo, hi) = xs.fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), x| (lo.min(x), hi.max(x)));
                        hi - lo
                    };
                    assert!(width(&polygon.rings[0]) > width(&polygon.rings[1]),
                        "the checked candidate's larger ring is its shell, even when that source ring was a hole");
                }
                let routed = image.mapped.geometry.sampling.grid().prepare_coverage_paths(
                    input.polygons, input.eligibility, 2, &ExactRational::zero(), true, false,
                    tile_grid::GridFeatureBudgets::Feature(image.mapped.budget),
                )?;
                // The tile publishes XY. Check each recipient's independent
                // original XYZM at its actual final-grid source visit instead.
                let sources = image.mapped.field_sources();
                let mut field_inputs = Vec::new();
                let mut field_rows = Vec::new();
                let mut field_polygons = Vec::new();
                for visit in &routed.visits {
                    let binding = &input.bindings.paths[visit.path];
                    let origin = routed.visit_origin(visit);
                    let mut samples = Vec::new();
                    image.polygon_field_samples(&sources, binding, origin, visit, false, &mut samples)?;
                    if samples.is_empty() {
                        continue;
                    }
                    field_rows.push(ordinates::RequestRowInput {
                        axes: binding.axes,
                        requests: samples.iter().map(|sample| sample.request.clone()).collect(),
                    });
                    field_polygons.push(binding.polygon);
                    field_inputs.push(samples);
                }
                let values = resolve_records(
                    image.mapped.complex.source_catalog(), &field_rows, &field_inputs,
                    coordinates, &context,
                )?;
                let mut seen = [false; 2];
                for (value, polygon) in values.into_iter().zip(field_polygons) {
                    let [z, m] = [[7.0, 17.0], [23.0, 91.0]][polygon];
                    assert_eq!(value.z_value(), Some(z));
                    assert_eq!(value.m_value(), Some(m));
                    seen[polygon] = true;
                }
                assert_eq!(seen, [true; 2], "both rows retain final eligible original fields");
                image.finish_polygon_fields(&input.bindings, routed.visits.iter().map(|visit| (
                    visit.path, visit, routed.visit_origin(visit),
                )))?;
                Ok(routed.rows)
            })?;
            Ok(rows)
        })).unwrap();
        assert_eq!(rows.len(), 2);
        for (shape, collapsed) in &rows {
            assert!(!collapsed);
            let Some(Shape::Polygon(polygon)) = shape else {
                panic!("each original recipient publishes the checked annulus")
            };
            assert_eq!(polygon.rings().count(), 2);
            let bounds = shape.as_ref().unwrap().bounds().unwrap();
            assert_eq!(
                [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
                [8.0, 8.0, 56.0, 56.0]
            );
            for point in polygon.rings().flat_map(|ring| ring.iter()) {
                assert_eq!(point.z(), None);
                assert_eq!(point.m(), None);
            }
        }
    }
}
