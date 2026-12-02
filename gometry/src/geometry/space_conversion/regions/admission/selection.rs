//! Current source restrictions at actual native nomination transitions.
//!
//! PROJ supplies each first success. Native predicate products retain exact
//! source cuts and one-sided positioning; existing path owners establish domain
//! and common banks before any continuous interface is sewn.

use super::super::bank_accuracy;
use super::super::coordinates::RegionPosition as _;
use super::super::sampling::SourceSiteSampler as _;
use super::super::source_view::{
    BankAssembly, BankPiece, BankPieceBindings, DerivedBankView, InterfaceAxis, SourceReplacement,
};
use super::super::window::WindowSource;
use super::observed::AdmissionProbes;
use super::{
    ConversionPrecision, Error, RegionMapping, RegionSource, Result, SourceAdmission,
    SourceObligations, SourceView, SpaceCoordinateRequest, TargetAdmission,
};
use crate::crs::{CoordinateMapUse, SourceNominationCell};
use crate::geometry::graph::selected_layout;
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, ExactRational, Point, TopologyDomain};

/// One demanded product's native first-success evidence and complete geometry.
struct QualifiedUse<'a> {
    /// Rectangle borrowed from this action's complete native nomination partition.
    cell: &'a SourceNominationCell,
    /// Fields alone carry no geometry/common-bank obligation.
    geometry: Option<GeometryUse>,
}

/// Complete geometry scope, independent of any additional field-domain uses.
struct GeometryUse {
    /// Actual first success, used for grouping rather than as a bank certificate.
    ordinal: i32,
    /// Authentic source execution retained in the common admission directory.
    probe: usize,
    /// Complete current native geometry inputs, including one-sided approaches.
    bounds: Bounds,
    /// Optional transport for separation of genuinely different areal banks.
    image: Option<[Interval; 2]>,
}

impl SourceObligations {
    /// Partition actual adaptive inputs without predicting or freezing a winner.
    pub(super) fn try_selection<'map, 'request, C, G>(
        &self,
        source: &SourceView<C>,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        fields: Option<&super::super::field_interest::PolygonFieldInterest>,
        geometry: G,
        precision: &ConversionPrecision,
        probes: &mut AdmissionProbes<'map, 'request>,
    ) -> Result<Option<SourceAdmission>>
    where
        C: RegionSource,
        G: RegionMapping<Error = Error>,
    {
        let SourceView::Native(native) = source else {
            return Ok(None);
        };
        if !matches!(native.source_catalog().domain, TopologyDomain::Cartesian)
            || !matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
            || !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
        {
            return Ok(None);
        }
        let owned_selection;
        let selection = match self {
            Self::Inspect { selection, .. } => selection,
            Self::Fields { .. } => {
                owned_selection = native.geometry_selection()?;
                &owned_selection
            },
        };
        let Some(boxes) = self.coordinate_boxes(source, coordinates, fields)? else {
            return Ok(None);
        };
        let Some(field_boxes) = Self::demand_boxes(&[], source, coordinates, fields)? else {
            return Ok(None);
        };
        let Some(bounds) = boxes.iter().copied().reduce(hull) else {
            return Ok(None);
        };
        let Some(cells) = coordinates.source_nomination_cells(bounds)? else {
            return Ok(None);
        };
        let owner = std::sync::Arc::new(native);
        let mut pieces = Vec::new();
        let mut uses = Vec::new();
        for cell in &cells {
            let product = cell.input_product();
            let mut excluded = std::collections::BTreeSet::new();
            for (node, _) in native.isolated_hosts() {
                if !product.contains(native.site_sampler(node).sample_xy()?) {
                    excluded.insert(node);
                }
            }
            let window = WindowSource::build_exact_window_aligned(
                std::sync::Arc::clone(&owner),
                cell.bounds.clone(),
                selection,
                &excluded,
                &[],
            )?;
            let selected = window.selection();
            let has_geometry = selected
                .faces
                .iter()
                .chain(&selected.spans)
                .chain(&selected.nodes)
                .any(|selected| *selected);
            let has_fields = fields.is_some_and(|fields| {
                super::windows::contains_restricted_fields(native, &window, fields)
            });
            if !has_geometry && !has_fields {
                continue;
            }
            // A setup probe supplies only the authentic native programme. Its
            // failure is retained in the common directory, never promoted to
            // an original source-record error or silently discarded.
            let (geometry_evidence, bindings) = if has_geometry {
                let layout = selected_layout(&window, selected);
                let seed = super::super::domain::selected_seed(&window, &layout)?;
                let seed = product.guard_input(&[seed.x, seed.y].map(ExactRational::from_f64))?;
                let probe = probes.observe(seed)?;
                let Some(observation) = probes.successful(probe) else {
                    return Ok(None);
                };
                let Some(branch): Option<crate::crs::ObservedCoordinateBranch<'_, '_, '_>> =
                    coordinates.observed_coordinate_branch(observation)?
                else {
                    return Ok(None);
                };
                let Some(bindings) = super::corridors::bind(
                    native,
                    &window,
                    product,
                    geometry,
                    precision,
                    |cover, _, position| {
                        let Some(image) = branch.image(cover)? else {
                            return Ok(None);
                        };
                        // Adaptive walks cannot lend whole affine preparation or
                        // raw affine suffixes: both existing owners reject their
                        // dispatcher. These samplers therefore publish actual
                        // native world values, followed by the ordinary exact tile
                        // frame when requested. This is no raw/CORE coordinate loan.
                        let represented = bank_accuracy::native_corners(image);
                        bank_accuracy::enclosed_squared_error(
                            position,
                            Some(image),
                            Some(&represented),
                            precision,
                            G::Position::NATIVE_WORLD_BOUNDS && geometry.native_world_frame(),
                        )
                    },
                )?
                else {
                    return Ok(None);
                };
                (Some((probe, branch.ordinal())), bindings)
            } else {
                // No geometry means no positioning corridor. Independent
                // fields keep their original source records and domains below.
                (None, BankPieceBindings::default())
            };
            let piece = BankPiece::from_bound_window(window, bindings);
            let geometry_bounds = if has_geometry {
                let Some(geometry_bounds) = piece.straight_geometry_input_bounds(owner.as_ref())?
                else {
                    return Ok(None);
                };
                let Some(bounds) = intersect_product(geometry_bounds, product.bounds()) else {
                    return Ok(None);
                };
                Some(bounds)
            } else {
                None
            };
            if has_fields {
                for &bounds in &field_boxes {
                    if let Some(bounds) = intersect_product(bounds, product.bounds()) {
                        let field_probe = probes.observe(Point::new_raw_xy(
                            bounds.minx().midpoint(bounds.maxx()),
                            bounds.miny().midpoint(bounds.maxy()),
                        ))?;
                        let Some(field_observation) = probes.successful(field_probe) else {
                            return Ok(None);
                        };
                        let Some(domain) = coordinates.selected_map_domain(
                            [(bounds, Some(field_observation))],
                            CoordinateMapUse::Field,
                        )?
                        else {
                            return Ok(None);
                        };
                        if !domain.requirements()?.is_empty() {
                            return Ok(None);
                        }
                    }
                }
            }
            // Keep transport optional. Complete current geometry domain and
            // regularity are qualified together below by their existing owner.
            let geometry_use = geometry_bounds.map(|bounds| {
                let (probe, ordinal) = geometry_evidence
                    .as_ref()
                    .expect("selected geometry retained native first-success evidence");
                GeometryUse {
                    ordinal: *ordinal,
                    probe: *probe,
                    bounds,
                    image: None,
                }
            });
            uses.push(QualifiedUse {
                cell,
                geometry: geometry_use,
            });
            pieces.push(piece);
        }
        if pieces.is_empty() || probes.has_failed_observations() {
            return Ok(None);
        }
        // Each group needs a genuine complete common programme/bank law. The
        // ordinal merely groups authentic observations on this held request.
        let mut groups = std::collections::BTreeMap::<i32, Vec<&GeometryUse>>::new();
        for geometry in uses.iter().filter_map(|use_| use_.geometry.as_ref()) {
            groups.entry(geometry.ordinal).or_default().push(geometry);
        }
        let all_inputs = uses
            .iter()
            .filter_map(|use_| use_.geometry.as_ref())
            .map(|geometry| {
                (
                    geometry.bounds,
                    probes
                        .successful(geometry.probe)
                        .expect("qualified native observation"),
                )
            })
            .collect::<Vec<_>>();
        let common = if all_inputs.is_empty() {
            None
        } else {
            coordinates.coordinate_boxes_regularity_observed(&all_inputs)?
        };
        let joint_bank = common.is_some();
        let areal = selection.faces.iter().any(|selected| *selected);
        let mut reversed = common.map(|common| common.reversed()).transpose()?;
        for group in groups.values().filter(|_| !joint_bank) {
            let inputs = group
                .iter()
                .map(|geometry| {
                    (
                        geometry.bounds,
                        probes
                            .successful(geometry.probe)
                            .expect("qualified native observation"),
                    )
                })
                .collect::<Vec<_>>();
            let Some(common) = coordinates.coordinate_boxes_regularity_observed(&inputs)? else {
                return Ok(None);
            };
            let group_reversed = common.reversed()?;
            if areal && reversed.is_some_and(|previous| previous != group_reversed) {
                return Ok(None);
            }
            reversed = Some(group_reversed);
        }
        let group_count = groups.len();
        drop(groups);
        if areal && !joint_bank {
            if group_count > 1 {
                for use_ in &mut uses {
                    if let Some(geometry) = &mut use_.geometry {
                        geometry.image = coordinates
                            .coordinate_box_image_observed(
                                geometry.bounds,
                                probes
                                    .successful(geometry.probe)
                                    .expect("qualified native observation"),
                            )?
                            .map(|image| image.image);
                    }
                }
            }
            let mut remaining = uses.iter().filter_map(|use_| use_.geometry.as_ref());
            while let Some(a) = remaining.next() {
                for b in remaining.clone() {
                    if a.ordinal == b.ordinal {
                        continue;
                    }
                    let (Some(left), Some(right)) = (&a.image, &b.image) else {
                        return Ok(None);
                    };
                    if !left.iter().zip(right).any(|(left, right)| {
                        left.upper() < right.lower() || right.upper() < left.lower()
                    }) {
                        return Ok(None);
                    }
                }
            }
        }
        let mut assembly = BankAssembly::disjoint(pieces);
        let mut remaining = uses.iter().enumerate();
        while let Some((left, a)) = remaining.next() {
            for (right, b) in remaining.clone() {
                let (Some(left_geometry), Some(right_geometry)) = (&a.geometry, &b.geometry) else {
                    continue;
                };
                if !joint_bank && left_geometry.ordinal != right_geometry.ordinal {
                    continue;
                }
                if let Some((axis, coordinate, limits)) = interface(a.cell, b.cell)?
                    && !assembly.try_identify_interface(
                        [left, right],
                        axis,
                        &coordinate,
                        limits.each_ref(),
                    )?
                {
                    return Ok(None);
                }
            }
        }
        let admission = match self {
            Self::Fields { geometry } => *geometry,
            Self::Inspect { .. } if !areal => TargetAdmission::CurvePlane,
            Self::Inspect { .. } => TargetAdmission::RegionalPlane {
                reverse_native: reversed.unwrap_or(false),
            },
        };
        let derived = DerivedBankView::build_shared(owner, |_| Ok(assembly))?;
        Ok(Some(SourceAdmission::Replace {
            replacement: SourceReplacement::Drawing(derived.into_drawing()),
            admission: super::RequestedAdmission::Complete(admission),
        }))
    }
}

/// Shared exact rectangle edge; corner contacts alone are not interfaces.
fn interface(
    a: &SourceNominationCell,
    b: &SourceNominationCell,
) -> Result<Option<(InterfaceAxis, ExactRational, [ExactRational; 2])>> {
    for axis in InterfaceAxis::ALL {
        let [[a_low, a_high], [a_from, a_to]] = axis.normal_and_along_bounds(&a.bounds);
        let [[b_low, b_high], [b_from, b_to]] = axis.normal_and_along_bounds(&b.bounds);
        let coordinate = if a_high == b_low {
            a_high
        } else if b_high == a_low {
            a_low
        } else {
            continue;
        };
        let lower = if a_from.try_cmp(b_from)?.is_gt() {
            a_from
        } else {
            b_from
        };
        let upper = if a_to.try_cmp(b_to)?.is_lt() {
            a_to
        } else {
            b_to
        };
        if lower.try_cmp(upper)?.is_lt() {
            return Ok(Some((axis, coordinate.clone(), [
                lower.clone(),
                upper.clone(),
            ])));
        }
    }
    Ok(None)
}

/// Actual native inputs, distinct from the wider exact rounding-cell closure.
fn intersect_product(bounds: Bounds, product: &[f64; 4]) -> Option<Bounds> {
    let &[min_x, min_y, max_x, max_y] = product;
    let west = bounds.minx().max(min_x);
    let south = bounds.miny().max(min_y);
    let east = bounds.maxx().min(max_x);
    let north = bounds.maxy().min(max_y);
    (west <= east && south <= north).then(|| Bounds::new_raw(west, south, east, north))
}

const fn hull(a: Bounds, b: Bounds) -> Bounds {
    Bounds::new_raw(
        a.minx().min(b.minx()),
        a.miny().min(b.miny()),
        a.maxx().max(b.maxx()),
        a.maxy().max(b.maxy()),
    )
}
