//! Independent source banks of a shifted Mercator, on original carriers.

use super::super::{ConversionPrecision, GeodesicMetric, RegionAccounts, SourceArcContext};
use super::{
    Arc, BTreeMap, BTreeSet, BankAssembly, BankDart, BankPiece, Bounds, CoordinateAxes,
    DerivedBankView, FieldDemand, RegionSource, RegionSourceSeed, RequestedAdmission,
    RequestedImage, Result, SpaceCoordinateRequest, TargetAdmission,
};
use crate::collections::try_hash_map;
use crate::geographic::GeographicFrame;
use crate::geometry::ExactRational;
use crate::geometry::graph::{CellTopology as _, forward_dart};

impl<'map, 'request, C: RegionSource> RegionSourceSeed<'map, 'request, C> {
    /// A pole-free quotient opened at the actual projection longitude. Restrict
    /// each bank independently: touching limits must not intern the same site.
    pub(in crate::geometry::space_conversion::regions) fn split_mercator(
        source: C,
        frame: GeographicFrame,
        cut: f64,
        axes: CoordinateAxes,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        field_demand: FieldDemand,
        budget: &mut impl RegionAccounts,
    ) -> Result<Self> {
        let half = frame.longitude().half_period();
        let pole = frame.pole();
        let derived = DerivedBankView::build(source, |owner| {
            let mut pieces = Vec::new();
            for (lo, hi) in [(-half, cut), (cut, half)] {
                let bounds = Bounds::new_raw(lo, -pole, hi, pole);
                let drawing = Arc::clone(owner)
                    .draw_source_windows(&[bounds], axes, context, precision, budget)?
                    .expect("Mercator chart and spherical sources provide original windows");
                pieces.push(BankPiece {
                    view: drawing.with_source(Arc::clone(owner)),
                    bindings: BTreeMap::new(),
                    approach_spans: BTreeSet::new(),
                });
            }
            let mut assembly = BankAssembly::disjoint(pieces);
            assembly.sew_native_meridian(half)?;
            Ok(assembly)
        })?;
        let reverse_native =
            frame.orientation().longitude_east() != frame.orientation().latitude_north();
        Self::from_banks(
            derived,
            RequestedAdmission::Known(TargetAdmission::RegionalPlane { reverse_native }),
            axes,
            coordinates,
            &RequestedImage::Whole,
            field_demand,
        )
    }
}

impl<C: RegionSource> BankAssembly<C> {
    /// A passage through the native source seam is continuous here. Name its
    /// two copies by original latitude, never by a rounded projected XY match.
    fn sew_native_meridian(&mut self, half: f64) -> Result<()> {
        // Sew the entire interface including unselected guard intervals.
        // A node match alone would retain two independent cyclic orders at a
        // crossing. Paired exterior darts splice both fans at each endpoint.
        let mut sides = try_hash_map()?;
        for (piece, bank) in self.pieces.iter().enumerate() {
            let x = ExactRational::from_f64(if piece == 0 { -half } else { half });
            for span in 0..bank.view.span_count() {
                let [a, b] = bank.view.span_nodes(span);
                let [u, low] = bank.view.source_exact_site(a)?;
                let [v, high] = bank.view.source_exact_site(b)?;
                if u != x || v != x {
                    continue;
                }
                let dart = forward_dart(span);
                let (dart, key) = if bank.view.left_face(dart) == 0 {
                    (dart, [low, high])
                } else if bank.view.left_face(dart ^ 1) == 0 {
                    (dart ^ 1, [high, low])
                } else {
                    continue;
                };
                let site = BankDart { piece, dart };
                if piece == 0 {
                    sides.insert(key, site);
                } else if let Some(peer) = sides.remove(&[key[1].clone(), key[0].clone()]) {
                    self.spans.push([peer, site]);
                }
            }
        }
        Ok(())
    }
}
