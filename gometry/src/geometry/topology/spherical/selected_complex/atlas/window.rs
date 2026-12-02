//! Closed prescribed-window contacts on the retained computational drawing.
//!
//! Raw homogeneous endpoints define the carrier. Linear meridian and quadratic
//! parallel equations classify its actual roots before coordinate nomination.
//! No published private cut is re-admitted as a native ray or semantic Site.

use std::cmp::Ordering;

use super::window_index::WindowIndex;
use super::{SphericalAtlas, SphericalWindowParameter};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::graph::{CellTopology as _, forward_dart};
use crate::geometry::numerics::product::ExactSign;
#[cfg(test)]
use crate::geometry::topology::SphericalSourceLocation;
use crate::geometry::topology::spherical::query::{WindowContactFrame, contacts_in_frame};
use crate::geometry::{ExactDyadic, ExactRational, GeometryErrorKind, Point};

/// Actual endpoint identity or a strict contact on a named computational span.
///
/// An interior root remains interior when its numerical parameter narrows to
/// zero or one. Its clock belongs to the raw homogeneous endpoints, not to the
/// canonical semantic carrier or to an original source field.
#[derive(Clone, Debug)]
pub(crate) enum SphericalAtlasWindowSite {
    /// Existing computational node, reusable by the proof graph.
    Node(u32),
    /// Genuine strict root in the named carrier's raw homogeneous clock.
    Interior(SphericalWindowParameter),
}

/// A prescribed contact with computational identity and explicit source ancestry.
///
/// `coordinates` are requested-frame nominations pinned to the contacted sides.
/// `site` and the retained root settle incidence, never those rounded coordinates.
pub(crate) struct SphericalAtlasWindowContact<'a> {
    atlas: SphericalAtlas<'a>,
    /// Canonical computational span; never a semantic span ID.
    pub(crate) span: u32,
    /// Incidence before coordinate nomination or angular side pinning.
    pub(crate) site: SphericalAtlasWindowSite,
    /// Requested-frame angular nomination.
    pub(crate) coordinates: [f64; 2],
    /// Requested west/south/east/north side bits, in that order.
    pub(crate) sides: u8,
    /// Requested sides containing this entire computational span.
    pub(crate) coincident_sides: u8,
    /// The query also observed a normal Greenwich-seam split.
    pub(crate) native_seam: bool,
}

impl<'a> SphericalAtlasWindowContact<'a> {
    /// Actual canonical computational endpoints, in this contact's local clock.
    pub(crate) fn nodes(&self) -> [u32; 2] {
        self.atlas.span_nodes(self.span as usize)
    }

    /// Directed semantic parent and exact retained interval, if any.
    pub(crate) fn carrier(&self) -> super::super::SphericalPatchSpan<'a> {
        self.atlas.span(forward_dart(self.span as usize))
    }

    /// Exact homogeneous coordinate nomination on the computational carrier.
    ///
    /// Meridian contacts are rational constructions. An irrational parallel
    /// retains its quadratic root in `site`; this nomination is for coordinate
    /// execution and cannot replace that root in incidence or interval tests.
    pub(crate) fn nominate(&self) -> Result<(ExactRational, [ExactDyadic; 3])> {
        let nodes = self.nodes();
        let parameter = match &self.site {
            SphericalAtlasWindowSite::Node(node) => {
                if *node == nodes[0] {
                    ExactRational::zero()
                } else {
                    ExactRational::one()
                }
            },
            SphericalAtlasWindowSite::Interior(root) => root.nominate()?,
        };
        let direction = self.carrier().direction_at(&parameter)?;
        Ok((parameter, direction))
    }

    /// Original contributor location for ordinary execution at this contact.
    ///
    /// Endpoint origins retain their existing record/conditioning precedence.
    /// Strict interiors use the canonical semantic carrier's actual endpoint
    /// weights, not an affine interpolation of differently scaled cut endpoints.
    /// Pure structural carriers have no original field donor.
    #[cfg(test)]
    pub(crate) fn source_location(&self) -> Result<Option<SphericalSourceLocation<'a>>> {
        if let SphericalAtlasWindowSite::Node(node) = &self.site {
            return self.atlas.node(*node).source_location();
        }
        let (parameter, _) = self.nominate()?;
        self.carrier().strict_source_location_at(&parameter)
    }
}

impl WindowContactFrame for SphericalAtlasWindowContact<'_> {
    fn frame_values(&mut self) -> (&mut [f64; 2], &mut u8, &mut u8, &mut bool) {
        (
            &mut self.coordinates,
            &mut self.sides,
            &mut self.coincident_sides,
            &mut self.native_seam,
        )
    }
}

/// Read-only prescribed-contact capability over one borrowed computational atlas.
///
/// Preparation reuses the semantic native index and ordered actual cube-wall
/// restrictions. Per-window refinement visits nominated pieces only.
pub(crate) struct SphericalAtlasWindowQuery<'a> {
    atlas: SphericalAtlas<'a>,
    index: WindowIndex<'a>,
}

/// A side's equation in a computational span's raw homogeneous local parameter.
struct Side {
    polynomial: [ExactDyadic; 3],
    /// A meridian's forward half-plane, or a parallel's latitude sign.
    branch: Branch,
}

enum Branch {
    Meridian([ExactDyadic; 2]),
    Parallel(ExactSign),
}

/// Admitted contacts in one raw carrier clock, with whole-carrier side facts.
struct CarrierContacts {
    contacts: Vec<(SphericalWindowParameter, u8)>,
    coincident_sides: u8,
}

fn sign_order(sign: ExactSign) -> Ordering {
    match sign {
        ExactSign::Negative => Ordering::Less,
        ExactSign::Zero => Ordering::Equal,
        ExactSign::Positive => Ordering::Greater,
    }
}

/// A linear coordinate in `[slope, intercept]` order.
fn component(endpoints: [&[ExactDyadic; 3]; 2], axis: usize) -> Result<[ExactDyadic; 2]> {
    Ok([
        endpoints[1][axis].try_subtract_ref(&endpoints[0][axis])?,
        endpoints[0][axis].clone(),
    ])
}

fn square([slope, intercept]: &[ExactDyadic; 2]) -> Result<[ExactDyadic; 3]> {
    Ok([
        slope.try_product(slope)?,
        slope
            .try_product(intercept)?
            .try_product(&ExactDyadic::from_f64(2.0))?,
        intercept.try_product(intercept)?,
    ])
}

impl Side {
    fn meridian(
        endpoints: [&[ExactDyadic; 3]; 2],
        [cosine, sine, _]: &[ExactDyadic; 3],
    ) -> Result<Self> {
        let x = component(endpoints, 0)?;
        let y = component(endpoints, 1)?;
        let line = |axis: usize| {
            y[axis]
                .try_product(cosine)?
                .try_subtract(x[axis].try_product(sine)?)
        };
        let forward = |axis: usize| {
            x[axis]
                .try_product(cosine)?
                .try_add(y[axis].try_product(sine)?)
        };
        Ok(Self {
            polynomial: [ExactDyadic::zero(), line(0)?, line(1)?],
            branch: Branch::Meridian([forward(0)?, forward(1)?]),
        })
    }

    fn parallel(
        endpoints: [&[ExactDyadic; 3]; 2],
        [cosine, _, sine]: &[ExactDyadic; 3],
    ) -> Result<Self> {
        let cosine_squared = cosine.try_product(cosine)?;
        let sine_squared = sine.try_product(sine)?;
        let x = square(&component(endpoints, 0)?)?;
        let y = square(&component(endpoints, 1)?)?;
        let z = square(&component(endpoints, 2)?)?;
        let coefficient = |axis: usize| {
            z[axis].try_product(&cosine_squared)?.try_subtract(
                ExactDyadic::try_add_refs(&x[axis], &y[axis])?.try_product(&sine_squared)?,
            )
        };
        Ok(Self {
            polynomial: [coefficient(0)?, coefficient(1)?, coefficient(2)?],
            branch: Branch::Parallel(sine.sign()),
        })
    }

    fn on_branch(&self, root: &SphericalWindowParameter, z: &[ExactDyadic; 2]) -> Result<bool> {
        match &self.branch {
            Branch::Meridian([slope, intercept]) => {
                Ok(!root.linear_sign(slope, intercept)?.is_lt())
            },
            Branch::Parallel(sign) => Ok(root.linear_sign(&z[0], &z[1])? == sign_order(*sign)),
        }
    }

    fn latitude_order(
        &self,
        root: &SphericalWindowParameter,
        z: &[ExactDyadic; 2],
    ) -> Result<Ordering> {
        let Branch::Parallel(sign) = &self.branch else {
            unreachable!("only a parallel compares latitude")
        };
        let query_sign = root.linear_sign(&z[0], &z[1])?;
        let parallel_sign = sign_order(*sign);
        if query_sign != parallel_sign {
            return Ok(query_sign.cmp(&parallel_sign));
        }
        if parallel_sign.is_eq() {
            return Ok(Ordering::Equal);
        }
        let magnitude = root.polynomial_sign(&self.polynomial)?;
        Ok(if parallel_sign.is_lt() {
            magnitude.reverse()
        } else {
            magnitude
        })
    }
}

impl<'a> SphericalAtlasWindowQuery<'a> {
    pub(super) fn new(atlas: SphericalAtlas<'a>) -> Result<Self> {
        Ok(Self {
            atlas,
            index: WindowIndex::new(atlas)?,
        })
    }

    /// Prescribed contacts in a closed short source conditioning band.
    ///
    /// Equal longitude or latitude bounds retain meridian, parallel or singleton
    /// restrictions. Contacts carry every applicable side bit; a whole-carrier
    /// coincidence remains distinct from an isolated intersection.
    /// Periodic banks, side orientation and normal-seam splitting use the same
    /// owner as semantic window queries. Computational locations remain intact.
    pub(crate) fn contacts_in_frame(
        &mut self,
        frame: GeographicFrame,
        bounds: [f64; 4],
    ) -> Result<Vec<SphericalAtlasWindowContact<'a>>> {
        contacts_in_frame(frame, bounds, |normal| self.contacts(normal))
    }

    fn side_rays([west, south, east, north]: [f64; 4]) -> Result<[gometry_spherical_sys::Ray; 4]> {
        let direction = |x, y| {
            GeographicFrame::crs84()
                .spherical_direction(Point::new_raw_xy(x, y))
                .map(|coordinates| gometry_spherical_sys::Ray { coordinates })
        };
        Ok([
            direction(west, 0.0)?,
            direction(0.0, south)?,
            direction(east, 0.0)?,
            direction(0.0, north)?,
        ])
    }

    fn contacts(&mut self, bounds: [f64; 4]) -> Result<Vec<SphericalAtlasWindowContact<'a>>> {
        let [west, south, east, north] = bounds;
        if !bounds.into_iter().all(f64::is_finite)
            || west < -180.0
            || east > 180.0
            || west > east
            || east - west > 180.0
            || south < -90.0
            || north > 90.0
            || south > north
        {
            return Err(GeometryErrorKind::InvalidRectangle.into());
        }
        let represented = Self::side_rays(bounds)?;
        let directions = represented
            .each_ref()
            .map(|ray| ray.coordinates.map(ExactDyadic::from_f64));
        let candidates = self.index.candidates(bounds, &represented, |endpoints| {
            let contacts = Self::carrier_contacts(endpoints, &directions)?;
            Ok((
                contacts
                    .contacts
                    .into_iter()
                    .map(|(root, _)| root)
                    .collect(),
                contacts.coincident_sides != 0,
            ))
        })?;
        let mut output = Vec::new();
        for span in candidates {
            let nodes = self.atlas.span_nodes(span);
            let endpoints = nodes.map(|node| self.atlas.node(node).direction());
            let CarrierContacts {
                contacts,
                coincident_sides,
            } = Self::carrier_contacts(endpoints, &directions)?;
            for (root, bits) in contacts {
                let site = if root.compare_rational(&ExactRational::zero())?.is_eq() {
                    SphericalAtlasWindowSite::Node(nodes[0])
                } else if root.compare_rational(&ExactRational::one())?.is_eq() {
                    SphericalAtlasWindowSite::Node(nodes[1])
                } else {
                    SphericalAtlasWindowSite::Interior(root)
                };
                let mut contact = SphericalAtlasWindowContact {
                    atlas: self.atlas,
                    span: span as u32,
                    site,
                    coordinates: [0.0; 2],
                    sides: bits,
                    coincident_sides,
                    native_seam: false,
                };
                let (_, direction) = contact.nominate()?;
                let point = super::direction_xy(GeographicFrame::crs84(), &direction)?;
                contact.coordinates = [point.x, point.y];
                for (side, value) in bounds.into_iter().enumerate() {
                    if bits & (1 << side) != 0 {
                        contact.coordinates[side & 1] = value;
                    }
                }
                output.push(contact);
            }
        }
        Ok(output)
    }

    /// Classify represented incidence before any angular coordinate nomination.
    ///
    /// Semantic angular spellings cannot absorb a distinct root. Endpoints use
    /// the same exact side equations as private computational cuts; only actual
    /// zero/one root identity grants an existing endpoint.
    fn carrier_contacts(
        endpoints: [&[ExactDyadic; 3]; 2],
        directions: &[[ExactDyadic; 3]; 4],
    ) -> Result<CarrierContacts> {
        let sides = Self::sides(endpoints, directions)?;
        let z = component(endpoints, 2)?;
        let ends =
            [ExactRational::zero(), ExactRational::one()].map(SphericalWindowParameter::rational);
        // Four side equations have at most two roots each; include both original ends.
        let mut contacts = Vec::with_capacity(10);
        let mut coincident_sides = 0;
        for (side_index, side) in sides.iter().enumerate() {
            let roots =
                if let Some(roots) = SphericalWindowParameter::roots(side.polynomial.clone())? {
                    roots
                } else {
                    // Both branch expressions are linear in the homogeneous local
                    // parameter. Admitting both endpoints proves the entire convex
                    // interpolation stays on this prescribed half-carrier.
                    if side.on_branch(&ends[0], &z)? && side.on_branch(&ends[1], &z)? {
                        coincident_sides |= 1 << side_index;
                    }
                    match &side.branch {
                        Branch::Meridian([slope, intercept]) => SphericalWindowParameter::roots([
                            ExactDyadic::zero(),
                            slope.clone(),
                            intercept.clone(),
                        ])?
                        .unwrap_or([None, None]),
                        Branch::Parallel(_) => [None, None],
                    }
                };
            for root in roots.into_iter().flatten() {
                if root.compare_rational(&ExactRational::zero())?.is_lt()
                    || root.compare_rational(&ExactRational::one())?.is_gt()
                    || !side.on_branch(&root, &z)?
                    || !Self::contains(&sides, &z, &root)?
                {
                    continue;
                }
                Self::insert_contact(&mut contacts, root, 1 << side_index)?;
            }
        }
        for root in ends {
            let bits = Self::endpoint_sides(&sides, &z, &root)?;
            if bits != 0 {
                Self::insert_contact(&mut contacts, root, bits)?;
            }
        }
        for (_, bits) in &mut contacts {
            *bits |= coincident_sides;
        }
        Ok(CarrierContacts {
            contacts,
            coincident_sides,
        })
    }

    fn sides(
        endpoints: [&[ExactDyadic; 3]; 2],
        directions: &[[ExactDyadic; 3]; 4],
    ) -> Result<[Side; 4]> {
        Ok([
            Side::meridian(endpoints, &directions[0])?,
            Side::parallel(endpoints, &directions[1])?,
            Side::meridian(endpoints, &directions[2])?,
            Side::parallel(endpoints, &directions[3])?,
        ])
    }

    fn endpoint_sides(
        sides: &[Side; 4],
        z: &[ExactDyadic; 2],
        root: &SphericalWindowParameter,
    ) -> Result<u8> {
        let mut bits = 0;
        if Self::contains(sides, z, root)? {
            for (index, side) in sides.iter().enumerate() {
                if root.polynomial_sign(&side.polynomial)?.is_eq() && side.on_branch(root, z)? {
                    bits |= 1 << index;
                }
            }
        }
        Ok(bits)
    }

    fn contains(
        sides: &[Side; 4],
        z: &[ExactDyadic; 2],
        root: &SphericalWindowParameter,
    ) -> Result<bool> {
        let west = root.polynomial_sign(&sides[0].polynomial)?;
        let east = root.polynomial_sign(&sides[2].polynomial)?;
        // Equal meridians' inequalities select a great circle, not just the
        // requested half. A boundary point must belong to an actual side's
        // forward branch. Either side suffices for a half-turn window, whose
        // opposite meridians share a plane; zero includes the physical pole.
        Ok(!west.is_lt()
            && !east.is_gt()
            && (!west.is_eq() && !east.is_eq()
                || west.is_eq() && sides[0].on_branch(root, z)?
                || east.is_eq() && sides[2].on_branch(root, z)?)
            && !sides[1].latitude_order(root, z)?.is_lt()
            && !sides[3].latitude_order(root, z)?.is_gt())
    }

    fn insert_contact(
        contacts: &mut Vec<(SphericalWindowParameter, u8)>,
        root: SphericalWindowParameter,
        bits: u8,
    ) -> Result<()> {
        for index in 0..contacts.len() {
            match root.try_cmp(&contacts[index].0)? {
                Ordering::Less => {
                    contacts.insert(index, (root, bits));
                    return Ok(());
                },
                Ordering::Equal => {
                    contacts[index].1 |= bits;
                    return Ok(());
                },
                Ordering::Greater => {},
            }
        }
        contacts.push((root, bits));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::topology::SelectedSphericalComplex;
    use crate::geometry::topology::spherical::selected_complex::SphericalPatchOrigin;

    fn directions(bounds: [f64; 4]) -> [[ExactDyadic; 3]; 4] {
        let [west, south, east, north] = bounds;
        [(west, 0.0), (0.0, south), (east, 0.0), (0.0, north)].map(|(x, y)| {
            GeographicFrame::crs84()
                .spherical_direction(Point::new_raw_xy(x, y))
                .unwrap()
                .map(ExactDyadic::from_f64)
        })
    }

    #[rstest::rstest]
    #[case::forward(1.0, [0.0, -30.0, 0.0, 30.0], &[7, 13], 5)]
    #[case::opposite(-1.0, [0.0, -30.0, 0.0, 30.0], &[], 0)]
    #[case::half_turn_boundary(1.0, [0.0, -30.0, 180.0, 30.0], &[3, 9], 1)]
    fn meridian_restrictions_keep_the_forward_branch_and_its_clipped_interval(
        #[case] x: f64,
        #[case] bounds: [f64; 4],
        #[case] expected_sides: &[u8],
        #[case] coincident: u8,
    ) {
        let endpoints = [[x, 0.0, -1.0], [x, 0.0, 1.0]].map(|ray| ray.map(ExactDyadic::from_f64));
        let result =
            SphericalAtlasWindowQuery::carrier_contacts(endpoints.each_ref(), &directions(bounds))
                .unwrap();
        assert_eq!(result.coincident_sides, coincident);
        assert_eq!(
            result
                .contacts
                .iter()
                .map(|(_, sides)| *sides)
                .collect::<Vec<_>>(),
            expected_sides,
        );
        for (root, _) in &result.contacts {
            assert!(
                root.compare_rational(&ExactRational::zero())
                    .unwrap()
                    .is_gt()
            );
            assert!(
                root.compare_rational(&ExactRational::one())
                    .unwrap()
                    .is_lt()
            );
        }
        if let [first, last] = result.contacts.as_slice() {
            assert!(first.0.try_cmp(&last.0).unwrap().is_lt());
        }
    }

    #[rstest::rstest]
    #[case::two_crossings(2.0, 2)]
    #[case::tangent(1.0, 1)]
    fn parallel_only_contacts_distinguish_two_roots_tangency_and_coincidence(
        #[case] z: f64,
        #[case] count: usize,
    ) {
        let endpoints = [[1.0, -2.0, z], [1.0, 2.0, z]].map(|ray| ray.map(ExactDyadic::from_f64));
        // Equal represented cosine/sine coefficients specify z² = x² + y².
        // The two stations are (2 ± sqrt(3))/4 when z=2; z=1 has
        // the single double root 1/2. Neither carrier is a parallel interval.
        let parallel = [1.0, 0.0, 1.0].map(ExactDyadic::from_f64);
        let sides = [
            [0.0, -1.0, 0.0].map(ExactDyadic::from_f64),
            parallel.clone(),
            [0.0, 1.0, 0.0].map(ExactDyadic::from_f64),
            parallel,
        ];
        let result =
            SphericalAtlasWindowQuery::carrier_contacts(endpoints.each_ref(), &sides).unwrap();
        assert_eq!(result.coincident_sides, 0);
        assert_eq!(result.contacts.len(), count);
        assert!(result.contacts.iter().all(|(_, sides)| *sides == 10));
        let middle = ExactRational::from_f64(0.5);
        if let [first, last] = result.contacts.as_slice() {
            assert!(first.0.try_cmp(&last.0).unwrap().is_lt());
            assert!(first.0.compare_rational(&middle).unwrap().is_lt());
            assert!(last.0.compare_rational(&middle).unwrap().is_gt());
        } else {
            assert!(
                result.contacts[0]
                    .0
                    .compare_rational(&middle)
                    .unwrap()
                    .is_eq()
            );
        }
    }

    #[rstest::rstest]
    #[case::singleton([0.0, 0.0, 0.0, 0.0], &[15], 10)]
    #[case::meridian([0.0, -5.0, 0.0, 5.0], &[5], 0)]
    #[case::parallel([-5.0, 0.0, 5.0, 0.0], &[11, 14], 10)]
    #[case::disjoint([0.0, 1.0, 0.0, 2.0], &[], 0)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn closed_degenerate_windows_retain_exact_contacts_without_enlargement(
        #[case] bounds: [f64; 4],
        #[case] expected_sides: &[u8],
        #[case] coincident: u8,
    ) {
        let frame = GeographicFrame::crs84();
        let source = crate::io::parse_wkt("LINESTRING(-10 0,10 0)").unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let atlas = complex.computational_atlas();
        let contacts = atlas
            .window_query()
            .unwrap()
            .contacts_in_frame(frame, bounds)
            .unwrap()
            .into_iter()
            .filter(|contact| contact.carrier().semantic_dart().is_some())
            .collect::<Vec<_>>();
        let mut sides = contacts
            .iter()
            .map(|contact| contact.sides)
            .collect::<Vec<_>>();
        sides.sort_unstable();
        assert_eq!(sides, expected_sides);
        for contact in &contacts {
            assert_eq!(contact.coincident_sides, coincident);
            assert!(contact.source_location().unwrap().is_some());
            assert!(matches!(
                contact.site,
                SphericalAtlasWindowSite::Interior(_)
            ));
        }
        for pair in contacts.array_windows::<2>() {
            assert_eq!(pair[0].span, pair[1].span);
            let (SphericalAtlasWindowSite::Interior(a), SphericalAtlasWindowSite::Interior(b)) =
                (&pair[0].site, &pair[1].site)
            else {
                unreachable!("the fixture has no authored window endpoints")
            };
            assert!(a.try_cmp(b).unwrap().is_lt());
        }
        assert_eq!(
            complex.node_count(),
            2,
            "window queries add no semantic scaffold"
        );
    }

    #[rstest::rstest]
    #[case::authored("LINESTRING(0 0,10 0)", true)]
    #[case::interior("LINESTRING(-10 0,10 0)", false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn singleton_contact_preserves_authored_endpoint_identity(
        #[case] source: &str,
        #[case] authored: bool,
    ) {
        let frame = GeographicFrame::crs84();
        let source = crate::io::parse_wkt(source).unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let contacts = complex
            .computational_atlas()
            .window_query()
            .unwrap()
            .contacts_in_frame(frame, [0.0; 4])
            .unwrap()
            .into_iter()
            .filter(|contact| contact.carrier().semantic_dart().is_some())
            .collect::<Vec<_>>();
        assert_eq!(contacts.len(), 1);
        assert_eq!(contacts[0].sides, 15);
        assert_eq!(contacts[0].coordinates, [0.0, 0.0]);
        assert_eq!(
            matches!(contacts[0].site, SphericalAtlasWindowSite::Node(_)),
            authored
        );
        if let SphericalAtlasWindowSite::Interior(root) = &contacts[0].site {
            assert!(
                root.compare_rational(&ExactRational::from_f64(0.5))
                    .unwrap()
                    .is_eq()
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn singleton_seam_banks_keep_the_same_actual_interior_root() {
        let frame = GeographicFrame::crs84();
        let source = crate::io::parse_wkt("LINESTRING(170 0,-170 0)").unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let atlas = complex.computational_atlas();
        let mut query = atlas.window_query().unwrap();
        let mut previous = None;
        for bank in [-180.0, 180.0] {
            let contacts = query
                .contacts_in_frame(frame, [bank, 0.0, bank, 0.0])
                .unwrap()
                .into_iter()
                .filter(|contact| contact.carrier().semantic_dart().is_some())
                .collect::<Vec<_>>();
            assert_eq!(contacts.len(), 1);
            let contact = &contacts[0];
            assert!(contact.native_seam);
            assert_eq!(contact.coordinates, [bank, 0.0]);
            assert_eq!(contact.sides, 15);
            assert_eq!(contact.coincident_sides, 10);
            let SphericalAtlasWindowSite::Interior(root) = &contact.site else {
                panic!("a normal seam spelling does not invent an atlas endpoint")
            };
            if let Some((span, prior)) = &previous {
                assert_eq!(contact.span, *span);
                assert!(root.try_cmp(prior).unwrap().is_eq());
            }
            previous = Some((contact.span, root.clone()));
        }
    }

    #[rstest::rstest]
    #[case::authored("LINESTRING(0 80,0 90)", true)]
    #[case::transparent("LINESTRING(0 70,180 80)", false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn polar_singletons_reuse_physical_nodes_without_gaining_a_meridian_interval(
        #[case] source: &str,
        #[case] authored: bool,
    ) {
        let frame = GeographicFrame::crs84();
        let source = crate::io::parse_wkt(source).unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let atlas = complex.computational_atlas();
        let mut query = atlas.window_query().unwrap();
        let contacts = query
            .contacts_in_frame(frame, [37.0, 90.0, 37.0, 90.0])
            .unwrap()
            .into_iter()
            .filter(|contact| contact.carrier().semantic_dart().is_some())
            .collect::<Vec<_>>();
        assert!(!contacts.is_empty());
        let mut pole = None;
        for contact in contacts {
            let SphericalAtlasWindowSite::Node(node) = contact.site else {
                panic!("the physical pole already has a computational node")
            };
            assert_eq!(contact.coordinates, [37.0, 90.0]);
            assert_eq!(contact.sides, 15);
            assert_eq!(contact.coincident_sides, 0);
            assert_eq!(
                matches!(atlas.node(node).origin(), SphericalPatchOrigin::Semantic(_)),
                authored,
            );
            assert_eq!(*pole.get_or_insert(node), node);
        }
        assert!(
            query
                .contacts_in_frame(frame, [37.0, 89.0, 37.0, 89.0])
                .unwrap()
                .is_empty(),
            "the neighbouring latitude is not part of this meridian restriction"
        );
    }

    #[rstest::rstest]
    #[case::east_north(true)]
    #[case::west_south(false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn meridian_restriction_contacts_keep_source_units_and_axis_side_labels(
        #[case] positive: bool,
    ) {
        use crate::geographic::{AngularFactor, GeographicAxisOrientation};
        let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.0).unwrap();
        let frame = GeographicFrame::try_new_with_orientation(
            unit,
            unit,
            0.0,
            GeographicAxisOrientation::from_axis_directions(positive, positive),
        )
        .unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 0,0 10)").unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let contacts = complex
            .computational_atlas()
            .window_query()
            .unwrap()
            .contacts_in_frame(frame, [0.0, 0.0, 0.0, 5.0])
            .unwrap()
            .into_iter()
            .filter(|contact| contact.carrier().semantic_dart().is_some())
            .collect::<Vec<_>>();
        assert_eq!(contacts.len(), 2);
        for contact in contacts {
            assert_eq!(contact.coincident_sides, 5);
            match contact.site {
                SphericalAtlasWindowSite::Node(_) => {
                    assert_eq!(contact.coordinates, [0.0, 0.0]);
                    assert_eq!(contact.sides, 7);
                },
                SphericalAtlasWindowSite::Interior(_) => {
                    assert_eq!(contact.coordinates, [0.0, 5.0]);
                    assert_eq!(contact.sides, 13);
                },
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn repeated_window_refinement_does_not_expand_with_distant_semantic_carriers() {
        let frame = GeographicFrame::crs84();
        let bounds = [-1.0, -1.0, 1.0, 1.0];
        let represented = [(-1.0, 0.0), (0.0, -1.0), (1.0, 0.0), (0.0, 1.0)].map(|(x, y)| {
            gometry_spherical_sys::Ray {
                coordinates: frame.spherical_direction(Point::new_raw_xy(x, y)).unwrap(),
            }
        });
        let directions = represented
            .each_ref()
            .map(|ray| ray.coordinates.map(ExactDyadic::from_f64));
        let mut baseline = None;
        for unrelated in [
            "",
            ",LINESTRING(120 -50,121 -50)",
            ",LINESTRING(120 -50,121 -50),LINESTRING(140 -50,141 -50),LINESTRING(160 -50,161 -50)",
        ] {
            let source = crate::io::parse_wkt(&format!(
                "GEOMETRYCOLLECTION(LINESTRING(-10 0,10 0){unrelated})"
            ))
            .unwrap();
            let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
            let atlas = complex.computational_atlas();
            let mut query = atlas.window_query().unwrap();
            for _ in 0..2 {
                let candidates = query
                    .index
                    .candidates(bounds, &represented, |endpoints| {
                        let contacts =
                            SphericalAtlasWindowQuery::carrier_contacts(endpoints, &directions)?;
                        Ok((
                            contacts
                                .contacts
                                .into_iter()
                                .map(|(root, _)| root)
                                .collect(),
                            contacts.coincident_sides != 0,
                        ))
                    })
                    .unwrap();
                assert!(
                    !candidates.is_empty(),
                    "the local semantic carrier exercises conservative nomination"
                );
                assert!(candidates.iter().all(|&span| {
                    atlas
                        .span((span as u32) * 2)
                        .semantic_dart()
                        .is_some_and(|dart| {
                            complex
                                .span(dart)
                                .eligible_sources()
                                .any(|(source, ..)| source == 0)
                        })
                }));
                if let Some(expected) = baseline {
                    assert_eq!(
                        candidates.len(),
                        expected,
                        "unrelated carrier growth must not create per-window exact refinements"
                    );
                } else {
                    baseline = Some(candidates.len());
                }
                assert!(!query.contacts_in_frame(frame, bounds).unwrap().is_empty());
            }
        }
    }
}
