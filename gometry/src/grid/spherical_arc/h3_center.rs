//! Bounded H3 coordinate publication from a canonical substrate seed.

use std::sync::OnceLock;

use h3o::{CapLatticeProfile, CellIndex, ProjectionSeed, Resolution};

use super::{Bound, Vec3Bound, h3_lattice, trig};
use crate::geographic::angular_eval::direction_angle;
use crate::geometry::Point;

/// A rounded affine face projection and its outward publication allowance.
struct FaceCenter {
    origin: [f64; 3],
    x: [f64; 3],
    y: [f64; 3],
    error: Bound,
    boundary_error: Bound,
}

// Two neighboring targets share the same adjusted Class II substrate. The
// face coefficients depend only on that substrate and the face, not the cell.
static FACES: [[OnceLock<FaceCenter>; 9]; 20] = [const { [const { OnceLock::new() }; 9] }; 20];

fn face_center(seed: &ProjectionSeed) -> &FaceCenter {
    let (face, resolution) = match *seed {
        ProjectionSeed::Point {
            face, resolution, ..
        }
        | ProjectionSeed::Intersection {
            face, resolution, ..
        } => (face, resolution),
    };
    FACES
        .get(usize::from(face))
        .and_then(|face| face.get(usize::from(resolution / 2)))
        .expect("H3 projection seed uses an admitted face and Class II resolution")
        .get_or_init(|| prepare(seed, resolution).expect("valid H3 face center coefficients"))
}

fn prepare(seed: &ProjectionSeed, resolution: u8) -> Option<FaceCenter> {
    let frame = seed.projection_frame();
    let dim = 2_i64.checked_mul(7_i64.checked_pow(u32::from(resolution / 2))?)?;
    // The substrate dimension is i64; either scaled lane fits in i128.
    let max_x = Bound::from_i128(i128::from(dim).wrapping_mul(6))?;
    let max_y = Bound::from_i128(i128::from(dim).wrapping_mul(3))?;
    let origin = Vec3Bound::exact(frame.center)?;
    let axis = Vec3Bound::exact([0.0, 0.0, 1.0])?;
    let north = axis.sub(origin.scale(origin.z)?)?.normalized()?;
    let east = north.cross(origin)?;
    let (s, c) = trig::sin_cos(Bound::exact(frame.axis_az_rads_cii)?)?;
    let (s, c) = (s.bound()?, c.bound()?);
    let scale = Bound::exact(frame.res0_u_gnomonic)?
        .mul(Bound::exact(frame.inv_sqrt7)?)?
        .mul(Bound::exact(frame.one_third)?)?;
    let x = north
        .scale(c)?
        .add(east.scale(s)?)?
        .scale(scale.mul(Bound::exact(0.5)?)?)?;
    let y = north
        .scale(s)?
        .sub(east.scale(c)?)?
        .scale(scale.mul(Bound::exact(frame.sqrt3_2)?)?)?;
    let exact_x = [x.x, x.y, x.z];
    let exact_y = [y.x, y.y, y.z];
    let midpoint = |b: Bound| b.lo * 0.5 + b.hi * 0.5;
    let x = exact_x.map(midpoint);
    let y = exact_y.map(midpoint);
    let mut component_error = 0.0_f64;
    let mut lane_error = 0.0_f64;
    for ((a, b), (exact_a, exact_b)) in x.into_iter().zip(y).zip(exact_x.into_iter().zip(exact_y)) {
        let deviation = |v, ideal| Bound::exact(v)?.sub(ideal).map(Bound::abs);
        let coefficient_error = deviation(a, exact_a)?
            .mul_nonnegative(max_x)?
            .add_nonnegative(deviation(b, exact_b)?.mul_nonnegative(max_y)?)?;
        // The two rounded products and two sums contribute at most this
        // gamma bound, with an additive allowance for tiny intermediates.
        let magnitude = Bound::exact(a.abs())?
            .mul_nonnegative(max_x)?
            .add_nonnegative(Bound::exact(b.abs())?.mul_nonnegative(max_y)?)?
            .add_nonnegative(Bound::exact(1.0)?)?;
        let rounded = magnitude
            .mul_nonnegative(Bound::exact(8.0 * f64::EPSILON)?)?
            .add_nonnegative(Bound::exact(f64::EPSILON)?)?;
        component_error = component_error.max(coefficient_error.add_nonnegative(rounded)?.hi);
        // At an insertion, divide the two rounded i128 values. Every nonzero
        // result is normal; two casts and division cost < 4 epsilon relative.
        lane_error = lane_error.max(
            magnitude
                .mul_nonnegative(Bound::exact(4.0 * f64::EPSILON)?)?
                .hi,
        );
    }
    let denominator = h3_lattice::certified_face_projection(seed, dim, scale)?.minimum_denominator;
    if denominator.lo <= 0.5 {
        return None;
    }
    // Norm error <= 3 component errors, unit chord <= 2 norm errors over
    // denominator, and angle <= (pi/2) chord. Charge both angle evaluations,
    // horizontal norm and radian-to-degree rounding separately.
    let error = Bound::exact(component_error)?
        .mul_nonnegative(Bound::exact(32.0)?)?
        .add_nonnegative(Bound::exact(512.0 * f64::EPSILON)?)?;
    let boundary_error =
        error.add_nonnegative(Bound::exact(lane_error)?.mul_nonnegative(Bound::exact(32.0)?)?)?;
    Some(FaceCenter {
        origin: frame.center,
        x,
        y,
        error,
        boundary_error,
    })
}

/// Publish the canonical geographic coordinate of a cell's lattice center.
pub(crate) fn h3_center_point(cell: CellIndex) -> Point {
    let seed = cell
        .target_substrate_center_seed(cell.resolution())
        .expect("cell is its own center child");
    let ProjectionSeed::Point { point, .. } = seed else {
        unreachable!("H3 center seed is a point")
    };
    let model = face_center(&seed);
    // The vendor's substrate coordinates are exactly representable as f64.
    #[expect(
        clippy::cast_precision_loss,
        reason = "H3 substrate lattice coordinates are derived from i32 lanes"
    )]
    face_point(model, [point.x2 as f64, point.y_sqrt3 as f64])
}

/// Write one corner or distortion insertion with the same bounded inverse as Center.
pub(crate) fn h3_boundary_point(seed: ProjectionSeed) -> Option<Point> {
    // The conversion of integral corners is exact; all three roundings of
    // an intersection quotient are included in the per-face error charge.
    #[expect(
        clippy::cast_precision_loss,
        reason = "the affine bound charges ratio rounding"
    )]
    let lanes = match seed {
        ProjectionSeed::Point { point, .. } => [point.x2 as f64, point.y_sqrt3 as f64],
        ProjectionSeed::Intersection {
            segment, face_edge, ..
        } => {
            let (numerators, denominator) =
                super::h3_projection::intersection_lattice_ratio(segment, face_edge)?;
            numerators.map(|v| v as f64 / denominator as f64)
        },
    };
    Some(face_point(face_center(&seed), lanes))
}

fn face_point(model: &FaceCenter, [p, q]: [f64; 2]) -> Point {
    let mut xyz = model.origin;
    for ((coordinate, x), y) in xyz.iter_mut().zip(model.x).zip(model.y) {
        *coordinate = (*coordinate + x * p) + y * q;
    }
    let [x, y, z] = xyz;
    let longitude = direction_angle(y, x).to_degrees();
    let latitude = direction_angle(z, (x * x + y * y).sqrt()).to_degrees();
    let (longitude, latitude) = crate::grid::canonical_lonlat(longitude, latitude);
    Point::new_raw_xy(longitude, latitude)
}

/// Uniform bound for every center at the target resolution, rather than an
/// error measured at the prefix's representative center.
pub(super) fn center_coordinate_error(target: Resolution) -> Option<Bound> {
    coordinate_error(target, |face| face.error)
}

/// Every published boundary point's displacement from its canonical supplier ray.
pub(super) fn boundary_coordinate_error(target: Resolution) -> Option<Bound> {
    coordinate_error(target, |face| face.boundary_error)
}

fn coordinate_error(target: Resolution, error: impl Fn(&FaceCenter) -> Bound) -> Option<Bound> {
    let profile = CapLatticeProfile::for_target(target);
    let upper = profile
        .seams()
        .iter()
        .flat_map(|seam| seam.left().into_iter().chain(seam.right()))
        .map(|seed| error(face_center(&seed)).hi)
        .fold(0.0_f64, f64::max);
    Bound::exact(upper)
}
