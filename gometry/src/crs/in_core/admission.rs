//! Conservative in-core transform admission — literal EPSG fast paths plus
//! descriptor-gated closed-form Transverse Mercator and Web Mercator.

use crate::crs::in_core::kernel::Ellipsoid;
use crate::crs::in_core::params::Projected;
use crate::crs::in_core::{
    InCoreStep, InCoreTransform, ProjSetup, UtmZone, aea, laea, lcc, stere, sterea, tmerc, webmerc,
};
use crate::crs::{
    CRS_IN_CORE_DESCRIPTOR_CACHE, CRS_IN_CORE_DESCRIPTOR_CACHE_CAPACITY,
    CrsCoordinateOperationInfo, CrsInfo, DEGREE_TO_RADIAN, EllipsoidInfo, PrimeMeridianInfo,
    RuntimeState, TransformOptions, ensure_thread_caches_current, info_with_state, lru_resolve,
    normalize, parse_epsg,
};
use crate::error::Result;
use crate::numeric::AxisScale;

pub(in crate::crs) struct CachedInCoreDescriptor {
    pub definition: smol_str::SmolStr,
    pub descriptor: Option<InCoreDescriptor>,
}

#[cfg(test)]
const REFUSED_METHOD_CODES: &[&str] = &[
    "1027", "9821", "9803", "1051", "1102", "9817", "9826", "9830",
];
#[cfg(test)]
const KERNEL_REFUSED_METHOD_CODES: &[(&str, &[&str])] =
    &[("aea", &["9801", "9802"]), ("sterea", &["9810", "9829"])];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::crs) struct DatumKey {
    authority: String,
    code: String,
}

#[derive(Clone, Copy, Debug)]
enum InCoreCrsKind {
    Geographic,
    WebMercator(Projected<webmerc::WebMerc>),
    Tmerc(Projected<tmerc::Tmerc>),
    Lcc(Projected<lcc::Lcc>),
    Laea(Projected<laea::Laea>),
    Aea(Projected<aea::Aea>),
    PolarStereo(Projected<stere::PolarStereo>),
    Sterea(Projected<sterea::Sterea>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::crs) enum StepDirection {
    Forward,
    Inverse,
}

#[derive(Clone, Debug)]
pub(in crate::crs) struct InCoreDescriptor {
    kind: InCoreCrsKind,
    datum: DatumKey,
}

pub(crate) fn try_in_core_transform_with_state(
    source: &str,
    target: &str,
    options: &TransformOptions,
    state: &RuntimeState,
) -> Option<InCoreTransform> {
    if !options.allows_in_core() {
        return None;
    }
    if let Some(transform) = try_literal_in_core(source, target) {
        return Some(transform);
    }
    let source_desc = resolve_in_core_descriptor(source, state).ok()??;
    let target_desc = resolve_in_core_descriptor(target, state).ok()??;
    if source_desc.datum != target_desc.datum {
        return None;
    }
    build_in_core_transform(&source_desc, &target_desc)
}

fn try_literal_in_core(source: &str, target: &str) -> Option<InCoreTransform> {
    if is_literal_wgs84_lonlat(source) && is_literal_web_mercator(target) {
        return Some(InCoreTransform::lon_lat_to_web_mercator());
    }
    if is_literal_web_mercator(source) && is_literal_wgs84_lonlat(target) {
        return Some(InCoreTransform::web_mercator_to_lon_lat());
    }
    if let Some(zone) = literal_utm_zone(target)
        && is_literal_wgs84_lonlat(source)
    {
        return Some(InCoreTransform::lon_lat_to_utm(zone));
    }
    if let Some(zone) = literal_utm_zone(source)
        && is_literal_wgs84_lonlat(target)
    {
        return Some(InCoreTransform::utm_to_lon_lat(zone));
    }
    if let Some(zone) = literal_utm_zone(target)
        && is_literal_web_mercator(source)
    {
        return Some(InCoreTransform::web_mercator_to_utm(zone));
    }
    if let Some(zone) = literal_utm_zone(source)
        && is_literal_web_mercator(target)
    {
        return Some(InCoreTransform::utm_to_web_mercator(zone));
    }
    None
}

fn build_in_core_transform(
    source: &InCoreDescriptor,
    target: &InCoreDescriptor,
) -> Option<InCoreTransform> {
    match (&source.kind, &target.kind) {
        (InCoreCrsKind::Geographic, InCoreCrsKind::Geographic) => None,
        (InCoreCrsKind::Geographic, target_kind) => Some(InCoreTransform::One(descriptor_to_step(
            target_kind,
            StepDirection::Forward,
        )?)),
        (source_kind, InCoreCrsKind::Geographic) => Some(InCoreTransform::One(descriptor_to_step(
            source_kind,
            StepDirection::Inverse,
        )?)),
        (source_kind, target_kind) => Some(InCoreTransform::Two {
            inverse: descriptor_to_setup(source_kind)?,
            forward: descriptor_to_setup(target_kind)?,
        }),
    }
}

fn descriptor_to_step(kind: &InCoreCrsKind, direction: StepDirection) -> Option<InCoreStep> {
    let setup = descriptor_to_setup(kind)?;
    Some(match direction {
        StepDirection::Forward => InCoreStep::Forward(setup),
        StepDirection::Inverse => InCoreStep::Inverse(setup),
    })
}

const fn descriptor_to_setup(kind: &InCoreCrsKind) -> Option<ProjSetup> {
    let setup = match kind {
        InCoreCrsKind::Geographic => return None,
        InCoreCrsKind::WebMercator(projected) => ProjSetup::WebMercator(*projected),
        InCoreCrsKind::Tmerc(projected) => ProjSetup::Tmerc(*projected),
        InCoreCrsKind::Lcc(projected) => ProjSetup::Lcc(*projected),
        InCoreCrsKind::Laea(projected) => ProjSetup::Laea(*projected),
        InCoreCrsKind::Aea(projected) => ProjSetup::Aea(*projected),
        InCoreCrsKind::PolarStereo(projected) => ProjSetup::PolarStereo(*projected),
        InCoreCrsKind::Sterea(projected) => ProjSetup::Sterea(*projected),
    };
    Some(setup)
}

fn resolve_in_core_descriptor(crs: &str, state: &RuntimeState) -> Result<Option<InCoreDescriptor>> {
    let normalized = normalize(crs)?;
    // Closed-form kernels are complete only for literal authority records
    // whose full meaning is known by the admission table. An authored WKT,
    // PROJJSON, or PROJ definition may carry the same metadata ID with
    // different axes, units, signs, ellipsoid, or conversion parameters.
    if parse_epsg(&normalized).is_none() {
        return Ok(None);
    }
    ensure_thread_caches_current(state);
    CRS_IN_CORE_DESCRIPTOR_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let entry = lru_resolve(
            &mut cache,
            CRS_IN_CORE_DESCRIPTOR_CACHE_CAPACITY,
            |item| item.definition.as_str() == normalized.as_ref(),
            || {
                let descriptor = admit_in_core_descriptor(&normalized, state)?;
                Ok(CachedInCoreDescriptor {
                    definition: normalized.clone().into(),
                    descriptor,
                })
            },
        )?;
        Ok(entry.descriptor.clone())
    })
}

fn admit_in_core_descriptor(crs: &str, state: &RuntimeState) -> Result<Option<InCoreDescriptor>> {
    let info = info_with_state(crs, state)?;
    if !admit_base_crs(&info) {
        return Ok(None);
    }
    let Some(datum) = datum_key(&info) else {
        return Ok(None);
    };
    let celestial_body = info.celestial_body.as_deref().unwrap_or("Earth");
    if celestial_body != "Earth" {
        return Ok(None);
    }
    let kind = if info.is_geographic() {
        if !axes_are_geographic_degrees(&info) {
            return Ok(None);
        }
        InCoreCrsKind::Geographic
    } else if info.is_projected() {
        let Some(axis_scale) = projected_axis_scale(&info) else {
            return Ok(None);
        };
        let Some(operation) = info.coordinate_operation.as_ref() else {
            return Ok(None);
        };
        if !admit_projected_operation(operation) {
            return Ok(None);
        }
        let Some(ellipsoid) = ellipsoid_from_info(info.ellipsoid.as_ref()) else {
            return Ok(None);
        };
        if let Some(projected) = webmerc::admit(operation, ellipsoid) {
            InCoreCrsKind::WebMercator(projected.with_axis_scale(axis_scale))
        } else if let Some(projected) = tmerc::admit(operation, ellipsoid) {
            InCoreCrsKind::Tmerc(projected.with_axis_scale(axis_scale))
        } else if let Some(projected) = lcc::admit(operation, ellipsoid) {
            InCoreCrsKind::Lcc(projected.with_axis_scale(axis_scale))
        } else if let Some(projected) = laea::admit(operation, ellipsoid) {
            InCoreCrsKind::Laea(projected.with_axis_scale(axis_scale))
        } else if let Some(projected) = aea::admit(operation, ellipsoid) {
            InCoreCrsKind::Aea(projected.with_axis_scale(axis_scale))
        } else if let Some(projected) = stere::admit(operation, ellipsoid) {
            InCoreCrsKind::PolarStereo(projected.with_axis_scale(axis_scale))
        } else if let Some(projected) = sterea::admit(operation, ellipsoid) {
            InCoreCrsKind::Sterea(projected.with_axis_scale(axis_scale))
        } else {
            return Ok(None);
        }
    } else {
        return Ok(None);
    };
    Ok(Some(InCoreDescriptor { kind, datum }))
}

fn admit_base_crs(info: &CrsInfo) -> bool {
    // These kernels transport XY and leave Z unchanged. A third declared axis
    // can require its own unit or vertical transformation even when XY is a
    // same-datum projection, so the complete operation stays with PROJ.
    if info.axes.len() != 2
        || info.is_compound()
        || info.is_vertical()
        || info.is_geocentric()
        || info.is_engineering()
        || info.is_bound()
    {
        return false;
    }
    if !(info.is_geographic() || info.is_projected()) {
        return false;
    }
    if info.has_point_motion_operation {
        return false;
    }
    if let Some(datum) = info.datum.as_ref()
        && (datum.frame_reference_epoch.is_some() || datum.kind.contains("dynamic"))
    {
        return false;
    }
    prime_meridian_is_greenwich(info.prime_meridian.as_ref())
}

fn prime_meridian_is_greenwich(prime_meridian: Option<&PrimeMeridianInfo>) -> bool {
    let Some(prime_meridian) = prime_meridian else {
        return false;
    };
    let converted = prime_meridian.longitude * prime_meridian.unit_conversion_factor;
    converted.is_finite() && converted.abs() <= 1e-12
}

fn axes_are_geographic_degrees(info: &CrsInfo) -> bool {
    if info.axes.len() < 2 {
        return false;
    }
    info.axes.iter().take(2).all(|axis| {
        axis.unit_conversion_factor.is_finite()
            && (axis.unit_conversion_factor - DEGREE_TO_RADIAN).abs() <= 1e-12
            && is_horizontal_direction(axis.direction.as_deref())
    })
}

fn projected_axis_scale(info: &CrsInfo) -> Option<AxisScale> {
    // ISO 19111 projected coordinate systems have Cartesian axes whose units
    // are lengths. Make that category requirement local instead of relying on
    // this helper's current call site being inside the projected branch.
    if !info.is_projected() {
        return None;
    }
    let [first_axis, second_axis] = info.axes.first_chunk::<2>()?;
    if ![first_axis, second_axis]
        .iter()
        .all(|axis| is_horizontal_direction(axis.direction.as_deref()))
    {
        return None;
    }
    let factor = first_axis.unit_conversion_factor;
    #[expect(
        clippy::float_cmp,
        reason = "both axes must declare the exact same metadata conversion factor"
    )]
    if second_axis.unit_conversion_factor != factor {
        return None;
    }
    // PROJ reports the length-unit-to-metre factor here, just as geographic
    // axes report their angular-unit-to-radian factor above.
    AxisScale::from_unit_to_metre(factor)
}

fn is_horizontal_direction(direction: Option<&str>) -> bool {
    matches!(
        direction,
        Some("east" | "west" | "north" | "south" | "geocentric X" | "geocentric Y")
    )
}

const fn admit_projected_operation(operation: &CrsCoordinateOperationInfo) -> bool {
    !operation.has_ballpark_transformation
        && !operation.requires_coordinate_epoch
        && operation.grids.is_empty()
        && operation.steps.is_empty()
}

fn ellipsoid_from_info(ellipsoid: Option<&EllipsoidInfo>) -> Option<Ellipsoid> {
    let ellipsoid = ellipsoid?;
    if !ellipsoid.semi_major_metre.is_finite() || !ellipsoid.inverse_flattening.is_finite() {
        return None;
    }
    if ellipsoid.semi_major_metre <= 0.0 || ellipsoid.inverse_flattening <= 0.0 {
        return None;
    }
    Some(Ellipsoid::from_a_f(
        ellipsoid.semi_major_metre,
        1.0 / ellipsoid.inverse_flattening,
    ))
}

pub(in crate::crs) fn datum_key(info: &CrsInfo) -> Option<DatumKey> {
    if let Some(datum) = info.horizontal_datum.as_ref() {
        return datum_key_from_authority(datum.authority.as_deref(), datum.code.as_deref());
    }
    info.datum.as_ref().and_then(|datum| {
        datum_key_from_authority(datum.authority.as_deref(), datum.code.as_deref())
    })
}

fn datum_key_from_authority(authority: Option<&str>, code: Option<&str>) -> Option<DatumKey> {
    let authority = authority?;
    let code = code?;
    if authority.is_empty() || code.is_empty() {
        return None;
    }
    Some(DatumKey {
        authority: authority.to_owned(),
        code: code.to_owned(),
    })
}

pub(crate) fn is_literal_wgs84_lonlat(value: &str) -> bool {
    matches!(
        value,
        "EPSG:4326" | "EPSG:4979" | "OGC:CRS84" | "CRS84" | "urn:ogc:def:crs:OGC:1.3:CRS84"
    )
}

pub(crate) fn is_literal_web_mercator(value: &str) -> bool {
    matches!(
        super::super::parse_epsg(value),
        Some(3857 | 900_913 | 3785 | 102_100)
    )
}

fn literal_utm_zone(value: &str) -> Option<UtmZone> {
    UtmZone::from_crs(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::runtime_state_snapshot;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn admits_etrs89_utm_pair() {
        let options = TransformOptions::default();
        let state = runtime_state_snapshot().unwrap();
        assert!(
            admit_in_core_descriptor("EPSG:4258", &state)
                .unwrap()
                .is_some()
        );
        assert!(
            admit_in_core_descriptor("EPSG:25832", &state)
                .unwrap()
                .is_some()
        );
        assert!(
            try_in_core_transform_with_state("EPSG:4258", "EPSG:25832", &options, &state,)
                .is_some()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn admits_epsg_102100_web_mercator_alias() {
        let state = runtime_state_snapshot().unwrap();
        assert!(
            admit_in_core_descriptor("EPSG:102100", &state)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn admits_nad83_spcs_tm_pair() {
        let options = TransformOptions::default();
        let state = runtime_state_snapshot().unwrap();
        assert!(
            admit_in_core_descriptor("EPSG:4269", &state)
                .unwrap()
                .is_some()
        );
        assert!(
            admit_in_core_descriptor("EPSG:32145", &state)
                .unwrap()
                .is_some()
        );
        assert!(
            try_in_core_transform_with_state("EPSG:4269", "EPSG:32145", &options, &state,)
                .is_some()
        );
    }

    fn all_method_codes() -> Vec<&'static str> {
        use super::super::kernel::ProjectionKernel as _;
        let mut codes = Vec::new();
        codes.extend(webmerc::WebMerc::SPECS.iter().map(|s| s.method.code));
        codes.extend(tmerc::Tmerc::SPECS.iter().map(|s| s.method.code));
        codes.extend(lcc::Lcc::SPECS.iter().map(|s| s.method.code));
        codes.extend(laea::Laea::SPECS.iter().map(|s| s.method.code));
        codes.extend(aea::Aea::SPECS.iter().map(|s| s.method.code));
        codes.extend(stere::PolarStereo::SPECS.iter().map(|s| s.method.code));
        codes.extend(sterea::Sterea::SPECS.iter().map(|s| s.method.code));
        codes
    }

    #[test]
    fn projection_method_codes_are_unique() {
        let mut codes = all_method_codes();
        let count = codes.len();
        codes.sort_unstable();
        codes.dedup();
        assert_eq!(
            codes.len(),
            count,
            "duplicate in-core projection method code"
        );
    }

    #[test]
    fn hazardous_neighbour_methods_stay_refused() {
        use super::super::kernel::ProjectionKernel as _;
        let all_codes = all_method_codes();
        for refused in REFUSED_METHOD_CODES {
            assert!(
                !all_codes.contains(refused),
                "method {refused} must remain globally refused"
            );
        }
        for (kernel, refused_codes) in KERNEL_REFUSED_METHOD_CODES {
            let claimed: Vec<_> = match *kernel {
                "aea" => aea::Aea::SPECS.iter().map(|s| s.method.code).collect(),
                "sterea" => sterea::Sterea::SPECS
                    .iter()
                    .map(|s| s.method.code)
                    .collect(),
                _ => unreachable!(),
            };
            for refused in *refused_codes {
                assert!(
                    !claimed.contains(refused),
                    "{kernel} must refuse method {refused}"
                );
            }
        }
    }
}
