//! Translate between wire types and computational shapes.
use ::wkb::{Kind, PREFIX_LEN as WKB_HEADER_BASE};

use crate::io::{
    CoordSeq, CoordinateAxes, Coordinates, GeometryErrorKind, GeometryKind, IoError, LineSeq,
    MAX_NESTING, ParseFormat, Point, Polygon, Result, Ring, Shape, WireGeometry, parse_content,
};

const WKB_COUNT: usize = 4; // 4-byte element/ring count

/// The table must expand both ID directions from the same rows, so a geometry
/// kind cannot acquire a writer ID without also becoming a reader kind.
///
/// This macro emits definitions only; it performs no caller-side control flow.
macro_rules! wkb_geometry_types {
    ($( $kind:ident, $container_name:literal; )+) => {
        const fn wire_kind(kind: GeometryKind) -> Kind {
            match kind { $(GeometryKind::$kind => Kind::$kind,)+ }
        }
        const fn wkb_geometry_kind(base: u32) -> Option<GeometryKind> {
            match Kind::from_code(base) { $(Some(Kind::$kind) => Some(GeometryKind::$kind),)+ _ => None }
        }
        const fn wkb_container_name(base: u32) -> &'static str {
            match Kind::from_code(base) {
                $(Some(Kind::$kind) => $container_name,)+
                _ => "geometry",
            }
        }
    };
}

const fn wkb_dimension(axes: CoordinateAxes) -> usize {
    axes.dimension()
}

wkb_geometry_types! {
    Point, "geometry";
    MultiPoint, "MULTIPOINT";
    LineString, "geometry";
    MultiLineString, "MULTILINESTRING";
    Polygon, "geometry";
    MultiPolygon, "MULTIPOLYGON";
    GeometryCollection, "GEOMETRYCOLLECTION";
    CircularString, "geometry";
    CompoundCurve, "COMPOUNDCURVE";
    CurvePolygon, "CURVEPOLYGON";
    MultiCurve, "MULTICURVE";
    MultiSurface, "MULTISURFACE";
    PolyhedralSurface, "POLYHEDRALSURFACE";
    Tin, "TIN";
    Triangle, "geometry";
}

mod read;
mod write;

pub(crate) use read::{parse_wkb, parse_wkb_with_namespace};
pub(crate) use write::{
    preflight_wkb_with_srid_selection, to_wkb, wkb_len, write_wkb_into_slice_prechecked,
    write_wkb_to_srid,
};
