//! RFC 7946 GeoJSON coordinate encoding and structural admission.
//!
//! The codec owns wire syntax, coordinate bounds, dimensions and ring winding.
//! Public adapters admit the source Space first; this writer serializes only
//! Planar edges and never densifies or cuts a different curve model.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::ops::ControlFlow;

use serde_json::Value;

use crate::crs::frame;
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::types::SurfaceSide;
use crate::geometry::{
    CoordSeqBuilder, MOrdinate, MultiLineString, MultiMember, MultiPoint, MultiPolygon,
    SharedShapeOwners, TopologyDomain, ZOrdinate,
};
use crate::io::{
    CheckedText, CoordSeq, CoordinateAxes, Coordinates, GEOJSON_POSITION_UPPER_BYTES,
    GeometryErrorKind, GeometryKind, IoError, LineSeq, ParseFormat, Point, Polygon, Result, Ring,
    Shape, crs, geojson_text_summary, parse_content,
};

pub(crate) const GEOJSON_M_ERROR: &str =
    "GeoJSON cannot represent M; drop it with with_coordinates(m=None) (or force_2d()).";

trait GeoJsonSink<const FEATURE: bool> {
    fn push_str(&mut self, value: &str) -> Result<()>;
    fn push(&mut self, value: char) -> Result<()>;
    fn position(&mut self, x: f64, y: f64, z: Option<f64>, comma_before: bool) -> Result<()>;
}

impl<const FEATURE: bool> GeoJsonSink<FEATURE> for String {
    fn push_str(&mut self, value: &str) -> Result<()> {
        self.push_str(value);
        Ok(())
    }

    fn push(&mut self, value: char) -> Result<()> {
        self.push(value);
        Ok(())
    }

    fn position(&mut self, x: f64, y: f64, z: Option<f64>, comma_before: bool) -> Result<()> {
        write_geojson_position_values::<FEATURE>(self, x, y, z, comma_before);
        Ok(())
    }
}

struct CheckedGeoJson {
    text: CheckedText,
    position: String,
}

impl CheckedGeoJson {
    fn with_capacity_hint(capacity: usize, limit: usize) -> Self {
        Self {
            text: CheckedText::with_capacity_hint(capacity, limit),
            position: String::with_capacity(GEOJSON_POSITION_UPPER_BYTES),
        }
    }
}

impl<const FEATURE: bool> GeoJsonSink<FEATURE> for CheckedGeoJson {
    fn push_str(&mut self, value: &str) -> Result<()> {
        self.text.push_str(value)
    }

    fn push(&mut self, value: char) -> Result<()> {
        self.text.push(value)
    }

    fn position(&mut self, x: f64, y: f64, z: Option<f64>, comma_before: bool) -> Result<()> {
        self.position.clear();
        write_geojson_position_values::<FEATURE>(&mut self.position, x, y, z, comma_before);
        // The leading list separator and position share one checked append.
        self.text.push_str(&self.position)
    }
}

/// Serialize a geometry to an RFC 7946 GeoJSON string.
///
/// Serialize Planar coordinate paths to an RFC 7946 GeoJSON string.
///
/// Coordinates are interpreted as WGS84 longitude/latitude and validated
/// against the RFC domain. In-range antimeridian-crossing segments remain
/// literal Planar edges; no seam cutting, densification, reprojection, or
/// alternate curve interpretation is hidden in serialization. Polygon rings
/// are oriented to the RFC's right-hand convention without changing their
/// planar filled region.
pub(crate) fn to_geojson_string(shape: &Shape, domain: TopologyDomain) -> Result<String> {
    to_geojson_string_with_limit::<false>(shape, domain, isize::MAX.unsigned_abs())
}

pub(crate) fn geojson_domain_for_space(space: &Space) -> Result<TopologyDomain> {
    if space.model() != GeometryModel::Planar {
        return Err(GeometryErrorKind::ModelMismatch {
            operation: "GeoJSON export".into(),
            left: space.model().name(),
            right: "planar",
        }
        .into());
    }
    crate::geometry::topology_domain(space)
}

/// Admit a shape's interpretation without inventing coordinates for Full.
pub(crate) fn geojson_domain_for_shape(shape: &Shape, space: &Space) -> Result<TopologyDomain> {
    if space.model() != GeometryModel::Planar && shape.has_full_polygon() {
        return Err(GeometryErrorKind::UnsupportedFullEncoding { format: "GeoJSON" }.into());
    }
    geojson_domain_for_space(space)
}

pub(crate) fn to_geojson_string_for_space(shape: &Shape, space: &Space) -> Result<String> {
    to_geojson_string(shape, geojson_domain_for_shape(shape, space)?)
}

/// Encode the geometry member of a Feature, whose wire spelling predates this
/// direct writer: mapping materialization sorted keys and Python spelled floats.
pub(crate) fn to_geojson_feature_geometry(shape: &Shape, domain: TopologyDomain) -> Result<String> {
    to_geojson_string_with_limit::<true>(shape, domain, isize::MAX.unsigned_abs())
}

fn prepare_geojson(
    shape: &Shape,
    domain: TopologyDomain,
    limit: usize,
) -> Result<(Cow<'_, Shape>, crate::io::TextShapeSummary)> {
    validate_geojson_value(shape)?;
    if domain != TopologyDomain::Cartesian {
        return Err(GeometryErrorKind::message(
            "GeoJSON uses Planar edges; explicitly convert the geometry before export",
        ));
    }
    validate_geojson_domain(shape)?;
    // Reject an oversized collection before the geographic drawing expands
    // shared member occurrences into output geometry.
    if matches!(shape, Shape::GeometryCollection(_)) {
        geojson_text_summary(shape)
            .geojson_lower_bound(limit)
            .require_within()?;
    }
    let prepared = geojson_output_shape_for_write(shape)?;
    let summary = geojson_text_summary(&prepared);
    summary.geojson_lower_bound(limit).require_within()?;
    Ok((prepared, summary))
}

/// Emit stored Planar coordinates without the wire bounds or orientation pass.
/// The caller checks the model once for the scalar or entire array. Check the
/// expanded size before traversing shared collection members for each occurrence.
pub(crate) fn emit_geo_interface<S: GeometrySink<false>>(
    out: &mut S,
    shape: &Shape,
) -> std::result::Result<(), S::Error> {
    validate_geojson_value(shape)?;
    geojson_text_summary(shape)
        .geojson_lower_bound(isize::MAX.unsigned_abs())
        .require_within()?;
    write_geojson_to_impl(out, shape)
}

fn to_geojson_string_with_limit<const FEATURE: bool>(
    shape: &Shape,
    domain: TopologyDomain,
    limit: usize,
) -> Result<String> {
    let limit = limit.min(isize::MAX.unsigned_abs());
    let (prepared, summary) = prepare_geojson(shape, domain, limit)?;
    // Three zmij-formatted ordinates, delimiters and a preceding comma fit within 80 bytes.
    let capacity = summary
        .coordinate_count()
        .and_then(|count| count.checked_mul(GEOJSON_POSITION_UPPER_BYTES))
        .zip(
            summary
                .structure_count()
                .and_then(|count| count.checked_mul(128)),
        )
        .and_then(|(coordinate_bytes, structural_bytes)| {
            coordinate_bytes.checked_add(structural_bytes)
        })
        .filter(|capacity| isize::try_from(*capacity).is_ok())
        .unwrap_or_default();
    if summary
        .geojson_upper_bound()
        .is_some_and(|upper_bound| upper_bound <= limit)
    {
        let mut out = String::new();
        out.reserve(capacity);
        write_geojson_to_impl::<FEATURE, _>(&mut out, &prepared)?;
        Ok(out)
    } else {
        let mut out = CheckedGeoJson::with_capacity_hint(capacity.min(limit), limit);
        write_geojson_to_impl::<FEATURE, _>(&mut out, &prepared)?;
        let CheckedGeoJson { text, .. } = out;
        Ok(text.into_string())
    }
}

pub(crate) fn validate_geojson_value(shape: &Shape) -> Result<()> {
    crate::io::require_coordinate_encoding(shape, "GeoJSON")?;
    if shape.has_m() {
        return Err(GeometryErrorKind::Invalid(GEOJSON_M_ERROR.into()).into());
    }
    if let Shape::Empty(_, axes) = shape {
        return validate_geojson_empty_axes(*axes);
    }
    validate_geojson_structure(shape, &mut SharedShapeOwners::for_collections())
}

fn validate_geojson_empty_axes(axes: CoordinateAxes) -> Result<()> {
    if axes.has_m() {
        Err(GeometryErrorKind::Invalid(GEOJSON_M_ERROR.into()).into())
    } else if axes == CoordinateAxes::XY {
        Ok(())
    } else {
        Err(GeometryErrorKind::OrdinateDropped("GeoJSON empty geometry".into()).into())
    }
}

fn require_nonempty_members(has_empty: bool, kind: &str) -> Result<()> {
    if has_empty {
        return Err(GeometryErrorKind::Invalid(format!(
            "GeoJSON cannot represent an empty {kind} member; omit empty members or use WKT or WKB to preserve them"
        ).into()).into());
    }
    Ok(())
}

fn validate_geojson_structure(shape: &Shape, owners: &mut SharedShapeOwners) -> Result<()> {
    match shape {
        Shape::Empty(_, axes) => validate_geojson_empty_axes(*axes),
        Shape::MultiPoint(points) => {
            require_nonempty_members(points.has_empty_members(), "MultiPoint")
        },
        Shape::MultiLineString(lines) => {
            require_nonempty_members(lines.has_empty_members(), "MultiLineString")
        },
        Shape::MultiPolygon(polygons) => {
            require_nonempty_members(polygons.has_empty_members(), "MultiPolygon")
        },
        Shape::GeometryCollection(geometries) => {
            if !owners.first_collection(geometries.as_slice(), geometries.members_are_shared()) {
                return Ok(());
            }
            for geometry in geometries {
                validate_geojson_structure(geometry, owners)?;
            }
            Ok(())
        },
        Shape::Point(_) | Shape::LineString(_) | Shape::Polygon(_) => Ok(()),
        crate::geometry::Shape::Extended(extended) => Err(
            crate::geometry::GeometryErrorKind::curve_or_surface("GeoJSON", extended.kind()),
        ),
    }
}
fn geojson_output_shape_for_write(shape: &Shape) -> Result<Cow<'_, Shape>> {
    if matches!(
        shape,
        Shape::Polygon(_) | Shape::MultiPolygon(_) | Shape::GeometryCollection(_)
    ) {
        Ok(Cow::Owned(shape.orient_polygons(false)?))
    } else {
        Ok(Cow::Borrowed(shape))
    }
}

/// Position outside the WGS84 lon/lat domain, as `(coordinate_label, value)`.
fn geojson_domain_violation(x: f64, y: f64) -> Option<(&'static str, f64)> {
    if !(-180.0..=180.0).contains(&x) {
        Some(("longitude", x))
    } else if !(-90.0..=90.0).contains(&y) {
        Some(("latitude", y))
    } else {
        None
    }
}

/// Reject any position outside the WGS84 domain before serialization (RFC 7946
/// §4). In-range antimeridian-crossing paths are written as their stored Planar
/// coordinates, not split into additional parts.
fn validate_geojson_domain(shape: &Shape) -> Result<()> {
    let violation = match shape.try_for_each_first_xy_point_run(|point| {
        geojson_domain_violation(point.x, point.y)
            .map_or(ControlFlow::Continue(()), ControlFlow::Break)
    }) {
        ControlFlow::Continue(()) => None,
        ControlFlow::Break(value) => Some(value),
    };
    if let Some((label, value)) = violation {
        return Err(GeometryErrorKind::message(format!(
            "GeoJSON {label} {value} is outside the WGS84 domain (longitude \
             [-180, 180], latitude [-90, 90]); normalize the out-of-range \
             coordinate before serializing"
        )));
    }
    Ok(())
}

/// Structural events shared by text writers and Python mapping materialization.
pub(crate) trait GeometrySink<const FEATURE: bool> {
    type Error: From<crate::error::Error>;
    fn geometry_start(
        &mut self,
        kind: &'static str,
        member: &'static str,
    ) -> std::result::Result<(), Self::Error>;
    fn geometry_end(&mut self, kind: &'static str) -> std::result::Result<(), Self::Error>;
    fn list_start(&mut self) -> std::result::Result<(), Self::Error>;
    fn list_end(&mut self) -> std::result::Result<(), Self::Error>;
    fn separator(&mut self) -> std::result::Result<(), Self::Error>;
    fn point(
        &mut self,
        x: f64,
        y: f64,
        z: Option<f64>,
        comma: bool,
    ) -> std::result::Result<(), Self::Error>;
}

impl<const FEATURE: bool, T: GeoJsonSink<FEATURE>> GeometrySink<FEATURE> for T {
    type Error = crate::error::Error;
    fn geometry_start(&mut self, kind: &'static str, member: &'static str) -> Result<()> {
        if FEATURE {
            self.push_str(r#"{""#)?;
        } else {
            self.push_str(r#"{"type":""#)?;
            self.push_str(kind)?;
            self.push_str(r#"",""#)?;
        }
        self.push_str(member)?;
        self.push_str(r#"":"#)?;
        Ok(())
    }
    fn geometry_end(&mut self, kind: &'static str) -> Result<()> {
        if FEATURE {
            self.push_str(r#","type":""#)?;
            self.push_str(kind)?;
            self.push('"')?;
        }
        self.push('}')
    }
    fn list_start(&mut self) -> Result<()> {
        self.push('[')
    }
    fn list_end(&mut self) -> Result<()> {
        self.push(']')
    }
    fn separator(&mut self) -> Result<()> {
        self.push(',')
    }
    fn point(&mut self, x: f64, y: f64, z: Option<f64>, comma: bool) -> Result<()> {
        self.position(x, y, z, comma)
    }
}
fn write_geojson_to_impl<const FEATURE: bool, S: GeometrySink<FEATURE>>(
    out: &mut S,
    shape: &Shape,
) -> std::result::Result<(), S::Error> {
    let kind = shape.geometry_type();
    let member = if matches!(
        shape,
        Shape::GeometryCollection(_) | Shape::Empty(GeometryKind::GeometryCollection, _)
    ) {
        "geometries"
    } else {
        "coordinates"
    };
    out.geometry_start(kind, member)?;
    match shape {
        Shape::Point(point) => out.point(point.x, point.y, point.z(), false)?,
        Shape::MultiPoint(points) => write_geojson_positions(out, points)?,
        Shape::LineString(points) => write_geojson_positions(out, points)?,
        Shape::MultiLineString(lines) => {
            write_geojson_lines(out, lines.iter().map(LineSeq::as_coords))?;
        },
        Shape::Polygon(polygon) => write_geojson_polygon(out, polygon)?,
        Shape::MultiPolygon(polygons) => write_geojson_polygons(out, polygons)?,
        Shape::GeometryCollection(geometries) => {
            out.list_start()?;
            for (idx, geometry) in geometries.iter().enumerate() {
                if idx > 0 {
                    out.separator()?;
                }
                write_geojson_to_impl(out, geometry)?;
            }
            out.list_end()?;
        },
        // Dimensional empties have already been rejected at admission.
        Shape::Empty(..) => {
            out.list_start()?;
            out.list_end()?;
        },
        Shape::Extended(extended) => {
            return Err(GeometryErrorKind::curve_or_surface("GeoJSON", extended.kind()).into());
        },
    }
    out.geometry_end(kind)
}

fn write_geojson_positions<
    const FEATURE: bool,
    S: GeometrySink<FEATURE>,
    C: Coordinates + ?Sized,
>(
    out: &mut S,
    points: &C,
) -> std::result::Result<(), S::Error> {
    out.list_start()?;
    if let Some((xs, ys)) = points.xy_columns() {
        if let Some(zs) = points.z_column() {
            for (idx, ((&x, &y), &z)) in xs.iter().zip(ys).zip(zs).enumerate() {
                out.point(x, y, Some(z), idx > 0)?;
            }
        } else {
            for (idx, (&x, &y)) in xs.iter().zip(ys).enumerate() {
                out.point(x, y, None, idx > 0)?;
            }
        }
    } else {
        for (idx, point) in points.iter_coords().enumerate() {
            out.point(point.x, point.y, point.z(), idx > 0)?;
        }
    }
    out.list_end()
}

fn write_geojson_lines<'a, const FEATURE: bool, S: GeometrySink<FEATURE>, I>(
    out: &mut S,
    lines: I,
) -> std::result::Result<(), S::Error>
where
    I: IntoIterator<Item = &'a CoordSeq>,
{
    out.list_start()?;
    for (idx, line) in lines.into_iter().enumerate() {
        if idx > 0 {
            out.separator()?;
        }
        write_geojson_positions(out, line)?;
    }
    out.list_end()
}

fn write_geojson_polygon<const FEATURE: bool, S: GeometrySink<FEATURE>>(
    out: &mut S,
    polygon: &Polygon,
) -> std::result::Result<(), S::Error> {
    out.list_start()?;
    for (index, ring) in polygon.rings().enumerate() {
        if index > 0 {
            out.separator()?;
        }
        if polygon.ring_interior(index) == Some(SurfaceSide::Right) {
            out.list_start()?;
            for (index, point) in ring.coords().iter().rev().enumerate() {
                out.point(point.x, point.y, point.z(), index > 0)?;
            }
            out.list_end()?;
        } else {
            write_geojson_positions(out, ring)?;
        }
    }
    out.list_end()
}

fn write_geojson_polygons<const FEATURE: bool, S: GeometrySink<FEATURE>>(
    out: &mut S,
    polygons: &[Polygon],
) -> std::result::Result<(), S::Error> {
    out.list_start()?;
    for (idx, polygon) in polygons.iter().enumerate() {
        if idx > 0 {
            out.separator()?;
        }
        write_geojson_polygon(out, polygon)?;
    }
    out.list_end()
}

fn write_geojson_number<const FEATURE: bool>(out: &mut String, value: f64) {
    // The shortest formatter canonicalizes both zero spellings to ``0``, which
    // drops the sign bit. Spell it with a fraction: readers that infer number
    // types parse bare ``-0`` as an integer zero and lose the sign again.
    if value.to_bits() == (-0.0_f64).to_bits() {
        out.push_str("-0.0");
        return;
    }
    if FEATURE {
        write_json_python_float(out, value);
    } else {
        let mut buffer = zmij::Buffer::new();
        out.push_str(buffer.format_finite(value));
    }
}

/// Python's shortest float spelling differs from zmij's in the fixed/scientific
/// cutoff (-4 vs -5) and the minimum two exponent digits. The underlying
/// nearest shortest decimal and positive exponent sign are unchanged.
pub(crate) fn write_json_python_float(out: &mut String, value: f64) {
    let mut buffer = zmij::Buffer::new();
    let text = buffer.format_finite(value);
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    if let Some(significand) = unsigned.strip_prefix("0.0000")
        && let Some((first, rest)) = significand.as_bytes().split_first()
        && *first != b'0'
    {
        if value.is_sign_negative() {
            out.push('-');
        }
        out.push(char::from(*first));
        if !rest.is_empty() {
            out.push('.');
            // The formatter emits only ASCII decimal digits here.
            out.push_str(std::str::from_utf8(rest).expect("decimal digits are ASCII"));
        }
        out.push_str("e-05");
    } else if let Some((mantissa, exponent)) = text.split_once("e-")
        && exponent.len() == 1
    {
        out.push_str(mantissa);
        out.push_str("e-0");
        out.push_str(exponent);
    } else {
        out.push_str(text);
    }
}

fn write_geojson_position_values<const FEATURE: bool>(
    out: &mut String,
    x: f64,
    y: f64,
    z: Option<f64>,
    comma_before: bool,
) {
    if comma_before {
        out.push(',');
    }
    out.push('[');
    write_geojson_number::<FEATURE>(out, x);
    out.push(',');
    write_geojson_number::<FEATURE>(out, y);
    if let Some(z) = z {
        out.push(',');
        write_geojson_number::<FEATURE>(out, z);
    }
    out.push(']');
}

/// Content violations discovered while deserializing (non-finite ordinates,
/// short lines) surface as parse errors: the caller's failure domain is "this
/// serialized input is bad", with the structural rule as the detail.
#[cfg(test)]
pub(crate) fn parse_geojson(value: &Value) -> Result<Shape> {
    parse_geojson_at(value, "$")
}

/// Parse one geometry while retaining its JSON structural path. All Python
/// carriers normalize to `Value` before calling this owner, so text, mappings,
/// and `__geo_interface__` report the same location for the same malformed
/// geometry.
pub(crate) fn parse_geojson_at(value: &Value, path: &str) -> Result<Shape> {
    let path = JsonPath::Root(path);
    parse_mapping_geometry::<false>(value, &path)
}

/// Import one geometry from a Python mapping. A Feature is a single
/// geometry source, not a document to deserialize. Its named CRS still
/// constrains the geometry, even though its attributes are not visited.
pub(crate) fn parse_geo_interface(
    value: &Value,
    policy: LegacyGeoJsonCrsPolicy<'_>,
) -> Result<(Option<Shape>, Option<String>)> {
    let root = JsonPath::Root("$");
    let mut declarations = GeoJsonCrs::new(policy);
    declarations.reconcile_at(value, &root, ParseFormat::GeoInterface)?;
    let (geometry, path) = match value.as_object() {
        Some(object)
            if object
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind.eq_ignore_ascii_case("Feature")) =>
        {
            reject_cross_type_value_members(object, "Feature", ParseFormat::GeoInterface)
                .map_err(|error| error.with_parse_path("$"))?;
            let geometry = object.get("geometry").ok_or_else(|| {
                IoError::parse(
                    ParseFormat::GeoInterface,
                    "Feature requires a geometry member",
                )
                .with_parse_path("$.geometry")
            })?;
            if geometry.is_null() {
                return Ok((None, declarations.adopted));
            }
            (geometry, root.key("geometry"))
        },
        _ => (value, root),
    };
    let shape = parse_mapping_geometry::<true>(geometry, &path)?;
    Ok((Some(shape), declarations.adopted))
}

#[path = "geojson_object.rs"]
mod geojson_object;
#[path = "geojson_stream.rs"]
mod geojson_stream;
// Crate-visible for feature decoding and the shared §7.1 check.
pub(crate) use geojson_object::{
    DefiningMembers, GeoJsonMemberKind, inexact_coordinate, reject_rfc7946_cross_type_members,
    validate_geojson_bbox, validate_geojson_bbox_member, validate_geojson_feature_id,
    validate_geojson_feature_members, validate_geojson_feature_properties,
};
pub(crate) use geojson_stream::{
    parse_geojson_bytes_streaming, parse_geojson_bytes_streaming_with_legacy_crs,
    parse_geojson_str_streaming,
};

fn json_number<const GEO_INTERFACE: bool>(value: &Value, message: &'static str) -> Result<f64> {
    match value {
        Value::Number(number) => geojson_object::coordinate_number_to_f64(
            number,
            mapping_parse_format::<GEO_INTERFACE>(),
        ),
        Value::Null | Value::Bool(_) | Value::String(_) | Value::Array(_) | Value::Object(_) => {
            Err(mapping_error::<GEO_INTERFACE>(message))
        },
    }
}

fn json_is_empty_array(value: &Value) -> bool {
    value.as_array().is_some_and(Vec::is_empty)
}

fn parse_point<const GEO_INTERFACE: bool>(value: &Value, path: &JsonPath<'_>) -> Result<Point> {
    let pair = value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| mapping_error::<GEO_INTERFACE>("coordinate must be an array"))
        .map_err(|error| error.with_parse_path(&path.render()))?;
    let Some([raw_x, raw_y]) = pair.first_chunk::<2>() else {
        return Err(
            mapping_error::<GEO_INTERFACE>("coordinate requires x and y")
                .with_parse_path(&path.render()),
        );
    };
    if pair.len() > 3 {
        return Err(mapping_error::<GEO_INTERFACE>(if GEO_INTERFACE {
            "coordinates support XY or XYZ only; M coordinates are not supported"
        } else {
            "GeoJSON coordinates support XY or XYZ only; M coordinates are not supported"
        })
        .with_parse_path(&path.render()));
    }
    let z = pair
        .get(2)
        .map(|value| {
            json_number::<GEO_INTERFACE>(value, "z coordinate must be numeric")
                .map_err(|error| error.with_parse_path(&path.index(2).render()))
        })
        .transpose()?;
    let x = json_number::<GEO_INTERFACE>(raw_x, "x coordinate must be numeric")
        .map_err(|error| error.with_parse_path(&path.index(0).render()))?;
    let y = json_number::<GEO_INTERFACE>(raw_y, "y coordinate must be numeric")
        .map_err(|error| error.with_parse_path(&path.index(1).render()))?;
    // RFC 7946 §4 fixes GeoJSON coordinates to the WGS84 lon/lat domain: a
    // parsed document claiming a position outside it is malformed, not planar
    // data to trust silently.
    if !GEO_INTERFACE && let Some((label, value)) = geojson_domain_violation(x, y) {
        return Err(IoError::geojson(format!(
            "GeoJSON {label} {value} is outside the WGS84 domain (longitude \
             [-180, 180], latitude [-90, 90])"
        ))
        .with_parse_path(&path.render()));
    }
    Point::new_axes(x, y, ZOrdinate(z), MOrdinate(None))
        .map_err(|error| error.with_parse_path(&path.render()))
}

/// Error text for within-sequence mixed XY/XYZ (and siblings). Shared by the
/// Value decoder so every GeoJSON frontend stays in lockstep.
pub(super) const fn geojson_mixed_axes_message() -> &'static str {
    mixed_axes_message::<false>()
}

const fn mixed_axes_message<const GEO_INTERFACE: bool>() -> &'static str {
    if GEO_INTERFACE {
        "coordinate sequences must be dimensionally uniform; this one mixes XY and XYZ positions"
    } else {
        "GeoJSON coordinate sequences must be dimensionally uniform \
         (every position in one sequence shares the same axes); \
         this one mixes XY and XYZ positions"
    }
}

fn parse_points<const GEO_INTERFACE: bool>(value: &Value, path: &JsonPath<'_>) -> Result<CoordSeq> {
    let positions = value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| mapping_error::<GEO_INTERFACE>("coordinates must be an array"))
        .map_err(|error| error.with_parse_path(&path.render()))?;
    let Some((first, rest)) = positions.split_first() else {
        return Ok(CoordSeq::empty(CoordinateAxes::XY));
    };
    let first = parse_point::<GEO_INTERFACE>(first, &path.index(0))?;
    let axes = CoordinateAxes::from_point(first);
    let mut points = CoordSeqBuilder::with_capacity(axes, positions.len());
    points.push(first);
    for (index, position) in rest.iter().enumerate() {
        let position_path = path.index(index.wrapping_add(1));
        let point = parse_point::<GEO_INTERFACE>(position, &position_path)?;
        // See `geojson_mixed_axes_message`: no NaN-fill promotion — non-finite
        // coordinates are illegal and 0 would invent elevation.
        if CoordinateAxes::from_point(point) != axes {
            return Err(
                mapping_error::<GEO_INTERFACE>(mixed_axes_message::<GEO_INTERFACE>())
                    .with_parse_path(&position_path.render()),
            );
        }
        points.push(point);
    }
    points.finish()
}

fn parse_polygon<const GEO_INTERFACE: bool>(value: &Value, path: &JsonPath<'_>) -> Result<Polygon> {
    let rings = value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| mapping_error::<GEO_INTERFACE>("Polygon coordinates must be an array"))
        .map_err(|error| error.with_parse_path(&path.render()))?;
    let Some((shell, remaining)) = rings.split_first() else {
        return Err(mapping_error::<GEO_INTERFACE>("Polygon requires a shell")
            .with_parse_path(&path.render()));
    };
    let shell = parse_geojson_ring::<GEO_INTERFACE>(shell, &path.index(0))?;
    let mut holes = Vec::with_capacity(remaining.len());
    for (index, ring) in remaining.iter().enumerate() {
        holes.push(parse_geojson_ring::<GEO_INTERFACE>(
            ring,
            &path.index(index.wrapping_add(1)),
        )?);
    }
    let polygon = Polygon::new(shell, holes);
    crate::io::polygon_output_axes_with(&polygon, |index, detail| {
        let detail = if GEO_INTERFACE {
            "Polygon rings must share one coordinate axes layout (XY or XYZ)".into()
        } else {
            detail
        };
        mapping_error::<GEO_INTERFACE>(detail).with_parse_path(&path.index(index).render())
    })?;
    Ok(polygon)
}

fn parse_geojson_ring<const GEO_INTERFACE: bool>(
    value: &Value,
    path: &JsonPath<'_>,
) -> Result<Ring> {
    let points = parse_points::<GEO_INTERFACE>(value, path)?;
    if GEO_INTERFACE {
        return Ring::closed_coordseq(points).map_err(|error| geo_interface_path(error, path));
    }
    let Some(ring) = Ring::from_closed(points) else {
        return Err(mapping_error::<GEO_INTERFACE>(format!(
            "Polygon ring requires at least {} coordinates",
            Ring::MIN_VERTICES_CLOSED
        ))
        .with_parse_path(&path.render()));
    };
    let coords = ring.coords();
    let first = coords.point_at(0);
    let last = coords.point_at(coords.len().wrapping_sub(1));
    // RFC 7946 §3.1.6: first and last position values must be identical on
    // every active ordinate (X/Y/Z/M), not just the planar XY pair.
    if !crate::geometry::same_active_position(first, last) {
        return Err(
            mapping_error::<GEO_INTERFACE>("Polygon ring must be explicitly closed")
                .with_parse_path(&path.render()),
        );
    }
    Ok(ring)
}

fn parse_geojson_multipoint<const GEO_INTERFACE: bool>(
    value: &Value,
    path: &JsonPath<'_>,
) -> Result<MultiPoint> {
    let positions = value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| mapping_error::<GEO_INTERFACE>("MultiPoint coordinates must be an array"))
        .map_err(|error| error.with_parse_path(&path.render()))?;
    let mut axes = None;
    let mut members = Vec::with_capacity(positions.len());
    for (index, position) in positions.iter().enumerate() {
        if json_is_empty_array(position) {
            members.push(MultiMember::Empty);
            continue;
        }
        let point = parse_point::<GEO_INTERFACE>(position, &path.index(index))?;
        let point_axes = CoordinateAxes::from_point(point);
        if *axes.get_or_insert(point_axes) != point_axes {
            return Err(
                mapping_error::<GEO_INTERFACE>(mixed_axes_message::<GEO_INTERFACE>())
                    .with_parse_path(&path.index(index).render()),
            );
        }
        members.push(MultiMember::Value(point));
    }
    MultiPoint::try_new(axes.unwrap_or(CoordinateAxes::XY), members)
}

fn parse_geojson_multilinestring<const GEO_INTERFACE: bool>(
    value: &Value,
    path: &JsonPath<'_>,
) -> Result<MultiLineString> {
    let lines = value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| {
            mapping_error::<GEO_INTERFACE>("MultiLineString coordinates must be an array")
        })
        .map_err(|error| error.with_parse_path(&path.render()))?;
    let mut axes = None;
    let mut members = Vec::with_capacity(lines.len());
    for (index, line) in lines.iter().enumerate() {
        let line_path = path.index(index);
        let points = parse_points::<GEO_INTERFACE>(line, &line_path)?;
        if points.is_empty() {
            members.push(MultiMember::Empty);
            continue;
        }
        let line_axes = points.axes();
        if *axes.get_or_insert(line_axes) != line_axes {
            return Err(
                mapping_error::<GEO_INTERFACE>(mixed_axes_message::<GEO_INTERFACE>())
                    .with_parse_path(&line_path.render()),
            );
        }
        members.push(MultiMember::Value(LineSeq::try_new(points).map_err(
            |error| {
                if GEO_INTERFACE {
                    geo_interface_path(error, &line_path)
                } else {
                    error.with_parse_path(&line_path.render())
                }
            },
        )?));
    }
    MultiLineString::try_new(axes.unwrap_or(CoordinateAxes::XY), members)
}

fn parse_geojson_multipolygon<const GEO_INTERFACE: bool>(
    value: &Value,
    path: &JsonPath<'_>,
) -> Result<MultiPolygon> {
    let polygons = value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| mapping_error::<GEO_INTERFACE>("MultiPolygon coordinates must be an array"))
        .map_err(|error| error.with_parse_path(&path.render()))?;
    let mut axes = None;
    let mut members = Vec::with_capacity(polygons.len());
    for (index, polygon) in polygons.iter().enumerate() {
        let polygon_path = path.index(index);
        if json_is_empty_array(polygon) {
            members.push(MultiMember::Empty);
            continue;
        }
        let polygon = parse_polygon::<GEO_INTERFACE>(polygon, &polygon_path)?;
        let polygon_axes = polygon.axes();
        if *axes.get_or_insert(polygon_axes) != polygon_axes {
            return Err(
                mapping_error::<GEO_INTERFACE>(mixed_axes_message::<GEO_INTERFACE>())
                    .with_parse_path(&polygon_path.render()),
            );
        }
        members.push(MultiMember::Value(polygon));
    }
    MultiPolygon::try_new(axes.unwrap_or(CoordinateAxes::XY), members)
}

/// Policy for reconciling nested legacy GeoJSON ``crs`` declarations against
/// the caller's ``crs=``.
///
/// A literal mapping can supply the frame when the caller supplied none.
/// GeoJSON or an explicit Space fixes the target, including an explicit
/// unreferenced frame. All declarations must agree with the resulting frame.
#[derive(Clone, Copy, Debug)]
pub(crate) enum LegacyGeoJsonCrsPolicy<'a> {
    Adopt,
    Fixed(Option<&'a str>),
}

pub(crate) struct GeoJsonCrs<'a> {
    policy: LegacyGeoJsonCrsPolicy<'a>,
    adopted: Option<String>,
}

impl<'a> GeoJsonCrs<'a> {
    pub(crate) const fn new(policy: LegacyGeoJsonCrsPolicy<'a>) -> Self {
        Self {
            policy,
            adopted: None,
        }
    }

    pub(crate) fn reconcile_declaration(&mut self, legacy: &Value) -> Result<()> {
        self.reconcile(legacy, ParseFormat::GeoJson)
    }

    fn reconcile(&mut self, legacy: &Value, format: ParseFormat) -> Result<()> {
        let member = if format == ParseFormat::GeoInterface {
            "crs member"
        } else {
            "legacy GeoJSON CRS member"
        };
        let target = match self.policy {
            LegacyGeoJsonCrsPolicy::Fixed(None) => {
                return Err(IoError::parse(
                    format,
                    format!("{member} conflicts with crs=None"),
                ));
            },
            LegacyGeoJsonCrsPolicy::Fixed(target) => target,
            LegacyGeoJsonCrsPolicy::Adopt => self.adopted.as_deref(),
        };
        let declared = parse_legacy_geojson_crs(legacy)?
            .ok_or_else(|| IoError::parse(format, format!("{member} is not supported")))?;
        if let Some(target) = target {
            if !frame::crs_labels_operationally_equal(&declared, target)? {
                return Err(IoError::parse(
                    format,
                    format!("{member} ({declared}) conflicts with crs={target}"),
                ));
            }
        } else {
            self.adopted = Some(declared);
        }
        Ok(())
    }

    pub(crate) fn reconcile_tree(&mut self, value: &Value) -> Result<()> {
        self.reconcile_at(value, &JsonPath::Root("$"), ParseFormat::GeoJson)
    }

    fn reconcile_at(
        &mut self,
        value: &Value,
        path: &JsonPath<'_>,
        format: ParseFormat,
    ) -> Result<()> {
        let Some(object) = value.as_object() else {
            return Ok(());
        };
        if let Some(legacy) = object.get("crs") {
            self.reconcile(legacy, format).map_err(|error| {
                if format == ParseFormat::GeoInterface {
                    error.with_parse_path(&path.key("crs").render())
                } else {
                    error
                }
            })?;
        }
        let Some(kind) = object.get("type").and_then(Value::as_str) else {
            return Ok(());
        };
        let kind = if format == ParseFormat::GeoInterface {
            interface_kind(kind)
        } else {
            kind
        };
        match kind {
            "Feature" => {
                if let Some(geometry) = object.get("geometry") {
                    self.reconcile_at(geometry, &path.key("geometry"), format)?;
                }
            },
            "FeatureCollection" | "GeometryCollection" => {
                let key = if kind == "FeatureCollection" {
                    "features"
                } else {
                    "geometries"
                };
                if let Some(children) = object.get(key).and_then(Value::as_array) {
                    let children_path = path.key(key);
                    for (index, child) in children.iter().enumerate() {
                        self.reconcile_at(child, &children_path.index(index), format)?;
                    }
                }
            },
            _ => {},
        }
        Ok(())
    }

    pub(crate) fn into_crs(self) -> Option<String> {
        match self.policy {
            LegacyGeoJsonCrsPolicy::Adopt => self.adopted,
            LegacyGeoJsonCrsPolicy::Fixed(target) => target.map(str::to_owned),
        }
    }
}

/// Parse a pre-RFC-7946 ``crs`` member to a normalized CRS definition.
pub(crate) fn parse_legacy_geojson_crs(value: &Value) -> Result<Option<String>> {
    let Some(object) = value.as_object() else {
        return Ok(None);
    };
    if object.get("type").and_then(Value::as_str) != Some("name") {
        return Ok(None);
    }
    let Some(name) = object
        .get("properties")
        .and_then(|properties| properties.get("name"))
        .and_then(Value::as_str)
    else {
        return Ok(None);
    };
    let authority = match name {
        "urn:ogc:def:crs:OGC:1.3:CRS84" | "OGC:CRS84" => "OGC:CRS84",
        "urn:ogc:def:crs:EPSG::4326" => "EPSG:4326",
        other => other,
    };
    Ok(Some(crs::definition(authority)?.to_string()))
}

/// Apply RFC 7946 §7.1 exclusions for a JSON object Value (dict/bytes path).
pub(crate) fn reject_rfc7946_value_object(object: &serde_json::Map<String, Value>) -> Result<()> {
    let geometry_type = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| IoError::geojson("GeoJSON geometry requires a type"))?;
    reject_cross_type_value_members(object, geometry_type, ParseFormat::GeoJson)
}

fn reject_cross_type_value_members(
    object: &serde_json::Map<String, Value>,
    geometry_type: &str,
    format: ParseFormat,
) -> Result<()> {
    let mut members = DefiningMembers::default();
    if object.contains_key("coordinates") {
        members.set(DefiningMembers::COORDINATES);
    }
    if object.contains_key("geometries") {
        members.set(DefiningMembers::GEOMETRIES);
    }
    if object.contains_key("geometry") {
        members.set(DefiningMembers::GEOMETRY);
    }
    if object.contains_key("properties") {
        members.set(DefiningMembers::PROPERTIES);
    }
    if object.contains_key("features") {
        members.set(DefiningMembers::FEATURES);
    }
    geojson_object::reject_cross_type_members(geometry_type, members, format)
}

/// A geometry member's position. Successful parses retain only this borrowed
/// stack; the user-facing string is materialized when an error needs it.
pub(crate) enum JsonPath<'a> {
    Root(&'a str),
    Key { parent: &'a Self, key: &'static str },
    Index { parent: &'a Self, index: usize },
}

impl JsonPath<'_> {
    pub(crate) const fn key(&self, key: &'static str) -> JsonPath<'_> {
        JsonPath::Key { parent: self, key }
    }

    pub(crate) const fn index(&self, index: usize) -> JsonPath<'_> {
        JsonPath::Index {
            parent: self,
            index,
        }
    }

    pub(crate) fn render(&self) -> String {
        let mut rendered = String::with_capacity(self.rendered_len());
        self.write_to(&mut rendered);
        rendered
    }

    fn rendered_len(&self) -> usize {
        match self {
            Self::Root(path) => path.len(),
            Self::Key { parent, key } => parent
                .rendered_len()
                .wrapping_add(1)
                .wrapping_add(key.len()),
            Self::Index { parent, index } => parent
                .rendered_len()
                .wrapping_add(3)
                .wrapping_add(index.checked_ilog10().unwrap_or(0) as usize),
        }
    }

    fn write_to(&self, rendered: &mut String) {
        match self {
            Self::Root(path) => rendered.push_str(path),
            Self::Key { parent, key } => {
                parent.write_to(rendered);
                rendered.push('.');
                rendered.push_str(key);
            },
            Self::Index { parent, index } => {
                parent.write_to(rendered);
                write!(rendered, "[{index}]").expect("writing to String cannot fail");
            },
        }
    }
}

/// Keep the diagnostics tied to the input, not the intermediate `Value`.
const fn mapping_parse_format<const GEO_INTERFACE: bool>() -> ParseFormat {
    if GEO_INTERFACE {
        ParseFormat::GeoInterface
    } else {
        ParseFormat::GeoJson
    }
}

fn mapping_error<const GEO_INTERFACE: bool>(detail: impl Into<Box<str>>) -> crate::error::Error {
    IoError::parse(mapping_parse_format::<GEO_INTERFACE>(), detail)
}

/// Geometry-slot `Value` decoder: Geometry objects only (RFC 7946 §3.1).
/// A Feature or FeatureCollection in a geometry slot is always an error —
/// top-level Feature unwrap lives in document/context decoders, not here.
fn parse_mapping_geometry<const GEO_INTERFACE: bool>(
    value: &Value,
    path: &JsonPath<'_>,
) -> Result<Shape> {
    parse_mapping_geometry_at::<GEO_INTERFACE>(value, path, 0)
        .map_err(|error| parse_content(mapping_parse_format::<GEO_INTERFACE>(), error))
        .map_err(|error| error.with_parse_path(&path.render()))
}

// Only the opt-in Python interface projects geometry errors at their precise
// path before the shared boundary converts Geometry errors to ParseError.
fn geo_interface_path(error: crate::error::Error, path: &JsonPath<'_>) -> crate::error::Error {
    use crate::error::ErrorKind;
    if matches!(error.kind(), ErrorKind::Io(error) if error.path().is_some()) {
        return error;
    }
    parse_content(ParseFormat::GeoInterface, error).with_parse_path(&path.render())
}

fn parse_mapping_geometry_at<const GEO_INTERFACE: bool>(
    value: &Value,
    path: &JsonPath<'_>,
    depth: usize,
) -> Result<Shape> {
    let parsed = parse_mapping_geometry_impl::<GEO_INTERFACE>(value, path, depth);
    if GEO_INTERFACE {
        parsed.map_err(|error| geo_interface_path(error, path))
    } else {
        parsed
    }
}

fn interface_kind(geometry_type: &str) -> &str {
    // Canonicalize only the type token, with no allocation or changes to
    // keys or coordinate values. The wire reader still compares exactly.
    [
        "Point",
        "MultiPoint",
        "LineString",
        "MultiLineString",
        "Polygon",
        "MultiPolygon",
        "GeometryCollection",
        "Feature",
        "FeatureCollection",
    ]
    .into_iter()
    .find(|kind| kind.eq_ignore_ascii_case(geometry_type))
    .unwrap_or(geometry_type)
}

fn parse_mapping_geometry_impl<const GEO_INTERFACE: bool>(
    value: &Value,
    path: &JsonPath<'_>,
    depth: usize,
) -> Result<Shape> {
    let geometry_prefix = if GEO_INTERFACE { "" } else { "GeoJSON " };
    if depth > crate::io::MAX_NESTING {
        return Err(mapping_error::<GEO_INTERFACE>(format!(
            "{geometry_prefix}geometry nesting exceeds the limit of {}",
            crate::io::MAX_NESTING
        )));
    }
    let object = value.as_object().ok_or_else(|| {
        mapping_error::<GEO_INTERFACE>(if GEO_INTERFACE {
            "geometry must be a mapping"
        } else {
            "GeoJSON geometry must be an object"
        })
    })?;
    if !GEO_INTERFACE {
        reject_rfc7946_value_object(object)?;
        validate_geojson_bbox_member(object)?;
    }
    let geometry_type = object.get("type").and_then(Value::as_str).ok_or_else(|| {
        mapping_error::<GEO_INTERFACE>(if GEO_INTERFACE {
            "geometry requires a type"
        } else {
            "GeoJSON geometry requires a type"
        })
    })?;
    let geometry_type = if GEO_INTERFACE {
        let canonical = interface_kind(geometry_type);
        if matches!(canonical, "Feature" | "FeatureCollection") {
            return Err(mapping_error::<GEO_INTERFACE>(
                "expected one geometry, not a Feature or FeatureCollection in this position",
            ));
        }
        reject_cross_type_value_members(object, canonical, ParseFormat::GeoInterface)?;
        canonical
    } else {
        geometry_type
    };
    if geometry_type == "Feature" {
        return Err(IoError::geojson(
            "GeoJSON geometry must be a Geometry object, not a Feature",
        ));
    }
    if geometry_type == "FeatureCollection" {
        return Err(IoError::geojson(
            "GeoJSON FeatureCollection is a feature set, not one geometry; \
            use from_geojson to obtain Features",
        ));
    }
    let coordinates_path = path.key("coordinates");
    let coordinates = || {
        object.get("coordinates").ok_or_else(|| {
            mapping_error::<GEO_INTERFACE>(if GEO_INTERFACE {
                "geometry requires coordinates"
            } else {
                "GeoJSON geometry requires coordinates"
            })
            .with_parse_path(&coordinates_path.render())
        })
    };
    match geometry_type {
        "GeometryCollection" => {
            let geometries_path = path.key("geometries");
            let geometries = object
                .get("geometries")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    mapping_error::<GEO_INTERFACE>("GeometryCollection requires geometries")
                        .with_parse_path(&geometries_path.render())
                })?;
            let mut parsed = Vec::with_capacity(geometries.len());
            for (index, geometry) in geometries.iter().enumerate() {
                parsed.push(parse_mapping_geometry_at::<GEO_INTERFACE>(
                    geometry,
                    &geometries_path.index(index),
                    depth.wrapping_add(1),
                )?);
            }
            Ok(Shape::geometry_collection(parsed)?)
        },
        "Point" => {
            let coords = coordinates()?;
            if coords.as_array().is_some_and(Vec::is_empty) {
                Ok(Shape::empty_point())
            } else {
                Ok(Shape::Point(parse_point::<GEO_INTERFACE>(
                    coords,
                    &coordinates_path,
                )?))
            }
        },
        "MultiPoint" => {
            let coords = coordinates()?;
            if coords.as_array().is_some_and(Vec::is_empty) {
                Ok(Shape::typed_empty(
                    GeometryKind::MultiPoint,
                    CoordinateAxes::XY,
                ))
            } else {
                Ok(Shape::MultiPoint(
                    parse_geojson_multipoint::<GEO_INTERFACE>(coords, &coordinates_path)?,
                ))
            }
        },
        "LineString" => {
            let points = parse_points::<GEO_INTERFACE>(coordinates()?, &coordinates_path)?;
            if points.is_empty() {
                Ok(Shape::typed_empty(GeometryKind::LineString, points.axes()))
            } else {
                Ok(Shape::LineString(LineSeq::try_new(points).map_err(
                    |error| {
                        if GEO_INTERFACE {
                            geo_interface_path(error, &coordinates_path)
                        } else {
                            error.with_parse_path(&coordinates_path.render())
                        }
                    },
                )?))
            }
        },
        "MultiLineString" => {
            let coords = coordinates()?;
            if coords.as_array().is_some_and(Vec::is_empty) {
                Ok(Shape::typed_empty(
                    GeometryKind::MultiLineString,
                    CoordinateAxes::XY,
                ))
            } else {
                Ok(Shape::MultiLineString(
                    parse_geojson_multilinestring::<GEO_INTERFACE>(coords, &coordinates_path)
                        .map_err(|error| error.with_parse_path(&coordinates_path.render()))?,
                ))
            }
        },
        "Polygon" => {
            let coords = coordinates()?;
            if coords.as_array().is_some_and(Vec::is_empty) {
                Ok(Shape::empty_polygon())
            } else {
                Ok(Shape::Polygon(parse_polygon::<GEO_INTERFACE>(
                    coords,
                    &coordinates_path,
                )?))
            }
        },
        "MultiPolygon" => {
            let coords = coordinates()?;
            if coords.as_array().is_some_and(Vec::is_empty) {
                Ok(Shape::typed_empty(
                    GeometryKind::MultiPolygon,
                    CoordinateAxes::XY,
                ))
            } else {
                Ok(Shape::MultiPolygon(
                    parse_geojson_multipolygon::<GEO_INTERFACE>(coords, &coordinates_path)
                        .map_err(|error| error.with_parse_path(&coordinates_path.render()))?,
                ))
            }
        },
        value => Err(mapping_error::<GEO_INTERFACE>(format!(
            "unsupported {geometry_prefix}geometry type {value:?}"
        ))),
    }
}

#[cfg(test)]
#[path = "geojson_tests.rs"]
mod conformance_tests;
