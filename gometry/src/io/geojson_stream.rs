//! Zero-DOM streaming GeoJSON geometry decoder using `serde::DeserializeSeed`.
//!
//! Coordinates stream straight into [`CoordSeqBuilder`] without materializing a
//! `serde_json::Value` tree, nesting depth is tracked inside visitors (no
//! full-document pre-scan), and non-finite JSON tokens (`NaN`/`Infinity`) are
//! classified only on the parse-error cold path.

use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;

use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use serde_json::value::RawValue;

use super::geojson_object::{i64_to_exact_f64, u64_to_exact_f64};
use super::{
    DefiningMembers, GeoJsonCrs, JsonPath, geojson_domain_violation, geojson_mixed_axes_message,
    reject_rfc7946_cross_type_members,
};
use crate::geometry::{
    CoordSeq, CoordSeqBuilder, CoordinateAxes, GeometryKind, LineSeq, MOrdinate, MultiLineString,
    MultiMember, MultiPoint, MultiPolygon, Point, Polygon, Ring, Shape, ZOrdinate,
};
use crate::io::{IoError, ParseFormat, Result, parse_content};

const MAX_JSON_NESTING: usize = crate::geometry::MAX_NESTING * 2 + 16;

/// Stream-parse a GeoJSON Geometry JSON string directly into a [`Shape`]
/// without allocating a `serde_json::Value` DOM tree or pre-scanning the input.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "exposed as a pub(crate) streaming entrypoint for Wave 2 py/geometry_io wiring"
    )
)]
pub(crate) fn parse_geojson_str_streaming(text: &str, path: &str) -> Result<Shape> {
    parse_geojson_bytes_streaming(text.as_bytes(), path)
}

/// Stream-parse a GeoJSON Geometry JSON byte slice directly into a [`Shape`]
/// without allocating a `serde_json::Value` DOM tree or pre-scanning the input.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "exposed as a pub(crate) streaming entrypoint for Wave 2 py/geometry_io wiring"
    )
)]
pub(crate) fn parse_geojson_bytes_streaming(bytes: &[u8], path: &str) -> Result<Shape> {
    parse_geojson_bytes_streaming_inner(bytes, path, None)
}

/// Stream-parse a GeoJSON Geometry JSON byte slice while reconciling any
/// embedded legacy `"crs"` members against `crs_tracker`.
pub(crate) fn parse_geojson_bytes_streaming_with_legacy_crs(
    bytes: &[u8],
    path: &str,
    crs_tracker: &mut GeoJsonCrs<'_>,
) -> Result<Shape> {
    parse_geojson_bytes_streaming_inner(bytes, path, Some(crs_tracker))
}

fn parse_geojson_bytes_streaming_inner(
    bytes: &[u8],
    path: &str,
    crs_tracker: Option<&mut GeoJsonCrs<'_>>,
) -> Result<Shape> {
    let mut state = StreamState {
        input: bytes,
        nesting_checked: false,
        error: None,
        syntax_error: None,
        crs_tracker,
    };
    let root_path = JsonPath::Root(path);
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    deserializer.disable_recursion_limit();
    let result = GeometrySeed {
        state: &mut state,
        path: &root_path,
        geometry_depth: 0,
        json_depth: 0,
    }
    .deserialize(&mut deserializer);

    match result {
        Ok(shape) => {
            if let Err(error) = deserializer.end() {
                return Err(classify_serde_json_error(bytes, &error));
            }
            Ok(shape)
        },
        Err(error) => {
            if let Some(syntax_error) = state.syntax_error.take() {
                return Err(syntax_error);
            }
            Err(state.error.take().map_or_else(
                || classify_serde_json_error(bytes, &error),
                |domain_error| {
                    parse_content(ParseFormat::GeoJson, domain_error).with_parse_path(path)
                },
            ))
        },
    }
}

struct StreamState<'input, 't, 'crs> {
    input: &'input [u8],
    nesting_checked: bool,
    error: Option<crate::error::Error>,
    syntax_error: Option<crate::error::Error>,
    crs_tracker: Option<&'t mut GeoJsonCrs<'crs>>,
}

impl StreamState<'_, '_, '_> {
    fn fail<E: de::Error>(&mut self, error: crate::error::Error) -> E {
        self.error.get_or_insert(error);
        E::custom("geojson")
    }

    fn fail_syntax<E: de::Error>(&mut self, error: crate::error::Error) -> E {
        self.syntax_error.get_or_insert(error);
        E::custom("geojson")
    }

    fn check_json_depth<E: de::Error>(&mut self, depth: usize) -> std::result::Result<(), E> {
        if depth > MAX_JSON_NESTING {
            Err(self.fail(IoError::geojson(format!(
                "GeoJSON JSON nesting exceeds the structural limit of {MAX_JSON_NESTING}"
            ))))
        } else {
            Ok(())
        }
    }

    /// Cold-path nesting guard invoked only when out-of-order `"coordinates"` /
    /// `"geometries"` or legacy `"crs"` requires `serde_json` to parse a raw or
    /// dynamic value with recursion limit disabled.
    fn ensure_nesting_checked<E: de::Error>(&mut self) -> std::result::Result<(), E> {
        if self.nesting_checked {
            return Ok(());
        }
        self.nesting_checked = true;
        let mut depth = 0_usize;
        let mut escaped = false;
        let mut in_string = false;
        for &byte in self.input {
            if in_string {
                if escaped {
                    escaped = false;
                } else if byte == b'\\' {
                    escaped = true;
                } else if byte == b'"' {
                    in_string = false;
                }
                continue;
            }
            match byte {
                b'"' => in_string = true,
                b'{' | b'[' => {
                    depth = depth.wrapping_add(1);
                    if depth > MAX_JSON_NESTING {
                        return Err(self.fail(IoError::geojson(format!(
                            "GeoJSON JSON nesting exceeds the structural limit of {MAX_JSON_NESTING}"
                        ))));
                    }
                },
                b'}' | b']' => depth = depth.saturating_sub(1),
                _ => {},
            }
        }
        Ok(())
    }
}

fn classify_serde_json_error(bytes: &[u8], error: &serde_json::Error) -> crate::error::Error {
    if let Some(offset) = line_column_to_offset(bytes, error.line(), error.column())
        && (is_non_finite_token_near(bytes, offset)
            || is_non_finite_token_near(bytes, offset.saturating_sub(1)))
    {
        return IoError::geojson("JSON number must be finite");
    }
    let detail = error.to_string();
    if detail.starts_with("number out of range at line ") {
        IoError::geojson("JSON number is outside the supported range")
    } else {
        IoError::geojson(detail)
    }
}

fn line_column_to_offset(bytes: &[u8], line: usize, column: usize) -> Option<usize> {
    if line == 0 {
        return None;
    }
    let mut current_line = 1_usize;
    let mut line_start = 0_usize;
    if line > 1 {
        for (index, &byte) in bytes.iter().enumerate() {
            if byte == b'\n' {
                current_line = current_line.wrapping_add(1);
                if current_line == line {
                    line_start = index.wrapping_add(1);
                    break;
                }
            }
        }
        if current_line != line {
            return None;
        }
    }
    let col_offset = column.saturating_sub(1);
    Some(line_start.saturating_add(col_offset).min(bytes.len()))
}

fn is_non_finite_token_near(bytes: &[u8], index: usize) -> bool {
    let Some(remaining) = bytes.get(index..) else {
        return false;
    };
    let at_value_boundary = index == 0
        || bytes
            .get(index.wrapping_sub(1))
            .is_some_and(|byte| byte.is_ascii_whitespace() || matches!(byte, b'[' | b',' | b':'));
    if !at_value_boundary {
        return false;
    }
    let token_len = if remaining.starts_with(b"-Infinity") {
        b"-Infinity".len()
    } else if remaining.starts_with(b"Infinity") {
        b"Infinity".len()
    } else if remaining.starts_with(b"NaN") {
        b"NaN".len()
    } else {
        return false;
    };
    bytes
        .get(index.wrapping_add(token_len))
        .is_none_or(|byte| byte.is_ascii_whitespace() || matches!(byte, b',' | b']' | b'}'))
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum GeometryType {
    Point,
    MultiPoint,
    LineString,
    MultiLineString,
    Polygon,
    MultiPolygon,
    GeometryCollection,
}

impl GeometryType {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "Point" => Some(Self::Point),
            "MultiPoint" => Some(Self::MultiPoint),
            "LineString" => Some(Self::LineString),
            "MultiLineString" => Some(Self::MultiLineString),
            "Polygon" => Some(Self::Polygon),
            "MultiPolygon" => Some(Self::MultiPolygon),
            "GeometryCollection" => Some(Self::GeometryCollection),
            _ => None,
        }
    }
}

struct GeometrySeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    geometry_depth: usize,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for GeometrySeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn deserialize<D>(self, deserializer: D) -> std::result::Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        if self.geometry_depth > crate::io::MAX_NESTING {
            return Err(self.state.fail(
                IoError::geojson(format!(
                    "GeoJSON geometry nesting exceeds the limit of {}",
                    crate::io::MAX_NESTING
                ))
                .with_parse_path(&self.path.render()),
            ));
        }
        let next_json_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<D::Error>(next_json_depth)?;
        deserializer.deserialize_any(GeometryVisitor {
            state: &mut *self.state,
            path: self.path,
            geometry_depth: self.geometry_depth,
            json_depth: next_json_depth,
        })
    }
}

struct GeometryVisitor<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    geometry_depth: usize,
    json_depth: usize,
}

impl<'de> Visitor<'de> for GeometryVisitor<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON geometry object")
    }

    fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut type_str: Option<String> = None;
        let mut members = DefiningMembers::default();
        let mut parsed_shape: Option<Shape> = None;
        let mut deferred_coordinates: Option<&'de RawValue> = None;
        let mut deferred_geometries: Option<&'de RawValue> = None;

        let coordinates_path = self.path.key("coordinates");
        let geometries_path = self.path.key("geometries");

        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            match key.as_ref() {
                "type" => {
                    let value = map.next_value_seed(OptionalStringSeed {
                        state: &mut *self.state,
                        json_depth: self.json_depth,
                    })?;
                    type_str = value;
                },
                "coordinates" => {
                    members.set(DefiningMembers::COORDINATES);
                    deferred_coordinates = None;
                    parsed_shape = None;
                    match type_str.as_deref().and_then(GeometryType::parse) {
                        Some(GeometryType::GeometryCollection) => {
                            // Cross-type violation will be reported by §7.1 check;
                            // still validate JSON syntax/depth of the value.
                            map.next_value_seed(SkipJsonSeed {
                                state: &mut *self.state,
                                json_depth: self.json_depth,
                            })?;
                        },
                        Some(kind) => {
                            let shape = map.next_value_seed(CoordinatesForTypeSeed {
                                kind,
                                state: &mut *self.state,
                                path: &coordinates_path,
                                json_depth: self.json_depth,
                            })?;
                            parsed_shape = Some(shape);
                        },
                        None => {
                            if type_str.is_some() {
                                // Type is known but invalid/Feature/FeatureCollection;
                                // skip value syntax and let §7.1/type check report.
                                map.next_value_seed(SkipJsonSeed {
                                    state: &mut *self.state,
                                    json_depth: self.json_depth,
                                })?;
                            } else {
                                // `coordinates` appeared before `type`: ensure nesting
                                // guard once, then capture raw slice zero-copy.
                                self.state.ensure_nesting_checked::<A::Error>()?;
                                let raw: &'de RawValue = map.next_value()?;
                                deferred_coordinates = Some(raw);
                            }
                        },
                    }
                },
                "geometries" => {
                    members.set(DefiningMembers::GEOMETRIES);
                    deferred_geometries = None;
                    parsed_shape = None;
                    match type_str.as_deref().and_then(GeometryType::parse) {
                        Some(GeometryType::GeometryCollection) => {
                            let shape = map.next_value_seed(GeometryCollectionSeed {
                                state: &mut *self.state,
                                path: &geometries_path,
                                geometry_depth: self.geometry_depth,
                                json_depth: self.json_depth,
                            })?;
                            parsed_shape = Some(shape);
                        },
                        Some(_) => {
                            map.next_value_seed(SkipJsonSeed {
                                state: &mut *self.state,
                                json_depth: self.json_depth,
                            })?;
                        },
                        None => {
                            if type_str.is_some() {
                                map.next_value_seed(SkipJsonSeed {
                                    state: &mut *self.state,
                                    json_depth: self.json_depth,
                                })?;
                            } else {
                                self.state.ensure_nesting_checked::<A::Error>()?;
                                let raw: &'de RawValue = map.next_value()?;
                                deferred_geometries = Some(raw);
                            }
                        },
                    }
                },
                "geometry" => {
                    members.set(DefiningMembers::GEOMETRY);
                    map.next_value_seed(SkipJsonSeed {
                        state: &mut *self.state,
                        json_depth: self.json_depth,
                    })?;
                },
                "properties" => {
                    members.set(DefiningMembers::PROPERTIES);
                    map.next_value_seed(SkipJsonSeed {
                        state: &mut *self.state,
                        json_depth: self.json_depth,
                    })?;
                },
                "features" => {
                    members.set(DefiningMembers::FEATURES);
                    map.next_value_seed(SkipJsonSeed {
                        state: &mut *self.state,
                        json_depth: self.json_depth,
                    })?;
                },
                "bbox" => {
                    map.next_value_seed(BboxSeed {
                        state: &mut *self.state,
                        json_depth: self.json_depth,
                    })?;
                },
                "crs" if self.state.crs_tracker.is_some() => {
                    self.state.ensure_nesting_checked::<A::Error>()?;
                    let legacy: Value = map.next_value()?;
                    if let Some(tracker) = self.state.crs_tracker.as_mut()
                        && let Err(error) = tracker.reconcile_declaration(&legacy)
                    {
                        return Err(self.state.fail(error));
                    }
                },
                _ => {
                    map.next_value_seed(SkipJsonSeed {
                        state: &mut *self.state,
                        json_depth: self.json_depth,
                    })?;
                },
            }
        }

        let Some(geometry_type) = type_str.as_deref() else {
            return Err(self.state.fail(
                IoError::geojson("GeoJSON geometry requires a type")
                    .with_parse_path(&self.path.render()),
            ));
        };
        if let Err(error) = reject_rfc7946_cross_type_members(geometry_type, members) {
            return Err(self.state.fail(error.with_parse_path(&self.path.render())));
        }
        if geometry_type == "Feature" {
            return Err(self.state.fail(
                IoError::geojson("GeoJSON geometry must be a Geometry object, not a Feature")
                    .with_parse_path(&self.path.render()),
            ));
        }
        if geometry_type == "FeatureCollection" {
            return Err(self.state.fail(
                IoError::geojson(
                    "GeoJSON FeatureCollection is a feature set, not one geometry; \
                     use from_geojson to obtain Features",
                )
                .with_parse_path(&self.path.render()),
            ));
        }
        let Some(kind) = GeometryType::parse(geometry_type) else {
            return Err(self.state.fail(
                IoError::geojson(format!(
                    "unsupported GeoJSON geometry type {geometry_type:?}"
                ))
                .with_parse_path(&self.path.render()),
            ));
        };
        if let Some(shape) = parsed_shape {
            return Ok(shape);
        }

        match kind {
            GeometryType::GeometryCollection => {
                let Some(raw) = deferred_geometries else {
                    return Err(self.state.fail(
                        IoError::geojson("GeometryCollection requires geometries")
                            .with_parse_path(&geometries_path.render()),
                    ));
                };
                let raw_bytes = raw.get().as_bytes();
                let mut sub = serde_json::Deserializer::from_slice(raw_bytes);
                sub.disable_recursion_limit();
                let result = GeometryCollectionSeed {
                    state: &mut *self.state,
                    path: &geometries_path,
                    geometry_depth: self.geometry_depth,
                    json_depth: self.json_depth,
                }
                .deserialize(&mut sub);
                match result {
                    Ok(shape) => Ok(shape),
                    Err(err) => {
                        if let Some(domain_err) = self.state.error.take() {
                            Err(self.state.fail(domain_err))
                        } else if let Some(syntax_err) = self.state.syntax_error.take() {
                            Err(self.state.fail_syntax(syntax_err))
                        } else {
                            Err(self
                                .state
                                .fail_syntax(classify_serde_json_error(raw_bytes, &err)))
                        }
                    },
                }
            },
            other @ (GeometryType::Point
            | GeometryType::MultiPoint
            | GeometryType::LineString
            | GeometryType::MultiLineString
            | GeometryType::Polygon
            | GeometryType::MultiPolygon) => {
                let Some(raw) = deferred_coordinates else {
                    return Err(self.state.fail(
                        IoError::geojson("GeoJSON geometry requires coordinates")
                            .with_parse_path(&coordinates_path.render()),
                    ));
                };
                let raw_bytes = raw.get().as_bytes();
                let mut sub = serde_json::Deserializer::from_slice(raw_bytes);
                sub.disable_recursion_limit();
                let result = CoordinatesForTypeSeed {
                    kind: other,
                    state: &mut *self.state,
                    path: &coordinates_path,
                    json_depth: self.json_depth,
                }
                .deserialize(&mut sub);
                match result {
                    Ok(shape) => Ok(shape),
                    Err(err) => {
                        if let Some(domain_err) = self.state.error.take() {
                            Err(self.state.fail(domain_err))
                        } else if let Some(syntax_err) = self.state.syntax_error.take() {
                            Err(self.state.fail_syntax(syntax_err))
                        } else {
                            Err(self
                                .state
                                .fail_syntax(classify_serde_json_error(raw_bytes, &err)))
                        }
                    },
                }
            },
        }
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("GeoJSON geometry must be an object")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("GeoJSON geometry must be an object")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("GeoJSON geometry must be an object")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("GeoJSON geometry must be an object")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("GeoJSON geometry must be an object")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("GeoJSON geometry must be an object")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_seq<A: SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        while seq
            .next_element_seed(SkipJsonSeed {
                state: &mut *self.state,
                json_depth: self.json_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(
            IoError::geojson("GeoJSON geometry must be an object")
                .with_parse_path(&self.path.render()),
        ))
    }
}

/// Captures `"type"` if it is a JSON string, or skips non-string JSON values
/// so `"GeoJSON geometry requires a type"` is raised cleanly.
struct OptionalStringSeed<'s, 'input, 't, 'crs> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for OptionalStringSeed<'_, '_, '_, '_> {
    type Value = Option<String>;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for OptionalStringSeed<'_, '_, '_, '_> {
    type Value = Option<String>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON type value")
    }

    fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Self::Value, E> {
        Ok(Some(value.to_owned()))
    }
    fn visit_string<E: de::Error>(self, value: String) -> std::result::Result<Self::Value, E> {
        Ok(Some(value))
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_seq<A: SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while seq
            .next_element_seed(SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Ok(None)
    }
    fn visit_map<A: MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Ok(None)
    }
}

/// Validates and skips an arbitrary JSON value while enforcing `MAX_JSON_NESTING`.
struct SkipJsonSeed<'s, 'input, 't, 'crs> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for SkipJsonSeed<'_, '_, '_, '_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for SkipJsonSeed<'_, '_, '_, '_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("any valid JSON value")
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> std::result::Result<(), E> {
        if value.is_finite() {
            Ok(())
        } else {
            Err(self
                .state
                .fail(IoError::geojson("JSON number must be finite")))
        }
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while seq
            .next_element_seed(SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Ok(())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Ok(())
    }
}

/// Validates RFC 7946 §5 `"bbox"`: array of 4 or 6 exact finite JSON numbers.
struct BboxSeed<'s, 'input, 't, 'crs> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for BboxSeed<'_, '_, '_, '_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for BboxSeed<'_, '_, '_, '_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON bbox array of 4 or 6 finite numbers")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        let mut count = 0_usize;
        while seq
            .next_element_seed(BboxNumberSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {
            count = count.wrapping_add(1);
            if count > 6 {
                return Err(self.state.fail(IoError::geojson(
                    "GeoJSON bbox must contain 4 or 6 finite numbers",
                )));
            }
        }
        if !matches!(count, 4 | 6) {
            return Err(self.state.fail(IoError::geojson(
                "GeoJSON bbox must contain 4 or 6 finite numbers",
            )));
        }
        Ok(())
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<(), E> {
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<(), E> {
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<(), E> {
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<(), E> {
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<(), E> {
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<(), E> {
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
}

struct BboxNumberSeed<'s, 'input, 't, 'crs> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for BboxNumberSeed<'_, '_, '_, '_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for BboxNumberSeed<'_, '_, '_, '_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a finite GeoJSON bbox number")
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> std::result::Result<(), E> {
        i64_to_exact_f64(value).map(|_| ()).map_err(|_| {
            self.state.fail(IoError::geojson(
                "GeoJSON bbox must contain 4 or 6 finite numbers",
            ))
        })
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<(), E> {
        u64_to_exact_f64(value).map(|_| ()).map_err(|_| {
            self.state.fail(IoError::geojson(
                "GeoJSON bbox must contain 4 or 6 finite numbers",
            ))
        })
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> std::result::Result<(), E> {
        if value.is_finite() {
            Ok(())
        } else {
            Err(self.state.fail(IoError::geojson(
                "GeoJSON bbox must contain 4 or 6 finite numbers",
            )))
        }
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<(), E> {
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<(), E> {
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<(), E> {
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while seq
            .next_element_seed(SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(IoError::geojson(
            "GeoJSON bbox must contain 4 or 6 finite numbers",
        )))
    }
}

struct CoordinateNumberSeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    message: &'static str,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for CoordinateNumberSeed<'_, '_, '_, '_, '_> {
    type Value = f64;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<f64, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for CoordinateNumberSeed<'_, '_, '_, '_, '_> {
    type Value = f64;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a finite GeoJSON coordinate number")
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> std::result::Result<f64, E> {
        i64_to_exact_f64(value)
            .map_err(|error| self.state.fail(error.with_parse_path(&self.path.render())))
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<f64, E> {
        u64_to_exact_f64(value)
            .map_err(|error| self.state.fail(error.with_parse_path(&self.path.render())))
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> std::result::Result<f64, E> {
        if value.is_finite() {
            Ok(value)
        } else {
            Err(self
                .state
                .fail(IoError::geojson(self.message).with_parse_path(&self.path.render())))
        }
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<f64, E> {
        Err(self
            .state
            .fail(IoError::geojson(self.message).with_parse_path(&self.path.render())))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<f64, E> {
        Err(self
            .state
            .fail(IoError::geojson(self.message).with_parse_path(&self.path.render())))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<f64, E> {
        Err(self
            .state
            .fail(IoError::geojson(self.message).with_parse_path(&self.path.render())))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<f64, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while seq
            .next_element_seed(SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self
            .state
            .fail(IoError::geojson(self.message).with_parse_path(&self.path.render())))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<f64, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self
            .state
            .fail(IoError::geojson(self.message).with_parse_path(&self.path.render())))
    }
}

struct PositionSeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    allow_empty: bool,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for PositionSeed<'_, '_, '_, '_, '_> {
    type Value = Option<Point>;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for PositionSeed<'_, '_, '_, '_, '_> {
    type Value = Option<Point>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON coordinate array")
    }

    fn visit_seq<A: SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        let x_path = self.path.index(0);
        let Some(x) = seq.next_element_seed(CoordinateNumberSeed {
            state: &mut *self.state,
            path: &x_path,
            message: "x coordinate must be numeric",
            json_depth: next_depth,
        })?
        else {
            if self.allow_empty {
                return Ok(None);
            }
            return Err(self.state.fail(
                IoError::geojson("coordinate requires x and y")
                    .with_parse_path(&self.path.render()),
            ));
        };
        let y_path = self.path.index(1);
        let Some(y) = seq.next_element_seed(CoordinateNumberSeed {
            state: &mut *self.state,
            path: &y_path,
            message: "y coordinate must be numeric",
            json_depth: next_depth,
        })?
        else {
            return Err(self.state.fail(
                IoError::geojson("coordinate requires x and y")
                    .with_parse_path(&self.path.render()),
            ));
        };
        let z_path = self.path.index(2);
        let z = seq.next_element_seed(CoordinateNumberSeed {
            state: &mut *self.state,
            path: &z_path,
            message: "z coordinate must be numeric",
            json_depth: next_depth,
        })?;
        if z.is_some()
            && seq
                .next_element_seed(SkipJsonSeed {
                    state: &mut *self.state,
                    json_depth: next_depth,
                })?
                .is_some()
        {
            return Err(self.state.fail(
                IoError::geojson(
                    "GeoJSON coordinates support XY or XYZ only; M coordinates are not supported",
                )
                .with_parse_path(&self.path.render()),
            ));
        }
        if let Some((label, value)) = geojson_domain_violation(x, y) {
            return Err(self.state.fail(
                IoError::geojson(format!(
                    "GeoJSON {label} {value} is outside the WGS84 domain (longitude \
                     [-180, 180], latitude [-90, 90])"
                ))
                .with_parse_path(&self.path.render()),
            ));
        }
        Point::new_axes(x, y, ZOrdinate(z), MOrdinate(None))
            .map(Some)
            .map_err(|error| self.state.fail(error.with_parse_path(&self.path.render())))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("coordinate must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("coordinate must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("coordinate must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("coordinate must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("coordinate must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("coordinate must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_map<A: MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(
            IoError::geojson("coordinate must be an array").with_parse_path(&self.path.render()),
        ))
    }
}

struct CoordSeqSeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for CoordSeqSeed<'_, '_, '_, '_, '_> {
    type Value = CoordSeq;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<CoordSeq, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for CoordSeqSeed<'_, '_, '_, '_, '_> {
    type Value = CoordSeq;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON coordinate sequence array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<CoordSeq, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        let first_path = self.path.index(0);
        let Some(first) = seq.next_element_seed(PositionSeed {
            state: &mut *self.state,
            path: &first_path,
            allow_empty: false,
            json_depth: next_depth,
        })?
        else {
            return Ok(CoordSeq::empty(CoordinateAxes::XY));
        };
        let first = first.expect("non-empty position seed returns Some");
        let axes = CoordinateAxes::from_point(first);
        let capacity = seq.size_hint().unwrap_or(4).saturating_add(1);
        let mut builder = CoordSeqBuilder::with_capacity(axes, capacity);
        builder.push(first);
        let mut index = 1_usize;
        while let Some(point) = {
            let item_path = self.path.index(index);
            seq.next_element_seed(PositionSeed {
                state: &mut *self.state,
                path: &item_path,
                allow_empty: false,
                json_depth: next_depth,
            })?
        } {
            let point = point.expect("non-empty position seed returns Some");
            if CoordinateAxes::from_point(point) != axes {
                return Err(self.state.fail(
                    IoError::geojson(geojson_mixed_axes_message())
                        .with_parse_path(&self.path.index(index).render()),
                ));
            }
            builder.push(point);
            index = index.wrapping_add(1);
        }
        builder.finish().map_err(|error| self.state.fail(error))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<CoordSeq, E> {
        Err(self.state.fail(
            IoError::geojson("coordinates must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<CoordSeq, E> {
        Err(self.state.fail(
            IoError::geojson("coordinates must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<CoordSeq, E> {
        Err(self.state.fail(
            IoError::geojson("coordinates must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<CoordSeq, E> {
        Err(self.state.fail(
            IoError::geojson("coordinates must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<CoordSeq, E> {
        Err(self.state.fail(
            IoError::geojson("coordinates must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<CoordSeq, E> {
        Err(self.state.fail(
            IoError::geojson("coordinates must be an array").with_parse_path(&self.path.render()),
        ))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<CoordSeq, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(
            IoError::geojson("coordinates must be an array").with_parse_path(&self.path.render()),
        ))
    }
}

struct RingSeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for RingSeed<'_, '_, '_, '_, '_> {
    type Value = Ring;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Ring, D::Error> {
        let points = CoordSeqSeed {
            state: &mut *self.state,
            path: self.path,
            json_depth: self.json_depth,
        }
        .deserialize(deserializer)?;
        let Some(ring) = Ring::from_closed(points) else {
            return Err(self.state.fail(
                IoError::geojson(format!(
                    "Polygon ring requires at least {} coordinates",
                    Ring::MIN_VERTICES_CLOSED
                ))
                .with_parse_path(&self.path.render()),
            ));
        };
        let coords = ring.coords();
        let first = coords.point_at(0);
        let last = coords.point_at(coords.len().wrapping_sub(1));
        if !crate::geometry::same_active_position(first, last) {
            return Err(self.state.fail(
                IoError::geojson("Polygon ring must be explicitly closed")
                    .with_parse_path(&self.path.render()),
            ));
        }
        Ok(ring)
    }
}

struct PolygonSeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    allow_empty: bool,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for PolygonSeed<'_, '_, '_, '_, '_> {
    type Value = Option<Polygon>;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for PolygonSeed<'_, '_, '_, '_, '_> {
    type Value = Option<Polygon>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON Polygon coordinates array")
    }

    fn visit_seq<A: SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        let shell_path = self.path.index(0);
        let Some(shell) = seq.next_element_seed(RingSeed {
            state: &mut *self.state,
            path: &shell_path,
            json_depth: next_depth,
        })?
        else {
            if self.allow_empty {
                return Ok(None);
            }
            return Err(self.state.fail(
                IoError::geojson("Polygon requires a shell").with_parse_path(&self.path.render()),
            ));
        };
        let mut holes = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        let mut index = 1_usize;
        while let Some(hole) = {
            let hole_path = self.path.index(index);
            seq.next_element_seed(RingSeed {
                state: &mut *self.state,
                path: &hole_path,
                json_depth: next_depth,
            })?
        } {
            holes.push(hole);
            index = index.wrapping_add(1);
        }
        let polygon = Polygon::new(shell, holes);
        if let Err(error) = crate::io::polygon_output_axes_with(&polygon, |ring_index, detail| {
            IoError::geojson(detail).with_parse_path(&self.path.index(ring_index).render())
        }) {
            return Err(self.state.fail(error));
        }
        Ok(Some(polygon))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("Polygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("Polygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("Polygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("Polygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("Polygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
        Err(self.state.fail(
            IoError::geojson("Polygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_map<A: MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(
            IoError::geojson("Polygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
}

struct MultiPointSeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for MultiPointSeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Shape, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MultiPointSeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON MultiPoint coordinates array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Shape, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        let mut axes = None;
        let mut members = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        let mut index = 0_usize;
        while let Some(item) = {
            let item_path = self.path.index(index);
            seq.next_element_seed(PositionSeed {
                state: &mut *self.state,
                path: &item_path,
                allow_empty: true,
                json_depth: next_depth,
            })?
        } {
            match item {
                None => members.push(MultiMember::Empty),
                Some(point) => {
                    let point_axes = CoordinateAxes::from_point(point);
                    if *axes.get_or_insert(point_axes) != point_axes {
                        return Err(self.state.fail(
                            IoError::geojson(geojson_mixed_axes_message())
                                .with_parse_path(&self.path.index(index).render()),
                        ));
                    }
                    members.push(MultiMember::Value(point));
                },
            }
            index = index.wrapping_add(1);
        }
        if members.is_empty() {
            return Ok(Shape::typed_empty(
                GeometryKind::MultiPoint,
                CoordinateAxes::XY,
            ));
        }
        MultiPoint::try_new(axes.unwrap_or(CoordinateAxes::XY), members)
            .map(Shape::MultiPoint)
            .map_err(|error| self.state.fail(error))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPoint coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPoint coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPoint coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPoint coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPoint coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPoint coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Shape, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(
            IoError::geojson("MultiPoint coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
}

struct MultiLineStringSeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for MultiLineStringSeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Shape, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MultiLineStringSeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON MultiLineString coordinates array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Shape, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        let mut axes = None;
        let mut members = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        let mut index = 0_usize;
        while let Some(points) = {
            let line_path = self.path.index(index);
            seq.next_element_seed(CoordSeqSeed {
                state: &mut *self.state,
                path: &line_path,
                json_depth: next_depth,
            })?
        } {
            let line_path = self.path.index(index);
            if points.is_empty() {
                members.push(MultiMember::Empty);
            } else {
                let line_axes = points.axes();
                if *axes.get_or_insert(line_axes) != line_axes {
                    return Err(self.state.fail(
                        IoError::geojson(geojson_mixed_axes_message())
                            .with_parse_path(&line_path.render()),
                    ));
                }
                let line = LineSeq::try_new(points)
                    .map_err(|error| self.state.fail(error.with_parse_path(&line_path.render())))?;
                members.push(MultiMember::Value(line));
            }
            index = index.wrapping_add(1);
        }
        if members.is_empty() {
            return Ok(Shape::typed_empty(
                GeometryKind::MultiLineString,
                CoordinateAxes::XY,
            ));
        }
        MultiLineString::try_new(axes.unwrap_or(CoordinateAxes::XY), members)
            .map(Shape::MultiLineString)
            .map_err(|error| self.state.fail(error.with_parse_path(&self.path.render())))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiLineString coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiLineString coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiLineString coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiLineString coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiLineString coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiLineString coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Shape, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(
            IoError::geojson("MultiLineString coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
}

struct MultiPolygonSeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for MultiPolygonSeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Shape, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MultiPolygonSeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON MultiPolygon coordinates array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Shape, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        let mut axes = None;
        let mut members = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        let mut index = 0_usize;
        while let Some(item) = {
            let poly_path = self.path.index(index);
            seq.next_element_seed(PolygonSeed {
                state: &mut *self.state,
                path: &poly_path,
                allow_empty: true,
                json_depth: next_depth,
            })?
        } {
            match item {
                None => members.push(MultiMember::Empty),
                Some(polygon) => {
                    let polygon_axes = polygon.shell.coords().axes();
                    if *axes.get_or_insert(polygon_axes) != polygon_axes {
                        return Err(self.state.fail(
                            IoError::geojson(geojson_mixed_axes_message())
                                .with_parse_path(&self.path.index(index).render()),
                        ));
                    }
                    members.push(MultiMember::Value(polygon));
                },
            }
            index = index.wrapping_add(1);
        }
        if members.is_empty() {
            return Ok(Shape::typed_empty(
                GeometryKind::MultiPolygon,
                CoordinateAxes::XY,
            ));
        }
        MultiPolygon::try_new(axes.unwrap_or(CoordinateAxes::XY), members)
            .map(Shape::MultiPolygon)
            .map_err(|error| self.state.fail(error.with_parse_path(&self.path.render())))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPolygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPolygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPolygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPolygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPolygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("MultiPolygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Shape, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(
            IoError::geojson("MultiPolygon coordinates must be an array")
                .with_parse_path(&self.path.render()),
        ))
    }
}

struct GeometryCollectionSeed<'s, 'input, 't, 'crs, 'p> {
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    geometry_depth: usize,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for GeometryCollectionSeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Shape, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for GeometryCollectionSeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON GeometryCollection geometries array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Shape, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        let mut parsed = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        let mut index = 0_usize;
        while let Some(shape) = {
            let item_path = self.path.index(index);
            seq.next_element_seed(GeometrySeed {
                state: &mut *self.state,
                path: &item_path,
                geometry_depth: self.geometry_depth.wrapping_add(1),
                json_depth: next_depth,
            })?
        } {
            parsed.push(shape);
            index = index.wrapping_add(1);
        }
        Shape::geometry_collection(parsed).map_err(|error| self.state.fail(error))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("GeometryCollection requires geometries")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("GeometryCollection requires geometries")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("GeometryCollection requires geometries")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("GeometryCollection requires geometries")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("GeometryCollection requires geometries")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Shape, E> {
        Err(self.state.fail(
            IoError::geojson("GeometryCollection requires geometries")
                .with_parse_path(&self.path.render()),
        ))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Shape, A::Error> {
        let next_depth = self.json_depth.wrapping_add(1);
        self.state.check_json_depth::<A::Error>(next_depth)?;
        while map
            .next_entry_seed(PhantomData::<de::IgnoredAny>, SkipJsonSeed {
                state: &mut *self.state,
                json_depth: next_depth,
            })?
            .is_some()
        {}
        Err(self.state.fail(
            IoError::geojson("GeometryCollection requires geometries")
                .with_parse_path(&self.path.render()),
        ))
    }
}

struct CoordinatesForTypeSeed<'s, 'input, 't, 'crs, 'p> {
    kind: GeometryType,
    state: &'s mut StreamState<'input, 't, 'crs>,
    path: &'p JsonPath<'p>,
    json_depth: usize,
}

impl<'de> DeserializeSeed<'de> for CoordinatesForTypeSeed<'_, '_, '_, '_, '_> {
    type Value = Shape;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Shape, D::Error> {
        match self.kind {
            GeometryType::Point => {
                let point = PositionSeed {
                    state: &mut *self.state,
                    path: self.path,
                    allow_empty: true,
                    json_depth: self.json_depth,
                }
                .deserialize(deserializer)?;
                Ok(point.map_or_else(Shape::empty_point, Shape::Point))
            },
            GeometryType::MultiPoint => MultiPointSeed {
                state: &mut *self.state,
                path: self.path,
                json_depth: self.json_depth,
            }
            .deserialize(deserializer),
            GeometryType::LineString => {
                let points = CoordSeqSeed {
                    state: &mut *self.state,
                    path: self.path,
                    json_depth: self.json_depth,
                }
                .deserialize(deserializer)?;
                if points.is_empty() {
                    Ok(Shape::typed_empty(GeometryKind::LineString, points.axes()))
                } else {
                    LineSeq::try_new(points)
                        .map(Shape::LineString)
                        .map_err(|error| {
                            self.state.fail(error.with_parse_path(&self.path.render()))
                        })
                }
            },
            GeometryType::MultiLineString => MultiLineStringSeed {
                state: &mut *self.state,
                path: self.path,
                json_depth: self.json_depth,
            }
            .deserialize(deserializer),
            GeometryType::Polygon => {
                let polygon = PolygonSeed {
                    state: &mut *self.state,
                    path: self.path,
                    allow_empty: true,
                    json_depth: self.json_depth,
                }
                .deserialize(deserializer)?;
                Ok(polygon.map_or_else(Shape::empty_polygon, Shape::Polygon))
            },
            GeometryType::MultiPolygon => MultiPolygonSeed {
                state: &mut *self.state,
                path: self.path,
                json_depth: self.json_depth,
            }
            .deserialize(deserializer),
            GeometryType::GeometryCollection => {
                unreachable!("GeometryCollection uses GeometryCollectionSeed")
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::geojson::parse_geojson_at;

    #[rstest::rstest]
    #[case::point(r#"{"type":"Point","coordinates":[1.5,-2.25]}"#)]
    #[case::point_z(r#"{"type":"Point","coordinates":[1,2,3.5]}"#)]
    #[case::point_empty(r#"{"type":"Point","coordinates":[]}"#)]
    #[case::out_of_order_keys(
        r#"{"coordinates":[[0,0],[1,1],[2,0]],"type":"LineString","extra":{"a":[1,2,3]}}"#
    )]
    #[case::multipoint_with_empty(r#"{"type":"MultiPoint","coordinates":[[0,0],[],[1,2]]}"#)]
    #[case::linestring_empty(r#"{"type":"LineString","coordinates":[]}"#)]
    #[case::multilinestring(
        r#"{"type":"MultiLineString","coordinates":[[[0,0],[1,1]],[],[[2,2],[3,3]]]}"#
    )]
    #[case::polygon_with_hole(r#"{"type":"Polygon","bbox":[0,0,4,4],"coordinates":[[[0,0],[4,0],[4,4],[0,4],[0,0]],[[1,1],[1,2],[2,2],[2,1],[1,1]]]}"#)]
    #[case::polygon_empty(r#"{"type":"Polygon","coordinates":[]}"#)]
    #[case::multipolygon(
        r#"{"type":"MultiPolygon","coordinates":[[[[0,0],[2,0],[2,2],[0,2],[0,0]]],[]]}"#
    )]
    #[case::geometry_collection(r#"{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},{"type":"Polygon","coordinates":[]}]}"#)]
    #[case::gc_out_of_order(
        r#"{"geometries":[{"coordinates":[1,2],"type":"Point"}],"type":"GeometryCollection"}"#
    )]
    fn streaming_decoder_matches_value_decoder(#[case] text: &str) {
        let value: Value = serde_json::from_str(text).expect("valid fixture JSON");
        let expected = parse_geojson_at(&value, "$").expect("value decoder parses fixture");
        let actual =
            parse_geojson_str_streaming(text, "$").expect("streaming decoder parses fixture");
        assert_eq!(actual, expected, "{text}");
    }

    #[rstest::rstest]
    #[case::cross_type_point_properties(
        r#"{"type":"Point","coordinates":[0,0],"properties":{}}"#,
        "RFC 7946"
    )]
    #[case::cross_type_gc_coordinates(
        r#"{"type":"GeometryCollection","geometries":[],"coordinates":[]}"#,
        "RFC 7946"
    )]
    #[case::bad_bbox_len(r#"{"type":"Point","coordinates":[0,0],"bbox":[0,0,1]}"#, "bbox")]
    #[case::bad_bbox_type(r#"{"type":"Point","coordinates":[0,0],"bbox":[0,0,1,"x"]}"#, "bbox")]
    #[case::non_finite_nan(r#"{"type":"Point","coordinates":[NaN,0]}"#, "finite")]
    #[case::non_finite_inf(r#"{"type":"Point","coordinates":[Infinity,0]}"#, "finite")]
    #[case::non_finite_neg_inf(r#"{"type":"Point","coordinates":[-Infinity,0]}"#, "finite")]
    #[case::out_of_domain_lon(r#"{"type":"Point","coordinates":[181,0]}"#, "WGS84 domain")]
    #[case::out_of_domain_lat(r#"{"type":"Point","coordinates":[0,91]}"#, "WGS84 domain")]
    #[case::mixed_axes(
        r#"{"type":"LineString","coordinates":[[0,0],[1,1,2]]}"#,
        "dimensionally uniform"
    )]
    #[case::unclosed_ring(
        r#"{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1]]]}"#,
        "explicitly closed"
    )]
    #[case::feature_rejected(
        r#"{"type":"Feature","geometry":{"type":"Point","coordinates":[0,0]}}"#,
        "not a Feature"
    )]
    #[case::trailing_tokens(r#"{"type":"Point","coordinates":[0,0]} extra"#, "trailing")]
    fn streaming_decoder_enforces_rfc7946_errors(#[case] text: &str, #[case] expected_part: &str) {
        let err = parse_geojson_str_streaming(text, "$").expect_err("invalid GeoJSON must fail");
        let msg = err.to_string();
        assert!(
            msg.contains(expected_part),
            "expected {expected_part:?} in {msg:?}"
        );
    }

    #[test]
    fn streaming_decoder_enforces_json_nesting_limit() {
        let deep = format!(
            "{{\"type\":\"Point\",\"coordinates\":[0,0],\"ext\":{}{}}}",
            "[".repeat(MAX_JSON_NESTING + 2),
            "]".repeat(MAX_JSON_NESTING + 2),
        );
        let err = parse_geojson_str_streaming(&deep, "$").expect_err("deep JSON must fail");
        assert!(err.to_string().contains("nesting exceeds"), "{err}");

        let deep_out_of_order = format!(
            "{{\"coordinates\":{}{},\"type\":\"Point\"}}",
            "[".repeat(MAX_JSON_NESTING + 2),
            "]".repeat(MAX_JSON_NESTING + 2),
        );
        let err = parse_geojson_str_streaming(&deep_out_of_order, "$")
            .expect_err("deep out-of-order JSON must fail");
        assert!(err.to_string().contains("nesting exceeds"), "{err}");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn streaming_decoder_reconciles_legacy_crs() {
        let matching = br#"{"type":"Point","crs":{"type":"name","properties":{"name":"OGC:CRS84"}},"coordinates":[1.0,2.0]}"#;
        let mut tracker =
            GeoJsonCrs::new(crate::io::LegacyGeoJsonCrsPolicy::Fixed(Some("OGC:CRS84")));
        let shape = parse_geojson_bytes_streaming_with_legacy_crs(matching, "$", &mut tracker)
            .expect("matching legacy CRS84 parses");
        assert_eq!(shape, Shape::Point(Point::new_raw_xy(1.0, 2.0)));

        let conflicting = br#"{"type":"Point","crs":{"type":"name","properties":{"name":"EPSG:3857"}},"coordinates":[1.0,2.0]}"#;
        let mut tracker =
            GeoJsonCrs::new(crate::io::LegacyGeoJsonCrsPolicy::Fixed(Some("OGC:CRS84")));
        let err = parse_geojson_bytes_streaming_with_legacy_crs(conflicting, "$", &mut tracker)
            .expect_err("conflicting legacy CRS must fail");
        assert!(err.to_string().contains("conflicts with"), "{err}");
    }
}
