//! WKT cursor progression and geometry admission with inherited or explicit axes.

#[cfg(test)]
use std::cell::Cell;

use crate::geometry::{
    CoordSeqBuilder, ExtendedShape, HasM, HasZ, MOrdinate, MultiLineString, MultiMember,
    MultiPoint, MultiPolygon, ZOrdinate,
};
use crate::io::{
    CoordSeq, CoordinateAxes, GeometryKind, IoError, LineSeq, MAX_NESTING, ParseFormat, Point,
    Polygon, Result, Shape, parse_content,
};

#[cfg(test)]
std::thread_local! {
    static WKT_CURSOR_WORK: Cell<usize> = const { Cell::new(0) };
}

use cursor::WktByteCursor;

pub(crate) fn parse_wkt(value: &str) -> Result<Shape> {
    let mut parser = WktParser::new(value);
    parser
        .parse_document()
        .map_err(|error| parse_content(ParseFormat::Wkt, error))
        .map_err(|error| error.with_parse_position(parser.position()))
}

struct WktParser<'a> {
    input: &'a str,
    cursor: WktByteCursor<'a>,
    parenthesis_depth: usize,
}

struct WktHeader {
    geometry_type: GeometryKind,
    axes: Option<WktDimensionalTag>,
    body: Option<()>,
}

/// An admitted explicit dimensional tag and its byte offset in the input.
#[derive(Clone, Copy)]
struct WktDimensionalTag {
    axes: CoordinateAxes,
    position: usize,
}

#[derive(Clone, Copy)]
enum ParentScope {
    Root,
    Collection,
}

impl<'a> WktParser<'a> {
    const fn new(input: &'a str) -> Self {
        Self {
            input,
            cursor: WktByteCursor::new(input.as_bytes()),
            parenthesis_depth: 0,
        }
    }

    const fn position(&self) -> usize {
        self.input
            .len()
            .checked_sub(self.cursor.remaining.len())
            .expect("WKT cursor remains a suffix of its input")
    }

    fn parse_document(&mut self) -> Result<Shape> {
        self.parse_geometry(0, None, ParentScope::Root)
            .map_err(|error| self.position_error(error))
    }

    fn parse_geometry(
        &mut self,
        depth: usize,
        inherited_axes: Option<CoordinateAxes>,
        parent_scope: ParentScope,
    ) -> Result<Shape> {
        if depth > MAX_NESTING {
            return self.fail(format!(
                "WKT geometry nesting exceeds the limit of {MAX_NESTING}"
            ));
        }

        let header = self
            .read_header(parent_scope)
            .map_err(|error| self.position_error(error))?;
        let axes = resolve_wkt_member_axes(&header, inherited_axes)?;
        if header.body.is_none() {
            self.check_parent_boundary(parent_scope)?;
            return Ok(Shape::typed_empty(
                header.geometry_type,
                axes.unwrap_or(CoordinateAxes::XY),
            ));
        }

        let body_depth = self.parenthesis_depth;
        let result = self.parse_body(header.geometry_type, axes, depth);
        let shape = match result {
            Ok(shape) => shape,
            Err(error) => {
                let error = self.position_error(error);
                if !self.recover_to_geometry_close(body_depth)? {
                    return self.fail("WKT is missing closing parenthesis");
                }
                self.check_parent_boundary(parent_scope)?;
                return Err(error);
            },
        };

        self.close_parenthesis()?;
        self.check_parent_boundary(parent_scope)?;
        Ok(shape)
    }

    fn read_header(&mut self, parent_scope: ParentScope) -> Result<WktHeader> {
        let start = self.position();
        // ASCII delimiters are always UTF-8 boundaries. Leave the enclosing
        // collection's separator in place for an EMPTY member.
        let remaining = self.cursor.remaining;
        let len = remaining
            .iter()
            .position(|&byte| {
                byte == b'('
                    || (matches!(parent_scope, ParentScope::Collection)
                        && matches!(byte, b',' | b')'))
            })
            .unwrap_or(remaining.len());
        self.advance_cursor_by(len)?;
        let body_opened = self.cursor.peek() == Some(b'(');
        if body_opened {
            self.open_parenthesis()?;
        }

        let text = self
            .input
            .get(start..self.position())
            .ok_or_else(|| self.error_at(start, "invalid WKT geometry header"))?;
        parse_wkt_header(text, body_opened, start)
    }

    fn parse_body(
        &mut self,
        geometry_type: GeometryKind,
        axes: Option<CoordinateAxes>,
        depth: usize,
    ) -> Result<Shape> {
        let default_axes = axes.unwrap_or(CoordinateAxes::XY);
        match geometry_type {
            GeometryKind::GeometryCollection => self.parse_geometry_collection_body(depth, axes),
            GeometryKind::MultiPoint => self.parse_multi_point_body(axes, default_axes),
            GeometryKind::MultiLineString => self.parse_multi_line_body(axes, default_axes),
            GeometryKind::MultiPolygon => self.parse_multi_polygon_body(axes, default_axes),
            GeometryKind::Point => {
                let axes = match axes {
                    Some(axes) => axes,
                    None => self.infer_axes(false, false)?,
                };
                let point = self.parse_coordinate(axes, false)?;
                let point = validate_wkt_point(point)?;
                Ok(Shape::Point(point))
            },
            GeometryKind::LineString => {
                let axes = match axes {
                    Some(axes) => axes,
                    None => self.infer_axes(true, true)?,
                };
                let coordinates = self.parse_coordinate_sequence(axes, true)?;
                Ok(Shape::LineString(LineSeq::try_new(coordinates)?))
            },
            GeometryKind::Polygon => {
                let mut polygon_axes = axes;
                let polygon = self.parse_polygon_rings(&mut polygon_axes)?;
                Ok(Shape::Polygon(polygon))
            },
            GeometryKind::CircularString => {
                let axes = match axes {
                    Some(axes) => axes,
                    None => self.infer_axes(true, true)?,
                };
                let coordinates = self.parse_coordinate_sequence(axes, true)?;
                ExtendedShape::circular_string(coordinates)
            },
            GeometryKind::Triangle => {
                let mut triangle_axes = axes;
                let polygon = self.parse_polygon_rings(&mut triangle_axes)?;
                self.triangle_from_polygon(&polygon)
            },
            kind @ (GeometryKind::CompoundCurve
            | GeometryKind::CurvePolygon
            | GeometryKind::MultiCurve
            | GeometryKind::MultiSurface
            | GeometryKind::PolyhedralSurface
            | GeometryKind::Tin) => self.parse_extended_members_body(kind, depth, axes),
        }
    }
}

#[macro_use]
mod cursor;

mod coordinates;

mod collections;
mod header;
#[cfg(test)]
mod tests;

use collections::resolve_wkt_member_axes;
use coordinates::validate_wkt_point;
use cursor::remember_first;
pub(crate) use header::classify_wkt_type_token;
use header::parse_wkt_header;
