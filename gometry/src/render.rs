//! SVG rendering of geometries for Jupyter/`_repr_svg_`. Pure geometry →
//! string; no `PyO3`. The Y axis is flipped so geographic north points up.

use crate::error::Result;
use crate::geometry::circular_arc::{self, Arc};
use crate::geometry::{Bounds, CoordSeq, Coordinates, ExtendedShape, Point, Polygon, Shape};

fn write_string(output: &mut String, args: std::fmt::Arguments<'_>) {
    std::fmt::write(output, args).expect("writing to String cannot fail");
}

pub(crate) fn html_text_escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            _ => escaped.push(character),
        }
    }
    escaped
}

/// Pixel budget for the longest side of a rendered SVG.
const SVG_MAX_PX: f64 = 300.0;

/// Margin around the drawing, in the pixel frame. See `render_shape_svg` for
/// why it cannot be a fraction of the world extent.
const SVG_PAD_PX: f64 = SVG_MAX_PX * 0.05;

/// Bounds `(minx, miny, maxx, maxy)` for the drawing. Degenerate (point /
/// zero-extent) inputs are widened so the `viewBox` is never empty. Extreme-
/// but-finite coordinates are admitted only when the width and height stay
/// finite (otherwise the SVG path uses a local unit frame).
fn svg_bounds(shape: &Shape) -> Option<Bounds> {
    let bounds = shape.bounds()?;
    let (mut minx, mut miny, mut maxx, mut maxy) =
        (bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy());
    if ![minx, miny, maxx, maxy].iter().all(|v| v.is_finite()) {
        return None;
    }
    let width = maxx - minx;
    let height = maxy - miny;
    if !width.is_finite() || !height.is_finite() {
        return None;
    }
    if width <= 0.0 {
        let pad = if height > 0.0 { height * 0.5 } else { 1.0 };
        minx -= pad;
        maxx += pad;
    }
    if height <= 0.0 {
        let widened = maxx - minx;
        let pad = if widened > 0.0 { widened * 0.5 } else { 1.0 };
        miny -= pad;
        maxy += pad;
    }
    ([minx, miny, maxx, maxy].iter().all(|v| v.is_finite())
        && (maxx - minx).is_finite()
        && (maxy - miny).is_finite())
    .then(|| Bounds::new_raw(minx, miny, maxx, maxy))
}

/// Maximum number of vertices emitted per ring/line in an SVG preview so
/// million-vertex geometries stay instant and lightweight in notebooks.
const MAX_SVG_POINTS: usize = 4096;

/// Render a shape to a standalone SVG document. The Y axis is flipped (so geo
/// north points up) via a `matrix(1 0 0 -1 0 dy)` transform on a wrapping `g`.
/// HTML grid of inline SVG previews for a geometry array.
pub(crate) fn geometry_array_svg_grid_html_masked<'a>(
    rows: impl Iterator<Item = crate::array::ArrayRow<'a, ()>>,
    n: usize,
    preview: usize,
) -> Result<String> {
    let mut cells = String::new();
    for row in rows.take(preview) {
        let svg = match row {
            crate::array::ArrayRow::Missing { .. } => missing_svg(),
            crate::array::ArrayRow::Present(row) => row.row().with_shape(render_shape_svg)??,
        };
        write_string(
            &mut cells,
            format_args!(
                "<div style=\"display:inline-flex;align-items:center;justify-content:center;\
                 margin:3px;padding:4px;border:1px solid rgba(128,128,128,0.22);\
                 border-radius:4px;max-width:120px;max-height:120px;overflow:hidden\">{svg}</div>"
            ),
        );
    }
    let mut output = String::new();
    write_string(
        &mut output,
        format_args!(
            "<div class=\"gometry-geom-array\" style=\"font-family:system-ui,sans-serif;font-size:13px\">\
             <div style=\"margin-bottom:4px;opacity:0.85\">{n} geometries"
        ),
    );
    if n > preview {
        write_string(&mut output, format_args!(" (showing first {preview})"));
    }
    write_string(
        &mut output,
        format_args!(
            "</div><div style=\"display:flex;flex-wrap:wrap;align-items:center\">{cells}</div></div>"
        ),
    );
    Ok(output)
}

/// Compact dark/light-mode-adaptive HTML summary card for container types
/// (`SpatialIndex`, `ListArray`, etc.).
pub(crate) fn render_summary_card_html(
    class_name: &str,
    title: &str,
    rows: &[(&str, String)],
) -> String {
    let mut html = String::new();
    write_string(
        &mut html,
        format_args!(
            "<div class=\"{class_name}\" style=\"font-family:system-ui,sans-serif;font-size:13px;\
             display:inline-block;border:1px solid rgba(128,128,128,0.25);border-radius:6px;\
             padding:8px 12px\">\
             <div style=\"font-family:ui-monospace,SFMono-Regular,Menlo,monospace;\
             font-weight:600;margin-bottom:6px\">{}</div>\
             <table style=\"border-collapse:collapse;margin:0\">",
            html_text_escape(title)
        ),
    );
    for (label, value) in rows {
        write_string(
            &mut html,
            format_args!(
                "<tr><th style=\"text-align:left;padding:2px 10px 2px 0;opacity:0.75;\
                 font-weight:500\">{}</th><td style=\"text-align:left;padding:2px 0;\
                 font-family:ui-monospace,SFMono-Regular,Menlo,monospace\">{}</td></tr>",
                html_text_escape(label),
                html_text_escape(value),
            ),
        );
    }
    html.push_str("</table></div>");
    html
}

fn missing_svg() -> String {
    "<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"gometry-geom\" width=\"120\" height=\"80\" viewBox=\"0 0 120 80\">\
     <rect x=\"1\" y=\"1\" width=\"118\" height=\"78\" rx=\"4\" fill=\"rgba(128,128,128,0.12)\" stroke=\"rgba(128,128,128,0.35)\"/>\
     <text x=\"60\" y=\"44\" text-anchor=\"middle\" font-size=\"13\" font-family=\"system-ui,sans-serif\" fill=\"currentColor\" opacity=\"0.65\">missing</text>\
     </svg>"
        .to_owned()
}

pub(crate) fn render_shape_svg(shape: &Shape) -> Result<String> {
    const EMPTY: &str = "<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"gometry-geom\"/>";
    if shape.is_empty() {
        return Ok(EMPTY.to_owned());
    }
    if shape.has_full_polygon() {
        return Ok(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"gometry-geom\" \
             width=\"150\" height=\"80\" viewBox=\"0 0 150 80\" role=\"img\" \
             aria-label=\"Full geographic surface\">\
             <text x=\"75\" y=\"44\" text-anchor=\"middle\" font-size=\"14\" \
             fill=\"currentColor\">Full surface</text></svg>"
                .to_owned(),
        );
    }
    let Some(bounds) = svg_bounds(shape) else {
        return Ok(EMPTY.to_owned());
    };
    let (minx, miny, maxx, maxy) = bounds.into_tuple();
    let w = maxx - minx;
    let h = maxy - miny;
    if !w.is_finite() || !h.is_finite() || w <= 0.0 || h <= 0.0 {
        return Ok(EMPTY.to_owned());
    }
    // Map world → local pixel frame so extreme-but-finite coordinates never
    // produce infinite viewBox/stroke or NaN transforms.
    let scale = SVG_MAX_PX / w.max(h);
    if !scale.is_finite() || scale <= 0.0 {
        return Ok(EMPTY.to_owned());
    }
    let px_w = (w * scale).max(1.0);
    let px_h = (h * scale).max(1.0);
    if !px_w.is_finite() || !px_h.is_finite() {
        return Ok(EMPTY.to_owned());
    }
    let sw = 1.5_f64;
    let r = 3.0_f64;
    // The margin lives in the pixel frame because the things it has to contain
    // do: strokes and vertex markers are sized in pixels, while a margin taken
    // as a fraction of each world axis is scaled by that axis. On a shape much
    // wider than it is tall the vertical share shrinks below the marker radius
    // and the browser clips half a marker off the edge.
    let pad = SVG_PAD_PX.max(r + sw);
    let box_w = px_w + 2.0 * pad;
    let box_h = px_h + 2.0 * pad;
    let flip_y = px_h + pad;
    // Green and red report simple-feature validity. Gometry does not judge curves and
    // surfaces valid or invalid, so they draw in a neutral blue.
    let (stroke, fill) = if shape.extended_kind().is_some() {
        ("#2563eb", "rgba(37,99,235,0.2)")
    } else if shape.validate()?.is_none() {
        ("#22c55e", "rgba(34,197,94,0.25)")
    } else {
        ("#ef4444", "rgba(239,68,68,0.25)")
    };
    let body = svg_elements_local(shape, stroke, fill, sw, r, minx, miny, scale);
    // The flip about `flip_y` puts y increasing up and insets the drawing by
    // `pad` on every side of the viewBox.
    let mut output = String::new();
    write_string(
        &mut output,
        format_args!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"gometry-geom\" \
         width=\"{box_w:.0}\" height=\"{box_h:.0}\" viewBox=\"0 0 {box_w:.6} {box_h:.6}\" \
         preserveAspectRatio=\"xMidYMid meet\">\
         <g transform=\"matrix(1 0 0 -1 {pad:.6} {flip_y:.6})\">{body}</g></svg>"
        ),
    );
    Ok(output)
}

pub(crate) fn render_shape_html(shape: &Shape, repr: &str) -> Result<String> {
    let svg = render_shape_svg(shape)?;
    let repr = html_text_escape(repr);
    let mut output = String::new();
    write_string(
        &mut output,
        format_args!("<div class=\"gometry-geom-html\"><div>{repr}</div>{svg}</div>"),
    );
    Ok(output)
}

fn map_xy(x: f64, y: f64, minx: f64, miny: f64, scale: f64) -> (f64, f64) {
    ((x - minx) * scale, (y - miny) * scale)
}

fn svg_path_points_local<C: Coordinates + ?Sized>(
    points: &C,
    close: bool,
    minx: f64,
    miny: f64,
    scale: f64,
) -> String {
    let len = points.iter_coords().count();
    let stride = if len > MAX_SVG_POINTS {
        len / MAX_SVG_POINTS
    } else {
        1
    };
    let mut output = String::new();
    let mut started = false;
    for (i, p) in points.iter_coords().enumerate() {
        if stride > 1 && !i.is_multiple_of(stride) && i.wrapping_add(1) != len {
            continue;
        }
        let (x, y) = map_xy(p.x, p.y, minx, miny, scale);
        if !x.is_finite() || !y.is_finite() {
            continue;
        }
        let cmd = if started { 'L' } else { 'M' };
        started = true;
        write_string(&mut output, format_args!("{cmd}{x:.6} {y:.6} "));
    }
    if close && started {
        output.push('Z');
    }
    output.truncate(output.trim_end().len());
    output
}

fn svg_elements_local(
    shape: &Shape,
    stroke: &str,
    fill: &str,
    sw: f64,
    r: f64,
    minx: f64,
    miny: f64,
    scale: f64,
) -> String {
    let mut out = String::new();
    let circle = |out: &mut String, p: &Point| {
        let (x, y) = map_xy(p.x, p.y, minx, miny, scale);
        if !x.is_finite() || !y.is_finite() {
            return;
        }
        write_string(
            out,
            format_args!("<circle cx=\"{x:.6}\" cy=\"{y:.6}\" r=\"{r:.6}\" fill=\"{stroke}\"/>"),
        );
    };
    let polyline = |out: &mut String, pts: &CoordSeq| {
        let path = svg_path_points_local(pts, false, minx, miny, scale);
        write_string(
            out,
            format_args!(
                "<path d=\"{path}\" fill=\"none\" stroke=\"{stroke}\" stroke-width=\"{sw:.6}\"/>"
            ),
        );
    };
    let polygon_path = |out: &mut String, polygon: &Polygon| {
        let mut rings = polygon.rings();
        let mut d = rings.next().map_or_else(String::new, |ring| {
            svg_path_points_local(ring, true, minx, miny, scale)
        });
        for hole in rings {
            write_string(
                &mut d,
                format_args!(" {}", svg_path_points_local(hole, true, minx, miny, scale)),
            );
        }
        write_string(
            out,
            format_args!(
                "<path fill-rule=\"evenodd\" d=\"{d}\" fill=\"{fill}\" stroke=\"{stroke}\" stroke-width=\"{sw:.6}\"/>"
            ),
        );
    };
    match shape {
        Shape::Point(p) => circle(&mut out, p),
        Shape::MultiPoint(points) => {
            for p in points {
                circle(&mut out, &p);
            }
        },
        Shape::LineString(points) => polyline(&mut out, points),
        Shape::MultiLineString(lines) => {
            for line in lines {
                polyline(&mut out, line);
            }
        },
        Shape::Polygon(polygon) => polygon_path(&mut out, polygon),
        Shape::MultiPolygon(polygons) => {
            for polygon in polygons {
                polygon_path(&mut out, polygon);
            }
        },
        Shape::GeometryCollection(geometries) => {
            for geometry in geometries {
                out.push_str(&svg_elements_local(
                    geometry, stroke, fill, sw, r, minx, miny, scale,
                ));
            }
        },
        Shape::Empty(..) => {},
        Shape::Extended(extended) => match extended.as_ref() {
            ExtendedShape::CircularString(_) | ExtendedShape::CompoundCurve(_) => {
                let mut d = String::new();
                curve_path_local(shape, &mut d, minx, miny, scale);
                write_string(
                    &mut out,
                    format_args!(
                        "<path d=\"{}\" fill=\"none\" stroke=\"{stroke}\" stroke-width=\"{sw:.6}\"/>",
                        d.trim_end()
                    ),
                );
            },
            ExtendedShape::CurvePolygon(rings) => {
                let mut d = String::new();
                for ring in rings.as_slice() {
                    curve_path_local(ring, &mut d, minx, miny, scale);
                    d.push_str("Z ");
                }
                write_string(
                    &mut out,
                    format_args!(
                        "<path fill-rule=\"evenodd\" d=\"{}\" fill=\"{fill}\" stroke=\"{stroke}\" stroke-width=\"{sw:.6}\"/>",
                        d.trim_end()
                    ),
                );
            },
            ExtendedShape::Triangle(coords) => {
                let d = svg_path_points_local(coords, true, minx, miny, scale);
                write_string(
                    &mut out,
                    format_args!(
                        "<path d=\"{d}\" fill=\"{fill}\" stroke=\"{stroke}\" stroke-width=\"{sw:.6}\"/>"
                    ),
                );
            },
            ExtendedShape::MultiCurve(members)
            | ExtendedShape::MultiSurface(members)
            | ExtendedShape::PolyhedralSurface(members)
            | ExtendedShape::Tin(members) => {
                for member in members.as_slice() {
                    out.push_str(&svg_elements_local(
                        member, stroke, fill, sw, r, minx, miny, scale,
                    ));
                }
            },
        },
    }
    out
}

/// Append SVG path commands tracing a `LineString`, `CircularString` or `CompoundCurve` in
/// the local pixel frame, starting with a move to its first point. Each circular arc is one
/// `A` command with equal radii, so the preview draws the true arc rather than chords; a
/// full circle takes two half-turn commands, because one SVG arc cannot end where it starts.
fn curve_path_local(curve: &Shape, d: &mut String, minx: f64, miny: f64, scale: f64) {
    let mut started = false;
    append_curve_local(curve, d, &mut started, minx, miny, scale);
}

fn append_curve_local(
    curve: &Shape,
    d: &mut String,
    started: &mut bool,
    minx: f64,
    miny: f64,
    scale: f64,
) {
    let line_to = |d: &mut String, started: &mut bool, (x, y): (f64, f64)| {
        let (x, y) = map_xy(x, y, minx, miny, scale);
        let command = if *started { 'L' } else { 'M' };
        *started = true;
        write_string(d, format_args!("{command}{x:.6} {y:.6} "));
    };
    match curve {
        Shape::LineString(line) => {
            for point in line.as_coords().iter_coords() {
                line_to(d, started, (point.x, point.y));
            }
        },
        Shape::Extended(extended) => match extended.as_ref() {
            ExtendedShape::CircularString(coords) => {
                for [p0, p1, p2] in circular_arc::arcs(coords) {
                    if !*started {
                        line_to(d, started, p0);
                    }
                    match Arc::new(p0, p1, p2) {
                        Arc::Linear => {
                            line_to(d, started, p1);
                            line_to(d, started, p2);
                        },
                        Arc::Circular { radius, sweep, .. } => {
                            let radius = radius * scale;
                            let sweep_flag = u8::from(sweep > 0.0);
                            let arc_to = |d: &mut String, large: u8, (x, y): (f64, f64)| {
                                let (x, y) = map_xy(x, y, minx, miny, scale);
                                write_string(
                                    d,
                                    format_args!(
                                        "A{radius:.6} {radius:.6} 0 {large} {sweep_flag} {x:.6} {y:.6} "
                                    ),
                                );
                            };
                            if p0 == p2 {
                                arc_to(d, 0, p1);
                                arc_to(d, 0, p2);
                            } else {
                                arc_to(d, u8::from(sweep.abs() > std::f64::consts::PI), p2);
                            }
                        },
                    }
                }
            },
            ExtendedShape::CompoundCurve(sections) => {
                for section in sections.as_slice() {
                    append_curve_local(section, d, started, minx, miny, scale);
                }
            },
            ExtendedShape::CurvePolygon(_)
            | ExtendedShape::MultiCurve(_)
            | ExtendedShape::MultiSurface(_)
            | ExtendedShape::PolyhedralSurface(_)
            | ExtendedShape::Tin(_)
            | ExtendedShape::Triangle(_) => {},
        },
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..) => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{CoordinateAxes, MultiMember, MultiPoint};

    #[test]
    fn multipoint_rendering_skips_embedded_empty_members() {
        let shape = Shape::MultiPoint(
            MultiPoint::try_new(CoordinateAxes::XY, vec![
                MultiMember::Empty,
                MultiMember::Value(Point::new_raw_xy(1.0, 2.0)),
                MultiMember::Empty,
                MultiMember::Value(Point::new_raw_xy(3.0, 4.0)),
            ])
            .expect("homogeneous multipoint members"),
        );

        let svg = render_shape_svg(&shape).expect("render valid multipoint");
        assert_eq!(svg.matches("<circle ").count(), 2);
    }
}
