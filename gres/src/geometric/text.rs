//! Decode the canonical output of the built-in geometric types inside text-format containers.
use super::{Geometry, Kind, PgBox, PgCircle, PgLine, PgLineSegment, PgPath, PgPoint, PgPolygon};
use crate::failure::Failure;
const fn invalid() -> Failure {
    Failure::Decoding("invalid PostgreSQL geometric text")
}
fn framed(s: &str, start: char, end: char) -> Result<&str, Failure> {
    s.strip_prefix(start)
        .and_then(|v| v.strip_suffix(end))
        .ok_or_else(invalid)
}
fn number(s: &str) -> Result<f64, Failure> {
    s.parse().map_err(|_| invalid())
}
fn point(s: &str) -> Result<PgPoint, Failure> {
    let (x, y) = framed(s, '(', ')')?.split_once(',').ok_or_else(invalid)?;
    Ok(PgPoint {
        x: number(x)?,
        y: number(y)?,
    })
}
fn points(s: &str) -> impl Iterator<Item = Result<PgPoint, Failure>> {
    s.split("),(").map(|xy| {
        let (x, y) = xy.split_once(',').ok_or_else(invalid)?;
        Ok(PgPoint {
            x: number(x)?,
            y: number(y)?,
        })
    })
}
impl Kind {
    pub(crate) fn parse(self, bytes: &[u8]) -> Result<Geometry, Failure> {
        let s = str::from_utf8(bytes).map_err(|_| invalid())?;
        Ok(match self {
            Self::Point => Geometry::Point(point(s)?),
            Self::Line => {
                let mut coeff = framed(s, '{', '}')?.split(',');
                let mut next = || number(coeff.next().ok_or_else(invalid)?);
                let line = PgLine {
                    a: next()?,
                    b: next()?,
                    c: next()?,
                };
                if coeff.next().is_some() {
                    return Err(invalid());
                }
                Geometry::Line(line)
            },
            Self::Circle => {
                let (p, r) = framed(s, '<', '>')?.rsplit_once(',').ok_or_else(invalid)?;
                Geometry::Circle(PgCircle {
                    center: point(p)?,
                    radius: number(r)?,
                })
            },
            Self::Segment | Self::Box => {
                let body = if self == Self::Segment {
                    framed(s, '[', ']')?
                } else {
                    s
                };
                let mut pts = points(framed(body, '(', ')')?);
                let a = pts.next().ok_or_else(invalid)??;
                let b = pts.next().ok_or_else(invalid)??;
                if pts.next().is_some() {
                    return Err(invalid());
                }
                if self == Self::Box {
                    Geometry::Box(PgBox { lower: b, upper: a })
                } else {
                    Geometry::Segment(PgLineSegment { start: a, end: b })
                }
            },
            Self::Path | Self::Polygon => {
                let closed = s.starts_with('(');
                let body = if closed {
                    framed(s, '(', ')')?
                } else if self == Self::Path {
                    framed(s, '[', ']')?
                } else {
                    return Err(invalid());
                };
                let points = points(framed(body, '(', ')')?).collect::<Result<_, _>>()?;
                if self == Self::Path {
                    Geometry::Path(PgPath { points, closed })
                } else {
                    Geometry::Polygon(PgPolygon { points })
                }
            },
        })
    }
}
