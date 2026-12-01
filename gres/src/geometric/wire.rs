//! Type-directed binary frames and canonical PostgreSQL text for geometric values.
use std::fmt;

use bytes::{BufMut as _, BytesMut};

use super::{Geometry, Kind, PgBox, PgCircle, PgLine, PgLineSegment, PgPath, PgPoint, PgPolygon};
use crate::failure::Failure;
use crate::rows::field::admit_size;

impl Geometry {
    pub(crate) fn wire_len(&self) -> usize {
        match self {
            Self::Point(_) => 16,
            Self::Line(_) | Self::Circle(_) => 24,
            Self::Box(_) | Self::Segment(_) => 32,
            Self::Polygon(p) => 4_usize.saturating_add(16_usize.saturating_mul(p.points.len())),
            Self::Path(p) => 5_usize.saturating_add(16_usize.saturating_mul(p.points.len())),
        }
    }

    pub(crate) fn wire(&self, out: &mut BytesMut, limit: Option<u32>) -> Result<(), Failure> {
        fn point(out: &mut BytesMut, p: PgPoint) {
            out.put_f64(p.x);
            out.put_f64(p.y);
        }
        fn vertices(out: &mut BytesMut, points: &[PgPoint]) -> Result<(), Failure> {
            out.put_i32(
                i32::try_from(points.len())
                    .map_err(|_| Failure::Encoding("too many PostgreSQL geometric points"))?,
            );
            for p in points {
                point(out, *p);
            }
            Ok(())
        }
        if let Some(n) = limit {
            admit_size(self.wire_len(), Some(n))?;
        }
        match self {
            Self::Point(p) => point(out, *p),
            Self::Line(p) => {
                out.put_f64(p.a);
                out.put_f64(p.b);
                out.put_f64(p.c);
            },
            Self::Box(p) => {
                point(out, p.upper);
                point(out, p.lower);
            },
            Self::Segment(p) => {
                point(out, p.start);
                point(out, p.end);
            },
            Self::Circle(p) => {
                point(out, p.center);
                out.put_f64(p.radius);
            },
            Self::Path(p) => {
                out.put_u8(u8::from(p.closed));
                vertices(out, &p.points)?;
            },
            Self::Polygon(p) => vertices(out, &p.points)?,
        }
        Ok(())
    }
}
impl Kind {
    pub(crate) fn unpack(self, bytes: &[u8]) -> Result<Geometry, Failure> {
        let bad = || Failure::Protocol("invalid PostgreSQL geometric field");
        let mut data = bytes;
        let closed = if self == Self::Path {
            let (&flag, rest) = data.split_first().ok_or_else(bad)?;
            data = rest;
            flag != 0
        } else {
            false
        };
        if matches!(self, Self::Path | Self::Polygon) {
            let (n, tail) = data.split_first_chunk::<4>().ok_or_else(bad)?;
            let n = i32::from_be_bytes(*n);
            if n <= 0 || usize::try_from(n).ok().and_then(|v| v.checked_mul(16)) != Some(tail.len())
            {
                return Err(bad());
            }
            data = tail;
        }
        let (chunks, extra) = data.as_chunks::<8>();
        if !extra.is_empty() {
            return Err(bad());
        }
        let mut coords = chunks.iter().copied().map(f64::from_be_bytes);
        let point = |x, y| PgPoint { x, y };
        let value = match self {
            Self::Point => Geometry::Point(point(
                coords.next().ok_or_else(bad)?,
                coords.next().ok_or_else(bad)?,
            )),
            Self::Line => Geometry::Line(PgLine {
                a: coords.next().ok_or_else(bad)?,
                b: coords.next().ok_or_else(bad)?,
                c: coords.next().ok_or_else(bad)?,
            }),
            Self::Circle => Geometry::Circle(PgCircle {
                center: point(
                    coords.next().ok_or_else(bad)?,
                    coords.next().ok_or_else(bad)?,
                ),
                radius: coords.next().ok_or_else(bad)?,
            }),
            Self::Segment | Self::Box => {
                let first = point(
                    coords.next().ok_or_else(bad)?,
                    coords.next().ok_or_else(bad)?,
                );
                let second = point(
                    coords.next().ok_or_else(bad)?,
                    coords.next().ok_or_else(bad)?,
                );
                if self == Self::Box {
                    Geometry::Box(PgBox {
                        lower: second,
                        upper: first,
                    })
                } else {
                    Geometry::Segment(PgLineSegment {
                        start: first,
                        end: second,
                    })
                }
            },
            Self::Path | Self::Polygon => {
                let points = coords
                    .by_ref()
                    .array_chunks::<2>()
                    .map(|[x, y]| point(x, y))
                    .collect();
                if self == Self::Path {
                    Geometry::Path(PgPath { points, closed })
                } else {
                    Geometry::Polygon(PgPolygon { points })
                }
            },
        };
        if coords.next().is_some() {
            return Err(bad());
        }
        Ok(value)
    }
}
impl fmt::Display for Geometry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn sequence(f: &mut fmt::Formatter<'_>, points: &[PgPoint], closed: bool) -> fmt::Result {
            f.write_str(if closed { "(" } else { "[" })?;
            for (i, p) in points.iter().enumerate() {
                if i != 0 {
                    f.write_str(",")?;
                }
                write!(f, "{p}")?;
            }
            f.write_str(if closed { ")" } else { "]" })
        }
        match self {
            Self::Point(p) => p.fmt(f),
            Self::Circle(p) => write!(f, "<{},{}>", p.center, p.radius),
            Self::Line(p) => write!(f, "{{{:?},{:?},{:?}}}", p.a, p.b, p.c),
            Self::Box(p) => write!(f, "{},{}", p.upper, p.lower),
            Self::Segment(p) => write!(f, "[{},{}]", p.start, p.end),
            Self::Path(p) => sequence(f, &p.points, p.closed),
            Self::Polygon(p) => sequence(f, &p.points, true),
        }
    }
}
