//! Type-directed binary frames and canonical PostgreSQL text for geometric values.
use std::fmt;
use std::sync::Arc;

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

const fn invalid() -> Failure {
    Failure::Protocol("invalid PostgreSQL geometric field")
}

fn unpack_vertices(bytes: &[u8]) -> Result<Arc<[PgPoint]>, Failure> {
    let (count, data) = bytes.split_first_chunk::<4>().ok_or_else(invalid)?;
    let count = i32::from_be_bytes(*count);
    if count <= 0 || usize::try_from(count).ok().and_then(|n| n.checked_mul(16)) != Some(data.len())
    {
        return Err(invalid());
    }
    let (words, _) = data.as_chunks::<8>();
    Ok(words
        .iter()
        .copied()
        .map(f64::from_be_bytes)
        .array_chunks::<2>()
        .map(|[x, y]| PgPoint { x, y })
        .collect())
}

impl PgPath {
    pub(super) fn unpack(bytes: &[u8]) -> Result<Self, Failure> {
        let (&flag, data) = bytes.split_first().ok_or_else(invalid)?;
        Ok(Self {
            points: unpack_vertices(data)?,
            closed: flag != 0,
        })
    }
}

impl PgPolygon {
    pub(super) fn unpack(bytes: &[u8]) -> Result<Self, Failure> {
        Ok(Self {
            points: unpack_vertices(bytes)?,
        })
    }
}

impl Kind {
    pub(crate) fn unpack(self, bytes: &[u8]) -> Result<Geometry, Failure> {
        fn fixed<const N: usize>(bytes: &[u8]) -> Result<[f64; N], Failure> {
            let (words, []) = bytes.as_chunks::<8>() else {
                return Err(invalid());
            };
            Ok(words
                .as_array::<N>()
                .ok_or_else(invalid)?
                .map(f64::from_be_bytes))
        }
        Ok(match self {
            Self::Point => {
                let [x, y] = fixed(bytes)?;
                Geometry::Point(PgPoint { x, y })
            },
            Self::Line => {
                let [a, b, c] = fixed(bytes)?;
                Geometry::Line(PgLine { a, b, c })
            },
            Self::Circle => {
                let [x, y, radius] = fixed(bytes)?;
                Geometry::Circle(PgCircle {
                    center: PgPoint { x, y },
                    radius,
                })
            },
            Self::Segment => {
                let [x1, y1, x2, y2] = fixed(bytes)?;
                Geometry::Segment(PgLineSegment {
                    start: PgPoint { x: x1, y: y1 },
                    end: PgPoint { x: x2, y: y2 },
                })
            },
            Self::Box => {
                let [x1, y1, x2, y2] = fixed(bytes)?;
                Geometry::Box(PgBox {
                    lower: PgPoint { x: x2, y: y2 },
                    upper: PgPoint { x: x1, y: y1 },
                })
            },
            Self::Path => Geometry::Path(PgPath::unpack(bytes)?),
            Self::Polygon => Geometry::Polygon(PgPolygon::unpack(bytes)?),
        })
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

#[cfg(test)]
mod tests {
    use super::{Failure, Kind, PgPath, PgPolygon};

    #[test]
    fn vertex_frames_require_exact_counts_and_only_paths_have_flags() {
        let polygon = [1_i32.to_be_bytes().as_slice(), &[0; 16]].concat();
        let path = [[2_u8].as_slice(), &polygon].concat();
        let vertices = PgPolygon::unpack(&polygon).expect("one polygon vertex");
        let closed = PgPath::unpack(&path).expect("one closed path vertex");
        assert!(closed.closed && closed.points == vertices.points);
        assert!(matches!(
            PgPath::unpack(&polygon),
            Err(Failure::Protocol(_))
        ));
        assert!(matches!(
            PgPolygon::unpack(&path),
            Err(Failure::Protocol(_))
        ));
        assert!(Kind::Polygon.unpack(&0_i32.to_be_bytes()).is_err());
        assert!(Kind::Path.unpack(&[0, 0, 0, 0, 1]).is_err());
    }

    #[test]
    fn fixed_frames_reject_partial_and_surplus_coordinates() {
        assert!(Kind::Point.unpack(&[0; 15]).is_err());
        assert!(Kind::Point.unpack(&[0; 17]).is_err());
        assert!(Kind::Point.unpack(&[0; 24]).is_err());
    }
}
