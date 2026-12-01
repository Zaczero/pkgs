//! Structural Arrow layouts for PostgreSQL's two-dimensional geometric types, with no PostGIS metadata or CRS.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, Float64Builder};
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, LargeListArray, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBufferBuilder};
use arrow_schema::{DataType, Field, Fields};

use super::lists::ListSpan;
use crate::failure::Failure;
use crate::geometric::{Geometry, Kind, PgLine, PgPoint};
pub(crate) const TYPE: &str = "gres.geometric.type";
fn fields(k: Kind) -> Fields {
    let double = |name| Field::new(name, DataType::Float64, false);
    let point = |name| Field::new(name, DataType::Struct(fields(Kind::Point)), false);
    let points = || {
        Field::new(
            "points",
            DataType::LargeList(Arc::new(point("item"))),
            false,
        )
    };
    match k {
        Kind::Point => vec![double("x"), double("y")],
        Kind::Line => vec![double("a"), double("b"), double("c")],
        Kind::Circle => vec![point("center"), double("radius")],
        Kind::Box => vec![point("lower"), point("upper")],
        Kind::Segment => vec![point("start"), point("end")],
        Kind::Path => vec![points(), Field::new("closed", DataType::Boolean, false)],
        Kind::Polygon => vec![points()],
    }
    .into()
}
pub(super) fn field(name: &str, k: Kind) -> Field {
    Field::new(name, DataType::Struct(fields(k)), true)
        .with_metadata(HashMap::from([(TYPE.into(), k.name().into())]))
}
struct Points {
    x: Float64Builder,
    y: Float64Builder,
    valid: NullBufferBuilder,
}
impl Points {
    fn new() -> Self {
        Self {
            x: Float64Builder::new(),
            y: Float64Builder::new(),
            valid: NullBufferBuilder::new(0),
        }
    }
    fn append(&mut self, p: Option<PgPoint>) {
        self.x.append_option(p.map(|p| p.x));
        self.y.append_option(p.map(|p| p.y));
        self.valid.append(p.is_some());
    }
    fn finish(&mut self) -> ArrayRef {
        Arc::new(StructArray::new(
            fields(Kind::Point),
            vec![Arc::new(self.x.finish()), Arc::new(self.y.finish())],
            self.valid.finish(),
        ))
    }
}
enum Parts {
    Point(Points),
    Line([Float64Builder; 3]),
    Pair(Points, Points),
    Circle(Points, Float64Builder),
    Vertices(Points, OffsetBufferBuilder<i64>, Option<BooleanBuilder>),
}
pub(super) struct Builder {
    k: Kind,
    parts: Parts,
    valid: NullBufferBuilder,
}
impl Builder {
    pub(super) fn new(k: Kind) -> Self {
        let parts = match k {
            Kind::Point => Parts::Point(Points::new()),
            Kind::Line => Parts::Line(Default::default()),
            Kind::Circle => Parts::Circle(Points::new(), Float64Builder::new()),
            Kind::Box | Kind::Segment => Parts::Pair(Points::new(), Points::new()),
            Kind::Polygon | Kind::Path => Parts::Vertices(
                Points::new(),
                OffsetBufferBuilder::new(0),
                (k == Kind::Path).then(BooleanBuilder::new),
            ),
        };
        Self {
            k,
            parts,
            valid: NullBufferBuilder::new(0),
        }
    }
    pub(super) fn append(&mut self, g: Option<&Geometry>) {
        macro_rules! variant {
            ($name:ident) => {
                g.map(|g| {
                    let Geometry::$name(v) = g else {
                        unreachable!("admitted geometric kind")
                    };
                    v
                })
            };
        }
        match &mut self.parts {
            Parts::Point(p) => {
                p.append(variant!(Point).copied());
                return;
            },
            Parts::Line([a, b, c]) => {
                let v = variant!(Line);
                a.append_option(v.map(|s| s.a));
                b.append_option(v.map(|s| s.b));
                c.append_option(v.map(|s| s.c));
            },
            Parts::Circle(p, r) => {
                let v = variant!(Circle);
                p.append(v.map(|s| s.center));
                r.append_option(v.map(|s| s.radius));
            },
            Parts::Pair(a, b) => {
                let pair = g.map(|v| match v {
                    Geometry::Segment(s) => (s.start, s.end),
                    Geometry::Box(s) => (s.lower, s.upper),
                    Geometry::Point(_)
                    | Geometry::Line(_)
                    | Geometry::Path(_)
                    | Geometry::Polygon(_)
                    | Geometry::Circle(_) => unreachable!("pair geometry"),
                });
                a.append(pair.map(|p| p.0));
                b.append(pair.map(|p| p.1));
            },
            Parts::Vertices(p, o, closed) => {
                let vs = closed.as_mut().map_or_else(
                    || variant!(Polygon).map(|s| &s.points),
                    |closed| {
                        let v = variant!(Path);
                        closed.append_option(v.map(|s| s.closed));
                        v.map(|s| &s.points)
                    },
                );
                o.push_length(vs.map_or(0, |v| v.len()));
                if let Some(vs) = vs {
                    for &pt in vs.iter() {
                        p.append(Some(pt));
                    }
                }
            },
        }
        self.valid.append(g.is_some());
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        let f = fields(self.k);
        let valid = self.valid.finish();
        let children: Vec<ArrayRef> = match &mut self.parts {
            Parts::Point(p) => return p.finish(),
            Parts::Line([a, b, c]) => vec![
                Arc::new(a.finish()),
                Arc::new(b.finish()),
                Arc::new(c.finish()),
            ],
            Parts::Circle(p, r) => vec![p.finish(), Arc::new(r.finish())],
            Parts::Pair(a, b) => vec![a.finish(), b.finish()],
            Parts::Vertices(p, o, closed) => {
                let DataType::LargeList(item) = f.first().expect("point list").data_type() else {
                    unreachable!()
                };
                let list = LargeListArray::new(
                    Arc::clone(item),
                    std::mem::replace(o, OffsetBufferBuilder::new(0)).finish(),
                    p.finish(),
                    valid.clone(),
                );
                let mut v: Vec<ArrayRef> = vec![Arc::new(list)];
                if let Some(b) = closed {
                    v.push(Arc::new(b.finish()));
                }
                v
            },
        };
        Arc::new(StructArray::new(f, children, valid))
    }
}
/// Child validity is checked only for a present SQL parent. Slices retain their own coordinate origins.
struct PointView<'a> {
    parent: &'a StructArray,
    x: &'a Float64Array,
    y: &'a Float64Array,
}
fn child<'a, T: Array + 'static>(a: &'a StructArray, key: &str) -> Option<&'a T> {
    a.column_by_name(key)?.as_any().downcast_ref()
}
fn number(a: &Float64Array, i: usize) -> Result<f64, Failure> {
    if a.is_null(i) {
        Err(Failure::Encoding("geometric ordinates cannot be NULL"))
    } else {
        Ok(a.value(i))
    }
}
impl<'a> PointView<'a> {
    fn new(a: &'a StructArray) -> Option<Self> {
        Some(Self {
            parent: a,
            x: child(a, "x")?,
            y: child(a, "y")?,
        })
    }
    fn write(&self, i: usize, mut put: impl FnMut(&[u8])) -> Result<(), Failure> {
        if self.parent.is_null(i) {
            return Err(Failure::Encoding("geometric point cannot be NULL"));
        }
        put(&number(self.x, i)?.to_be_bytes());
        put(&number(self.y, i)?.to_be_bytes());
        Ok(())
    }
}
enum Input<'a> {
    Point(PointView<'a>),
    Line([&'a Float64Array; 3]),
    Pair(PointView<'a>, PointView<'a>),
    Circle(PointView<'a>, &'a Float64Array),
    Vertices(
        &'a ArrayRef,
        ListSpan<'a>,
        PointView<'a>,
        Option<&'a BooleanArray>,
    ),
}
pub(crate) struct Reader<'a>(Input<'a>);
impl<'a> Reader<'a> {
    pub(crate) fn new(a: &'a ArrayRef, k: Kind) -> Option<Self> {
        let a = a.as_any().downcast_ref::<StructArray>()?;
        let point = |name| PointView::new(child(a, name)?);
        Some(Self(match k {
            Kind::Point => Input::Point(PointView::new(a)?),
            Kind::Line => Input::Line([child(a, "a")?, child(a, "b")?, child(a, "c")?]),
            Kind::Circle => Input::Circle(point("center")?, child(a, "radius")?),
            Kind::Segment => Input::Pair(point("start")?, point("end")?),
            Kind::Box => Input::Pair(point("upper")?, point("lower")?),
            Kind::Path | Kind::Polygon => {
                let list = a.column_by_name("points")?;
                let (span, items) = ListSpan::borrow(list)?;
                Input::Vertices(
                    list,
                    span,
                    PointView::new(items.as_any().downcast_ref()?)?,
                    if k == Kind::Path {
                        Some(child(a, "closed")?)
                    } else {
                        None
                    },
                )
            },
        }))
    }
    pub(crate) fn write(&self, i: usize, mut put: impl FnMut(&[u8])) -> Result<(), Failure> {
        match &self.0 {
            Input::Point(p) => p.write(i, put)?,
            Input::Pair(a, b) => {
                a.write(i, &mut put)?;
                b.write(i, &mut put)?;
            },
            Input::Line([a, b, c]) => {
                let line = PgLine::coefficients(number(a, i)?, number(b, i)?, number(c, i)?)
                    .map_err(Failure::Encoding)?;
                for v in [line.a, line.b, line.c] {
                    put(&v.to_be_bytes());
                }
            },
            Input::Circle(p, r) => {
                p.write(i, &mut put)?;
                put(&number(r, i)?.to_be_bytes());
            },
            Input::Vertices(list, span, p, closed) => {
                if list.is_null(i) {
                    return Err(Failure::Encoding("geometric point list cannot be NULL"));
                }
                if let Some(c) = closed {
                    if c.is_null(i) {
                        return Err(Failure::Encoding("path closure cannot be NULL"));
                    }
                    put(&[u8::from(c.value(i))]);
                }
                let range = span.range(i);
                put(&i32::try_from(range.len())
                    .map_err(|_| Failure::Encoding("too many geometric points"))?
                    .to_be_bytes());
                for j in range {
                    p.write(j, &mut put)?;
                }
            },
        }
        Ok(())
    }
}
/// Nullability declarations may differ, but never discard a nested logical annotation or attribute.
pub(crate) fn accepts(f: &Field, k: Kind) -> bool {
    fn compatible(a: &Field, b: &Field) -> bool {
        a.name() == b.name()
            && a.metadata() == b.metadata()
            && match (a.data_type(), b.data_type()) {
                (DataType::Struct(fs), DataType::Struct(gs)) => {
                    fs.len() == gs.len() && fs.iter().zip(gs).all(|(a, b)| compatible(a, b))
                },
                (
                    DataType::List(a) | DataType::LargeList(a) | DataType::FixedSizeList(a, _),
                    DataType::LargeList(b),
                ) => compatible(&a.as_ref().clone().with_name(b.name()), b),
                (x, y) => x == y,
            }
    }
    let DataType::Struct(fs) = f.data_type() else {
        return false;
    };
    let gs = fields(k);
    fs.len() == gs.len() && fs.iter().zip(&gs).all(|(a, b)| compatible(a, b))
}
