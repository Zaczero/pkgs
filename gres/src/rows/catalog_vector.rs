//! PostgreSQL catalog vectors are dense, zero-based, one-dimensional integer collections, including when empty.
use std::fmt;

use bytes::{BufMut as _, BytesMut};
use pyo3::prelude::*;
use pyo3::types::PyTuple;

use crate::failure::Failure;
use crate::rows::{Fields, WireValue};
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Int2,
    Oid,
}
pub(crate) enum Vector {
    Int2(Vec<i16>),
    Oid(Vec<u32>),
}
impl Kind {
    pub(crate) const fn element(self) -> u32 {
        match self {
            Self::Int2 => 21,
            Self::Oid => 26,
        }
    }
    /// Array wire words: rank, null flag, element OID, axis length and subscript origin.
    pub(crate) fn header(self, count: usize) -> Result<[[u8; 4]; 5], Failure> {
        let count = i32::try_from(count)
            .map_err(|_| Failure::Encoding("too many catalog vector members"))?;
        Ok([
            1_i32.to_be_bytes(),
            0_i32.to_be_bytes(),
            self.element().to_be_bytes(),
            count.to_be_bytes(),
            0_i32.to_be_bytes(),
        ])
    }
    /// Return the admitted vector length and field cursor. Unlike an array, an empty vector still has rank one.
    pub(crate) fn fields(self, data: &[u8]) -> Result<(usize, Fields<'_>), Failure> {
        let mut f = Fields(data);
        let bad = Failure::Protocol("invalid catalog vector header");
        if f.oid()? != 1 || f.oid()? != 0 || f.oid()? != self.element() {
            return Err(bad);
        }
        let n = f.oid()? as usize;
        if f.oid()? != 0 || n > f.0.len() / 4 {
            return Err(bad);
        }
        Ok((n, f))
    }
    pub(crate) fn bind(self, value: &Bound<'_, PyAny>) -> PyResult<Vector> {
        match self {
            Self::Int2 => value.extract().map(Vector::Int2),
            Self::Oid => value.extract().map(Vector::Oid),
        }
        .map_err(|_| {
            Failure::Encoding("catalog vector needs a sequence of integers in its element range")
                .python(false, false)
        })
    }
    pub(crate) fn parse(self, s: &str) -> Result<Vector, Failure> {
        let bad = |_| Failure::Decoding("invalid catalog vector text");
        match self {
            Self::Int2 => s
                .split_ascii_whitespace()
                .map(str::parse)
                .collect::<Result<_, _>>()
                .map(Vector::Int2)
                .map_err(bad),
            Self::Oid => s
                .split_ascii_whitespace()
                .map(str::parse)
                .collect::<Result<_, _>>()
                .map(Vector::Oid)
                .map_err(bad),
        }
    }
    pub(crate) fn members<'a, T: WireValue<'a>>(
        self,
        data: &'a [u8],
        mut push: impl FnMut(T),
    ) -> Result<(), Failure> {
        let (n, mut f) = self.fields(data)?;
        for _ in 0..n {
            push(T::parse(
                f.value()?
                    .ok_or(Failure::Protocol("NULL catalog vector member"))?,
            )?);
        }
        f.finish()
    }
    pub(crate) fn unpack(self, data: &[u8]) -> Result<Vector, Failure> {
        match self {
            Self::Int2 => {
                let mut v = Vec::new();
                self.members(data, |x| v.push(x))?;
                Ok(Vector::Int2(v))
            },
            Self::Oid => {
                let mut v = Vec::new();
                self.members(data, |x| v.push(x))?;
                Ok(Vector::Oid(v))
            },
        }
    }
}
impl Vector {
    /// Largest payload per member: 10 decimal digits and a separator for an OID.
    pub(crate) const fn text_bound(&self) -> usize {
        match self {
            Self::Int2(v) => v.len().saturating_mul(7),
            Self::Oid(v) => v.len().saturating_mul(11),
        }
    }

    /// Stream decimal members into the Bind payload, stopping before the next formatted fragment exceeds the field budget.
    pub(crate) fn write_text(&self, out: &mut BytesMut, limit: Option<u32>) -> Result<(), Failure> {
        use fmt::Write as _;
        struct Limited<'a> {
            out: &'a mut BytesMut,
            left: usize,
        }
        impl fmt::Write for Limited<'_> {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                self.left = self.left.checked_sub(s.len()).ok_or(fmt::Error)?;
                self.out.extend_from_slice(s.as_bytes());
                Ok(())
            }
        }
        if let Some(n) = limit {
            write!(
                &mut Limited {
                    out,
                    left: n as usize
                },
                "{self}"
            )
            .map_err(|_| Failure::Encoding("field exceeds max_value_bytes"))
        } else {
            write!(out, "{self}").expect("buffer formatting");
            Ok(())
        }
    }
    pub(crate) fn binary(&self, out: &mut BytesMut, limit: Option<u32>) -> Result<(), Failure> {
        let (kind, n) = match self {
            Self::Int2(v) => (Kind::Int2, v.len()),
            Self::Oid(v) => (Kind::Oid, v.len()),
        };
        let header = kind.header(n)?;
        let width = match kind {
            Kind::Int2 => 6,
            Kind::Oid => 8,
        };
        super::field::admit_size(
            size_of_val(&header).saturating_add(n.saturating_mul(width)),
            limit,
        )?;
        out.extend_from_slice(header.as_flattened());
        match self {
            Self::Int2(v) => {
                for &item in v {
                    out.put_i32(2);
                    out.put_i16(item);
                }
            },
            Self::Oid(v) => {
                for &item in v {
                    out.put_i32(4);
                    out.put_u32(item);
                }
            },
        }
        Ok(())
    }
}
impl fmt::Display for Vector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn write<T: fmt::Display>(f: &mut fmt::Formatter<'_>, v: &[T]) -> fmt::Result {
            for (i, n) in v.iter().enumerate() {
                if i != 0 {
                    f.write_str(" ")?;
                }
                write!(f, "{n}")?;
            }
            Ok(())
        }
        match self {
            Self::Int2(v) => write(f, v),
            Self::Oid(v) => write(f, v),
        }
    }
}
impl<'py> IntoPyObject<'py> for Vector {
    type Target = PyTuple;
    type Output = Bound<'py, PyTuple>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        match self {
            Self::Int2(v) => PyTuple::new(py, v),
            Self::Oid(v) => PyTuple::new(py, v),
        }
    }
}
