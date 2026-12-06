//! Owning pgvector values and the conversions shared by SQL rows and columnar interchange.
mod dense;
pub(crate) mod sparse;
use std::fmt::{self, Write as _};

use bytes::{BufMut as _, BytesMut};
pub(crate) use dense::{HalfVector, Vector};
use half::f16;
use pyo3::prelude::*;
pub(crate) use sparse::SparseVector;

use crate::failure::Failure;
use crate::rows::field::admit_size;

/// An explicitly inlined embedding carries its extension type, unlike an ordinary SQL parameter.
pub(crate) fn carrier_type(value: &Bound<'_, PyAny>) -> Option<&'static str> {
    if value.is_instance_of::<Vector>() {
        Some(Precision::Single.name())
    } else if value.is_instance_of::<HalfVector>() {
        Some(Precision::Half.name())
    } else if value.is_instance_of::<SparseVector>() {
        Some("sparsevec")
    } else {
        None
    }
}
/// Identify a pgvector-python class on a failed bind, without importing pgvector or invoking a conversion.
fn is_pgvector_python(value: &Bound<'_, PyAny>, module: &str, name: &str) -> bool {
    let ty = value.get_type();
    ty.module()
        .is_ok_and(|found| found.to_str().is_ok_and(|found| found == module))
        && ty
            .name()
            .is_ok_and(|found| found.to_str().is_ok_and(|found| found == name))
}

/// Component width belongs to the catalog-proven pgvector base type, not to its local OID.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Precision {
    Single,
    Half,
}
#[derive(IntoPyObject)]
pub(crate) enum Dense {
    #[pyo3(transparent)]
    Single(Vector),
    #[pyo3(transparent)]
    Half(HalfVector),
}
impl Precision {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Single => "vector",
            Self::Half => "halfvec",
        }
    }
    pub(crate) fn bind(self, v: &Bound<'_, PyAny>) -> PyResult<Dense> {
        match self {
            Self::Single => Vector::new(v).map(Dense::Single),
            Self::Half => HalfVector::new(v).map(Dense::Half).map_err(|error| {
                if is_pgvector_python(v, "pgvector.halfvec", "HalfVector") {
                    Failure::Encoding(
                        "for pgvector-python HalfVector v, pass gres.HalfVector(v.to_numpy())",
                    )
                    .python(false, false)
                } else {
                    error
                }
            }),
        }
    }
    /// Validate a complete binary envelope before exposing any component to the consumer.
    pub(crate) fn components(
        self,
        wire: &[u8],
    ) -> Result<impl ExactSizeIterator<Item = Result<f32, Failure>> + '_, Failure> {
        let bad = || Failure::Protocol("invalid pgvector header or dimension");
        let (header, data) = wire.split_first_chunk::<4>().ok_or_else(bad)?;
        let &[a, b, 0, 0] = header else {
            return Err(bad());
        };
        let n = usize::try_from(i16::from_be_bytes([a, b])).map_err(|_| bad())?;
        let width = match self {
            Self::Single => 4,
            Self::Half => 2,
        };
        if n == 0 || data.len() != n.wrapping_mul(width) {
            return Err(bad());
        }
        Ok(data.chunks_exact(width).map(move |b| {
            let x = match self {
                Self::Single => f32::from_be_bytes(b.try_into().expect("float32 width")),
                Self::Half => f16::from_be_bytes(b.try_into().expect("float16 width")).to_f32(),
            };
            if x.is_finite() {
                Ok(x)
            } else {
                Err(Failure::Protocol("nonfinite pgvector component"))
            }
        }))
    }
    pub(crate) fn unpack(self, b: &[u8]) -> Result<Dense, Failure> {
        let values = self.components(b)?;
        self.collect(values)
    }
    pub(crate) fn parse(self, b: &[u8]) -> Result<Dense, Failure> {
        let bad = || Failure::Decoding("invalid pgvector text");
        let body = str::from_utf8(b)
            .ok()
            .and_then(|s| s.strip_prefix('['))
            .and_then(|s| s.strip_suffix(']'))
            .ok_or_else(bad)?;
        self.collect(body.split(',').map(|s| {
            s.parse::<f32>()
                .ok()
                .filter(|v| v.is_finite())
                .ok_or_else(bad)
        }))
    }
    fn collect(self, values: impl Iterator<Item = Result<f32, Failure>>) -> Result<Dense, Failure> {
        Ok(match self {
            Self::Single => Dense::Single(Vector::from_data(values.collect::<Result<_, _>>()?)),
            Self::Half => Dense::Half(HalfVector::from_data(
                values
                    .map(|x| {
                        x.and_then(|x| {
                            let h = f16::from_f32(x);
                            if h.is_finite() {
                                Ok(h)
                            } else {
                                Err(Failure::Decoding("halfvec component exceeds float16 range"))
                            }
                        })
                    })
                    .collect::<Result<_, _>>()?,
            )),
        })
    }
}
pub(crate) fn header(n: usize) -> Result<[u8; 4], Failure> {
    let n = i16::try_from(n)
        .ok()
        .filter(|&n| n > 0)
        .ok_or(Failure::Encoding(
            "pgvector dimensions must be positive and fit its signed 16-bit wire field",
        ))?;
    let [a, b] = n.to_be_bytes();
    Ok([a, b, 0, 0])
}
impl Dense {
    pub(crate) fn wire_len(&self) -> usize {
        let payload = match self {
            Self::Single(v) => size_of_val(v.data.as_ref()),
            Self::Half(v) => size_of_val(v.data.as_ref()),
        };
        4_usize.saturating_add(payload)
    }

    pub(crate) fn write(&self, out: &mut BytesMut, limit: Option<u32>) -> Result<(), Failure> {
        match self {
            Self::Single(v) => {
                let header = header(v.data.len())?;
                admit_size(self.wire_len(), limit)?;
                out.extend_from_slice(&header);
                for &x in v.data.iter() {
                    out.put_f32(x);
                }
            },
            Self::Half(v) => {
                let header = header(v.data.len())?;
                admit_size(self.wire_len(), limit)?;
                out.extend_from_slice(&header);
                for x in v.data.iter() {
                    out.put_u16(x.to_bits());
                }
            },
        }
        Ok(())
    }
    pub(crate) fn visit(&self, mut put: impl FnMut(f32)) {
        match self {
            Self::Single(v) => v.data.iter().copied().for_each(put),
            Self::Half(v) => v.data.iter().for_each(|x| put(x.to_f32())),
        }
    }
}
impl fmt::Display for Dense {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn write(f: &mut fmt::Formatter<'_>, it: impl Iterator<Item = f32>) -> fmt::Result {
            f.write_char('[')?;
            for (i, x) in it.enumerate() {
                if i != 0 {
                    f.write_char(',')?;
                }
                write!(f, "{x}")?;
            }
            f.write_char(']')
        }
        match self {
            Self::Single(v) => write(f, v.data.iter().copied()),
            Self::Half(v) => write(f, v.data.iter().map(|v| v.to_f32())),
        }
    }
}
