//! Fixed-width COPY cells: one null test and one big-endian copy per value, with the kernel chosen once per column.
use arrow_array::{Array as _, ArrowPrimitiveType, PrimitiveArray};
use arrow_buffer::{ArrowNativeType, NullBuffer};

use super::{Column, Input, WireChunks};
use crate::rows::{Codec, Integer};

const NULL: [u8; 4] = (-1_i32).to_be_bytes();

/// Native storage whose wire form is its big-endian bytes behind a constant length prefix.
trait Fixed<const N: usize>: Copy {
    const PREFIX: [u8; 4];
    fn wire(self) -> [u8; N];
}
macro_rules! fixed {
    ($($t:ty => $n:literal),*) => {$(
        impl Fixed<$n> for $t {
            const PREFIX: [u8; 4] = [0, 0, 0, $n];
            fn wire(self) -> [u8; $n] {
                self.to_be_bytes()
            }
        }
    )*};
}
fixed!(i16 => 2, i32 => 4, i64 => 8, f32 => 4, f64 => 8);

/// A primitive column's values and validity, with any Arrow slice offset already applied.
pub(super) struct Plain<'a, T> {
    values: &'a [T],
    nulls: Option<&'a NullBuffer>,
}
impl<'a, T: ArrowNativeType> Plain<'a, T> {
    fn new<P: ArrowPrimitiveType<Native = T>>(array: &'a PrimitiveArray<P>) -> Self {
        Self {
            values: array.values(),
            nulls: array.nulls(),
        }
    }
    fn write<const N: usize>(&self, row: usize, out: &mut WireChunks)
    where
        T: Fixed<N>,
    {
        let chunk = out.tail(NULL.len().wrapping_add(N));
        if self.nulls.is_some_and(|nulls| nulls.is_null(row)) {
            chunk.extend_from_slice(&NULL);
        } else {
            let value = self.values.get(row).expect("row within the admitted batch");
            chunk.extend_from_slice(&T::PREFIX);
            chunk.extend_from_slice(&value.wire());
        }
    }
}

/// How one column writes a cell. Identity-width numeric storage bypasses the general codec dispatch.
pub(super) enum Cell<'a> {
    I16(Plain<'a, i16>),
    I32(Plain<'a, i32>),
    I64(Plain<'a, i64>),
    F32(Plain<'a, f32>),
    F64(Plain<'a, f64>),
    General(&'a Column<'a>),
}
impl<'a> Cell<'a> {
    /// Select the kernel once per column. A width above `max_value_bytes` keeps the general path, which reports it.
    pub(super) fn new(column: &'a Column<'a>, max_value_bytes: Option<u32>) -> Self {
        let fits = |width: u32| max_value_bytes.is_none_or(|max| max >= width);
        match (&column.input, column.codec) {
            (Input::I16(a), Codec::Integer(Integer::I16)) if fits(2) => Self::I16(Plain::new(a)),
            (Input::I32(a), Codec::Integer(Integer::I32)) if fits(4) => Self::I32(Plain::new(a)),
            (Input::I64(a), Codec::Integer(Integer::I64)) if fits(8) => Self::I64(Plain::new(a)),
            (Input::F32(a), Codec::Float4) if fits(4) => Self::F32(Plain::new(a)),
            (Input::F64(a), Codec::Float8) if fits(8) => Self::F64(Plain::new(a)),
            _ => Self::General(column),
        }
    }
    /// Wire bytes of one non-null cell, or an allowance for a column whose width varies.
    pub(super) const fn width(&self) -> usize {
        match self {
            Self::I16(_) => 6,
            Self::I32(_) | Self::F32(_) => 8,
            Self::I64(_) | Self::F64(_) | Self::General(_) => 12,
        }
    }
    /// Write a fixed-width cell, or return the column that needs the general path.
    pub(super) fn write(&self, row: usize, out: &mut WireChunks) -> Option<&'a Column<'a>> {
        match self {
            Self::I16(c) => c.write(row, out),
            Self::I32(c) => c.write(row, out),
            Self::I64(c) => c.write(row, out),
            Self::F32(c) => c.write(row, out),
            Self::F64(c) => c.write(row, out),
            Self::General(column) => return Some(column),
        }
        None
    }
}
