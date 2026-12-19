//! Typed indices and contiguous storage indexed in their own domain.

use std::marker::PhantomData;
use std::ops::{Index, IndexMut};
use std::slice;

/// Conversion between a typed handle and its zero-based index. `u32::MAX` is
/// not representable by niche-optimized handles and must not be passed to them.
pub trait PodU32: Copy {
    fn from_u32(index: u32) -> Self;
    fn to_u32(self) -> u32;

    #[inline]
    fn index(self) -> usize {
        self.to_u32() as usize
    }
}

impl PodU32 for u32 {
    fn from_u32(index: u32) -> Self {
        index
    }

    fn to_u32(self) -> u32 {
        self
    }
}

/// Optional handles in mixed word records. Store `Option<I>` directly in typed storage.
pub mod optional {
    use super::PodU32;

    /// A zero-based handle whose index domain excludes `u32::MAX`.
    ///
    /// ```compile_fail
    /// jai_core::index::optional::pack(Some(0u32));
    /// ```
    pub trait Handle: PodU32 {}

    const ABSENT: u32 = u32::MAX;

    /// Preserve the zero-based index for present handles; encode absence as `u32::MAX`.
    pub fn pack<I: Handle>(id: Option<I>) -> u32 {
        id.map_or(ABSENT, PodU32::to_u32)
    }

    /// Decode a word produced by [`pack`] for the same handle type.
    pub fn unpack<I: Handle>(word: u32) -> Option<I> {
        (word != ABSENT).then(|| I::from_u32(word))
    }
}

/// Define a four-byte index whose `Option` also occupies four bytes.
/// Choose `ordered` only if numerical order is meaningful outside the table.
///
/// ```compile_fail
/// use jai_core::define_index;
/// define_index!(pub struct TypeId, unordered);
/// fn needs_order<T: Ord>() {}
/// needs_order::<TypeId>();
/// ```
#[macro_export]
macro_rules! define_index {
    ($(#[$meta:meta])* $vis:vis struct $name:ident, ordered $(;)?) => {
        $crate::define_index!(@impl #[derive(PartialOrd, Ord)] $(#[$meta])* $vis struct $name);
    };
    ($(#[$meta:meta])* $vis:vis struct $name:ident, unordered $(;)?) => {
        $crate::define_index!(@impl $(#[$meta])* $vis struct $name);
    };
    (@impl $(#[$meta:meta])* $vis:vis struct $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash)]
        #[repr(transparent)]
        $vis struct $name(::core::num::NonZeroU32);

        impl $name {
            /// Construct from a zero-based index. Panics on `u32::MAX`.
            #[inline]
            pub const fn from_u32(index: u32) -> Self {
                match ::core::num::NonZeroU32::new(index.wrapping_add(1)) {
                    Some(raw) => Self(raw),
                    None => panic!("index exceeds the handle domain"),
                }
            }

            /// Return the zero-based index (not the encoded niche value).
            #[inline]
            pub const fn to_u32(self) -> u32 {
                self.0.get() - 1
            }

            /// Return the offset into a collection keyed by this handle.
            #[inline]
            pub const fn index(self) -> usize {
                self.to_u32() as usize
            }
        }

        impl $crate::PodU32 for $name {
            #[inline]
            fn from_u32(index: u32) -> Self { Self::from_u32(index) }
            #[inline]
            fn to_u32(self) -> u32 { self.to_u32() }
        }

        impl $crate::index::optional::Handle for $name {}

        impl ::core::fmt::Debug for $name {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                f.debug_tuple(stringify!($name)).field(&self.to_u32()).finish()
            }
        }

        const _: () = assert!(::core::mem::size_of::<Option<$name>>() == 4);
    };
}

/// Append-only index assignment backed by a `Vec<T>`.
pub type IndexVec<I, T> = Indexed<I, T, Vec<T>>;
/// Shared borrowed view of the same indices, without copying or casting.
pub type IndexSlice<'a, I, T> = Indexed<I, T, &'a [T]>;
/// Mutably borrowed view; the borrow cannot add or remove entries.
pub type IndexSliceMut<'a, I, T> = Indexed<I, T, &'a mut [T]>;

/// Shared implementation of the owned and borrowed indexed collections.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct Indexed<I, T, S> {
    storage: S,
    marker: PhantomData<fn(I) -> T>,
}

impl<I, T, S> Indexed<I, T, S> {
    /// Associate storage with an index domain. The first element has index zero.
    pub const fn from_storage(storage: S) -> Self {
        Self {
            storage,
            marker: PhantomData,
        }
    }
}

impl<I, T> IndexVec<I, T> {
    pub const fn new() -> Self {
        Self::from_storage(Vec::new())
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self::from_storage(Vec::with_capacity(capacity))
    }

    pub fn push(&mut self, value: T) -> I
    where
        I: PodU32,
    {
        let index = I::from_u32(u32::try_from(self.len()).expect("typed index overflow"));
        self.storage.push(value);
        index
    }

    pub fn as_index_slice(&self) -> IndexSlice<'_, I, T> {
        Indexed::from_storage(self.as_slice())
    }

    pub fn as_index_slice_mut(&mut self) -> IndexSliceMut<'_, I, T> {
        Indexed::from_storage(self.as_mut_slice())
    }

    pub fn into_vec(self) -> Vec<T> {
        self.storage
    }
}

impl<I, T> Default for IndexVec<I, T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<I, T, S: AsRef<[T]>> Indexed<I, T, S> {
    pub fn as_slice(&self) -> &[T] {
        self.storage.as_ref()
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    pub fn get(&self, index: I) -> Option<&T>
    where
        I: PodU32,
    {
        self.as_slice().get(index.index())
    }

    pub fn iter(&self) -> slice::Iter<'_, T> {
        self.as_slice().iter()
    }

    pub fn iter_enumerated(&self) -> impl ExactSizeIterator<Item = (I, &T)> + DoubleEndedIterator
    where
        I: PodU32,
    {
        self.iter().enumerate().map(|(index, value)| {
            (
                I::from_u32(u32::try_from(index).expect("typed index overflow")),
                value,
            )
        })
    }
}

impl<I, T, S: AsMut<[T]>> Indexed<I, T, S> {
    pub fn as_mut_slice(&mut self) -> &mut [T] {
        self.storage.as_mut()
    }

    pub fn get_mut(&mut self, index: I) -> Option<&mut T>
    where
        I: PodU32,
    {
        self.as_mut_slice().get_mut(index.index())
    }
}

impl<I: PodU32, T, S: AsRef<[T]>> Index<I> for Indexed<I, T, S> {
    type Output = T;

    fn index(&self, index: I) -> &T {
        &self.as_slice()[index.index()]
    }
}

impl<I: PodU32, T, S: AsRef<[T]> + AsMut<[T]>> IndexMut<I> for Indexed<I, T, S> {
    fn index_mut(&mut self, index: I) -> &mut T {
        &mut self.as_mut_slice()[index.index()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    define_index!(struct DeclId, ordered);

    #[test]
    fn optional_words_preserve_zero_and_last_index() {
        for word in [0, u32::MAX - 1] {
            let id = DeclId::from_u32(word);
            assert_eq!(optional::pack(Some(id)), word);
            assert_eq!(optional::unpack(word), Some(id));
        }
        assert_eq!(optional::pack::<DeclId>(None), u32::MAX);
        assert_eq!(optional::unpack::<DeclId>(u32::MAX), None);
    }

    #[test]
    fn typed_borrow_preserves_ids() {
        let mut values = IndexVec::<DeclId, _>::default();
        assert!(values.is_empty());
        let first = values.push("first");
        let second = values.push("second");
        assert!(first < second);
        assert_eq!(first.index(), 0);
        assert_eq!(second.to_u32(), 1);
        assert_eq!(DeclId::from_u32(u32::MAX - 1).to_u32(), u32::MAX - 1);
        *values.as_index_slice_mut().get_mut(second).unwrap() = "edited";
        let view = values.as_index_slice();
        assert_eq!(
            view.iter_enumerated().next_back(),
            Some((second, &"edited"))
        );
        assert_eq!(view.get(DeclId::from_u32(2)), None);
    }
}
