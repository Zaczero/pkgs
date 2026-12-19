//! Typed, compact side storage for variable-length lists and fixed records.

use std::marker::PhantomData;
use std::num::{NonZeroU32, NonZeroUsize};

use crate::PodU32;

/// A record's fixed width in `u32` words and its codec. The slice
/// passed to either operation is exactly `WORDS` long and belongs to one record.
pub trait ExtraRecord: Sized {
    const WORDS: NonZeroUsize;
    fn encode(&self, out: &mut [u32]);
    fn decode(words: &[u32]) -> Self;
}

impl<I: PodU32> ExtraRecord for I {
    const WORDS: NonZeroUsize = NonZeroUsize::MIN;

    fn encode(&self, out: &mut [u32]) {
        out[0] = self.to_u32();
    }

    fn decode(words: &[u32]) -> Self {
        I::from_u32(words[0])
    }
}

macro_rules! extra_handle {
    ($name:ident) => {
        #[repr(transparent)]
        pub struct $name<T>(NonZeroU32, PhantomData<fn() -> T>);

        impl<T> Copy for $name<T> {}
        impl<T> Clone for $name<T> {
            fn clone(&self) -> Self {
                *self
            }
        }

        impl<T> $name<T> {
            fn at(offset: usize) -> Self {
                let offset = u32::try_from(offset + 1).expect("extra buffer offset overflow");
                Self(
                    NonZeroU32::new(offset).expect("nonzero offset"),
                    PhantomData,
                )
            }

            fn offset(self) -> usize {
                (self.0.get() - 1) as usize
            }

            /// Encode an optional handle for storage in a single `u32` payload word.
            pub const fn to_packed(handle: Option<Self>) -> u32 {
                match handle {
                    Some(handle) => handle.0.get(),
                    None => 0,
                }
            }

            /// Decode a payload word written by `to_packed`. Nonzero words must
            /// come from the same buffer and record type as the subsequent read.
            pub const fn from_packed(word: u32) -> Option<Self> {
                match NonZeroU32::new(word) {
                    Some(offset) => Some(Self(offset, PhantomData)),
                    None => None,
                }
            }
        }

        const _: () = assert!(size_of::<Option<$name<u32>>>() == 4);
    };
}

extra_handle!(ExtraList);
extra_handle!(ExtraRef);

// A checker can resume in the middle of a statement or argument list.
// Seek in fixed-width records before decoding: Iterator::map must visit
// skipped elements because its callback can have observable side effects.
struct Records<'a, T> {
    chunks: std::slice::ChunksExact<'a, u32>,
    marker: PhantomData<fn() -> T>,
}

impl<T: ExtraRecord> Iterator for Records<'_, T> {
    type Item = T;
    fn next(&mut self) -> Option<T> {
        self.chunks.next().map(T::decode)
    }
    fn nth(&mut self, n: usize) -> Option<T> {
        self.chunks.nth(n).map(T::decode)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.chunks.size_hint()
    }
    fn count(self) -> usize {
        self.chunks.len()
    }
    fn last(mut self) -> Option<T> {
        self.next_back()
    }
}

impl<T: ExtraRecord> ExactSizeIterator for Records<'_, T> {}

impl<T: ExtraRecord> DoubleEndedIterator for Records<'_, T> {
    fn next_back(&mut self) -> Option<T> {
        self.chunks.next_back().map(T::decode)
    }
    fn nth_back(&mut self, n: usize) -> Option<T> {
        self.chunks.nth_back(n).map(T::decode)
    }
}

/// Flat side words owned by one arena. Handles are buffer-local. A non-empty
/// list starts with its length in **words**, not records; an empty list takes
/// no words. A standalone fixed record needs no length word.
#[derive(Default)]
pub struct ExtraBuf {
    words: Vec<u32>,
}

impl ExtraBuf {
    pub const fn new() -> Self {
        Self { words: Vec::new() }
    }

    pub fn len_words(&self) -> usize {
        self.words.len()
    }

    pub fn push_list<T: ExtraRecord>(&mut self, values: &[T]) -> Option<ExtraList<T>> {
        if values.is_empty() {
            return None;
        }
        let handle = ExtraList::at(self.words.len());
        let stride = T::WORDS.get();
        let width = stride
            .checked_mul(values.len())
            .expect("extra list too long");
        self.words
            .push(u32::try_from(width).expect("extra list too long"));
        let dest = self.extend_words(width);
        for (value, words) in values.iter().zip(dest.chunks_exact_mut(stride)) {
            value.encode(words);
        }
        Some(handle)
    }

    /// Seeking by record index is constant-time. Only yielded records are decoded.
    pub fn list<T: ExtraRecord>(
        &self,
        handle: Option<ExtraList<T>>,
    ) -> impl ExactSizeIterator<Item = T> + DoubleEndedIterator {
        let words = match handle {
            None => &[],
            Some(handle) => {
                let start = handle.offset();
                let width = self.words[start] as usize;
                &self.words[start + 1..start + 1 + width]
            },
        };
        let records = words.chunks_exact(T::WORDS.get());
        assert!(records.remainder().is_empty(), "wrong extra record width");
        Records {
            chunks: records,
            marker: PhantomData,
        }
    }

    pub fn push_record<T: ExtraRecord>(&mut self, value: &T) -> ExtraRef<T> {
        let handle = ExtraRef::at(self.words.len());
        value.encode(self.extend_words(T::WORDS.get()));
        handle
    }

    pub fn record<T: ExtraRecord>(&self, handle: ExtraRef<T>) -> T {
        let start = handle.offset();
        T::decode(&self.words[start..start + T::WORDS.get()])
    }

    fn extend_words(&mut self, width: usize) -> &mut [u32] {
        let start = self.words.len();
        let end = start.checked_add(width).expect("extra buffer overflow");
        self.words.resize(end, 0);
        &mut self.words[start..end]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    struct Pair(u32, u32);

    impl ExtraRecord for Pair {
        const WORDS: NonZeroUsize = NonZeroUsize::new(2).unwrap();
        fn encode(&self, out: &mut [u32]) {
            out.copy_from_slice(&[self.0, self.1]);
        }
        fn decode(words: &[u32]) -> Self {
            Self(words[0], words[1])
        }
    }

    #[test]
    fn resuming_in_either_direction_decodes_only_the_requested_record() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static READS: AtomicUsize = AtomicUsize::new(0);
        struct Counted(Pair);
        impl ExtraRecord for Counted {
            const WORDS: NonZeroUsize = Pair::WORDS;
            fn encode(&self, out: &mut [u32]) {
                self.0.encode(out);
            }
            fn decode(words: &[u32]) -> Self {
                READS.fetch_add(1, Ordering::Relaxed);
                Self(Pair::decode(words))
            }
        }
        let mut buf = ExtraBuf::new();
        let list = buf.push_list(&[
            Counted(Pair(1, 2)),
            Counted(Pair(3, 4)),
            Counted(Pair(5, 6)),
            Counted(Pair(7, 8)),
        ]);
        let mut records = buf.list(list);
        assert_eq!(records.nth(1).unwrap().0, Pair(3, 4));
        assert_eq!(records.len(), 2);
        assert_eq!(records.nth_back(1).unwrap().0, Pair(5, 6));
        assert!(records.next().is_none());
        assert!(buf.list(list).nth(usize::MAX).is_none());
        assert_eq!(READS.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn absent_list_and_typed_records_share_one_word_buffer() {
        let mut buf = ExtraBuf::new();
        let empty = buf.push_list::<Pair>(&[]);
        assert_eq!(ExtraList::to_packed(empty), 0);
        assert_eq!(buf.list(empty).len(), 0);
        assert_eq!(buf.len_words(), 0);
        let list = buf.push_list(&[Pair(7, 9), Pair(11, 13)]);
        assert_eq!(ExtraList::to_packed(list), 1);
        let item = buf.push_record(&Pair(23, 29));
        let packed = ExtraList::to_packed(list);
        assert_eq!(buf.len_words(), 7);
        assert_eq!(
            buf.list(ExtraList::from_packed(packed))
                .collect::<Vec<Pair>>(),
            [Pair(7, 9), Pair(11, 13)]
        );
        assert_eq!(buf.record(item), Pair(23, 29));
    }
}
