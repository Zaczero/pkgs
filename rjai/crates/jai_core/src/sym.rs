//! Process-global identifier names. Unlike workspace interners, symbols last
//! for the lifetime of the compiler process so they can format without context.

use std::fmt;
use std::hash::{BuildHasher, Hash, Hasher};
use std::num::NonZeroU32;

use rustc_hash::FxBuildHasher;

use crate::{PodU32, ShardedInterner};

/// An interned UTF-8 name; its numerical index is not a lexical ordering.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct SymId(NonZeroU32);

const _: () = assert!(size_of::<Option<SymId>>() == 4);

struct Entry {
    text: Box<str>,
    hash: u64,
}

static DYNAMIC: ShardedInterner<Entry, { SymId::FIRST_DYNAMIC }> = ShardedInterner::new();

// One declaration drives constant indices, lookup and formatting. Unused
// indices in the reserved prefix remain unassigned.
macro_rules! names {
    ($($name:ident = $text:literal),+ $(,)?) => {
        #[allow(
            non_camel_case_types,
            clippy::upper_case_acronyms,
            reason = "internal ordinal names mirror the public constants"
        )]
        enum Reserved { $($name),+ }

        const SPELLINGS: &[&str] = &[$($text),+];
        const _: () = assert!(SPELLINGS.len() <= SymId::FIRST_DYNAMIC as usize);

        impl SymId {
            $(pub const $name: Self = Self::from_u32(Reserved::$name as u32);)+

            pub fn intern(text: &str) -> Self {
                match text {
                    $($text => Self::$name,)+
                    _ => Self::intern_dynamic(text),
                }
            }
        }
    };
}

names! {
    EMPTY = "", MAIN = "main", CONTEXT = "context", IT = "it", IT_INDEX = "it_index",
    DATA = "data", COUNT = "count", ALLOCATOR = "allocator", TEMP = "temp", PRINT = "print",
    VOID = "void", BOOL = "bool", STRING = "string", TYPE = "Type", ANY = "Any",
    CODE = "Code", CODE_NODE = "Code_Node",
    U8 = "u8", U16 = "u16", U32 = "u32", U64 = "u64", U128 = "u128",
    S8 = "s8", S16 = "s16", S32 = "s32", S64 = "s64", S128 = "s128",
    F32 = "float32", F64 = "float64", INT = "int", FLOAT = "float",
    SIZE_OF = "size_of", TYPE_OF = "type_of", CODE_OF = "code_of", TYPE_INFO = "type_info",
    INITIALIZER_OF = "initializer_of", TRUE = "true", FALSE = "false", NULL = "null",
    CAPACITY = "capacity", ALIGN_OF = "align_of", IS_CONSTANT = "is_constant",
    TYPE_INFO_TYPE = "Type_Info", CONTEXT_TYPE = "Context", ALLOCATOR_TYPE = "Allocator",
    FLOAT16 = "float16", UNDERSCORE = "_", CONTEXT_DIRECTIVE = "#Context",
    ALLOCATED = "allocated",
}

impl SymId {
    pub const FIRST_DYNAMIC: u32 = 128;

    /// Assigned static symbols only, excluding the gap before dynamic names.
    pub fn reserved() -> impl Iterator<Item = Self> {
        (0..SPELLINGS.len() as u32).map(Self::from_u32)
    }

    /// Reconstruct an already-issued ID. Unassigned IDs cannot be resolved.
    pub const fn from_u32(index: u32) -> Self {
        match NonZeroU32::new(index.wrapping_add(1)) {
            Some(raw) => Self(raw),
            None => panic!("symbol ID overflow"),
        }
    }

    pub const fn to_u32(self) -> u32 {
        self.0.get() - 1
    }

    pub const fn index(self) -> usize {
        self.to_u32() as usize
    }

    /// Resolve an issued symbol without a shard lock, returning `None` for an
    /// unassigned numeric ID.
    pub fn get(self) -> Option<&'static str> {
        if self.to_u32() < Self::FIRST_DYNAMIC {
            SPELLINGS.get(self.index()).copied()
        } else {
            DYNAMIC.get(self.to_u32()).map(|entry| &*entry.text)
        }
    }

    pub fn as_str(self) -> &'static str {
        self.get().expect("unassigned symbol ID")
    }

    /// In-process hash for maps keyed by canonical symbol ID, not by spelling.
    pub fn fx_hash(self) -> u64 {
        FxBuildHasher.hash_one(self)
    }

    fn intern_dynamic(text: &str) -> Self {
        let hash = FxBuildHasher.hash_one(text);
        Self::from_u32(DYNAMIC.intern_with(
            hash,
            |entry| *entry.text == *text,
            |entry| entry.hash,
            |_| Entry {
                text: text.into(),
                hash,
            },
        ))
    }
}

impl crate::index::optional::Handle for SymId {}

impl PodU32 for SymId {
    fn from_u32(index: u32) -> Self {
        Self::from_u32(index)
    }
    fn to_u32(self) -> u32 {
        self.to_u32()
    }
}

impl Hash for SymId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u32(self.to_u32());
    }
}

impl fmt::Display for SymId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.get() {
            Some(name) => f.pad(name),
            None => write!(f, "<unassigned symbol {}>", self.to_u32()),
        }
    }
}

impl fmt::Debug for SymId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.get() {
            Some(name) => fmt::Debug::fmt(name, f),
            None => fmt::Display::fmt(self, f),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_and_dynamic_names_round_trip_and_hash() {
        for (index, &spelling) in SPELLINGS.iter().enumerate() {
            let id = SymId::intern(spelling);
            assert_eq!(id.index(), index);
            assert_eq!(id.as_str(), spelling);
            assert_eq!(id.fx_hash(), FxBuildHasher.hash_one(id));
        }
        let dynamic = SymId::intern("local\nname");
        assert!(dynamic.to_u32() >= SymId::FIRST_DYNAMIC);
        assert_eq!(SymId::intern(dynamic.as_str()), dynamic);
        assert_eq!(dynamic.to_string(), "local\nname");
        assert_eq!(format!("{dynamic:?}"), "\"local\\nname\"");
        assert_eq!(dynamic.fx_hash(), FxBuildHasher.hash_one(dynamic));
    }
}
