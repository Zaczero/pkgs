//! Schema-projected integer masks shared by the compiler's reflection APIs.

/// Define an open flag set whose wire value is always the underlying integer.
/// Derive Serde on the integer newtype, not on bitflags' symbolic representation.
/// Unknown bits belong to the sender and must survive editing a known flag.
#[macro_export]
macro_rules! reflected_flags {
    ($vis:vis struct $name:ident: $storage:ty { $(const $flag:ident = $bits:expr;)* }) => {
        #[repr(transparent)]
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
        #[serde(transparent)]
        $vis struct $name($storage);

        $crate::impl_bitflags! {
            impl $name: $storage {
                $(const $flag = $bits;)*
                const _ = !0;
            }
        }
    };
}
