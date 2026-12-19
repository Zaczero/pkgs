//! Bind the generated LLVM C interface without changing its ABI or call sites.

macro_rules! llvm_api {
    ($(fn $name:ident($($arg:ident: $ty:ty),* $(,)?) $(-> $ret:ty)?;)*
     optional { $(fn $opt:ident($($arg2:ident: $ty2:ty),* $(,)?) $(-> $ret2:ty)?;)* }) => {
        /// The required LLVM C interface, bound to one process-lifetime provider.
        pub(crate) struct Api {
            #[cfg(not(feature = "static-llvm"))]
            _library: ::libloading::Library,
            $(pub(crate) $opt: Option<unsafe extern "C" fn($($ty2),*) $(-> $ret2)?>,)*
            $($name: unsafe extern "C" fn($($ty),*) $(-> $ret)?,)*
        }

        #[cfg(feature = "static-llvm")]
        mod linked {
            use super::*;

            unsafe extern "C" {
                $(pub(super) fn $opt($($arg2: $ty2),*) $(-> $ret2)?;)*
                $(pub(super) fn $name($($arg: $ty),*) $(-> $ret)?;)*
            }
        }

        impl Api {
            /// Bind every required function from an already opened LLVM library.
            ///
            /// # Safety
            /// The library must be a trusted LLVM provider implementing the generated C ABI.
            #[cfg(not(feature = "static-llvm"))]
            pub(crate) unsafe fn from_library(
                library: ::libloading::Library,
            ) -> Result<Self, Vec<&'static str>> {
                let mut missing = Vec::new();
                $(
                    // SAFETY: the caller guarantees the provider implements these C signatures.
                    let $name = match unsafe {
                        library.get::<unsafe extern "C" fn($($ty),*) $(-> $ret)?>(
                            concat!(stringify!($name), "\0").as_bytes(),
                        )
                    } {
                        Ok(symbol) => Some(*symbol),
                        Err(_) => {
                            missing.push(stringify!($name));
                            None
                        }
                    };
                )*
                if !missing.is_empty() {
                    missing.sort_unstable();
                    return Err(missing);
                }
                Ok(Self {
                    $(
                        // SAFETY: the provider implements this signature when the symbol exists.
                        $opt: unsafe { library.get::<unsafe extern "C" fn($($ty2),*) $(-> $ret2)?>(
                            concat!(stringify!($opt), "\0").as_bytes(),
                        ) }.ok().map(|symbol| *symbol),
                    )*
                    _library: library,
                    $($name: $name.expect("all LLVM symbols resolved"),)*
                })
            }

            /// Bind the LLVM components the compiler was linked against.
            #[cfg(feature = "static-llvm")]
            pub(crate) fn linked() -> Self {
                // Keep every required symbol a linker obligation even when the optimizer can
                // see that this executable does not call every entry point.
                std::hint::black_box(Self { $($name: linked::$name,)* $($opt: Some(linked::$opt),)* })
            }

            $(
                /// # Safety
                /// The caller must satisfy this function's LLVM C API preconditions.
                pub(crate) unsafe fn $name(&self, $($arg: $ty),*) $(-> $ret)? {
                    // SAFETY: the caller upholds the generated function's C API contract.
                    unsafe { (self.$name)($($arg),*) }
                }
            )*
        }
    };
}

pub(crate) use llvm_api;
