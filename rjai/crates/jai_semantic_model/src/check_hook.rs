//! The native checks emitted by the compiler may call these Runtime_Support
//! procedures. A source declaration and an exported alias use the same ABI.

use crate::{
    CallingConvention, ExecutableCallingConvention, ExecutableSignature, PrimitiveType, Type,
    TypeInterner,
};

macro_rules! check_hooks {
    ($($hook:ident => $symbol:ident ($($parameter:ident),*)),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum CheckHook { $($hook),+ }

        impl CheckHook {
            pub const ALL: &'static [Self] = &[$(Self::$hook),+];

            pub fn symbol(self) -> &'static str {
                match self { $(Self::$hook => jai_runtime_abi::$symbol),+ }
            }

            pub fn from_symbol(symbol: &str) -> Option<Self> {
                match symbol {
                    $(jai_runtime_abi::$symbol => Some(Self::$hook),)+
                    _ => None,
                }
            }

            /// Scalar prefix including the source line; the final filename pointer follows.
            pub fn integer_parameters(self) -> &'static [PrimitiveType] {
                match self { $(Self::$hook => &[$(PrimitiveType::$parameter,)* PrimitiveType::S64]),+ }
            }
        }
    };
}

check_hooks! {
    ArrayBounds => ARRAY_BOUNDS_CHECK_FAIL_SYMBOL(S64, S64),
    ArrayBoundsWide => ARRAY_BOUNDS_CHECK_FAIL_WIDE_SYMBOL(U64, U64, U8, S64),
    CastBounds => CAST_BOUNDS_CHECK_FAIL_SYMBOL(S64, U32, S64, U32, U8),
    CastBoundsDetailed => CAST_BOUNDS_CHECK_FAIL_DETAILED_SYMBOL(U64, U64, S32, U8, S32, U8),
    NegativeShift => NEGATIVE_SHIFT_SYMBOL(U64, U64),
    SliceBounds => SLICE_BOUNDS_CHECK_FAIL_SYMBOL(S64, S64, S64),
    DivisionByZero => DIVISION_BY_ZERO_SYMBOL(),
    ArithmeticOverflow => ARITHMETIC_OVERFLOW_SYMBOL(S64, S64, U16),
    NullPointer => NULL_POINTER_CHECK_FAIL_SYMBOL(S64),
}

impl CheckHook {
    /// Parameter spelling for a provider diagnostic, including source location.
    pub fn parameter_names(self) -> impl Iterator<Item = &'static str> {
        self.integer_parameters()
            .iter()
            .map(|ty| ty.name())
            .chain(["*u8"])
    }

    /// Both `#c_call` and `#no_context` can implement the scalar check ABI.
    pub fn convention(
        self,
        signature: &ExecutableSignature,
        types: &TypeInterner,
    ) -> Option<CallingConvention> {
        let (&file, integers) = signature.parameters.split_last()?;
        let expected = self.integer_parameters();
        let convention = match signature.calling_convention {
            ExecutableCallingConvention::Jai => CallingConvention::Jai,
            ExecutableCallingConvention::C => CallingConvention::C,
            ExecutableCallingConvention::CxxNonPod => return None,
        };
        (!signature.has_context()
            && !signature.variadic
            && !signature.compile_time_only
            && signature.returns.is_empty()
            && integers.len() == expected.len()
            && integers
                .iter()
                .zip(expected)
                .all(|(&ty, &primitive)| types.get(ty) == Some(&Type::Primitive(primitive)))
            && matches!(types.get(file), Some(Type::Pointer { pointee, .. }) if types.get(*pointee) == Some(&Type::Primitive(PrimitiveType::U8)))).then_some(convention)
    }
}
