//! Register and stack location assignment that turns an `AbiSignature` into an `AbiPlan`.

use std::borrow::Cow;

use jai_semantic_model::{
    AggregateStore, CallingConvention, ExecutableCallingConvention, ExecutableSignature,
    TargetSpec, TypeId, TypeInterner,
};

use crate::AbiError;
use crate::classify::AbiClassifier;
use crate::plan::AbiPlan;

mod aapcs64;
mod jai;
mod sysv;
mod wasm;
mod win64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// C result transport selection.
pub enum CResultPolicy {
    /// Use the target ABI's ordinary direct-or-sret rule.
    Default,
    /// Force a hidden result pointer for the single C result.
    ForceSret,
}

impl CResultPolicy {
    /// The required C result policy, unless this is a Jai convention.
    pub const fn for_convention(convention: ExecutableCallingConvention) -> Option<Self> {
        match convention {
            ExecutableCallingConvention::Jai => None,
            ExecutableCallingConvention::C => Some(Self::Default),
            ExecutableCallingConvention::CxxNonPod => Some(Self::ForceSret),
        }
    }

    const fn forced_sret(self) -> bool {
        matches!(self, Self::ForceSret)
    }
}

#[derive(Clone, Debug)]
enum ParameterTypes<'a> {
    Legacy {
        all: Cow<'a, [TypeId]>,
        variadic: bool,
    },
    Fixed(&'a [TypeId]),
    CVariadic {
        fixed: &'a [TypeId],
        tail: &'a [TypeId],
    },
}

impl<'a> ParameterTypes<'a> {
    fn fixed(&self) -> &[TypeId] {
        match self {
            Self::Legacy { all, .. } => all,
            Self::Fixed(fixed) | Self::CVariadic { fixed, .. } => fixed,
        }
    }

    fn tail(&self) -> &[TypeId] {
        match self {
            Self::CVariadic { tail, .. } => tail,
            Self::Legacy { .. } | Self::Fixed(_) => &[],
        }
    }

    fn variadic(&self) -> bool {
        matches!(
            self,
            Self::Legacy { variadic: true, .. } | Self::CVariadic { .. }
        )
    }

    fn with_legacy_variadic(self, variadic: bool) -> Self {
        let all = match self {
            Self::Legacy { all, .. } => all,
            Self::Fixed(fixed) => Cow::Borrowed(fixed),
            Self::CVariadic { fixed, tail } => {
                let mut all = Vec::with_capacity(fixed.len() + tail.len());
                all.extend_from_slice(fixed);
                all.extend_from_slice(tail);
                Cow::Owned(all)
            },
        };
        Self::Legacy { all, variadic }
    }
}

/// A fixed Jai/C signature or a C call with separate fixed and variadic actuals.
#[derive(Clone, Debug)]
pub struct AbiSignature<'a> {
    parameters: ParameterTypes<'a>,
    returns: &'a [TypeId],
    convention: CallingConvention,
    has_context: bool,
    forced_sret: bool,
}

impl<'a> AbiSignature<'a> {
    /// Select native transport rules for a completed executable signature.
    /// Supply only the actual arguments beyond the fixed C formals.
    pub fn from_executable(
        signature: &'a ExecutableSignature,
        variadic_actuals: &'a [TypeId],
    ) -> Result<Self, AbiError> {
        match CResultPolicy::for_convention(signature.calling_convention) {
            None => {
                if signature.variadic || !variadic_actuals.is_empty() {
                    return Err(AbiError::InvalidPlan(
                        "Jai variadic packs must be completed before native ABI planning".into(),
                    ));
                }
                Ok(Self::jai(
                    &signature.parameters,
                    &signature.returns,
                    signature.has_context(),
                ))
            },
            Some(result_policy) => {
                if signature.has_context() {
                    return Err(AbiError::InvalidPlan(
                        "C signatures cannot carry a Context parameter".into(),
                    ));
                }
                if signature.variadic {
                    Self::c_variadic(
                        &signature.parameters,
                        variadic_actuals,
                        &signature.returns,
                        result_policy,
                    )
                } else if variadic_actuals.is_empty() {
                    Self::c(&signature.parameters, &signature.returns, result_policy)
                } else {
                    Err(AbiError::InvalidPlan(
                        "nonvariadic C signature has variadic actuals".into(),
                    ))
                }
            },
        }
    }

    /// Legacy flat-parameter constructor. Prefer the convention-specific constructors.
    pub fn new(
        parameters: &'a [TypeId],
        returns: &'a [TypeId],
        convention: CallingConvention,
        has_context: bool,
    ) -> Self {
        Self::legacy(parameters, returns, convention, has_context)
    }

    fn legacy(
        parameters: &'a [TypeId],
        returns: &'a [TypeId],
        convention: CallingConvention,
        has_context: bool,
    ) -> Self {
        Self {
            parameters: ParameterTypes::Legacy {
                all: Cow::Borrowed(parameters),
                variadic: false,
            },
            returns,
            convention,
            has_context,
            forced_sret: false,
        }
    }

    /// Describes a completed Jai signature with ordered formals and result types.
    pub fn jai(fixed: &'a [TypeId], returns: &'a [TypeId], has_context: bool) -> Self {
        Self {
            parameters: ParameterTypes::Fixed(fixed),
            returns,
            convention: CallingConvention::Jai,
            has_context,
            forced_sret: false,
        }
    }

    /// Describes a fixed C signature with zero or one logical result.
    pub fn c(
        fixed: &'a [TypeId],
        returns: &'a [TypeId],
        result_policy: CResultPolicy,
    ) -> Result<Self, AbiError> {
        validate_c_signature(returns, result_policy)?;
        Ok(Self {
            parameters: ParameterTypes::Fixed(fixed),
            returns,
            convention: CallingConvention::C,
            has_context: false,
            forced_sret: result_policy.forced_sret(),
        })
    }

    /// Builds a variadic C call signature with fixed formals and actual tail kept separate.
    pub fn c_variadic(
        fixed: &'a [TypeId],
        actual_tail: &'a [TypeId],
        returns: &'a [TypeId],
        result_policy: CResultPolicy,
    ) -> Result<Self, AbiError> {
        validate_c_signature(returns, result_policy)?;
        Ok(Self {
            parameters: ParameterTypes::CVariadic {
                fixed,
                tail: actual_tail,
            },
            returns,
            convention: CallingConvention::C,
            has_context: false,
            forced_sret: result_policy.forced_sret(),
        })
    }

    pub fn fixed_parameters(&self) -> &[TypeId] {
        self.parameters.fixed()
    }

    pub fn variadic_actuals(&self) -> &[TypeId] {
        self.parameters.tail()
    }

    pub(crate) fn returns(&self) -> &[TypeId] {
        self.returns
    }

    pub(crate) const fn convention(&self) -> CallingConvention {
        self.convention
    }

    pub(crate) const fn has_context(&self) -> bool {
        self.has_context
    }

    pub(crate) fn is_variadic(&self) -> bool {
        self.parameters.variadic()
    }

    pub(super) const fn has_separate_variadic_actuals(&self) -> bool {
        matches!(&self.parameters, ParameterTypes::CVariadic { .. })
    }

    pub(crate) const fn forces_sret(&self) -> bool {
        self.forced_sret
    }

    /// Legacy builder for callers that already flattened fixed and tail actuals.
    pub fn variadic(mut self, variadic: bool) -> Self {
        self.parameters = self.parameters.with_legacy_variadic(variadic);
        self
    }

    pub fn forced_sret(mut self, forced_sret: bool) -> Self {
        self.forced_sret = forced_sret;
        self
    }
}

fn validate_c_signature(returns: &[TypeId], result_policy: CResultPolicy) -> Result<(), AbiError> {
    if returns.len() > 1 {
        return Err(AbiError::InvalidPlan(
            "C signatures have at most one logical result".into(),
        ));
    }
    if returns.is_empty() && result_policy == CResultPolicy::ForceSret {
        return Err(AbiError::InvalidPlan(
            "C sret policy requires one logical result".into(),
        ));
    }
    Ok(())
}

impl<'a> AbiClassifier<'a> {
    /// Only for a definition whose every caller consumes this same plan.
    /// Address-taken, externally callable and machine-code implementations use `plan`.
    pub fn plan_direct_calls(&mut self, signature: &AbiSignature<'_>) -> Result<AbiPlan, AbiError> {
        match signature.convention() {
            CallingConvention::Jai => jai::plan(self, signature, jai::Boundary::DirectOnly),
            CallingConvention::C => self.plan(signature),
        }
    }

    pub fn plan(&mut self, signature: &AbiSignature<'_>) -> Result<AbiPlan, AbiError> {
        if signature.convention() == CallingConvention::Jai {
            return jai::plan(self, signature, jai::Boundary::Callable);
        }
        if signature.has_context() {
            return Err(AbiError::InvalidPlan(
                "C signatures cannot carry a Context parameter".into(),
            ));
        }
        if signature.returns().len() > 1 {
            return Err(AbiError::InvalidPlan(
                "C signatures have at most one logical result".into(),
            ));
        }
        if signature.forces_sret() && signature.returns().is_empty() {
            return Err(AbiError::InvalidPlan(
                "C sret policy requires one logical result".into(),
            ));
        }
        match self.target.abi() {
            jai_semantic_model::TargetAbi::SysV => sysv::plan(self, signature),
            jai_semantic_model::TargetAbi::Win64 => win64::plan(self, signature),
            jai_semantic_model::TargetAbi::Aapcs64
            | jai_semantic_model::TargetAbi::WindowsArm64
            | jai_semantic_model::TargetAbi::DarwinArm64 => {
                aapcs64::plan(self, signature).map(AbiPlan::new_typed)
            },
            jai_semantic_model::TargetAbi::Wasm => {
                wasm::plan(self, signature).map(AbiPlan::new_typed)
            },
        }
    }
}

pub fn plan_abi(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: TargetSpec,
    signature: &AbiSignature<'_>,
) -> Result<AbiPlan, AbiError> {
    AbiClassifier::new(types, aggregates, target).plan(signature)
}

#[cfg(test)]
mod tests;
