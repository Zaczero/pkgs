use std::hash::{Hash, Hasher};

use serde::{Serialize, Serializer};

use super::DiagnosticIdentity;

macro_rules! diagnostic_identity_catalog {
    (
        $(
            $namespace:ident = $label:literal {
                $($kind:ident = $code:literal),* $(,)?
            }
        ),* $(,)?
    ) => {
        #[repr(u8)]
        #[derive(Clone, Copy, PartialEq, Eq)]
        pub enum DiagnosticNamespace {
            $($namespace),*
        }

        impl DiagnosticNamespace {
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$namespace => $label),*
                }
            }
        }

        impl std::fmt::Debug for DiagnosticNamespace {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                std::fmt::Debug::fmt(&self.as_str(), formatter)
            }
        }

        impl Hash for DiagnosticNamespace {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.as_str().hash(state);
            }
        }

        impl PartialOrd for DiagnosticNamespace {
            fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(other))
            }
        }

        impl Ord for DiagnosticNamespace {
            fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                self.as_str().cmp(other.as_str())
            }
        }

        impl Serialize for DiagnosticNamespace {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(self.as_str())
            }
        }

        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub enum DiagnosticIdentityKind {
            $($($kind),*),*
        }

        impl DiagnosticIdentityKind {
            pub const fn namespace(self) -> DiagnosticNamespace {
                match self {
                    $($(Self::$kind => DiagnosticNamespace::$namespace),*),*
                }
            }

            pub const fn code(self) -> u32 {
                match self {
                    $($(Self::$kind => $code),*),*
                }
            }

            pub const fn identity(self) -> DiagnosticIdentity {
                DiagnosticIdentity::from_kind(self)
            }

            pub const fn from_identity(identity: DiagnosticIdentity) -> Option<Self> {
                match identity.namespace {
                    $(
                        DiagnosticNamespace::$namespace => match identity.kind {
                            $($code => Some(Self::$kind),)*
                            _ => None,
                        },
                    )*
                }
            }
        }

        pub const ALL_DIAGNOSTIC_IDENTITY_KINDS: &[DiagnosticIdentityKind] = &[
            $($(DiagnosticIdentityKind::$kind),*),*
        ];

        pub const ALL_DIAGNOSTIC_NAMESPACES: &[DiagnosticNamespace] = &[
            $(DiagnosticNamespace::$namespace),*
        ];

        #[cfg(not(test))]
        const _: () = {
            let mut left = 0;
            while left < ALL_DIAGNOSTIC_IDENTITY_KINDS.len() {
                let mut right = left + 1;
                while right < ALL_DIAGNOSTIC_IDENTITY_KINDS.len() {
                    let a = ALL_DIAGNOSTIC_IDENTITY_KINDS[left];
                    let b = ALL_DIAGNOSTIC_IDENTITY_KINDS[right];
                    assert!(
                        a.namespace() as u8 != b.namespace() as u8 || a.code() != b.code(),
                        "duplicate diagnostic identity code"
                    );
                    right += 1;
                }
                left += 1;
            }
        };
    };
}

diagnostic_identity_catalog! {
    Syntax = "syntax" {
        SyntaxInvalidUtf8 = 1,
        SyntaxUnexpectedDelimiter = 2,
        SyntaxMissingDelimiter = 3,
        SyntaxMissingDeclarationValue = 4,
        SyntaxInvalidString = 5,
        SyntaxInvalidDirective = 6,
        SyntaxInvalidNumber = 7,
        SyntaxDepthLimit = 8,
        SyntaxMalformedExpression = 10,
        SyntaxMissingOperand = 11,
        SyntaxInvalidForHeader = 12,
        SyntaxElseWithoutIf = 13,
        SyntaxBareArrayLiteral = 14,
        SyntaxUnknownCastModifier = 15,
        SyntaxTrailingCastModifier = 16,
        SyntaxUnexpectedCastTail = 17,
        SyntaxUnexpectedCastPrefix = 18,
        SyntaxEnumAssignmentSeparator = 19,
        SyntaxEnumCommaSeparator = 20,
        SyntaxInvalidEnumMember = 21,
        SyntaxMissingExpressionTerminator = 22,
        SyntaxUnexpectedDeclarationTargetToken = 23,
        SyntaxMissingTypeName = 24,
        SyntaxTestIdentity = 100
    },
    Hir = "hir" {
        HirContextMissingDeclaration = 1,
        HirContextEmpty = 2,
        HirContextNameRequired = 3,
        HirContextDuplicate = 4,
        HirContextSeparatorRequired = 5,
        HirDepthLimit = 6,
        HirConflictingProcedureDirectives = 7,
        HirConflictingExternalDirectives = 8,
        HirRedeclaration = 9,
        HirPreviousDeclaration = 10,
        HirInvalidUsingExcept = 11,
        HirInvalidUsingFieldExcept = 12,
        HirMultipleAggregateVariadics = 13,
        HirAggregateVariadicNotFinal = 14,
        HirProcedureSlotDisagreement = 15,
        HirDumpMustFollowProcedureHeader = 16,
        HirAnonymousAggregateOwnerMissing = 17,
        HirAnonymousAggregateOwnerConflict = 18,
        HirAnonymousProcedureHeaderMissing = 19
    },
    Module = "module" {
        ModuleTargetConditionUnknown = 1,
        ModuleInvalidPath = 2,
        ModuleUnresolvedPath = 3,
        ModuleParameterDependencyCycle = 4,
        ModuleMissingParameter = 5,
        ModuleTooManyPositional = 6,
        ModuleTestIdentity = 7,
        ModuleUnknownParameter = 8,
        ModuleParameterValueMissing = 9,
        ModuleDuplicateParameter = 10,
        ModuleProgramDependsOnInstance = 11,
        ModuleProgramDependsOnOpaque = 12,
        ModuleProgramConflict = 13,
        ModuleProgramValueMissing = 14,
        ModuleSccBlocked = 15
    },
    Constant = "constant" {
        ConstantExpectedLiteral = 1,
        ConstantExpectedToken = 2,
        ConstantUnknownName = 3,
        ConstantNonConstantMember = 4,
        ConstantInvalidUnary = 5,
        ConstantDivisionByZero = 6,
        ConstantShiftOutOfRange = 7,
        ConstantUnsupportedIntegerOperator = 8,
        ConstantInvalidFloat = 9,
        ConstantInvalidFloatOperation = 10,
        ConstantInvalidFloatOperator = 11,
        ConstantInvalidValues = 12,
        ConstantFloatCastOutOfBounds = 13,
        ConstantNonFiniteFloatCast = 14,
        ConstantUnicodeScalar = 20,
        ConstantStackExhausted = 24
    },
    Type = "type" {
        TypeExpectedModifier = 1,
        TypeExpectedQualifiedMember = 2,
        TypeExpectedCloseParen = 3,
        TypeExpectedCloseBracket = 4,
        TypeInvalidArrayLength = 5,
        TypeMultipleVariadicParameters = 6,
        TypeVariadicIndexOutOfBounds = 7,
        TypeCVariadicNotFinal = 8,
        TypeUnexpectedTokens = 9,
        TypeNestingLimit = 10,
        TypeDuplicateAbiModifier = 11,
        TypeConflictingAbiModifiers = 12
    },
    Sema = "sema" {
        SemaUnknownName = 1,
        SemaAmbiguousName = 2,
        SemaUnknownMember = 4,
        SemaAmbiguousMember = 5,
        SemaMissingEnumValue = 6,
        SemaOperatorMissing = 7,
        SemaInfixTypeMismatch = 8,
        SemaPrefixOperandMismatch = 9,
        SemaContextUnavailable = 10,
        SemaUnknownType = 11,
        SemaAmbiguousType = 12,
        SemaArrayExtentNotConstant = 13,
        SemaPolymorphicParameter = 14,
        SemaDepthLimit = 15,
        SemaPlaceholderUnfulfilled = 16,
        SemaRedeclaration = 17,
        SemaPreviousDeclarationNote = 18,
        SemaAmbiguousMethod = 19,
        SemaCallBinding = 20,
        SemaTypeMismatch = 21,
        SemaNotIndexable = 22,
        SemaCompileTimeAssertionFailed = 23,
        SemaCallbackWithoutReturnsAsValue = 24,
        SemaImportedDefaultTypeUnresolved = 25,
        SemaNumericLiteralOutOfRange = 26,
        SemaReturnOutsideProcedure = 27,
        SemaFileScopeStatement = 28,
        SemaUntruthyCondition = 29,
        SemaUseBeforeDeclaration = 30,
        SemaOuterStackFrameVariable = 31,
        SemaThisOutsideContext = 32,
        SemaMissingReturn = 33,
        SemaProgramExportWithoutDefinition = 34,
        SemaCompileTimeAssertionMissingReceiver = 35
    },
    SemaInvocation = "sema-invocation" {
        SemaInvocationCandidateDeclarationMissing = 1,
        SemaInvocationCandidateHeaderMissing = 2,
        SemaInvocationOutsideTemplate = 3,
        SemaInvocationForeignLookupScope = 4,
        SemaInvocationLookupScopeMissing = 5
    },
    SemaOverload = "sema-overload" {
        SemaOverloadOperatorNoMatch = 1,
        SemaOverloadOperatorAmbiguous = 2,
        SemaOverloadQualifiedNoMatch = 3,
        SemaOverloadQualifiedAmbiguous = 4,
        SemaOverloadNoMatch = 5,
        SemaOverloadAmbiguous = 6,
        SemaOverloadAllCandidatesRejectedForArity = 100
    },
    JaiJirVerify = "jai_jir.verify" {
        JirVerifyFunctionMissingSignature = 1,
        JirVerifyFunctionMissingEntryBlock = 2,
        JirVerifyBlockUnstableId = 3,
        JirVerifyBlockMissingTerminator = 4,
        JirVerifyMissingValue = 5,
        JirVerifyNonRuntimeValue = 6,
        JirVerifyMissingPlace = 7,
        JirVerifyCountMismatch = 8,
        JirVerifyTypeMismatch = 9,
        JirVerifyDescriptor = 10,
        JirVerifyConstant = 11,
        JirVerifyBlockParameterDefinitionMismatch = 12,
        JirVerifyBlockMissingParameter = 13,
        JirVerifyValueUnstableId = 14,
        JirVerifyValueUnknownParameterBlock = 15,
        JirVerifyValueUnknownDefiningInstruction = 16,
        JirVerifyPlaceInvalidId = 17,
        JirVerifyPlaceInvalidStorageRoot = 18,
        JirVerifyPlaceInvalidAlignment = 19,
        JirVerifyInstructionMissingFromBlock = 20,
        JirVerifyInstructionDuplicateBlock = 21,
        JirVerifyInstructionUnstableId = 22,
        JirVerifyInstructionUnowned = 23,
        JirVerifyInstructionResultDefinitionMismatch = 24,
        JirVerifyDispatchNonDirect = 25,
        JirVerifyDispatchMissingInstruction = 26,
        JirVerifyRuntimeCompileTimeOperation = 27,
        JirVerifyCompileTimeValueEscape = 28,
        JirVerifyTrapMissingSource = 29,
        JirVerifyCapabilityMissing = 30,
        JirVerifyPlaceAlignmentMismatch = 31,
        JirVerifyUnresolvedType = 32,
        JirVerifyUninitializedPlace = 33,
        JirVerifyPlaceAddressSpaceMismatch = 34,
        JirVerifyStageMismatch = 35,
        JirVerifyCallOriginNonCall = 36,
        JirVerifyCallOriginMissingInstruction = 37,
        JirVerifyTypeShape = 38,
        JirVerifyTypeInfo = 39,
        JirVerifyEffect = 40,
        JirVerifyUnknownSignature = 41,
        JirVerifyUnregisteredConstant = 42,
        JirVerifyCallContextPresence = 43,
        JirVerifyEmptyRawBytes = 44,
        JirVerifyUnknownSuccessor = 45,
        JirVerifyRuntimeForbiddenTerminator = 47,
        JirVerifyInlineAsm = 48,
        JirVerifyValueDominance = 49,
        JirVerifyCallGraphKeyMismatch = 50,
        JirVerifyExecutableGraph = 51,
        JirVerifyDebugBreakMissingSource = 52,
        JirVerifyDebugParameterIncomingValueNotEntryParameter = 53,
        JirVerifyProjection = 54,
        JirVerifyDebugScopeUnstableId = 55,
        JirVerifyDebugScopeDuplicateId = 56,
        JirVerifyDebugScopeMissingReference = 57,
        JirVerifyDebugScopeOwnerWrongKind = 58,
        JirVerifyDebugScopeCycle = 59,
        JirVerifyDebugSourceMapMissingInstruction = 60,
        JirVerifyOriginalValueNotByValue = 61
        // 62 reserved (retired invalid Context push site).
    },
    SemaAggregateArgument = "sema-aggregate-argument" {
        SemaAggregateArgumentParameterExpectsType = 1,
        SemaAggregateArgumentParameterExpectsCompileTimeValue = 2,
        SemaAggregateArgumentIncompatibleValue = 3
    },
    SemaConstant = "sema-constant" {
        SemaConstantExpressionMissing = 1,
        SemaConstantUnusableValue = 2,
        SemaConstantTypeInfoArity = 3,
        SemaConstantNotType = 4,
        SemaConstantTypeInfoGeneration = 5,
        SemaConstantInitializerTypeMissing = 6,
        SemaConstantInitializerNotType = 7,
        SemaConstantInitializerDefaults = 8,
        SemaConstantGenericUnresolved = 9,
        SemaConstantImportedMissing = 10,
        SemaConstantOperatorMissing = 11,
        SemaConstantNonConstantExpression = 12,
        SemaConstantCycle = 13
    },
    SemaInsert = "sema-insert" {
        SemaInsertForeignCode = 1
    },
    SemaLayout = "sema-layout" {
        SemaLayoutRecursive = 1,
        SemaLayoutArrayTooLarge = 2,
        SemaLayoutSizeOverflow = 3,
        SemaLayoutInvalidAlignment = 4,
        SemaLayoutMisalignedPlacement = 5,
        SemaLayoutUnauthorizedOverlap = 6,
        SemaLayoutOverlayOutOfBounds = 7,
        SemaLayoutUnresolvedType = 8,
        SemaLayoutInterface = 9,
        SemaLayoutTypeNestingLimit = 10,
        SemaLayoutSourceError = 11,
        SemaLayoutInternal = 12,
        SemaLayoutPlacementOutOfBounds = 13,
        SemaLayoutContextExtentExceeded = 14
    },
    SemaAggregateBody = "sema-aggregate-body" {
        SemaAggregateBodyUnnamedInferredField = 1,
        SemaAggregateBodyAssignmentWithoutField = 2,
        SemaAggregateBodyUnknownField = 3,
        SemaAggregateBodyFieldDefaultAlreadySpecified = 4,
        SemaAggregateBodyEmptyFieldInitializer = 5,
        SemaAggregateBodyMissingPlacementAnchor = 6,
        SemaAggregateBodyMissingSpecifiedEnumInitializer = 7,
        SemaAggregateBodyUnresolvedPlacementAnchor = 8,
        SemaAggregateBodyVariadicParameterMustUseType = 9,
        SemaAggregateBodyUnknownPlacementSegment = 10,
        SemaAggregateBodyNonAggregatePlacementSegment = 11,
        SemaAggregateBodyAmbiguousPlacementSegment = 12,
        SemaAggregateBodyPlacementExceedsOwner = 13,
        SemaAggregateBodyTokenBakedDeclarationUnsupported = 14
    },
    JaiSemaJir = "jai_sema.jir" {
        JaiSemaJirInternal = 1
    },
    JaiLink = "jai_link" {
        JaiLinkInvalidPlan = 1,
        JaiLinkResponseFile = 2,
        JaiLinkToolNotFound = 3,
        JaiLinkSpawn = 4,
        JaiLinkFailed = 5,
        JaiLinkMissingOutput = 6,
        JaiLinkMissingArchive = 7,
        JaiLinkRuntimeArchiveIdentity = 9,
        JaiLinkDriver = 10,
        JaiLinkTarget = 11,
        JaiLinkUndefinedForeignSymbol = 13
    },
    JaiCodegenLlvm = "jai_codegen_llvm" {
        JaiCodegenLlvmTypedConstantEnvironmentVerification = 1,
        JaiCodegenLlvmTypedConstantVerification = 2,
        JaiCodegenLlvmJirVerification = 3,
        JaiCodegenLlvmMissingType = 4,
        JaiCodegenLlvmMissingValue = 5,
        JaiCodegenLlvmMissingPlace = 6,
        JaiCodegenLlvmMissingConstant = 7,
        JaiCodegenLlvmUnsupportedType = 8,
        JaiCodegenLlvmUnsupportedInstruction = 9,
        JaiCodegenLlvmUnsupportedTerminator = 10,
        JaiCodegenLlvmInvalidFunction = 11,
        JaiCodegenLlvmLlvm = 12,
        JaiCodegenLlvmIo = 13
    },
    ArrayExtent = "array-extent" {
        ArrayExtentNotCompileTimeInteger = 1,
        ArrayExtentDoesNotFit = 2
    },
    JaiCtfeCoordinator = "jai_ctfe.coordinator" {
        JaiCtfeCoordinatorPrimary = 1,
        JaiCtfeCoordinatorCauseStart = 2
    },
    JaiCtfeDriver = "jai_ctfe.driver" {
        JaiCtfeDriverFailure = 1
    },
    JaiDriverFailure = "jai_driver.failure" {
        JaiDriverFailureFallback = 1
    },
    JaiDriverNative = "jai_driver.native" {
        JaiDriverNativeEmptyObjectFragments = 3,
        JaiDriverNativeUnavailableBackend = 4,
        JaiDriverNativeFallback = 100
    },
    JaiDriverNativeContext = "jai_driver.native.context" {
        JaiDriverNativeContextIndex = 0
    },
    JaiEngineWorkspace = "jai_engine.workspace" {
        JaiEngineWorkspaceFailure = 1
    },
    JaiVmDataImage = "jai_vm.data_image" {
        JaiVmDataImageFailure = 1
    },
    SemaTypeInput = "sema-type-input" {
        SemaTypeInputNoSemanticType = 1,
        SemaTypeInputInvalidApplication = 2,
        SemaTypeInputInvalidMember = 3,
        SemaTypeInputEnvironmentUnavailable = 4,
        SemaTypeInputApplicationBinding = 5
    },
    SemaAlignment = "sema-alignment" {
        SemaAlignmentRequiresInteger = 1,
        SemaAlignmentInvalidValue = 2
    },
    SemaAggregateHeader = "sema-aggregate-header" {
        SemaAggregateHeaderFailure = 1
    },
    SemaUnionTag = "sema-union-tag" {
        SemaUnionTagMemberMissing = 1
    },
    SemaBytes = "sema-bytes" {
        SemaBytesInvalid = 1,
        SemaBytesLength = 2,
        SemaBytesOutOfRange = 3
    },
    SemaChar = "sema-char" {
        SemaCharInvalid = 1,
        SemaCharLength = 2,
        SemaCharOutOfRange = 3
    },
    SemaCast = "sema-cast" {
        SemaCastFailure = 1
    },
    SemaLiteral = "sema-literal" {
        SemaLiteralFailure = 1
    },
    SemaConstantExpression = "sema-constant-expression" {
        SemaConstantExpressionFailure = 1
    },
    SemaModify = "sema-modify" {
        SemaModifyCompileTimeProcedureFailure = 1,
        SemaModifyTypeApplicationFailure = 2
    },
    Test = "test" {
        TestIdentity = 1
    },
    TestRewrittenDiagnostic = "test-rewritten-diagnostic" {
        TestRewrittenDiagnosticIdentity = 1
    }
}

#[cfg(test)]
mod tests {
    use super::{ALL_DIAGNOSTIC_IDENTITY_KINDS, ALL_DIAGNOSTIC_NAMESPACES, DiagnosticIdentity};
    use crate::HashSet;

    #[test]
    fn diagnostic_identity_code_tables_are_unique() {
        let mut seen_pairs = HashSet::default();
        for kind in ALL_DIAGNOSTIC_IDENTITY_KINDS {
            let identity = DiagnosticIdentity::from_kind(*kind);
            let pair = (identity.namespace.as_str(), identity.kind);
            assert!(
                seen_pairs.insert(pair),
                "duplicate diagnostic identity code: {pair:?}"
            );
        }
        assert_eq!(seen_pairs.len(), ALL_DIAGNOSTIC_IDENTITY_KINDS.len());

        let mut namespaces = HashSet::default();
        for namespace in ALL_DIAGNOSTIC_NAMESPACES {
            assert!(
                namespaces.insert(namespace.as_str()),
                "duplicate diagnostic namespace: {}",
                namespace.as_str()
            );
        }
        assert_eq!(namespaces.len(), ALL_DIAGNOSTIC_NAMESPACES.len());
    }
}
