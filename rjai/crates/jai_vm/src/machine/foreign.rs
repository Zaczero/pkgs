//! Named and indirect C calls consume the same image-owned native signature.

use std::collections::BTreeSet;
use std::sync::{Arc, mpsc};

use jai_ffi::{
    FfiArgument, FfiValue, LibraryLease, NativePointeeLayout, NativeSignature, NativeValueKind,
    Scalar, ScalarValue, SymbolAddress,
};
use jai_memory::ReferenceObservation;

use super::callback::{CallReturn, Trap};
use super::decode::{ForeignSite, ForeignTarget, Kind, NativeCall};
use super::exec::{self, ExecutionSite, Frame, SlotWindow};
use super::memory::{NativeStorageUse, NativeVisibilityPreparation, StorageInputDemand};
use super::{Fault, Image, Machine, ProgramBehaviorKind, ReferenceInterpretation};

pub(super) enum NativePreparation {
    Call {
        invocation: NativeInvocation,
        custody: NativeCustody,
    },
    Exit(i32),
    BinderInput(Arc<StorageInputDemand>),
}

pub(super) struct NativeCompletion {
    pub(super) value: NativeValue,
    pub(super) trap: Option<Trap>,
    pub(super) deferred: std::collections::VecDeque<exec::DeferredOutput>,
}

pub(super) enum NativeValue {
    Call(Result<Option<NativeReturn>, Fault>),
    Setup(Result<(), Fault>),
    Lookup {
        target: ForeignTarget,
        resolution: Option<Arc<Resolution>>,
        symbol: Result<jai_ffi::LoadedSymbol, jai_ffi::FfiError>,
    },
}

/// Raw ABI output retains the selected source type through typed VM ingress.
pub(super) struct NativeReturn {
    pub(super) slot: u32,
    pub(super) kind: Kind,
    pub(super) ty: jai_semantic_model::TypeId,
    pub(super) value: FfiValue,
}

// Only an ordinary entry may subscribe to another ordinary entry. The
// operation, not the registry or a waiter, owns the notification lifetime.
// A weak slot cannot strand subscribers when the operation unwinds.
pub(super) struct Resolution {
    owner: std::thread::ThreadId,
    image: jai_ffi::LibraryId,
    target: ForeignTarget,
    image_waiters: jai_ffi::BookkeepingMutex<Vec<mpsc::Sender<String>>>,
    symbol_waiters: jai_ffi::BookkeepingMutex<Vec<mpsc::Sender<String>>>,
}

impl Resolution {
    // Enrollment and cache publication are serialized by NativeLibraries.
    // Disconnect to retry from cache on success or abandoned preparation.
    // A real loader error must reach every caller without replaying a resolver.
    fn publish(
        waiters: &jai_ffi::BookkeepingMutex<Vec<mpsc::Sender<String>>>,
        error: Option<&jai_ffi::FfiError>,
    ) {
        jai_ffi::preserving_native_errno(|| {
            let waiters = std::mem::take(&mut *waiters.lock());
            if !waiters.is_empty()
                && let Some(error) = error
            {
                let message = error.to_string();
                for sender in waiters {
                    // A cancelled caller has already withdrawn from the wait.
                    drop(sender.send(message.clone()));
                }
            }
        });
    }

    fn same_symbol(&self, target: &ForeignTarget) -> bool {
        self.target.library == target.library && self.target.symbol == target.symbol
    }

    fn subscribe(&self, target: &ForeignTarget) -> ForeignSymbolPreparation {
        let (sender, receiver) = mpsc::channel();
        // An identical caller waits for the entire lookup even if it arrived
        // while the image was still opening. Other names need only the image.
        if self.same_symbol(target) {
            self.symbol_waiters.lock().push(sender);
        } else {
            self.image_waiters.lock().push(sender);
        }
        ForeignSymbolPreparation::Native(NativeOperation::Wait {
            receiver,
            target: target.clone(),
        })
    }
}

pub(super) enum NativeOperation {
    Call(NativeInvocation),
    Wait {
        receiver: mpsc::Receiver<String>,
        target: ForeignTarget,
    },
    Load {
        target: ForeignTarget,
        resolution: Option<Arc<Resolution>>,
        load: jai_ffi::PreparedLibraryLoad,
        caller_trace: Vec<ExecutionSite>,
    },
    Lookup {
        target: ForeignTarget,
        resolution: Option<Arc<Resolution>>,
        lookup: jai_ffi::PreparedSymbolLookup,
        caller_trace: Vec<ExecutionSite>,
    },
    Complete(Result<NativeCompletion, Fault>),
}

#[expect(
    clippy::large_enum_variant,
    reason = "The Native preparation is the existing operation moved directly into Stop; boxing it here would allocate and immediately unbox on first symbol use."
)]
pub(super) enum ForeignSymbolPreparation {
    Ready(jai_ffi::LoadedSymbol),
    Native(NativeOperation),
}

pub(super) struct NativeCustody {
    _memory_uses: Vec<NativeStorageUse>,
    _library: Option<LibraryLease>,
}

/// Borrow both views of the live caller until native admission takes custody.
#[derive(Default)]
pub(super) struct NativeCaller<'a> {
    pub budget: Option<&'a crate::VmExecutionBudget>,
    pub frames: &'a [Frame],
    pub allocations: &'a [super::memory::StorageReference],
}

struct NativeReferences {
    storage: Vec<super::memory::StorageReference>,
    typed: Vec<TypedNativeRoot>,
}

pub(super) struct TypedNativeRoot {
    pub(super) reference: super::memory::StorageReference,
    pub(super) target: NativeStorageTarget,
    pub(super) argument: usize,
    pub(super) count: Option<u64>,
}

#[derive(Clone, Copy)]
pub(super) enum NativeStorageTarget {
    Typed(jai_semantic_model::TypeId),
    Bytes,
}

pub(super) struct NativeInvocation {
    signature: Arc<NativeSignature>,
    symbol: SymbolAddress,
    arguments: Vec<NativeArgument>,
    errno: i32,
    result: Option<(u32, Kind)>,
    caller_trace: Vec<ExecutionSite>,
    description: String,
}

enum NativeArgument {
    Scalar(ScalarValue),
    Aggregate(Vec<u8>),
}

pub(super) fn admit_source_pointee(
    reference: &super::memory::StorageReference,
    layout: &NativePointeeLayout,
    index: usize,
) -> Result<(), Fault> {
    if let Some(detail) = &layout.representation_difference {
        return Err(Fault::new(format!(
            "native argument {index} cannot borrow source storage with a different host layout: {detail}"
        )));
    }
    if !reference.address().is_multiple_of(layout.host_alignment) {
        return Err(Fault::new(format!(
            "native argument {index} requires host alignment {} for source storage",
            layout.host_alignment
        )));
    }
    Ok(())
}

pub(super) fn admit_pointer_target_with_layouts(
    reference: &super::memory::StorageReference,
    target: super::foreign_values::PointerTarget,
    image: &Image<'_>,
    layouts: &mut jai_semantic_model::LayoutStore,
    index: usize,
) -> Result<Option<NativeStorageTarget>, Fault> {
    match target {
        super::foreign_values::PointerTarget::Opaque
        | super::foreign_values::PointerTarget::Procedure
        | super::foreign_values::PointerTarget::Handle => Ok(None),
        super::foreign_values::PointerTarget::Typed(ty) => {
            let layout = jai_ffi::host_storage_layout_with_store(
                layouts,
                image.types,
                image.aggregates,
                image.target,
                ty,
            )
            .map_err(|error| {
                Fault::new(format!(
                    "native argument {index} has no comparable source layout: {error}"
                ))
            })?;
            admit_source_pointee(reference, &layout, index)?;
            Ok(Some(NativeStorageTarget::Typed(ty)))
        },
        super::foreign_values::PointerTarget::Bytes(_) => Ok(Some(NativeStorageTarget::Bytes)),
        super::foreign_values::PointerTarget::Dynamic => {
            if image.target.layout()
                == jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST).layout()
            {
                Ok(None)
            } else {
                Err(Fault::new(format!(
                    "native argument {index} contains a target-owned dynamic handle whose host representation is unavailable"
                )))
            }
        },
    }
}

/// Address coincidence alone cannot turn an opaque value into authority over a
/// managed allocation. Native-origin pointers may be reconciled with tracked
/// storage; other unproven addresses need a capability refusal at native entry.
pub(super) fn admit_native_address(
    interpretation: Option<&ReferenceInterpretation>,
    candidate: Option<super::memory::StorageReference>,
) -> Result<Option<super::memory::StorageReference>, Fault> {
    if let Some(reference) = interpretation.and_then(ReferenceInterpretation::storage) {
        return Ok(Some(reference.clone()));
    }
    if candidate.is_some()
        && !matches!(interpretation, Some(ReferenceInterpretation::NativePointer))
    {
        return Err(Fault::new(
            "cannot establish native custody for an opaque address in managed storage",
        ));
    }
    Ok(candidate)
}

impl NativeArgument {
    fn borrowed(&self) -> FfiArgument<'_> {
        match self {
            Self::Scalar(value) => FfiArgument::Scalar(*value),
            Self::Aggregate(bytes) => FfiArgument::Aggregate(bytes),
        }
    }
}

impl Machine {
    /// Admit a new reachable value before a call, callback return, or store can
    /// expose it to native code.
    pub(super) fn prepare_native_value_visibility(
        &self,
        image: &Image<'_>,
        ty: Option<jai_semantic_model::TypeId>,
        value: &jai_memory::Representation<ReferenceInterpretation>,
        mut references: Vec<super::memory::StorageReference>,
        frames: &[super::memory::StorageReference],
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<NativeVisibilityPreparation, Fault> {
        let mut selected = self.native_value_references(image, ty, value, 0, frames)?;
        references.append(&mut selected.storage);
        if references.is_empty() && selected.typed.is_empty() {
            return Ok(NativeVisibilityPreparation::Ready(Vec::new()));
        }
        self.memory.prepare_typed_native_visibility(
            references,
            selected.typed,
            frames,
            image,
            budget,
        )
    }

    pub(super) fn prepare_foreign(
        &mut self,
        image: &Image<'_>,
        site: &ForeignSite,
        symbol: jai_ffi::LoadedSymbol,
        errno: i32,
        slots: &mut SlotWindow<'_>,
        caller: NativeCaller<'_>,
    ) -> Result<NativePreparation, Fault> {
        let address = symbol.address();
        let references = if jai_ffi::is_process_exit(address) {
            NativeReferences {
                storage: Vec::new(),
                typed: Vec::new(),
            }
        } else {
            self.native_references(image, &site.call, slots, caller.allocations)?
        };
        self.prepare_symbol(
            address,
            Some(symbol.lease()),
            &site.call,
            errno,
            slots,
            references,
            image,
            caller,
            format!("`{}`", site.target.symbol),
        )
        .map_err(|failure| failure.describe(|| format!("`{}`", site.target.symbol)))
    }

    pub(super) fn prepare_native(
        &mut self,
        image: &Image<'_>,
        address: u64,
        library_lease: Option<LibraryLease>,
        native: &NativeCall,
        slots: &mut SlotWindow<'_>,
        caller: NativeCaller<'_>,
    ) -> Result<NativePreparation, Fault> {
        let errno = jai_ffi::errno();
        let symbol = SymbolAddress::from_raw(address).ok_or_else(|| {
            Fault::program_behavior(
                ProgramBehaviorKind::NullDereference,
                "call through a null procedure pointer",
            )
        })?;
        let references = if jai_ffi::is_process_exit(symbol) {
            NativeReferences {
                storage: Vec::new(),
                typed: Vec::new(),
            }
        } else {
            self.native_references(image, native, slots, caller.allocations)?
        };
        self.prepare_symbol(
            symbol,
            library_lease,
            native,
            errno,
            slots,
            references,
            image,
            caller,
            format!("native code at {address:#x}"),
        )
        .map_err(|failure| failure.describe(|| format!("native code at {address:#x}")))
    }

    fn native_references(
        &self,
        image: &Image<'_>,
        native: &NativeCall,
        slots: &SlotWindow<'_>,
        frames: &[super::memory::StorageReference],
    ) -> Result<NativeReferences, Fault> {
        let mut references = Vec::new();
        let mut typed = Vec::new();
        for (index, (slot, source)) in native.arguments.iter().enumerate() {
            let value = slots.representation(*slot, source.size() as usize)?;
            let mut selected = self.native_value_references(
                image,
                Some(native.signature.argument_types()[index]),
                &value,
                index,
                frames,
            )?;
            references.append(&mut selected.storage);
            typed.append(&mut selected.typed);
        }
        Ok(NativeReferences {
            storage: references,
            typed,
        })
    }

    /// The same typed reachable-edge admission serves call arguments, callback
    /// results, and writes into already native-visible storage.
    fn native_value_references(
        &self,
        image: &Image<'_>,
        ty: Option<jai_semantic_model::TypeId>,
        value: &jai_memory::Representation<ReferenceInterpretation>,
        argument: usize,
        frames: &[super::memory::StorageReference],
    ) -> Result<NativeReferences, Fault> {
        let mut references = Vec::new();
        let mut typed = Vec::new();
        let mut layouts = self.layouts(image);
        // An untyped byte copy has no declared fields to inspect. Still admit
        // every issued reference in its representation, including fragments.
        let pointers = match ty {
            Some(ty) => super::foreign_values::pointer_fields_with_layouts(
                image,
                &mut layouts,
                ty,
                Some(value),
            )?,
            None => Vec::new(),
        };
        for pointer in pointers {
            if pointer.target.is_handle() {
                continue;
            }
            let observation = super::memory::interpreted_reference(value, pointer.range.clone())
                .map_err(|error| Fault::new(error.to_string()))?;
            let interpretation = match observation {
                ReferenceObservation::Complete(interpretation) => Some(interpretation),
                _ => None,
            };
            let candidate = if interpretation
                .and_then(ReferenceInterpretation::storage)
                .is_some()
            {
                None
            } else {
                let bytes = value
                    .initialized_bytes(pointer.range.clone())
                    .map_err(crate::machine::memory::representation_fault)?;
                let address = u64::from_ne_bytes(bytes.try_into().expect("pointer width"));
                self.memory.native_argument_reference(address, frames)?
            };
            if let Some(reference) = admit_native_address(interpretation, candidate)? {
                let count = super::foreign_values::pointer_count(image, value, &pointer)?;
                if count != Some(0)
                    && let Some(target) = admit_pointer_target_with_layouts(
                        &reference,
                        pointer.target,
                        image,
                        &mut layouts,
                        argument,
                    )?
                {
                    typed.push(TypedNativeRoot {
                        reference: reference.clone(),
                        target,
                        argument,
                        count,
                    });
                }
                references.push(reference);
            }
        }
        // A Type or an address-preserving integer view can carry an issued
        // root even though its native scalar register class is U64.
        for (interpretation, range) in value
            .interpretations(0..value.len())
            .map_err(|error| Fault::new(error.to_string()))?
        {
            if let Some(reference) = interpretation.storage() {
                references.push(reference.clone());
            } else if matches!(interpretation, ReferenceInterpretation::NativePointer)
                && range.len() == 8
            {
                let bytes = value
                    .initialized_bytes(range)
                    .map_err(crate::machine::memory::representation_fault)?;
                let address = u64::from_ne_bytes(bytes.try_into().expect("pointer width"));
                if let Some(reference) = self.memory.native_argument_reference(address, frames)? {
                    references.push(reference);
                }
            }
        }
        Ok(NativeReferences {
            storage: references,
            typed,
        })
    }

    fn prepare_symbol(
        &mut self,
        symbol: SymbolAddress,
        library_lease: Option<LibraryLease>,
        native: &NativeCall,
        errno: i32,
        slots: &mut SlotWindow<'_>,
        references: NativeReferences,
        image: &Image<'_>,
        caller: NativeCaller<'_>,
        description: String,
    ) -> Result<NativePreparation, CallFailure> {
        let argument_storage = native
            .arguments
            .iter()
            .zip(native.signature.arguments())
            .zip(native.signature.plan().canonical().parameters())
            .enumerate()
            .map(|(index, (((slot, source), kind), value))| {
                Ok(match kind {
                    NativeValueKind::Aggregate => {
                        let bytes = slots
                            .native_aggregate_bytes(
                                *slot,
                                value.value().layout().size() as usize,
                                native.signature.argument_padding(index),
                            )
                            .map_err(CallFailure::Fault)?;
                        NativeArgument::Aggregate(bytes)
                    },
                    NativeValueKind::Scalar(_) => {
                        let bytes = slots
                            .bytes(*slot, source.size() as usize)
                            .map_err(CallFailure::Fault)?;
                        let prepared = native
                            .signature
                            .scalar_argument(index)
                            .expect("scalar argument");
                        let scalar = ScalarValue::from_native(prepared.source(), bytes);
                        NativeArgument::Scalar(scalar)
                    },
                })
            })
            .collect::<Result<Vec<_>, CallFailure>>()?;
        if jai_ffi::is_process_exit(symbol) {
            return match argument_storage.as_slice() {
                [NativeArgument::Scalar(status)] if let Some(status) = status.integer() => {
                    Ok(NativePreparation::Exit(status as i32))
                },
                _ => Err(CallFailure::Call("`exit` takes one integer status".into())),
            };
        }
        if let Some(lease) = &library_lease {
            self.retain_callback_library_uses(native, slots, lease)
                .map_err(CallFailure::Fault)?;
        }
        // Native and Jai shared memory uses native synchronization.
        // Marking the tracked Storage closure reads metadata only; a raw pointer
        // hidden from that closure retains ordinary unsafe-native limits.
        let memory_uses = match self
            .memory
            .prepare_typed_native_visibility(
                references.storage,
                references.typed,
                caller.allocations,
                image,
                caller.budget,
            )
            .map_err(CallFailure::Fault)?
        {
            NativeVisibilityPreparation::Ready(uses) => uses,
            NativeVisibilityPreparation::BinderInput(demand) => {
                return Ok(NativePreparation::BinderInput(demand));
            },
        };
        self.memory.mark_foreign();
        Ok(NativePreparation::Call {
            invocation: NativeInvocation {
                signature: Arc::clone(&native.signature),
                symbol,
                arguments: argument_storage,
                errno,
                result: native.result,
                caller_trace: exec::trace_frames(caller.frames),
                description,
            },
            custody: NativeCustody {
                _memory_uses: memory_uses,
                _library: library_lease,
            },
        })
    }

    pub(super) fn invoke_native(
        &mut self,
        invocation: NativeInvocation,
        callback_instruction_count: &mut u64,
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
        fp: &jai_ffi::NativeEnvironment,
    ) -> Result<NativeCompletion, Fault> {
        let arguments = invocation
            .arguments
            .iter()
            .map(NativeArgument::borrowed)
            .collect::<Vec<_>>();
        // Parent decision D1: callback faults are reported only after the native
        // call returns; no timeout or synthetic completion releases these claims.
        let returned = self.call_native_function_for_run(
            callback_instruction_count,
            budget,
            arithmetic_overflow_check,
            invocation.caller_trace,
            || {
                // SAFETY: executable preparation retained the source-declared
                // signature; the loader/indirect address denotes that native
                // declaration, and the VM owns its addressable argument storage.
                unsafe {
                    jai_ffi::call(
                        &invocation.signature,
                        invocation.symbol,
                        &arguments,
                        invocation.errno,
                        fp,
                    )
                }
            },
        );
        let CallReturn {
            value,
            trap,
            output,
        } = returned?;
        Ok(NativeCompletion {
            value: NativeValue::Call(
                value
                    .map(|value| {
                        invocation.result.map(|(slot, kind)| NativeReturn {
                            slot,
                            kind,
                            value,
                            ty: invocation
                                .signature
                                .result_type()
                                .expect("a prepared native result retains its source type"),
                        })
                    })
                    .map_err(|failure| {
                        CallFailure::Call(failure.to_string()).describe(|| invocation.description)
                    }),
            ),
            trap,
            deferred: output,
        })
    }

    pub(super) fn prepare_foreign_symbol(
        &self,
        target: &ForeignTarget,
        frames: &[Frame],
    ) -> Result<ForeignSymbolPreparation, Fault> {
        let key = (target.library.clone(), target.symbol.clone());
        let mut libraries = self.native_libraries();
        if let Some(symbol) = libraries.symbols.get(&key) {
            return Ok(ForeignSymbolPreparation::Ready(symbol.clone()));
        }
        // The FFI store validates the literal operand and owns canonical
        // identity. Never substitute request spelling for an image reservation.
        let prepared = libraries.store.prepare_load(&target.library);
        let ordinary = self.loader_admission == jai_ffi::NativeLoaderAdmission::Ordinary;
        if ordinary {
            libraries
                .resolving
                .retain(|entry| entry.strong_count() != 0);
            for entry in libraries
                .resolving
                .iter()
                .filter_map(std::sync::Weak::upgrade)
            {
                if entry.owner == std::thread::current_id() {
                    continue;
                }
                match &prepared {
                    Err(jai_ffi::FfiError::LoadInProgress { id, .. }) if *id == entry.image => {
                        return Ok(entry.subscribe(target));
                    },
                    Ok(jai_ffi::LibraryLoadPreparation::Ready(id))
                        if *id == entry.image && entry.same_symbol(target) =>
                    {
                        return Ok(entry.subscribe(target));
                    },
                    _ => {},
                }
            }
        }
        let prepared = prepared.map_err(|error| foreign_resolution_fault(target, error))?;
        let resolution = ordinary.then(|| {
            let entry = Arc::new(Resolution {
                owner: std::thread::current_id(),
                image: match &prepared {
                    jai_ffi::LibraryLoadPreparation::Ready(id) => *id,
                    jai_ffi::LibraryLoadPreparation::Open(load) => load.id(),
                },
                target: target.clone(),
                image_waiters: Default::default(),
                symbol_waiters: Default::default(),
            });
            libraries.resolving.push(Arc::downgrade(&entry));
            entry
        });
        let operation = match prepared {
            jai_ffi::LibraryLoadPreparation::Open(load) => {
                drop(libraries);
                NativeOperation::Load {
                    target: target.clone(),
                    resolution,
                    load,
                    caller_trace: exec::trace_frames(frames),
                }
            },
            jai_ffi::LibraryLoadPreparation::Ready(library) => {
                let lookup = libraries
                    .store
                    .prepare_symbol(library, &target.symbol)
                    .map_err(|error| foreign_resolution_fault(target, error))?;
                drop(libraries);
                NativeOperation::Lookup {
                    target: target.clone(),
                    resolution,
                    lookup,
                    caller_trace: exec::trace_frames(frames),
                }
            },
        };
        Ok(ForeignSymbolPreparation::Native(operation))
    }

    pub(super) fn invoke_native_operation(
        &mut self,
        operation: NativeOperation,
        callback_instruction_count: &mut u64,
        budget: Option<&crate::VmExecutionBudget>,
        arithmetic_overflow_check: jai_engine::RuntimeCheckMode,
        fp: Option<&jai_ffi::NativeEnvironment>,
    ) -> Result<NativeCompletion, Fault> {
        let admission = self.loader_admission;
        let (target, resolution, lookup, caller_trace, mut deferred) = match operation {
            NativeOperation::Wait { receiver, target } => {
                // Parked outside the registry and any loader scope. Cancellation
                // withdraws only this observer, never the owner's native work.
                let result = jai_ffi::preserving_native_errno(|| {
                    loop {
                        if let Some(budget) = budget {
                            budget.poll().map_err(Fault::execution_budget)?;
                        }
                        match receiver.recv_timeout(std::time::Duration::from_millis(20)) {
                            Err(mpsc::RecvTimeoutError::Timeout) => continue,
                            Err(mpsc::RecvTimeoutError::Disconnected) => break Ok(()),
                            Ok(message) => {
                                let mut fault = Fault::foreign_library(message);
                                fault.location = target.library_declaration;
                                break Err(fault);
                            },
                        }
                    }
                });
                // ResolveForeign restores errno and resumes the same PC without
                // charging the instruction again. Hit the cache or finish lookup
                // with this caller's native state, never the owner's TLS.
                return Ok(NativeCompletion {
                    value: NativeValue::Setup(result),
                    trap: None,
                    deferred: Default::default(),
                });
            },
            NativeOperation::Call(invocation) => {
                return self.invoke_native(
                    invocation,
                    callback_instruction_count,
                    budget,
                    arithmetic_overflow_check,
                    fp.expect("an actual native call retains its floating-point cell"),
                );
            },
            NativeOperation::Complete(completion) => return completion,
            NativeOperation::Load {
                target,
                resolution,
                load,
                caller_trace,
            } => {
                let returned = self.call_native_function_for_run(
                    callback_instruction_count,
                    budget,
                    arithmetic_overflow_check,
                    caller_trace.clone(),
                    || {
                        load.perform(
                            admission,
                            fp.expect("a source load retains its floating-point cell"),
                        )
                    },
                )?;
                let library = {
                    let mut libraries = self.native_libraries();
                    let result = libraries
                        .store
                        .complete_load(returned.value)
                        .expect("a returning load retains its exact world reservation");
                    if let Some(entry) = &resolution {
                        Resolution::publish(&entry.image_waiters, result.as_ref().err());
                        if let Err(error) = &result {
                            Resolution::publish(&entry.symbol_waiters, Some(error));
                        }
                    }
                    result.map_err(|error| foreign_resolution_fault(&target, error))
                };
                if returned.trap.is_some() {
                    return Ok(NativeCompletion {
                        value: NativeValue::Setup(library.map(|_| ())),
                        trap: returned.trap,
                        deferred: returned.output,
                    });
                }
                let lookup = library.and_then(|library| {
                    // Finish the reservation even on cancellation. A constructor
                    // may have outlived its budget; don't then enter a resolver.
                    if let Some(budget) = budget {
                        budget.poll().map_err(Fault::execution_budget)?;
                    }
                    self.native_libraries()
                        .store
                        .prepare_symbol(library, &target.symbol)
                        .map_err(|error| foreign_resolution_fault(&target, error))
                });
                let lookup = match lookup {
                    Ok(lookup) => lookup,
                    Err(fault) => {
                        return Ok(NativeCompletion {
                            value: NativeValue::Setup(Err(fault)),
                            trap: None,
                            deferred: returned.output,
                        });
                    },
                };
                (target, resolution, lookup, caller_trace, returned.output)
            },
            NativeOperation::Lookup {
                target,
                resolution,
                lookup,
                caller_trace,
            } => (
                target,
                resolution,
                lookup,
                caller_trace,
                std::collections::VecDeque::new(),
            ),
        };
        let returned = match self.call_native_function_for_run(
            callback_instruction_count,
            budget,
            arithmetic_overflow_check,
            caller_trace,
            || {
                lookup.perform(
                    admission,
                    fp.expect("a source lookup retains its floating-point cell"),
                )
            },
        ) {
            Ok(returned) => returned,
            Err(fault) => {
                return Ok(NativeCompletion {
                    value: NativeValue::Setup(Err(fault)),
                    trap: None,
                    deferred,
                });
            },
        };
        deferred.extend(returned.output);
        Ok(NativeCompletion {
            value: NativeValue::Lookup {
                target,
                resolution,
                symbol: returned.value,
            },
            trap: returned.trap,
            deferred,
        })
    }

    pub(super) fn complete_native_value(
        &mut self,
        value: NativeValue,
    ) -> Result<Option<NativeReturn>, Fault> {
        match value {
            NativeValue::Call(output) => output,
            NativeValue::Setup(result) => result.map(|()| None),
            NativeValue::Lookup {
                target,
                resolution,
                symbol,
            } => {
                let retired = {
                    let mut libraries = self.native_libraries();
                    if let Some(entry) = resolution {
                        Resolution::publish(&entry.symbol_waiters, symbol.as_ref().err());
                    }
                    let symbol =
                        symbol.map_err(|error| foreign_resolution_fault(&target, error))?;
                    libraries
                        .symbols
                        .insert((target.library, target.symbol), symbol)
                };
                drop(retired);
                Ok(None)
            },
        }
    }

    fn retain_callback_library_uses(
        &mut self,
        native: &NativeCall,
        slots: &SlotWindow<'_>,
        lease: &LibraryLease,
    ) -> Result<(), Fault> {
        let mut functions = BTreeSet::new();
        for ((slot, source), kind) in native.arguments.iter().zip(native.signature.arguments()) {
            match kind {
                NativeValueKind::Scalar(Scalar::Pointer) => {
                    if let Some(ReferenceInterpretation::Procedure(reference)) =
                        slots.interpretation(*slot)?
                    {
                        functions.insert(
                            self.function_id_for_product(reference.product(), reference.body())?,
                        );
                    }
                },
                NativeValueKind::Aggregate => {
                    let value = slots.representation(*slot, source.size() as usize)?;
                    for (interpretation, _) in value
                        .interpretations(0..value.len())
                        .map_err(|error| Fault::new(error.to_string()))?
                    {
                        if let ReferenceInterpretation::Procedure(reference) = interpretation {
                            functions.insert(
                                self.function_id_for_product(
                                    reference.product(),
                                    reference.body(),
                                )?,
                            );
                        }
                    }
                },
                NativeValueKind::Scalar(_) => {},
            }
        }
        for function in functions {
            self.retain_callback_library(function, lease.clone())?;
        }
        Ok(())
    }
}

fn foreign_resolution_fault(target: &ForeignTarget, error: jai_ffi::FfiError) -> Fault {
    let mut fault = match error {
        error @ (jai_ffi::FfiError::InvalidLibraryPath(_)
        | jai_ffi::FfiError::LoaderTokenInLiteralPath { .. }
        | jai_ffi::FfiError::Load { .. }
        | jai_ffi::FfiError::LoadInProgress { .. }
        | jai_ffi::FfiError::Symbol { .. }) => Fault::foreign_library(error.to_string()),
        error => Fault::new(error.to_string()),
    };
    fault.location = target.library_declaration.clone();
    fault
}

enum CallFailure {
    Call(String),
    Fault(Fault),
}

impl CallFailure {
    fn describe(self, callee: impl FnOnce() -> String) -> Fault {
        match self {
            Self::Call(error) => Fault::new(format!("call to {} failed: {error}", callee())),
            Self::Fault(fault) => fault,
        }
    }
}
