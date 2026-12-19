//! Host procedures a call can reach: the default allocator and the hosted
//! command line.

use std::sync::Arc;

use jai_memory::Representation;

use crate::machine::memory::{AllocationValue, HeapFailure, StorageReference};
use crate::machine::{
    ActivationIdentity, Fault, Host, Machine, Program, ReferenceInterpretation, WorkspaceOperation,
    WorkspaceReply,
};

fn default_allocator_result(
    result: Result<AllocationValue, HeapFailure>,
) -> Result<Arc<Representation<ReferenceInterpretation>>, Fault> {
    match result {
        Ok(allocation) => Ok(allocation.into_representation()),
        Err(HeapFailure::OutOfMemory) => scalar(0),
        Err(HeapFailure::Fault(fault)) => Err(fault),
    }
}

fn scalar(value: u64) -> Result<Arc<Representation<ReferenceInterpretation>>, Fault> {
    Representation::initialized(&value.to_le_bytes())
        .map(Arc::new)
        .map_err(|error| Fault::new(error.to_string()))
}

/// The compile-time storage an interned address names.
///
/// A host reply that hands back an interned address must carry this reference:
/// the bare word is a compiler-process address, and publishing it into retained
/// data would emit a number the final program cannot use.
fn interned_reference(machine: &Machine, address: u64) -> Result<StorageReference, Fault> {
    machine
        .memory
        .storage_reference(address)
        .ok_or_else(|| Fault::new("interned compile-time storage lost its backing"))
}

/// A Jai string descriptor whose data word keeps the storage it names.
fn string_descriptor(
    count: usize,
    data: AllocationValue,
) -> Result<Representation<ReferenceInterpretation>, Fault> {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&(count as u64).to_le_bytes());
    bytes[8..].copy_from_slice(&data.address.to_le_bytes());
    let mut descriptor =
        Representation::initialized(&bytes).map_err(|error| Fault::new(error.to_string()))?;
    // The detached descriptor retires only its own plain bytes.
    drop(
        descriptor
            .write_reference(
                8..16,
                &data.address.to_le_bytes(),
                ReferenceInterpretation::Storage(data.reference),
            )
            .map_err(|refused| Fault::new(refused.error.to_string()))?,
    );
    Ok(descriptor)
}

fn storage_reference(
    arguments: &[Representation<ReferenceInterpretation>],
    index: usize,
) -> Result<Option<StorageReference>, Fault> {
    let Some(value) = arguments.get(index) else {
        return Ok(None);
    };
    Ok(value
        .interpretations(0..value.len())
        .map_err(|error| Fault::new(error.to_string()))?
        .find_map(|(interpretation, _)| match interpretation {
            ReferenceInterpretation::Storage(reference) => Some(reference.clone()),
            _ => None,
        }))
}

/// Run a host procedure on the argument bytes a call passed it.
pub(in crate::machine) fn call_host(
    machine: &mut Machine,
    program: &dyn Program,
    host: Host,
    activation: ActivationIdentity,
    operation_sequence: &mut u64,
    applied: &mut Option<jai_comptime_protocol::HostReplySlot>,
    arguments: &[Representation<ReferenceInterpretation>],
) -> Result<Vec<Arc<Representation<ReferenceInterpretation>>>, Fault> {
    let word = |index: usize| -> Result<u64, Fault> {
        let value = arguments
            .get(index)
            .ok_or_else(|| Fault::new(format!("{host:?} expects more arguments")))?;
        let bytes = value
            .initialized_bytes(0..value.len())
            .map_err(crate::machine::memory::representation_fault)?;
        let mut buffer = [0u8; 8];
        let size = bytes.len().min(8);
        buffer[..size].copy_from_slice(&bytes[..size]);
        Ok(u64::from_le_bytes(buffer))
    };
    let result = match host {
        Host::DefaultAllocator => {
            // Allocator_Proc: (mode, size, old_size, old_memory, proc_data).
            // Sizes are signed; decide nonpositive policy before converting for the heap.
            let (mode, size, memory) = (word(0)? as i64, word(1)? as i64, word(3)?);
            use jai_runtime_abi::allocator_mode;

            match mode {
                allocator_mode::ALLOCATE if size <= 0 => 0,
                allocator_mode::RESIZE if size <= 0 => {
                    let reference = storage_reference(arguments, 3)?;
                    machine
                        .memory
                        .validate_allocator_pointer(memory, reference.as_ref())?;
                    machine.memory.free(memory)?;
                    0
                },
                allocator_mode::ALLOCATE => {
                    return Ok(vec![default_allocator_result(
                        machine.memory.allocate(size as u64, 16),
                    )?]);
                },
                allocator_mode::RESIZE => {
                    let reference = storage_reference(arguments, 3)?;
                    machine
                        .memory
                        .validate_allocator_pointer(memory, reference.as_ref())?;
                    return Ok(vec![default_allocator_result(machine.memory.reallocate(
                        memory,
                        size as u64,
                        16,
                    ))?]);
                },
                allocator_mode::FREE => {
                    let reference = storage_reference(arguments, 3)?;
                    machine
                        .memory
                        .validate_allocator_pointer(memory, reference.as_ref())?;
                    machine.memory.free(memory)?;
                    0
                },
                allocator_mode::IS_THIS_YOURS if machine.memory.owns(memory) => {
                    // Answer with the caller's own pointer so the reply still
                    // names its allocation instead of a bare address word.
                    return Ok(vec![match storage_reference(arguments, 3)? {
                        Some(reference) => Arc::new(reference.pointer_representation()),
                        None => scalar(memory)?,
                    }]);
                },
                allocator_mode::CAPS => {
                    if memory != 0 {
                        let name = jai_runtime_abi::DEFAULT_ALLOCATOR_NAME.as_bytes();
                        let data = machine.memory.intern_c_string(name)?;
                        let descriptor = string_descriptor(name.len(), data)?;
                        // SAFETY: Allocator_Proc CAPS supplies the result
                        // descriptor and its validity/lifetime contract.
                        unsafe {
                            machine
                                .memory
                                .write_pointer_representation(memory, &descriptor)?
                        };
                    }
                    jai_runtime_abi::DEFAULT_ALLOCATOR_CAPS
                },
                _ => 0,
            }
        },
        Host::DefaultAllocatorReset => return Ok(Vec::new()),
        Host::HostedArgc => match super::super::workspace::serve_workspace_operation(
            program,
            activation,
            operation_sequence,
            applied,
            None,
            None,
            None,
            WorkspaceOperation::HostedArgc,
            machine.entered_execution(),
        )? {
            WorkspaceReply::Count(count) => {
                let count = i32::try_from(count)
                    .map_err(|_| Fault::new("the hosted argument count exceeds s32"))?;
                let value = Representation::initialized(&count.to_le_bytes())
                    .map_err(|error| Fault::new(error.to_string()))?;
                return Ok(vec![Arc::new(value)]);
            },
            _ => return Err(Fault::new("hosted argc returned an unexpected reply")),
        },
        Host::HostedArgv => {
            let arguments = match super::super::workspace::serve_workspace_operation(
                program,
                activation,
                operation_sequence,
                applied,
                None,
                None,
                None,
                WorkspaceOperation::HostedArguments,
                machine.entered_execution(),
            )? {
                WorkspaceReply::ByteLists(arguments) => arguments,
                _ => return Err(Fault::new("hosted argv returned an unexpected reply")),
            };
            let address = machine.memory.hosted_argv_address(&arguments)?;
            return Ok(vec![Arc::new(
                interned_reference(machine, address)?.pointer_representation(),
            )]);
        },
    };
    Ok(vec![scalar(result)?])
}
