use std::ptr::NonNull;

use jai_abi::ReturnTransport;

use crate::bridge::{NativeBuffer, RegisterFrame};
#[cfg(test)]
use crate::errno;
use crate::errno::errno_location;
use crate::{
    FfiArgument, FfiError, FfiValue, NativeSignature, NativeSymbol, NativeValueKind, SymbolAddress,
};

/// Invoke an address through its prepared source signature. The execution
/// cell carries Win32 last-error across calls, even when loader resolution,
/// VM suspension or host I/O intervenes. Publish the callee's errno and
/// last-error to this thread after releasing call storage and the symbol.
///
/// # Safety
/// The address must remain callable and implement `signature`. Pointers in
/// arguments must satisfy the foreign declaration's validity and lifetime
/// contract. A foreign unwind must not cross this boundary.
pub unsafe fn call(
    signature: &NativeSignature,
    symbol: impl NativeSymbol,
    arguments: &[FfiArgument<'_>],
    initial_errno: i32,
    fp: &crate::NativeEnvironment,
) -> Result<FfiValue, FfiError> {
    let errno_slot = errno_location();
    let address = symbol.address();
    // SAFETY: the caller owns the signature/address agreement. All native
    // storage and conversions are validated before the bridge enters C. The
    // owned `symbol` remains live through the native return, including its
    // library-use claim when it is a `LoadedSymbol`.
    let (value, final_errno) =
        unsafe { call_inner(signature, address, arguments, initial_errno, errno_slot, fp)? };
    drop(symbol);
    // Marshalling and storage cleanup may allocate or call libc. Restore the
    // callee's errno only after that work is finished.
    // SAFETY: errno_slot remains this thread's live, writable errno slot.
    unsafe { *errno_slot.as_ptr() = final_errno };
    fp.last_error.get().install();
    Ok(value)
}

/// Marshal and invoke a native target after selecting its errno slot.
///
/// # Safety
/// The target and pointer arguments must satisfy `call`'s contract. `errno_slot`
/// must remain this thread's live, writable errno slot throughout the call.
unsafe fn call_inner(
    signature: &NativeSignature,
    symbol: SymbolAddress,
    arguments: &[FfiArgument<'_>],
    initial_errno: i32,
    errno_slot: NonNull<i32>,
    fp: &crate::NativeEnvironment,
) -> Result<(FfiValue, i32), FfiError> {
    let plan = signature.plan().canonical();
    if arguments.len() != plan.parameters().len() {
        return Err(FfiError::Call(format!(
            "native signature expects {} arguments, received {}",
            plan.parameters().len(),
            arguments.len()
        )));
    }
    // A home-space-only frame needs no heap backing: the bridge always
    // reserves Win64's four slots even when there are no bytes to copy.
    let mut stack_size = plan.stack_size() as usize;
    if cfg!(all(windows, target_arch = "x86_64")) && stack_size == 4 * size_of::<u64>() {
        stack_size = 0;
    }
    let mut stack = vec![0u8; stack_size];
    let mut caller_copies = Vec::new();
    let mut frame = RegisterFrame {
        stack_align: 16,
        vector_count: u64::from(plan.vector_register_count()),
        ..RegisterFrame::default()
    };
    let return_plan = plan.returns().first().map(|value| value.layout());
    let mut scalar_output = crate::scalar::NativeScalar::default();
    let mut aggregate_output = return_plan
        .filter(|_| signature.result() == Some(NativeValueKind::Aggregate))
        .map(|value| NativeBuffer::new(value.size() as usize, value.alignment().get() as usize))
        .transpose()?;
    let output = match &aggregate_output {
        Some(output) => output.as_ptr(),
        None => {
            if let Some(value) = return_plan {
                assert!(
                    value.size() <= scalar_output.0.len() as u64
                        && value.alignment().get() <= std::mem::align_of_val(&scalar_output) as u64
                );
            }
            scalar_output.0.as_mut_ptr()
        },
    };
    if let Some(register) = crate::transfer::sret(plan) {
        frame.integer[register] = output as u64;
    }
    for (index, ((argument, kind), parameter)) in arguments
        .iter()
        .zip(signature.arguments())
        .zip(plan.parameters())
        .enumerate()
    {
        let value = parameter.value().layout();
        let scalar;
        let bytes = match (argument, kind) {
            (FfiArgument::Scalar(input), NativeValueKind::Scalar(_)) => {
                scalar = signature
                    .scalar_argument(index)
                    .expect("scalar argument")
                    .marshal(*input)?;
                scalar.native()
            },
            (FfiArgument::Aggregate(bytes), NativeValueKind::Aggregate) => bytes,
            _ => {
                return Err(FfiError::Call(
                    "native argument representation does not match its prepared signature".into(),
                ));
            },
        };
        if bytes.len() as u64 != value.size() {
            return Err(FfiError::Call(format!(
                "native argument has {} bytes, expected {}",
                bytes.len(),
                value.size(),
            )));
        }
        if let jai_abi::ParameterTransport::Indirect(copy) = parameter.transport() {
            let alignment = copy.temporary_alignment().expect("caller copy alignment");
            let storage = NativeBuffer::new(bytes.len(), alignment.get() as usize)?;
            // SAFETY: this new, disjoint allocation holds the entire source
            // value. Its owner survives any reentry through the native call.
            unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), storage.as_ptr(), bytes.len()) };
            crate::transfer::caller_copy_pointer(copy)
                .destination(8, &mut frame.integer, &mut frame.vector, &mut stack)
                .copy_from_slice(&(storage.as_ptr() as u64).to_ne_bytes());
            caller_copies.push(storage);
            continue;
        }
        // SysV over-aligned C objects are passed byval; register arguments
        // and ignored empty records impose no stack-alignment requirement.
        if let jai_abi::ParameterTransport::ByValStack(byval) = parameter.transport() {
            frame.stack_align = frame
                .stack_align
                .max(byval.stack().alignment().get() as usize);
        }
        let extended = scalar_extension(kind, bytes);
        crate::transfer::argument(parameter.transport(), |source, dest| {
            // Widen into a register only. On Darwin ARM64 adjacent narrow
            // arguments can share the same eight bytes on the stack.
            if let Some(bits) = extended
                && matches!(dest, crate::transfer::FrameBytes::Integer(_, 0))
            {
                dest.destination(8, &mut frame.integer, &mut frame.vector, &mut stack)
                    .copy_from_slice(&bits);
            } else {
                dest.destination(
                    source.len(),
                    &mut frame.integer,
                    &mut frame.vector,
                    &mut stack,
                )
                .copy_from_slice(&bytes[source]);
            }
        });
    }
    if let jai_abi::VariadicTransport::NativeTail(tail) = plan.variadic() {
        for position in tail.win64_float_mirrors() {
            let slot = position.index() as usize;
            frame.integer[slot] = frame.vector[slot];
        }
    }
    frame.stack = stack.as_ptr();
    frame.stack_size = stack.len();
    // SAFETY: the slot is thread-local and all preparatory work is finished.
    unsafe { *errno_slot.as_ptr() = initial_errno };
    // SAFETY: validated storage and the shared ABI plan agree; the caller
    // guarantees the target's declaration and pointer arguments.
    unsafe { crate::bridge::invoke(symbol.as_ptr(), &mut frame, fp) };
    // SAFETY: errno_slot remains the current thread's live errno slot.
    let final_errno = unsafe { *errno_slot.as_ptr() };
    drop(caller_copies);
    let value = match (return_plan, signature.result()) {
        (Some(value), Some(kind)) => {
            if let ReturnTransport::Direct(direct) = plan.return_transport() {
                crate::transfer::direct(direct, |range, source| {
                    let ptr = source.address(
                        &frame.returned_integer,
                        &frame.returned_vector,
                        std::ptr::null(),
                    );
                    // SAFETY: the validated fragment lies within the allocated result;
                    // the source designates the corresponding direct return register.
                    unsafe {
                        std::ptr::copy_nonoverlapping(ptr, output.add(range.start), range.len())
                    };
                });
            }
            if let Some(output) = aggregate_output.as_mut() {
                output.clear_padding(signature.result_padding());
                // SAFETY: the callee initialized the fields and clear_padding
                // initialized all other bytes. The buffer now has no writers.
                FfiValue::from_native(kind, unsafe { output.bytes(value.size() as usize) })
            } else {
                FfiValue::from_native(kind, &scalar_output.0)
            }
        },
        _ => FfiValue::Unit,
    };
    Ok((value, final_errno))
}

pub(crate) fn scalar_extension(kind: &NativeValueKind, bytes: &[u8]) -> Option<[u8; 8]> {
    let NativeValueKind::Scalar(ty) = kind else {
        return None;
    };
    if bytes.len() >= 8 {
        return None;
    }
    crate::ScalarValue::from_native(*ty, bytes)
        .integer()
        .map(|integer| (integer as u64).to_ne_bytes())
}

#[cfg(test)]
mod tests;
