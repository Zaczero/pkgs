//! The hosted runtime packaged as the static archive a Jai program links.
//!
//! `jai_runtime` stays an ordinary `no_std` library so the compiler and its
//! tests can link it beside std, whose panic handler and unwind personality
//! would collide with these. The two items only a final image may define live
//! here, and nothing else may.
#![no_std]
#![feature(lang_items)]
#![expect(
    internal_features,
    reason = "the no_std final archive supplies a language item"
)]

extern crate jai_runtime;

/// Nothing in the runtime recovers from a panic, so it reports and aborts.
#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    const MESSAGE: &[u8] = b"jai runtime: internal panic\n";
    // SAFETY: MESSAGE is a live static buffer for its full length; abort
    // terminates the process without unwinding through the foreign ABI.
    unsafe {
        libc::write(2, MESSAGE.as_ptr().cast(), MESSAGE.len() as _);
        libc::abort()
    }
}

/// The precompiled `core` carries unwind tables that name this personality
/// under either panic strategy, so the archive must define it. Nothing
/// unwinds through the runtime; a foreign unwind that reaches one of its
/// frames aborts, as Rust's `extern "C"` boundary requires.
#[lang = "eh_personality"]
extern "C" fn eh_personality() -> ! {
    // SAFETY: abort has no pointer arguments and does not return.
    unsafe { libc::abort() }
}
