// Private execution resource for incremental readers. The VM does not read or
// pin the observed bytes. Native code returns zero (observation unavailable).
#scope_module

basic_begin_observation :: () -> u64 #no_context #compiler;

// Observe a live, nonempty byte range. True means the exact range and tag
// were already registered and have not been written since. Overlapping or
// unobservable registrations invalidate the scope. A zero tag makes any
// write invalidate it; otherwise a write consumes the registration.
basic_observe_range :: (scope: u64, address: *void, length: u64, tag: u64) -> bool #no_context #compiler;

// Alternatively, prove that an uninterrupted operation has not written to
// or retired earlier addressable guest storage. Fresh local and heap writes
// are fine. Do not register ranges. Only complete && !tag proves no writes;
// end the scope in either case. Like range observations, this requires ordinary
// synchronized access and cannot replace a native or atomic synchronization.
basic_begin_prior_write_observation :: () -> u64 #no_context #compiler;

// A complete poll reports no change (zero) or the unique changed tag. Its
// consumer must refresh and re-register that input. Anything else, including
// a possible native handoff or expired storage, requires reading from roots.
basic_poll_observation :: (scope: u64) -> tag: u64, complete: bool #no_context #compiler;
basic_end_observation :: (scope: u64) #no_context #compiler;
