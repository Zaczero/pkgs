//! The compiler's dedicated stack and the descent floor its guards check.

use std::cell::Cell;

pub const COMPILER_STACK_SIZE: usize = 16 * 1024 * 1024;
// Floors compare stack addresses on the downward-growing stacks admitted
// by the host gate. Use the requested reservation, not the current committed
// extent: Windows grows the committed part of a thread stack on demand.
// Reserve headroom for reporting and unwinding rather than depending on any
// one logical nesting limit to contain all compiler work.
const COMPILER_STACK_MARGIN: usize = 9 * 1024 * 1024 + 405 * 1024;

thread_local! {
    static DESCENT_FLOOR: Cell<Option<usize>> = const { Cell::new(None) };
}

#[inline(never)]
fn stack_address() -> usize {
    let anchor = 0u8;
    &anchor as *const u8 as usize
}

/// How far the compiler may descend before a guard must report instead of
/// recursing further. The default is what the shipped stack leaves once its
/// margin is reserved.
pub const COMPILER_DESCENT_BUDGET: usize = COMPILER_STACK_SIZE - COMPILER_STACK_MARGIN;

/// The name of the environment variable that narrows the descent budget.
///
/// A depth guard is reached by descending past the budget, and how deep that
/// is depends on frame sizes, which change with the build profile. Narrowing
/// the budget puts every guard within a few hundred frames, so a caller can
/// reach one without a source large enough to be slow to compile. The real
/// stack is untouched, so a narrowed budget cannot overflow it.
pub const DESCENT_BUDGET_VARIABLE: &str = "JAI_COMPILER_DESCENT_BUDGET";

fn configured_descent_budget() -> usize {
    // Below the largest reserve a guard asks for, every guard would report at
    // once and nothing would be measured, so the request is clamped.
    const SMALLEST_USEFUL_BUDGET: usize = 128 * 1024;
    std::env::var(DESCENT_BUDGET_VARIABLE)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .map_or(COMPILER_DESCENT_BUDGET, |budget| {
            budget.clamp(SMALLEST_USEFUL_BUDGET, COMPILER_DESCENT_BUDGET)
        })
}

/// Set the lower address at which compiler descent must stop for this thread.
pub fn initialize_stack_floor() {
    let floor = stack_address().saturating_sub(configured_descent_budget());
    DESCENT_FLOOR.with(|cell| cell.set(Some(floor)));
}

/// Set a floor for a thread whose stack size differs from the compiler default.
pub fn initialize_stack_floor_with_size(stack_size: usize) {
    let floor = stack_address().saturating_sub(stack_size.saturating_sub(COMPILER_STACK_MARGIN));
    DESCENT_FLOOR.with(|cell| cell.set(Some(floor)));
}

/// Whether this thread has an explicit compiler stack floor.
pub fn stack_floor_is_configured() -> bool {
    DESCENT_FLOOR.with(|cell| cell.get().is_some())
}

pub fn assert_stack_floor_configured() {
    assert!(
        stack_floor_is_configured(),
        "compiler stack floor is not configured"
    );
}

#[inline]
pub fn stack_exhausted() -> bool {
    DESCENT_FLOOR.with(|cell| {
        let floor = cell.get().expect("compiler stack floor is not configured");
        stack_address() <= floor
    })
}

#[inline]
pub fn stack_exhausted_with_reserve(reserve: usize) -> bool {
    DESCENT_FLOOR.with(|cell| {
        let floor = cell.get().expect("compiler stack floor is not configured");
        stack_address().saturating_sub(reserve) <= floor
    })
}

/// The host refused to create the thread required for compiler recursion.
#[derive(Debug, thiserror::Error)]
#[error("cannot start compiler thread: {0}")]
pub struct CompilerStackSpawnError(#[source] std::io::Error);

/// Run on the configured compiler stack, acquiring one when necessary.
/// A spawn error means `function` was not called. A worker panic still panics
/// at the join; it is not a host resource failure.
pub fn try_run_on_compiler_stack<F, R>(function: F) -> Result<R, CompilerStackSpawnError>
where
    F: FnOnce() -> R + Send,
    R: Send,
{
    try_run_on_compiler_stack_with(function, run_on_new_compiler_thread)
}

/// Run on the configured compiler stack, panicking if the host denies a new stack.
/// Fallible entry points should use [`try_run_on_compiler_stack`] instead.
pub fn run_on_compiler_stack<F, R>(function: F) -> R
where
    F: FnOnce() -> R + Send,
    R: Send,
{
    try_run_on_compiler_stack(function).unwrap_or_else(|error| panic!("{error}"))
}

fn try_run_on_compiler_stack_with<F, R>(
    function: F,
    launch: impl FnOnce(&mut (dyn FnMut() + Send)) -> std::io::Result<()>,
) -> Result<R, CompilerStackSpawnError>
where
    F: FnOnce() -> R + Send,
    R: Send,
{
    if stack_floor_is_configured() {
        return Ok(function());
    }

    // Keep the captures and result in caller-owned slots across the scoped join.
    let mut function = Some(function);
    let mut result = None;
    launch(&mut || {
        result = Some(function.take().expect("compiler task already invoked")());
    })
    .map_err(CompilerStackSpawnError)?;
    Ok(result.expect("compiler task did not return a result"))
}

/// Invoke the borrowed task once on a fresh compiler stack and join before returning.
fn run_on_new_compiler_thread(task: &mut (dyn FnMut() + Send)) -> std::io::Result<()> {
    std::thread::scope(|scope| {
        try_spawn_compiler_thread(scope, task)?
            .join()
            .expect("compiler thread panicked");
        Ok(())
    })
}

/// Spawn a scoped thread with the compiler stack and its descent floor.
pub fn spawn_compiler_thread<'scope, F, R>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    function: F,
) -> std::thread::ScopedJoinHandle<'scope, R>
where
    F: FnOnce() -> R + Send + 'scope,
    R: Send + 'scope,
{
    try_spawn_compiler_thread(scope, function).expect("failed to spawn compiler stack")
}

/// Try to admit a scoped compiler worker without changing the caller's stack.
pub(crate) fn try_spawn_compiler_thread<'scope, F, R>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    function: F,
) -> std::io::Result<std::thread::ScopedJoinHandle<'scope, R>>
where
    F: FnOnce() -> R + Send + 'scope,
    R: Send + 'scope,
{
    std::thread::Builder::new()
        .name("jai-compiler".into())
        .stack_size(COMPILER_STACK_SIZE)
        .spawn_scoped(scope, move || {
            initialize_stack_floor();
            function()
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refused_compiler_stack_preserves_io_error_without_invoking_task() {
        use std::error::Error as _;
        use std::io;

        assert!(!stack_floor_is_configured());
        let error = try_run_on_compiler_stack_with::<_, ()>(
            || panic!("task must not run after spawn refusal"),
            |_| Err(io::Error::from(io::ErrorKind::WouldBlock)),
        )
        .unwrap_err();
        assert_eq!(
            error
                .source()
                .unwrap()
                .downcast_ref::<io::Error>()
                .unwrap()
                .kind(),
            io::ErrorKind::WouldBlock,
        );
        assert!(!stack_floor_is_configured());
    }

    #[test]
    fn compiler_worker_descends_toward_the_configured_floor() {
        run_on_compiler_stack(|| {
            let anchor = 0u8;
            let child = stack_address();
            assert!(child < (&raw const anchor).addr());
            assert!(!stack_exhausted());
            assert!(stack_exhausted_with_reserve(COMPILER_STACK_SIZE));
        });
    }

    #[test]
    fn compiler_stack_trampoline_restores_unconfigured_caller() {
        assert!(!stack_floor_is_configured());
        let caller = std::thread::current().id();
        let (worker, configured) =
            run_on_compiler_stack(|| (std::thread::current().id(), stack_floor_is_configured()));
        assert_ne!(worker, caller);
        assert!(configured);
        assert!(!stack_floor_is_configured());
    }

    #[test]
    fn sequential_compiler_stack_calls_do_not_leak_tls_state() {
        assert!(!stack_floor_is_configured());
        let first = run_on_compiler_stack(stack_floor_is_configured);
        assert!(first);
        assert!(!stack_floor_is_configured());
        let second = run_on_compiler_stack(stack_floor_is_configured);
        assert!(second);
        assert!(!stack_floor_is_configured());
    }

    #[test]
    fn compiler_stack_moves_owned_capture_into_borrowed_result() {
        let mut target = String::new();
        let target_ref = &mut target;
        let value = String::from("compiler result");

        let result = run_on_compiler_stack(move || {
            *target_ref = value;
            target_ref
        });
        result.push('!');
        assert_eq!(target, "compiler result!");
    }

    #[test]
    #[should_panic(expected = "compiler thread panicked")]
    fn compiler_stack_reports_worker_panic_at_join() {
        run_on_compiler_stack::<_, ()>(|| panic!("worker panic payload"));
    }

    #[test]
    fn nested_compiler_stack_calls_are_inline_and_preserve_floor() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        run_on_compiler_stack(|| {
            let thread = std::thread::current().id();
            let floor = DESCENT_FLOOR.with(Cell::get);
            let calls = AtomicUsize::new(0);
            let (nested_thread, nested_floor) = run_on_compiler_stack(|| {
                calls.fetch_add(1, Ordering::Relaxed);
                (std::thread::current().id(), DESCENT_FLOOR.with(Cell::get))
            });
            assert_eq!(nested_thread, thread);
            assert_eq!(nested_floor, floor);
            assert_eq!(DESCENT_FLOOR.with(Cell::get), floor);
            assert_eq!(calls.load(Ordering::Relaxed), 1);
        });
    }
}
