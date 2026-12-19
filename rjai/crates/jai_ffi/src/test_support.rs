use std::process::Command;
use std::sync::Arc;

use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
use jai_semantic_model::{
    AggregateKey, AggregateKind, AggregateMemberLayout, AggregateStore, PrimitiveType, Type,
    TypeId, TypeInterner,
};

use crate::*;

pub(super) struct Types {
    pub types: TypeInterner,
    pub aggregates: AggregateStore,
}

impl Types {
    pub fn new() -> Self {
        Self {
            types: TypeInterner::new(),
            aggregates: AggregateStore::new(),
        }
    }
    pub fn primitive(&mut self, primitive: PrimitiveType) -> TypeId {
        self.types.intern(Type::Primitive(primitive))
    }
    pub fn pointer(&mut self) -> TypeId {
        let byte = self.primitive(PrimitiveType::U8);
        self.types.intern(Type::Pointer {
            pointee: byte,
            typed: true,
        })
    }
    pub fn record(
        &mut self,
        name: &str,
        kind: AggregateKind,
        fields: &[TypeId],
        packed: bool,
        alignment: Option<u64>,
    ) -> TypeId {
        let id = self.aggregates.declare(AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: 1,
        });
        let definition = self.aggregates.get_mut(id).unwrap();
        definition.no_padding = packed;
        definition.publish_test_fields(
            fields
                .iter()
                .enumerate()
                .map(|(index, ty)| {
                    (
                        format!("f{index}"),
                        jai_semantic_model::test_fixtures::default_field(*ty),
                        Vec::new(),
                    )
                })
                .collect(),
        );
        if let Some(alignment) = alignment {
            definition.update_test_field("f0", |field| {
                field.layout = AggregateMemberLayout {
                    alignment: Some(alignment),
                    placement: jai_semantic_model::AggregateMemberPlacement::Absent,
                }
            });
        }
        self.types.intern(Type::Aggregate {
            definition: id,
            arguments: Vec::new(),
        })
    }
    pub fn signature(
        &self,
        arguments: &[TypeId],
        result: Option<TypeId>,
        fixed: Option<usize>,
    ) -> Arc<NativeSignature> {
        Arc::new(
            NativeSignature::prepare(
                &self.types,
                &self.aggregates,
                &jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST),
                "test foreign signature",
                &NativeSignatureKey {
                    calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
                    has_context: false,
                    arguments: arguments.to_vec(),
                    result,
                    fixed_arguments: fixed,
                    forced_sret: false,
                },
            )
            .unwrap(),
        )
    }
}

pub(super) struct Oracle {
    _root: jai_test_support::TestRoot,
    store: LibraryStore,
    library: LibraryId,
}

impl Oracle {
    pub fn new() -> Self {
        Self::from_source(ORACLE)
    }

    pub fn wide_pressure() -> Self {
        // Apple Clang 16 splits __int128 between R9 and the stack when only
        // one GPR remains. Test the SysV boundary against upstream LLVM 20+;
        // keep the system compiler for other native signatures.
        if cfg!(all(target_os = "macos", target_arch = "x86_64")) {
            let mut compiler = Command::new(jai_test_support::require_llvm_tool("clang"));
            compiler.arg("-DTEST_SYSV_INT128_PRESSURE");
            Self::compile(compiler, ORACLE)
        } else {
            Self::new()
        }
    }

    pub fn from_source(source: &str) -> Self {
        #[cfg(windows)]
        let compiler = Command::new(std::env::var_os("CC").unwrap_or_else(|| "clang.exe".into()));
        #[cfg(not(windows))]
        let compiler = Command::new(jai_test_support::require_host_tool("cc"));
        Self::compile(compiler, source)
    }

    fn compile(mut compiler: Command, source: &str) -> Self {
        let root = jai_test_support::TestRoot::new("native-ffi-oracle");
        std::fs::write(root.join("oracle.c"), source).unwrap();
        let library_path = root.join(format!("oracle{}", std::env::consts::DLL_SUFFIX));
        if cfg!(windows) {
            #[cfg(target_arch = "aarch64")]
            compiler.arg("--target=aarch64-pc-windows-msvc");
            // Share the compiler host's UCRT errno slot, not a static CRT.
            compiler.args(["-shared", "-fuse-ld=lld", "-fms-runtime-lib=dll"]);
        } else if cfg!(target_os = "macos") {
            compiler.arg("-dynamiclib");
        } else {
            compiler.args(["-shared", "-fPIC", "-pthread"]);
        }
        let output = compiler
            .args(["-O2", "-o"])
            .arg(&library_path)
            .arg(root.join("oracle.c"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut store = LibraryStore::new();
        let library = store
            .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
                jai_semantic_model::LinkerLibraryIdentity::Path(library_path),
            ))
            .unwrap();
        Self {
            _root: root,
            store,
            library,
        }
    }
    pub fn symbol(&self, name: &str) -> LoadedSymbol {
        self.store.symbol(self.library, name).unwrap()
    }

    pub fn close(&mut self) -> Result<(), FfiError> {
        self.store.unload(self.library)
    }
}

impl Drop for Oracle {
    fn drop(&mut self) {
        if self.store.identity(self.library).is_some()
            && let Err(error) = self.close()
        {
            eprintln!("test oracle close failed: {error}");
        }
    }
}

pub(super) const ORACLE: &str = r#"
#define _GNU_SOURCE
#include <stdint.h>
#include <stdarg.h>
#include <errno.h>
#ifdef _WIN32
#include <windows.h>
#include <process.h>
#define EXPORT __declspec(dllexport)
#else
#include <pthread.h>
#define EXPORT
#ifdef __APPLE__
#include <dispatch/dispatch.h>
#include <mach/mach.h>
#include <mach/mach_vm.h>
#endif
#endif
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef _WIN32
#ifdef __x86_64__
// Win64 home space belongs to the callee. Touch all four slots at entry,
// before a compiler prologue can move RSP. The fifth argument follows them.
typedef uint64_t (*LaneCallback)(double, uint64_t, float, uint64_t, double);
__attribute__((used)) static uint64_t check_lanes(
        LaneCallback cb, double a, uint64_t b, float c, double d) {
    typedef uint64_t Pair __attribute__((vector_size(16)));
    register Pair first __asm__("xmm6") = {11, 13};
    register Pair last __asm__("xmm15") = {17, 19};
    // Keep distinct full lanes live across the native call. The handler
    // replaces the logical FP image, not the C caller's saved registers.
    __asm__ volatile("" : "+x"(first), "+x"(last));
    uint64_t result = cb(a, b, c, 23, d);
    __asm__ volatile("" : "+x"(first), "+x"(last));
    if (first[0] != 11 || first[1] != 13) return 6;
    if (last[0] != 17 || last[1] != 19) return 15;
    return result;
}
EXPORT __attribute__((naked)) uint64_t check_home(
        LaneCallback cb, double a, uint64_t b, float c, double d) {
    __asm__("mov %rcx, 8(%rsp)\n\t"
            "movsd %xmm1, 16(%rsp)\n\t"
            "mov %r8, 24(%rsp)\n\t"
            "movq %xmm3, 32(%rsp)\n\t"
            "lea 8(%rsp), %rax\n\t"
            "test $15, %al\n\t"
            "jz check_lanes\n\t"
            "xor %eax, %eax\n\t"
            "ret");
}
#endif
// Do not rely on PDB names for assembly functions. Require both unwind
// records on the same captured stack, in the order callback -> invoke.
EXPORT uint64_t saw_bridges(uint64_t callback, uint64_t invoke) {
    void *pcs[128];
    USHORT count = CaptureStackBackTrace(0, 128, pcs, NULL);
    int entered = 0;
    for (USHORT i = 0; i < count; ++i) {
        DWORD64 base;
        PRUNTIME_FUNCTION f = RtlLookupFunctionEntry((DWORD64)pcs[i], &base, NULL);
        if (!f) continue;
        if (base + f->BeginAddress == callback) entered = 1;
        if (entered && base + f->BeginAddress == invoke) return 1;
    }
    return 0;
}
EXPORT uint64_t mapping_is_rx(uint64_t address) {
    MEMORY_BASIC_INFORMATION info;
    return VirtualQuery((void *)address, &info, sizeof(info)) && info.Protect == PAGE_EXECUTE_READ;
}
#elif defined(__APPLE__)
EXPORT uint64_t mapping_is_rx(uint64_t address) {
    mach_vm_address_t base = address;
    mach_vm_size_t size;
    vm_region_basic_info_data_64_t info;
    mach_msg_type_number_t count = VM_REGION_BASIC_INFO_COUNT_64;
    mach_port_t object;
    if (mach_vm_region(mach_task_self(), &base, &size, VM_REGION_BASIC_INFO_64,
                       (vm_region_info_t)&info, &count, &object) != KERN_SUCCESS) return 0;
    if (object != MACH_PORT_NULL) mach_port_deallocate(mach_task_self(), object);
    return base <= address && info.protection == (VM_PROT_READ | VM_PROT_EXECUTE);
}
#endif
typedef struct { uint64_t i; double f; } Mixed;
#if defined(__x86_64__)
EXPORT uint64_t fp_controls(void) {
    uint32_t csr; uint16_t cw;
    __asm__ volatile("stmxcsr %0; fnstcw %1" : "=m"(csr), "=m"(cw));
    return csr | ((uint64_t)cw << 32);
}
EXPORT void fp_set(uint64_t controls) {
    uint32_t csr=(uint32_t)controls; uint16_t cw=(uint16_t)(controls >> 32);
    __asm__ volatile("ldmxcsr %0; fldcw %1" : : "m"(csr), "m"(cw) : "memory");
}
EXPORT void fp_invalid(void) {
    __asm__ volatile("fldz; fldz; fdivp; fstp %%st(0)" : : : "st", "memory");
}
EXPORT uint64_t fp_status(void) {
    uint16_t sw; __asm__ volatile("fnstsw %0" : "=m"(sw)); return sw;
}
#elif defined(__aarch64__)
EXPORT uint64_t fp_controls(void) {
    uint64_t fpcr;
    __asm__ volatile("mrs %0, fpcr" : "=r"(fpcr));
    return fpcr;
}
EXPORT void fp_set(uint64_t controls) {
    __asm__ volatile("msr fpcr, %0" : : "r"(controls) : "memory");
}
EXPORT void fp_invalid(void) {
    __asm__ volatile("movi d0, #0; fdiv d0, d0, d0" : : : "v0", "memory");
}
EXPORT uint64_t fp_status(void) {
    uint64_t fpsr;
    __asm__ volatile("mrs %0, fpsr" : "=r"(fpsr));
    return fpsr;
}
#endif
#if defined(__x86_64__) || defined(__aarch64__)
EXPORT Mixed fp_echo(Mixed v,uint64_t controls) { fp_set(controls); return v; }
EXPORT Mixed fp_callback(Mixed (*callback)(Mixed),Mixed v,uint64_t controls) {
    fp_set(controls); return callback(v);
}
#endif
typedef struct { float a, b; } Pair32;
typedef struct { double a, b; } Pair64;
typedef struct { uint64_t a, b, c; } Big;
typedef union { double f; uint64_t i; } Overlay;
typedef struct __attribute__((packed)) { uint8_t a; uint64_t b; } Packed;
typedef struct __attribute__((aligned(32))) { uint64_t a; } Aligned;
typedef struct { double a; float b; } Tail;
typedef struct { float f[2]; uint64_t n; } Nested;
typedef struct { uint32_t n; float f; } Mixed8;
typedef struct { double f; uint64_t n; } Reverse;
typedef struct { uint8_t a; uint64_t b; } Padded;
typedef struct { Padded values[2]; } PaddedArray;
EXPORT PaddedArray padded_array(void) {
    PaddedArray v; memset(&v,0xa5,sizeof(v));
    v.values[0].a=13; v.values[0].b=29; v.values[1].a=17; v.values[1].b=31;
    return v;
}
EXPORT uint64_t invoke_padded_array(uint64_t (*cb)(PaddedArray)) { return cb(padded_array()); }
EXPORT Mixed8 mixed8(Mixed8 v) { v.n += 7; v.f += 1.25f; return v; }
EXPORT Reverse reverse(Reverse v) { v.n += 7; v.f += 3.5; return v; }
static uint64_t calls;
EXPORT uint64_t call_count(void) { return calls; }
EXPORT Mixed mixed(Mixed v) { ++calls; v.i += 7; v.f += 3.5; return v; }
#if defined(__aarch64__)
// C normally returns Mixed in registers. Adapt the forced indirect result
// from x8 to a C output parameter without displacing n from x0 on entry.
static __attribute__((used)) void write_mixed(uint64_t n, Mixed *output) {
    output->i=n+7; output->f=5.75;
}
#ifdef __linux__
// GCC does not support naked functions on AArch64.
__asm__(".pushsection .text\n.balign 4\n.global forced_mixed\n.type forced_mixed, %function\n"
        "forced_mixed:\nhint #34\nmov x1, x8\nb write_mixed\n"
        ".size forced_mixed, .-forced_mixed\n.popsection");
#else
EXPORT __attribute__((naked)) void forced_mixed(uint64_t n) {
#ifdef __APPLE__
    __asm__("mov x1, x8\n\tb _write_mixed");
#else
    __asm__("mov x1, x8\n\tb write_mixed");
#endif
}
#endif
#else
EXPORT void forced_mixed(Mixed *output,uint64_t n) { output->i=n+7; output->f=5.75; }
#endif
EXPORT Pair32 pair32(Pair32 v) { v.a += 1.25f; v.b -= 2.5f; return v; }
EXPORT Pair64 pair64(Pair64 v) { v.a += 1.25; v.b -= 2.5; return v; }
EXPORT Big big(Big v) { v.a += 3; v.b += 5; v.c += 7; return v; }
EXPORT Overlay overlay(Overlay v) { v.i ^= 0x777; return v; }
EXPORT Packed packed(Packed v) { v.a += 3; v.b += 7; return v; }
EXPORT Aligned aligned(Aligned v) { v.a += 11; return v; }
EXPORT Tail tail(Tail v) { v.a += 1.25; v.b -= 2.5f; return v; }
EXPORT Nested nested(Nested v) { v.f[0] += 1.25f; v.f[1] -= 2.5f; v.n += 11; return v; }
typedef Big (*Shifted)(double, uint64_t, float, Mixed, double);
EXPORT Big shifted(Shifted cb, double a, uint64_t b, float c, Mixed d, double e) {
    Big result = cb(a, b, c, d, e);
    result.a += d.i;
    result.b += (uint64_t)(a + c + e);
    result.c += b;
    return result;
}
EXPORT uint64_t pressure(uint64_t a,uint64_t b,uint64_t c,uint64_t d,uint64_t e,uint64_t f,Mixed v) {
    return a+2*b+3*c+5*d+7*e+11*f+v.i+(uint64_t)(v.f*2);
}
EXPORT double vector_pressure(double a,double b,double c,double d,double e,double f,double g,double h,
                       Mixed v,uint64_t last) {
    return a+2*b+3*c+4*d+5*e+6*f+7*g+8*h+v.i+v.f+last;
}
EXPORT uint64_t sum_words(int count, ...) {
    va_list ap; va_start(ap, count);
    uint64_t result = 0;
    for (int i = 0; i < count; ++i) result += va_arg(ap, uint64_t);
    va_end(ap);
    return result;
}
EXPORT double variadic(int tag, ...) {
    va_list ap; va_start(ap,tag);
    int a=va_arg(ap,int); double b=va_arg(ap,double); Mixed c=va_arg(ap,Mixed);
    va_end(ap); return tag+a+b+c.i+c.f;
}
EXPORT double variadic_pair(uint64_t a, uint64_t b, uint64_t c, uint64_t d,
                            uint64_t e, uint64_t f, uint64_t g, ...) {
    va_list ap; va_start(ap,g);
    Mixed pair=va_arg(ap,Mixed); double last=va_arg(ap,double);
    va_end(ap); return a+b+c+d+e+f+g+pair.i+2*pair.f+3*last;
}
EXPORT int32_t narrow(int8_t a,uint8_t b,int16_t c,uint16_t d,float e) {
    return a+2*b+3*c+5*d+(int32_t)e*7;
}
EXPORT int32_t narrow_stack(uint64_t a,uint64_t b,uint64_t c,uint64_t d,uint64_t e,uint64_t f,
                     int8_t x,int16_t y,uint64_t g,int8_t z,uint8_t last) {
    return a+b+c+d+e+f+x+y+g+z+last;
}
EXPORT unsigned __int128 wide(unsigned __int128 v) {
    return v ^ (((unsigned __int128)0x123456789abcdef0ULL<<64)|0x76543210fedcba98ULL);
}
#if defined(TEST_SYSV_INT128_PRESSURE) && (!defined(__clang__) || __clang_major__ < 20)
#error "Set JAI_CLANG to upstream Clang 20+ for the SysV __int128 register exhaustion tests"
#endif
EXPORT unsigned __int128 wide_pressure(uint64_t a,uint64_t b,uint64_t c,uint64_t d,uint64_t e,
                               unsigned __int128 v,uint64_t last) {
    return v + a + b + c + d + e + last;
}
EXPORT unsigned __int128 invoke_wide_pressure(
    unsigned __int128 (*cb)(uint64_t,uint64_t,uint64_t,uint64_t,uint64_t,unsigned __int128,uint64_t),
    unsigned __int128 v) { return cb(1,2,3,4,5,v,19); }
EXPORT uint64_t mixed_checksum(Mixed v) { return v.i * 3 + (uint64_t)(v.f * 4); }
EXPORT double variadic_unsigned(int tag, ...) {
    va_list ap; va_start(ap,tag);
    int a=va_arg(ap,int); int b=va_arg(ap,int); double c=va_arg(ap,double);
    va_end(ap); return tag+a+b+c;
}
#ifdef _WIN32
EXPORT uint32_t exchange_error(uint32_t next) {
    DWORD previous = GetLastError();
    SetLastError(next);
    return previous;
}
EXPORT uint32_t callback_error(uint32_t (*cb)(void)) {
    DWORD previous = GetLastError();
    SetLastError(0xa0000002u);
    uint32_t result = cb();
    DWORD outgoing = GetLastError();
    if (previous != 0xa0000001u || result != 0xa0000002u) return 0;
    SetLastError(0xa0000004u);
    return outgoing;
}
#endif
EXPORT int errno_probe(int next) { int old=errno; errno=next; return old; }
struct Empty {};
#ifdef _WIN32
_Static_assert(sizeof(struct Empty) == 4, "MS C empty record size");
#endif
#if !defined(_WIN32) || defined(__aarch64__)
EXPORT int32_t empty(struct Empty v,int32_t tail) { return tail+7; }
EXPORT struct Empty empty_result(void) { struct Empty e; return e; }
#endif
typedef struct { const char *text; uint64_t n; } Borrowed;
EXPORT Borrowed borrowed(const char *text,uint64_t n) { Borrowed v={text,n+11};return v; }
#define INVOKE(name,T) EXPORT T invoke_##name(T (*cb)(T),T v) { return cb(v); }
INVOKE(mixed,Mixed)
INVOKE(pair32,Pair32)
INVOKE(pair64,Pair64)
INVOKE(big,Big)
INVOKE(overlay,Overlay)
INVOKE(packed,Packed)
INVOKE(aligned,Aligned)
INVOKE(tail,Tail)
INVOKE(nested,Nested)
INVOKE(mixed8,Mixed8)
INVOKE(reverse,Reverse)
INVOKE(wide,unsigned __int128)
EXPORT uint64_t invoke_u64(uint64_t (*cb)(uint64_t),uint64_t v) { return cb(v); }
EXPORT int32_t invoke_s8(int8_t (*cb)(int8_t),int8_t v) { return cb(v); }
EXPORT int errno_callback(int (*cb)(int),int expected) {
    errno=expected; int result=cb(expected); return result+errno;
}
typedef struct {uint64_t (*cb)(uint64_t);uint64_t value,result;} Job;
// Keep native joins bounded even on systems without pthread_timedjoin_np.
#ifdef _WIN32
typedef HANDLE Thread;
#define WORKER unsigned __stdcall
static int start(Thread *t, unsigned (__stdcall *fn)(void *), void *data) {
    *t = (HANDLE)_beginthreadex(NULL, 0, fn, data, 0, NULL);
    return !*t;
}
static int join(Thread t) {
    int failed = WaitForSingleObject(t, 3000) != WAIT_OBJECT_0;
    CloseHandle(t);
    return failed;
}
static HANDLE release_event;
#elif defined(__APPLE__)
typedef struct {
    pthread_t id;
    dispatch_semaphore_t completed;
    void *(*fn)(void *);
    void *data;
} Thread;
#define WORKER void *
static void *run(void *arg) {
    Thread *t = arg;
    t->fn(t->data);
    dispatch_semaphore_signal(t->completed);
    return NULL;
}
static int start(Thread *t, void *(*fn)(void *), void *data) {
    *t = (Thread){.completed=dispatch_semaphore_create(0),.fn=fn,.data=data};
    int error = pthread_create(&t->id, NULL, run, t);
    if (error) dispatch_release(t->completed);
    return error;
}
static int join(Thread t) {
    if (dispatch_semaphore_wait(t.completed, dispatch_time(DISPATCH_TIME_NOW, 3*NSEC_PER_SEC))) return 1;
    int error = pthread_join(t.id, NULL);
    dispatch_release(t.completed);
    return error;
}
#else
typedef pthread_t Thread;
#define WORKER void *
static int start(Thread *t, void *(*fn)(void *), void *data) {
    return pthread_create(t, NULL, fn, data);
}
#endif
static Thread retained_thread;
static Job retained_job;
#ifndef _WIN32
static pthread_mutex_t retained_mutex=PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t retained_changed=PTHREAD_COND_INITIALIZER;
static int retained_released;
static struct timespec deadline_after_three_seconds(void) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += 3;
    return deadline;
}
#ifndef __APPLE__
static int join(Thread t) {
    struct timespec deadline=deadline_after_three_seconds();
    return pthread_timedjoin_np(t, NULL, &deadline);
}
#endif
#endif
static WORKER worker(void *p) { Job *j=p; j->result=j->cb(j->value); return 0; }
static WORKER retained_worker(void *p) {
    Job *job=p;
#ifdef _WIN32
    if (WaitForSingleObject(release_event, 3000) != WAIT_OBJECT_0) return 0;
#else
    pthread_mutex_lock(&retained_mutex);
    struct timespec deadline=deadline_after_three_seconds();
    while (!retained_released) {
        int status=pthread_cond_timedwait(&retained_changed,&retained_mutex,&deadline);
        if (status != 0 && !retained_released) {
            pthread_mutex_unlock(&retained_mutex);
            return 0;
        }
    }
    pthread_mutex_unlock(&retained_mutex);
#endif
    job->result=job->cb(job->value);
    return 0;
}
EXPORT int start_retained_callback(uint64_t (*callback)(uint64_t), uint64_t value) {
#ifdef _WIN32
    release_event=CreateEventW(NULL, TRUE, FALSE, NULL);
    if (!release_event) return 1;
#else
    pthread_mutex_lock(&retained_mutex);
    retained_released=0;
    pthread_mutex_unlock(&retained_mutex);
#endif
    retained_job=(Job){callback,value,UINT64_MAX};
    int error=start(&retained_thread,retained_worker,&retained_job);
#ifdef _WIN32
    if (error) CloseHandle(release_event);
#endif
    return error;
}
EXPORT int release_retained_callback(void) {
#ifdef _WIN32
    return !SetEvent(release_event);
#else
    pthread_mutex_lock(&retained_mutex);
    retained_released=1;
    pthread_cond_broadcast(&retained_changed);
    pthread_mutex_unlock(&retained_mutex);
    return 0;
#endif
}
EXPORT int join_retained_callback(void) {
    if (join(retained_thread)) _Exit(89);
#ifdef _WIN32
    CloseHandle(release_event);
#endif
    return 0;
}
EXPORT uint64_t retained_callback_result(void) { return retained_job.result; }
EXPORT uint64_t other_thread(uint64_t (*cb)(uint64_t),uint64_t v) {
    Job j={cb,v,99};Thread thread;
    if(start(&thread,worker,&j)) return 111;
    if(join(thread)) _Exit(88);
    return j.result;
}
#if defined(__x86_64__) || defined(__aarch64__)
static WORKER fp_worker(void *p) {
    Job *j=p; fp_set(j->value); (void)j->cb(37); j->result=fp_controls(); return 0;
}
EXPORT uint64_t fp_other_thread(uint64_t (*cb)(uint64_t),uint64_t controls) {
    Job j={cb,controls,0}; Thread thread;
    if(start(&thread,fp_worker,&j)) _Exit(87);
    if(join(thread)) _Exit(86);
    return j.result;
}
#endif
typedef struct {
    uint64_t (*callback)(uint64_t);
    uint64_t value, result;
    int outgoing_errno;
} SharedJob;
static _Thread_local int shared_callback_tls;
static int shared_callback_errno;
EXPORT int shared_handler_tls(void) { return shared_callback_tls; }
EXPORT int shared_handler_errno(void) { return shared_callback_errno; }
static WORKER shared_worker(void *p) {
    SharedJob *job=p;
    shared_callback_tls=73;
    errno=41;
    job->result=job->callback(job->value);
    job->outgoing_errno=errno;
    return 0;
}
EXPORT uint64_t shared_other_thread(uint64_t (*callback)(uint64_t),uint64_t value) {
    SharedJob job={callback,value,UINT64_MAX,0};
    Thread thread;
    if(start(&thread,shared_worker,&job)) return 111;
    if(join(thread)) _Exit(88);
    shared_callback_errno=job.outgoing_errno;
    return job.result;
}
"#;

pub(super) fn word<T: CScalar>(value: T) -> Vec<u8> {
    value.to_native().native().to_vec()
}

pub(super) fn scalar<T: CScalar>(value: FfiValue) -> T {
    let FfiValue::Scalar(value) = value else {
        panic!("expected scalar result")
    };
    value.get::<T>().expect("the result's scalar type")
}

pub(super) fn bytes(value: FfiValue) -> Vec<u8> {
    let FfiValue::Aggregate(bytes) = value else {
        panic!("expected aggregate result")
    };
    bytes
}

#[global_allocator]
static ALLOCATOR: jai_test_allocator::CountingAllocator =
    jai_test_allocator::CountingAllocator::new();
