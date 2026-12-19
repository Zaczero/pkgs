#scope_export;

// CPUID registers and the maximum basic leaf. Unused slots stay zero.
Feature_Leaves :: #type [11] s64;

CPU_Vendor :: enum {
    UNKNOWN;
    INTEL;
    AMD;
}

Cpu_X86 :: struct {
    vendor: CPU_Vendor;
    feature_leaves: Feature_Leaves;
}

x86_Feature_Flag :: enum {
    INVALID;
    MMX;
    SSE;
    SSE2;
    SSE3;
    SSSE3;
    SSE4_1;
    SSE4_2;
    AVX;
    AVX2;
    AVX512F;
    AES;
    BMI1;
    BMI2;
    FMA;
    FSGSBASE;
    XSAVE;
    PAT;
    PCID;
    TSC;
    CX8;
    CMOV;
    MOVBE;
    ABM;
}

Feature :: x86_Feature_Flag;

#if CPU == .X64 {
// spin-loop hint, not a memory fence. If using POSIX too, name
// the import (M :: #import "Machine_X64";) and call M.pause() to distinguish
// it from POSIX.pause(), which waits for a signal.
#no_context pause :: () { #asm { pause; } }

// Raw, unserialized time stamp. Units are TSC ticks, not elapsed core cycles.
#no_context rdtsc :: () -> u64 {
    low, high: u32;
    #asm { low === a; high === d; rdtsc low, high; }
    return (cast(u64) high << 32) | cast(u64) low;
}

// Requires CPUID.1:ECX.OSXSAVE and an architecturally valid selector.
#no_context xgetbv :: (selector: u32) -> u64 {
    low, high: u32;
    #asm { low === a; high === d; selector === c; xgetbv low, high, selector; }
    return (cast(u64) high << 32) | cast(u64) low;
}

// CPUID has fixed architectural input/output registers.  Writing the result
// through a pointer avoids the native ABI's four-register return limitation.
#no_context cpuid :: (leaf: u32, subleaf: u32, result: *[4]u32) {
    eax, ebx, ecx, edx: u32;
    #asm {
        eax === a;
        ebx === b;
        ecx === c;
        edx === d;
        mov eax, leaf;
        mov ecx, subleaf;
        cpuid eax, ebx, ecx, edx;
    }
    result.*[0] = eax;
    result.*[1] = ebx;
    result.*[2] = ecx;
    result.*[3] = edx;
}

#no_context get_cpu_info :: () -> Cpu_X86 {
    result: Cpu_X86;
    result.vendor = .UNKNOWN;
    result.feature_leaves = .[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];

    registers: [4]u32;
    cpuid(0, 0, *registers);
    maximum_basic_leaf := registers[0];
    result.feature_leaves[10] = cast(s64) maximum_basic_leaf;

    // CPUID vendor strings are returned as EBX, EDX, ECX in that order.
    if registers[1] == 0x756e6547 && registers[2] == 0x6c65746e && registers[3] == 0x49656e69 {
        result.vendor = .INTEL;
    } else if registers[1] == 0x68747541 && registers[2] == 0x444d4163 && registers[3] == 0x69746e65 {
        result.vendor = .AMD;
    }

    cpuid(1, 0, *registers);
    result.feature_leaves[0] = cast(s64) registers[3]; // EDX: MMX through SSE2.
    result.feature_leaves[1] = cast(s64) registers[2]; // ECX: SSE3 through AVX.

    if maximum_basic_leaf >= 7 {
        cpuid(7, 0, *registers);
        result.feature_leaves[6] = cast(s64) registers[1]; // EBX: BMI1/BMI2/AVX2.
        result.feature_leaves[7] = cast(s64) registers[2];
        result.feature_leaves[8] = cast(s64) registers[3];
    }

    xcr0: u64;
    if feature_bit_set(result.feature_leaves[1], 27) xcr0 = xgetbv(0);
    if (xcr0 & 6) != 6 || !feature_bit_set(result.feature_leaves[1], 28) {
        result.feature_leaves[1] &= ~cast(s64) 0x10001000; // AVX, FMA
        result.feature_leaves[6] &= ~cast(s64) 0x10020;    // AVX512F, AVX2
    } else if (xcr0 & 0xe6) != 0xe6 {
        result.feature_leaves[6] &= ~cast(s64) 0x10000;
    }

    cpuid(0x80000000, 0, *registers);
    maximum_extended_leaf := registers[0];
    if maximum_extended_leaf >= 0x80000001 {
        cpuid(0x80000001, 0, *registers);
        result.feature_leaves[3] = cast(s64) registers[3];
        result.feature_leaves[4] = cast(s64) registers[2];
    }

    return result;
}

#no_context feature_bit_set :: (value: s64, bit: s64) -> bool {
    return (value & (1 << bit)) != 0;
}

// Test the supplied snapshot, not the current CPU. XSAVE and FSGSBASE report
// hardware capability, not OS enablement. get_cpu_info masks AVX-family bits.
#no_context check_feature :: (feature_leaves: Feature_Leaves, flag: x86_Feature_Flag) -> bool {
    if flag == .TSC     return feature_bit_set(feature_leaves[0], 4);
    if flag == .CX8     return feature_bit_set(feature_leaves[0], 8);
    if flag == .CMOV    return feature_bit_set(feature_leaves[0], 15);
    if flag == .PAT     return feature_bit_set(feature_leaves[0], 16);
    if flag == .MMX     return feature_bit_set(feature_leaves[0], 23);
    if flag == .SSE     return feature_bit_set(feature_leaves[0], 25);
    if flag == .SSE2    return feature_bit_set(feature_leaves[0], 26);
    if flag == .SSE3    return feature_bit_set(feature_leaves[1], 0);
    if flag == .SSSE3   return feature_bit_set(feature_leaves[1], 9);
    if flag == .PCID    return feature_bit_set(feature_leaves[1], 17);
    if flag == .SSE4_1  return feature_bit_set(feature_leaves[1], 19);
    if flag == .SSE4_2  return feature_bit_set(feature_leaves[1], 20);
    if flag == .MOVBE   return feature_bit_set(feature_leaves[1], 22);
    if flag == .XSAVE   return feature_bit_set(feature_leaves[1], 26);
    if flag == .AVX     return feature_bit_set(feature_leaves[1], 28);
    if flag == .ABM     return feature_bit_set(feature_leaves[4], 5);
    if flag == .FSGSBASE return feature_bit_set(feature_leaves[6], 0);
    if flag == .AVX2    return feature_bit_set(feature_leaves[6], 5);
    if flag == .AVX512F return feature_bit_set(feature_leaves[6], 16);
    if flag == .AES     return feature_bit_set(feature_leaves[1], 25);
    if flag == .BMI1    return feature_bit_set(feature_leaves[6], 3);
    if flag == .BMI2    return feature_bit_set(feature_leaves[6], 8);
    // CPUID.1 ECX bit 12 is FMA.
    if flag == .FMA     return feature_bit_set(feature_leaves[1], 12);
    return false;
}

#no_context has_feature :: (flag: x86_Feature_Flag) -> bool {
    info := get_cpu_info();
    return check_feature(info.feature_leaves, flag);
}
}
