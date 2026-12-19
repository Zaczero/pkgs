//! CPU names for the selected LLVM provider. The C API accepts arbitrary
//! names and can abort or silently fall back during target machine creation.
use jai_semantic_model::TargetCpu;
use jai_session::Target;

// Generated with LLVM 23.1.4. For each of x86_64, aarch64 and wasm64:
// llc -mtriple=$arch -mcpu=help </dev/null 2>&1 | awk '/Select the .* processor\./{print $1}'
// Split x86 at 64-bit support: compile `define void @f() { ret void }`
// with llc -mtriple=x86_64 -mcpu=$cpu. Only the 32-bit set rejects it.
const MAJOR: u32 = 23;
const X64: &str = "
alderlake amdfam10 arrowlake arrowlake-s arrowlake_s athlon-fx athlon64 athlon64-sse3 atom
atom_sse4_2 atom_sse4_2_movbe barcelona bdver1 bdver2 bdver3 bdver4 bonnell broadwell
btver1 btver2 c86-4g-m4 c86-4g-m6 c86-4g-m7 c86-4g-m8 cannonlake cascadelake
clearwaterforest cooperlake core-avx-i core-avx2 core2 core_2_duo_sse4_1 core_2_duo_ssse3
core_2nd_gen_avx core_3rd_gen_avx core_4th_gen_avx core_4th_gen_avx_tsx core_5th_gen_avx
core_5th_gen_avx_tsx core_aes_pclmulqdq core_i7_sse4_2 corei7 corei7-avx diamondrapids
emeraldrapids generic goldmont goldmont-plus goldmont_plus gracemont grandridge
graniterapids graniterapids-d graniterapids_d haswell icelake-client icelake-server
icelake_client icelake_server ivybridge k8 k8-sse3 knl knm lunarlake meteorlake mic_avx512
nehalem nocona novalake opteron opteron-sse3 pantherlake penryn raptorlake rocketlake
sandybridge sapphirerapids sierraforest silvermont skx skylake skylake-avx512
skylake_avx512 slm tigerlake tremont westmere wildcatlake x86-64 x86-64-v2 x86-64-v3
x86-64-v4 znver1 znver2 znver3 znver4 znver5 znver6
";
const X86_ONLY: &str = "
athlon athlon-4 athlon-mp athlon-tbird athlon-xp c3 c3-2 geode i386 i486 i586 i686 k6 k6-2
k6-3 lakemont pentium pentium-m pentium-mmx pentium2 pentium3 pentium3m pentium4 pentium4m
pentium_4 pentium_4_sse3 pentium_ii pentium_iii pentium_iii_no_xmm_regs pentium_m
pentium_mmx pentium_pro pentiumpro prescott winchip-c6 winchip2 yonah
";
const ARM64: &str = "
a64fx ampere1 ampere1a ampere1b ampere1c apple-a10 apple-a11 apple-a12 apple-a13 apple-a14
apple-a15 apple-a16 apple-a17 apple-a18 apple-a19 apple-a7 apple-a8 apple-a9 apple-m1
apple-m2 apple-m3 apple-m4 apple-m5 apple-s10 apple-s4 apple-s5 apple-s6 apple-s7 apple-s8
apple-s9 armagicpu c1-nano c1-premium c1-pro c1-ultra carmel cobalt-100 cortex-a320
cortex-a34 cortex-a35 cortex-a510 cortex-a520 cortex-a520ae cortex-a53 cortex-a55
cortex-a57 cortex-a65 cortex-a65ae cortex-a710 cortex-a715 cortex-a72 cortex-a720
cortex-a720ae cortex-a725 cortex-a73 cortex-a75 cortex-a76 cortex-a76ae cortex-a77
cortex-a78 cortex-a78ae cortex-a78c cortex-r82 cortex-r82ae cortex-x1 cortex-x1c cortex-x2
cortex-x3 cortex-x4 cortex-x925 cyclone exynos-m3 exynos-m4 exynos-m5 falkor
fujitsu-monaka gb10 generic grace hip12 kryo neoverse-512tvb neoverse-e1 neoverse-n1
neoverse-n2 neoverse-n3 neoverse-v1 neoverse-v2 neoverse-v3 neoverse-v3ae olympus oryon-1
rigel saphira thunderx thunderx2t99 thunderx3t110 thunderxt81 thunderxt83 thunderxt88
tsv110
";
const WASM64: &str = "
bleeding-edge generic lime1 mvp
";

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Validation {
    Validated,
    UnknownBackendVersion,
}

pub(super) fn validate(target: Target, name: &str) -> Result<Validation, String> {
    if name == "native" {
        return if target.cpu() == Target::HOST.cpu() {
            Ok(Validation::Validated)
        } else {
            Err(format!(
                "`-target-cpu native` requires the host architecture ({}); omit `-target-cpu` or select a CPU for {}",
                Target::HOST.name(),
                target.name()
            ))
        };
    }
    check(
        target,
        name,
        jai_codegen_llvm::LlvmToolchain::provider_major(),
    )
}

fn check(target: Target, name: &str, major: Option<u32>) -> Result<Validation, String> {
    if major != Some(MAJOR) {
        return Ok(Validation::UnknownBackendVersion);
    }
    let names = match target.cpu() {
        TargetCpu::X64 => X64,
        TargetCpu::Arm64 => ARM64,
        TargetCpu::Wasm64 => WASM64,
    };
    if names.split_ascii_whitespace().any(|cpu| cpu == name) {
        return Ok(Validation::Validated);
    }
    if target.cpu() == TargetCpu::X64 && X86_ONLY.split_ascii_whitespace().any(|cpu| cpu == name) {
        return Err(format!(
            "CPU `{name}` does not support 64-bit code; use `-target-cpu x86-64` or omit `-target-cpu`"
        ));
    }
    let target = target.name();
    let mut near = names
        .split_ascii_whitespace()
        .filter(|cpu| super::options::one_edit(name, cpu));
    let hint = match (near.next(), near.next()) {
        (Some(cpu), None) => format!("did you mean `{cpu}`?"),
        _ => "omit `-target-cpu` for the default".into(),
    };
    Err(format!("unknown CPU `{name}` for {target}; {hint}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_validation_respects_provider_and_target() {
        for target in Target::ALL {
            assert_eq!(
                check(target, "generic", Some(MAJOR)),
                Ok(Validation::Validated)
            );
            assert_eq!(
                check(target, "future", Some(MAJOR + 1)),
                Ok(Validation::UnknownBackendVersion)
            );
            assert!(check(target, "garbage", Some(MAJOR)).is_err());
        }
        assert!(check(Target::LinuxX64, "i386", Some(MAJOR)).is_err());
        assert!(check(Target::LinuxX64, "core-avx2", Some(MAJOR)).is_ok());
        assert!(
            check(Target::LinuxX64, "haswel", Some(MAJOR))
                .unwrap_err()
                .contains("haswell")
        );
        assert!(check(Target::LinuxArm64, "haswell", Some(MAJOR)).is_err());
    }

    #[test]
    fn cpu_catalog_matches_llc() {
        use std::process::Command;
        let Some(llc) = [format!("llc-{MAJOR}"), "llc".into()]
            .into_iter()
            .find(|llc| {
                Command::new(llc)
                    .arg("--version")
                    .output()
                    .is_ok_and(|out| {
                        String::from_utf8_lossy(&out.stdout)
                            .contains(&format!("LLVM version {MAJOR}."))
                    })
            })
        else {
            eprintln!("skipping CPU catalog comparison: LLVM {MAJOR} llc not found");
            return;
        };
        for (arch, catalog) in [
            ("x86_64", [X64, X86_ONLY]),
            ("aarch64", [ARM64, ""]),
            ("wasm64", [WASM64, ""]),
        ] {
            let out = Command::new(&llc)
                .arg(format!("-mtriple={arch}"))
                .arg("-mcpu=help")
                .output()
                .unwrap();
            assert!(out.status.success(), "{out:?}");
            let text = String::from_utf8([out.stderr, out.stdout].concat()).unwrap();
            let mut actual: Vec<_> = text
                .lines()
                .filter(|line| line.contains("Select the ") && line.ends_with(" processor."))
                .map(|line| line.split_ascii_whitespace().next().unwrap())
                .collect();
            let mut expected: Vec<_> = catalog
                .into_iter()
                .flat_map(str::split_ascii_whitespace)
                .collect();
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected, "{arch}");
        }
    }
}
