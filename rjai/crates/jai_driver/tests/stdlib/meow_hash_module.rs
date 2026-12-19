//! The same fixed answer table exercises the VM and both native and wasm code generation.
#![cfg(target_os = "linux")]

use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};

use jai_test_support::TestRoot;

struct Fixture(TestRoot);

impl Fixture {
    fn new(name: &str, suffix: &str) -> Self {
        let dir = TestRoot::new(name);
        let fixture = Self(dir);
        fs::write(fixture.0.join("main.jai"), format!("{VECTORS}\n{suffix}"))
            .expect("write Meow test vectors");
        fixture
    }

    fn jai(&self, args: &[&str]) {
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cli = PathBuf::from(env!("CARGO_BIN_EXE_jai"));
        self.run(
            Command::new(cli)
                .args(args)
                .args(["-j", "1", "-no_color"])
                .env("JAI_MODULES_DIR", repo.join("modules")),
        );
    }

    fn run(&self, command: &mut Command) -> Output {
        super::checked(command.current_dir(&self.0))
    }
}

#[test]
fn ctfe_and_native_match_calico() {
    Fixture::new("native", "RESULT :: #run verify();\n#assert RESULT == 0;")
        .jai(&["run", "main.jai"]);
}

#[test]
fn wasm64_matches_calico() {
    let fixture = Fixture::new("wasm", "");
    fixture.jai(&["build", "main.jai", "--target", "wasm64", "-o", "meow.wasm"]);
    // The freestanding runtime declares debugger imports. Leave them trapping:
    // the hash must not call out to any host service. main takes argc/argv.
    let output = fixture.run(Command::new("wasmtime").args([
        "run",
        "-W",
        "memory64=y",
        "-W",
        "unknown-imports-trap=y",
        "--invoke",
        "main",
        "meow.wasm",
        "0",
        "0",
    ]));
    assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), "0");
}

const VECTORS: &str = r#"
#import "meow_hash";

#if CPU == .X64 {
    M :: #import "meow_hash";
    register_snapshot :: (s: *meow_state) -> meow_u128 #expand {
        #asm { hash: vec; };
        M.MeowEnd(s, hash);
        words: meow_u128 = ---;
        words[0] = M.MeowU64From(hash, 0);
        words[1] = M.MeowU64From(hash, 1);
        return words;
    }
}

// Expected low/high words from cmuratori/meow_hash (0.5/calico), b080caa7e515:
// MeowU64From(MeowHash(MeowDefaultSeed, n, data), 0/1), data[i] = (37*i+11) mod 256.
lengths :: int.[0, 1, 15, 16, 31, 32, 255, 256, 257, 4097];
lows :: u64.[0x657ca02a5859c045, 0x9cb4bd359451a0c8, 0xa4c87e806ba848db,
             0xa0930a7011bd8add, 0x1f4fa1425801fab0, 0x7bcc4ca143d3ab77,
             0x76069dfa71e82cbd, 0x6f685ec0128f20b9, 0xbc6d6f19b19baec8, 0xc8282cffd8a6c2d4];
highs :: u64.[0x75a7b5550383265e, 0x32d6709a1d229caa, 0xeaafe6874a8e3d82,
              0xbc0e952a24bcd9db, 0xd2a9f9103e1bf00f, 0x703adbd4b09dae85,
              0x1c552b9ffae276f5, 0xadfc7ac247eef0c6, 0x105136bd79673fa1, 0x664d0bf112fa67a7];
verify :: () -> s32 {
    bytes: [4098]u8;
    p := bytes.data + 1; // deliberately unaligned
    for i: 0..4096 p[i] = cast(u8) ((37*i + 11) & 255);
    state: meow_state;
    MeowBegin(*state, MeowDefaultSeed);
    previous := 0;
    for i: 0..9 {
        n := lengths[i];
        h: meow_u128;
        MeowHash(MeowDefaultSeed, xx n, p, h);
        if MeowU64From(h, 0) != lows[i] || MeowU64From(h, 1) != highs[i] return cast(s32) (10 + i);
        MeowAbsorb(*state, (n - previous), p + previous);
        MeowAbsorb(*state, 0, null);
        streamed: meow_u128;
        MeowEnd(*state, streamed);
        if !MeowHashesAreEqual(h, streamed) return cast(s32) (30 + i);
        #if CPU == .X64 {
            snapshot := inline register_snapshot(*state);
            if !MeowHashesAreEqual(h, snapshot) return cast(s32) (40 + i);
        }
        previous = n;
    }
    zero_seed: [128]u8;
    MeowBegin(*state, zero_seed);
    MeowAbsorb(*state, 17, p);
    MeowAbsorb(*state, 240, p + 17);
    custom := MeowEnd(*state);
    wide := MeowU128From(custom);
    if wide >> 64 != 0xc7f2aa4d942b643a || (wide & 0xffffffffffffffff) != 0x465db943cefa6d4b return 50;
    if MeowU32From(custom, 0) != 0xcefa6d4b || MeowU32From(custom, 1) != 0x465db943 return 51;
    if MeowU32From(custom, 2) != 0x942b643a || MeowU32From(custom, 3) != 0xc7f2aa4d return 52;
    if MeowHashesAreEqual(custom, MeowHash(MeowDefaultSeed, 0, null)) return 53;
    return 0;
}
main :: () -> s32 { return verify(); }
"#;
