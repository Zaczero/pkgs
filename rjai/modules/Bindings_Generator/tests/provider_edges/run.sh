#!/usr/bin/env bash
# Exercise C linkage and a C++ method calling through a consumer-supplied type.
set -euo pipefail
compiler=$(realpath "${1:?usage: run.sh /path/to/jai-clean}")
fixture=$(cd -- "${BASH_SOURCE[0]%/*}" && pwd)
modules=$(realpath "$fixture/../../..")
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cp "$fixture"/{generate.jai,use.jai,provider_edges.hpp} "$work/"
cd "$work"
"${CXX:-c++}" -std=c++11 -x c++ -DPROVIDER_TEST_IMPLEMENTATION -c provider_edges.hpp -o peer.o
"${AR:-ar}" crs libprovider_edges.a peer.o
"$compiler" build generate.jai --modules-dir "$modules" -o generate -j 2
./generate 2>&1 | tee generator.log
grep -q 'external callback Provider_Callback lost its original C signature' generator.log
grep -q 'required named type owner is not emitted' generator.log
test ! -e rejected.jai
"$compiler" build use.jai --modules-dir "$modules" -o use -j 2
./use

# Pointer size alone cannot prove a callback signature. These checks must fire
# without a call and even with optional record checks switched off.
reject_callback() {
    local definition=$1 expected=$2 result=${3:-s32} status=0
    printf '%s\n' 'peer :: #library "libprovider_edges.a";' "Provider_Result :: $result;" \
        "$definition" '#load "generated.jai";' 'main :: () {}' > wrong.jai
    "$compiler" build wrong.jai -quiet -no_color --modules-dir "$modules" -o wrong > wrong.log 2>&1 || status=$?
    if [[ $status != 1 ]] || ! grep -Fq "$expected" wrong.log; then
        cat wrong.jai wrong.log
        return 1
    fi
}
signature='Expected the original #c_call signature of Provider_Callback'
reject_callback '' 'Supply omitted C callback Provider_Callback'
reject_callback 'Provider_Callback :: #type (q: *Provider_Queue, c: *Provider_Command, k: Provider_Kind) -> s32;' "$signature"
reject_callback 'Provider_Callback :: #type (c: *Provider_Command, q: *Provider_Queue, k: Provider_Kind) -> s32 #c_call;' "$signature"
# Only the external signature references this earlier integer alias.
reject_callback 'Provider_Callback :: #type (q: *Provider_Queue, c: *Provider_Command, k: Provider_Kind) -> Provider_Result #c_call;' \
    'Expected s32 or an enum backed by s32 for Provider_Result' float32
