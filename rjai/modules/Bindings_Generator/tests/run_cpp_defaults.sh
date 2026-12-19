#!/usr/bin/env bash
# Fresh Linux C++ ABI peer. The optional ctfe mode runs the same recipe in #run.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
jai=$(realpath "${1:?usage: run_cpp_defaults.sh /path/to/jai [native|ctfe]}")
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cp "$here"/{generate,use}_cpp_defaults.jai "$here"/fixtures/constructor_default* "$work/"
cd "$work"
"${CXX:-c++}" -std=c++17 -c constructor_defaults.cpp -o provider.o
"${AR:-ar}" rcs libdefaults.a provider.o
case ${2:-native} in
native) timeout 120 "$jai" run generate_cpp_defaults.jai -quiet -no_color 2>&1 | tee generator.log ;;
ctfe)
    printf '%s\n' '#load "generate_cpp_defaults.jai";' '#run main();' >ctfe.jai
    timeout 120 "$jai" build ctfe.jai -quiet -no_color 2>&1 | tee generator.log
    ;;
*) exit 2 ;;
esac
grep -q 'default p for Shifted .* requires a value constructor' generator.log
grep -q 'default owner for Owned .* requires a value constructor' generator.log
grep -q 'selected target floating initializer conversion policy is not admitted' generator.log
for name in take_marker make_marker take_tagged take_array; do
    grep -q "empty C++ object .*by-value.*requested by $name)" generator.log
done
for name in Derived Overlap; do
    grep -q "storage layout cannot be reproduced.*requested by $name)" generator.log
done
grep -q 'record WithBase cannot reproduce member value' generator.log
test ! -e rejected.jai
timeout 45 "$jai" run use_cpp_defaults.jai -quiet -no_color | tee consumer.log
printf 'C++ default ABI OK\n' | cmp - consumer.log

# Same size and alignment, wrong value ABI. Checks must survive the recipe
# disabling optional generated-record assertions.
printf '%s\n' 'Four :: struct { x: s32; Element :: s32; y,z,w: s32; }' '#load "generated.jai";' 'main :: () {}' >wrong.jai
status=0
timeout 45 "$jai" build wrong.jai -quiet -no_color >wrong.log 2>&1 || status=$?
if [[ $status != 1 ]] || ! grep -q 'Expected the original ordered float fields of Four' wrong.log; then
    cat wrong.log
    exit 1
fi
