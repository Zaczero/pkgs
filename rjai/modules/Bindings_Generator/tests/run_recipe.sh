#!/usr/bin/env bash
# Linux x64; needs the project's jai, libclang >= 18, cc, c++ and ar.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
jai=$(realpath "${1:-$(command -v jai)}")
mode=${2:-native}
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/include"
cp "$here"/{generate_initializer_macros,check_sizeof_defaults}.jai "$work/"
cp "$here"/fixtures/{system_defaults.h,use_defaults.h,use_defaults.hpp,depth_reset.h,sizeof_defaults.hpp} "$work/include/"
(
    cd "$work"
    "$jai" run generate_initializer_macros.jai -quiet -no_color
    "$jai" run check_sizeof_defaults.jai -quiet -no_color
)
if [[ $mode == constants ]]; then exit 0; fi

cp "$here"/{recipe,generate_recipe_native,generate_recipe_ctfe,use_recipe,omitted_macro_alias,macro_names}.jai "$work/"
cp "$here"/fixtures/recipe_* "$work/"
cp "$here/fixtures/omitted_macro_alias.h" "$work/"
cd "$work"
"${CC:-cc}" -std=gnu17 -c recipe_api.c -o recipe_c.o
"${AR:-ar}" rcs libRecipe.a recipe_c.o
"${CXX:-c++}" -std=c++17 -c recipe_api.cpp -o recipe_cpp.o
"${AR:-ar}" rcs librecipecpp.a recipe_cpp.o

mkdir system
cp "$here/fixtures/macro_operands.h" system/
printf '%s\n' '_Pragma("clang fp contract(off)")' 'typedef int Number;' > no_macros.h
printf '%s\n' '#define FP_MODE "clang fp contract(off)"' > system/policy.h
printf '%s\n' '#include <policy.h>' '_Pragma(FP_MODE)' 'typedef int Number;' > macro_pragma.h

check_empty_macros() {
    local log=$1
    if rg 'Skipping macro RECIPE_API_(H|EMPTY|EMPTY_ALIAS):|Keeping macro RECIPE_API_(H|EMPTY|EMPTY_ALIAS) outside generated enum' "$log"; then
        echo "Unexpected diagnostic for an empty replacement in $log" >&2
        return 1
    fi
    rg -Fq 'Skipping macro RECIPE_API_MALFORMED: C expression ends with an operator.' "$log"
    rg -Fq 'Keeping macro RECIPE_API_MALFORMED outside generated enum RECIPE_API_: C expression ends with an operator.' "$log"
}

"$jai" run generate_recipe_native.jai -quiet -no_color -release 2>&1 | tee generator.log
check_empty_macros generator.log
test ! -e must-not-be-generated.jai
rg -q 'recipe_bad\.h:2:10: fatal error: .*recipe_absent_include\.h' generator.log
rg -Fq 'Skipping macro RECIPE_PRESENT: C address comparison with null depends on symbol resolution' generator.log
rg -Fq 'Skipping macro RECIPE_ALIAS_EQUAL: comparison of distinct C symbols depends on address resolution' generator.log
rg -q 'stripped 1 by library policy' generator.log
rg -q 'strip_flags\.SYMBOLS_WITH_UNKNOWN_FOREIGN_LIBS' generator.log
rg -Fq 'delta: s32 = cast(s32) 7' recipe_cpp_generated.jai
rg -Fq 'share the library identifier librecipe' generator.log
rg -Fq '#foreign librecipe;' recipe_generated.jai
rg -Fq '#foreign RecipeCpp ' recipe_cpp_generated.jai
# Neither the unpaired rename nor the incompatible enum may own the alias.
[[ $(rg -c 'conflicting output name Bits for Recipe_Bits_' generator.log) == 2 ]]

if [[ $mode == ctfe ]]; then
    mv recipe_generated.jai native.jai
    "$jai" build generate_recipe_ctfe.jai -quiet -no_color -o compiled 2>&1 | tee generator-ctfe.log
    check_empty_macros generator-ctfe.log
    cmp native.jai recipe_generated.jai
elif [[ $mode != native ]]; then
    printf 'Unknown recipe mode: %s\n' "$mode" >&2
    exit 2
fi

"$jai" run use_recipe.jai -quiet -no_color > consumer.log
printf 'binding recipes OK\n' | cmp - consumer.log
cat consumer.log

"$jai" run omitted_macro_alias.jai -quiet -no_color > omitted-macro-alias.log
printf 'omitted macro alias OK\n' | cmp - omitted-macro-alias.log
cat omitted-macro-alias.log

# A visitor-suppressed integer type comes from the including module. Exercise
# its actual uses and checks, including a same-size, wrong-ABI float.
check_flags() {
    local definition=$1 expected=${2:-} status=0
    printf '%s\n' "$definition" '#load "omitted_generated.jai";' 'main :: () {}' > flags.jai
    "$jai" build flags.jai -quiet -no_color -o flags > flags.log 2>&1 || status=$?
    if [[ -z $expected ]]; then
        [[ $status == 0 ]] || { cat flags.log; return 1; }
    else
        [[ $status == 1 ]] && rg -Fq "$expected" flags.log || { cat flags.log; return 1; }
    fi
}
check_flags 'External_Flags :: enum_flags u32 { A; }'
check_flags 'External_Flags :: u32;'
check_flags '' 'Supply omitted C typedef External_Flags'
for type in float32 s32 u64 'enum_flags u64 { A; }'; do
    check_flags "External_Flags :: $type;" 'Expected u32 or an enum backed by u32 for External_Flags'
done

# An unsized array can name a type or pointee, but not a stored object.
mkdir lib
cp "$here"/{generate,use}_array_typedefs.jai .
cp "$here"/fixtures/array_typedefs.h include/
"${CC:-cc}" -c "$here/fixtures/array_typedefs.c" -o arrays.o
"${AR:-ar}" rcs lib/libarray_typedefs.a arrays.o
"$jai" run generate_array_typedefs.jai -quiet -no_color
"$jai" run use_array_typedefs.jai -quiet -no_color
printf '\nextern Incomplete_Array external_values;\n' >> include/array_typedefs.h
if ./generate_array_typedefs > arrays.log 2>&1; then
    echo 'Unexpectedly accepted an incomplete array as object storage' >&2
    exit 1
fi
rg 'object storage.*complete C storage layout.*external_values' arrays.log
