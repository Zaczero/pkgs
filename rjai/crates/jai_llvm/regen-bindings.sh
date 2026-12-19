#!/bin/sh
set -eu

cd "$(dirname "$0")"

if [ -n "${LLVM_INCLUDE_DIR:-}" ]; then
    include_dir=$LLVM_INCLUDE_DIR
elif command -v "${LLVM_CONFIG:-llvm-config}" >/dev/null 2>&1; then
    include_dir=$("${LLVM_CONFIG:-llvm-config}" --includedir)
else
    printf '%s\n' "set LLVM_INCLUDE_DIR or put llvm-config on PATH" >&2
    exit 1
fi

functions=$(sed 's/^?//' llvm_functions.txt | paste -sd'|' -)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
bindgen wrapper.h \
    --merge-extern-blocks \
    --no-layout-tests \
    --no-doc-comments \
    --rust-target nightly \
    --rust-edition 2024 \
    --default-enum-style moduleconsts \
    --allowlist-function "^(${functions})$" \
    --allowlist-type 'LLVM.*' \
    --allowlist-var 'LLVM.*' \
    -o "$scratch/raw.rs" \
    -- "-I${include_dir}"

# Bindgen supplies every signature; this only moves the declarations into the
# macro that supplies the two link modes from one interface.
python3 - "$scratch" <<'PY'
import pathlib
import re
import sys
import textwrap

scratch = pathlib.Path(sys.argv[1])
raw = (scratch / 'raw.rs').read_text()
types, separator, declarations = raw.partition('unsafe extern "C" {\n')
if not separator or not declarations.endswith('}\n'):
    sys.exit('expected one merged extern block at the end of LLVM bindings')
declarations = declarations[:-2]
inventory = pathlib.Path('llvm_functions.txt').read_text().splitlines()
required = [name.removeprefix('?') for name in inventory]
optional = {name[1:] for name in inventory if name.startswith('?')}
declared = re.findall(r'^    pub fn (\w+)\(', declarations, re.M)
if sorted(required) != sorted(declared):
    sys.exit(f'LLVM binding inventory mismatch: missing {sorted(set(required) - set(declared))}; '
             f'unexpected {sorted(set(declared) - set(required))}')
declarations = declarations.replace('    pub fn ', '    fn ').replace('Err: LLVMErrorRef', 'error: LLVMErrorRef')
# Preserve bindgen signatures, splitting only by dynamic symbol availability.
pattern = r'^    fn (\w+)\([^;]*;\n'
optional_declarations = ''.join(m[0] for m in re.finditer(pattern, declarations, re.M) if m[1] in optional)
declarations = re.sub(pattern, lambda m: '' if m[1] in optional else m[0], declarations, flags=re.M)
declarations += '    optional {\n' + textwrap.indent(optional_declarations, '    ') + '    }\n'
(scratch / 'bindings.rs').write_text(types + 'crate::api::llvm_api! {\n' + declarations + '}\n')
PY

rustfmt --edition 2024 "$scratch/bindings.rs"
cp "$scratch/bindings.rs" src/bindings.rs
