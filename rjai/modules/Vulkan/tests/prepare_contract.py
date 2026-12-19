"""Prepare independent C layout/value oracles for the Vulkan Jai tests."""

from __future__ import annotations

import argparse
import importlib.util
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

TEST_DIR = Path(__file__).resolve().parent
MODULE_DIR = TEST_DIR.parent
SOURCE_DIR = MODULE_DIR / 'source'
PRIMITIVE_TYPES = {
    'uint8_t': 'u8',
    'uint16_t': 'u16',
    'uint32_t': 'u32',
    'uint64_t': 'u64',
    'int32_t': 's32',
    'size_t': 'u64',
    'char': 's8',
    'float': 'float32',
    'int': 's32',
}
MANUAL_ROOT_MACROS = {
    'VK_NULL_HANDLE',
    'VK_TRUE',
    'VK_FALSE',
    'VK_WHOLE_SIZE',
    'VK_API_VERSION_1_0',
    'VK_API_VERSION_1_1',
    'VK_ATTACHMENT_UNUSED',
    'VK_QUEUE_FAMILY_IGNORED',
    'VK_REMAINING_ARRAY_LAYERS',
    'VK_REMAINING_MIP_LEVELS',
    'VK_SUBPASS_EXTERNAL',
    'VK_MAX_PHYSICAL_DEVICE_NAME_SIZE',
    'VK_UUID_SIZE',
    'VK_MAX_MEMORY_TYPES',
    'VK_MAX_MEMORY_HEAPS',
    'VK_MAX_EXTENSION_NAME_SIZE',
    'VK_MAX_DESCRIPTION_SIZE',
}

spec = importlib.util.spec_from_file_location(
    'vulkan_generator', MODULE_DIR / 'generate.py'
)
if spec is None or spec.loader is None:
    raise RuntimeError('cannot load the pinned Vulkan input validator')
generator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(generator)


def record_declaration(text: str) -> tuple[str, str]:
    text = re.sub(r'/\*.*?\*/|//[^\n]*', '', text, flags=re.DOTALL)
    text = re.sub(r'\b(const|volatile|struct)\b', '', text)
    text = re.sub(r'\*\s+(?=\*)', '*', text)
    match = re.fullmatch(r'\s*(\w+)\s*(\**)\s*(\w+)((?:\s*\[[^\]]+\])*)\s*', text)
    if match is None:
        raise ValueError(f'unsupported pinned C record field: {text!r}')
    return match.group(3), match.group(1)


def c_records() -> list[tuple[str, str, list[str]]]:
    header = (SOURCE_DIR / 'vulkan_core.h').read_text()
    source = re.sub(r'/\*.*?\*/|//[^\n]*', '', header, flags=re.DOTALL)
    records = []
    for kind, name, body in re.findall(
        r'typedef\s+(struct|union)\s+(Vk\w+)\s*\{([^}]*)\}\s*Vk\w+\s*;',
        source,
        re.DOTALL,
    ):
        fields = [
            record_declaration(field)[0] for field in body.split(';') if field.strip()
        ]
        records.append((kind, name, fields))
    if len(records) != 349 or sum(len(fields) for _, _, fields in records) != 1900:
        raise ValueError(
            'pinned C record census changed: expected 349 records and 1900 fields, '
            f'found {len(records)} records and {sum(len(fields) for _, _, fields in records)} fields'
        )
    return records


def c_declaration(text: str, argument: bool = False) -> tuple[str, str]:
    text = re.sub(r'\b(const|volatile|struct)\b', '', text)
    text = re.sub(r'\*\s+(?=\*)', '*', text)
    match = re.fullmatch(r'\s*(\w+)\s*(\**)\s*(\w+)((?:\s*\[[^\]]+\])*)\s*', text)
    if match is None:
        raise ValueError(f'unsupported pinned C declaration: {text!r}')
    base, pointers, name, arrays = match.groups()
    base = PRIMITIVE_TYPES.get(base, base)
    shape = '*' * len(pointers) + base
    dimensions = re.findall(r'\[([^\]]+)\]', arrays)
    decays_array = argument and bool(dimensions)
    if decays_array:
        dimensions = dimensions[1:]
    for dimension in reversed(dimensions):
        shape = f'[{dimension}] {shape}'
    if decays_array:
        shape = '*' + shape
    return name, shape


def normalized_shape(
    name: str, shape: str, dimensions: dict[str, str]
) -> tuple[str, str]:
    for macro, value in dimensions.items():
        shape = shape.replace(f'[{macro}]', f'[{value}]')
    if name == 'float32':
        name = '_float32'
    shape = re.sub(r'\bfloat\b', 'float32', shape)
    return name, re.sub(r'\s+', '', shape)


def c_enums(cc: str) -> list[tuple[str, list[str]]]:
    command = [
        cc,
        '-E',
        '-P',
        '-x',
        'c',
        '-I',
        str(SOURCE_DIR),
        str(SOURCE_DIR / 'vulkan.h'),
    ]
    result = subprocess.run(command, text=True, capture_output=True, check=False)
    if result.returncode:
        raise RuntimeError(f'{" ".join(command)} failed:\n{result.stderr}')
    preprocessed = result.stdout
    enums = []
    for _tag, body, typedef_name in re.findall(
        r'typedef\s+enum\s+(\w+)\s*\{([^}]*)\}\s*(\w+)\s*;',
        preprocessed,
        re.DOTALL,
    ):
        names = []
        for item in body.split(','):
            item = item.strip()
            if not item:
                continue
            name = item.split('=', 1)[0].strip()
            if not re.fullmatch(r'VK_[A-Za-z0-9_]+', name):
                raise ValueError(f'unexpected enumerator in {typedef_name}: {item!r}')
            names.append(name)
        enums.append((typedef_name, names))
    if len(enums) != 129 or sum(len(names) for _, names in enums) != 1778:
        raise ValueError(
            'pinned C enum census changed: expected 129 enums and 1778 values, '
            f'found {len(enums)} enums and {sum(len(names) for _, names in enums)} values'
        )
    return enums


def jai_declaration_block(source: str, name: str, kind: str) -> str:
    match = re.search(
        rf'^{re.escape(name)}\s*::\s*(?:{kind})\b[^\n]*\{{',
        source,
        re.MULTILINE,
    )
    if match is None:
        raise ValueError(f'generated Jai bindings are missing {kind} {name}')
    end = re.search(r'^\}', source[match.end() :], re.MULTILINE)
    if end is None:
        raise ValueError(f'cannot find end of generated Jai declaration {name}')
    return source[match.end() : match.end() + end.start()]


def jai_struct_members(body: str) -> list[tuple[str, str]]:
    members = []
    for name, declaration in re.findall(
        r'^ {4}([A-Za-z_]\w*)\s*:\s*([^;\n]+);', body, re.MULTILINE
    ):
        if name == '_':
            continue
        field_type = declaration.split('=', 1)[0].split('#align', 1)[0].strip()
        members.append((name, re.sub(r'\s+', '', field_type)))
    return members


def jai_member_initializer(body: str, member_name: str) -> str | None:
    match = re.search(
        rf'^ {{4}}{re.escape(member_name)}\s*:\s*[^;=]+(?:=\s*([^;]+))?;',
        body,
        re.MULTILINE,
    )
    return match[1].strip() if match is not None and match[1] is not None else None


def require_s_type_default(body: str, enum_name: str) -> None:
    members = dict(jai_struct_members(body))
    if members.get('sType') != 'VkStructureType':
        raise ValueError('sType member must retain its VkStructureType type')
    if members.get('pNext') != '*void':
        raise ValueError('pNext member must retain its opaque pointer type')
    if jai_member_initializer(body, 'sType') not in {
        f'.{enum_name}',
        f'VkStructureType.{enum_name}',
    }:
        raise ValueError(f'sType default must be .{enum_name}')


def jai_enum_rows(body: str) -> dict[str, str]:
    return dict(re.findall(r'^\s{4}([A-Za-z_]\w*)\s*::\s*([^;]+);', body, re.MULTILINE))


def compare_generated_bindings(
    module_dir: Path, enums: list[tuple[str, list[str]]]
) -> dict:
    c = (SOURCE_DIR / 'vulkan_core.h').read_text()
    generated = (module_dir / 'generated.jai').read_text()
    dimensions = dict(re.findall(r'^#define\s+(VK_\w+)\s+(\d+)\s*$', c, re.MULTILINE))
    discrepancies: list[str] = []
    record_map = {name: (kind, fields) for kind, name, fields in c_records()}

    field_total = 0
    for kind, name, body in re.findall(
        r'typedef\s+(struct|union)\s+(Vk\w+)\s*\{([^}]*)\}\s*Vk\w+\s*;',
        re.sub(r'/\*.*?\*/|//[^\n]*', '', c, flags=re.DOTALL),
        re.DOTALL,
    ):
        expected = [
            normalized_shape(*c_declaration(field), dimensions)
            for field in body.split(';')
            if field.strip()
        ]
        field_total += len(expected)
        try:
            block = jai_declaration_block(generated, name, r'struct|union')
            declaration = re.search(
                rf'^{re.escape(name)}\s*::\s*(struct|union)', generated, re.MULTILINE
            )
            actual = jai_struct_members(block)
        except ValueError as error:
            discrepancies.append(str(error))
            continue
        if declaration is None or declaration[1] != kind or expected != actual:
            discrepancies.append(f'record member/order/type mismatch: {name}')
    if len(record_map) != 349 or field_total != 1900:
        discrepancies.append(
            f'C record manifest changed: {len(record_map)} records, {field_total} fields'
        )

    pfn_pattern = re.compile(
        r'typedef\s+(\w+\s*\**)\s*\(VKAPI_PTR\s*\*(PFN_\w+)\)\((.*?)\);',
        re.DOTALL,
    )
    pfns = {}
    for c_result, name, arguments in pfn_pattern.findall(c):
        expected = (
            []
            if arguments.strip() == 'void'
            else [
                normalized_shape(*c_declaration(argument, argument=True), dimensions)
                for argument in arguments.split(',')
            ]
        )
        c_result = '*' * c_result.count('*') + PRIMITIVE_TYPES.get(
            c_result.replace('*', '').strip(),
            c_result.replace('*', '').strip(),
        )
        signature = re.search(
            rf'^{re.escape(name)}\s*::\s*#type\s*\((.*?)\)\s*->\s*(\**\w+)\s*#c_call;',
            generated,
            re.MULTILINE,
        )
        if signature is None:
            discrepancies.append(f'missing C procedure type {name}')
            continue
        actual = [
            normalized_shape(parameter, parameter_type, dimensions)
            for parameter, parameter_type in re.findall(
                r'(\w+)\s*:\s*([^,]+)', signature[1]
            )
        ]
        if actual != expected or signature[2] != c_result:
            discrepancies.append(f'PFN signature mismatch: {name}')
        pfns[name] = (expected, c_result)
    if len(pfns) != 317:
        discrepancies.append(f'C PFN census changed: {len(pfns)}')

    naming_source = (MODULE_DIR.parent / 'Bindings_Generator/naming.jai').read_text()
    keyword_block = re.search(
        r'JAI_KEYWORDS\s*::\s*string\.\[(.*?)\]', naming_source, re.DOTALL
    )
    if keyword_block is None:
        raise ValueError("cannot read Bindings_Generator's Jai keyword set")
    jai_keywords = set(re.findall(r'"([^"]+)"', keyword_block[1]))
    commands = {}
    command_pattern = re.compile(
        r'VKAPI_ATTR\s+(.+?)\s+VKAPI_CALL\s+(vk\w+)\s*\((.*?)\);',
        re.DOTALL,
    )
    for c_result, name, arguments in command_pattern.findall(c):
        expected = []
        for argument in arguments.split(','):
            argument = argument.strip()
            if argument == 'void':
                continue
            parameter, parameter_type = c_declaration(argument, argument=True)
            if parameter in jai_keywords:
                parameter = '_' + parameter
            expected.append(normalized_shape(parameter, parameter_type, dimensions))
        c_result = PRIMITIVE_TYPES.get(c_result.strip(), c_result.strip())
        signature = re.search(
            rf'^{re.escape(name)}\s*::\s*\((.*?)\)\s*(?:->\s*(\**\w+)\s*)?#foreign\s+libvulkan(?:\s+\"[^\"]+\")?;',
            generated,
            re.MULTILINE,
        )
        if signature is None:
            discrepancies.append(f'missing direct Vulkan command {name}')
            continue
        actual = [
            normalized_shape(parameter, parameter_type, dimensions)
            for parameter, parameter_type in re.findall(
                r'(\w+)\s*:\s*([^,]+)', signature[1]
            )
        ]
        if actual != expected or (signature[2] or 'void') != c_result:
            discrepancies.append(f'raw command signature mismatch: {name}')
        if '=' in signature[1]:
            discrepancies.append(f'raw C formal gained a Jai default: {name}')
        commands[name] = (expected, c_result)
    if len(commands) != 309:
        discrepancies.append(f'C raw command census changed: {len(commands)}')

    jai_enums = {}
    for name, members in enums:
        try:
            enum_body = jai_declaration_block(generated, name, r'enum(?:_flags)?')
        except ValueError as error:
            discrepancies.append(str(error))
            continue
        enum_header = re.search(
            rf'^{re.escape(name)}\s*::\s*(enum(?:_flags)?)\s+(s32|u32)\s*\{{',
            generated,
            re.MULTILINE,
        )
        if enum_header is None:
            discrepancies.append(f'enum backing missing: {name}')
            continue
        values = jai_enum_rows(enum_body)
        aliases = {
            key: value.strip()
            for key, value in values.items()
            if re.fullmatch(r'[A-Za-z_]\w*', value.strip()) and value.strip() in values
        }
        primary = {key: value for key, value in values.items() if key not in aliases}
        mapped_members = set()
        for c_name in members:
            member = aliases.get(c_name, c_name)
            if member not in primary:
                discrepancies.append(f'enum {name} is missing original member {c_name}')
                continue
            mapped_members.add(member)
        if len(primary) != len(members) or mapped_members != set(primary):
            discrepancies.append(f'enum member count mismatch: {name}')
        expected_kind = 'enum_flags' if 'FlagBits' in name else 'enum'
        expected_backing = 's32' if name == 'VkResult' else 'u32'
        if (enum_header[1], enum_header[2]) != (expected_kind, expected_backing):
            discrepancies.append(f'enum representation mismatch: {name}')
        jai_enums[name] = (primary, aliases)
    if len(enums) != 129 or sum(len(values) for _, values in enums) != 1778:
        discrepancies.append('C enum manifest changed')

    handle_names = re.findall(
        r'^VK_DEFINE_(?:NON_DISPATCHABLE_)?HANDLE\((Vk\w+)\)', c, re.MULTILINE
    )
    for name in handle_names:
        if not re.search(
            rf'^{re.escape(name)}\s*::\s*\*{re.escape(name)}_T\s*;',
            generated,
            re.MULTILINE,
        ):
            discrepancies.append(f'handle is not an opaque pointer alias: {name}')
        if not re.search(
            rf'^{re.escape(name)}_T\s*::\s*struct\s*\{{\s*\}}', generated, re.MULTILINE
        ):
            discrepancies.append(f'opaque handle record is missing: {name}')
    if len(handle_names) != 37:
        discrepancies.append(f'C opaque handle census changed: {len(handle_names)}')

    simple_aliases = re.findall(r'^typedef\s+(\w+)\s+(Vk\w+)\s*;', c, re.MULTILINE)
    for target, name in simple_aliases:
        expected = PRIMITIVE_TYPES.get(target, target)
        corresponding_flags = name.replace('Flags', 'FlagBits')
        if target == 'VkFlags' and corresponding_flags in jai_enums:
            expected = corresponding_flags
        actual = re.search(
            rf'^{re.escape(name)}\s*::\s*([^;]+);', generated, re.MULTILINE
        )
        if actual is None or actual[1].strip() != expected:
            discrepancies.append(f'typedef alias mismatch: {name}')
    if len(simple_aliases) != 195:
        discrepancies.append(f'C typedef-alias census changed: {len(simple_aliases)}')

    xml = ET.parse(SOURCE_DIR / 'vk.xml').getroot()  # ruff: ignore[suspicious-xml-element-tree-usage] - pinned Khronos registry
    xml_commands = {
        command.get('name')
        for feature in xml.findall('./feature')
        for command in feature.findall('./require/command')
    }
    xml_commands.update(
        command.get('name')
        for extension in xml.findall('./extensions/extension')
        if not extension.get('platform') and extension.get('supported') != 'disabled'
        for command in extension.findall('./require/command')
    )
    if set(commands) != xml_commands or len(xml_commands) != 309:
        discrepancies.append('raw command names do not match the pinned registry')

    input_macros = set(re.findall(r'^#define\s+(VK_\w+)\s+[^\n]+', c, re.MULTILINE))
    generated_macros = set(re.findall(r'^(VK_\w+)\s*::', generated, re.MULTILINE))
    expected_macros = input_macros - MANUAL_ROOT_MACROS
    if generated_macros != expected_macros or len(expected_macros) != 356:
        discrepancies.append(
            f'object macro closure differs: expected {len(expected_macros)}, got {len(generated_macros)}'
        )
    expected_sentinels = {
        'VK_QUEUE_FAMILY_EXTERNAL': 'cast(u32) 0xfffffffe',
        'VK_QUEUE_FAMILY_FOREIGN_EXT': 'cast(u32) 0xfffffffd',
    }
    for name, expected in expected_sentinels.items():
        actual = re.search(rf'^{name}\s*::\s*([^;]+);', generated, re.MULTILINE)
        if actual is None or actual[1].strip() != expected:
            discrepancies.append(f'unsigned u32 sentinel mismatch: {name}')

    s_type_records = {
        name for name, (_kind, fields) in record_map.items() if 'sType' in fields
    }
    xml_defaults = {}
    for record in xml.findall('./types/type'):
        name = record.get('name') or record.findtext('name')
        member = record.find("./member[name='sType']")
        if member is not None and member.get('values'):
            xml_defaults[name] = member.get('values')
    stype_enum = jai_enums.get('VkStructureType')
    if stype_enum is None:
        discrepancies.append('VkStructureType is missing')
    else:
        primary, aliases = stype_enum
        expected_defaults = {
            name: aliases.get(value, value)
            for name, value in xml_defaults.items()
            if name in s_type_records
        }
        if len(expected_defaults) != 249:
            discrepancies.append(
                f'pinned concrete sType defaults changed: {len(expected_defaults)}'
            )
        for name, expected_value in expected_defaults.items():
            try:
                block = jai_declaration_block(generated, name, r'struct|union')
                require_s_type_default(block, expected_value)
            except ValueError as error:
                discrepancies.append(str(error))
                continue
        for name in ('VkBaseInStructure', 'VkBaseOutStructure'):
            block = jai_declaration_block(generated, name, r'struct|union')
            members = dict(jai_struct_members(block))
            if (
                members.get('sType') != 'VkStructureType'
                or members.get('pNext') != f'*{name}'
            ):
                discrepancies.append(
                    f'generic base record member types changed: {name}'
                )
            if jai_member_initializer(block, 'sType') is not None:
                discrepancies.append(
                    f'generic base record gained a concrete sType default: {name}'
                )

    if discrepancies:
        raise ValueError(
            'generated Vulkan declarations differ from the pinned C/header surface:\n  '
            + '\n  '.join(discrepancies[:100])
        )
    return {
        'records': len(record_map),
        'fields': field_total,
        'pfns': len(pfns),
        'enums': len(enums),
        'enum_values': sum(len(values) for _, values in enums),
        'handles': len(handle_names),
        'typedefs': len(simple_aliases),
        'commands': len(commands),
        'macros': len(generated_macros),
        'stype_defaults': len(expected_defaults),
    }


def compare_array_overloads(module_dir: Path) -> dict:
    header = (SOURCE_DIR / 'vulkan_core.h').read_text()
    source = (module_dir / 'arrays.jai').read_text()
    naming = (MODULE_DIR.parent / 'Bindings_Generator/naming.jai').read_text()
    keyword_block = re.search(
        r'JAI_KEYWORDS\s*::\s*string\.\[(.*?)\]', naming, re.DOTALL
    )
    if keyword_block is None:
        raise ValueError("cannot read Bindings_Generator's Jai keyword set")
    keywords = set(re.findall(r'"([^"]+)"', keyword_block[1]))

    c_commands = {}
    for result, name, arguments in re.findall(
        r'VKAPI_ATTR\s+(.+?)\s+VKAPI_CALL\s+(vk\w+)\s*\((.*?)\);',
        header,
        re.DOTALL,
    ):
        args = (
            []
            if arguments.strip() == 'void'
            else [
                c_declaration(argument, argument=True)
                for argument in arguments.split(',')
            ]
        )
        result = PRIMITIVE_TYPES.get(result.strip(), result.strip())
        c_commands[name] = (result, args)

    expected = {}
    for name, (result, args) in c_commands.items():
        if len(args) < 2:
            continue
        count_name, count_type = args[-2]
        data_name, data_type = args[-1]
        if count_type != '*u32' or not data_type.startswith('*'):
            continue
        if result not in ('void', 'VkResult'):
            continue
        expected[name] = (
            result,
            args[:-2],
            data_type[1:],
            count_name,
            data_name,
        )
    if len(expected) != 30:
        raise ValueError(
            f'pinned count-query helper family changed: expected 30, found {len(expected)}'
        )

    source_functions = {}
    for match in re.finditer(
        r'^(vk\w+)\s*::\s*\(([^)\n]*)\)\s*->\s*([^\{\n]+)\{',
        source,
        re.MULTILINE,
    ):
        name, formals, results = match.groups()
        end = re.search(r'^\}', source[match.end() :], re.MULTILINE)
        if end is None:
            raise ValueError(f'cannot find end of Jai array overload {name}')
        source_functions[name] = (
            formals,
            results.strip(),
            source[match.end() : match.end() + end.start()],
        )
    discrepancies = []
    if set(source_functions) != set(expected):
        discrepancies.append(
            f'overload names differ: expected {len(expected)}, found {len(source_functions)}'
        )

    c_records_by_name = {name: fields for _, name, fields in c_records()}
    xml = ET.parse(SOURCE_DIR / 'vk.xml').getroot()  # ruff: ignore[suspicious-xml-element-tree-usage] - pinned Khronos registry
    initialized_types = set()
    for record in xml.findall('./types/type'):
        name = record.get('name') or record.findtext('name')
        member = record.find("./member[name='sType']")
        if name in c_records_by_name and member is not None and member.get('values'):
            initialized_types.add(name)

    initialized_commands = set()
    for name, (
        result,
        inputs,
        element_type,
        _count_name,
        _data_name,
    ) in expected.items():
        item = source_functions.get(name)
        if item is None:
            continue
        formals, returns, body = item
        actual_inputs = []
        for formal in formals.split(',') if formals.strip() else []:
            match = re.fullmatch(r'\s*(\w+)\s*:\s*(.+?)\s*', formal)
            if match is None:
                discrepancies.append(
                    f'cannot parse overload formal for {name}: {formal}'
                )
                continue
            formal_name, formal_type = match.groups()
            if formal_name in keywords:
                formal_name = '_' + formal_name
            actual_inputs.append((formal_name, re.sub(r'\s+', '', formal_type)))
        expected_inputs = [
            (
                ('_' + formal_name) if formal_name in keywords else formal_name,
                re.sub(r'\s+', '', formal_type),
            )
            for formal_name, formal_type in inputs
        ]
        expected_results = f'[] {element_type}'
        if result == 'VkResult':
            expected_results += ', VkResult'
        if actual_inputs != expected_inputs or returns != expected_results:
            discrepancies.append(
                f'public formal/result order differs from the C count/data suffix: {name}'
            )
        if '=' in formals:
            discrepancies.append(
                f'raw C input gained a default in array overload: {name}'
            )
        raw_calls = [
            [part.strip() for part in call.split(',')]
            for call in re.findall(rf'\b{re.escape(name)}\s*\(([^()]*)\)', body)
        ]
        if len(raw_calls) != 2:
            discrepancies.append(
                f'array overload must make exactly one query and one fill call: {name}'
            )
        expected_input_names = [formal_name for formal_name, _ in expected_inputs]
        if raw_calls and raw_calls[0] != [*expected_input_names, '*count', 'null']:
            discrepancies.append(
                f'array query changed raw input/count/data placement: {name}'
            )
        if len(raw_calls) == 2 and raw_calls[1] != [
            *expected_input_names,
            '*written',
            'data.data',
        ]:
            discrepancies.append(
                f'array overload changed raw count/data placement: {name}'
            )
        if (
            'allocate_vulkan_array(count' not in body
            or 'finish_vulkan_array(*data, reserved, written)' not in body
        ):
            discrepancies.append(
                f'array overload bypasses shared allocation/prefix ownership: {name}'
            )
        initialized = element_type in initialized_types
        if initialized:
            initialized_commands.add(name)
        marker = f'allocate_vulkan_array(count, {element_type}, initialized = {"true" if initialized else "false"})'
        if marker not in body:
            discrepancies.append(
                f'array initializedness does not follow the element sType contract: {name}'
            )
        if result == 'VkResult':
            if '.ERROR_OUT_OF_HOST_MEMORY' not in body or '.INCOMPLETE' not in body:
                discrepancies.append(
                    f'result overload lost its OOM or incomplete outcome: {name}'
                )
        elif '.ERROR_OUT_OF_HOST_MEMORY' in body:
            discrepancies.append(
                f'void overload invented a result for allocation failure: {name}'
            )

    if len(initialized_commands) != 13:
        discrepancies.append(
            f'expected 13 tagged output overloads, found {len(initialized_commands)}'
        )
    if discrepancies:
        raise ValueError(
            'Vulkan array overload contract differs:\n  ' + '\n  '.join(discrepancies)
        )
    return {
        'array_overloads': len(expected),
        'tagged_output_overloads': len(initialized_commands),
    }


def oracle_include(
    records: list[tuple[str, str, list[str]]], enums: list[tuple[str, list[str]]]
) -> str:
    record_count = len(records)
    field_count = sum(len(fields) for _, _, fields in records)
    lines = [
        '/* Generated by tests/prepare_contract.py from the pinned C header. */',
        f'#define VULKAN_RECORD_MANIFEST_COUNT {record_count}u',
        f'#define VULKAN_RECORD_FIELD_MANIFEST_COUNT {field_count}u',
        '#define VULKAN_LAYOUT_VALUE_MANIFEST_COUNT (2u * VULKAN_RECORD_MANIFEST_COUNT + VULKAN_RECORD_FIELD_MANIFEST_COUNT)',
    ]
    lines.append('static const uint64_t vulkan_layout_values[] = {')
    for _kind, record, fields in records:
        lines.extend((
            f'    (uint64_t)sizeof({record}),',
            f'    (uint64_t)_Alignof({record}),',
        ))
        lines.extend(f'    (uint64_t)offsetof({record}, {field}),' for field in fields)
    lines.extend(['};', 'static const int64_t vulkan_enum_values[] = {'])
    for _enum, members in enums:
        lines.extend(f'    (int64_t){member},' for member in members)
    lines.extend(['};', ''])
    return '\n'.join(lines)


def jai_member_names(body: str) -> set[str]:
    return set(re.findall(r'^ {4}([A-Za-z_]\w*)\s*:', body, re.MULTILINE)) - {'_'}


def enum_maps(source: str) -> dict[str, tuple[dict[str, str], dict[str, str]]]:
    result = {}
    for match in re.finditer(
        r'^(Vk\w+)\s*::\s*enum(?:_flags)?\s+(?:s32|u32)\s*\{', source, re.MULTILINE
    ):
        name = match.group(1)
        body = jai_declaration_block(source, name, 'enum(?:_flags)?')
        rows = dict(
            re.findall(r'^\s{4}([A-Za-z_]\w*)\s*::\s*([^;]+);', body, re.MULTILINE)
        )
        aliases = {
            key: value.strip()
            for key, value in rows.items()
            if re.fullmatch(r'[A-Za-z_]\w*', value.strip()) and value.strip() in rows
        }
        primary = {key: value for key, value in rows.items() if key not in aliases}
        result[name] = (primary, aliases)
    return result


def jai_surface_checks(
    module_dir: Path,
    records: list[tuple[str, str, list[str]]],
    enums: list[tuple[str, list[str]]],
) -> str:
    generated = (module_dir / 'generated.jai').read_text()
    jai_enums = enum_maps(generated)
    lines = [
        '// Generated by tests/prepare_contract.py; do not edit.',
        'vulkan_check_generated_layouts :: () -> bool {',
        f'    if vulkan_fixture_layout_count() != {2 * len(records) + sum(len(fields) for _, _, fields in records)} return false;',
    ]
    layout_index = 0
    for _kind, name, fields in records:
        body = jai_declaration_block(generated, name, 'struct|union')
        actual = jai_member_names(body)
        jai_fields = []
        for field in fields:
            if field in actual:
                jai_fields.append(field)
            elif '_' + field in actual:
                jai_fields.append('_' + field)
            else:
                raise ValueError(
                    f'generated Jai record {name} is missing C member {field}'
                )
        if set(jai_fields) != actual:
            extra = sorted(actual - set(jai_fields))
            raise ValueError(
                f'generated Jai record {name} has unaccounted members: {extra}'
            )
        lines.append(
            f'    if cast(u64) size_of({name}) != vulkan_fixture_layout_value({layout_index}) return false;'
        )
        layout_index += 1
        lines.append(
            f'    if cast(u64) type_info({name}).alignment != vulkan_fixture_layout_value({layout_index}) return false;'
        )
        layout_index += 1
        lines.extend(('    {', f'        value: {name};'))
        for field in jai_fields:
            lines.append(
                f'        if (cast(u64) (cast(*u8) *value.{field}) - cast(u64) (cast(*u8) *value)) '
                f'!= vulkan_fixture_layout_value({layout_index}) return false;'
            )
            layout_index += 1
        lines.append('    }')
    lines.extend(['    return true;', '}', ''])

    enum_index = 0
    enum_value_count = sum(len(members) for _, members in enums)
    lines.extend([
        'vulkan_check_generated_enum_values :: () -> bool {',
        f'    if vulkan_fixture_enum_count() != {enum_value_count} return false;',
    ])
    for enum_name, members in enums:
        if enum_name not in jai_enums:
            raise ValueError(f'generated Jai bindings are missing enum {enum_name}')
        primary, aliases = jai_enums[enum_name]
        for raw_name in members:
            jai_name = aliases.get(raw_name, raw_name)
            if jai_name not in primary:
                raise ValueError(
                    f'generated Jai enum {enum_name} is missing C member {raw_name}'
                )
            lines.append(
                f'    if cast(s64) {enum_name}.{jai_name} != vulkan_fixture_enum_value({enum_index}) return false;'
            )
            enum_index += 1
    lines.extend(['    return true;', '}', ''])

    xml = ET.parse(SOURCE_DIR / 'vk.xml').getroot()  # ruff: ignore[suspicious-xml-element-tree-usage] - pinned Khronos registry
    defaults = []
    record_names = {record_name for _, record_name, _ in records}
    for record in xml.findall('./types/type'):
        name = record.get('name') or record.findtext('name')
        member = record.find("./member[name='sType']")
        if member is not None and member.get('values'):
            value = member.get('values')
            if name in record_names:
                defaults.append((name, value))
    if len(defaults) != 249:
        raise ValueError(f'expected 249 concrete sType defaults, found {len(defaults)}')

    structure_members = jai_enums.get('VkStructureType')
    if structure_members is None:
        raise ValueError('generated Jai bindings are missing VkStructureType')
    structure_primary, structure_aliases = structure_members
    lines.extend(['vulkan_check_generated_s_type_defaults :: () -> bool {'])
    for name, c_enum_name in defaults:
        jai_enum_name = structure_aliases.get(c_enum_name, c_enum_name)
        if jai_enum_name not in structure_primary:
            raise ValueError(
                f'VkStructureType is missing the value for {name}: {c_enum_name}'
            )
        body = jai_declaration_block(generated, name, 'struct|union')
        require_s_type_default(body, jai_enum_name)
        lines.extend([
            '    {',
            f'        value: {name};',
            f'        if value.sType != VkStructureType.{jai_enum_name} return false;',
            '        if value.pNext != null return false;',
            '    }',
        ])

    for name in ('VkBaseInStructure', 'VkBaseOutStructure'):
        body = jai_declaration_block(generated, name, 'struct|union')
        if jai_member_initializer(body, 'sType') is not None:
            raise ValueError(
                f'generic base record {name} must not have a concrete sType default'
            )
    lines.extend(['    return true;', '}', ''])

    return '\n'.join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(
        description='Generate fixture-owned C layout and enum oracles from Vulkan 1.1.85 headers.'
    )
    parser.add_argument('--output-dir', required=True, type=Path)
    parser.add_argument('--cc', default=os.environ.get('CC', 'cc'))
    parser.add_argument(
        '--oracle-only',
        action='store_true',
        help='prepare only the independent C oracle',
    )
    parser.add_argument('--module-dir', type=Path, default=MODULE_DIR)
    args = parser.parse_args()

    try:
        generator.verify_inputs(args.module_dir)
        records = c_records()
        enums = c_enums(args.cc)
        s_type_mapping = generator.s_type_defaults(args.module_dir)
        s_type_default_count = len(
            re.findall(
                r'^\s*\.\{"Vk\w+",\s*"VK_STRUCTURE_TYPE_\w+"\},$',
                s_type_mapping,
                re.MULTILINE,
            )
        )
        if s_type_default_count != 249:
            raise ValueError(
                f'expected 249 pinned sType mappings, found {s_type_default_count}'
            )
        array_summary = compare_array_overloads(args.module_dir)
        args.output_dir.mkdir(parents=True, exist_ok=True)
        (args.output_dir / 'vulkan_fixture_oracle.inc').write_text(
            oracle_include(records, enums)
        )
        (args.output_dir / 'vulkan_s_type_defaults.jai').write_text(s_type_mapping)
        if not args.oracle_only:
            summary = compare_generated_bindings(args.module_dir, enums)
            summary.update(array_summary)
            checks = jai_surface_checks(args.module_dir, records, enums)
            (args.output_dir / 'vulkan_generated_surface.jai').write_text(checks)
        else:
            summary = {
                'records': len(records),
                'fields': sum(len(fields) for _, _, fields in records),
                'enums': len(enums),
                'enum_values': sum(len(values) for _, values in enums),
                'sType_defaults': s_type_default_count,
                **array_summary,
            }
        print(
            'Prepared C oracle: '
            + ', '.join(f'{name}={value}' for name, value in summary.items())
            + '.',
            file=sys.stderr,
        )
    except (OSError, ValueError, RuntimeError) as error:
        print(f'Vulkan fixture preparation failed: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
