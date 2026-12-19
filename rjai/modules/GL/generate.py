"""Translate the pinned Khronos GL registry into the two GL_Procedures tables."""

import argparse
import hashlib
import xml.etree.ElementTree as ET
from pathlib import Path

INPUTS = {
    'gl': 'b9ca2cfa5c676e901c20d34af3407f1687cde0f1336a5ff7a8974d04c7494ad3',
    'glx': 'e977a1518ad70bde5fd25bf29941361cc7ef76836e2611d8ddcd625b3209a598',
    'wgl': '9172b2f34cff8eb19ee5c1651b040019c0290a7075679df3a6da2a5f6ffd1f73',
}

# Keep common desktop rendering and context APIs in the default import.
DEFAULT_PREFIXES = (
    'GL_ARB_clip_',
    'GL_ARB_debug_',
    'GL_ARB_direct_',
    'GL_ARB_parallel_',
    'GL_ARB_sampler_',
    'GL_ARB_seamless_',
    'GL_ARB_shader_',
    'GL_ARB_texture_',
    'GL_ARB_vertex_',
    'GL_KHR_',
    'GL_EXT_debug_',
    'GL_EXT_texture_',
    'GL_S3_',
    'GL_AMD_vertex_shader_',
    'GL_NV_depth_',
    'WGL_ARB_',
    'WGL_EXT_',
)


# Public GL names stay inside GL_Procedures so both type and instance lookup work.
GL_TYPES = {
    'void': 'GLvoid',
    's8': 'GLbyte',
    'bool': 'GLboolean',
    'u8': 'GLubyte GLchar GLcharARB',
    's16': 'GLshort',
    'u16': 'GLushort GLhalf GLhalfARB GLhalfNV',
    's32': 'GLint GLfixed GLclampx',
    'u32': 'GLuint GLsizei GLenum GLbitfield GLhandleARB',
    's64': 'GLint64 GLint64EXT GLintptr GLintptrARB GLsizeiptr GLsizeiptrARB GLvdpauSurfaceNV',
    'u64': 'GLuint64 GLuint64EXT',
    'float32': 'GLfloat GLclampf',
    'float64': 'GLdouble GLclampd',
    '*void': 'GLsync GLeglClientBufferEXT GLeglImageOES',
    '#type (source: GLenum, type: GLenum, id: GLuint, severity: GLenum, length: GLsizei, message: *GLchar, userParam: *void) #c_call': 'GLDEBUGPROC',
    'GLDEBUGPROC': 'GLDEBUGPROCARB GLDEBUGPROCKHR',
    '#type (id: GLuint, category: GLenum, severity: GLenum, length: GLsizei, message: *GLchar, userParam: *void) #c_call': 'GLDEBUGPROCAMD',
    '#type () #c_call': 'GLVULKANPROCNV',
}

# Don't export platform typedefs like Window or BOOL through `using gl`.
PLATFORM_TYPES = {
    's32': 'int int32_t Bool Status BOOL INT INT32',
    'u16': 'USHORT',
    'u32': 'GLXVideoDeviceNV DWORD UINT',
    's64': 'int64_t INT64',
    'u64': 'Colormap Window Pixmap GLXContextID GLXDrawable GLXPbuffer GLXPbufferSGIX GLXPixmap GLXVideoCaptureDeviceNV GLXVideoSourceSGIX',
    'float32': 'float FLOAT',
    'u8': 'char',
    'void': 'void VOID Display XVisualInfo GLXHyperpipeConfigSGIX GLXHyperpipeNetworkSGIX',
    '*void': 'GLXContext GLXFBConfig GLXFBConfigSGIX __GLXextFuncPtr HANDLE HDC HGLRC HGPUNV HPBUFFERARB HPBUFFEREXT HPVIDEODEV HVIDEOINPUTDEVICENV HVIDEOOUTPUTDEVICENV LPVOID PGPU_DEVICE',
}
ALIASES = {name: ty for ty, names in GL_TYPES.items() for name in names.split()}
C_TYPES = (
    {name: name for name in ALIASES}
    | {name: ty for ty, names in PLATFORM_TYPES.items() for name in names.split()}
    | {'unsigned int': 'u32', 'struct _cl_context': 'void', 'struct _cl_event': 'void'}
)


def jai_type(node, api):
    decl = ''.join(node.itertext()).removesuffix(node.findtext('name'))
    base = decl.replace('const', '').replace('*', '').strip()
    if base == 'unsigned long':
        ty = 'u32' if api == 'wgl' else 'u64'
    else:
        ty = C_TYPES[base]
    return '*' * decl.count('*') + ty


def procedure(command, api, linked):
    proto = command.find('proto')
    name = proto.findtext('name')
    params = []
    for param in command.findall('param'):
        arg = param.findtext('name')
        if arg in {'context', 'string', 'in', 'end'}:
            arg += '_'
        params.append(f'{arg}: {jai_type(param, api)}')
    signature = f'({", ".join(params)}) -> {jai_type(proto, api)}'
    if name in linked:
        return f'{name} :: {signature} #foreign gl_lib;'
    return f'{name}: #type {signature} #c_call;'


def required(features, tag):
    return {
        node.attrib['name']
        for feature in features
        for node in feature.findall(f'require/{tag}')
    }


def declarations(root, api, full):
    versions = root.findall("feature[@api='gl']")
    linked = required(
        [v for v in versions if v.get('number') in ('1.0', '1.1')], 'command'
    )
    # These compatibility slots remain assignable even though the registry
    # also lists them among the original GL exports.
    if full:
        linked -= {'glGenLists', 'glIsList', 'glRenderMode', 'glAreTexturesResident'}
    else:
        linked.discard('glGetPointerv')
    extensions = [
        e
        for e in root.findall('extensions/extension')
        if full
        or e.attrib['name'].startswith(DEFAULT_PREFIXES)
        or 'swap_control' in e.attrib['name']
    ]
    features = versions + [e for e in extensions if not e.get('protect')]
    commands = {c.findtext('proto/name'): c for c in root.findall('commands/command')}
    enums = {
        e.attrib['name']: e.attrib['value']
        for e in root.findall('enums/enum')
        if e.get('api', 'gl') == 'gl'
    }
    if api == 'gl':
        enums.update(GL_TRUE='true', GL_FALSE='false')
    names = required(features, 'command')
    constants = required(features, 'enum')
    if api == 'gl' and full:
        names = set(commands)
        constants = set(enums)
    yield from (
        f'{name}: bool;'
        for name in sorted(e.attrib['name'] for e in versions + extensions)
    )
    yield ''
    for name in sorted(names):
        yield procedure(commands[name], api, linked)
    yield ''
    for name in sorted(constants):
        yield f'{name} :: {enums[name]};'


def generate(roots, full):
    lines = [
        '// Generated by generate.py from the Khronos XML registries (see provider.md).',
        '// Adapted to Jai. Registry copyright 2013-2026 The Khronos Group Inc.',
        '// SPDX-License-Identifier: Apache-2.0',
        '',
        'GL_Procedures :: struct {',
        '    gl_version_major: s32;',
        '    gl_version_minor: s32;',
        '',
    ]
    for name, ty in sorted(ALIASES.items()):
        if name == 'GLhandleARB':
            lines.append(
                f'    #if OS == .MACOS {{ {name} :: *void; }} else {{ {name} :: {ty}; }}'
            )
        else:
            lines.append(f'    {name} :: {ty};')
    for api, os in [('gl', None), ('glx', 'LINUX'), ('wgl', 'WINDOWS')]:
        lines.append('')
        if os:
            lines.append(f'    #if OS == .{os} {{')
        indent = '        ' if os else '    '
        lines.extend(
            indent + declaration if declaration else ''
            for declaration in declarations(roots[api], api, full)
        )
        if os:
            lines.append('    }')
    lines.append('}')
    return '\n'.join(lines) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('xml_directory', type=Path)
    args = parser.parse_args()
    roots = {}
    for api, digest in INPUTS.items():
        path = args.xml_directory / f'{api}.xml'
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != digest:
            parser.error(f'{path}: expected SHA-256 {digest}')
        roots[api] = ET.fromstring(data)  # ruff: ignore[suspicious-xml-element-tree-usage] - pinned Khronos registry
    for mode in ('core', 'all'):
        output = Path(__file__).with_name(f'gl_{mode}.jai')
        output.write_text(generate(roots, mode == 'all'), encoding='utf-8')


if __name__ == '__main__':
    main()
