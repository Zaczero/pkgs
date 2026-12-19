"""Executable FreeType generation controls using configured provider inputs.

Set the JAI_FREETYPE_* variables to the generator, paired headers/archive and
its required child environment. Imports use only unittest and the standard
library; native work starts in the test processes.
"""

import json
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


class FreeTypeGeneration(unittest.TestCase):
    def setUp(self):
        self.generate = Path(os.environ['JAI_FREETYPE_GENERATE']).resolve(strict=True)
        self.include = Path(os.environ['JAI_FREETYPE_INCLUDE']).resolve(strict=True)
        self.archive = Path(os.environ['JAI_FREETYPE_ARCHIVE_DIR']).resolve(strict=True)
        self.environment = json.loads(os.environ['JAI_FREETYPE_CHILD_ENV'])
        self.scratch = tempfile.TemporaryDirectory(prefix='freetype-generation-')
        self.addCleanup(self.scratch.cleanup)
        self.recipe = Path(self.scratch.name) / 'freetype'
        source = Path(__file__).resolve().parents[1]
        shutil.copytree(
            source,
            self.recipe,
            ignore=shutil.ignore_patterns('linux_x64.jai', '__pycache__'),
        )
        self.output = self.recipe / 'linux_x64.jai'

    def run_generator(self):
        result = subprocess.run(
            [
                str(self.generate),
                str(self.include),
                str(self.archive),
                str(self.recipe),
                str(self.output),
            ],
            cwd=self.scratch.name,
            env=self.environment,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        return result, result.stdout + result.stderr

    def insert_override(self, source):
        file = self.recipe / 'carriers.h'
        text = file.read_text().replace(
            '#include "headers.h"', '#include "headers.h"\n' + source
        )
        file.write_text(text)

    def test_missing_value_carrier_rejects_without_replacing_output(self):
        names = re.findall(
            r'JAI_FT_CONSTANT\((\w+)\)', (self.recipe / 'constants.def').read_text()
        )
        # Keep every request and type witness; omit exactly one value carrier.
        declarations = []
        for index, name in enumerate(names):
            declarations.append(f'typedef __typeof__({name}) Jai_FT_Type_{name};')
            if index:
                declarations.append(
                    f'enum Jai_FT_Constant_{name} {{ Jai_FT_Value_{name} = ({name}) }};'
                )
        carrier = self.recipe / 'carriers.h'
        carrier.write_text('#include "headers.h"\n' + '\n'.join(declarations))
        self.output.write_text('previous output\n')
        result, report = self.run_generator()
        self.assertNotEqual(result.returncode, 0, report)
        self.assertIn('missing value or type carrier for FT_LOAD_TARGET_NORMAL', report)
        self.assertEqual(self.output.read_text(), 'previous output\n')

    def test_unknown_upstream_expression_fails_instead_of_reducing_closure(self):
        self.insert_override(
            '#undef FT_LOAD_TARGET_NORMAL\n'
            '#define FT_LOAD_TARGET_NORMAL Jai_FT_Missing_Upstream_Expression\n'
        )
        result, report = self.run_generator()
        self.assertNotEqual(result.returncode, 0, report)
        self.assertIn('Jai_FT_Missing_Upstream_Expression', report)
        self.assertFalse(self.output.exists())

    def test_changed_upstream_expressions_change_published_values(self):
        self.insert_override(
            '#undef FT_LOAD_TARGET_LIGHT\n'
            '#define FT_LOAD_TARGET_LIGHT FT_LOAD_TARGET_(FT_RENDER_MODE_MONO)\n'
            '#undef FT_PARAM_TAG_RANDOM_SEED\n'
            "#define FT_PARAM_TAG_RANDOM_SEED FT_MAKE_TAG('t', 'e', 's', 't')\n"
        )
        result, report = self.run_generator()
        self.assertEqual(result.returncode, 0, report)
        output = self.output.read_text()
        self.assertRegex(
            output,
            r'(?m)^FT_LOAD_TARGET_LIGHT :: cast\(FT_Int32\) cast\(s32\) 131072;$',
        )
        self.assertRegex(
            output,
            r'(?m)^FT_PARAM_TAG_RANDOM_SEED :: cast\(FT_Tag\) cast\(s32\) 1952805748;$',
        )

    def test_full_width_constants_and_private_carrier_absence(self):
        result, report = self.run_generator()
        self.assertEqual(result.returncode, 0, report)
        output = self.output.read_text()
        self.assertRegex(
            output,
            r'(?m)^FT_LONG_MIN :: cast\(s64\) cast\(s64\) \(-9223372036854775807 - 1\);$',
        )
        self.assertRegex(
            output,
            r'(?m)^FT_ULLONG_MAX :: cast\(u64\) cast\(u64\) 0xffffffffffffffff;$',
        )
        self.assertNotRegex(output, r'\bJai_FT_(?:Constant|Type|Value)_')
        for name in [
            'FT_Outline_MoveTo_Func',
            'FT_Raster_Render_Func',
            'ft_render_mode_normal',
            'ft_glyph_bbox_pixels',
        ]:
            self.assertRegex(output, rf'\b{name}\s*::')

    def test_recipe_graph_and_temporary_allocations_rewind_on_success_and_failure(self):
        allocation_control = Path(
            os.environ['JAI_FREETYPE_ALLOCATION_CONTROL']
        ).resolve(strict=True)
        bad_recipe = Path(self.scratch.name) / 'freetype-bad-width'
        shutil.copytree(
            self.recipe,
            bad_recipe,
            ignore=shutil.ignore_patterns('linux_x64.jai', '__pycache__'),
        )
        bad_carriers = bad_recipe / 'carriers.h'
        bad_carriers.write_text(
            bad_carriers.read_text().replace(
                '#include "headers.h"',
                '#include "headers.h"\n'
                '#undef FT_LOAD_TARGET_NORMAL\n'
                '#define FT_LOAD_TARGET_NORMAL ((FT_Long) FT_LOAD_TARGET_(FT_RENDER_MODE_NORMAL))',
            )
        )
        failure_output = Path(self.scratch.name) / 'failed-output.jai'
        result = subprocess.run(
            [
                str(allocation_control),
                str(self.include),
                str(self.archive),
                str(self.recipe),
                str(bad_recipe),
                str(self.output),
                str(failure_output),
            ],
            cwd=self.scratch.name,
            env=self.environment,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        report = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, report)
        self.assertIn(
            'load target FT_LOAD_TARGET_NORMAL no longer has the adopted FT_Int32 type',
            report,
        )


if __name__ == '__main__':
    unittest.main()
