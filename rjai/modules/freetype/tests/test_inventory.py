"""Header-closure controls independent of generator execution."""

import tempfile
import unittest
from pathlib import Path

from inventory import inventory


class HeaderClosure(unittest.TestCase):
    def test_adopted_closure_retains_records_callbacks_and_exports(self):
        result = inventory()
        headers = result['source_headers']
        self.assertEqual(
            set(headers),
            {
                'ft2build.h',
                'freetype/config/ftconfig.h',
                'freetype/config/ftheader.h',
                'freetype/config/ftoption.h',
                'freetype/config/ftstdlib.h',
                'freetype/config/integer-types.h',
                'freetype/config/mac-support.h',
                'freetype/config/public-macros.h',
                'freetype/freetype.h',
                'freetype/ftbitmap.h',
                'freetype/ftcolor.h',
                'freetype/fterrdef.h',
                'freetype/fterrors.h',
                'freetype/ftglyph.h',
                'freetype/ftimage.h',
                'freetype/ftlcdfil.h',
                'freetype/ftmm.h',
                'freetype/ftmodapi.h',
                'freetype/ftmoderr.h',
                'freetype/ftoutln.h',
                'freetype/ftparams.h',
                'freetype/ftsystem.h',
                'freetype/fttypes.h',
                'freetype/tttables.h',
            },
        )
        self.assertIn('freetype/config/integer-types.h', headers)
        self.assertIn('freetype/ftimage.h', headers)
        self.assertIn('freetype/ftparams.h', headers)
        self.assertTrue(
            any(
                'FT_Outline_MoveToFunc' in row
                for row in headers['freetype/ftimage.h']['typedefs']
            )
        )
        self.assertTrue(
            any(
                'FT_Init_FreeType' in row
                for row in headers['freetype/freetype.h']['exports']
            )
        )
        self.assertTrue(
            any(
                'FT_PaintScale' in row
                for row in headers['freetype/ftcolor.h']['aggregate_bodies']
            )
        )

    def test_local_quoted_dependencies_and_missing_provider_headers(self):
        with tempfile.TemporaryDirectory(prefix='freetype-closure-') as directory:
            root = Path(directory)
            recipe = root / 'recipe'
            include = root / 'include'
            recipe.mkdir()
            (include / 'freetype').mkdir(parents=True)
            (recipe / 'headers.h').write_text('#include <freetype/root.h>\n')
            (recipe / 'constants.def').write_text('JAI_FT_CONSTANT(TEST)\n')
            (include / 'freetype/root.h').write_text('#include "child.h"\n')
            child = include / 'freetype/child.h'
            child.write_text('typedef int Child;\n')
            result = inventory(recipe, include)
            self.assertEqual(
                result['source_headers']['freetype/root.h']['includes'],
                ['freetype/child.h'],
            )
            child.unlink()
            (include / 'freetype/root.h').write_text('#include <freetype/child.h>\n')
            with self.assertRaisesRegex(
                ValueError, 'missing provider header freetype/child.h'
            ):
                inventory(recipe, include)
            (include / 'freetype/root.h').write_text('#include UNKNOWN_CONFIG_HEADER\n')
            with self.assertRaisesRegex(
                ValueError, 'unresolved include expression UNKNOWN_CONFIG_HEADER'
            ):
                inventory(recipe, include)


if __name__ == '__main__':
    unittest.main()
