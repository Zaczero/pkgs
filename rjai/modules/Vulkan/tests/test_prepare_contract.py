"""Pure-Python controls for Vulkan C declarators and Jai member metadata."""

import unittest

import prepare_contract as contract


class CDeclaratorTests(unittest.TestCase):
    def test_linux_signed_char_pointer(self):
        self.assertEqual(contract.c_declaration('const char *name'), ('name', '*s8'))

    def test_float_aliases_have_the_same_shape(self):
        self.assertEqual(
            contract.normalized_shape('value', '[4] float', {}),
            contract.normalized_shape('value', '[4] float32', {}),
        )

    def test_record_arrays_keep_all_dimensions(self):
        self.assertEqual(
            contract.c_declaration('float values[4]'),
            ('values', '[4] float32'),
        )

    def test_parameter_arrays_decay_only_the_outer_dimension(self):
        self.assertEqual(
            contract.c_declaration('const float blendConstants[4]', argument=True),
            ('blendConstants', '*float32'),
        )
        self.assertEqual(
            contract.c_declaration('const float matrix[2][3]', argument=True),
            ('matrix', '*[3] float32'),
        )
        self.assertEqual(
            contract.c_declaration('uint8_t *p[4]', argument=True),
            ('p', '**u8'),
        )


class JaiMemberDefaultTests(unittest.TestCase):
    def test_member_types_and_nonzero_s_type_defaults_are_independent(self):
        source = """
VkStructureType :: enum u32 {
    TAG_A :: 17;
    TAG_B :: 29;
}
Record :: struct {
    sType: VkStructureType = .TAG_A;
    pNext: *void;
    flags: u32 = 7;
}
"""
        body = contract.jai_declaration_block(source, 'Record', 'struct')
        self.assertEqual(
            contract.jai_struct_members(body),
            [('sType', 'VkStructureType'), ('pNext', '*void'), ('flags', 'u32')],
        )
        contract.require_s_type_default(body, 'TAG_A')
        qualified = body.replace('.TAG_A', 'VkStructureType.TAG_A')
        contract.require_s_type_default(qualified, 'TAG_A')
        with self.assertRaisesRegex(ValueError, r'sType default must be \.TAG_A'):
            contract.require_s_type_default(
                body.replace('.TAG_A', 'Other.TAG_A'), 'TAG_A'
            )

        with self.assertRaisesRegex(ValueError, r'sType default must be \.TAG_B'):
            contract.require_s_type_default(body, 'TAG_B')

        without_default = body.replace(' = .TAG_A', '')
        with self.assertRaisesRegex(ValueError, r'sType default must be \.TAG_A'):
            contract.require_s_type_default(without_default, 'TAG_A')


if __name__ == '__main__':
    unittest.main()
