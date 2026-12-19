use super::*;

#[test]
fn inline_asm_byte_ranges_normalize_union_difference_and_extent() {
    let ranges = InlineAsmByteRanges::from_range(0..2)
        .union(&InlineAsmByteRanges::from_range(2..5))
        .union(&InlineAsmByteRanges::from_range(7..9));
    assert_eq!(ranges.ranges(), [0..5, 7..9]);
    assert_eq!(
        ranges
            .subtract(&InlineAsmByteRanges::from_range(1..8))
            .ranges(),
        [0..1, 8..9]
    );
    assert_eq!(ranges.intersect_prefix(8).ranges(), [0..5, 7..8]);
}
