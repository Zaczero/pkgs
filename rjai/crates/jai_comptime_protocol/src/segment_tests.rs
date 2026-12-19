//! Compiler segment modes are discrete indices; segment characteristics combine.

use super::{CompilerDataSegmentCharacteristics as Flags, CompilerDataSegmentIndex as Index};

#[test]
fn data_segment_selectors_preserve_the_reflected_widths_and_values() {
    assert_eq!(size_of::<Index>(), 2);
    assert_eq!(size_of::<Flags>(), 4);
    for (raw, mode) in [
        (0, Index::Writable),
        (1, Index::WritableNoReset),
        (2, Index::ReadOnly),
        (3, Index::Bss),
        (16, Index::UserSegment),
    ] {
        assert_eq!(Index::from_abi_value(raw), Some(mode));
        assert_eq!(mode.abi_value(), raw);
    }
    for gap in [-1, 4, 15, 17, 1 << 16] {
        assert_eq!(Index::from_abi_value(gap), None);
    }
    let writable = Flags::READ | Flags::WRITE;
    assert_eq!(Flags::from_abi_value(3), Some(writable));
    assert!(writable.contains(Flags::READ));
    assert!(!writable.contains(Flags::EXECUTE));
    assert_eq!((Flags::EXECUTE | Flags::ZEROED).abi_value(), 12);
    assert_eq!(Flags::from_abi_value(0), Some(Flags::default()));
    for unknown in [-1, 16, (1 << 32) + 1] {
        assert_eq!(Flags::from_abi_value(unknown), None);
    }
}
