bits32 :: (x: float32) -> u32 { return (cast(*u32) *x).*; }
bits64 :: (x: float64) -> u64 { return (cast(*u64) *x).*; }
from_bits32 :: (x: u32) -> float32 { return (cast(*float32) *x).*; }
from_bits64 :: (x: u64) -> float64 { return (cast(*float64) *x).*; }
