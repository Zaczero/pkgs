# TOTP generation and verification

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit)

Fixed timestamp · Six digits · 30-second period · verification window ±1.
Median time per call; lower is faster.

## Code generation and verification

| Workload | totp-rs 2.0.1 | pyotp 2.10.0 |
| --- | ---: | ---: |
| Generate current code · SHA-1 | 416 ns | 11.3 µs |
| Verify current code · SHA-1 | 419 ns | 23.1 µs |
| Verify previous-step code · SHA-1 | 505 ns | 11.4 µs |
| Reject incorrect code · SHA-1 | 597 ns | 34 µs |
| Generate current code · SHA-256 | 462 ns | 11.1 µs |
| Verify current code · SHA-256 | 470 ns | 23.2 µs |
| Verify previous-step code · SHA-256 | 567 ns | 11.8 µs |
| Reject incorrect code · SHA-256 | 663 ns | 34.7 µs |
| Generate current code · SHA-512 | 1.86 µs | 12.1 µs |
| Verify current code · SHA-512 | 1.86 µs | 24.9 µs |
| Verify previous-step code · SHA-512 | 2.53 µs | 12.7 µs |
| Reject incorrect code · SHA-512 | 3.42 µs | 37 µs |

## Raw-key and time-counter calls · totp-rs 2.0.1

| Workload | Median time per call |
| --- | ---: |
| Generate from raw key · SHA-1 | 341 ns |
| Generate from time counter · SHA-1 | 260 ns |
| Generate from raw key · SHA-256 | 372 ns |
| Generate from time counter · SHA-256 | 299 ns |
| Generate from raw key · SHA-512 | 1.7 µs |
| Generate from time counter · SHA-512 | 1.65 µs |
| Extract time counter | 67.3 ns |
