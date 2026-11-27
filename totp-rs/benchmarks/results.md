# TOTP generation and verification

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit)

Fixed timestamp · Six digits · 30-second period · verification window ±1.
Median time per call; lower is faster.

## Code generation and verification

| Workload | totp-rs 2.0.1 | pyotp 2.10.0 |
| --- | ---: | ---: |
| Generate current code · SHA-1 | 325 ns | 11 µs |
| Verify current code · SHA-1 | 337 ns | 22.6 µs |
| Verify previous-step code · SHA-1 | 419 ns | 11.6 µs |
| Reject incorrect code · SHA-1 | 507 ns | 34.5 µs |
| Generate current code · SHA-256 | 369 ns | 10.8 µs |
| Verify current code · SHA-256 | 375 ns | 23 µs |
| Verify previous-step code · SHA-256 | 466 ns | 11.4 µs |
| Reject incorrect code · SHA-256 | 545 ns | 33.3 µs |
| Generate current code · SHA-512 | 1.65 µs | 11.8 µs |
| Verify current code · SHA-512 | 1.65 µs | 24.1 µs |
| Verify previous-step code · SHA-512 | 2.33 µs | 12.2 µs |
| Reject incorrect code · SHA-512 | 3.02 µs | 36.1 µs |

## Raw-key and time-counter calls · totp-rs 2.0.1

| Workload | Median time per call |
| --- | ---: |
| Generate from raw key · SHA-1 | 270 ns |
| Generate from time counter · SHA-1 | 249 ns |
| Generate from raw key · SHA-256 | 290 ns |
| Generate from time counter · SHA-256 | 274 ns |
| Generate from raw key · SHA-512 | 1.54 µs |
| Generate from time counter · SHA-512 | 1.5 µs |
| Extract time counter | 63.8 ns |
