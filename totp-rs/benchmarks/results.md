# TOTP generation and verification

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit)

Fixed timestamp · Six digits · 30-second period · verification window ±1.
Median time per call; lower is faster.

## Code generation and verification

| Workload | totp-rs 2.0.1 | pyotp 2.10.0 |
| --- | ---: | ---: |
| Generate current code · SHA-1 | 356 ns | 11.2 µs |
| Verify current code · SHA-1 | 345 ns | 23.9 µs |
| Verify previous-step code · SHA-1 | 435 ns | 12 µs |
| Reject incorrect code · SHA-1 | 518 ns | 34.5 µs |
| Generate current code · SHA-256 | 399 ns | 11.3 µs |
| Verify current code · SHA-256 | 395 ns | 23.3 µs |
| Verify previous-step code · SHA-256 | 482 ns | 12 µs |
| Reject incorrect code · SHA-256 | 578 ns | 40.1 µs |
| Generate current code · SHA-512 | 1.83 µs | 13 µs |
| Verify current code · SHA-512 | 1.78 µs | 26.8 µs |
| Verify previous-step code · SHA-512 | 2.5 µs | 13.3 µs |
| Reject incorrect code · SHA-512 | 3.13 µs | 38.4 µs |

## Raw-key and time-counter calls · totp-rs 2.0.1

| Workload | Median time per call |
| --- | ---: |
| Generate from raw key · SHA-1 | 296 ns |
| Generate from time counter · SHA-1 | 266 ns |
| Generate from raw key · SHA-256 | 310 ns |
| Generate from time counter · SHA-256 | 284 ns |
| Generate from raw key · SHA-512 | 1.59 µs |
| Generate from time counter · SHA-512 | 1.55 µs |
| Extract time counter | 65.3 ns |
