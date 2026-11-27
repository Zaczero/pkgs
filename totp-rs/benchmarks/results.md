# TOTP generation and verification

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit)

Fixed timestamp · Six digits · 30-second period · verification window ±1.
Median time per call; lower is faster.

## Code generation and verification

| Workload | totp-rs 2.0.1 | pyotp 2.10.0 |
| --- | ---: | ---: |
| Generate current code · SHA-1 | 356 ns | 11.1 µs |
| Verify current code · SHA-1 | 334 ns | 25.1 µs |
| Verify previous-step code · SHA-1 | 424 ns | 12.1 µs |
| Reject incorrect code · SHA-1 | 503 ns | 36.2 µs |
| Generate current code · SHA-256 | 440 ns | 13 µs |
| Verify current code · SHA-256 | 383 ns | 27.8 µs |
| Verify previous-step code · SHA-256 | 484 ns | 12.3 µs |
| Reject incorrect code · SHA-256 | 557 ns | 33.8 µs |
| Generate current code · SHA-512 | 1.75 µs | 11.9 µs |
| Verify current code · SHA-512 | 1.71 µs | 25.5 µs |
| Verify previous-step code · SHA-512 | 2.45 µs | 12.8 µs |
| Reject incorrect code · SHA-512 | 3.16 µs | 36.2 µs |

## Raw-key and time-counter calls · totp-rs 2.0.1

| Workload | Median time per call |
| --- | ---: |
| Generate from raw key · SHA-1 | 313 ns |
| Generate from time counter · SHA-1 | 294 ns |
| Generate from raw key · SHA-256 | 337 ns |
| Generate from time counter · SHA-256 | 300 ns |
| Generate from raw key · SHA-512 | 1.62 µs |
| Generate from time counter · SHA-512 | 1.64 µs |
| Extract time counter | 64.5 ns |
