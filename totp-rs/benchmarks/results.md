# TOTP generation and verification

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit)

Fixed timestamp · Six digits · 30-second period · verification window ±1.
Median time per call; lower is faster.

## Code generation and verification

| Workload | totp-rs 3.0.0 | pyotp 2.10.0 |
| --- | ---: | ---: |
| Generate current code · SHA-1 | 317 ns | 10.5 µs |
| Verify current code · SHA-1 | 313 ns | 21.6 µs |
| Verify previous-step code · SHA-1 | 428 ns | 10.8 µs |
| Reject incorrect code · SHA-1 | 517 ns | 32.3 µs |
| Generate current code · SHA-256 | 357 ns | 10.3 µs |
| Verify current code · SHA-256 | 360 ns | 21.3 µs |
| Verify previous-step code · SHA-256 | 435 ns | 11.2 µs |
| Reject incorrect code · SHA-256 | 526 ns | 32.6 µs |
| Generate current code · SHA-512 | 999 ns | 11.3 µs |
| Verify current code · SHA-512 | 953 ns | 24 µs |
| Verify previous-step code · SHA-512 | 1.32 µs | 11.9 µs |
| Reject incorrect code · SHA-512 | 1.67 µs | 34.4 µs |

## Raw-key and time-counter calls · totp-rs 3.0.0

| Workload | Median time per call |
| --- | ---: |
| Generate from raw key · SHA-1 | 288 ns |
| Generate from time counter · SHA-1 | 239 ns |
| Generate from raw key · SHA-256 | 293 ns |
| Generate from time counter · SHA-256 | 259 ns |
| Generate from raw key · SHA-512 | 876 ns |
| Generate from time counter · SHA-512 | 840 ns |
| Extract time counter | 61.4 ns |
