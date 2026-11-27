# BlurHash image benchmarks

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit) · Pillow 13.0.0 · NumPy 2.5.4

Median time per image; lower is faster.

## Encode Pillow images

| Workload | blurhash-rs 2.0.1 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 4.47 µs | 5.29 ms | 559 µs |
| 64 x 64 square · RGB · 4 x 3 components | 9.59 µs | 21.7 ms | 2.16 ms |
| 128 x 128 square · RGB · 4 x 3 components | 39 µs | 81.3 ms | 7.95 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 14.4 µs | 24.8 ms | 2.54 ms |
| 54 x 96 portrait · RGB · 3 x 4 components | 11.9 µs | 24.6 ms | 2.61 ms |
| 32 x 32 square · RGB · 1 x 1 component | 5.03 µs | 1.3 ms | 181 µs |
| 32 x 32 square · RGB · 9 x 9 components | 8.35 µs | 28.9 ms | 2.76 ms |
| 64 x 32 landscape · RGBA input · 4 x 3 components | 10.6 µs | 11.1 ms | 1.02 ms |
| 32 x 32 square · grayscale input · 4 x 3 components | 7.99 µs | 4.92 ms | 547 µs |

## Decode RGB Pillow images

| Workload | blurhash-rs 2.0.1 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 13.3 µs | 4.84 ms | 172 µs |
| 64 x 64 square · RGB · 4 x 3 components | 34.1 µs | 26.4 ms | 652 µs |
| 128 x 128 square · RGB · 4 x 3 components | 120 µs | 81.7 ms | 2.51 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 42 µs | 25.4 ms | 1.1 ms |
| 54 x 96 portrait · RGB · 3 x 4 components | 40.7 µs | 36.7 ms | 985 µs |
| 32 x 32 square · RGB · 1 x 1 component | 5 µs | 1.2 ms | 59.3 µs |
| 32 x 32 square · RGB · 9 x 9 components | 14.8 µs | 33.4 ms | 1.13 ms |
