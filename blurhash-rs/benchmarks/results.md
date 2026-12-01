# BlurHash image benchmarks

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit) · Pillow 13.0.0 · NumPy 2.5.4

Median time per image; lower is faster.

## Encode Pillow images

| Workload | blurhash-rs 3.0.0 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 4.31 µs | 5.32 ms | 516 µs |
| 64 x 64 square · RGB · 4 x 3 components | 8.33 µs | 19.7 ms | 2.08 ms |
| 128 x 128 square · RGB · 4 x 3 components | 26 µs | 76.7 ms | 8.44 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 8.78 µs | 25.6 ms | 2.55 ms |
| 54 x 96 portrait · RGB · 3 x 4 components | 10.2 µs | 29 ms | 2.69 ms |
| 32 x 32 square · RGB · 1 x 1 component | 4.54 µs | 1.64 ms | 171 µs |
| 32 x 32 square · RGB · 9 x 9 components | 6.99 µs | 33.4 ms | 2.68 ms |
| 64 x 32 landscape · RGBA input · 4 x 3 components | 9.06 µs | 12.2 ms | 1.02 ms |
| 32 x 32 square · grayscale input · 4 x 3 components | 7.09 µs | 6.04 ms | 513 µs |

## Decode RGB Pillow images

| Workload | blurhash-rs 3.0.0 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 11 µs | 6.01 ms | 173 µs |
| 64 x 64 square · RGB · 4 x 3 components | 31.6 µs | 22.5 ms | 794 µs |
| 128 x 128 square · RGB · 4 x 3 components | 114 µs | 98.5 ms | 2.73 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 39.6 µs | 27.1 ms | 773 µs |
| 54 x 96 portrait · RGB · 3 x 4 components | 42.5 µs | 30.2 ms | 814 µs |
| 32 x 32 square · RGB · 1 x 1 component | 5.44 µs | 1.38 ms | 53.6 µs |
| 32 x 32 square · RGB · 9 x 9 components | 14.2 µs | 30.2 ms | 826 µs |
