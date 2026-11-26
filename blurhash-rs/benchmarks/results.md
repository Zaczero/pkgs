# BlurHash image benchmarks

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit) · Pillow 13.0.0 · NumPy 2.5.4

Median time per image; lower is faster.

## Encode Pillow images

| Workload | blurhash-rs 2.0.1 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 4.83 µs | 5.16 ms | 519 µs |
| 64 x 64 square · RGB · 4 x 3 components | 9.02 µs | 20.1 ms | 2.03 ms |
| 128 x 128 square · RGB · 4 x 3 components | 26.9 µs | 81.5 ms | 8.15 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 10.3 µs | 25 ms | 2.64 ms |
| 54 x 96 portrait · RGB · 3 x 4 components | 10.3 µs | 25.4 ms | 2.61 ms |
| 32 x 32 square · RGB · 1 x 1 component | 4.06 µs | 1.3 ms | 164 µs |
| 32 x 32 square · RGB · 9 x 9 components | 6.25 µs | 30.8 ms | 2.75 ms |
| 64 x 32 landscape · RGBA input · 4 x 3 components | 9.15 µs | 10.4 ms | 1.01 ms |
| 32 x 32 square · grayscale input · 4 x 3 components | 6.67 µs | 5.12 ms | 524 µs |

## Decode RGB Pillow images

| Workload | blurhash-rs 2.0.1 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 11 µs | 5.31 ms | 150 µs |
| 64 x 64 square · RGB · 4 x 3 components | 32.6 µs | 21 ms | 586 µs |
| 128 x 128 square · RGB · 4 x 3 components | 119 µs | 83.1 ms | 2.32 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 39.6 µs | 26.7 ms | 742 µs |
| 54 x 96 portrait · RGB · 3 x 4 components | 40.4 µs | 27.1 ms | 739 µs |
| 32 x 32 square · RGB · 1 x 1 component | 4.39 µs | 1.23 ms | 43 µs |
| 32 x 32 square · RGB · 9 x 9 components | 13.3 µs | 29.4 ms | 858 µs |
