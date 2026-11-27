# BlurHash image benchmarks

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit) · Pillow 13.0.0 · NumPy 2.5.4

Median time per image; lower is faster.

## Encode Pillow images

| Workload | blurhash-rs 2.0.1 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 4.13 µs | 5.02 ms | 503 µs |
| 64 x 64 square · RGB · 4 x 3 components | 7.87 µs | 19.8 ms | 1.98 ms |
| 128 x 128 square · RGB · 4 x 3 components | 23.3 µs | 80 ms | 8.03 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 9.27 µs | 24.9 ms | 2.49 ms |
| 54 x 96 portrait · RGB · 3 x 4 components | 9.74 µs | 24.8 ms | 2.49 ms |
| 32 x 32 square · RGB · 1 x 1 component | 4.14 µs | 1.3 ms | 160 µs |
| 32 x 32 square · RGB · 9 x 9 components | 6.39 µs | 29.2 ms | 2.71 ms |
| 64 x 32 landscape · RGBA input · 4 x 3 components | 8.95 µs | 10.2 ms | 1.01 ms |
| 32 x 32 square · grayscale input · 4 x 3 components | 6.46 µs | 5.1 ms | 526 µs |

## Decode RGB Pillow images

| Workload | blurhash-rs 2.0.1 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 10.9 µs | 5.19 ms | 150 µs |
| 64 x 64 square · RGB · 4 x 3 components | 31.3 µs | 20.5 ms | 586 µs |
| 128 x 128 square · RGB · 4 x 3 components | 111 µs | 81.6 ms | 2.31 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 37.7 µs | 26.5 ms | 733 µs |
| 54 x 96 portrait · RGB · 3 x 4 components | 38.2 µs | 26.6 ms | 725 µs |
| 32 x 32 square · RGB · 1 x 1 component | 4.26 µs | 1.27 ms | 44.2 µs |
| 32 x 32 square · RGB · 9 x 9 components | 12.8 µs | 30.5 ms | 856 µs |
