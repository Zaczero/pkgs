# BlurHash image benchmarks

AMD Ryzen 9 5950X 16-Core Processor · CPython 3.15.1 (64-bit) · Pillow 13.0.0 · NumPy 2.5.4

Median time per image; lower is faster.

## Encode Pillow images

| Workload | blurhash-rs 2.0.1 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 4.61 µs | 5.59 ms | 719 µs |
| 64 x 64 square · RGB · 4 x 3 components | 8.16 µs | 21.3 ms | 2.64 ms |
| 128 x 128 square · RGB · 4 x 3 components | 24.1 µs | 85.3 ms | 10.8 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 9.66 µs | 33 ms | 2.9 ms |
| 54 x 96 portrait · RGB · 3 x 4 components | 10 µs | 34.4 ms | 2.73 ms |
| 32 x 32 square · RGB · 1 x 1 component | 4.44 µs | 1.73 ms | 246 µs |
| 32 x 32 square · RGB · 9 x 9 components | 7.03 µs | 36 ms | 4.41 ms |
| 64 x 32 landscape · RGBA input · 4 x 3 components | 9.66 µs | 11.9 ms | 1.51 ms |
| 32 x 32 square · grayscale input · 4 x 3 components | 7.43 µs | 6.81 ms | 862 µs |

## Decode RGB Pillow images

| Workload | blurhash-rs 2.0.1 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| 32 x 32 square · RGB · 4 x 3 components | 13.4 µs | 6.49 ms | 193 µs |
| 64 x 64 square · RGB · 4 x 3 components | 34.4 µs | 21 ms | 895 µs |
| 128 x 128 square · RGB · 4 x 3 components | 127 µs | 109 ms | 3.65 ms |
| 96 x 54 landscape · RGB · 4 x 3 components | 43.8 µs | 32.4 ms | 1.13 ms |
| 54 x 96 portrait · RGB · 3 x 4 components | 45.2 µs | 30.9 ms | 1.01 ms |
| 32 x 32 square · RGB · 1 x 1 component | 5.78 µs | 1.38 ms | 62.4 µs |
| 32 x 32 square · RGB · 9 x 9 components | 15.4 µs | 36.1 ms | 995 µs |
