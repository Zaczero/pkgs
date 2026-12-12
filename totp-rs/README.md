# totp-rs

Generate and verify time-based one-time passwords in Python, backed by Rust.
Supports [RFC 6238](https://datatracker.ietf.org/doc/html/rfc6238) with SHA-1,
SHA-256, or SHA-512. Python 3.11+.

## Installation

```sh
pip install totp-rs
```

If pip needs to build from source, install Rust nightly with
`rustup toolchain install nightly --profile minimal` and a native linker
(`build-essential` on Debian or Ubuntu), then retry the install. On x86-64,
both wheels and source builds target `x86-64-v2`.

## Usage

```py
from totp_rs import generate, verify

# Example secret; provision a unique random secret for each account.
secret = b'12345678901234567890'
code = generate(secret)
print(code)  # Changes with the current time.
valid = verify(secret, code, window=1)
```

Secrets may be raw bytes-like buffers (`bytes`, `bytearray`, `memoryview`, etc.)
or Base32 text. `window=1` accepts the previous, current, or next time step to
allow for clock drift. Choose the algorithm, number of digits, and step length
to match the authenticator.

Verification compares code bytes in constant time, but validation and the drift
search can return early. The library does not store replay state or rate-limit
attempts; enforce those in your application.

<a id="inputs-and-errors"></a>
<a id="mutually-exclusive-time-inputs"></a>

## Explicit timestamps

Pass either `time` for a fixed Unix timestamp or `counter` for a precomputed
time-step count. This example reproduces the RFC's SHA-1 test vector:

```py
from totp_rs import generate

code = generate(b'12345678901234567890', digits=8, time=59)
print(code)  # 94287082
```

Timestamps must be finite and fit signed 64-bit whole seconds after flooring;
negative timestamps are supported. Use `counter(time, ...)` to derive a counter
with a positive step length. When you pass an explicit `counter` to `generate`
or `verify`, the step length and origin are ignored.

## Benchmarks

**9–69× faster than [PyOTP](https://github.com/pyauth/pyotp)** at
generating and verifying six-digit codes with SHA-1, SHA-256, and SHA-512, by
median time.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/results-dark.svg">
  <img src="benchmarks/results.svg" alt="Median time for four TOTP generation and verification operations with SHA-1, SHA-256, and SHA-512. Error bars show 95% bootstrap intervals across worker-process means.">
</picture>

<details>
<summary>Median timings table</summary>

| Algorithm / implementation | Generate current code | Verify current | Verify previous step | Reject incorrect |
| --- | ---: | ---: | ---: | ---: |
| SHA-1 · totp-rs 3.0.0 | 317 ns | 313 ns | 428 ns | 517 ns |
| SHA-1 · PyOTP 2.10.0 | 10.5 µs | 21.6 µs | 10.8 µs | 32.3 µs |
| SHA-256 · totp-rs 3.0.0 | 357 ns | 360 ns | 435 ns | 526 ns |
| SHA-256 · PyOTP 2.10.0 | 10.3 µs | 21.3 µs | 11.2 µs | 32.6 µs |
| SHA-512 · totp-rs 3.0.0 | 999 ns | 953 ns | 1.32 µs | 1.67 µs |
| SHA-512 · PyOTP 2.10.0 | 11.3 µs | 24 µs | 11.9 µs | 34.4 µs |

</details>

Median time per call on CPython 3.15.1 and a shared Ryzen 9 5950X workstation
running Linux 7.3.6. Both use the same Base32 secret, timestamp, 30-second
period, and ±1 window.

[Full results](benchmarks/results.md) · Raw [PyPerf](https://pyperf.readthedocs.io/) results:
[totp-rs](benchmarks/totp-rs.json), [PyOTP](benchmarks/pyotp.json) ·
[Benchmark source](benchmark.py)

## API reference and support

See the [`counter`, `generate`, and `verify` reference](https://github.com/Zaczero/pkgs/blob/main/totp-rs/python/totp_rs/_lib.pyi)
for parameters, defaults, and errors.

[Issues and questions](https://github.com/Zaczero/pkgs/issues) ·
[Private security reports](https://github.com/Zaczero/pkgs/security/advisories/new) ·
[Premium support](https://monicz.dev/#get-in-touch)
