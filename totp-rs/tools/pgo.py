"""Train TOTP generation, login verification, and clock-drift handling."""

from __future__ import annotations

import base64
import hmac
import random
import sys
from pathlib import Path

import pgo_process

GENERATE_FLAGS = ()
PACKAGE = Path(__file__).resolve().parents[1]
OPERATIONS = 104_400
stage_generator = pgo_process.stage_generator
verify_runtime = pgo_process.verify_runtime
known_profile_diagnostic = pgo_process.known_profile_diagnostic


def collect(output: Path) -> Path:
    from totp_rs import _lib

    return pgo_process.collect(
        output,
        Path(__file__),
        Path(_lib.__file__),
        units=OPERATIONS,
        functions=['totp_generate', 'totp_verify', 'verify_with_mac', 'Secret6decode'],
    )


def test(output: Path) -> None:
    pgo_process.run_tests(output, PACKAGE)


def train() -> None:
    from totp_rs import _lib, totp_generate, totp_time_window, totp_verify

    rng = random.Random(820175)
    units = 0
    # Practical deployment weights: SHA-1 20B 6-digit is the everyday default;
    # SHA-256 32B and SHA-512 64B (plus occasional 8-digit and oversized keys)
    # stay warm without over-weighting faulty or pathological inputs.
    profiles = (
        ('sha1', 20, 6, 800),
        ('sha1', 20, 8, 140),
        ('sha1', 128, 6, 40),
        ('sha256', 32, 6, 340),
        ('sha256', 32, 8, 80),
        ('sha256', 128, 6, 30),
        ('sha512', 64, 6, 230),
        ('sha512', 64, 8, 60),
        ('sha512', 160, 6, 20),
    )
    for algorithm, size, digits, iterations in profiles:
        raw = rng.randbytes(size)
        encoded = base64.b32encode(raw).decode()
        formatted = ' '.join(
            encoded[index : index + 8].lower()
            for index in range(0, len(encoded), 8)
        )
        for secret in (encoded, raw, formatted):
            counter = rng.randrange(1_000_000, 2_000_000)
            codes = []
            for offset in (-1, 0, 1):
                digest = hmac.digest(
                    raw, (counter + offset).to_bytes(8, 'big'), algorithm
                )
                start = digest[-1] & 15
                value = int.from_bytes(digest[start : start + 4], 'big')
                codes.append(f'{(value & 0x7FFFFFFF) % 10**digits:0{digits}}')
            wrong = '0' * digits
            while wrong in codes:
                wrong = f'{int(wrong) + 1:0{digits}}'
            # 17 verify calls per cycle: 12 current-window valid str (71%),
            # 3 clock-drift ±1 valid str (18%), 1 valid int (6%), 1 wrong
            # well-formed code (6%). Zero malformed-input faulty states.
            verify_mix = (
                *((codes[1], True),) * 12,
                (codes[0], True),
                (codes[2], True),
                (codes[0], True),
                (int(codes[1]), True),
                (wrong, False),
            )
            for _ in range(iterations):
                if totp_time_window(counter * 30) != counter:
                    raise RuntimeError('TOTP training counter conversion failed')
                if (
                    len(totp_generate(secret, digits=digits, algorithm=algorithm))
                    != digits
                ):
                    raise RuntimeError('TOTP training clock generation failed')
                if (
                    totp_generate(
                        secret,
                        digits=digits,
                        algorithm=algorithm,
                        time_window=counter,
                    )
                    != codes[1]
                ):
                    raise RuntimeError('TOTP training generation failed')
                for code, accepted in verify_mix:
                    if (
                        totp_verify(
                            secret,
                            code,
                            digits=digits,
                            algorithm=algorithm,
                            time=counter * 30,
                            window=1,
                        )
                        != accepted
                    ):
                        raise RuntimeError('TOTP training verification failed')
                units += 20
    pgo_process.completed(units, Path(_lib.__file__))


if __name__ == '__main__':
    if sys.argv[1:] != ['train']:
        raise SystemExit('expected train')
    train()
