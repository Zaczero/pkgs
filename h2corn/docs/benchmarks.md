---
description: h2corn throughput, latency, and memory compared with other Python server stacks.
hide:
  - navigation
---

# Benchmarks

For a 13-byte HTTP/1.1 text response from the same
[Starlette](https://www.starlette.io/) application on standard `asyncio`,
h2corn served a median of **116,913 requests/s** on one worker over loopback TCP,
**10–36×** the throughput of Gunicorn, Uvicorn, and Hypercorn. With four workers
it served **271,624 requests/s** (**6.7–22×**). Over a Unix socket it reached
**115,820 requests/s** with one worker (**8.5–33×**) and **282,154 requests/s**
with four (**6.2–21×**). The cleartext HTTP/2 test reached **108,974 requests/s**
with one worker, **44×** Hypercorn's throughput; the four-worker ratio was **26×**.

In the gRPC tests, **Connect on h2corn delivered 1.1–2.1× the throughput of
[grpc.aio](https://grpc.io/docs/languages/python/)** in seven of eight workloads
(**2.0–2.1×** on U32, Duplex, and TLS) and **2.5–4.6×** Connect on Hypercorn across
all eight. The Upload test did not establish which stack was faster between
Connect on h2corn and `grpc.aio`: 1,067 vs 1,072 RPC/s, with 68.8 MB vs 164.9 MB
of sampled peak memory (PSS), respectively. These are comparisons of complete
stacks using the same Python handler work and protobuf messages.

--8<-- "bench/results/_generated/benchmark-results.md"

## Reading the results {#measurement-method}

Bars show median rates, dots show individual trials, and whiskers show the
lowest and highest observed rates. Each scenario starts with six rounds. In
each round the servers start fresh and run in a rotating order on a shared host
without CPU pinning. Where the faster server is unclear, the test can run up to
twelve rounds. Comparisons use 95% confidence intervals for ratios paired by
round; changing host load can still affect the results. An inconclusive result
does not establish equal throughput.

Latency curves show medians of per-trial percentiles under closed-loop load,
not production arrival-rate guarantees. Memory is sampled peak proportional
set size (PSS) across the supervisor and workers at the start, every second,
and at the end of each trial; short peaks can be missed. Charts use decimal MB.
Warmup and calibration are excluded from measured rates.
The harness checks responses. The detailed tables flag failed trials and cases
where the test could not establish which server was faster.

HTTP tests use standard asyncio, direct connections without TLS or a proxy,
Uvicorn's h11 parser, and Gunicorn's Python HTTP parser. HTTP/2 uses cleartext
prior knowledge.

The HTTP and gRPC runs used the same profile-guided h2corn build (wheel version `3.0.0`).
To measure your own host, follow the wheel and load-generator setup in the
[h2corn benchmark harness](https://github.com/Zaczero/pkgs/tree/main/h2corn/bench),
then run `uv run --no-sync python bench/bench.py --wheel "$WHEELS"/*.whl` from
`h2corn/`, where `WHEELS` is the directory containing the wheel you built and
installed. The [harness used for these results](https://github.com/Zaczero/pkgs/tree/03bedb7f9a333a8a3b047cd98200b6f9740d7da5/h2corn/bench)
defines the exact workloads and sampling rules.

### HTTP workload notes {#workloads-and-limits}

- Multiplexed HTTP/2 uses ten concurrent streams on one connection.
- Static files are 128 KiB Starlette `FileResponse` objects, using
  [`http.response.pathsend`](asgi.md#sending-a-file) where supported.
  Gunicorn 26.2.0 fails the reused-connection check, so its file results are
  reported as failed.
- Streaming downloads yield eight 16 KiB chunks. Streaming POSTs upload 1 KiB
  and receive three chunks with 20 ms of application delay.
- WebSocket trials connect, echo one text message, and disconnect: they measure
  session turnover, not sustained message throughput.

## gRPC setup {#grpc-measurement-method}

Each stack uses one serving process, standard asyncio, one HTTP/2 client
connection, and no message compression. TLS rows terminate TLS 1.3 directly
at each server. The same Go client drives every stack.

Unary and Upload report complete RPCs/second; Download and Duplex report
response messages/second. Latency percentiles use histogram upper bounds with
one-percent buckets.

### gRPC workload notes {#grpc-workloads}

U0, U32, and U64K are unary calls with 0-byte, 32-byte, and 64 KiB payloads.
Upload and Download transfer sixteen 64 KiB messages per RPC; Duplex exchanges
64 messages of 256 bytes in each direction. TLS rows repeat U32 and Duplex.
The [grpclib](https://github.com/vmagamedov/grpclib) comparison covers U32,
U64K, and Duplex.

### Known gRPC failures {#grpc-qualification}

All measured stacks passed the valid-request and cancellation checks. The
tested Connect release did not pass the checks for reserved message flags or
truncated message suffixes. The throughput measurements cover valid requests,
not those error cases.
