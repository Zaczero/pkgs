---
description: h2corn throughput, latency, and memory compared with other Python server stacks.
hide:
  - navigation
---

# Benchmarks

**h2corn delivered 10–36× the throughput of Gunicorn, Uvicorn, and Hypercorn**
on one worker over loopback TCP (**116,913 req/s** median; **6.7–22×** at 4
workers, **271,624 req/s**), and **8.5–33×** over Unix sockets
(**115,820 req/s**; **6.2–21×** at 4 workers, **282,154 req/s**). Over HTTP/2,
h2corn reached **108,974 req/s** (**44×** Hypercorn on one worker; **26×** at
4 workers). All stacks serve the same [Starlette](https://www.starlette.io/)
application on standard asyncio.

**Connect on h2corn delivered 1.1–2.1× the throughput of
[grpc.aio](https://grpc.io/docs/languages/python/)** across seven
direction-resolved gRPC workloads (**2.0–2.1×** on U32, Duplex, and TLS) and
**2.5–4.6×** Connect on Hypercorn across all eight; Upload remained
statistically unresolved against `grpc.aio` (1,067 vs 1,072 RPC/s at 68.8 MB
vs 164.9 MB PSS). These compare complete stacks using common Python handlers
and protobuf codecs, not the host server in isolation.

--8<-- "bench/results/_generated/benchmark-results.md"

## Reading the results {#measurement-method}

Rates are medians; dots show individual trials and whiskers their observed
range. Headline ratios use paired trials. Each scenario uses six fresh-start
blocks, extended up to twelve for unresolved comparisons, with server order
rotated on an unpinned, shared host. Paired comparisons report 95% intervals;
host drift still limits their interpretation. “Inconclusive” does not mean equal.

Latency curves show medians of per-trial percentiles under closed-loop load,
not production arrival-rate guarantees. Memory is sampled peak proportional
set size (PSS) across the supervisor and workers; short peaks can be missed.
Responses are checked, and failed or unstable comparisons are identified
in the detailed results.

HTTP tests use standard asyncio, direct connections without TLS or a proxy,
Uvicorn's h11 parser, and Gunicorn's Python HTTP parser. HTTP/2 uses cleartext
prior knowledge.

The HTTP and gRPC runs used the same profile-guided h2corn build (wheel version `3.0.0`).
The [benchmark source for that build](https://github.com/Zaczero/pkgs/tree/03bedb7f9a333a8a3b047cd98200b6f9740d7da5/h2corn/bench)
and [raw results and trial evidence](assets/benchmarks/http-evidence.zip)
provide exact commands, calibration rules, configurations, and observations.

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

Valid-request and cancellation checks passed for all measured workloads.
Released Connect failed the reserved-flag and truncated-suffix checks.
Throughput results do not imply that these error paths conform.

The [gRPC records and evidence](assets/benchmarks/grpc-evidence.zip)
retain exact configurations, verified counts, and failure details.

The [site input archive](assets/benchmarks/h2corn-benchmark-site-inputs.tar.zst)
contains both sets of records, along with the chart images and accessible
result tables. The [SHA-256 manifest](assets/benchmarks/site-inputs.sha256)
identifies this exact set of benchmark inputs.
