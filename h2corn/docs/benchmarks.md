---
description: h2corn throughput, latency, and memory compared with other Python server stacks.
hide:
  - navigation
---

# Benchmarks

Tested builds: [HTTP](#environment) · [gRPC](#grpc-environment).

<!-- benchmark:results -->
**h2corn delivered 10–36× the throughput of Gunicorn, Uvicorn, and Hypercorn**
on one worker over loopback TCP (**116,913 req/s** median; **6.7–22×** at 4
workers, **271,624 req/s**), and **8.5–33×** over Unix sockets
(**115,820 req/s**; **6.2–21×** at 4 workers, **282,154 req/s**). Over HTTP/2,
h2corn reached **108,974 req/s** (**44×** Hypercorn on one worker; **26×** at
4 workers). All stacks serve the same [Starlette](https://www.starlette.io/)
application on standard asyncio.

**Connect on h2corn delivered 1.1–2.1× the throughput of
[grpc.aio](https://grpc.io/docs/languages/python/)** across 7
direction-resolved gRPC workloads (**2.0–2.1×** on U32, Duplex, and TLS) and
**2.5–4.6×** Connect on Hypercorn across all 8. On Upload, Connect on
h2corn used less than half the memory of `grpc.aio` (68.8 MB vs 164.9 MB PSS),
with similar measured throughput (1,067 vs 1,072 RPC/s). The throughput
comparison was inconclusive. These compare complete stacks using common
Python handlers and protobuf codecs, not the host server in isolation.
<!-- /benchmark:results -->

--8<-- "bench/results/_generated/benchmark-results.md"

## Reading the results {#measurement-method}

Rates are medians; dots show individual trials and whiskers their observed
range. Each scenario starts with six rounds and can run up to twelve if the
result is unclear. Servers restart each round and take turns going first. Headline
ratios compare trials from the same round. Paired comparisons report 95%
intervals; “inconclusive” does not mean equal.

Latency curves show medians of per-trial percentiles under closed-loop load,
not production arrival-rate guarantees. Memory is sampled peak proportional
set size (PSS) across the supervisor and workers; short peaks can be missed.
Responses are checked, and failed or unstable comparisons are identified
in the detailed results.

HTTP tests use standard asyncio, direct connections without TLS or a proxy,
Uvicorn's h11 parser, and Gunicorn's Python HTTP parser. HTTP/2 uses cleartext
prior knowledge.

The HTTP and gRPC runs used the same profile-guided h2corn build.
See the [workloads and sampling rules for these results](https://github.com/Zaczero/pkgs/tree/03bedb7f9a333a8a3b047cd98200b6f9740d7da5/h2corn/bench)
or [run the benchmarks yourself](https://github.com/Zaczero/pkgs/tree/main/h2corn/bench).

### HTTP workload notes {#workloads-and-limits}

- Multiplexed HTTP/2 uses ten concurrent streams on one connection.
- Static files are 128 KiB Starlette `FileResponse` objects, using
  [`http.response.pathsend`](asgi.md#sending-a-file) where supported.
  Gunicorn 26.2.0 failed the file test on a reused connection.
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

### gRPC qualification {#grpc-qualification}

Valid-request and cancellation checks passed for all measured workloads.
In separate ASGI application checks, the tested `connectrpc` release did not
return the expected gRPC status for a message with a reserved flag or trailing
incomplete frame data. These checks exercised the RPC framework, not the h2corn transport.
