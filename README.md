# Floodgate

High-throughput, zero-GC, dual-protocol load generator and latency profiler written in pure Rust.

Designed as a unified modern replacement for `wrk` (HTTP/1.1) and `ghz` (gRPC), built for microsecond-accurate latency profiling, 3-phase queueing/service telemetry, and CI performance regression testing.

## Core Capabilities

1. **Zero Garbage Collection Skew**: Pure Rust runtime with zero GC pauses, ensuring p99/p99.9 measurements reflect true server/kernel latencies without client-side measurement jitter.
2. **Anti-Coordinated Omission & 3-Phase Latency Split**: Uses a global open-loop arrival schedule (`src/pacer.rs` via `tokio::time::sleep_until` on `epoch + request_index / rps`) and splits each request into `queueing_delay`, `service_time`, and `response_time`.
3. **Multi-Dimensional CI SLO Guardrails**: Validates composite criteria (latency ceiling, error budget, throughput floor) via `SloCriteria` to prevent the Fast-Failure Paradox in automated pipelines.
4. **Unified Dual Protocol**: Stress-tests both HTTP/1.1 REST JSON endpoints and schema-agnostic HTTP/2 Protobuf gRPC services from a single CLI (`stdout` JSON lines, `stderr` ASCII summary, latency histogram, and 1-second timeline checkpoints).
5. **Trace Forensics & Automated Knee Detection**: Opt-in `--trace-file` CSV streaming (`request_index,offset_ms,succeeded,queue_ms,service_ms,response_ms`) and `floodgate knee` stepped sweeps computing Little's Law concurrency (`L = lambda * W`).

## Architecture

- `src/pacer.rs`: Shared global open-loop arrival schedule (`scheduled_deadline`, `await_scheduled_turn`, `build_request_sample`).
- `src/runner.rs`: Generic open-loop dispatcher coordinator (`RequestClient`, `ArrivalSchedule`, `run_open_loop_benchmark_with_samples`).
- `src/stats.rs`: Three-phase percentile calculations (p50/p90/p95/p99), ASCII summary rendering, JSON serialization, and `SloCriteria` assertions.
- `src/visuals.rs`: ASCII latency distribution histogram, 1-second windowed timeline checkpoints, and `--trace-file` CSV writer.
- `src/knee.rs`: Automated arrival-rate stepping, saturation detection, and Little's Law concurrency recommendation (`L = lambda * W`).
- `src/http_runner.rs`: Concurrent and open-loop HTTP/1.1 REST workload adapter (`reqwest`).
- `src/proto_loader.rs`: Startup `.proto` compilation (`protox` + `prost-reflect`) encoding JSON inputs into reusable protobuf payload rings.
- `src/grpc_codec.rs` & `src/grpc_runner.rs`: Pooled HTTP/2 gRPC workload adapter (`tonic` + zero-decode `RawBytesCodec`).
- `src/main.rs`: `clap` CLI (`http`, `grpc`, and `knee` subcommands), `stdout` JSON output, `stderr` diagnostics, and exit-code SLO enforcement.

## Usage

```bash
# HTTP/1.1 benchmark with open-loop pacing, p99 SLO guardrail, and CSV trace export
cargo run --release -- http \
  --url http://127.0.0.1:8080/health \
  -n 1000 -c 32 --target-rps 100 --max-p99-ms 25 \
  --trace-file trace.csv

# Schema-agnostic gRPC benchmark using a .proto file and JSON payload
cargo run --release -- grpc \
  --url http://127.0.0.1:50051 \
  --proto ./service.proto \
  --call demo.Echo/Say \
  --data '{"message":"ping"}' \
  -n 1000 -c 32 --channels 4 --target-rps 100

# Automated knee detection & Little's Law concurrency sizing
cargo run --release -- knee \
  --url http://127.0.0.1:8080/query \
  --method POST --body '{"query":"SELECT 1"}' \
  -c 32 --start-rps 400 --step-rps 400 --max-rps 2400 --requests-per-step 300
```

## Comparison vs `wrk` and `ghz`

### Head-to-Head Benchmark (`taskset -c 0,1` server vs `taskset -c 2,3` load client)

Measured against a local 2-core Rust Axum + Tonic service (`-c 32`):

| Protocol | Tool & Mode | Requests / Duration | Throughput | p50 (ms) | p90 (ms) | p99 (ms) | Errors |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| HTTP/1.1 (`POST`) | `wrk` (`-t2 -c32 -d3s`) | 6198 in 3.10s | 1999.42 req/s | 15.92 | 22.13 | 24.66 | 0 |
| HTTP/1.1 (`POST`) | `floodgate` unpaced (`-n 5000`) | 5000 in 2.49s | 2006.0 req/s | 15.85 | 22.01 | 26.99 | 0 |
| HTTP/1.1 (`POST`) | `floodgate` open-loop (`--target-rps 1000 -n 3000`) | 3000 in 3.00s | 999.5 req/s | 2.06 *(0.66 svc + 1.39 q)* | 2.56 | 3.08 | 0 |
| gRPC (`Unary`, 4 ch) | `ghz` (`-c 32 --connections 4 -z 3s`) | 5852 in 3.00s | 1950.20 req/s | 17.51 | 24.91 | 30.17 | 30 (`Unavailable`) |
| gRPC (`Unary`, 4 ch) | `floodgate` unpaced (`-n 5000`) | 5000 in 2.60s | 1922.3 req/s | 17.56 | 25.13 | 30.81 | 0 |
| gRPC (`Unary`, 4 ch) | `floodgate` open-loop (`--target-rps 1000 -n 3000`) | 3000 in 3.00s | 999.9 req/s | 1.61 *(0.70 svc + 0.86 q)* | 2.15 | 2.67 | 0 |

*(Note: `wrk` and `ghz` ran 3s duration windows while `floodgate` ran fixed request counts of `5000` / `3000`. In this test the 2-core server saturated at ~2000 req/s, so unpaced throughput reflects server capacity rather than client CPU limits.)*

### Benefits Over `wrk` and `ghz`
- **3-phase latency split & anti-Coordinated Omission:** Open-loop pacing (`--target-rps`) separates client queueing delay (`0.86ms - 1.39ms` p50) from true server service time (`0.66ms - 0.70ms` p50), whereas closed-loop `wrk`/`ghz` at `-c 32` masked that baseline behind `15.9ms - 17.5ms` of in-flight queueing.
- **Clean request draining:** Completes all `N` dispatched requests cleanly (`0` errors vs `30` `Unavailable` connection resets when `ghz -z 3s` aborted in-flight RPCs).
- **Unified dual-protocol CLI & CI guardrails:** One pure-Rust binary covers both HTTP/1.1 and schema-agnostic `.proto` gRPC with composite SLO exit codes (`--max-p99-ms`, `--max-failed`, `--min-rps`), JSON on `stdout`, and ASCII tables/histograms/1s timelines on `stderr`.
- **Forensics & Little's Law knee sizing:** Built-in `--trace-file` CSV export and `floodgate knee` stepped sweeps (`L = lambda * W`).

### What Is Missing Compared to `wrk` and `ghz`
- **Duration-based runs (`-d 30s`):** Currently runs fixed request counts (`-n`) rather than time-boxed execution.
- **Dynamic scripting (`wrk` LuaJIT):** Cycles static `--body` or pre-compiled `--data` / `--data-file` payloads instead of running per-request Lua scripts for dynamic headers, auth tokens, or multi-step flows.
- **gRPC streaming (`ghz`):** Supports unary gRPC RPCs only (no client, server, or bidirectional streaming yet).
- **Raw socket HTTP overhead (`wrk`):** Uses `reqwest` (`http_runner.rs` allocates `payload.to_string()` per `POST` request) rather than raw `epoll` + zero-allocation HTTP/1.1 buffers, so `wrk` has lower client CPU overhead on trivial high-RPS endpoints.
- **Extra report exporters (`ghz`):** Outputs JSON (`stdout`), ASCII summaries/histograms/timelines (`stderr`), and CSV (`--trace-file`), without HTML or Influx/Prometheus exporters.
