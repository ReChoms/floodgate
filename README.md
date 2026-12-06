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
  --proto ../code_app/proto/query_engine.proto \
  --call query_engine.QueryService/ExecuteSql \
  --data '{"query":"SELECT 1"}' \
  -n 1000 -c 32 --channels 4 --target-rps 100

# Automated knee detection & Little's Law concurrency sizing
cargo run --release -- knee \
  --url http://127.0.0.1:8080/query/sql \
  --method POST --body '{"query":"SELECT kunnr, name1 FROM kna1 LIMIT 5"}' \
  -c 32 --start-rps 400 --step-rps 400 --max-rps 2400 --requests-per-step 300
```

## Head-to-Head Benchmark (`taskset -c 0,1` server vs `taskset -c 2,3` load client)

Measured against `code_app` in-memory `MemTable` SQL (`-c 32`):
- **HTTP `/query/sql`:** `wrk` (`-t2 -c32 -d3s`) achieved `1999.4 req/s` (`15.92ms` p50, `24.66ms` p99); `floodgate` unpaced (`-c 32 -n 5000`) achieved `2006.0 req/s` (`15.85ms` p50, `26.99ms` p99, `0` errors), and open-loop `--target-rps 1000` measured `1.39ms` queueing p50 + `0.66ms` service p50 (`2.06ms` response p50).
- **gRPC `ExecuteSql`:** `ghz` (`-c 32 --connections 4 -z 3s`) achieved `1950.2 req/s` (`17.51ms` p50, `30.17ms` p99, `30` teardown `Unavailable` errors); `floodgate` unpaced (`-c 32 --channels 4 -n 5000`) achieved `1922.3 req/s` (`17.56ms` p50, `30.81ms` p99, `0` errors), and open-loop `--target-rps 1000` measured `0.86ms` queueing p50 + `0.70ms` service p50 (`1.61ms` response p50).
