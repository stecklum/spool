# Benchmarks

Run the supplied benchmarks on dedicated test hardware with the pinned Rust and .NET SDKs and Python 3. Use a Release build, the same storage and telemetry configuration, and several independent runs for comparisons. The runner uses isolated databases and records the relevant configuration with the results.

```sh
python3 benchmarks/run.py rust --runs 3
python3 benchmarks/run.py http-process --runs 3 --telemetry off
python3 benchmarks/run.py sdk --runs 3 --sdk-workload SDK-C --telemetry off
python3 benchmarks/report.py
```

Use a separate output directory per configuration with `--output` and point the reporter to it with `--results`. The process benchmarks can use an existing OTLP/gRPC endpoint supplied with `--otlp-endpoint`. Use `run.py --help` for workload and settlement mode selection.

Read the results in context. Storage and actor measurements use closed-loop workloads. HTTP open-loop results include rejected requests and missed starts. SDK results separate active measurement from draining outstanding deliveries. Compare the same workload, hardware, payload, and telemetry settings. Report each run's percentiles before aggregating and distinguish measured throughput from configured rate limits.
