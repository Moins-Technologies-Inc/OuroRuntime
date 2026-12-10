# OuroRuntime (`ouro-runtime`) — Baseline Measurements & Operations

## Thread census

Verified on the 32-thread Linux x86_64 workstation (`CORE-010` rev 6.6):

| Mode | Configuration | Registered threads (`Exec::threads()`) | Idle thread delta after `exec()` |
|---|---|---|---|
| Default (`current_thread`) | `async_workers = 1` | `ouro-async` (role: `async`) | `+1` (`ouro-async` parked in `epoll_wait` with no timer armed; pool scales `0 -> N -> 0` after `keepalive_ms`) |
| `multicore` (`multi_thread`) | `async_workers = 4` | `ouro-rt-0` .. `ouro-rt-3` (role: `async`) | `+4` (`ouro-rt-0..3`, zero extra driver thread, zero `tokio-runtime-w*`) |
| Dedicated | `Exec::dedicated("capture", ..)` | `ouro-capture` (role: `dedicated`) | `+1` registered thread |
| Process spawner | First `Exec::spawn_process` | `ouro-proc` (role: `proc`) | `+1` long-lived thread until shutdown |

## Criterion benchmark baselines (`benches/runtime_hot_paths.rs`)

Measured on the 32-thread Linux x86_64 workstation (`cargo bench --locked --all-features --bench runtime_hot_paths -- --warm-up-time 0.5 --measurement-time 1 --sample-size 20`, Rust `1.100.0`, `cpu_ceiling = min(32, 8) = 8`, `parallel_min_items = 64`):

| Benchmark | Median | Target / Note |
|---|---|---|
| `perf_span_disabled` | `0.54 ns` (538 ps) | `< 5 ns` (`CORE-010` acceptance 1 / §7) — PASS |
| `log_trace_disabled` | `0.24 ns` (241 ps) | `< 5 ns` (`CORE-010` acceptance 1) — PASS |
| `timing_layer_perf_span_disabled` | `128.3 ns` | Unfiltered subscriber, `TimingLayer(false)` |
| `timing_layer_perf_span_enabled` | `250.4 ns` | Unfiltered subscriber, `TimingLayer(true)` (+~122 ns/span) |
| `cold_current_thread_runtime_build` | `6.80 µs` | `< 2 ms` (`CORE-010` §4) — PASS |
| `exec_run_round_trip` | `9.73 µs` | Single-task direct `JoinHandle` bridge |
| `async_spawn_and_wait` | `8.60 µs` | Single-allocation poll-guarded task |
| `cpu_map_crossover/seq/32` vs `cpu_map/32` | `10.26 µs` vs `29.31 µs` | Sequential path (`len < 2 * parallel_min_items`) |
| `cpu_map_crossover/seq/64` vs `cpu_map/64` | `20.04 µs` vs `35.60 µs` | Sequential path |
| `cpu_map_crossover/seq/128` vs `cpu_map/128` | `40.76 µs` vs `46.09 µs` | Crossover region (~128–160 items for 256-round mix) |
| `cpu_map_crossover/seq/256` vs `cpu_map/256` | `81.70 µs` vs `51.58 µs` | `1.58x` speedup (`4` chunks) |
| `cpu_map_crossover/seq/1024` vs `cpu_map/1024` | `325.76 µs` vs `83.77 µs` | `3.89x` speedup (`8` chunks, exceeds `>= 3.0x` gate) |

## Dependency footprint (`CORE-010` acceptance 17)

- Default features (`default = []`): `tokio v1.54.1 [libc,mio,net,rt,socket2,sync,time]` — zero `rt-multi-thread`, zero `rayon`, `smol`, `async-executor`, `async-io`, `blocking`, `futures-executor`, `parking_lot`.
- With `--features multicore`: `tokio v1.54.1 [libc,mio,net,rt,rt-multi-thread,socket2,sync,time]`.
- With `--features timing`: zero additional crate dependencies.
