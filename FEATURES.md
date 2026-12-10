# OuroRuntime features

| ID | Feature | Plan | Status | Notes |
|---|---|---|---|---|
| CORE-010-1a | Core runtime: tracing setup, `Exec`, `Job`, R10, error discipline | `CORE-010` rev 6.6 (E227) | Done | Slice 1a (`OuroRuntime#2`, PR `#9`) |
| CORE-010-1b | Bounded `Serial` and `queue::Coalescing` | `CORE-010` rev 6.6 (E227) | Done | Slice 1b (`OuroRuntime#2`, PR `#11`) |
| CORE-010-2 | Timers, `chan`, `watch_fd`, `Exec::dedicated`, `Exec::cpu`/`cpu_map` | `CORE-010` rev 6.6 | Done | Slice 2 (`OuroRuntime#3`, PR `#10`) |
| CORE-010-3 | `main_init!`, `spawn_process`, `child_env`, `exit_*`/`relaunch`, `gpu_faults` | `CORE-010` rev 6.6 | Done | Slice 3 (`OuroRuntime#4`) |
| CORE-010-4 | `tracing-journald`, `file-sink`, `auto` sink matrix, idle probe | `CORE-010` rev 6.6 | Done | Slice 4 (`OuroRuntime#5`) |
| CORE-010-5 | `multicore` (`rt-multi-thread`), `timing`, criterion benches | `CORE-010` rev 6.6 | Done | Slice 5 (`OuroRuntime#6`) |
