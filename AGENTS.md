# OuroRuntime: agent instructions

Runtime: tracing, threading, zero-wakeup idle (CORE-010). One crate, `ouro-runtime`, in its own repository; the hub places it under `libs/core/runtime`. Tier: public (coming soon), hub tier.

Full rules: OuroHub [AGENTS.md](https://github.com/Moins-Technologies-Inc/OuroHub/blob/main/AGENTS.md). When this file and the hub differ, the stricter rule wins. Owner decisions (E25, E96, E99 ...) are in the hub's `plans/OWNER-QUESTIONS.md`.

**Start here:** read `CURRENT_WORK.md`, then this repository's issues and the governing plan in the hub (`plans/`).

## Dependency direction

This crate is public: it must never depend on, path-reference, import or link any private crate or repository (`libs/shared` crates, OuroPanel, OuroLive, OuroCRM, OuroAccounting, OuroMedic, OuroNexus). Private crates may depend on it (E99).

## Standards

- Toolchain pinned `1.100.0` (E25), `rust-version = "1.100"`, edition 2024.
- Clippy `-D warnings` plus the D2 lints in non-test code; `[lints.cargo] unused_dependencies = "deny"`; 7-day dependency cooldown in `.cargo/config.toml`, never overridden.
- 800-line cap per new or changed file. Typed error enums; `tracing` with structured fields, never secrets.
- TDD: failing test first, RED run kept. A fresh reviewer for every change; two for privileged, crypto, money and `unsafe`-adjacent code.
- `unsafe` is forbidden (E14): `#![forbid(unsafe_code)]`.
- Linux x86_64 only unless an owner-named cross-platform component needs it.

## Workflow

- Issue first, in this repository, with one type label and one priority label (`P0`..`P3`, E96).
- Work in a separate worktree on `<type>/<issue>-<slug>`; never commit feature work on `main`. Merge only after review PASS.
- Commit as `Fakhri Daniel Hammami <daniel@moins.tech>`; `git pull --no-rebase` before pushing.
- Website sync (`moinstech2026`, OuroHub E520): on Phase 5 merge to `main`, whenever a new feature merges in a commercial app or a new public or commercial app is added, open an issue in `Moins-Technologies-Inc/moinstech2026` (labels: `feature` + priority `P0`–`P3`, default `P2`) with the feature or project description, source issue/plan link, and proposed designs for the owner to pick in chat or on GitHub (feeding new pages or `/work`; standard privacy rules apply).

## Hooks

Hub tier: `git config core.hooksPath "$(git rev-parse --show-superproject-working-tree)/scripts/hooks"` inside the hub; cloned alone, clone the hub next to it and point `core.hooksPath` at `<hub checkout>/scripts/hooks`. Never `--no-verify`.

## Build host

Builds and full test suites run on the workstation, never on the laptop (hub AGENTS.md section 4; skill remote-compilation-host).

## Privacy

No machine names, user names, LAN addresses, private hostnames or home paths in any committed file; no credentials; OuroNexus is mentioned by name only.
