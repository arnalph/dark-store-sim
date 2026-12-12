# Architecture Decisions

## Stage 0 — 2026-12-12

| Area | Decision |
| --- | --- |
| Architecture | Remove Streamlit and the Supabase/Postgres runtime dependency. Use a FastAPI service, a decoupled simulation engine, a thin static browser frontend, and on-disk SQLite in WAL mode with batched I/O and compact storage. Keep `DATABASE_URL` configurable through future application settings. |
| Configuration | `config/store_config.yaml` is the single source of truth for grid dimensions, the last-row cooler rule, special SKUs, timing, inventory, restocking, and weighted basket/SKU generation defaults. `config/ranking_policy.json` contains only ETC weights and `backlog_threshold_seconds`; duplicate layout and cooler-row settings are removed. |
| Paths and I/O | Use `pathlib.Path` for filesystem paths and explicit UTF-8 for text, JSON, and YAML I/O so native Windows development and Linux deployment behave consistently. |
| Python | Standardize development and production on Python 3.12 or newer; production containers target `python:3.12-slim`. |
| Windows workflow | Develop and run checks in native Windows PowerShell, without WSL. Use `uv` for dependency and environment management. |
| GCP deployment | Commit to Option A: an always-free Compute Engine `e2-micro` VM with a persistent disk. This preserves in-memory simulation state and on-disk WAL SQLite across requests/restarts; verify external IPv4 billing eligibility and monitor free-tier limits. Cloud Run remains a batch-only alternative with explicit single-instance and state-loss constraints. |
| Baseline | Capture formula and distributional reference metrics without importing the legacy `dark_store_sim.py`, whose global RNG and wall-clock thread timing are nondeterministic. Add exact seeded golden snapshots after introducing `random.Random(seed)` in the engine. |

## 6-Step Issue SOP

1. **Classify the discovery:** identify it as a bug/logic drift, compute/I/O bottleneck, data schema/analytics gap, or cloud/free-tier constraint.
2. **Check core guardrails:** confirm alignment with FastAPI and the thin frontend; WAL SQLite, batched I/O, and compaction; deterministic, lean generation and execution; and GCP Option A limits.
3. **Scope now versus later:** fix correctness, determinism, resource-safety, data-integrity, API-contract, or billing risks immediately; defer non-blocking polish and track it.
4. **Specify contracts before editing:** record target files, schema/API/frontend payload changes, and effects on buffering, compaction, and the simulation clock.
5. **Verify and re-baseline:** run pytest, Ruff, and mypy (plus relevant frontend/API smoke checks). Update a golden baseline and explain why if simulation math, distributions, or event counts intentionally change.
6. **Log the decision:** append a `Date/Step | Discovery | Category | Decision & Scope | Impact` entry to this file.

## Repository Organization — 2026-12-12

Planning documents and guides are kept in `docs/`; superseded monolith, root configs, and dependency list are kept in `legacy/`. The active configuration remains in `config/`.

## Stage 4 — 2026-12-12

Containerized the Python 3.12 service for the committed GCP Option A deployment: non-root single-worker API, persistent `/data`, resource-capped Compose/Caddy proxy, and GHCR CI/deploy workflows. Deployment guidance requires verifying current Always-Free eligibility, external IPv4 billing, and budget alerts before and after provisioning.
