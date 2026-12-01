<!--
Copyright (c) European Space Agency, 2026.

This file is subject to the terms and conditions defined in file
'LICENSE.txt', which is part of this source code package. No part of the
package, including this file, may be copied, modified, propagated, or
distributed except according to the terms contained in the file
'LICENSE.txt'.
-->

# Icepeek — Architecture

This document is for technical readers who want to understand how icepeek is built: its
technology stack, component architecture, and how that maps onto files in the repository.
For what icepeek is and how to run it, see [README.md](README.md).

## Table of contents

- [Technology stack](#technology-stack)
- [Component architecture](#component-architecture)
  - [Database instance lifecycle](#database-instance-lifecycle)
  - [Caching strategy](#caching-strategy)
  - [Request-time flow](#request-time-flow)
- [Physical layout](#physical-layout)
- [Implemented API endpoints](#implemented-api-endpoints)
  - [Iceberg REST Catalog API](#iceberg-rest-catalog-api)
  - [Container/Kubernetes lifecycle](#containerkubernetes-lifecycle)
- [Maintainability and known issues](#maintainability-and-known-issues)

## Technology stack

| Layer | Technology | Role |
|---|---|---|
| Language | Python ≥3.11 | |
| HTTP server | FastAPI + uvicorn | ASGI app, routing, request/response models |
| Config | Pydantic + PyYAML | Parses and validates `config.yaml` into typed settings |
| Manifest store | SQLAlchemy + SQLite | One database per catalog; holds per-file bounds and the precomputed response blob used for scan planning |
| Iceberg support | PyIceberg | Reused rather than reimplemented: Avro manifest decoding (`AvroFile`), the Iceberg type system, and file I/O (`PyArrowFileIO`) |
| Metadata generation | PyIceberg + PyArrow | The `scripts/generate_iceberg_metadata*.py` tools that build Iceberg metadata for a Parquet dataset |
| Deployment | Docker / Podman | Multi-stage image, non-root user; see [README.md](README.md#container-deployment) |

Icepeek deliberately does not implement its own Avro reader or Iceberg type model — it reuses PyIceberg's for both, and only adds the SQL-backed pruning layer on top.

## Component architecture

![Icepeek component architecture: Filesystem feeds Configuration and Store management; Configuration feeds Store management; Store management manages the SQLite database instances and serves the REST interface, which clients talk to over HTTP](assets/architecture-diagram.png)

Icepeek is organized around five conceptual components:

- **Filesystem** — the source of truth: `config.yaml`, plus each catalog's Iceberg metadata (`metadata.json`, manifest lists, manifest Avro) and the Parquet data files they describe.
- **Configuration** — parses and validates `config.yaml` into typed settings (catalogs, store mode, path remappings, hot-reload interval, …); read once at startup and re-read on every hot-reload tick.
- **Store management** — the orchestration layer: scans each catalog's Iceberg metadata from the filesystem, ingests it into the SQLite layer, and runs the background loop that keeps everything in sync without a restart.
- **SQLite database instance(s)** — one database per catalog, holding a per-file bounds table for every Iceberg table plus a precomputed response blob; this is what turns scan planning into a SQL query instead of a manifest re-read.
- **REST interface** — the FastAPI layer exposing the Iceberg REST Catalog API to clients, answering every request against whatever store management currently has loaded.

Data flows one way at load/reload time (filesystem → configuration/store management → SQLite) and the other way at request time (REST interface → store management → SQLite → back to the client).

### Database instance lifecycle

Store management owns exactly one SQLite database per **catalog**, not per table — every Iceberg table inside a catalog gets its own SQL table within that one shared database. Which kind of database, and when it gets (re)built, is governed by `store.mode`:

- **`mode: memory`** — an in-process `sqlite:///:memory:` engine. Fast, but gone the moment the process exits; every startup rebuilds it from Avro from scratch.
- **`mode: file`** — a persistent `<store.dir>/<catalog_name>_<yyyymmdd_hhmmss>.db`, timestamped at creation. Several such files may accumulate over time, but only the most recent one is ever used.

**Startup.** `main.py`'s lifespan hook starts catalog loading as a background task rather than awaiting it, so the port opens (and `/healthz` responds) immediately even for a large first load. For each configured catalog, it scans its Iceberg metadata from the filesystem and resolves the most recent matching database file, if any. If none is found, a new one is created and ingestion begins: every table's manifest Avro is read into fresh SQL tables (bounds, partition columns, indexes, non-overlap detection). This can take minutes, depending on the catalog's size.

Note that reusing an existing database this way can reload stale data if the Iceberg metadata has changed on the filesystem since it was built. This is eventually corrected by the hot-reload feature (see below).

A catalog whose load fails is logged and skipped without affecting the others or crashing the process; the whole load pass finishing (successes and skips alike) is what flips `/readyz` to 200. Only once every catalog has been attempted does the hot-reload loop start.

**Hot-reload.** Even though icepeek itself cannot mutate an Iceberg catalog, it can still pick up metadata changes made by other means without restarting the application. A background loop (which never blocks concurrent REST requests) wakes up every `hot_reload_interval_seconds` (default 60; `0` disables it). On activation, it re-scans every catalog's Iceberg metadata to look for high-level changes. Specifically, this task regenerates, for each catalog, a map of `{table → metadata location}`; this only requires scanning the filesystem (to catch whole tables added or removed) and parsing `metadata.json` for each table, so the computational cost is low and scales with table count, not file count. This map is compared against what the current database has recorded as ingested. If a difference is found, the catalog gets a full rebuild — a brand-new database, with every table re-ingested. Once the new database instance is ready, it is swapped in as a single atomic operation, so ongoing requests never see an inconsistent state. Any error during one catalog's refresh is logged and never blocks the others.

### Caching strategy

"Loaded" data actually lives in two different places, cached very differently, and which one matters for which concern:

- **Per-table Iceberg metadata** (`metadata.json` — schema, partition spec, snapshot list, …) is parsed once at load time and kept as a plain Python object in memory for as long as that catalog is loaded. It is never re-read from disk, and never touches SQL, for a request — namespace/table listing and `GET .../tables/{table}` are answered straight from it. A full copy of each table's `metadata.json` is held per table, so this cache's memory cost scales with (metadata.json size) × (table count), independent of how many data files each table has.
- **Per-file data** — bounds, identity-partition values, and the precomputed client-facing response blob — is never held as Python objects at all; it lives entirely in that catalog's SQLite database and is queried fresh via SQL for every scan-planning request. This is deliberate: a large table's per-file data is by far the bigger part of a catalog's footprint, and SQLite's page-based storage holds it far more compactly than equivalent Python objects would, so it stays in SQLite even under `store.mode: memory` — "in memory" there means a SQLite in-memory engine, not a collection of Python objects.
- A small amount of derived bookkeeping (numeric-field and partition-field name mappings, and the set of confirmed non-overlapping columns) is also cached in memory per table, since query translation needs it on every request. Only the non-overlapping set is additionally persisted to SQL, so it survives a `store.mode: file` reload without redoing that check.

What this splits out to, concretely:

| Concern | Driven by |
|---|---|
| Startup time | Parsing every table's `metadata.json` (cheap, scales with table count) always happens. Reading Avro manifests and building the SQL store — the expensive part, scaling with file count — can be skipped entirely via `store.mode: file`'s reuse-if-fresh behaviour (see README.md). |
| Query latency | Metadata endpoints are always instant (in-memory lookup, no I/O). Scan-planning latency depends entirely on the SQL store's shape — see README.md's "Query performance by field type". |
| Memory footprint | Dominated by the SQL store, not the in-memory metadata cache. `indexed_columns` (see README.md) is the main lever for that; the metadata cache's cost is fixed by table count and isn't separately configurable. |

### Request-time flow

- **Metadata reads** (listing namespaces/tables, loading a table) are answered directly from store management's in-memory catalog data — no I/O.
- **Scan planning** asks store management to translate the request's filter expression into a SQL query against that catalog's SQLite database, and returns the matching precomputed response blobs.
- **Everything else** in the spec (writes, commits, credentials, …) returns a well-formed HTTP 501, rather than a bare 404/405.

## Physical layout

```
icepeek/
├── pyproject.toml                          # package metadata and dependencies
├── config.example.yaml                     # annotated example configuration file
├── Dockerfile                              # multi-stage build, non-root user
├── icepeek.sh                              # start/stop wrapper used in development
├── src/icepeek/
│   ├── settings.py                         # Pydantic models for config.yaml + loader
│   ├── iceberg_catalog.py                  # filesystem scanner (Iceberg metadata → one flat table set per catalog)
│   ├── backend.py                          # CatalogBackend/CatalogHandle ABCs + build_backend() factory
│   ├── main.py                             # FastAPI app, config-driven route construction, lifespan startup, entry point
│   ├── backends/sqlite/
│   │   ├── catalog_backend.py              # SqliteCatalogBackend/_SqliteCatalogHandle (orchestration)
│   │   ├── manifest_store.py               # SQLAlchemy manifest store (bounds + plan)
│   │   ├── store_paths.py                  # timestamped .db file URL/reuse helpers
│   │   └── hot_reload.py                   # generic sleep-loop/executor mechanics (_HotReloadLoop)
│   └── endpoints/
│       ├── errors.py                       # shared _iceberg_error / _decode_namespace helpers
│       ├── config.py                       # GET /v1/config
│       ├── namespaces.py                   # GET namespace listing and lookup
│       ├── tables.py                       # GET table listing, loading, and view listing
│       ├── plan.py                         # POST .../plan (server-side planning)
│       ├── health.py                       # /healthz, /readyz
│       └── stubs.py                        # all other spec paths → HTTP 501
├── scripts/
│   ├── generate_iceberg_metadata.py        # generate Iceberg v2 metadata for a Parquet dataset
│   └── generate_iceberg_metadata_batch.py  # drive the above for many tables from one YAML config
├── tests/                                  # unit tests — no external resources, plain `pytest`
│   └── backends/sqlite/
├── README.md                               # quickstart: running, configuration, deployment, performance
└── ARCHITECTURE.md                         # this document
```

## Implemented API endpoints

Icepeek's HTTP surface has two distinct origins: the Iceberg REST Catalog API itself, and a
small, separate set of endpoints added purely for container/Kubernetes lifecycle management.
Nothing else beyond these is implemented — every other path defined by the Iceberg spec is
registered and returns a well-formed HTTP 501, rather than a bare 404/405.

### Iceberg REST Catalog API

`{prefix}` below is literal and only present in the URL when `prefix` is set in `config.yaml` (see [README.md](README.md#prefix)); by default it's omitted entirely.

| Method | Path | Notes |
|--------|------|-------|
| GET | `/v1/config` | Advertised capabilities, including whether `POST .../plan` is available |
| GET | `/v1/{prefix}/namespaces` | Lists namespaces (one per catalog) |
| GET | `/v1/{prefix}/namespaces/{namespace}` | Namespace info (empty `properties`) |
| GET | `/v1/{prefix}/namespaces/{namespace}/tables` | Lists table identifiers in the namespace |
| GET | `/v1/{prefix}/namespaces/{namespace}/tables/{table}` | Full table metadata (`LoadTableResult`) |
| GET | `/v1/{prefix}/namespaces/{namespace}/views` | Always an empty list — icepeek has no view support |
| POST | `/v1/{prefix}/namespaces/{namespace}/tables/{table}/plan` | Server-side scan planning |

Everything else the spec defines (creating/dropping namespaces or tables, commits, credentials, view mutation, …) is a mutation or a feature icepeek doesn't implement, and returns HTTP 501. The one path that's never prefixed even when `prefix` is configured is `POST /v1/oauth/tokens`, matching the spec's own treatment of it.

**Plan is always synchronous.** The Iceberg spec allows `POST .../plan` to respond either `"completed"` immediately or `"submitted"` with a plan ID that a client later polls (`GET .../plan/{plan_id}`) and redeems via `POST .../tables/{table}/tasks`. Icepeek always answers `"completed"` in the same request — the SQL query backing it is fast enough that there's no reason to defer. Consequently `GET .../plan/{plan_id}` always returns 404 ("no async plan exists"), and `.../tasks` is just another HTTP 501 stub, since neither is ever reachable in practice.

One quirk worth knowing: `GET /v1/config`'s advertised `endpoints` list always uses the literal `{prefix}` template string, never the real configured value. PyIceberg's own client matches these strings literally against its hardcoded capability table, not by substituting in the actual prefix, so templating this list at request time would break that matching.

### Container/Kubernetes lifecycle

Two endpoints outside the Iceberg spec exist purely for orchestration:

| Method | Path | Notes |
|--------|------|-------|
| GET | `/healthz` | Liveness — always 200 once the process is up; never touches catalog state |
| GET | `/readyz` | Readiness — 503 until every catalog has finished its initial load attempt, then 200 |

Catalog loading runs as a background task kicked off from FastAPI's lifespan rather than being awaited before the port opens, so `/healthz` responds immediately even during a slow initial load of a large table. `/readyz` genuinely lags until every configured catalog has been attempted — but a *failed* catalog doesn't hold it back: each catalog's load is isolated, so one bad catalog (bad metadata, an autoload name collision, …) is logged and skipped without affecting the others or crashing the process. Only a failure outside any single catalog's loading (e.g. `config.yaml` itself failing to parse) still crashes the process immediately. A request naming a catalog that failed or hasn't finished loading yet gets an ordinary `404 Namespace does not exist`, not an error.

Use `/healthz` as the `livenessProbe` and `/readyz` as the `readinessProbe`, with a generous `failureThreshold`/`periodSeconds` (or a `startupProbe`) in particular if a large catalog is being loaded for the first time — Kubernetes ignores the container image's own `HEALTHCHECK`, so only your probe configuration governs traffic routing.

## Maintainability and known issues

- **No delete-file or deletion-vector support.** Manifest ingest only checks a manifest *entry's* `status` (skipping `DELETED` entries); it never checks a manifest *file's* own `content` (`DATA` vs `DELETES`). Position deletes, equality deletes, and Iceberg V3 deletion vectors are all silently ignored. For a genuinely append-only dataset (icepeek's intended use case) this is harmless; for a table that has ever had rows deleted or updated by another engine, icepeek would serve those rows as if they were still live.
- **Iceberg V3 support is partial and read-mostly.** PyIceberg cannot write V3 metadata yet (confirmed directly against the installed version: `TableMetadataV3.model_dump_json()` raises `NotImplementedError`), so `scripts/generate_iceberg_metadata.py` is capped at format-version 2. On the read side, icepeek passes served metadata through unmodified, so a V3 table generated by another tool would mostly work — except `manifest_store.py`'s numeric-bound dispatch doesn't yet recognise `TimestampNanoType`/`TimestamptzNanoType`, so a nanosecond-precision timestamp column would silently fall back to unindexed/unpruned rather than error.
- **A required virtual partition column breaks PyIceberg reads.** A Hive-folder-only ("virtual") partition column must be declared `optional` in the Iceberg schema; PyIceberg's column-projection logic only substitutes the partition value for a column missing from the physical file when that field is optional, and raises `ResolveError` otherwise. `generate_iceberg_metadata.py` always generates virtual columns as optional, but metadata from other tools may not (encountered in practice with a Spark-generated table).
- **No multi-worker or shared-database backend.** Each `--workers N` process independently scans and rebuilds every catalog's own SQLite database at startup; there is no mode where multiple processes share one manifest store. `backend.py`'s `build_backend()` factory is the intended seam for adding one.
- **`store.mode: file` never cleans up old generations.** A hot-reload rebuild always mints a new timestamped `.db` file rather than reusing or deleting the previous one (deliberately — an in-flight request may still be reading it). Disk usage from accumulated superseded files is a manual/operator concern.
