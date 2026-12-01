<!--
Copyright (c) European Space Agency, 2026.

This file is subject to the terms and conditions defined in file
'LICENSE.txt', which is part of this source code package. No part of the
package, including this file, may be copied, modified, propagated, or
distributed except according to the terms contained in the file
'LICENSE.txt'.
-->

# Icepeek

[![License: ESA permissive](https://img.shields.io/badge/ESA%20Public%20License-Permissive-blue.svg)](LICENSE.txt)

Icepeek is a minimal, read-only implementation of the [Apache Iceberg REST Catalog API](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml) designed to be extremely simple to operate. It includes server-side scan planning backed by a SQLite manifest store, so file-pruning queries run in SQL rather than re-reading the manifest files on every request. Authentication is not supported, and all accesses are anonymous.

The main use case for this catalog implementation is accessing existing static datasets. Thus, the REST endpoints related to the modification of Iceberg tables are not implemented. Utilities to generate the Iceberg V2 metadata from a set of Parquet files are included.

On the first startup, Icepeek reads the configured sets of existing Iceberg metadata files and indexes and caches their contents in the database. While Icepeek cannot be used to update the tables, it periodically scans the metadata repository to look for changes, e.g. added or removed tables, or changes in the version of existing tables. In those cases it rebuilds the affected catalog's database from scratch in the background and swaps it in atomically without restarting the application.

Apart from the speedup inherent in using partition keys in the query conditions, Icepeek contains optimizations to speed up queries based on fields with disjoint values, e.g. no overlap in the range of values between any two files.

## Table of contents

- [Configuration file](#configuration-file)
  - [Prefix](#prefix)
  - [Catalog options](#catalog-options)
  - [Store options](#store-options)
  - [Path remapping](#path-remapping)
  - [Non-overlapping fields](#non-overlapping-fields)
  - [Hot-reload](#hot-reload)
  - [Behaviour of 'residual-filters'](#behaviour-of-residual-filters)
- [Running locally](#running-locally)
- [Container deployment](#container-deployment)
  - [Docker / Podman](#docker-podman)
  - [Kubernetes](#kubernetes)
- [Query performance](#query-performance)
- [Acknowledgements](#acknowledgements)

## Configuration file

```yaml
prefix: mywarehouse             # optional; omit to serve /v1/namespaces/... with no {prefix} segment

catalogs:
  - name: mycatalog             # becomes {namespace} in REST URLs
    base_path: /data/iceberg    # e.g. an autoloaded table at /data/iceberg/mycatalog/mytable/
    autoload: true              # scan base_path recursively for Iceberg tables
    tables:                     # explicit entries take priority over autoloaded ones
      - name: orders
        path: sales/orders      # optional; defaults to <name>
    indexed_columns: [source_id, ra, dec]   # optional; omit to index every numeric field
    residual-filters_value: "true" # Controls the contents of residual-filters in /plan endpoint

store:
  mode: memory                  # "memory" or "file" — one SQLite DB per catalog
  # dir: ./store                # only used when mode: file; created automatically if missing

path_mappings_file: path_mappings.yaml   # optional; remaps data file path prefixes at ingest time

non_overlapping_candidates: [source_id, observation_id]   # optional; default shown

hot_reload_interval_seconds: 60   # optional; default shown — 0 disables hot-reload
```

### Prefix

`prefix` (top-level, optional) controls whether requests need a `{prefix}` path segment at all. The REST spec marks `{prefix}` `required: true` in every path template, but its own parameter description calls it "an optional prefix in the path" — not every client population handles a mandatory segment well, so icepeek treats it as opt-in:

- Omitted (default) — routes are `/v1/namespaces/...`, no `{prefix}` segment at all.
- Set to e.g. `mywarehouse` — routes become `/v1/mywarehouse/namespaces/...`, and `GET /v1/config` echoes it back via `overrides.prefix` so compliant clients (PyIceberg included) include it in every subsequent request automatically.

This is a single, server-wide, literal path segment — unrelated to catalog selection (see "Namespace derivation" below) and not configurable per catalog. Since it changes route shape itself, it's read once at process startup (`main.py` loads `config.yaml` before building routers) and isn't part of hot-reload — changing it requires a restart.

### Catalog options

- **`name`** — becomes the `{namespace}` segment in every URL (`/v1/namespaces/{name}/tables/…`, or `/v1/{prefix}/namespaces/{name}/tables/…` if `prefix` is set). Every table inside the catalog, at any subfolder depth, belongs to this one flat namespace — see "Namespace derivation" below.
- **`autoload`** — walks `base_path` recursively; any directory whose `metadata/` subdirectory contains `*.metadata.json` files is registered as a table, named after its leaf directory. Subfolders are purely for organizing files on disk.
- **`tables[].path`** — if omitted, defaults to `<name>` relative to `base_path`.
- **`indexed_columns`** — optional list of numeric field names to build a SQL index for (if present in the table), enabling fast bound-overlap queries. Omit (or set `null`) to index every numeric field (fastest queries, more memory); set `[]` for no indexes (least memory, still fast); set a specific list to index only the fields you actually filter on. See the section "[Query performance](#query-performance)" below.

### Store options

Each catalog gets its own manifest store — a separate SQLite database — selected via `store.mode` (applies to all catalogs):

- **`mode: memory`** (default) — every catalog's data lives in its own in-memory SQLite database. Fastest for a single process; lost on restart (rebuilt from Avro files each time).
- **`mode: file`** — every catalog gets its own persistent SQLite file at `<store.dir>/<catalog_name>_<yyyymmdd_hhmmss>.db` (e.g. `./store/table_20260714_093000.db`), timestamped with its creation time. `store.dir` is created automatically if missing. On startup, each catalog checks whether a file matching `<catalog_name>_*.db` already exists: if not, every table is built from Avro as usual and a new timestamped file is created; if one or more do exist, the most recent one (by the timestamp embedded in the filename) is reused and ingestion is skipped entirely, as it is much faster. If the database is stale, it will be updated anyway by the hot-reload mechanism.

### Path remapping

Iceberg metadata records absolute data file paths at write time. If a dataset is generated on one machine but served from another — or a storage volume is mounted at a different path — those paths need translating so icepeek can actually find the files. `path_mappings` (inline) or `path_mappings_file` (a separate YAML file with a `mappings:` list, handy for reuse across environments) each take a list of `origin`/`replacement` prefix pairs, applied in order with the first match winning:

```yaml
path_mappings:
  - origin: "file:/data/gaia/release/"
    replacement: "file:///datasets/gaia/"
```

### Non-overlapping fields

For a column whose value ranges never overlap between files — typically a sort or partition key such as an ID column — icepeek can answer equality filters in O(log N) instead of a full range scan. See the section "[Query performance](#query-performance)" below.

`non_overlapping_candidates` (default: `[source_id, observation_id]`) lists which column names are checked for this at startup; extend it to cover any other sort keys your datasets use.

### Hot-reload

Icepeek periodically re-scans every catalog's Iceberg metadata (a lightweight filesystem/JSON scan, not a re-read of the actual data files) and rebuilds, in the background, only the catalogs whose table list or table versions have changed — no restart needed. `hot_reload_interval_seconds` (default: `60`) controls how often this check runs; set it to `0` to disable hot-reload entirely.

### Behaviour of `residual-filters``

The response to the `/plan` endpoint of the Iceberg specification may return for each file an element named `residual-filters` containing the filters that could not be performed in the server-side. It could be null, which the client is expected to interpret as needing to re-apply the full filter requested; True, meaning that all rows pass the filter (e.g. if a specific partition was requested); False if no rows can possibly match the filter; or a filter specification, that the client should parse and apply.

It has been detected that the use of this element across client implementations is inconsistent:
- **PyIceberg** (last tested with 0.11.1.) seems to accept both `null` and `True`and provide the right results (meaning that it is ignoring the hint that all the rows are valid with `True`)
- **Apache Spark** (last tested with pyspark 4.1.3) seems to accept `True` but re-apply the filter anyway, whereas it throws an exception if the value is `null`.
- The core Java **iceberg-core** library (last tested with 1.11.0) works well with `null`, but takes `True` at face value and does not re-apply the filter, resulting in additional data being returned.

While the safest approach would likely be to return the original filter, this also implies additional risks: It can increase significantly the size of the response to `/plan`, and imply additional compute on the parsing of the filter, with additional risk if the deserialization does not work properly.

The second correct option would be to not include the `residual-filters` element at all, which would not make the response larger and should be interpreted as "re-apply the input filter on the rows". Unluckily, as mentioned, it doesn't work with Spark.

The final, and typically preferred option, is to return `True` in all cases, as it seems to work well with both reference clients (PyIceberg and Spark), and it would just require a manual application of the filter on the core java client, so it could be worked around.

Nevertheless, this can be configured using **`residual-filters_value`**. The currently accepted values are the Strings "null" and "true", with the latter being the default value if the element is not defined. Other values are reserved for future expansion, should it be required.

## Running locally

```bash
python3 -m venv .venv && .venv/bin/pip install -e .
cp config.example.yaml config.yaml   # edit to point at your data
./icepeek.sh start                   # prints the URL when ready
./icepeek.sh stop                    # graceful shutdown
```

The URL is printed to stdout so it can be captured:

```bash
URL=$(./icepeek.sh start)
curl "$URL/v1/config"
```

Logs are written to `server.log` in the project root. To run the server directly (foreground, no PID management):

```bash
ICEPEEK_CATALOG_CONFIG=config.yaml .venv/bin/icepeek
```

Environment variables:

| Variable | Default | Description |
|---|---|---|
| `ICEPEEK_CATALOG_CONFIG` | `config.yaml` | Path to the catalog configuration file |
| `ICEPEEK_HOST` | `0.0.0.0` | Bind address |
| `ICEPEEK_PORT` | `8080` | Bind port |
| `ICEPEEK_LOG_FILE` | unset | If set, logs (app + uvicorn) are additionally written to this file, alongside stderr. The parent directory must already exist (e.g. a mounted volume) — startup fails immediately if it doesn't. |

## Container deployment

A `Dockerfile` is included: a multi-stage build (`python:3.11-slim-bookworm`) that installs icepeek into an isolated prefix, runs as a fixed non-root user (uid/gid `1000`), and exposes port `8080`. `config.yaml` is deliberately **not** baked into the image, since it typically points at host-specific data paths — it must always be supplied at runtime.

### Docker / Podman

```bash
docker build -t icepeek .

docker run -d --name icepeek \
  -p 8080:8080 \
  -v "$(pwd)/config.yaml:/app/config.yaml:ro" \
  -v "/path/to/iceberg/data:/data/iceberg:ro" \
  icepeek
```

Everything icepeek reads (`config.yaml`, the Iceberg data itself) can be mounted read-only — the server never writes to either. The only exception is `store.mode: file`, which needs a writable location at `/app/store`; a named volume is usually simplest, since the container always runs as the same fixed non-root uid rather than whatever uid owns a bind-mounted host directory:

```bash
docker run ... -v icepeek-store:/app/store ...
```

Podman is a drop-in replacement for both commands (`podman build`, `podman run`). On an SELinux-enforcing host, add the `:Z` (or `:z` for a volume shared between containers) relabel suffix to bind mounts, e.g. `-v "$(pwd)/config.yaml:/app/config.yaml:ro,Z"`, so the container's non-root user is actually allowed to read them.

The image's own `HEALTHCHECK` targets `/healthz` — sufficient for plain Docker/Podman, which only has one combined health signal, but see below for Kubernetes.

### Kubernetes

Use `/healthz` as the `livenessProbe` and `/readyz` as the `readinessProbe`.

```yaml
containers:
  - name: icepeek
    image: icepeek:latest
    ports:
      - containerPort: 8080
    volumeMounts:
      - name: config
        mountPath: /app/config.yaml
        subPath: config.yaml
        readOnly: true
      - name: data
        mountPath: /data/iceberg
        readOnly: true
    livenessProbe:
      httpGet: { path: /healthz, port: 8080 }
    readinessProbe:
      httpGet: { path: /readyz, port: 8080 }
      periodSeconds: 30
      failureThreshold: 20
```

## Query performance

`POST .../plan` always answers from the in-memory/on-disk SQL store rather than re-reading Avro, but how fast depends on how the filtered field is configured. The performance figures in this section are based on tests on a MacBook Pro over the Iceberg metadata of one of the largest tables in Gaia DR4, comprised of ~400,000 Parquet files. They include only the cost of the database queries looking for the files that might contain an specific value, rather than the whole REST roundtrip.

* An **indexed, confirmed non-overlapping** field (`non_overlapping_candidates`) answers an `eq()` filter with an O(log N) index lookup, roughly 0.02 ms, independent of the location of the queried value. This type of query tends to be faster because it typically returns a single file reference.
* A **partition column** (e.g. `region`) naturally defines an exact subset of the data files: each file records exactly which partition value it belongs to, not just a value range, so an equality filter on it is always cheap and exact — regardless of the column's type (string, numeric, …) and independent of `indexed_columns`, which only governs the numeric bound index described below. ~0.07 ms for a filter matching 145 of the 397,735 files.
* An **indexed field** without that optimisation instead does an O(N/2) range scan over its `(lo, hi)` index, so latency does depend on where the value falls — around ~2.5 ms at the midpoint of the range, up to ~9 ms in the worst case (the last file).
* A **numeric field excluded from `indexed_columns`** falls back to a full unindexed table scan of the `lo`/`hi` columns, around ~50 ms for this table — no index to skip rows, so cost is roughly independent of the queried value, but still far faster than reading Avro.
* A **non-numeric, non-partition field, or any field icepeek does not track bounds for at all**, can't be evaluated server-side: that part of the filter contributes no pruning, so every file is returned for it — the same cost as an unfiltered scan, with any further narrowing shifted to the client.

A query that involves several conditions will be optimized and driven by the index on the quickest column (usually a non-overlapping column or a partition column, if any of them are present).

## Acknowledgements

This code was developed by E. Utrilla.
