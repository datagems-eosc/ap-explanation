# AP Explanation

[![Commit activity](https://img.shields.io/github/commit-activity/m/datagems-eosc/ap-explanation)](https://img.shields.io/github/commit-activity/m/datagems-eosc/ap-explanation)
[![License](https://img.shields.io/github/license/datagems-eosc/ap-explanation)](https://img.shields.io/github/license/datagems-eosc/ap-explanation)

A FastAPI service that explains **where SQL query results come from**, using [ProvSQL](https://github.com/PierreSenellart/provsql) (1.14.1 or later) to track data lineage through joins, aggregations, and transformations.

Given a query, the service returns one or more provenance annotations:

| Semiring | What it captures |
|---|---|
| `formula` | Algebraic expression showing how each result was derived: `(students₁ ⊗ grades₂) ⊕ students₃` |
| `why` | Flat list of source tuples that contributed: `["students(1)", "grades(2)"]` |
| `boolexpr` | Boolean provenance expression over source identifiers |
| `how` | How-provenance: multiset polynomial showing multiplicities |
| `which` | Which-provenance (lineage): set of contributing tuple identifiers |

Each annotation is provided by ProvSQL's built-in `sr_*` semiring functions.

Aggregate results (`COUNT`, `AVG`, `MAX`...) can only be explained with `formula`, which lists the tuples each aggregate was computed from: ProvSQL cannot evaluate them in the other semirings. With all semirings requested, the derivations of an aggregate query carry `formula` only; requesting only other semirings on one is an error. A query whose aggregates ProvSQL cannot explain (`percentile_cont`, `stddev`...) is rejected, unless a supported one sits in a column of its own next to them (`COUNT(*)` lists the rows aggregated); see [Limitations](docs/docs/architecture.md#aggregates).

- **Natural-language explanation** (optional, LLM-powered) — a human-readable summary of the provenance
- **Result probability** (optional) — the probability of each result row, computed by ProvSQL from per-tuple probabilities (see [Result probabilities](#result-probabilities))

The service supports two data source types, declared in the Analytical Pattern (AP) graph.

### Relational Database

The data node uses the label `RelationalDatabase` and points to an existing PostgreSQL database via `name`. Tables are listed as child nodes with label `Table`.

```jsonc
// fixtures/explain_sql_query_mathe.json (trimmed)
{
  "id": "...",
  "labels": ["RelationalDatabase"],
  "properties": {
    "name": "mathe",
  }
}
// child nodes:
{ "labels": ["Table"], "properties": { "name": "mathe.assessment" } }
{ "labels": ["Table"], "properties": { "name": "mathe.platform__topic" } }
```

The service connects directly to the database and runs provenance queries against the existing tables.

### CSV Set

The data node uses the label `CsvSet`. Individual CSV files are child nodes with label `CSV` and a `contentUrl` referencing an S3 path.

```jsonc
// fixtures/explain_sql_query_csv.json (trimmed)
{
  "id": "...",
  "labels": ["CsvSet", "Data"],
  "properties": { "delimiter": "," }
}
// child node:
{
  "labels": ["CSV", "Data", "cr:FileObject"],
  "properties": {
    "name": "assessment.csv",
    "contentUrl": "s3:/assessment.csv"
  }
}
```

The service reads the CSV files from `S3_MOUNT_PATH`, loads them into a **temporary PostgreSQL schema**, runs the provenance query, then cleans up.

### Result probabilities

Add `?probability=true` to `POST /api/v1/aps/explanation` (or `/{semiring_name}`) to also get, on each result row, the probability that it belongs to the result (ProvSQL's `probability_evaluate`). It is `null` when not requested.

Tuple probabilities are read from a column of each table, named by the `probabilityColumn` property of its `Table` or `CSV` node:

```jsonc
{ "labels": ["Table"], "properties": { "name": "mathe.assessment", "probabilityColumn": "reliability" } }
```

- Tables without `probabilityColumn`, and NULL values, are certain (probability 1).
- Values must be numeric and within [0, 1], otherwise the task fails.
- For `DISTINCT` and `GROUP BY` queries, the probability is that of the row existing at all, i.e. of at least one of the tuples it was merged from being present.

> Full documentation: **https://datagems-eosc.github.io/ap-explanation/**

---

## Architecture

```mermaid
graph TD
    Client["Client (HTTP)"]
    API["API"]

    Redis["**Redis**<br/>Message Broker<br/>Cache<br/>Lock Manager"]

    PG1["PostgreSQL"]

    Client -->|REST| API
    API -->|dispatch task| Redis

    subgraph Workers["Celery Workers (N)"]
        Worker1["Celery Worker 1"]
        Dots["..."]
        WorkerN["Celery Worker N"]
    end

    Redis -->|consume task| Worker1
    Redis -->|consume task| WorkerN

    Worker1 -->|provenance queries| PG1
    WorkerN -->|provenance queries| PG1
```

By default, the FastAPI process starts an **embedded Celery worker** in a daemon thread — no separate process required. For production scale-out, additional standalone workers can be launched independently (see below).

### Async request flow

```mermaid
sequenceDiagram
    participant Client
    participant API as FastAPI
    participant Redis
    participant Worker as Celery Worker
    participant PG as PostgreSQL + ProvSQL

    Client->>API: POST /api/v1/aps/explanation
    API->>Redis: dispatch explain_task
    Redis->>Worker: consume task

    Worker->>Redis: get(cache_key)
    alt cache hit
        Redis-->>Worker: cached result
        Worker-->>Client: result (no DB work)
    else cache miss
        Worker->>Redis: acquire explain_lock:{db}
        Worker->>PG: annotate tables (kept for later requests)
        opt ?probability=true
            Worker->>PG: set tuple probabilities
        end
        Worker->>PG: compute provenance
        opt ?probability=true
            Worker->>PG: compute result probabilities
        end
        Worker->>Redis: release lock
        Worker->>Redis: set(cache_key, result, ttl=1h)
        Worker-->>Client: result
    end
```

> See the [architecture docs](https://datagems-eosc.github.io/ap-explanation/architecture/) for a detailed breakdown.

---

## Environment Variables

Copy `.env.example` to `.env` and fill in the values.

### PostgreSQL

| Variable | Required | Default | Description |
|---|---|---|---|
| `POSTGRES_USER` | Yes | — | PostgreSQL username |
| `POSTGRES_PASSWORD` | Yes | — | PostgreSQL password |
| `POSTGRES_HOST` | Yes | — | Primary PostgreSQL host |
| `POSTGRES_PORT` | No | `5432` | Primary PostgreSQL port |
| `POSTGRES_TIMESCALE_HOST` | No | — | Fallback PostgreSQL host (e.g. a Timescale instance). If set, the service retries here when the target database is not found on the primary host |
| `POSTGRES_TIMESCALE_PORT` | No | `5433` | Port for the fallback PostgreSQL host |

A role that is not a superuser needs a few grants in each database: see [Database privileges](docs/docs/configuration.md#database-privileges).

### Infrastructure

| Variable | Required | Default | Description |
|---|---|---|---|
| `REDIS_BROKER_URI` | No | `redis://redis:6379/0` | Redis URL used as Celery broker, result backend, cache and distributed lock |
| `USE_EMBEDDED_CELERY_WORKER` | No | `true` | Start a Celery worker inside the FastAPI process. Set to `false` when using standalone workers |
| `WORKER_CONCURRENCY` | No | `2` | Tasks a worker runs at once. See [Queries at once](docs/docs/configuration.md#queries-at-once) |
| `CACHE_TTL_SECONDS` | No | `3600` | How long (seconds) an explanation stays cached, even if the data changes |
| `S3_MOUNT_PATH` | No | `/mnt/s3` | Local path where CSV source files are mounted (used by the CSV data source) |
| `ROOT_PATH` | No | `""` | API root path when behind a reverse proxy |

### Provenance query limits

Set on the provenance query's transaction only, in PostgreSQL's syntax; an empty value leaves the server's setting. See [Configuration](docs/docs/configuration.md#provenance-query-limits).

| Variable | Required | Default | Description |
|---|---|---|---|
| `PROVENANCE_STATEMENT_TIMEOUT` | No | `10min` | `statement_timeout` |
| `PROVENANCE_MAX_MEMORY` | No | `1GB` | `provsql.max_memory` |
| `PROVENANCE_TEMP_FILE_LIMIT` | No | `5GB` | `temp_file_limit` (superuser or `GRANT SET`, skipped otherwise) |
| `PROVENANCE_MAX_PARALLEL_WORKERS` | No | `0` | `max_parallel_workers_per_gather` |
| `PROVENANCE_MAX_AGGREGATED_ROWS` | No | `8000000` | Most rows the aggregates of the queries running at once on a server may receive; a larger query is refused |
| `PROVENANCE_MIN_RESERVED_ROWS` | No | an eighth of the above | Rows of that budget each query reserves at least: bounds the queries running at once on a server |
| `PROVENANCE_PRECHECK_TIMEOUT` | No | `180s` | `statement_timeout` of the plain query run first to count aggregated rows |
| `PROVENANCE_MAX_FORMULA_ROWS` | No | `100` | Most rows of an aggregate's formula returned (`truncated` past it) |

### LLM — Natural-language explanations (optional)

When `LLM_API_BASE` is not set, natural-language explanations are silently disabled and the service falls back to returning only the raw semiring result.

| Variable | Required | Default | Description |
|---|---|---|---|
| `LLM_API_BASE` | No | — | Base URL of an OpenAI-compatible LLM API. If omitted, NL explanations are disabled |
| `LLM_API_MODEL` | If `LLM_API_BASE` set | — | Model name to pass to the LLM API (e.g. `gpt-4o`, `mistral-7b`) |
| `LLM_API_KEY` | No | — | API key for the LLM endpoint. Leave empty for unauthenticated / local endpoints |
| `LLM_SSL_VERIFY` | No | `true` | Set to `false` to disable TLS certificate verification for the LLM endpoint (useful for self-hosted models with self-signed certs) |
| `LLM_TIMEOUT` | No | `300` | Seconds to wait for a completion before giving up. Without it an unresponsive endpoint stalls the explain task for as long as it holds the per-database lock |

### Authentication and authorization (OIDC)

| Variable | Required | Default | Description |
|---|---|---|---|
| `OIDC_ISSUER` | No | — | OIDC issuer URL (e.g. `https://keycloak.example.com/realms/myrealm`). If not set, authentication and authorization are **disabled** and all endpoints are publicly accessible |
| `OIDC_CLIENT_ID` | If `OIDC_ISSUER` set | — | Client ID: the audience tokens must carry, and the service account that looks datasets up in MoMa |
| `OIDC_CLIENT_SECRET` | For dataset lookups | — | Secret of that client, for its client-credentials token |
| `MOMA_URL` | For dataset lookups | — | moma-management base URL (e.g. `http://moma-management-new-service:5000`). Without it, or without the client secret, only admin, curator and system callers may explain an AP |
| `PERMISSIONS_GATEWAY_URL` | No | — | dg-app-api base URL, which answers the caller's dataset grants. If not set, only the token is checked |
| `JWKS_TTL_SECONDS` | No | `300` | How long (seconds) the JWKS public key cache is valid before being refreshed |

When enabled, every endpoint but `/`, `/api/v1/health` and `/api/v1/ready` requires `Authorization: Bearer <token>`:

1. **Token:** signature (RS256, JWKS from `{OIDC_ISSUER}/protocol/openid-connect/certs`), issuer, audience and expiry are checked; `UserId` (`sub`) and `ClientId` (`azp`) are bound to the request's logs. The caller needs a DataGEMS realm role (`realm_access.roles`): `dg_user`, `dg_dataset-uploader`, `dg_dataset-curator`, `dg_admin` or `dg_system`.
2. **Explaining an AP** (`POST /api/v1/aps/explanation[/{semiring}]`) returns rows of the dataset the AP reads, so it needs the `dg_ds-download` grant on that dataset. The service asks MoMa, as its own service account, which datasets hold the AP's `RelationalDatabase` / `CsvSet` node, then asks the gateway whether the caller holds the grant. `dg_admin`, `dg_dataset-curator` and `dg_system` skip both. A node MoMa does not know is for them only.
3. **Reading a task** (`GET /api/v1/aps/explanation/{task_id}`): only its submitter, or an admin, curator or system caller. Anyone else gets `404`.

The error responses are listed in [Error codes](docs/docs/error-codes.md).

---

## Quick Start

The repository ships a [Dev Container](https://containers.dev/) that provides Python, Redis, and a ProvSQL-enabled PostgreSQL instance out of the box.

```bash
# 1. Open in VS Code Dev Container (recommended)
#    → or run locally after installing uv

# 2. Install all dependencies (including dev/test groups)
uv sync --all-groups

# 3. Copy and edit environment variables
cp .env.example .env

# 4. Start the service (embedded Celery worker starts automatically)
uv run ap_explanation/main.py
```

The API is then available at `http://localhost:5000`. Interactive docs at `http://localhost:5000/docs`.

### Running a standalone Celery worker

For scale-out or to run the worker separately from the API (it runs `WORKER_CONCURRENCY` tasks at once, unless given `--concurrency`):

```bash
docker run --rm \
  --env-file .env \
  ap-explanation:prod \
  uv run celery -A ap_explanation.celery_app:celery_app worker --loglevel=info
```

### Running tests

```bash
pytest tests/
```

Tests use `testcontainers` to spin up a PostgreSQL + ProvSQL instance automatically — no manual setup needed.

## Health & Readiness

| Endpoint | Description |
|---|---|
| `GET /api/v1/health` | Liveness check — returns `{"status": "ok", "version": "<release tag>"}` |
| `GET /api/v1/ready` | Readiness check — verifies Redis is reachable (returns 503 if not) |

---

## Documentation

Full documentation (architecture, configuration, API reference, troubleshooting):  
**https://datagems-eosc.github.io/ap-explanation/**
