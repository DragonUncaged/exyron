# Installation Guide

## Prerequisites

- **Node.js** 20+ ([download](https://nodejs.org/))
- **pnpm** 9+ (`corepack enable` or `npm install -g pnpm`)
- **Docker** (optional — for Redis/Postgres backends)

---

## Quick Install

The `@exyron` packages are not published to npm, so clone and build the repository, then add them to an app inside the workspace:

```bash
git clone https://github.com/DragonUncaged/exyron.git
cd exyron && pnpm install && pnpm build

mkdir examples/my-app && cd examples/my-app
npm init -y && npm pkg set type=module
```

Run the `pnpm add --workspace` commands below from that app folder. They link the packages you built and never fetch them from a registry.

### Core Only (zero dependencies)

```bash
pnpm add --workspace @exyron/core @exyron/backend-sqlite
```

This gets you a fully working job queue with SQLite — no Redis, no Docker, nothing else needed.

### With Redis Backend

```bash
pnpm add --workspace @exyron/core @exyron/backend-redis
# Requires Redis running (Docker or native)
docker run -d -p 6379:6379 redis:7-alpine
```

### With Postgres Backend

```bash
pnpm add --workspace @exyron/core @exyron/backend-postgres
# Requires PostgreSQL 13 or later running
docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=exyron postgres:16-alpine
```

---

## Plugin Installation

Install only what you need. Every plugin is a separate workspace package:

### Scheduling & Priority

```bash
pnpm add --workspace @exyron/plugin-scheduler          # Delayed jobs + cron
pnpm add --workspace @exyron/plugin-deadline-priority   # Auto-boost priority near deadline
```

### Workflows & Orchestration

```bash
pnpm add --workspace @exyron/plugin-workflows           # DAG workflow engine
pnpm add --workspace @exyron/plugin-saga                # Saga compensation (undo on failure)
pnpm add --workspace @exyron/plugin-job-fusion          # Auto-batch identical jobs
```

### Reliability

```bash
pnpm add --workspace @exyron/plugin-crash-recovery      # Write-ahead log + recovery
pnpm add --workspace @exyron/plugin-exactly-once        # Idempotency key dedup
pnpm add --workspace @exyron/plugin-circuit-breaker     # Per-dependency circuit breakers
pnpm add --workspace @exyron/plugin-backpressure        # Adaptive load shedding
```

### Multi-Tenancy

```bash
pnpm add --workspace @exyron/plugin-tenancy             # Fair scheduling + rate limiting
```

### Observability

```bash
pnpm add --workspace @exyron/plugin-otel-tracing        # OpenTelemetry distributed tracing
pnpm add --workspace @exyron/plugin-metrics             # Prometheus metrics
pnpm add --workspace @exyron/plugin-audit-log           # Hash-chained audit log
pnpm add --workspace @exyron/dashboard                  # Web dashboard (API + React UI)
```

### Schema & Data

```bash
pnpm add --workspace @exyron/plugin-schema-versioning   # Versioned payloads with Zod migration
```

### Transport (Polyglot Workers)

```bash
pnpm add --workspace @exyron/plugin-grpc-workers        # gRPC transport
pnpm add --workspace @exyron/plugin-http-workers        # HTTP/REST transport
```

### Testing

```bash
pnpm add --workspace @exyron/plugin-chaos               # Chaos testing / failure injection
```

### Sync

```bash
pnpm add --workspace @exyron/plugin-offline-sync        # Offline-first with sync
```

### CLI Tools

```bash
# From the repo root: inspect queues and jobs, retry failed jobs, replay dead letters
node packages/cli/dist/index.js --help
```

See [Command-Line Tool](cli.md) for the commands.

---

## Preset Bundles

Instead of picking plugins one by one, use presets:

### Lite (single server, zero infra)

```bash
pnpm add --workspace @exyron/core @exyron/backend-sqlite @exyron/plugin-scheduler @exyron/plugin-crash-recovery
```

```ts
import { Exyron, presets } from '@exyron/core'
const q = Exyron.from(presets.lite)
```

### SaaS (multi-tenant production)

```bash
pnpm add --workspace @exyron/core @exyron/backend-redis @exyron/plugin-tenancy @exyron/plugin-workflows @exyron/plugin-saga @exyron/plugin-circuit-breaker @exyron/plugin-backpressure @exyron/dashboard @exyron/plugin-metrics
```

```ts
const q = Exyron.from(presets.saas)
```

### Enterprise (compliance-ready)

```bash
pnpm add --workspace @exyron/core @exyron/backend-postgres @exyron/plugin-tenancy @exyron/plugin-workflows @exyron/plugin-saga @exyron/plugin-exactly-once @exyron/plugin-audit-log @exyron/plugin-otel-tracing @exyron/plugin-schema-versioning @exyron/plugin-circuit-breaker @exyron/plugin-backpressure @exyron/dashboard @exyron/plugin-metrics
```

```ts
const q = Exyron.from(presets.enterprise)
```

---

## Development Setup (Contributing)

Clone and set up the monorepo:

```bash
git clone https://github.com/DragonUncaged/exyron.git
cd exyron
pnpm install
pnpm build
pnpm test
```

### With Docker (for Redis + Postgres tests)

```bash
REDIS_PORT=16379 POSTGRES_PORT=15432 POSTGRES_USER=exyron POSTGRES_PASSWORD=exyron POSTGRES_DB=exyron \
  docker compose -p exyron-integration up --wait redis postgres &&
  until docker compose -p exyron-integration exec postgres pg_isready -h 127.0.0.1 -U exyron; do sleep 1; done &&
  REDIS_URL=redis://127.0.0.1:16379 \
  POSTGRES_URL=postgres://exyron:exyron@127.0.0.1:15432/exyron \
  pnpm test
```

On its first start, the Postgres image sets up the database with a server that listens only on
a Unix socket. The health check behind `--wait` accepts that one, so the recipe also waits for
the TCP port the tests use.

Point these variables at disposable test servers. The Postgres suite creates a unique
throwaway schema, truncates only its fixture tables between tests, and drops the schema
after the suite. The role in `POSTGRES_URL` needs the `CREATE` privilege on that database
to create the schema.

Remove the disposable containers and their volumes when finished.

```bash
docker compose -p exyron-integration down --volumes
```

### Without Docker (SQLite only)

```bash
pnpm test                    # Redis/Postgres tests skip when the variables are unset
```

### Run Benchmarks

```bash
docker-compose up -d         # need Redis for comparison
cd benchmarks
npx tsx run.ts               # full benchmark suite
npx tsx _perf.ts             # quick Exyron vs BullMQ
npx tsx feature-comparison.ts # feature-by-feature comparison
npx tsx unique-features-test.ts # test all unique features
```

### Run Dashboard Demo

```bash
cd examples/dashboard-demo
npx tsx index.ts
# Open http://localhost:4000
```

### Run Any Example

```bash
cd examples/01-basic-queue
npx tsx index.ts
```

---

## Docker Production Deployment

```bash
# Build production image
docker build -t exyron .

# Run with Redis
docker run -d --name exyron \
  -e REDIS_URL=redis://redis:6379 \
  -e DASHBOARD_PORT=4000 \
  -p 4000:4000 \
  exyron
```

### Docker Compose (full stack)

```yaml
services:
  redis:
    image: redis:7-alpine
    ports: ["6379:6379"]

  postgres:
    image: postgres:16-alpine
    ports: ["5432:5432"]
    environment:
      POSTGRES_DB: exyron
      POSTGRES_USER: exyron
      POSTGRES_PASSWORD: exyron

  exyron:
    build: .
    ports: ["4000:4000"]
    environment:
      REDIS_URL: redis://redis:6379
      DATABASE_URL: postgres://exyron:exyron@postgres:5432/exyron
      DASHBOARD_PORT: 4000
    depends_on: [redis, postgres]
```

---

## Verify Installation

```ts
import { Exyron } from '@exyron/core'
import { sqlite } from '@exyron/backend-sqlite'

const q = new Exyron()
q.use(sqlite({ path: ':memory:' }))
q.handle('test', async () => ({ working: true }))
await q.start()

const id = await q.enqueue('test', { hello: 'world' })
console.log('Enqueued:', id)

const ok = await q.processNext('test')
console.log('Processed:', ok) // true

await q.stop()
console.log('Exyron is working!')
```

---

## All Packages Reference

| Package | Description | Install |
|---------|-------------|---------|
| `@exyron/core` | Core kernel | `pnpm add --workspace @exyron/core` |
| `@exyron/backend-sqlite` | SQLite backend | `pnpm add --workspace @exyron/backend-sqlite` |
| `@exyron/backend-redis` | Redis backend | `pnpm add --workspace @exyron/backend-redis` |
| `@exyron/backend-postgres` | PostgreSQL backend | `pnpm add --workspace @exyron/backend-postgres` |
| `@exyron/plugin-scheduler` | Delayed + cron | `pnpm add --workspace @exyron/plugin-scheduler` |
| `@exyron/plugin-deadline-priority` | Dynamic priority | `pnpm add --workspace @exyron/plugin-deadline-priority` |
| `@exyron/plugin-workflows` | DAG workflows | `pnpm add --workspace @exyron/plugin-workflows` |
| `@exyron/plugin-saga` | Saga compensation | `pnpm add --workspace @exyron/plugin-saga` |
| `@exyron/plugin-job-fusion` | Auto-batching | `pnpm add --workspace @exyron/plugin-job-fusion` |
| `@exyron/plugin-tenancy` | Multi-tenant | `pnpm add --workspace @exyron/plugin-tenancy` |
| `@exyron/plugin-circuit-breaker` | Circuit breakers | `pnpm add --workspace @exyron/plugin-circuit-breaker` |
| `@exyron/plugin-backpressure` | Backpressure | `pnpm add --workspace @exyron/plugin-backpressure` |
| `@exyron/plugin-exactly-once` | Idempotency | `pnpm add --workspace @exyron/plugin-exactly-once` |
| `@exyron/plugin-crash-recovery` | WAL recovery | `pnpm add --workspace @exyron/plugin-crash-recovery` |
| `@exyron/plugin-otel-tracing` | OTel tracing | `pnpm add --workspace @exyron/plugin-otel-tracing` |
| `@exyron/plugin-metrics` | Prometheus | `pnpm add --workspace @exyron/plugin-metrics` |
| `@exyron/plugin-audit-log` | Audit log | `pnpm add --workspace @exyron/plugin-audit-log` |
| `@exyron/plugin-schema-versioning` | Schema versions | `pnpm add --workspace @exyron/plugin-schema-versioning` |
| `@exyron/plugin-grpc-workers` | gRPC transport | `pnpm add --workspace @exyron/plugin-grpc-workers` |
| `@exyron/plugin-http-workers` | HTTP transport | `pnpm add --workspace @exyron/plugin-http-workers` |
| `@exyron/plugin-chaos` | Chaos testing | `pnpm add --workspace @exyron/plugin-chaos` |
| `@exyron/plugin-offline-sync` | Offline sync | `pnpm add --workspace @exyron/plugin-offline-sync` |
| `@exyron/dashboard` | Dashboard | `pnpm add --workspace @exyron/dashboard` |
| `@exyron/cli` | CLI tools | `node packages/cli/dist/index.js` |
