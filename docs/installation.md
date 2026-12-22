# Installation Guide

## Prerequisites

- **Node.js** 20+ ([download](https://nodejs.org/))
- **pnpm** 9+ (`corepack enable` or `npm install -g pnpm`)
- **Docker** (optional — for Redis/Postgres backends)

---

## Quick Install

The `@modulq` packages are not published to npm, so clone and build the repository, then add them to an app inside the workspace:

```bash
git clone https://github.com/DragonUncaged/modulq.git
cd modulq && pnpm install && pnpm build

mkdir examples/my-app && cd examples/my-app
npm init -y && npm pkg set type=module
```

Run the `pnpm add --workspace` commands below from that app folder. They link the packages you built and never fetch them from a registry.

### Core Only (zero dependencies)

```bash
pnpm add --workspace @modulq/core @modulq/backend-sqlite
```

This gets you a fully working job queue with SQLite — no Redis, no Docker, nothing else needed.

### With Redis Backend

```bash
pnpm add --workspace @modulq/core @modulq/backend-redis
# Requires Redis running (Docker or native)
docker run -d -p 6379:6379 redis:7-alpine
```

### With Postgres Backend

```bash
pnpm add --workspace @modulq/core @modulq/backend-postgres
# Requires PostgreSQL running
docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=modulq postgres:16-alpine
```

---

## Plugin Installation

Install only what you need. Every plugin is a separate workspace package:

### Scheduling & Priority

```bash
pnpm add --workspace @modulq/plugin-scheduler          # Delayed jobs + cron
pnpm add --workspace @modulq/plugin-deadline-priority   # Auto-boost priority near deadline
```

### Workflows & Orchestration

```bash
pnpm add --workspace @modulq/plugin-workflows           # DAG workflow engine
pnpm add --workspace @modulq/plugin-saga                # Saga compensation (undo on failure)
pnpm add --workspace @modulq/plugin-job-fusion          # Auto-batch identical jobs
```

### Reliability

```bash
pnpm add --workspace @modulq/plugin-crash-recovery      # Write-ahead log + recovery
pnpm add --workspace @modulq/plugin-exactly-once        # Idempotency key dedup
pnpm add --workspace @modulq/plugin-circuit-breaker     # Per-dependency circuit breakers
pnpm add --workspace @modulq/plugin-backpressure        # Adaptive load shedding
```

### Multi-Tenancy

```bash
pnpm add --workspace @modulq/plugin-tenancy             # Fair scheduling + rate limiting
```

### Observability

```bash
pnpm add --workspace @modulq/plugin-otel-tracing        # OpenTelemetry distributed tracing
pnpm add --workspace @modulq/plugin-metrics             # Prometheus metrics
pnpm add --workspace @modulq/plugin-audit-log           # Hash-chained audit log
pnpm add --workspace @modulq/dashboard                  # Web dashboard (API + React UI)
```

### Schema & Data

```bash
pnpm add --workspace @modulq/plugin-schema-versioning   # Versioned payloads with Zod migration
```

### Transport (Polyglot Workers)

```bash
pnpm add --workspace @modulq/plugin-grpc-workers        # gRPC transport
pnpm add --workspace @modulq/plugin-http-workers        # HTTP/REST transport
```

### Testing

```bash
pnpm add --workspace @modulq/plugin-chaos               # Chaos testing / failure injection
```

### Sync

```bash
pnpm add --workspace @modulq/plugin-offline-sync        # Offline-first with sync
```

### CLI Tools

```bash
# From the repo root: migrate, audit and replay commands
node packages/cli/dist/index.js --help
```

---

## Preset Bundles

Instead of picking plugins one by one, use presets:

### Lite (single server, zero infra)

```bash
pnpm add --workspace @modulq/core @modulq/backend-sqlite @modulq/plugin-scheduler @modulq/plugin-crash-recovery
```

```ts
import { Modulq, presets } from '@modulq/core'
const q = Modulq.from(presets.lite)
```

### SaaS (multi-tenant production)

```bash
pnpm add --workspace @modulq/core @modulq/backend-redis @modulq/plugin-tenancy @modulq/plugin-workflows @modulq/plugin-saga @modulq/plugin-circuit-breaker @modulq/plugin-backpressure @modulq/dashboard @modulq/plugin-metrics
```

```ts
const q = Modulq.from(presets.saas)
```

### Enterprise (compliance-ready)

```bash
pnpm add --workspace @modulq/core @modulq/backend-postgres @modulq/plugin-tenancy @modulq/plugin-workflows @modulq/plugin-saga @modulq/plugin-exactly-once @modulq/plugin-audit-log @modulq/plugin-otel-tracing @modulq/plugin-schema-versioning @modulq/plugin-circuit-breaker @modulq/plugin-backpressure @modulq/dashboard @modulq/plugin-metrics
```

```ts
const q = Modulq.from(presets.enterprise)
```

---

## Development Setup (Contributing)

Clone and set up the monorepo:

```bash
git clone https://github.com/DragonUncaged/modulq.git
cd modulq
pnpm install
pnpm build
pnpm test
```

### With Docker (for Redis + Postgres tests)

```bash
REDIS_PORT=16379 POSTGRES_PORT=15432 POSTGRES_USER=modulq POSTGRES_PASSWORD=modulq POSTGRES_DB=modulq \
  docker compose -p modulq-integration up --wait redis postgres &&
  REDIS_URL=redis://127.0.0.1:16379 \
  POSTGRES_URL=postgres://modulq:modulq@127.0.0.1:15432/modulq \
  pnpm test
```

Point these variables at disposable test servers. The Postgres suite creates a unique
throwaway schema, truncates only its fixture tables between tests, and drops the schema
after the suite. The role in `POSTGRES_URL` needs the `CREATE` privilege on that database
to create the schema.

Remove the disposable containers and their volumes when finished.

```bash
docker compose -p modulq-integration down --volumes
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
npx tsx _perf.ts             # quick Modulq vs BullMQ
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
docker build -t modulq .

# Run with Redis
docker run -d --name modulq \
  -e REDIS_URL=redis://redis:6379 \
  -e DASHBOARD_PORT=4000 \
  -p 4000:4000 \
  modulq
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
      POSTGRES_DB: modulq
      POSTGRES_USER: modulq
      POSTGRES_PASSWORD: modulq

  modulq:
    build: .
    ports: ["4000:4000"]
    environment:
      REDIS_URL: redis://redis:6379
      DATABASE_URL: postgres://modulq:modulq@postgres:5432/modulq
      DASHBOARD_PORT: 4000
    depends_on: [redis, postgres]
```

---

## Verify Installation

```ts
import { Modulq } from '@modulq/core'
import { sqlite } from '@modulq/backend-sqlite'

const q = new Modulq()
q.use(sqlite({ path: ':memory:' }))
q.handle('test', async () => ({ working: true }))
await q.start()

const id = await q.enqueue('test', { hello: 'world' })
console.log('Enqueued:', id)

const ok = await q.processNext('test')
console.log('Processed:', ok) // true

await q.stop()
console.log('Modulq is working!')
```

---

## All Packages Reference

| Package | Description | Install |
|---------|-------------|---------|
| `@modulq/core` | Core kernel | `pnpm add --workspace @modulq/core` |
| `@modulq/backend-sqlite` | SQLite backend | `pnpm add --workspace @modulq/backend-sqlite` |
| `@modulq/backend-redis` | Redis backend | `pnpm add --workspace @modulq/backend-redis` |
| `@modulq/backend-postgres` | PostgreSQL backend | `pnpm add --workspace @modulq/backend-postgres` |
| `@modulq/plugin-scheduler` | Delayed + cron | `pnpm add --workspace @modulq/plugin-scheduler` |
| `@modulq/plugin-deadline-priority` | Dynamic priority | `pnpm add --workspace @modulq/plugin-deadline-priority` |
| `@modulq/plugin-workflows` | DAG workflows | `pnpm add --workspace @modulq/plugin-workflows` |
| `@modulq/plugin-saga` | Saga compensation | `pnpm add --workspace @modulq/plugin-saga` |
| `@modulq/plugin-job-fusion` | Auto-batching | `pnpm add --workspace @modulq/plugin-job-fusion` |
| `@modulq/plugin-tenancy` | Multi-tenant | `pnpm add --workspace @modulq/plugin-tenancy` |
| `@modulq/plugin-circuit-breaker` | Circuit breakers | `pnpm add --workspace @modulq/plugin-circuit-breaker` |
| `@modulq/plugin-backpressure` | Backpressure | `pnpm add --workspace @modulq/plugin-backpressure` |
| `@modulq/plugin-exactly-once` | Idempotency | `pnpm add --workspace @modulq/plugin-exactly-once` |
| `@modulq/plugin-crash-recovery` | WAL recovery | `pnpm add --workspace @modulq/plugin-crash-recovery` |
| `@modulq/plugin-otel-tracing` | OTel tracing | `pnpm add --workspace @modulq/plugin-otel-tracing` |
| `@modulq/plugin-metrics` | Prometheus | `pnpm add --workspace @modulq/plugin-metrics` |
| `@modulq/plugin-audit-log` | Audit log | `pnpm add --workspace @modulq/plugin-audit-log` |
| `@modulq/plugin-schema-versioning` | Schema versions | `pnpm add --workspace @modulq/plugin-schema-versioning` |
| `@modulq/plugin-grpc-workers` | gRPC transport | `pnpm add --workspace @modulq/plugin-grpc-workers` |
| `@modulq/plugin-http-workers` | HTTP transport | `pnpm add --workspace @modulq/plugin-http-workers` |
| `@modulq/plugin-chaos` | Chaos testing | `pnpm add --workspace @modulq/plugin-chaos` |
| `@modulq/plugin-offline-sync` | Offline sync | `pnpm add --workspace @modulq/plugin-offline-sync` |
| `@modulq/dashboard` | Dashboard | `pnpm add --workspace @modulq/dashboard` |
| `@modulq/cli` | CLI tools | `node packages/cli/dist/index.js` |
