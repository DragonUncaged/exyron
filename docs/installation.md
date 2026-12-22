# Installation Guide

## Prerequisites

- **Node.js** 20+ ([download](https://nodejs.org/))
- **pnpm** 9+ (`corepack enable` or `npm install -g pnpm`)
- **Docker** (optional — for Redis/Postgres backends)

---

## Quick Install (npm)

### Core Only (zero dependencies)

```bash
npm install @modulq/core @modulq/backend-sqlite
```

This gets you a fully working job queue with SQLite — no Redis, no Docker, nothing else needed.

### With Redis Backend

```bash
npm install @modulq/core @modulq/backend-redis
# Requires Redis running (Docker or native)
docker run -d -p 6379:6379 redis:7-alpine
```

### With Postgres Backend

```bash
npm install @modulq/core @modulq/backend-postgres
# Requires PostgreSQL running
docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=modulq postgres:16-alpine
```

---

## Plugin Installation

Install only what you need. Every plugin is a separate npm package:

### Scheduling & Priority

```bash
npm install @modulq/plugin-scheduler          # Delayed jobs + cron
npm install @modulq/plugin-deadline-priority   # Auto-boost priority near deadline
```

### Workflows & Orchestration

```bash
npm install @modulq/plugin-workflows           # DAG workflow engine
npm install @modulq/plugin-saga                # Saga compensation (undo on failure)
npm install @modulq/plugin-job-fusion          # Auto-batch identical jobs
```

### Reliability

```bash
npm install @modulq/plugin-crash-recovery      # Write-ahead log + recovery
npm install @modulq/plugin-exactly-once        # Idempotency key dedup
npm install @modulq/plugin-circuit-breaker     # Per-dependency circuit breakers
npm install @modulq/plugin-backpressure        # Adaptive load shedding
```

### Multi-Tenancy

```bash
npm install @modulq/plugin-tenancy             # Fair scheduling + rate limiting
```

### Observability

```bash
npm install @modulq/plugin-otel-tracing        # OpenTelemetry distributed tracing
npm install @modulq/plugin-metrics             # Prometheus metrics
npm install @modulq/plugin-audit-log           # Hash-chained audit log
npm install @modulq/dashboard                  # Web dashboard (API + React UI)
```

### Schema & Data

```bash
npm install @modulq/plugin-schema-versioning   # Versioned payloads with Zod migration
```

### Transport (Polyglot Workers)

```bash
npm install @modulq/plugin-grpc-workers        # gRPC transport
npm install @modulq/plugin-http-workers        # HTTP/REST transport
```

### Testing

```bash
npm install @modulq/plugin-chaos               # Chaos testing / failure injection
```

### Sync

```bash
npm install @modulq/plugin-offline-sync        # Offline-first with sync
```

### CLI Tools

```bash
npm install -g @modulq/cli                     # modulq migrate/audit/replay
```

---

## Preset Bundles

Instead of picking plugins one by one, use presets:

### Lite (single server, zero infra)

```bash
npm install @modulq/core @modulq/backend-sqlite @modulq/plugin-scheduler @modulq/plugin-crash-recovery
```

```ts
import { Modulq, presets } from '@modulq/core'
const q = Modulq.from(presets.lite)
```

### SaaS (multi-tenant production)

```bash
npm install @modulq/core @modulq/backend-redis @modulq/plugin-tenancy @modulq/plugin-workflows @modulq/plugin-saga @modulq/plugin-circuit-breaker @modulq/plugin-backpressure @modulq/dashboard @modulq/plugin-metrics
```

```ts
const q = Modulq.from(presets.saas)
```

### Enterprise (compliance-ready)

```bash
npm install @modulq/core @modulq/backend-postgres @modulq/plugin-tenancy @modulq/plugin-workflows @modulq/plugin-saga @modulq/plugin-exactly-once @modulq/plugin-audit-log @modulq/plugin-otel-tracing @modulq/plugin-schema-versioning @modulq/plugin-circuit-breaker @modulq/plugin-backpressure @modulq/dashboard @modulq/plugin-metrics
```

```ts
const q = Modulq.from(presets.enterprise)
```

---

## Development Setup (Contributing)

Clone and set up the monorepo:

```bash
git clone https://github.com/ayush-jadaun/modulq.git
cd modulq
pnpm install
pnpm build
pnpm test
```

### With Docker (for Redis + Postgres tests)

```bash
docker-compose up -d
export REDIS_URL=redis://localhost:6379
export POSTGRES_URL=postgres://modulq:modulq@localhost:5432/modulq
pnpm test                    # all tests including Redis/Postgres integration
```

The Redis and Postgres tests write to the servers these variables name, and the Postgres tests
truncate the queue tables, so point them at disposable databases.

```bash
unset REDIS_URL POSTGRES_URL # skip the Redis/Postgres tests again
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
| `@modulq/core` | Core kernel | `npm i @modulq/core` |
| `@modulq/backend-sqlite` | SQLite backend | `npm i @modulq/backend-sqlite` |
| `@modulq/backend-redis` | Redis backend | `npm i @modulq/backend-redis` |
| `@modulq/backend-postgres` | PostgreSQL backend | `npm i @modulq/backend-postgres` |
| `@modulq/plugin-scheduler` | Delayed + cron | `npm i @modulq/plugin-scheduler` |
| `@modulq/plugin-deadline-priority` | Dynamic priority | `npm i @modulq/plugin-deadline-priority` |
| `@modulq/plugin-workflows` | DAG workflows | `npm i @modulq/plugin-workflows` |
| `@modulq/plugin-saga` | Saga compensation | `npm i @modulq/plugin-saga` |
| `@modulq/plugin-job-fusion` | Auto-batching | `npm i @modulq/plugin-job-fusion` |
| `@modulq/plugin-tenancy` | Multi-tenant | `npm i @modulq/plugin-tenancy` |
| `@modulq/plugin-circuit-breaker` | Circuit breakers | `npm i @modulq/plugin-circuit-breaker` |
| `@modulq/plugin-backpressure` | Backpressure | `npm i @modulq/plugin-backpressure` |
| `@modulq/plugin-exactly-once` | Idempotency | `npm i @modulq/plugin-exactly-once` |
| `@modulq/plugin-crash-recovery` | WAL recovery | `npm i @modulq/plugin-crash-recovery` |
| `@modulq/plugin-otel-tracing` | OTel tracing | `npm i @modulq/plugin-otel-tracing` |
| `@modulq/plugin-metrics` | Prometheus | `npm i @modulq/plugin-metrics` |
| `@modulq/plugin-audit-log` | Audit log | `npm i @modulq/plugin-audit-log` |
| `@modulq/plugin-schema-versioning` | Schema versions | `npm i @modulq/plugin-schema-versioning` |
| `@modulq/plugin-grpc-workers` | gRPC transport | `npm i @modulq/plugin-grpc-workers` |
| `@modulq/plugin-http-workers` | HTTP transport | `npm i @modulq/plugin-http-workers` |
| `@modulq/plugin-chaos` | Chaos testing | `npm i @modulq/plugin-chaos` |
| `@modulq/plugin-offline-sync` | Offline sync | `npm i @modulq/plugin-offline-sync` |
| `@modulq/dashboard` | Dashboard | `npm i @modulq/dashboard` |
| `@modulq/cli` | CLI tools | `npm i -g @modulq/cli` |
