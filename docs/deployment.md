# Deployment Guide

## Publishing to npm (using Bumpcraft)

Exyron uses [Bumpcraft](https://www.npmjs.com/package/bumpcraft) for semantic versioning and releases.

### Prerequisites

- npm account at [npmjs.com](https://npmjs.com)
- Create organization `exyron` for `@exyron/*` scoped packages
- Add `NPM_TOKEN` to your GitHub repo secrets (Settings → Secrets → Actions)

### Release Flow

```bash
# Preview what would happen (no changes made)
pnpm release:dry

# Validate commits and see next version
pnpm release:preview

# Publish for real
pnpm release
```

Bumpcraft reads your Conventional Commits (`feat:`, `fix:`, `perf:`, etc.) and automatically:
1. Determines bump type (major/minor/patch)
2. Updates `package.json` versions
3. Generates/updates `CHANGELOG.md`
4. Creates a git tag
5. Publishes to npm

### Automated Publishing (CI)

On every push to `main`, GitHub Actions runs `.github/workflows/publish.yml`:
1. Install → Build → Test (with Redis + Postgres services)
2. `npx bumpcraft release` — auto-publishes if there are releasable commits

### Manual Publishing

```bash
# Login to npm
npm login

# Build and test first
pnpm build && pnpm test

# Publish each package
cd packages/core && npm publish --access public
cd ../backend-sqlite && npm publish --access public
cd ../backend-redis && npm publish --access public
# ... repeat for each package
```

---

## Deploying Exyron in Your Application

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](installation.md#quick-install) first.

### Minimal Setup (SQLite, single server)

Best for: prototyping, small apps, single-server deployments.

```bash
pnpm add --workspace @exyron/core @exyron/backend-sqlite
```

```ts
import { Exyron } from '@exyron/core'
import { sqlite } from '@exyron/backend-sqlite'

const q = new Exyron()
q.use(sqlite({ path: './data/jobs.db' }))  // persistent file

q.handle('email.send', async (ctx) => {
  await sendEmail(ctx.job.payload)
  return { sent: true }
})

await q.start()
q.startWorker('email.send', { concurrency: 5 })

// Graceful shutdown (see "Shutdown and Pausing" below)
q.stopOnSignals({ onStopped: () => process.exit(0) })
```

### Production Setup (Redis)

Best for: multi-server, high throughput, distributed workers.

```bash
pnpm add --workspace @exyron/core @exyron/backend-redis @exyron/plugin-scheduler @exyron/plugin-crash-recovery @exyron/dashboard
```

```ts
import { Exyron } from '@exyron/core'
import { redis } from '@exyron/backend-redis'
import { scheduler } from '@exyron/plugin-scheduler'
import { crashRecovery } from '@exyron/plugin-crash-recovery'
import { dashboard } from '@exyron/dashboard'

const q = new Exyron()
q.use(redis({ url: process.env.REDIS_URL }))
q.use(scheduler())
q.use(crashRecovery({ walPath: './data/exyron.wal' }))
q.use(dashboard({ port: 4000, getBackend: () => (q as any).backend }))

q.handle('order.process', async (ctx) => { /* ... */ })

await q.start()
q.startWorker('order.process', { concurrency: 10 })

console.log('Dashboard: http://localhost:4000')
```

### Docker Deployment

```bash
docker build -t exyron-app .
docker run -d \
  -e REDIS_URL=redis://redis:6379 \
  -e DASHBOARD_PORT=4000 \
  -p 4000:4000 \
  exyron-app
```

### Docker Compose (Full Stack)

```yaml
version: '3.8'
services:
  redis:
    image: redis:7-alpine
    ports: ['6379:6379']
    volumes: ['redis_data:/data']

  postgres:
    image: postgres:16-alpine
    ports: ['5432:5432']
    environment:
      POSTGRES_DB: exyron
      POSTGRES_USER: exyron
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    volumes: ['pg_data:/var/lib/postgresql/data']

  jaeger:
    image: jaegertracing/all-in-one:latest
    ports:
      - '16686:16686'  # UI
      - '4318:4318'    # OTLP HTTP

  app:
    build: .
    ports: ['4000:4000']
    environment:
      REDIS_URL: redis://redis:6379
      DATABASE_URL: postgres://exyron:${POSTGRES_PASSWORD}@postgres:5432/exyron
      DASHBOARD_PORT: 4000
      JAEGER_ENDPOINT: http://jaeger:4318
    depends_on: [redis, postgres, jaeger]

  worker:
    build: .
    command: node worker.js
    environment:
      REDIS_URL: redis://redis:6379
    depends_on: [redis]
    deploy:
      replicas: 3  # scale workers independently

volumes:
  redis_data:
  pg_data:
```

### Kubernetes

**Deployment (API + Dashboard):**
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: exyron-api
spec:
  replicas: 2
  selector:
    matchLabels:
      app: exyron-api
  template:
    metadata:
      labels:
        app: exyron-api
    spec:
      containers:
        - name: api
          image: your-registry/exyron-app:latest
          ports:
            - containerPort: 4000
          env:
            - name: REDIS_URL
              valueFrom:
                secretKeyRef:
                  name: exyron-secrets
                  key: redis-url
            - name: DASHBOARD_PORT
              value: '4000'
          livenessProbe:
            httpGet:
              path: /api/health
              port: 4000
            initialDelaySeconds: 10
          readinessProbe:
            httpGet:
              path: /api/health
              port: 4000
---
apiVersion: v1
kind: Service
metadata:
  name: exyron-api
spec:
  selector:
    app: exyron-api
  ports:
    - port: 4000
      targetPort: 4000
```

**Worker Deployment (autoscale based on queue depth):**
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: exyron-worker
spec:
  replicas: 3
  selector:
    matchLabels:
      app: exyron-worker
  template:
    spec:
      containers:
        - name: worker
          image: your-registry/exyron-app:latest
          command: ['node', 'worker.js']
          env:
            - name: REDIS_URL
              valueFrom:
                secretKeyRef:
                  name: exyron-secrets
                  key: redis-url
            - name: WORKER_CONCURRENCY
              value: '10'
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: exyron-worker-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: exyron-worker
  minReplicas: 1
  maxReplicas: 20
  metrics:
    - type: External
      external:
        metric:
          name: exyron_queue_depth
        target:
          type: AverageValue
          averageValue: '100'
```

### Serverless (AWS Lambda / Cloud Functions)

For serverless, use `processNext()` instead of `startWorker()`:

```ts
// handler.ts — Lambda function triggered by SQS/EventBridge/cron
import { Exyron } from '@exyron/core'
import { redis } from '@exyron/backend-redis'

const q = new Exyron()
q.use(redis({ url: process.env.REDIS_URL }))
q.handle('task', async (ctx) => { /* process */ })

export async function handler() {
  await q.start()

  // Process up to 10 jobs per invocation
  let processed = 0
  while (processed < 10) {
    const ok = await q.processNext('task')
    if (!ok) break  // queue empty
    processed++
  }

  await q.stop()
  return { processed }
}
```

---

## Shutdown and Pausing

### Shutting down

`q.stop()` takes no new jobs, puts fetched jobs that never started back in their queue, waits for running handlers, then disconnects.

```ts
const result = await q.stop({ timeout: 10_000 }) // milliseconds; default 25_000
// { finished: 3, returned: 1, timedOut: 1, stranded: 0, errors: [] }
```

The default of 25 seconds fits inside the 30 seconds Kubernetes allows. Docker allows only 10, so lower the limit there or raise `--stop-timeout`. `timeout: Infinity` waits for as long as the handlers take.

Each stop call measures its handler deadline from the time of that call. Outstanding fetches get a separate storage grace period of up to five seconds. If a fetch exceeds those five seconds, `stop()` reports `STORAGE_TIMEOUT` in `errors`. If the fetch answers after storage disconnects, its jobs stay active until the same process starts again and returns them, or until a worker of the queue puts them back because no process has confirmed holding them for 60 seconds. If startup is still underway, shutdown gives it up to five seconds before proceeding.

When the handler deadline passes, jobs still running go back to the queue and use up one attempt. Jobs that were fetched or are waiting in process middleware keep their attempts, and their handlers cannot start after the jobs are returned. Exyron ignores a late handler's outcome. SQLite, Redis, and Postgres also check the original completion token when applying a handler's `ctx.updateJob()` call. Use `ctx.signal` to interrupt work when Exyron returns the job. A handler that runs past its job's own [`timeout`](getting-started.md#job-timeouts) is left behind in the same way, whether or not the queue is stopping.

```ts
q.handle('report.build', async (ctx) => {
  const res = await fetch(url, { signal: ctx.signal }) // aborted when either limit passes
})
```

`stop()` resolves even when the storage is failing, though a storage that does not answer at all can add about 10 seconds to the limit, plus the time its plugins take to stop. Jobs it could not update are counted in `stranded` and stay marked active until a worker [recovers them](plugins/backends.md#jobs-of-a-dead-process). The reasons are in `errors`.

Each plugin's `stop` and `destroy` hook gets five seconds. If a hook takes longer, `stop()` records a `PLUGIN_STOP_TIMEOUT` error and moves on, and the storage may disconnect before that plugin is done. A plugin that has to flush for longer should flush as it goes, or start on the `kernel:stopping` event. Job fusion stores its waiting batches in this time, and names the jobs it could not store in an error with the code `JOBS_NOT_STORED`.

The queue accepts enqueues while workers finish their jobs. Once `stop()` begins waiting for admitted enqueues, it refuses new ones with `NOT_STARTED`. It gives earlier enqueues up to five seconds to finish, including payload validation, before disconnecting storage. If that wait expires, `stop()` reports `STORAGE_TIMEOUT` in `errors` and proceeds to disconnect. An admitted enqueue that reaches storage after this timeout fails while the queue is stopped, or stores the job and returns its ID if the same queue instance has started again.

During the drain, HTTP and gRPC fetches return an empty job list. `stop()` does not wait for jobs held by HTTP or gRPC workers. The server may refuse their acknowledgements and negative acknowledgements after the plugins stop. Outside a drain, job storage failures emit `job:storage-error` with `jobId`, `queue`, and `error`. A worker that cannot fetch jobs, for example because its database user lacks a permission, emits `queue:fetch-error` with `queue` and `error` for each failed attempt and tries again after a second. If it can fetch but cannot promote due jobs or recover the jobs of dead processes, it emits the same event with a `task`, once for each outage.

To handle shutdown signals, register a callback.

```ts
q.stopOnSignals({ timeout: 10_000, onStopped: () => process.exit(0) }) // SIGTERM and SIGINT
```

Call it after `q.start()`. The listeners are removed once stopping has finished. It does not exit the process by itself, and a handler that ignores its signal can keep the process alive, hence the `process.exit` above.

### Pausing a queue

```ts
await q.pause('email.send')
await q.isPaused('email.send') // true
await q.resume('email.send')
```

A pause stops new jobs from starting on that one queue. Running jobs finish, enqueueing still works and other queues carry on. It is kept in the storage, so it applies to every process using the queue and lasts until `resume`, across restarts.

`pause()` gives this process up to five seconds to finish in-flight fetches and return jobs whose handlers have yet to start. An idle blocking fetch can stay open. A fetch that finishes late returns its jobs without dispatching them. If the hand-back fails or times out, `pause()` rejects with `PAUSE_RETURN_FAILED`. The queue stays paused and the process retries failed returns when the adapter checks ownership and the return failed with an error other than a timeout. Workers in other processes notice the pause or resume at their next `pauseCheckInterval` check, one second by default.

`q.processNext()` returns `false` for a paused queue. The HTTP and gRPC worker plugins get no jobs from it either. Every process must run a version with pausing; older ones ignore it. A process keeps one small record per queue name it has fetched from, and the HTTP and gRPC worker plugins’ `queues` option limits the names callers can use.

SQLite, Redis and Postgres support pausing. With an adapter that does not, these methods throw `PAUSE_UNSUPPORTED`.

See [`examples/18-graceful-shutdown`](../examples/18-graceful-shutdown/index.ts) for a runnable example.

---

## Storage Format Mismatch

Every store says which version of the [storage format](../spec/FORMAT.md) it holds. If the major version is not the one your version of Exyron uses, `q.start()` fails with the code `FORMAT_MISMATCH` and changes nothing the store holds:

```
[FORMAT_MISMATCH] The store holds format 2.0, and this version of Exyron uses format 1.0
```

A running process looks again every 20 seconds. If the store has been upgraded meanwhile, the process keeps running and emits `storage:format-mismatch` once. Its workers start no more jobs, the jobs that run finish and are stored, and `enqueue` fails with the same code. A call already under way at that moment may still finish. A repeating cron job that finishes then cannot store its next run.

What to do:

- **The store holds the higher version.** Run a version of Exyron that uses that format, and restart every process that shares the store.
- **The store holds the lower version.** Do not start this version on it yet: run the version that filled the store, or use an empty store.
- **The marker cannot be read.** Something other than Exyron wrote to it. Check that the address, database, schema and key prefix are the ones you mean before you touch it. The marker is the key `<prefix>:format` on Redis and the table `exyron_meta` on Postgres and SQLite.

Postgres and SQLite report the same code for a jobs table that an earlier version of Exyron made, and leave it as it is:

```
[FORMAT_MISMATCH] The table "exyron_jobs" in the schema "public" was made by an earlier version of Exyron, and this version cannot use it. Let the earlier version finish its jobs and drop the table, or use another database, or a search path without that schema
```

On Postgres this is the table that the search path leads to, in whichever schema it is. With `app, public` and an old table in `public`, leave `public` out, at least until the new tables are in `app`. On SQLite the table is called `jobs`, and it is refused if it has the columns `completion_token`, `parent_job_id` and `backoff_jitter`, even when empty. A table `jobs` of your own application is left alone.

Stop adding jobs and let the earlier version empty its queues. **Stop every program of the earlier version before the first program of this version opens the store.** Copy any finished jobs you want to keep, then drop the old jobs table or use an empty store.

If the versions run together, SQLite gives each its own jobs table and neither sees the other's jobs. Once the earlier program creates its table, the next program of this version that connects will refuse the file. On Postgres the earlier program can claim a job without recording a confirmation. Recovery can then miss the job entirely or reclaim it too early if a previous attempt left a confirmation time.

Do not edit or delete the marker to get past the error: an older program would then write to data it does not understand.

---

## Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `REDIS_URL` | Redis connection string | `redis://localhost:6379` |
| `DATABASE_URL` | PostgreSQL connection string | — |
| `DASHBOARD_PORT` | Dashboard HTTP port | `4000` |
| `DASHBOARD_USER` | Dashboard basic auth user | — |
| `DASHBOARD_PASS` | Dashboard basic auth password | — |
| `JAEGER_ENDPOINT` | OpenTelemetry OTLP endpoint | — |
| `WORKER_CONCURRENCY` | Workers per queue | `1` |
| `LOG_LEVEL` | Logging level | `info` |

---

## Health Checks

```bash
# Dashboard health endpoint
curl http://localhost:4000/api/health
# {"status":"ok","timestamp":"2026-03-19T..."}

# Prometheus metrics
curl http://localhost:9090/metrics
# exyron_jobs_enqueued_total{queue="email"} 1234
# exyron_queue_depth{queue="email"} 42
```

---

## Monitoring

### Prometheus + Grafana

```ts
import { metrics } from '@exyron/plugin-metrics'
q.use(metrics({ exporter: 'prometheus', port: 9090 }))
```

**Key Grafana queries:**
- Queue depth: `exyron_queue_depth`
- Throughput: `rate(exyron_jobs_completed_total[5m])`
- Error rate: `rate(exyron_jobs_failed_total[5m]) / rate(exyron_jobs_enqueued_total[5m])`
- P95 latency: `histogram_quantile(0.95, exyron_job_duration_ms_bucket)`

### OpenTelemetry → Jaeger

```ts
import { otelTracing } from '@exyron/plugin-otel-tracing'
q.use(otelTracing({
  serviceName: 'my-app',
  exporter: 'otlp',
  endpoint: process.env.JAEGER_ENDPOINT,
}))
```

Traces show: HTTP request → job enqueue → job process → downstream calls, all correlated.

---

## Scaling Guide

### Horizontal (more workers)

```bash
# Run N worker processes, all sharing the same Redis
WORKER_CONCURRENCY=10 node worker.js  # server 1
WORKER_CONCURRENCY=10 node worker.js  # server 2
WORKER_CONCURRENCY=10 node worker.js  # server 3
# Total: 30 concurrent job processors
```

### Vertical (more concurrency per worker)

```ts
q.startWorker('heavy-queue', { concurrency: 50 })
```

### Multi-Region

Use the offline-sync plugin for edge locations with unreliable connectivity:

```ts
import { offlineSync } from '@exyron/plugin-offline-sync'
q.use(offlineSync({
  localPath: './local-buffer.db',
  remote: 'grpc://central-queue:50051',
  sync: { mode: 'opportunistic' },
}))
```

---

## Security Checklist

- [ ] Dashboard auth enabled (basic or bearer token)
- [ ] gRPC/HTTP worker transport uses token auth
- [ ] No secrets stored in job payloads (use references/IDs)
- [ ] Audit log enabled for compliance environments
- [ ] Redis requires password (`requirepass` in redis.conf)
- [ ] Postgres uses strong credentials + SSL
- [ ] `.env` files not committed to git
