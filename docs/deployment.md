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

// Graceful shutdown
process.on('SIGTERM', async () => {
  await q.stop()
  process.exit(0)
})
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
