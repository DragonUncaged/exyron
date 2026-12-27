# Transport Plugins

Transport plugins let you distribute job processing to remote workers over the network. The Exyron server manages the queue, while workers connect via gRPC or HTTP to fetch and complete jobs.

A claimed job stays active if its remote worker disappears before reporting back, including when the client disconnects while the server is answering its fetch. On every store, the server's storage adapter confirms the job every 20 seconds while the server is running, so the job stays active for as long as the server lives. After the server shuts down or is killed, a worker on the same queue in any process checks every 30 seconds and puts the job back once it has gone 60 seconds without confirmation. These checks run in processes that called `startWorker()` for the queue, so a queue that only remote workers use needs one of those.

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../installation.md#quick-install) first.

## gRPC Workers

Runs a gRPC server that remote workers connect to for dequeuing, acking, and nacking jobs.

### Installation

```bash
pnpm add --workspace @exyron/plugin-grpc-workers
```

### Configuration

```typescript
import { grpcWorkers } from '@exyron/plugin-grpc-workers'

q.use(grpcWorkers({
  port: 50051,
  auth: true,
  tokens: ['worker-token-abc', 'worker-token-def'],
  queues: ['email.send', 'report.generate'],
}))
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `port` | `number` | *required* | gRPC server port |
| `auth` | `boolean` | - | Enable token-based authentication |
| `tokens` | `string[]` | - | Allowed authentication tokens (required if `auth` is `true`) |
| `queues` | `string[]` | - | Restrict which queues workers can dequeue from. Omit to allow all. |

### Events

| Event | Data | When |
|-------|------|------|
| `grpc:listening` | `{ port }` | gRPC server started |
| `grpc:ack`, `grpc:nack` | `{ jobId }` | The storage accepted what a worker reported |
| `grpc:refused` | `{ jobId, action }` | The storage refused an `ack` or a `nack`, because the job is not active under this token |

### Exposed API

```typescript
const api = q.getExposed('grpc-workers') as any

api.port           // The actual port (useful if 0 was passed for auto-assign)
api.server         // The GrpcWorkerServer instance
api.getWorkers()   // List connected workers
```

### How It Works

1. The gRPC server starts during `q.start()`.
2. Remote workers connect and call `FetchJobs` to fetch jobs.
3. Workers process the job locally.
4. Workers call `Ack` (success) or `Nack` (failure) to report the result.
5. The plugin emits the events above on the Exyron event bus. It does not emit `job:completed`, `job:failed` or `job:dead`.

### Worker Implementation

Workers connect using a standard gRPC client and call these methods:

- `FetchJobs(queue, count)` -- Fetch pending jobs
- `Ack(jobId, completionToken)` -- Mark job as completed. Requires the nonempty `completionToken` from `FetchJobs`. A missing or empty token returns `INVALID_ARGUMENT`. `already_completed` is true when a wrong or earlier token was refused, because the job is not active under it
- `Nack(jobId, requeue, delay, reason, completionToken)` -- Report failure (with optional requeue). Requires the nonempty `completionToken` from `FetchJobs`. A missing or empty token returns `INVALID_ARGUMENT`. A repeated request with an earlier token leaves the current claim alone.

---

## HTTP Workers

Runs an HTTP server that remote workers connect to for dequeuing and completing jobs. Simpler than gRPC for environments where gRPC is not available.

### Installation

```bash
pnpm add --workspace @exyron/plugin-http-workers
```

### Configuration

```typescript
import { httpWorkers } from '@exyron/plugin-http-workers'

q.use(httpWorkers({
  port: 8080,
  auth: { type: 'bearer', tokens: ['worker-secret'] },
  queues: ['email.send'],
}))
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `port` | `number` | *required* | HTTP server port |
| `auth` | `object` | - | Authentication configuration |
| `auth.type` | `'bearer'` | - | Authentication type |
| `auth.tokens` | `string[]` | - | Allowed bearer tokens |
| `queues` | `string[]` | - | Restrict which queues workers can access. Omit to allow all. |

### Events

| Event | Data | When |
|-------|------|------|
| `http:listening` | `{ port }` | HTTP server started |
| `http:ack`, `http:nack` | `{ jobId }` | The storage accepted what a worker reported |
| `http:refused` | `{ jobId, action }` | The storage refused an `ack` or a `nack`, because the job is not active under this token |

### Exposed API

```typescript
const api = q.getExposed('http-workers') as any

api.port           // Actual listening port
api.server         // HttpWorkerServer instance
api.getWorkers()   // List connected workers
```

### HTTP Endpoints

The HTTP worker server exposes these REST-like endpoints:

| Route | Parameters | Description |
|--------|------|-------------|
| `GET /jobs/fetch?queue=…&count=…` | Query parameters `queue` and `count` | Fetch pending jobs and their completion tokens |
| `POST /jobs/:id/ack` | `{ completionToken }` | Acknowledge successful completion. Requires the nonempty `completionToken` from the fetched job. A missing, empty, or non-string token returns HTTP 400. The answer has `alreadyCompleted: true` when a wrong or earlier token was refused, because the job is not active under it |
| `POST /jobs/:id/nack` | `{ requeue, delay, reason, completionToken }` | Report failure. Requires the nonempty `completionToken` from the fetched job. A missing, empty, or non-string token returns HTTP 400. A repeated request with an earlier token leaves the current claim alone. |
| `POST /workers/register` | `{ workerId, queues }` | Register a worker |

### Authentication

Workers include the bearer token in the `Authorization` header:

```bash
curl -H "Authorization: Bearer worker-secret" \
  'http://localhost:8080/jobs/fetch?queue=email.send&count=1'
```

---

## Choosing Between gRPC and HTTP

| Aspect | gRPC | HTTP |
|--------|------|------|
| **Performance** | Binary protocol, faster serialization | JSON over HTTP, slightly more overhead |
| **Streaming** | Supports bidirectional streaming | Request/response only |
| **Tooling** | Requires gRPC client libraries | Any HTTP client works (curl, fetch) |
| **Firewall** | May need special configuration | Works through standard HTTP proxies |
| **Polyglot** | Proto definitions for any language | REST is universal |

Use gRPC for high-throughput, low-latency worker pools. Use HTTP for simplicity, broader compatibility, or when workers are written in languages without good gRPC support.
