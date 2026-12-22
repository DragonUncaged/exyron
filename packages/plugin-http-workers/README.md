# @modulq/plugin-http-workers

> HTTP worker transport for Modulq. Distribute job processing to remote workers over HTTP.

## Installation

The `@modulq` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @modulq/plugin-http-workers
```

## Usage

```typescript
import { httpWorkers } from '@modulq/plugin-http-workers'

q.use(httpWorkers({
  port: 8080,
  auth: { type: 'bearer', tokens: ['worker-secret'] },
  queues: ['email.send'],
}))
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `port` | `number` | *required* | HTTP server port |
| `auth.type` | `'bearer'` | - | Authentication type |
| `auth.tokens` | `string[]` | - | Allowed bearer tokens |
| `queues` | `string[]` | - | Restrict accessible queues |

## Exports

- `httpWorkers(opts)` -- Plugin factory
- `HttpWorkerServer` -- Server class

## Documentation

See [Transport Plugins](../../docs/plugins/transport.md#http-workers) for detailed usage.

## License

MIT
