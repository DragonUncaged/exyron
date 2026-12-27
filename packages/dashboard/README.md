# @exyron/dashboard

> Web-based monitoring dashboard for Exyron. View queues, jobs, and system health.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/dashboard
```

## Usage

```typescript
import { dashboard } from '@exyron/dashboard'

q.use(dashboard({
  port: 3001,
  auth: { type: 'bearer', credentials: 'my-secret' },
}))

await q.start()

// q.start() does not open the port. Start the server yourself:
const dash = q.getExposed('dashboard') as { start(): Promise<unknown> }
await dash.start()
// Dashboard at http://localhost:3001
```

`q.stop()` closes the server.

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `port` | `number` | `9999` | HTTP server port |
| `auth.type` | `'basic' \| 'bearer'` | - | Authentication type. Without `auth`, anyone who can reach the port can use the dashboard |
| `auth.credentials` | `string` | - | Secret token or `user:password` |

**Depends on:** `backend`

## Exports

- `dashboard(opts?)` -- Plugin factory
- `createDashboardServer(opts)` -- Standalone server factory

## Documentation

See [Observability Plugins](../../docs/plugins/observability.md#dashboard) for detailed usage.

## License

MIT
