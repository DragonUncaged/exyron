# @exyron/plugin-scheduler

> Delayed jobs and cron scheduling for Exyron.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/plugin-scheduler
```

## Usage

```typescript
import { Exyron } from '@exyron/core'
import { sqlite } from '@exyron/backend-sqlite'
import { scheduler } from '@exyron/plugin-scheduler'

const q = new Exyron()
q.use(sqlite({ path: ':memory:' }))
q.use(scheduler({ pollInterval: 1000 }))

await q.start()

// Delayed job
await q.enqueue('task', {}, { runAt: new Date(Date.now() + 60_000) })

// Cron job
await q.enqueue('cleanup', {}, { cron: '0 2 * * *' })
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `pollInterval` | `number` | `1000` | Ms between polling for due scheduled jobs |
| `cronLockTtl` | `number` | `60000` | Lock TTL in ms for cron leader election |

**Depends on:** `backend`

## Exports

- `scheduler(opts?)` -- Plugin factory function
- `computeNextRunAt` -- Compute next cron occurrence

## Documentation

See [Scheduling Plugins](../../docs/plugins/scheduling.md) for detailed usage and configuration.

## License

MIT
