# @modulq/plugin-scheduler

> Delayed jobs and cron scheduling for Modulq.

## Installation

The `@modulq` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @modulq/plugin-scheduler
```

## Usage

```typescript
import { Modulq } from '@modulq/core'
import { sqlite } from '@modulq/backend-sqlite'
import { scheduler } from '@modulq/plugin-scheduler'

const q = new Modulq()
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
