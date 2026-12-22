# @modulq/plugin-offline-sync

> Local-first offline sync for Modulq. Buffer jobs locally when the remote backend is unreachable.

## Installation

The `@modulq` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @modulq/plugin-offline-sync
```

## Usage

```typescript
import { offlineSync } from '@modulq/plugin-offline-sync'

q.use(offlineSync({
  localPath: './local-queue.db',
  sync: { intervalMs: 30_000, autoSync: true },
  maxLocalJobs: 10_000,
}))
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `localPath` | `string` | *required* | Local SQLite buffer path |
| `sync.intervalMs` | `number` | - | Auto-sync interval (ms) |
| `sync.autoSync` | `boolean` | `true` | Enable background sync |
| `maxLocalJobs` | `number` | - | Max locally-buffered jobs |

## Events

| Event | When |
|-------|------|
| `offline:fallback` | Job buffered after remote failure |
| `offline:auto-synced` | Background sync completed |

## Exports

- `offlineSync(opts)` -- Plugin factory
- `SyncEngine` -- Sync engine class

## Documentation

See [Advanced Plugins](../../docs/plugins/advanced.md#offline-sync) for detailed usage.

## License

MIT
