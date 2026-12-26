# @exyron/plugin-crash-recovery

> WAL-based crash recovery for Exyron. Requeue orphaned jobs as soon as a crashed process starts again.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/plugin-crash-recovery
```

## Usage

```typescript
import { crashRecovery } from '@exyron/plugin-crash-recovery'

q.use(crashRecovery({
  walPath: './exyron.wal',
  autoRecover: true,
  onRecoverActiveJob: 'requeue',
}))
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `walPath` | `string` | `'./exyron.wal'` | Write-ahead log file path |
| `autoRecover` | `boolean` | `true` | Auto-recover on start |
| `onRecoverActiveJob` | `'requeue' \| 'fail' \| Function` | `'requeue'` | Recovery strategy |
| `shutdownTimeout` | `number` | `30000` | Max shutdown wait time (ms) |

**Depends on:** `backend`

The built-in stores put the jobs of a dead process back by themselves after 60 to 90 seconds. Whichever comes first acts on the job, and the other leaves it alone.

## Exports

- `crashRecovery(opts?)` -- Plugin factory
- `WriteAheadLog` -- WAL class
- `recoverFromWal` -- Recovery function

## Documentation

See [Reliability Plugins](../../docs/plugins/reliability.md#crash-recovery) for detailed usage.

## License

MIT
