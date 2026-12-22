# @modulq/plugin-crash-recovery

> WAL-based crash recovery for Modulq. Automatically requeue orphaned jobs after a process crash.

## Installation

The `@modulq` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @modulq/plugin-crash-recovery
```

## Usage

```typescript
import { crashRecovery } from '@modulq/plugin-crash-recovery'

q.use(crashRecovery({
  walPath: './modulq.wal',
  autoRecover: true,
  onRecoverActiveJob: 'requeue',
}))
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `walPath` | `string` | `'./modulq.wal'` | Write-ahead log file path |
| `autoRecover` | `boolean` | `true` | Auto-recover on start |
| `onRecoverActiveJob` | `'requeue' \| 'fail' \| Function` | `'requeue'` | Recovery strategy |
| `shutdownTimeout` | `number` | `30000` | Max shutdown wait time (ms) |

**Depends on:** `backend`

## Exports

- `crashRecovery(opts?)` -- Plugin factory
- `WriteAheadLog` -- WAL class
- `recoverFromWal` -- Recovery function

## Documentation

See [Reliability Plugins](../../docs/plugins/reliability.md#crash-recovery) for detailed usage.

## License

MIT
