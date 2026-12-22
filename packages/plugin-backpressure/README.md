# @modulq/plugin-backpressure

> Adaptive backpressure for Modulq. Automatically reduce throughput when the system is under pressure.

## Installation

The `@modulq` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @modulq/plugin-backpressure
```

## Usage

```typescript
import { backpressure } from '@modulq/plugin-backpressure'

q.use(backpressure({
  signals: {
    queueDepth: { pressure: 1000, critical: 5000 },
    errorRate: { pressure: 0.1, critical: 0.5 },
  },
  recovery: { cooldown: 30_000, stepUp: 2 },
}))
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `signals.queueDepth.pressure` | `number` | - | Queue depth threshold for PRESSURE |
| `signals.queueDepth.critical` | `number` | - | Queue depth threshold for CRITICAL |
| `signals.errorRate.pressure` | `number` | - | Error rate threshold (0-1) for PRESSURE |
| `signals.errorRate.critical` | `number` | - | Error rate threshold (0-1) for CRITICAL |
| `recovery.cooldown` | `number` | `0` | Cooldown before recovery (ms) |
| `recovery.stepUp` | `number` | `10` | Concurrency increase per recovery step |

## Exports

- `backpressure(opts)` -- Plugin factory
- `SignalMonitor` -- Signal monitoring class

## Documentation

See [Reliability Plugins](../../docs/plugins/reliability.md#backpressure) for detailed usage.

## License

MIT
