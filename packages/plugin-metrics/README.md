# @exyron/plugin-metrics

> Prometheus metrics for Exyron. Tracks enqueued, completed, failed counts, processing duration, and queue depth.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/plugin-metrics
pnpm add prom-client
```

## Usage

```typescript
import { metrics } from '@exyron/plugin-metrics'

const plugin = metrics({ prefix: 'exyron' })
q.use(plugin)

// Expose metrics endpoint
const registry = plugin.getRegistry()
app.get('/metrics', async (req, res) => {
  res.set('Content-Type', registry.contentType)
  res.end(await registry.metrics())
})
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `prefix` | `string` | `'exyron'` | Metric name prefix |
| `defaultLabels` | `Record<string, string>` | - | Labels for all metrics |
| `registry` | `Registry` | `new Registry()` | Custom prom-client Registry |

## Exported Metrics

| Metric | Type | Labels |
|--------|------|--------|
| `{prefix}_jobs_enqueued_total` | Counter | `queue`, `name` |
| `{prefix}_jobs_completed_total` | Counter | `queue`, `name` |
| `{prefix}_jobs_failed_total` | Counter | `queue`, `name` |
| `{prefix}_job_duration_ms` | Histogram | `queue`, `name` |
| `{prefix}_queue_depth` | Gauge | `queue` |

## Documentation

See [Observability Plugins](../../docs/plugins/observability.md#prometheus-metrics) for detailed usage.

## License

MIT
