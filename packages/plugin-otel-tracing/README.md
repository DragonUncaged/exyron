# @exyron/plugin-otel-tracing

> OpenTelemetry distributed tracing for Exyron. Trace context propagation from enqueue to process.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/plugin-otel-tracing
pnpm add @opentelemetry/api @opentelemetry/sdk-trace-node @opentelemetry/sdk-trace-base
```

## Usage

```typescript
import { otelTracing } from '@exyron/plugin-otel-tracing'

q.use(otelTracing({
  serviceName: 'my-worker',
  exporter: 'console',
  traceEnqueue: true,
  traceProcess: true,
}))
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `serviceName` | `string` | *required* | OTel service name |
| `exporter` | `'console' \| 'memory'` | `'console'` | Span exporter |
| `traceEnqueue` | `boolean` | `true` | Trace enqueue operations |
| `traceProcess` | `boolean` | `true` | Trace process operations |
| `attributes` | `(job) => Record<string, string \| number>` | - | Custom span attributes |

## Documentation

See [Observability Plugins](../../docs/plugins/observability.md#opentelemetry-tracing) for detailed usage.

## License

MIT
