# @exyron/plugin-job-fusion

> Job batching and fusion for Exyron. Combine similar jobs into a single fused job.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/plugin-job-fusion
```

## Usage

```typescript
import { jobFusion } from '@exyron/plugin-job-fusion'

q.use(jobFusion({
  rules: [{
    match: 'notification.send',
    groupBy: (job) => (job.payload as any).userId,
    window: 5000,
    maxBatch: 50,
    fuse: (jobs) => ({
      userId: (jobs[0]!.payload as any).userId,
      messages: jobs.map(j => (j.payload as any).message),
    }),
  }],
}))
```

## Configuration

### FusionRule

| Field | Type | Description |
|-------|------|-------------|
| `match` | `string` | Job name to intercept |
| `groupBy` | `(job) => string` | Group key function |
| `window` | `number` | Batch window (ms) |
| `maxBatch` | `number` | Max jobs per batch |
| `fuse` | `(jobs) => unknown` | Merge payloads into one |

## What an accepted job is worth

`q.enqueue()` returns before the job is stored, and the job is not stored under that ID but as part of a fused job. A batch that the store does not take is tried again until it is stored, and `q.stop()` stores what still waits. A crash loses the jobs that wait in memory. See [When a Batch Cannot Be Stored](../../docs/plugins/advanced.md#when-a-batch-cannot-be-stored) for the details and the events to watch.

## Exports

- `jobFusion(opts)` -- Plugin factory
- `BatchCollector` -- Batch collector class

## Documentation

See [Advanced Plugins](../../docs/plugins/advanced.md#job-fusion) for detailed usage.

## License

MIT
