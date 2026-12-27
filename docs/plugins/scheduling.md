# Scheduling Plugins

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../installation.md#quick-install) first.

## Scheduler

Handles delayed jobs and cron-based recurring jobs.

### Installation

```bash
pnpm add --workspace @exyron/plugin-scheduler
```

### Configuration

```typescript
import { scheduler } from '@exyron/plugin-scheduler'

q.use(scheduler({
  pollInterval: 1000,
}))
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `pollInterval` | `number` | `1000` | Milliseconds between polling for due scheduled jobs |

**Depends on:** `backend`

### Delayed Jobs

Enqueue a job with a future `runAt` to delay its execution:

```typescript
// Run 5 minutes from now
await q.enqueue('report.generate', { type: 'daily' }, {
  runAt: new Date(Date.now() + 5 * 60 * 1000),
})

// Run at a specific time
await q.enqueue('meeting.reminder', { meetingId: '123' }, {
  runAt: new Date('2025-06-15T09:00:00Z'),
})
```

The scheduler intercepts enqueue calls for jobs with a `runAt` and routes them through `backend.scheduleAt()`. A poller periodically checks for due jobs and promotes them to `pending`. Without the plugin, a job with a `runAt` waits for its time too: workers, `q.processNext()` and the HTTP and gRPC worker plugins look for due jobs themselves. After an empty fetch, `q.processNext()` and remote worker fetches try again if the look promoted a job.

### Cron Jobs

Enqueue a job with a `cron` expression for recurring execution:

```typescript
// Every day at 2 AM
await q.enqueue('cleanup.expired', {}, {
  cron: '0 2 * * *',
})

// Every 15 minutes
await q.enqueue('sync.data', { source: 'api' }, {
  cron: '*/15 * * * *',
})

// Every Monday at 9 AM
await q.enqueue('report.weekly', {}, {
  cron: '0 9 * * 1',
})
```

After a cron job completes, the scheduler automatically computes and schedules the next occurrence. Uses standard 5-field cron expressions.

The process in which a run completed stores the next one. So every process that runs a cron job needs this plugin: if a run completes in a process without it, the job does not run again.

Two kinds of runs also end the recurrence:

- A run that ends in the dead letters. Replay it with `q.deadLetter.replay()`: once it completes, the job goes on.
- A run that an HTTP or gRPC worker completes, as those do not emit `job:completed`. Let a worker of `startWorker()` run your cron jobs.

If the next run cannot be stored, the scheduler tries again, with pauses that grow from 0.1 to 10 seconds, until it is stored or `q.stop()` has given it 4.5 seconds more. Nothing looks for a cron job whose next run was never stored, for example because the process was killed just after the run; a new start does not either. Such a job does not run again until you enqueue it again.

### How It Works

1. **Enqueue intercept** (transform phase): Jobs with `runAt` are stored via `scheduleAt()` instead of the normal enqueue path.
2. **Polling**: A `DelayedJobPoller` runs every `pollInterval` ms, calling `backend.pollScheduled()` to find and promote due jobs. The clock of the Redis or Postgres server decides which are due, so the clocks of the workers do not matter. SQLite goes by the clock of its machine. A `runAt` is taken as it is: one computed with `Date.now()` carries the error of the clock it was computed on.
3. **Cron scheduling**: On `job:completed`, if the job has a `cron` field, the plugin computes the next run time and stores the next run under a new id. It goes by the clock of its process for that, but never takes a time before that of the completed run. Only the process whose completion the storage accepted gets that event, so each run is stored once.

### Events

| Event | Data | When |
|-------|------|------|
| `job:storage-error` | `{ jobId, queue, error, willRetry }` | A lookup or write for the next run failed. With `willRetry: false`, the scheduler has given up. The store may have the next run all the same, as the answer to a try can get lost; after the error code `STORAGE_TIMEOUT` nothing at all is known. So look for a scheduled job of the same name in `queue`. If there is none, correct what `error` says and enqueue the job again with its `cron` expression. If the lookup failed, the event can also refer to a job without a cron expression |
| `queue:fetch-error` | `{ task: 'promote', error }` | Due jobs could not be promoted. Told once for each outage, and tried again every `pollInterval`. Look after the store |

Both have the `source` `'scheduler'`.

---

## Deadline Priority

Dynamically boosts job priority as deadlines approach. Jobs that are about to miss their deadline get processed first.

### Installation

```bash
pnpm add --workspace @exyron/plugin-deadline-priority
```

### Configuration

```typescript
import { deadlinePriority } from '@exyron/plugin-deadline-priority'

q.use(deadlinePriority({
  urgencyCurve: 'exponential',
  boostThreshold: 0.5,
  maxBoost: 95,
  interval: 5000,
  onDeadlineMiss: 'process-anyway',
}))
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `urgencyCurve` | `'linear' \| 'exponential' \| 'step' \| Function` | *required* | How priority scales as the deadline approaches |
| `boostThreshold` | `number` | `0.5` | Start boosting when this fraction of time remains (0.0-1.0) |
| `maxBoost` | `number` | `95` | Maximum priority value after boosting |
| `interval` | `number` | `5000` | How often to recalculate priorities (ms) |
| `onDeadlineMiss` | `'process-anyway' \| 'fail' \| 'move-to-dead-letter'` | `'process-anyway'` | What to do when a job's deadline has passed |

### Usage

```typescript
// Enqueue a job with a 30-minute deadline
await q.enqueue('order.process', { orderId: '456' }, {
  priority: 5,
  deadline: new Date(Date.now() + 30 * 60 * 1000),
})
```

As the deadline approaches, the plugin recalculates the job's priority using the configured curve.

### Urgency Curves

**Linear:** Priority increases linearly as time runs out.

```
Priority
  ^
  |        /
  |      /
  |    /
  |  /
  +---------> Time remaining
  100%    0%
```

**Exponential:** Priority increases slowly at first, then rapidly near the deadline.

```
Priority
  ^
  |      /|
  |     / |
  |   /   |
  | /     |
  +---------> Time remaining
  100%    0%
```

**Step:** Priority jumps at the threshold.

```
Priority
  ^
  |  _____|
  | |
  | |
  | |
  +---------> Time remaining
  100%    0%
```

**Custom function:**

```typescript
q.use(deadlinePriority({
  urgencyCurve: (timeRemainingPct, basePriority) => {
    if (timeRemainingPct < 0.1) return 99
    if (timeRemainingPct < 0.3) return 80
    return basePriority
  },
}))
```

Return a whole number: no store takes a fraction as a job's priority.

### Events

| Event | Data | When |
|-------|------|------|
| `job:priority-boosted` | `{ jobId, oldPriority, newPriority, timeRemainingPct }` | Priority was recalculated |
| `job:deadline-missed` | `{ jobId, deadline, action }` | Deadline has passed |

### Deadline Miss Handling

| Action | Behavior |
|--------|----------|
| `process-anyway` | Emits event but continues processing normally |
| `fail` | Sends the job to dead letter |
| `move-to-dead-letter` | Sends the job to dead letter |
