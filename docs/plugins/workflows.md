# Workflow Plugins

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../installation.md#quick-install) first.

## Workflows

DAG-based workflow orchestration. Define multi-step workflows with dependencies, conditional branching, and automatic step scheduling.

### Installation

```bash
pnpm add --workspace @exyron/plugin-workflows
```

### Configuration

```typescript
import { workflows, workflow } from '@exyron/plugin-workflows'

q.use(workflows())
```

The `workflows()` factory takes no configuration options. The plugin is configured by registering workflow definitions.

**Depends on:** `backend`

### Defining a Workflow

Use the `workflow()` builder to define a DAG of steps:

```typescript
import { workflow } from '@exyron/plugin-workflows'

const orderWorkflow = workflow('order.process')
  .step('validate', async (ctx) => {
    const order = ctx.job.payload as Order
    if (!order.items?.length) throw new Error('Empty order')
    return { valid: true, total: calculateTotal(order) }
  })
  .step('charge', async (ctx) => {
    const { total } = ctx.results!['validate'] as { total: number }
    const charge = await stripe.charges.create({ amount: total })
    return { chargeId: charge.id }
  }, {
    after: 'validate',  // depends on validate completing first
  })
  .step('ship', async (ctx) => {
    const order = ctx.job.payload as Order
    const tracking = await shipOrder(order)
    return { trackingNumber: tracking.number }
  }, {
    after: 'charge',
  })
  .step('notify', async (ctx) => {
    const { trackingNumber } = ctx.results!['ship'] as { trackingNumber: string }
    await sendEmail(ctx.job.payload.email, `Your order shipped! Tracking: ${trackingNumber}`)
    return { notified: true }
  }, {
    after: 'ship',
  })
  .build()
```

### Registering and Starting Workflows

Register the workflow definition with the engine, then enqueue by name:

```typescript
const wf = workflows()
q.use(wf)

// Register the definition
wf.engine.registerDefinition(orderWorkflow)

await q.start()

// Start the workflow by enqueueing with the workflow name
const workflowId = await q.enqueue('order.process', {
  items: [{ sku: 'WIDGET-1', qty: 2 }],
  email: 'customer@example.com',
})
```

The workflows plugin intercepts the enqueue call (transform phase) when it detects a registered workflow name, starts the workflow, and enqueues the root steps as individual jobs.

### Step Options

```typescript
interface StepOpts {
  after?: string | string[]    // Step dependencies
  when?: (ctx: { results: Record<string, unknown> }) => boolean  // Conditional execution
  compensate?: JobHandler      // Saga compensation handler
  timeout?: number             // Handler timeout in ms. Default: 30000. 0: no limit
}
```

#### Dependencies

```typescript
// Single dependency
.step('B', handler, { after: 'A' })

// Multiple dependencies (B runs after both A and C complete)
.step('B', handler, { after: ['A', 'C'] })
```

Steps with no dependencies run immediately when the workflow starts.

#### Parallel Execution

Steps that don't depend on each other run in parallel:

```typescript
workflow('parallel-example')
  .step('fetch-users', fetchUsers)        // Runs immediately
  .step('fetch-products', fetchProducts)  // Runs immediately (parallel with fetch-users)
  .step('merge', mergeResults, {
    after: ['fetch-users', 'fetch-products'],  // Waits for both
  })
  .build()
```

#### Step Timeouts

A step that runs longer than its `timeout` fails, and the workflow with it: steps are not retried. The limit works like the [timeout of any job](../getting-started.md#job-timeouts), so a step should watch `ctx.signal`.

```typescript
.step('build-report', buildReport, { timeout: 5 * 60_000 })            // up to five minutes
.step('import-archive', importArchive, { after: 'build-report', timeout: 0 })  // no limit
```

#### Conditional Steps

```typescript
.step('premium-shipping', handler, {
  after: 'charge',
  when: ({ results }) => {
    const charge = results['charge'] as { total: number }
    return charge.total > 10000  // Only for orders over $100
  },
})
```

If the `when` predicate returns `false`, the step is skipped and downstream steps can proceed.

### Accessing Previous Results

Inside a step handler, access results from prior steps via `ctx.results`:

```typescript
.step('summarize', async (ctx) => {
  const validation = ctx.results!['validate'] as { total: number }
  const charge = ctx.results!['charge'] as { chargeId: string }

  return {
    summary: `Charged ${validation.total} via ${charge.chargeId}`,
  }
}, { after: ['validate', 'charge'] })
```

The `ctx.workflow` object also provides the workflow ID and step ID:

```typescript
ctx.workflow?.workflowId  // Workflow instance ID
ctx.workflow?.stepId      // Current step name
ctx.workflow?.results     // Same as ctx.results
```

### Workflow Statuses

```typescript
type WorkflowStatus =
  | 'PENDING'
  | 'RUNNING'
  | 'COMPLETED'
  | 'FAILED'
  | 'CANCELLED'
  | 'COMPENSATING'
  | 'COMPENSATED'
  | 'COMPENSATION_FAILED'
```

### Exposed API

```typescript
const api = q.getExposed('workflows')

// List all workflow instances
api.list()

// Get a specific instance
api.get(workflowId)

// Cancel a running workflow
api.cancel(workflowId)
```

### Events

| Event | Data | When |
|-------|------|------|
| `workflow:started` | `{ workflowId, definitionName }` | Workflow instance created |
| `workflow:completed` | `{ workflowId, definitionName }` | All steps completed |
| `workflow:failed` | `{ workflowId, definitionName, failedStep, error }` | A step was dead-lettered, or could not be started: its `when` threw or its job could not be stored |
| `job:storage-error` | `{ jobId, queue, error, workflowId, willRetry }` | The job of the next step could not be stored. With `willRetry: true`, look after the store. `workflow:failed` follows one with `willRetry: false` |

### When a Step Cannot Be Stored

If the store does not take the first steps, the workflow fails and `q.enqueue()` throws. For a later step there is no caller to tell, so the plugin tries again, with pauses that grow from 0.1 to 10 seconds. The workflow fails only if the store refuses the step for good, or if the step is still not stored 4.5 seconds after `q.stop()` has begun to stop the plugin. Start a failed workflow again by enqueueing it again.

---

## Saga Compensation

Automatic rollback when a workflow fails. When a step is dead-lettered, the saga plugin runs compensation handlers on all previously-completed steps in reverse order.

### Installation

```bash
pnpm add --workspace @exyron/plugin-saga
```

### Configuration

```typescript
import { saga } from '@exyron/plugin-saga'

q.use(workflows())
q.use(saga())
```

No configuration options. The plugin listens for `workflow:failed` events and triggers compensation.

**Depends on:** `workflows`

### Defining Compensation Handlers

Add `compensate` handlers to workflow steps:

```typescript
const paymentWorkflow = workflow('payment.process')
  .step('reserve-inventory', async (ctx) => {
    const items = ctx.job.payload as Item[]
    const reservation = await inventory.reserve(items)
    return { reservationId: reservation.id }
  }, {
    compensate: async (ctx) => {
      const { reservationId } = ctx.results!['reserve-inventory'] as any
      await inventory.release(reservationId)
    },
  })
  .step('charge-payment', async (ctx) => {
    const { total } = ctx.results!['reserve-inventory'] as any
    const charge = await stripe.charges.create({ amount: total })
    return { chargeId: charge.id }
  }, {
    after: 'reserve-inventory',
    compensate: async (ctx) => {
      const { chargeId } = ctx.results!['charge-payment'] as any
      await stripe.refunds.create({ charge: chargeId })
    },
  })
  .step('send-confirmation', async (ctx) => {
    // If this step fails after retries...
    await sendConfirmationEmail(ctx.job.payload)
  }, {
    after: 'charge-payment',
    // No compensation needed for emails
  })
  .build()
```

If `send-confirmation` fails and is dead-lettered:
1. `charge-payment` compensation runs (refund)
2. `reserve-inventory` compensation runs (release)

### Compensation Order

Compensations run in **reverse completion order** (last completed step first). Only steps that actually completed are compensated. Steps that were skipped, pending, or failed are not compensated.

### Events

| Event | Data | When |
|-------|------|------|
| `workflow:compensating` | `{ workflowId, definitionName }` | Compensation starting |
| `workflow:compensated` | `{ workflowId, definitionName }` | All compensations succeeded |
| `workflow:compensation-failed` | `{ workflowId, definitionName, failedStep, error }` | The compensation handler of `failedStep` threw |

### Compensation Failure

If a compensation handler itself throws, the workflow transitions to `COMPENSATION_FAILED`. The `workflow:compensation-failed` event is emitted with the step and the reason, which is also the `compensationError` of that step in the `stepStates` of the workflow instance. The completed steps before it are not compensated either. Monitor for this event, and undo `failedStep` and the completed steps before it by hand.
