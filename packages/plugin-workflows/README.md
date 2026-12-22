# @exyron/plugin-workflows

> DAG-based workflow orchestration for Exyron. Define multi-step workflows with dependencies and conditional branching.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/plugin-workflows
```

## Usage

```typescript
import { workflows, workflow } from '@exyron/plugin-workflows'

const q = new Exyron()
q.use(sqlite({ path: ':memory:' }))

const wf = workflows()
q.use(wf)

const def = workflow('order.process')
  .step('validate', async (ctx) => ({ valid: true }))
  .step('charge', async (ctx) => ({ chargeId: 'ch_123' }), { after: 'validate' })
  .step('ship', async (ctx) => ({ tracking: 'TRK-1' }), { after: 'charge' })
  .build()

wf.engine.registerDefinition(def)

await q.start()
const workflowId = await q.enqueue('order.process', { items: ['widget'] })
```

## Configuration

The `workflows()` factory takes no options. Configure by registering workflow definitions.

**Depends on:** `backend`

## Step Options

| Option | Type | Description |
|--------|------|-------------|
| `after` | `string \| string[]` | Step dependencies |
| `when` | `(ctx) => boolean` | Conditional execution |
| `compensate` | `JobHandler` | Saga compensation handler |

## Exports

- `workflows()` -- Plugin factory
- `workflow(name)` -- Workflow builder factory
- `WorkflowBuilder` -- Builder class
- `WorkflowEngine` -- Engine class
- `WorkflowStore` -- State store

## Documentation

See [Workflow Plugins](../../docs/plugins/workflows.md) for detailed usage, parallel execution, and conditional branching.

## License

MIT
