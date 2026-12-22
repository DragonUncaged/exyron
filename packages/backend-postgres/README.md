# @modulq/backend-postgres

> Postgres backend for Modulq. ACID-compliant relational storage using pg.

## Installation

The `@modulq` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @modulq/core @modulq/backend-postgres
```

## Usage

```typescript
import { Modulq } from '@modulq/core'
import { postgres } from '@modulq/backend-postgres'

const q = new Modulq()
q.use(postgres({
  connectionString: 'postgresql://user:pass@localhost:5432/modulq',
}))

await q.start()
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `connectionString` | `string` | - | Full Postgres connection string |
| `host` | `string` | `'localhost'` | Postgres host |
| `port` | `number` | `5432` | Postgres port |
| `database` | `string` | - | Database name |
| `user` | `string` | - | Database user |
| `password` | `string` | - | Database password |
| `ssl` | `boolean` | `false` | Enable SSL |
| `max` | `number` | `10` | Connection pool size |

## Pausing

Paused queues are kept in the `modulq_paused_queues` table. `q.start()` adds it to existing databases, so the first start after upgrading needs permission to create tables. See [Shutdown and Pausing](../../docs/deployment.md#shutdown-and-pausing).

## When to Use

- Enterprise applications with ACID requirements
- Audit compliance (SQL-queryable job history)
- When Postgres is already in your stack

## Exports

- `postgres(opts?)` -- Plugin factory function
- `PostgresBackendAdapter` -- The adapter class

## Documentation

See [Backend Plugins](../../docs/plugins/backends.md) for detailed configuration and migration guides.

## License

MIT
