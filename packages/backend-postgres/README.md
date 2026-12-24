# @exyron/backend-postgres

> Postgres backend for Exyron. ACID-compliant relational storage using pg.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/core @exyron/backend-postgres
```

## Usage

```typescript
import { Exyron } from '@exyron/core'
import { postgres } from '@exyron/backend-postgres'

const q = new Exyron()
q.use(postgres({
  connectionString: 'postgresql://user:pass@localhost:5432/exyron',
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
| `skipSchemaSetup` | `boolean` | `false` | Require an existing Exyron schema and skip schema setup on connect. |

## Results

The `result` column holds what the handler returned, as JSON text. Cast it to query inside it: `result::jsonb ->> 'id'`. A cast to `jsonb` fails on text that contains `\u0000`.

## Pausing

Paused queues are kept in the `exyron_paused_queues` table. `q.start()` adds it to existing databases, so the first start after upgrading needs permission to create tables. See [Shutdown and Pausing](../../docs/deployment.md#shutdown-and-pausing).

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
