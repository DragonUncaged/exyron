# @exyron/backend-sqlite

> SQLite backend for Exyron. Zero-infrastructure embedded storage using better-sqlite3.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @exyron/core @exyron/backend-sqlite
```

## Usage

```typescript
import { Exyron } from '@exyron/core'
import { sqlite } from '@exyron/backend-sqlite'

const q = new Exyron()
q.use(sqlite({ path: './jobs.db' }))

await q.start()
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `path` | `string` | *required* | SQLite database file path. Use `':memory:'` for in-memory databases. |
| `skipSchemaSetup` | `boolean` | `false` | Require an existing Exyron schema and skip schema setup on connect. |

## Tables

Every table is called `exyron_` and something, and every index `idx_exyron_` and something, so the file can also hold the tables of your application.

## Jobs of a Dead Process

The adapter confirms the jobs it holds every 20 seconds, in the column `confirmed_at`, and workers put back those that nobody has confirmed for 60 seconds. See [Jobs of a Dead Process](../../docs/plugins/backends.md#jobs-of-a-dead-process).

## Pausing

Paused queues are kept in the `exyron_paused_queues` table. See [Shutdown and Pausing](../../docs/deployment.md#shutdown-and-pausing).

## When to Use

- Local development and prototyping
- Single-process applications
- Edge computing or embedded scenarios
- Tests (use `:memory:` for fast, isolated test databases)

## Exports

- `sqlite(opts)` -- Plugin factory function
- `SQLiteBackendAdapter` -- The adapter class (for advanced use)

## Documentation

See [Backend Plugins](../../docs/plugins/backends.md) for detailed configuration and migration guides.

## License

MIT
