# @modulq/backend-sqlite

> SQLite backend for Modulq. Zero-infrastructure embedded storage using better-sqlite3.

## Installation

The `@modulq` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
pnpm add --workspace @modulq/core @modulq/backend-sqlite
```

## Usage

```typescript
import { Modulq } from '@modulq/core'
import { sqlite } from '@modulq/backend-sqlite'

const q = new Modulq()
q.use(sqlite({ path: './jobs.db' }))

await q.start()
```

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `path` | `string` | *required* | SQLite database file path. Use `':memory:'` for in-memory databases. |

## Pausing

Paused queues are kept in the `paused_queues` table, which `q.start()` adds to existing databases. See [Shutdown and Pausing](../../docs/deployment.md#shutdown-and-pausing).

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
