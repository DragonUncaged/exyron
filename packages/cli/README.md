# @modulq/cli

> Command-line tools for Modulq. Migrate backends, replay dead letters, and verify audit logs.

## Installation

The `@modulq` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
# From the repo root
node packages/cli/dist/index.js --help
```

## Commands

### migrate

Migrate jobs between backends.

```bash
modulq migrate --from sqlite:./jobs.db --to redis://localhost:6379 --dry-run
```

| Flag | Description |
|------|-------------|
| `--from <uri>` | Source backend URI |
| `--to <uri>` | Destination backend URI |
| `--dry-run` | Preview without executing |

### replay

Replay dead-lettered jobs.

```bash
modulq replay --queue email.send --limit 100
```

| Flag | Description |
|------|-------------|
| `--queue <name>` | Queue to replay from |
| `--limit <n>` | Max jobs to replay |

### audit verify

Verify audit log hash chain integrity.

```bash
modulq audit verify --store ./audit.log
```

| Flag | Description |
|------|-------------|
| `--store <path>` | Audit log store path |

## Exports

- `createProgram()` -- Create the Commander program (for embedding)

## License

MIT
