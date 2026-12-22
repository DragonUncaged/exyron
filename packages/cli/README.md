# @modulq/cli

> Command-line previews for Modulq.

## Installation

The `@modulq` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
# From the repo root
node packages/cli/dist/index.js --help
```

## Commands

The `migrate`, `audit verify`, and `replay` previews only print a plan.

### migrate

Preview a job migration between backends.

```bash
node packages/cli/dist/index.js migrate --from sqlite:./jobs.db --to redis://localhost:6379 --dry-run
```

| Flag | Description |
|------|-------------|
| `--from <uri>` | Source backend URI |
| `--to <uri>` | Destination backend URI |
| `--dry-run` | Mark the printed plan as a dry run |

### replay

Preview a replay of dead-lettered jobs.

```bash
node packages/cli/dist/index.js replay --queue email.send --limit 100
```

| Flag | Description |
|------|-------------|
| `--queue <name>` | Queue to replay from |
| `--limit <n>` | Max jobs to replay |

### audit verify

Preview an audit log hash chain verification.

```bash
node packages/cli/dist/index.js audit verify --store ./audit.log
```

| Flag | Description |
|------|-------------|
| `--store <path>` | Audit log store path |

## Exports

- `createProgram()` -- Create the Commander program (for embedding)

## License

MIT
