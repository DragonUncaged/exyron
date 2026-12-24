# @exyron/cli

> Inspect the queues of an Exyron store and put failed jobs back, from the command line.

## Installation

The `@exyron` packages are not published to npm; do not install them from there, and see [building from source](../../docs/installation.md#quick-install) first.

```bash
# From the repo root
node packages/cli/dist/index.js --help
```

The examples below write `exyron` for `node packages/cli/dist/index.js`. The full guide, with the output of every command, is in [docs/cli.md](../../docs/cli.md).

## The Store

Every command below takes the store from `--store`, or from the environment variable `EXYRON_STORE` when the option is not given.

| Store | Value |
|-------|-------|
| Redis | `redis://[user[:password]@]host[:port][/db]` or `rediss://...` |
| Postgres | `postgres://...` or `postgresql://...` |
| SQLite | The path of the database file, or `sqlite:<path>` |

Redis options in a query string are unsupported. Percent-encode special characters in the username or password.

The tool loads `@exyron/backend-redis`, `@exyron/backend-postgres` or `@exyron/backend-sqlite` only when a store of that kind is named. Whenever it prints the store, the password is replaced by `***`. For Postgres and SQLite, the library creates the Exyron tables on its first connection. The tool requires those tables to exist.

```console
$ export EXYRON_STORE=./queue.db
```

```console
$ exyron queues
QUEUE    PENDING  SCHEDULED  ACTIVE  COMPLETED  FAILED  DEAD  PAUSED
emails         5          2       1          3       1     3  no
imports        2          0       0          0       0  1030  no
reports        1          0       0          1       0     0  yes
```

## Commands

| Command | What it does |
|---------|--------------|
| `exyron queues` | List the queues with their job counts and whether they are paused |
| `exyron jobs list --queue <name> [--status <state>] [--limit <n>] [--offset <n>]` | List the jobs of a queue, newest first |
| `exyron jobs show <id>` | Show everything stored about one job |
| `exyron jobs retry <id>... [--dry-run]` | Put failed or dead jobs back in their queue |
| `exyron dead list [--queue <name>] [--limit <n>]` | List dead-lettered jobs, newest first |
| `exyron dead replay --queue <name> (--limit <n> \| --all) [--dry-run]` | Put the dead-lettered jobs of a queue back in it |

`jobs retry` and `dead replay` change data. They go through `q.retry()` and `q.deadLetter.replayAll()` of the library, and with `--dry-run` they report what they would do and change nothing. For `dead replay`, `--limit` bounds the jobs replayed and the job records kept in memory. On Redis every listing still reads every job record under the prefix, whatever the limit.

```console
$ exyron jobs retry 01MAKSK0QD3057W295VJ7VD6G1 01MAKSK0QDBGMVNJK8RPXRCMC3 --dry-run
Store: sqlite:./queue.db
RESULT       ID                          DETAIL
would retry  01MAKSK0QD3057W295VJ7VD6G1  send-invoice in "emails", was failed on attempt 1
would retry  01MAKSK0QDBGMVNJK8RPXRCMC3  send-invoice in "emails", was dead on attempt 1

Dry run: 2 of 2 jobs would be retried. Nothing was changed.
```

```console
$ exyron dead replay --queue imports --all
Store: sqlite:./queue.db
Replayed 1028 dead jobs of "imports". The queue has 0 dead jobs left.
```

### Options of every command

| Flag | Description |
|------|-------------|
| `--store <url-or-file>` | Redis URL, Postgres URL or SQLite file. Default: `$EXYRON_STORE` |
| `--prefix <prefix>` | Redis key prefix, when the store was not written with the default one |
| `--json` | Print one JSON document on stdout and nothing else |
| `--verbose` | Print the stack of an error |

### Exit codes

| Code | Meaning |
|------|---------|
| 0 | The command did what it was asked |
| 1 | The operation failed: the store cannot be reached, there is no such job, or a job was refused |
| 2 | The command line is wrong |

Errors go to stderr. If replay fails partway, stdout reports the confirmed replay count, or the IDs and error in JSON, and the command exits with 1. If only the final count fails, the command reports the replays with the remaining count unavailable, warns on stderr and exits with 0.

## Previews

The `migrate` and `audit verify` previews only print a plan.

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

### audit verify

Preview an audit log hash chain verification.

```bash
node packages/cli/dist/index.js audit verify --store ./audit.log
```

| Flag | Description |
|------|-------------|
| `--store <path>` | Audit log store path |

## Exports

- `createProgram(io?)` -- Create the Commander program (for embedding)
- `run(argv, io?)` -- Run one command line and return its exit code

## License

MIT
