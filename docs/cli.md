# Command-Line Tool

`exyron` looks into the store your queues live in. It shows which queues there are, how many jobs each holds in every state, what a job looks like and which jobs failed, and it puts failed and dead-lettered jobs back in their queue. It talks to the store directly, so your application does not have to be running.

> The `@exyron` packages are not published to npm; do not install them from there. Build them from source first: see [Installation](installation.md#quick-install).

```bash
# From the repo root, after `pnpm build`
node packages/cli/dist/index.js --help
```

The examples on this page write `exyron` for `node packages/cli/dist/index.js`. What follows each command is what the tool printed for a small test store. `[exit code 1]` or `[exit code 2]` under a command marks one that did not exit with 0.

- [Naming the store](#naming-the-store)
- [Commands](#commands): [`queues`](#queues), [`jobs list`](#jobs-list), [`jobs show`](#jobs-show), [`jobs retry`](#jobs-retry), [`dead list`](#dead-list), [`dead replay`](#dead-replay)
- [Dry runs](#dry-runs)
- [JSON output](#json-output)
- [Exit codes and errors](#exit-codes-and-errors)
- [What the tool does not do](#what-the-tool-does-not-do)

## Naming the Store

Every command takes the store from `--store`, or from the environment variable `EXYRON_STORE` when the option is not given. Options come after the command: `exyron queues --store ./queue.db`.

| Store | Value | Storage package it loads |
|-------|-------|--------------------------|
| Redis | `redis://[user[:password]@]host[:port][/db]` or `rediss://...` | `@exyron/backend-redis` |
| Postgres | `postgres://...` or `postgresql://...` | `@exyron/backend-postgres` |
| SQLite | The path of the database file, or `sqlite:<path>` | `@exyron/backend-sqlite` |

Redis options in a query string are unsupported. Percent-encode special characters in the username or password. Give a Redis host name in ASCII: write an internationalized name in its `xn--` form.

- `--prefix <prefix>` is the Redis key prefix, the `keyPrefix` your application gives to `redis()`. Leave it out when the application uses the default. It is taken as it is written: `*`, `?` and `[` in it stand for themselves.
- A Postgres schema is chosen in the URL, as it is for the library: `postgres://host/db?options=-c%20search_path%3Dreporting`.
- The tool loads the storage package of the store you name and no other.
- A SQLite file that does not exist is an error. The tool does not create it.
- The tool stops if the store holds [another major version of the storage format](deployment.md#storage-format-mismatch). On Postgres it needs the right to read the table `exyron_meta`.
- For Postgres and SQLite, use a store the library has already initialized. The library creates the Exyron tables on its first connection. The tool exits with code 1 if those tables are missing.

Whenever the tool prints the store, the password is replaced by `***`. Set `EXYRON_STORE` to keep the password out of your shell history as well. Here the store cannot be reached:

```console
$ exyron queues --store postgres://app:s3cret@127.0.0.1:1/shop
error: cannot connect to postgres://app:***@127.0.0.1:1/shop: connect ECONNREFUSED 127.0.0.1:1
[exit code 1]
```

And here `./new.db` is a SQLite file that no application has opened yet, so it has no tables:

```console
$ exyron queues --store ./new.db
error: cannot connect to sqlite:./new.db: The store holds no Exyron tables. The library creates them on its first connection.
[exit code 1]
```

## Commands

| Command | What it does | Changes data |
|---------|--------------|--------------|
| `exyron queues` | Lists the queues with their job counts and whether they are paused | No |
| `exyron jobs list --queue <name>` | Lists the jobs of a queue | No |
| `exyron jobs show <id>` | Shows everything stored about one job | No |
| `exyron jobs retry <id>...` | Puts failed or dead jobs back in their queue | Yes |
| `exyron dead list` | Lists dead-lettered jobs | No |
| `exyron dead replay --queue <name>` | Puts the dead-lettered jobs of a queue back in it | Yes |

Every command takes `--store`, `--prefix`, `--json` and `--verbose`. The two that change data also take `--dry-run`.

### queues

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

A store counts the states it can count without reading the jobs themselves:

| Store | Counted | How |
|-------|---------|-----|
| SQLite | All six states | One grouped count, answered from the index on `(queue, status, ...)` |
| Postgres | All six states | The same |
| Redis | `pending`, `active`, `dead` | The sizes of the queue's own lists and sorted sets |

Redis keeps completed and failed jobs in no structure of their queue, and the delayed jobs of all queues share one sorted set. The tool prints `-` for those states:

```console
$ exyron queues --store redis://app:s3cret@127.0.0.1:47811/1 --prefix shop
QUEUE    PENDING  SCHEDULED  ACTIVE  COMPLETED  FAILED  DEAD  PAUSED
emails         5          -       1          -       -     3  no
imports        2          -       0          -       -  1030  no
reports        1          -       0          -       -     0  yes

- this store cannot count scheduled, completed or failed jobs without reading every job
```

On Redis, a retry that is waiting out its backoff delay sits with the delayed jobs, so it is not among the pending jobs counted here. It is counted again once the delay has passed.

The queues listed are those that hold or have held a job. SQLite and Postgres read the names from the table `exyron_jobs`. Redis keeps them in the set `<prefix>:queues`, which a queue joins with its first job; see the [storage format](../spec/FORMAT.md#redis-keys). A queue that is paused but has never held a job is not listed.

### jobs list

```
exyron jobs list --queue <name> [--status <state>] [--limit <n>] [--offset <n>]
```

Lists the jobs of one queue, newest first, 20 at a time unless `--limit` says otherwise. `--status` is one of `pending`, `scheduled`, `active`, `completed`, `failed`, `dead`. `ATTEMPTS` is the attempt a job is on and the number it is allowed.

```console
$ exyron jobs list --queue emails --limit 5
ID                          NAME          STATE   ATTEMPTS  CREATED               STARTED               FINISHED  ERROR
01MAKSK0QDNB0J3Z30NCP8485V  send-invoice  active  1/3       2026-12-24T08:10:30Z  2026-12-24T10:29:45Z  -         -
01MAKSK0QDBGMVNJK8RPXRCMC3  send-invoice  dead    1/3       2026-12-24T08:10:23Z  2026-12-24T10:29:45Z  -         SMTP 550: mailbox unavailable
01MAKSK0QD8A1EBA0HVRYP27YZ  send-invoice  dead    1/3       2026-12-24T08:10:16Z  2026-12-24T10:29:45Z  -         SMTP 550: mailbox unavailable
01MAKSK0QD8H1SVS2779083AZR  send-invoice  dead    1/3       2026-12-24T08:10:09Z  2026-12-24T10:29:45Z  -         SMTP 550: mailbox unavailable
01MAKSK0QD3057W295VJ7VD6G1  send-invoice  failed  1/3       2026-12-24T08:10:02Z  2026-12-24T10:29:45Z  -         Template "invoice-v2" not found

Showing 1 to 5 of 15 jobs in "emails". Next page: --offset 5
```

```console
$ exyron jobs list --queue emails --status failed
ID                          NAME          STATE   ATTEMPTS  CREATED               STARTED               FINISHED  ERROR
01MAKSK0QD3057W295VJ7VD6G1  send-invoice  failed  1/3       2026-12-24T08:10:02Z  2026-12-24T10:29:45Z  -         Template "invoice-v2" not found

Showing 1 to 1 of 1 failed job in "emails".
```

### jobs show

```
exyron jobs show <id>
```

```console
$ exyron jobs show 01MAKSK0QDBGMVNJK8RPXRCMC3
id:        01MAKSK0QDBGMVNJK8RPXRCMC3
queue:     emails
name:      send-invoice
state:     dead
attempt:   1 of 3
priority:  9
created:   2026-12-24T08:10:23Z
started:   2026-12-24T10:29:45Z
finished:  -
timeout:   30000 ms
backoff:   exponential
error:     SMTP 550: mailbox unavailable
retryable: no
payload:
  {
    "invoice": "INV-2046"
  }
```

Fields that have no value, such as the tenant or the workflow of a job that has none, are left out. A finished job also shows its `result`.

### jobs retry

```
exyron jobs retry <id>... [--dry-run]
```

Puts jobs that are `failed` or `dead` back in their queue as `pending`, each on its next attempt. This is `q.retry(id)` of the library. A job in any other state is refused and left as it is. The other jobs named are still retried, and the exit code is 1.

```console
$ exyron jobs retry 01MAKSK0QD3057W295VJ7VD6G1 01MAKSK0QDBGMVNJK8RPXRCMC3 01MAKSK0QCQ6NTYT8ESBTCR3XM
Store: sqlite:./queue.db
RESULT   ID                          DETAIL
retried  01MAKSK0QD3057W295VJ7VD6G1  send-invoice in "emails", was failed on attempt 1
retried  01MAKSK0QDBGMVNJK8RPXRCMC3  send-invoice in "emails", was dead on attempt 1
refused  01MAKSK0QCQ6NTYT8ESBTCR3XM  Job "01MAKSK0QCQ6NTYT8ESBTCR3XM" is neither failed nor in dead letter (status: pending)

Retried 2 of 3 jobs.
error: 1 job was not retried
[exit code 1]
```

### dead list

```
exyron dead list [--queue <name>] [--limit <n>]
```

Lists dead-lettered jobs, newest first, of one queue or of all.

```console
$ exyron dead list --queue emails
ID                          QUEUE   NAME          ATTEMPTS  CREATED               STARTED               ERROR
01MAKSK0QDBGMVNJK8RPXRCMC3  emails  send-invoice  1/3       2026-12-24T08:10:23Z  2026-12-24T10:29:45Z  SMTP 550: mailbox unavailable
01MAKSK0QD8A1EBA0HVRYP27YZ  emails  send-invoice  1/3       2026-12-24T08:10:16Z  2026-12-24T10:29:45Z  SMTP 550: mailbox unavailable
01MAKSK0QD8H1SVS2779083AZR  emails  send-invoice  1/3       2026-12-24T08:10:09Z  2026-12-24T10:29:45Z  SMTP 550: mailbox unavailable

Showing 3 of 3 dead jobs in "emails".
```

### dead replay

```
exyron dead replay --queue <name> (--limit <n> | --all) [--dry-run]
```

Puts the dead-lettered jobs of a queue back in it. This is `q.deadLetter.replayAll()` of the library. You say how far it goes: `--limit <n>` replays at most `n` jobs, newest first, in the order `dead list` shows them, and `--all` replays every one. With neither, the tool stops:

```console
$ exyron dead replay --queue imports
error: say how many dead jobs to replay: --limit <n> for at most n, or --all for every dead job of the queue
(add --help to see how the command is used)
[exit code 2]
```

```console
$ exyron dead replay --queue imports --all
Store: sqlite:./queue.db
Replayed 1028 dead jobs of "imports". The queue has 0 dead jobs left.
```

If the store fails partway through, the tool says how many jobs it did put back and exits with 1. Here a Postgres store gave up waiting for a job that another session had locked. `lock_timeout` in the URL tells it to wait no longer than a second:

```console
$ export EXYRON_STORE='postgres://app:s3cret@127.0.0.1:47822/shop?options=-c%20lock_timeout%3D1s'
```

```console
$ exyron dead replay --queue emails --all
Store: postgres://app:***@127.0.0.1:47822/shop?options=-c%20lock_timeout%3D1s
Replayed 2 dead jobs of "emails". The remaining count is unavailable.
error: canceling statement due to lock timeout
[exit code 1]
```

The two jobs are back in their queue. The tool does not count the dead jobs that are left after a failure. Run the command again once the store answers: it takes the jobs that are still dead.

`--limit` bounds the jobs replayed and the job records kept in memory, here as in `jobs list` and `dead list`. It does not bound the read on Redis: a listing there still reads every job record under the prefix, whatever the limit, because that store has no index of jobs by queue and state. Redis also remembers one key per matching job during the scan, so this memory grows with the number of matches even with a limit. An empty `--queue` is a usage error for `jobs list`, `dead list` and `dead replay`.

## Dry Runs

With `--dry-run`, `jobs retry` and `dead replay` check and report as usual and change nothing. A dry run names the jobs a real run with the same options handles.

```console
$ exyron jobs retry 01MAKSK0QD3057W295VJ7VD6G1 01MAKSK0QDBGMVNJK8RPXRCMC3 --dry-run
Store: sqlite:./queue.db
RESULT       ID                          DETAIL
would retry  01MAKSK0QD3057W295VJ7VD6G1  send-invoice in "emails", was failed on attempt 1
would retry  01MAKSK0QDBGMVNJK8RPXRCMC3  send-invoice in "emails", was dead on attempt 1

Dry run: 2 of 2 jobs would be retried. Nothing was changed.
```

```console
$ exyron dead replay --queue imports --limit 100 --dry-run
Store: sqlite:./queue.db
Dry run: 100 dead jobs of "imports" would be replayed. Nothing was changed. The queue has 1030 dead jobs.
```

## JSON Output

With `--json` a command prints one JSON document on stdout and nothing else. Every document has `store`, with the password hidden.

| Command | Document |
|---------|----------|
| `queues` | `{ store, queues: [{ name, paused, counts: { pending, scheduled, active, completed, failed, dead } }] }` |
| `jobs list` | `{ store, queue, status, total, limit, offset, hasMore, jobs }` |
| `jobs show` | `{ store, job }` |
| `jobs retry` | `{ store, dryRun, retried, refused, jobs }` |
| `dead list` | `{ store, queue, total, limit, hasMore, jobs }` |
| `dead replay` | `{ store, queue, dryRun, replayed, remaining, jobs }` |

- A count the store cannot give is `null`.
- `jobs` holds whole jobs for `jobs list` and `dead list`, with times in ISO 8601.
- For `jobs retry`, each entry of `jobs` is `{ id, retried: true, queue, name, status, attempt }`, where `status` and `attempt` are those the job had, or `{ id, retried: false, code, reason }`.
- For `dead replay`, `jobs` holds the ids of the jobs replayed and `remaining` is the number of dead jobs the queue has afterwards.
- In a dry run, `dryRun` is `true` and the numbers say what a real run would do.

```console
$ exyron jobs show 01MAKSK0QCBDAT2FWT1MTXTAZ5 --json
{
  "store": "sqlite:./queue.db",
  "job": {
    "id": "01MAKSK0QCBDAT2FWT1MTXTAZ5",
    "queue": "emails",
    "name": "send-invoice",
    "payload": {
      "invoice": "INV-2042"
    },
    "status": "completed",
    "priority": 9,
    "maxRetries": 3,
    "attempt": 1,
    "backoff": "exponential",
    "timeout": 30000,
    "result": {
      "accepted": true
    },
    "meta": {},
    "createdAt": "2026-12-24T08:09:55.322Z",
    "startedAt": "2026-12-24T10:29:45.325Z",
    "completedAt": "2026-12-24T10:29:45.325Z"
  }
}
```

```console
$ exyron dead replay --queue imports --limit 2 --json
{
  "store": "sqlite:./queue.db",
  "queue": "imports",
  "dryRun": false,
  "replayed": 2,
  "remaining": 1028,
  "jobs": [
    "01MAKSK0QXR6NB23EPVZDT6J59",
    "01MAKSK0QXCECK87VEJZW75HKQ"
  ]
}
```

Errors go to stderr. When `jobs retry` refuses individual jobs, it prints the results and exits with 1. If `dead replay` fails partway through, it prints the number of confirmed replays, or their IDs and an `error` field in JSON, then exits with 1. If only the final count fails, `dead replay` reports the replays with `remaining: null` in JSON, warns on stderr and exits with 0.

The document of a replay that failed partway names the jobs that were put back. Here the same store refused the third of five:

```console
$ exyron dead replay --queue imports --limit 5 --json
{
  "store": "postgres://app:***@127.0.0.1:47822/shop?options=-c%20lock_timeout%3D1s",
  "queue": "imports",
  "dryRun": false,
  "replayed": 2,
  "remaining": null,
  "jobs": [
    "01MAKZDMJ63Z7PT5Y0MTF6VWHK",
    "01MAKZDMJ6VZ58NJW31ND3KRS7"
  ],
  "error": "canceling statement due to lock timeout"
}
error: canceling statement due to lock timeout
[exit code 1]
```

## Exit Codes and Errors

| Code | Meaning |
|------|---------|
| 0 | The command did what it was asked |
| 1 | The operation failed: the store cannot be reached or holds another major version of the storage format, there is no such job, or a job was refused |
| 2 | The command line is wrong: an unknown command or option, a missing or invalid value, or no store named |

Errors go to stderr as one line that starts with `error:`. Add `--verbose` for the stack.

```console
$ exyron jobs show no-such-job
error: no job with the id "no-such-job"
[exit code 1]
```

```console
$ exyron queues
error: no store named: pass --store <url-or-file> or set EXYRON_STORE to a Redis URL, a Postgres URL or a SQLite file
(add --help to see how the command is used)
[exit code 2]
```

## What the Tool Does Not Do

- It does not pause or resume queues, delete or purge jobs, manage schedules or follow events as they happen. Use the library for those.
- `exyron migrate` and `exyron audit verify` are previews that print a plan and do nothing.
- On Redis, `jobs list`, `dead list` and `dead replay` read every job of the key prefix, as the Redis storage does for any listing, so they take time on a large store. `queues` does not.
- On Redis, a queue whose jobs all arrived before the store kept the set of queue names is not listed until its name is added by hand: `SADD <prefix>:queues <name>`.
