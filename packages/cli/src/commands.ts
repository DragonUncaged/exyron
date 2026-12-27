import { InvalidArgumentError, Option } from 'commander'
import type { Command } from 'commander'
import { ExyronError, errorMessage } from '@exyron/core'
import type { Job, JobCounts, JobStatus } from '@exyron/core'
import { CliError, USAGE_HINT, UsageError } from './errors.js'
import { NONE, attempts, count, document, fields, indented, plain, short, table, time } from './output.js'
import type { Column, Io } from './output.js'
import { STORE_VARIABLE, openStore, resolveStore, withoutSecrets } from './store.js'
import type { OpenStore, StoreTarget } from './store.js'

const STATES: JobStatus[] = ['pending', 'scheduled', 'active', 'completed', 'failed', 'dead']

/** How many jobs a listing shows when `--limit` is not given */
const LIST_LIMIT = 20

/** How many queues are asked for their counts at a time */
const QUEUES_AT_A_TIME = 16

/** Thrown once an error has been printed, to carry the exit code out of commander. */
export class Exit extends Error {
  constructor(readonly exitCode: number) {
    super(`exit ${exitCode}`)
  }
}

interface CommonOptions {
  store?: string
  prefix?: string
  json?: boolean
  verbose?: boolean
}

/** What a command found or did, in both forms it can be printed in. */
interface Outcome {
  json: Record<string, unknown>
  text(): string
  warning?: string
  /** Set when part of the work failed: printed as the error, and the exit code is 1 */
  failure?: string
  /** The error behind `failure`, whose stack `--verbose` prints */
  cause?: unknown
  causes?: Error[]
}

type Handler<Options> = (store: OpenStore, opts: Options, args: string[]) => Promise<Outcome>

/** Throws a `UsageError` for a command line that cannot be carried out. Runs before anything connects. */
type Check<Options> = (opts: Options) => void

/** The options every command that reads or changes a store takes. */
function onStore(command: Command): Command {
  return command
    .allowExcessArguments(false)
    .option('--store <url-or-file>', `Redis URL, Postgres URL or SQLite file (default: $${STORE_VARIABLE})`)
    .option('--prefix <prefix>', 'Redis key prefix, when the store was not written with the default one')
    .option('--json', 'print one JSON document instead of text')
    .option('--verbose', 'print the stack of an error')
}

function changesData(command: Command): Command {
  return command.option('--dry-run', 'check and report, and change nothing')
}

function queueName(value: string): string {
  if (!value) throw new InvalidArgumentError('The queue name must not be empty.')
  return value
}

function wholeNumber(least: number): (value: string) => number {
  return value => {
    const parsed = Number(value)
    if (!/^\d+$/.test(value) || !Number.isSafeInteger(parsed) || parsed < least) {
      throw new InvalidArgumentError(`Give a whole number, ${least} or more.`)
    }
    return parsed
  }
}

/**
 * Wrap a command: find the store, connect, run, print, disconnect. Every error ends
 * here, so that nothing reaches the terminal with a password in it.
 */
function action<Options extends CommonOptions>(io: Io, handler: Handler<Options>, check?: Check<Options>) {
  return async (...received: unknown[]): Promise<void> => {
    const command = received.at(-1) as Command
    const opts = command.opts<Options>()
    const args = (command.processedArgs as unknown[]).flat().map(String)
    let target: StoreTarget | undefined
    let store: OpenStore | undefined
    let outcome: Outcome | undefined
    try {
      check?.(opts)
      target = resolveStore(opts, io.env)
      store = await openStore(target)
      outcome = await handler(store, opts, args)
      io.stdout(opts.json ? document({ store: target.shown, ...outcome.json }) : `${outcome.text()}\n`)
      if (outcome.warning) io.stderr(`warning: ${outcome.warning}\n`)
      if (outcome.failure !== undefined) {
        throw new CliError(outcome.failure, outcome.cause === undefined ? undefined : { cause: outcome.cause })
      }
    } catch (error) {
      if (error instanceof UsageError) {
        io.stderr(`error: ${error.message}\n${USAGE_HINT}\n`)
        throw new Exit(error.exitCode)
      }
      const clean = (text: string) => target ? withoutSecrets(text, target) : text
      io.stderr(`error: ${clean(errorMessage(error))}\n`)
      if (opts.verbose) {
        io.stderr(`${clean(stackOf(error))}\n`)
        for (const cause of outcome?.causes ?? []) io.stderr(`${clean(stackOf(cause))}\n`)
      }
      throw new Exit(error instanceof CliError ? error.exitCode : 1)
    } finally {
      await store?.close()
    }
  }
}

/** The stack of an error and of what caused it. */
function stackOf(error: unknown): string {
  const stacks: string[] = []
  for (let at: unknown = error; at instanceof Error && stacks.length < 5; at = at.cause) {
    stacks.push(at.stack ?? String(at))
  }
  return stacks.join('\ncaused by: ')
}

export function registerStoreCommands(program: Command, io: Io): void {
  onStore(program.command('queues'))
    .description('List the queues of a store, with the number of jobs in each state')
    .action(action(io, queues))

  const jobs = program
    .command('jobs')
    .description('Inspect jobs and retry failed ones')

  onStore(jobs.command('list'))
    .description('List the jobs of a queue, newest first')
    .requiredOption('--queue <name>', 'the queue to list', queueName)
    .addOption(new Option('--status <state>', 'only jobs in this state').choices(STATES))
    .option('--limit <n>', 'how many jobs to show', wholeNumber(1), LIST_LIMIT)
    .option('--offset <n>', 'how many jobs to skip first', wholeNumber(0), 0)
    .action(action(io, listJobs))

  onStore(jobs.command('show'))
    .description('Show everything a store holds about one job')
    .argument('<id>', 'the id of the job')
    .action(action(io, showJob))

  changesData(onStore(jobs.command('retry')))
    .description('Put failed or dead jobs back in their queue, to run again')
    .argument('<id...>', 'the ids of the jobs')
    .action(action(io, retryJobs))

  const dead = program
    .command('dead')
    .description('Inspect and replay dead-lettered jobs')

  onStore(dead.command('list'))
    .description('List dead-lettered jobs, newest first')
    .option('--queue <name>', 'only the dead jobs of this queue', queueName)
    .option('--limit <n>', 'how many jobs to show', wholeNumber(1), LIST_LIMIT)
    .action(action(io, listDead))

  changesData(onStore(dead.command('replay')))
    .description('Put the dead-lettered jobs of a queue back in it, newest first')
    .requiredOption('--queue <name>', 'the queue whose dead jobs to replay', queueName)
    .option('--limit <n>', 'replay at most this many jobs', wholeNumber(1))
    .option('--all', 'replay every dead job of the queue')
    .action(action(io, replayDead, replayScope))
}

// ── queues ──────────────────────────────────────────────────────────────────

interface QueueRow {
  name: string
  paused: boolean | null
  /** A state the store cannot count is null */
  counts: Record<JobStatus, number | null>
}

async function queues({ backend }: OpenStore): Promise<Outcome> {
  if (!backend.listQueues || !backend.countJobs) {
    throw new CliError(`the "${backend.name}" storage cannot list its queues`)
  }
  const names = (await backend.listQueues()).sort()
  const rows: QueueRow[] = []
  for (let i = 0; i < names.length; i += QUEUES_AT_A_TIME) {
    rows.push(...await Promise.all(names.slice(i, i + QUEUES_AT_A_TIME).map(async (name): Promise<QueueRow> => {
      const [counts, paused] = await Promise.all([
        backend.countJobs!(name),
        backend.isQueuePaused ? backend.isQueuePaused(name) : null,
      ])
      return { name, paused, counts: everyState(counts) }
    })))
  }

  const columns: Array<Column<QueueRow>> = [
    { header: 'QUEUE', value: row => row.name },
    ...STATES.map((state): Column<QueueRow> => ({
      header: state.toUpperCase(),
      value: row => row.counts[state] ?? NONE,
      align: 'right',
    })),
    { header: 'PAUSED', value: row => row.paused === null ? NONE : row.paused ? 'yes' : 'no' },
  ]
  const uncounted = STATES.filter(state => rows.some(row => row.counts[state] === null))
  const text = () => rows.length === 0
    ? 'No queues.'
    : [
        table(columns, rows),
        ...(uncounted.length > 0
          ? ['', `${NONE} this store cannot count ${list(uncounted)} jobs without reading every job`]
          : []),
      ].join('\n')
  return { json: { queues: rows }, text }
}

function everyState(counts: JobCounts): Record<JobStatus, number | null> {
  return Object.fromEntries(STATES.map(state => [state, counts[state] ?? null])) as Record<JobStatus, number | null>
}

function list(words: string[]): string {
  return words.length < 2 ? words.join('') : `${words.slice(0, -1).join(', ')} or ${words.at(-1)}`
}

// ── jobs ────────────────────────────────────────────────────────────────────

const JOB_COLUMNS: Array<Column<Job>> = [
  { header: 'ID', value: job => job.id },
  { header: 'NAME', value: job => job.name },
  { header: 'STATE', value: job => job.status },
  { header: 'ATTEMPTS', value: attempts },
  { header: 'CREATED', value: job => time(job.createdAt) },
  { header: 'STARTED', value: job => time(job.startedAt) },
  { header: 'FINISHED', value: job => time(job.completedAt) },
  { header: 'ERROR', value: job => short(job.error?.message) },
]

interface ListOptions extends CommonOptions {
  queue: string
  status?: JobStatus
  limit: number
  offset: number
}

async function listJobs({ backend }: OpenStore, opts: ListOptions): Promise<Outcome> {
  const page = await backend.listJobs({
    queue: opts.queue,
    ...(opts.status ? { status: opts.status } : {}),
    limit: opts.limit,
    offset: opts.offset,
  })
  const text = () => {
    const jobs = (amount: number) => `${opts.status ? `${opts.status} ` : ''}${amount === 1 ? 'job' : 'jobs'} in "${plain(opts.queue)}"`
    if (page.data.length === 0) {
      return `No ${jobs(0)}${page.total === 0 ? '' : ` from offset ${opts.offset} on (${page.total} in all)`}.`
    }
    const last = opts.offset + page.data.length
    return [
      table(JOB_COLUMNS, page.data),
      '',
      `Showing ${opts.offset + 1} to ${last} of ${page.total} ${jobs(page.total)}.${page.hasMore ? ` Next page: --offset ${last}` : ''}`,
    ].join('\n')
  }
  return {
    json: {
      queue: opts.queue,
      status: opts.status ?? null,
      total: page.total,
      limit: opts.limit,
      offset: opts.offset,
      hasMore: page.hasMore,
      jobs: page.data,
    },
    text,
  }
}

async function showJob({ backend }: OpenStore, _opts: CommonOptions, [id]: string[]): Promise<Outcome> {
  const job = await backend.getJob(id!)
  if (!job) throw new CliError(`no job with the id "${plain(id!)}"`)
  return { json: { job }, text: () => describeJob(job) }
}

/** Every field of a job that has a value, the long ones last. */
function describeJob(job: Job): string {
  const optional = (name: string, value: unknown): Array<[string, string]> =>
    value === undefined || value === null ? [] : [[name, value instanceof Date ? time(value) : plain(String(value))]]
  const error = job.error
  const lines = [fields([
    ['id', plain(job.id)],
    ['queue', plain(job.queue)],
    ['name', plain(job.name)],
    ['state', job.status],
    ['attempt', `${job.attempt} of ${job.maxRetries}`],
    ['priority', String(job.priority)],
    ['created', time(job.createdAt)],
    ['started', time(job.startedAt)],
    ['finished', time(job.completedAt)],
    ...optional('run at', job.runAt),
    ...optional('deadline', job.deadline),
    ...optional('cron', job.cron),
    ['timeout', job.timeout === 0 ? 'none' : `${job.timeout} ms`],
    ['backoff', typeof job.backoff === 'function' ? 'custom' : job.backoff],
    ...optional('backoff base', job.backoffBase),
    ...optional('backoff cap', job.backoffCap),
    ...optional('backoff jitter', job.backoffJitter),
    ...optional('tenant', job.tenantId),
    ...optional('idempotency key', job.idempotencyKey),
    ...optional('schema version', job.schemaVersion),
    ...optional('workflow', job.workflowId),
    ...optional('step', job.stepId),
    ...optional('parent job', job.parentJobId),
    ...optional('trace', job.traceId),
    ...optional('span', job.spanId),
    ...(error
      ? [
          ['error', plain(error.message)] as [string, string],
          ...optional('error code', error.code),
          ...optional('error category', error.category),
          ['retryable', error.retryable ? 'yes' : 'no'] as [string, string],
        ]
      : []),
  ])]
  if (error?.stack) lines.push('error stack:', ...error.stack.split('\n').map(line => `  ${plain(line)}`))
  lines.push('payload:', indented(job.payload))
  if (job.result !== undefined) lines.push('result:', indented(job.result))
  if (Object.keys(job.meta ?? {}).length > 0) lines.push('meta:', indented(job.meta))
  return lines.join('\n')
}

interface ChangeOptions extends CommonOptions {
  dryRun?: boolean
}

type Retried =
  | { id: string; retried: true; queue: string; name: string; status: JobStatus; attempt: number }
  | { id: string; retried: false; code: string | null; reason: string }

async function retryJobs({ queue, target }: OpenStore, opts: ChangeOptions, ids: string[]): Promise<Outcome> {
  const dryRun = opts.dryRun === true
  const jobs: Retried[] = []
  const causes: Error[] = []
  for (const id of new Set(ids)) {
    try {
      // The library's own retry: it refuses a job that is neither failed nor dead
      const job = await queue.retry(id, { dryRun })
      jobs.push({ id, retried: true, queue: job.queue, name: job.name, status: job.status, attempt: job.attempt })
    } catch (error) {
      const found = (error as { code?: unknown } | null)?.code
      const code = typeof found === 'string' ? found : null
      if (error instanceof Error && !(error instanceof ExyronError && (code === 'JOB_NOT_FOUND' || code === 'INVALID_STATE'))) {
        causes.push(error)
      }
      // The library puts the code in front of what it says; here the code has a place of its own
      const reason = withoutSecrets(errorMessage(error), target).replace(`[${code}] `, '')
      jobs.push({ id, retried: false, code, reason })
    }
  }
  const retried = jobs.filter(job => job.retried).length
  const refused = jobs.length - retried

  const text = () => {
    const rows = jobs.map(job => job.retried
      ? [dryRun ? 'would retry' : 'retried', job.id, `${job.name} in "${job.queue}", was ${job.status} on attempt ${job.attempt}`]
      : ['refused', job.id, job.reason])
    return [
      `Store: ${target.shown}`,
      table([0, 1, 2].map(i => ({ header: ['RESULT', 'ID', 'DETAIL'][i]!, value: (row: string[]) => row[i]! })), rows),
      '',
      dryRun
        ? `Dry run: ${retried} of ${count(jobs.length, 'job')} would be retried. Nothing was changed.`
        : `Retried ${retried} of ${count(jobs.length, 'job')}.`,
    ].join('\n')
  }
  return {
    json: { dryRun, retried, refused, jobs },
    text,
    causes,
    ...(refused > 0 ? { failure: `${count(refused, 'job')} ${dryRun ? 'would not be' : refused === 1 ? 'was not' : 'were not'} retried` } : {}),
  }
}

// ── dead ────────────────────────────────────────────────────────────────────

const DEAD_COLUMNS: Array<Column<Job>> = [
  { header: 'ID', value: job => job.id },
  { header: 'QUEUE', value: job => job.queue },
  { header: 'NAME', value: job => job.name },
  { header: 'ATTEMPTS', value: attempts },
  { header: 'CREATED', value: job => time(job.createdAt) },
  { header: 'STARTED', value: job => time(job.startedAt) },
  { header: 'ERROR', value: job => short(job.error?.message) },
]

interface DeadListOptions extends CommonOptions {
  queue?: string
  limit: number
}

async function listDead({ queue }: OpenStore, opts: DeadListOptions): Promise<Outcome> {
  const page = await queue.deadLetter.list({
    ...(opts.queue === undefined ? {} : { queue: opts.queue }),
    limit: opts.limit,
  })
  const where = opts.queue === undefined ? '' : ` in "${plain(opts.queue)}"`
  const text = () => page.data.length === 0
    ? `No dead jobs${where}.`
    : [
        table(DEAD_COLUMNS, page.data),
        '',
        `Showing ${page.data.length} of ${count(page.total, 'dead job')}${where}.`,
      ].join('\n')
  return {
    json: { queue: opts.queue ?? null, total: page.total, limit: opts.limit, hasMore: page.hasMore, jobs: page.data },
    text,
  }
}

interface ReplayOptions extends ChangeOptions {
  queue: string
  limit?: number
  all?: boolean
}

/** A replay says how far it goes: a forgotten `--limit` must not empty the dead letters. */
function replayScope(opts: ReplayOptions): void {
  if (opts.all && opts.limit !== undefined) throw new UsageError('--limit and --all cannot be used together')
  if (!opts.all && opts.limit === undefined) {
    throw new UsageError('say how many dead jobs to replay: --limit <n> for at most n, or --all for every dead job of the queue')
  }
}

async function replayDead({ queue, backend, target }: OpenStore, opts: ReplayOptions): Promise<Outcome> {
  const dryRun = opts.dryRun === true
  const jobs: string[] = []
  let failure: string | undefined
  let cause: unknown
  let warning: string | undefined
  let remaining: number | null = null
  try {
    await queue.deadLetter.replayAll(
      { queue: opts.queue, ...(opts.limit === undefined ? {} : { limit: opts.limit }) },
      { dryRun, onJob: job => { jobs.push(job.id) } },
    )
  } catch (error) {
    failure = withoutSecrets(errorMessage(error), target)
    cause = error
  }
  if (failure === undefined) {
    try {
      remaining = (await backend.countJobs?.(opts.queue))?.dead ?? null
    } catch (error) {
      warning = `could not count remaining dead jobs: ${withoutSecrets(errorMessage(error), target)}`
    }
  }

  const replayed = jobs.length
  const text = () => {
    const of = `of "${plain(opts.queue)}"`
    const held = remaining === null
      ? ' The remaining count is unavailable.'
      : ` The queue has ${count(remaining, 'dead job')}${dryRun ? '' : ' left'}.`
    return [
      `Store: ${target.shown}`,
      dryRun
        ? `Dry run: ${count(replayed, 'dead job')} ${of} would be replayed. Nothing was changed.${held}`
        : `Replayed ${count(replayed, 'dead job')} ${of}.${held}`,
    ].join('\n')
  }
  return {
    json: { queue: opts.queue, dryRun, replayed, remaining, jobs, ...(failure === undefined ? {} : { error: failure }) },
    text,
    ...(warning === undefined ? {} : { warning }),
    ...(failure === undefined ? {} : { failure, cause }),
  }
}
