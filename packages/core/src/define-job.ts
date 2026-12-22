import type { EnqueueOpts, JobContext, TypedJob } from './types.js'
import type { StandardSchemaV1 } from './standard-schema.js'
import { ExyronError, PayloadValidationError, type PayloadIssue } from './errors.js'

/** A job name bound to its payload schema. Create one with `defineJob`. */
export interface JobDefinition<S extends StandardSchemaV1 = StandardSchemaV1<any, any>> {
  readonly name: string
  readonly schema: S
  readonly defaults: Readonly<EnqueueOpts>
}

/** The payload a definition accepts at enqueue: the schema's input. */
export type JobInput<D> = D extends JobDefinition<infer S> ? StandardSchemaV1.InferInput<S> : never

/** The payload a definition's handler receives: the schema's output. */
export type JobOutput<D> = D extends JobDefinition<infer S> ? StandardSchemaV1.InferOutput<S> : never

export interface TypedJobContext<TPayload> extends JobContext {
  job: TypedJob<TPayload>
}

export type TypedJobHandler<TPayload> = (ctx: TypedJobContext<TPayload>) => Promise<unknown>

/** One `enqueueBulk` item. The payload is typed when `name` is a definition. */
export interface BulkItem<N extends string | JobDefinition> {
  name: N
  payload: N extends JobDefinition ? JobInput<N> : unknown
  opts?: EnqueueOpts
}

/**
 * Define a job once: its name, its payload schema, and default enqueue options.
 * Pass the result wherever a job name is accepted.
 */
export function defineJob<S extends StandardSchemaV1>(
  name: string,
  schema: S,
  defaults: EnqueueOpts = {},
): JobDefinition<S> {
  if (typeof name !== 'string' || name === '') {
    throw new ExyronError('INVALID_JOB_DEFINITION', 'A job definition needs a non-empty name')
  }
  if (typeof schema?.['~standard']?.validate !== 'function') {
    throw new ExyronError(
      'INVALID_JOB_DEFINITION',
      `The schema of job "${name}" does not implement Standard Schema v1 (https://standardschema.dev)`,
    )
  }
  return Object.freeze({ name, schema, defaults: Object.freeze(captureOpts(defaults)) })
}

/** Every enqueue option; the compiler rejects this list if one is missing. */
const OPTION_KEYS = Object.keys({
  queue: true,
  tenantId: true,
  priority: true,
  deadline: true,
  runAt: true,
  cron: true,
  idempotencyKey: true,
  schemaVersion: true,
  maxRetries: true,
  timeout: true,
  backoff: true,
  backoffBase: true,
  backoffCap: true,
  backoffJitter: true,
  meta: true,
} satisfies Record<keyof EnqueueOpts, true>) as Array<keyof EnqueueOpts>

/**
 * Copy the caller's options over the defaults before anything is awaited, so later
 * changes by the caller cannot reach the job. Undefined means "not set"; null clears the default.
 */
export function captureOpts(opts: EnqueueOpts = {}, defaults: EnqueueOpts = {}): EnqueueOpts {
  const captured: Record<string, unknown> = {}
  for (const key of OPTION_KEYS) {
    const option = opts[key]
    const value = option === undefined ? defaults[key] : option
    if (value !== undefined) captured[key] = value instanceof Date ? new Date(value) : value
  }
  if (captured.meta) captured.meta = { ...captured.meta }
  return captured
}

/**
 * Validate a payload against its definition and return the plain string-form
 * enqueue arguments, carrying the schema's output and the merged options.
 */
export async function resolveJob(
  definition: JobDefinition,
  payload: unknown,
  opts?: EnqueueOpts,
  itemIndex?: number,
): Promise<{ name: string; payload: unknown; opts: EnqueueOpts }> {
  const mergedOpts = captureOpts(opts, definition.defaults)
  const result = await definition.schema['~standard'].validate(payload)
  if (result.issues) {
    throw new PayloadValidationError(
      definition.name,
      result.issues.map(issue => describeIssue(issue, payload)),
      itemIndex,
    )
  }

  return { name: definition.name, payload: result.value, opts: mergedOpts }
}

/**
 * Keep the path and the kind of value found there. The library's own message is
 * dropped because many libraries quote the rejected value in it.
 */
function describeIssue(issue: StandardSchemaV1.Issue, payload: unknown): PayloadIssue {
  const keys = (issue.path ?? []).map(segment => (typeof segment === 'object' ? segment.key : segment))
  let received: string
  try {
    let value: any = payload
    for (const key of keys) value = value instanceof Map ? value.get(key) : value?.[key]
    received = kindOf(value)
  } catch {
    received = 'unknown'
  }
  return {
    path: keys.map(key => (typeof key === 'symbol' ? String(key) : key)),
    received,
  }
}

function kindOf(value: unknown): string {
  if (value === undefined) return 'nothing'
  if (value === null) return 'null'
  return Array.isArray(value) ? 'array' : typeof value
}
