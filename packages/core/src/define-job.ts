import type { EnqueueOpts, JobContext, TypedJob } from './types.js'
import type { StandardSchemaV1 } from './standard-schema.js'
import { ModulqError, PayloadValidationError, type PayloadIssue } from './errors.js'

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
    throw new ModulqError('INVALID_JOB_DEFINITION', 'A job definition needs a non-empty name')
  }
  if (typeof schema?.['~standard']?.validate !== 'function') {
    throw new ModulqError(
      'INVALID_JOB_DEFINITION',
      `The schema of job "${name}" does not implement Standard Schema v1 (https://standardschema.dev)`,
    )
  }
  return Object.freeze({ name, schema, defaults: Object.freeze({ ...defaults }) })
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
  // An option passed as undefined means "not set", so the default still applies.
  const given = Object.fromEntries(Object.entries(opts ?? {}).filter(([, value]) => value !== undefined))
  const mergedOpts = { ...definition.defaults, ...given }
  if (mergedOpts.meta) mergedOpts.meta = { ...mergedOpts.meta }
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
