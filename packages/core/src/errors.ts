export class ExyronError extends Error {
  public readonly code: string
  public readonly context?: Record<string, unknown>

  constructor(code: string, message: string, context?: Record<string, unknown>) {
    super(`[${code}] ${message}`)
    this.name = 'ExyronError'
    this.code = code
    this.context = context
  }
}

export class PluginError extends ExyronError {
  public readonly pluginName: string

  constructor(pluginName: string, message: string, context?: Record<string, unknown>) {
    super('PLUGIN_ERROR', `[${pluginName}] ${message}`, context)
    this.pluginName = pluginName
  }
}

export class DependencyError extends ExyronError {
  constructor(pluginName: string, missingDep: string) {
    super(
      'MISSING_DEPENDENCY',
      `Plugin "${pluginName}" requires "${missingDep}" but none is registered. Install a backend: @exyron/backend-sqlite, @exyron/backend-redis, or @exyron/backend-postgres`,
      { pluginName, missingDep }
    )
  }
}

export class CircularDependencyError extends ExyronError {
  constructor(chain: string[]) {
    super(
      'CIRCULAR_DEPENDENCY',
      `Circular dependency detected: ${chain.join(' → ')}`,
      { chain }
    )
  }
}

export class RateLimitError extends ExyronError {
  public readonly retryAfter: number

  constructor(tenantId: string, retryAfter: number) {
    super('RATE_LIMIT_EXCEEDED', `Tenant ${tenantId} exceeded rate limit`, { tenantId, retryAfter })
    this.retryAfter = retryAfter
  }
}

export class DuplicateJobError extends ExyronError {
  public readonly existingJobId: string

  constructor(idempotencyKey: string, existingJobId: string) {
    super('DUPLICATE_JOB', `Duplicate job with idempotency key "${idempotencyKey}"`, {
      idempotencyKey,
      existingJobId,
    })
    this.existingJobId = existingJobId
  }
}

export class SchemaError extends ExyronError {
  public readonly jobName: string
  public readonly foundVersion: number
  public readonly expectedVersion: number
  public readonly validationErrors: string[]

  constructor(jobName: string, foundVersion: number, expectedVersion: number, validationErrors: string[]) {
    super('SCHEMA_MISMATCH', `Schema mismatch for "${jobName}": found v${foundVersion}, expected v${expectedVersion}`, {
      jobName,
      foundVersion,
      expectedVersion,
      validationErrors,
    })
    this.jobName = jobName
    this.foundVersion = foundVersion
    this.expectedVersion = expectedVersion
    this.validationErrors = validationErrors
  }
}

/** Where a payload failed validation. Never carries the rejected value. */
export interface PayloadIssue {
  /** Keys leading to the rejected value; empty when the payload itself was rejected. */
  path: Array<string | number>
  /** Kind of value found there: a `typeof` result, `'null'`, `'array'`, `'nothing'`, or `'unknown'` if inspection fails. */
  received: string
}

export class PayloadValidationError extends ExyronError {
  /** Retrying cannot help, so a handler that enqueues a bad payload is dead-lettered. */
  public readonly category = 'validation' as const
  public readonly jobName: string
  public readonly issues: PayloadIssue[]
  /** Position of the rejected item when thrown by `enqueueBulk`. */
  public readonly itemIndex?: number

  constructor(jobName: string, issues: PayloadIssue[], itemIndex?: number) {
    const shown = issues.slice(0, 5).map(i => `${i.path.join('.') || '(payload)'} (received ${i.received})`)
    if (issues.length > shown.length) shown.push(`and ${issues.length - shown.length} more`)
    const at = itemIndex === undefined ? '' : ` at item ${itemIndex}`
    super('INVALID_PAYLOAD', `Invalid payload for job "${jobName}"${at}: ${shown.join(', ')}`, {
      jobName,
      issues,
      itemIndex,
    })
    this.jobName = jobName
    this.issues = issues
    this.itemIndex = itemIndex
  }
}

/** An `Error` for whatever was thrown. What is an `Error` already stays the same object. */
export function toError(thrown: unknown): Error {
  return thrown instanceof Error ? thrown : new Error(errorMessage(thrown))
}

/** What went wrong, in words. Never empty and never throws, whatever was thrown. */
export function errorMessage(thrown: unknown): string {
  return describe(thrown, []) ?? 'Unknown error'
}

/** `outer` holds the bundles this one is in, as a bundle can contain itself. */
function describe(thrown: unknown, outer: unknown[]): string | undefined {
  if (outer.includes(thrown)) return undefined
  const text = (read: () => unknown): string | undefined => {
    try {
      const found = read()
      return typeof found === 'string' && found.trim() ? found : undefined
    } catch { return undefined } // a getter or a conversion that throws
  }
  const error = thrown as AggregateError & { code?: unknown }
  return text(() => typeof thrown === 'string' ? thrown : thrown instanceof Error ? '' : String(thrown).replace(/^\[object \w+\]$/, ''))
    ?? text(() => error.message)
    ?? text(() => [...new Set(error.errors.map(one => describe(one, [...outer, thrown])))].filter(Boolean).join('; '))
    ?? text(() => error.code)
    ?? text(() => error.name)
}
