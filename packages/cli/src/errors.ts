export const USAGE_HINT = '(add --help to see how the command is used)'

/** The operation failed: exit code 1. */
export class CliError extends Error {
  readonly exitCode: number = 1

  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options)
    this.name = 'CliError'
  }
}

/** The command line was wrong: exit code 2. */
export class UsageError extends CliError {
  override readonly exitCode = 2

  constructor(message: string) {
    super(message)
    this.name = 'UsageError'
  }
}

/** What an error says, also when it is a bundle of errors with no message of its own. */
export function reasonOf(error: unknown): string {
  if (error instanceof AggregateError && !error.message) {
    const reasons = [...new Set(error.errors.map(reasonOf))]
    if (reasons.length > 0) return reasons.join('; ')
  }
  if (error instanceof Error) return error.message || (error as NodeJS.ErrnoException).code || error.name
  return String(error)
}
