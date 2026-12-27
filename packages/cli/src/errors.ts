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
