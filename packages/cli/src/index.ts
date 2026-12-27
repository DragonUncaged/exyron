#!/usr/bin/env node
import { realpathSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { errorMessage } from '@exyron/core'
import { Command, CommanderError } from 'commander'
import { Exit, registerStoreCommands } from './commands.js'
import { USAGE_HINT } from './errors.js'
import { processIo } from './output.js'
import type { Io } from './output.js'

export type { Io } from './output.js'

function parserError(text: string): string {
  const plain = (value: string) => value && !/[^a-z\d_-]/i.test(value) ? value : '***'
  return text
    .replace(/^(error: unknown (option|command) ')([\s\S]*)('(?:\n\(Did you mean [a-z\d_, -]+\?\))?\n)$/i,
      (_match, prefix: string, kind: string, value: string, suffix: string) => {
        const name = kind === 'option' && value.startsWith('-') ? value.split('=', 1)[0]! : value
        return `${prefix}${plain(name)}${suffix}`
      })
    .replace(/^(error: option '[^']+' argument ')([\s\S]*)(' is invalid\.[^\n]*\n)$/,
      (_match, prefix: string, value: string, suffix: string) => `${prefix}${plain(value)}${suffix}`)
}

export function createProgram(io: Io = processIo()): Command {
  const program = new Command()

  program
    .name('exyron')
    .description('Exyron CLI tools')
    .version('0.1.0')
    // Set before any command is added: a command takes these over from its parent
    .exitOverride()
    .configureOutput({
      writeOut: io.stdout,
      writeErr: io.stderr,
      outputError: (text, write) => write(parserError(text)),
    })
    .showHelpAfterError(USAGE_HINT)

  // ── migrate ─────────────────────────────────────────────────────────────
  program
    .command('migrate')
    .description('Migrate jobs between backends')
    .requiredOption('--from <uri>', 'Source backend URI')
    .requiredOption('--to <uri>', 'Destination backend URI')
    .option('--dry-run', 'Preview migration without executing', false)
    .action((opts: { from: string; to: string; dryRun: boolean }) => {
      console.log('Migration plan:')
      console.log(`  Source:      ${opts.from}`)
      console.log(`  Destination: ${opts.to}`)
      console.log(`  Dry run:     ${opts.dryRun}`)
      console.log('')
      console.log('Steps:')
      console.log('  1. Connect to source backend')
      console.log('  2. Read all jobs (pending, scheduled, dead)')
      console.log('  3. Connect to destination backend')
      console.log('  4. Bulk-enqueue jobs to destination')
      console.log('  5. Verify counts match')
      console.log('')
      console.log('[stub] Migration not yet implemented — this is a preview.')
    })

  // ── audit ───────────────────────────────────────────────────────────────
  const audit = program
    .command('audit')
    .description('Audit log verification commands')

  audit
    .command('verify')
    .description('Verify audit log hash chain integrity')
    .requiredOption('--store <path>', 'Path to the audit log store')
    .action((opts: { store: string }) => {
      console.log(`Verifying hash chain integrity for store: ${opts.store}`)
      console.log('')
      console.log('Steps:')
      console.log('  1. Read audit log entries sequentially')
      console.log('  2. Recompute SHA-256 chain for each entry')
      console.log('  3. Compare computed hash with stored hash')
      console.log('  4. Report any broken links')
      console.log('')
      console.log('[stub] Audit verification not yet implemented — this is a preview.')
    })

  // ── queues, jobs, dead ──────────────────────────────────────────────────
  registerStoreCommands(program, io)

  return program
}

/**
 * Run one command line, without the name of the program, and return the exit code:
 * 0 when it worked, 1 when the operation failed, 2 when the command line was wrong.
 */
export async function run(argv: string[], io: Io = processIo()): Promise<number> {
  try {
    await createProgram(io).parseAsync(argv, { from: 'user' })
    return 0
  } catch (error) {
    if (error instanceof Exit) return error.exitCode
    // Commander has printed its message: help and the version are answers, the rest is wrong usage
    if (error instanceof CommanderError) return error.exitCode === 0 ? 0 : 2
    io.stderr(`error: ${errorMessage(error)}\n`)
    return 1
  }
}

function invokedDirectly(): boolean {
  const script = process.argv[1]
  if (!script) return false
  try {
    return realpathSync(script) === fileURLToPath(import.meta.url)
  } catch {
    return false
  }
}

if (invokedDirectly()) {
  for (const stream of [process.stdout, process.stderr]) {
    // A reader that has gone away, as `head` does, is no reason for a stack
    stream.on('error', (error: NodeJS.ErrnoException) => { process.exit(error.code === 'EPIPE' ? 0 : 1) })
  }
  const exitCode = await run(process.argv.slice(2))
  // Leave once both streams have taken everything, and then at once: a timer or an idle
  // connection of a storage driver must not keep the tool alive
  await Promise.all([process.stdout, process.stderr].map(stream => new Promise(resolve => stream.write('', resolve))))
  process.exit(exitCode)
}
