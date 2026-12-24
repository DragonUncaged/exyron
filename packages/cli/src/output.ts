import type { Job } from '@exyron/core'

/** Where a command writes. The tool's own code never touches `process` or `console`. */
export interface Io {
  stdout(text: string): void
  stderr(text: string): void
  env: NodeJS.ProcessEnv
}

export const processIo = (): Io => ({
  stdout: text => { process.stdout.write(text) },
  stderr: text => { process.stderr.write(text) },
  env: process.env,
})

export interface Column<Row> {
  header: string
  value(row: Row): string | number
  /** Numbers read better against the right edge */
  align?: 'right'
}

/** What a terminal must not be sent as part of a table cell: line breaks, escape sequences and the like. */
const CONTROL = /[\u0000-\u001f\u007f-\u009f]+/g

export function plain(text: string): string {
  return text.replace(CONTROL, ' ')
}

/** Rows under their headers, in columns two spaces apart. */
export function table<Row>(columns: Array<Column<Row>>, rows: Row[]): string {
  const cells = rows.map(row => columns.map(column => plain(String(column.value(row)))))
  const widths = columns.map(column => length(column.header))
  for (const row of cells) {
    for (const [i, cell] of row.entries()) widths[i] = Math.max(widths[i]!, length(cell))
  }
  const line = (row: string[]) => row
    .map((cell, i) => {
      const gap = ' '.repeat(widths[i]! - length(cell))
      return columns[i]!.align === 'right' ? gap + cell : cell + gap
    })
    .join('  ')
    .trimEnd()
  return [columns.map(column => column.header), ...cells].map(line).join('\n')
}

/** Characters as a reader counts them, so that an accented or Chinese name still lines up roughly. */
function length(text: string): number {
  return [...text].length
}

/** Name and value pairs, the values in one column. */
export function fields(pairs: Array<[name: string, value: string]>): string {
  const width = Math.max(...pairs.map(([name]) => name.length)) + 1
  return pairs.map(([name, value]) => `${`${name}:`.padEnd(width)} ${value}`.trimEnd()).join('\n')
}

export const NONE = '-'

/** A time to the second, in UTC. */
export function time(value: Date | undefined): string {
  if (!value || Number.isNaN(value.getTime())) return NONE
  return value.toISOString().replace(/\.\d{3}Z$/, 'Z')
}

export function short(text: string | undefined, limit = 60): string {
  if (text === undefined) return NONE
  const line = plain(text).trim()
  if (!line) return NONE
  const characters = [...line]
  return characters.length > limit ? `${characters.slice(0, limit - 1).join('')}…` : line
}

/** The attempt a job is on, of the runs it is allowed. */
export function attempts(job: Job): string {
  return `${job.attempt}/${job.maxRetries}`
}

export function count(amount: number, one: string, many = `${one}s`): string {
  return `${amount} ${amount === 1 ? one : many}`
}

/** A value as indented JSON, each line set in by two spaces. */
export function indented(value: unknown): string {
  const text = JSON.stringify(value, null, 2) ?? 'undefined'
  return text.split('\n').map(line => `  ${line}`).join('\n')
}

/** What `--json` prints: one document, and the line break that ends it. */
export function document(value: unknown): string {
  return `${JSON.stringify(value, null, 2)}\n`
}
