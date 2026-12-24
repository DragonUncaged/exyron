import { describe, expect, it } from 'vitest'
import { count, document, fields, indented, plain, short, table, time } from '../src/output.js'

describe('tables', () => {
  const columns = [
    { header: 'QUEUE', value: (row: { name: string; jobs: number }) => row.name },
    { header: 'JOBS', value: (row: { name: string; jobs: number }) => row.jobs, align: 'right' as const },
    { header: 'NOTE', value: () => '' },
  ]

  it('lines columns up under their headers, numbers against the right edge', () => {
    expect(table(columns, [{ name: 'emails', jobs: 7 }, { name: 'a-much-longer-queue', jobs: 1030 }])).toBe([
      'QUEUE                JOBS  NOTE',
      'emails                  7',
      'a-much-longer-queue  1030',
    ].join('\n'))
  })

  it('prints the headers alone when there is nothing to list', () => {
    expect(table(columns, [])).toBe('QUEUE  JOBS  NOTE')
  })

  it('keeps a line break or an escape sequence in a value from breaking the table', () => {
    const text = table(columns, [{ name: 'bad\nname\u001b[31m', jobs: 1 }, { name: 'ok', jobs: 2 }])
    expect(text.split('\n')).toHaveLength(3)
    expect(text).not.toContain('\u001b')
  })

  it('measures a name by its characters', () => {
    const lines = table(columns, [{ name: '队列', jobs: 1 }, { name: 'ab', jobs: 2 }]).split('\n')
    expect(lines[1]!.indexOf('1')).toBe(lines[2]!.indexOf('2'))
  })
})

describe('values', () => {
  it('prints a time to the second in UTC, and a dash for none', () => {
    expect(time(new Date('2026-03-04T05:06:07.890Z'))).toBe('2026-03-04T05:06:07Z')
    expect(time(undefined)).toBe('-')
    expect(time(new Date('nonsense'))).toBe('-')
  })

  it('cuts a long text to one short line', () => {
    expect(short(undefined)).toBe('-')
    expect(short('  ')).toBe('-')
    expect(short('timed out')).toBe('timed out')
    expect(short('first line\nsecond line')).toBe('first line second line')
    const cut = short('x'.repeat(200))
    expect([...cut]).toHaveLength(60)
    expect(cut.endsWith('…')).toBe(true)
  })

  it('replaces control characters', () => {
    expect(plain('a\tb\r\nc\u0007d')).toBe('a b c d')
  })

  it('counts with the right word', () => {
    expect(count(1, 'job')).toBe('1 job')
    expect(count(0, 'job')).toBe('0 jobs')
    expect(count(2, 'entry', 'entries')).toBe('2 entries')
  })

  it('lines up the values of a list of fields', () => {
    expect(fields([['id', 'a1'], ['queue', 'emails'], ['note', '']])).toBe('id:    a1\nqueue: emails\nnote:')
  })

  it('sets JSON in by two spaces', () => {
    expect(indented({ to: 'a@example.com' })).toBe('  {\n    "to": "a@example.com"\n  }')
    expect(indented(undefined)).toBe('  undefined')
  })

  it('ends a JSON document with a line break', () => {
    expect(document({ queues: [] })).toBe('{\n  "queues": []\n}\n')
    expect(JSON.parse(document({ at: new Date(0) }))).toEqual({ at: '1970-01-01T00:00:00.000Z' })
  })
})
