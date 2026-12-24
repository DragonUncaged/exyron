import { readFileSync, writeFileSync } from 'node:fs'
import { describe, expect, it } from 'vitest'
import { cli } from './support/cli.js'
import { KINDS } from './support/stores.js'

const commands = [
  ['queues'],
  ['jobs', 'list', '--queue', 'work'],
  ['jobs', 'show', 'missing'],
  ['jobs', 'retry', 'missing'],
  ['jobs', 'retry', 'missing', '--dry-run'],
  ['dead', 'list'],
  ['dead', 'replay', '--queue', 'work', '--all'],
  ['dead', 'replay', '--queue', 'work', '--all', '--dry-run'],
]

describe('commands against a store without Exyron tables', () => {
  for (const kind of KINDS.filter(kind => kind.name !== 'Redis')) {
    it.skipIf(kind.skip)(`leaves an uninitialized ${kind.name} store untouched`, async () => {
      const area = await kind.open()
      try {
        const sqlite = kind.name === 'SQLite'
        if (sqlite) writeFileSync(area.store, '')
        const before = sqlite ? readFileSync(area.store) : await area.schemaObjects!()
        for (const command of commands) {
          const result = await cli([...command, '--store', area.store, ...area.options])
          expect(result, command.join(' ')).toMatchObject({ code: 1, stdout: '' })
          expect(result.stderr).toContain('The store holds no Exyron tables. The library creates them on its first connection.')
          expect(sqlite ? readFileSync(area.store) : await area.schemaObjects!()).toEqual(before)
        }
      } finally {
        await area.remove()
      }
    })
  }
})

it.each([
  ['jobs', 'list'],
  ['dead', 'list'],
  ['dead', 'replay', '--all'],
])('refuses an empty queue before looking for a store (%s %s)', async (...command) => {
  const result = await cli([...command, '--queue', '', '--store', '/nonexistent/queue.db'])
  expect(result).toMatchObject({ code: 2, stdout: '' })
  expect(result.stderr).toContain('The queue name must not be empty.')
})
