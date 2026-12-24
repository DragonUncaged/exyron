import { createJob } from '@exyron/core'
import { expect, it, vi } from 'vitest'
import * as output from '../src/output.js'
import { openStore, parseStore } from '../src/store.js'
import type { OpenStore } from '../src/store.js'
import { cli } from './support/cli.js'

vi.mock('../src/store.js', async importOriginal => ({
  ...await importOriginal<typeof import('../src/store.js')>(),
  openStore: vi.fn(),
}))

it('prints over 120000 listed jobs in both formats and skips the table for JSON', async () => {
  const total = 130_001
  const job = createJob('work', {})
  const jobs = Array.from({ length: total }, (_, i) => ({ ...job, id: String(i) }))
  vi.mocked(openStore).mockResolvedValue({
    target: parseStore('queue.db'),
    backend: { listJobs: async () => ({ data: jobs, total, hasMore: false, limit: total, offset: 0 }) },
    close: async () => {},
  } as OpenStore)

  const args = ['jobs', 'list', '--queue', 'work', '--limit', String(total), '--store', 'queue.db']
  const table = vi.spyOn(output, 'table')
  try {
    const json = await cli([...args, '--json'])
    expect(json.code).toBe(0)
    expect(JSON.parse(json.stdout).jobs).toHaveLength(total)
    expect(table).not.toHaveBeenCalled()

    const text = await cli(args)
    expect(text.code).toBe(0)
    expect(text.stdout.split('\n')).toHaveLength(total + 4)
    expect(text.stdout).toContain(`Showing 1 to ${total} of ${total} jobs in "work".`)
  } finally {
    table.mockRestore()
  }
}, 60_000)
