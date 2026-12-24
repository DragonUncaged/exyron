import { expect, it } from 'vitest'
import type { DequeuedJob } from '@exyron/core'
import { RedisBackendAdapter } from '../src/adapter.js'
import { makeJob } from './support.js'

it('hands back a large batch in time that grows with its size, not with its square', async () => {
  const adapter = new RedisBackendAdapter()
  // No server: this measures the work done in the process before Redis is called
  ;(adapter as unknown as { client: unknown }).client = { returnHeldJobs: async () => [] }
  const batch = (size: number): DequeuedJob[] =>
    Array.from({ length: size }, (_, i) => ({ ...makeJob({ id: `job-${i}` }), completionToken: `token-${i}` }))
  const fastest = async (jobs: DequeuedJob[]): Promise<number> => {
    let best = Infinity
    for (let run = 0; run < 3; run++) {
      const started = performance.now()
      await adapter.returnJobs(jobs)
      best = Math.min(best, performance.now() - started)
    }
    return best
  }

  await fastest(batch(1000)) // warm up
  expect(await fastest(batch(20_000))).toBeLessThan(100)
}, 60_000)
