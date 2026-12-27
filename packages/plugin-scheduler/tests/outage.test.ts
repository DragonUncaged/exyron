import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Exyron, ExyronError } from '@exyron/core'
import type { BackendAdapter, ExyronEvent, Job } from '@exyron/core'
import { sqlite } from '../../backend-sqlite/src/index.js'
import { scheduler } from '../src/index.js'

const YEARLY = '0 0 1 1 *'
const down = new Error('connect ECONNREFUSED')

describe('the scheduler while the store does not answer', () => {
  let dir: string
  let q: Exyron
  let others: Exyron[]
  let failures: unknown[]

  const backend = (of = q) => of.getExposed('backend') as unknown as BackendAdapter
  const nextRuns = async (of = q) => (await backend(of).listJobs({ status: 'scheduled' })).data

  async function open(opts?: Parameters<typeof scheduler>[0]): Promise<Exyron> {
    const opened = new Exyron().use(sqlite({ path: join(dir, 'queue.db') })).use(scheduler(opts))
    opened.handle('cleanup', async () => {})
    others.push(opened)
    await opened.start()
    return opened
  }

  beforeEach(async () => {
    dir = mkdtempSync(join(tmpdir(), 'scheduler-'))
    others = []
    failures = []
    q = await open()
    q.events.on('job:storage-error', event => { failures.push({ ...event.data as object, source: event.source }) })
  })

  afterEach(async () => {
    await Promise.all(others.map(one => one.stop()))
    rmSync(dir, { recursive: true, force: true })
  })

  async function complete(of = q): Promise<string> {
    const id = await of.enqueue('cleanup', {}, { cron: YEARLY })
    expect(await of.processNext('cleanup')).toBe(true)
    return id
  }

  it.each(['getJob', 'scheduleAt'] as const)('stores the next run once %s answers again', async method => {
    vi.spyOn(backend(), method).mockRejectedValueOnce(down).mockRejectedValueOnce(down)
    const jobId = await complete()
    await vi.waitFor(async () => expect(await nextRuns()).toHaveLength(1), 3000)
    expect((await nextRuns())[0]).toMatchObject({ name: 'cleanup', cron: YEARLY })
    expect(failures).toEqual(Array(2).fill({ jobId, queue: 'cleanup', error: down, willRetry: true, source: 'scheduler' }))
  })

  it('stores one next run if only the answer of the store was lost', async () => {
    const scheduleAt = backend().scheduleAt.bind(backend())
    const stored = vi.spyOn(backend(), 'scheduleAt').mockImplementationOnce(async (job, runAt) => { await scheduleAt(job, runAt); throw down })
    await complete()
    await vi.waitFor(() => expect(stored).toHaveBeenCalledTimes(2), 3000)
    expect(await nextRuns()).toHaveLength(1)
  })

  it('tells when the job will not run again', async () => {
    const refusal = new ExyronError('FORMAT_MISMATCH', 'The store holds format 9.0')
    vi.spyOn(backend(), 'scheduleAt').mockRejectedValue(refusal)
    const refused = await complete()
    const invalid = await q.enqueue('cleanup', {}, { cron: 'every day' })
    await q.processNext('cleanup')
    await vi.waitFor(() => expect(failures).toMatchObject([
      { jobId: refused, error: refusal, willRetry: false },
      { jobId: invalid, error: { message: expect.stringContaining('every day') }, willRetry: false },
    ]))
  })

  it('stores the next run of a job that completed just before the stop', async () => {
    vi.spyOn(backend(), 'scheduleAt').mockRejectedValueOnce(down)
    await complete()
    expect((await q.stop()).errors).toEqual([])
    expect(await nextRuns(await open())).toHaveLength(1)
  })

  it('reports an unanswered cron lookup at shutdown and ignores its late result', async () => {
    const getJob = backend().getJob.bind(backend())
    let answer!: (job: Job | null) => void
    vi.spyOn(backend(), 'getJob').mockImplementationOnce(() => new Promise(resolve => { answer = resolve }))
    const scheduling = vi.spyOn(backend(), 'scheduleAt')
    const jobId = await complete()
    const completed = await getJob(jobId)
    expect(completed).not.toBeNull()

    vi.useFakeTimers()
    try {
      const stopping = q.stop()
      await vi.advanceTimersByTimeAsync(4500)
      await stopping
      expect(failures).toMatchObject([{ jobId, willRetry: false, error: { code: 'STORAGE_TIMEOUT' }, source: 'scheduler' }])
      answer(completed)
      await vi.advanceTimersByTimeAsync(0)
      expect(scheduling).not.toHaveBeenCalled()
      expect(failures).toHaveLength(1)
    } finally {
      vi.useRealTimers()
    }
  })

  it.each([0, 1])('stores the next run once, from whichever process completed the last one (%i)', async index => {
    const second = await open()
    await complete([q, second][index])
    await vi.waitFor(async () => expect(await nextRuns()).toHaveLength(1))
    await Promise.all([q.stop(), second.stop()])
    expect(await nextRuns(await open())).toHaveLength(1)
  })

  it('does not bring back, on a new start, a job whose next run was never stored', async () => {
    vi.spyOn(backend(), 'scheduleAt').mockRejectedValue(down)
    await complete()
    await q.stop()
    const next = await open({ pollInterval: 10 })
    await new Promise(r => setTimeout(r, 100))
    expect(await nextRuns(next)).toEqual([])
  }, 10_000)

  it('goes on, and tells once for each outage that due jobs cannot be promoted', async () => {
    const polling = await open({ pollInterval: 10 })
    const events: ExyronEvent[] = []
    polling.events.on('queue:fetch-error', event => { events.push(event) })
    const poll = vi.spyOn(backend(polling), 'pollScheduled').mockRejectedValue(down)
    await vi.waitFor(() => expect(poll.mock.calls.length).toBeGreaterThan(3))
    expect(events).toMatchObject([{ source: 'scheduler', data: { task: 'promote', error: down } }])

    poll.mockResolvedValueOnce([])
    await vi.waitFor(() => expect(events).toHaveLength(2))
  })
})
