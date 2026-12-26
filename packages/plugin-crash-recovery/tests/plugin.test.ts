import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { Exyron } from '@exyron/core'
import type { BackendAdapter, DequeuedJob, Job } from '@exyron/core'
import { sqlite } from '../../backend-sqlite/src/index.js'
import { gate, until } from '../../core/tests/support/lifecycle-suite.js'
import { WriteAheadLog, crashRecovery, recoverFromWal, type WalEntry } from '../src/index.js'

describe('crash recovery: what the log says about a job', () => {
  let dir: string
  let walPath: string
  let queues: Exyron[]

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'exyron-crash-'))
    walPath = join(dir, 'jobs.wal')
    queues = []
  })

  afterEach(async () => {
    await Promise.all(queues.map(q => q.stop({ timeout: 0 })))
    rmSync(dir, { recursive: true, force: true })
  })

  /** A process of its own on the same database and log. */
  async function start(beforeRecovery?: (q: Exyron) => void): Promise<Exyron> {
    const q = new Exyron()
    q.use(sqlite({ path: join(dir, 'jobs.db') }))
    beforeRecovery?.(q)
    q.use(crashRecovery({ walPath }))
    queues.push(q)
    await q.start()
    return q
  }

  function entries(jobId: string): WalEntry[] {
    const wal = new WriteAheadLog(walPath)
    try {
      return wal.readEntries().filter(entry => entry.jobId === jobId)
    } finally {
      wal.close()
    }
  }

  const log = (jobId: string): string[] => entries(jobId).map(entry => entry.status)

  const getJob = async (q: Exyron, id: string): Promise<Job> =>
    (await (q.getExposed('backend') as unknown as BackendAdapter).getJob(id))!

  for (const runner of ['processNext', 'startWorker'] as const) {
    const run = (q: Exyron) => {
      if (runner === 'processNext') void q.processNext('work')
      else q.startWorker('work', { pollInterval: 5 })
    }

    it(`completed only after its handler has returned (${runner})`, async () => {
      const q = await start()
      const started = gate()
      const finish = gate()
      q.handle('work', async () => { started.open(); await finish.opened })
      const id = await q.enqueue('work', {})
      run(q)
      await started.opened
      expect(log(id)).toEqual(['active'])

      finish.open()
      await until(() => log(id).length === 2, 'the outcome is recorded')
      const [active, completed] = entries(id)
      expect(active).toMatchObject({ status: 'active', completionToken: expect.stringMatching(/.+/) })
      expect(completed).toMatchObject({ status: 'completed', completionToken: active!.completionToken })
      expect((await getJob(q, id)).status).toBe('completed')
    })

    it(`recovered when the process ended while its handler ran (${runner})`, async () => {
      const crashed = await start()
      const started = gate()
      crashed.handle('work', () => { started.open(); return new Promise(() => {}) })
      const id = await crashed.enqueue('work', {})
      run(crashed)
      await started.opened

      const next = await start()
      expect(await getJob(next, id)).toMatchObject({ status: 'pending', attempt: 2 })
    })
  }

  it.each(['plugin', 'storage'])('puts a job back once when the %s comes first', async (first) => {
    const crashed = await start()
    const started = gate()
    crashed.handle('work', () => { started.open(); return new Promise(() => {}) })
    const id = await crashed.enqueue('work', {})
    void crashed.processNext('work')
    await started.opened
    const recover = (q: Exyron, maxAgeMs: number) =>
      (q.getExposed('backend') as unknown as BackendAdapter).recoverStaleJobs!('work', maxAgeMs)
    if (first === 'storage') expect(await recover(crashed, 0)).toEqual([id])

    const next = await start()
    // The plugin counts the attempt and the storage does not
    expect(await getJob(next, id)).toMatchObject({ status: 'pending', attempt: first === 'plugin' ? 2 : 1 })
    expect(await recover(next, 0)).toEqual([])
  })

  it('leaves a newer claim active when only the previous claim was logged', async () => {
    const q = await start()
    const backend = q.getExposed('backend') as unknown as BackendAdapter
    const id = await q.enqueue('work', {})
    const [first] = await backend.dequeue('work', 1)
    const wal = new WriteAheadLog(walPath)
    try {
      wal.writeEntry({ jobId: id, status: 'active', timestamp: 1, completionToken: first!.completionToken })
      await backend.nack(id, { requeue: true, completionToken: first!.completionToken })
      const [second] = await backend.dequeue('work', 1)
      expect(second!.completionToken).not.toBe(first!.completionToken)

      const recovered = await recoverFromWal(wal, backend, {})
      expect(await backend.getJob(id)).toMatchObject({ status: 'active', attempt: second!.attempt })
      expect(recovered).toEqual([])
      expect(await backend.ack(id, second!.completionToken)).toEqual({ alreadyCompleted: false })
    } finally {
      wal.close()
    }
  })

  it('failed for each attempt whose handler threw', async () => {
    const q = await start()
    q.handle('work', async () => { throw new Error('boom') })
    const id = await q.enqueue('work', {}, { maxRetries: 2, backoffBase: 0 })
    await q.processNext('work')
    expect(log(id)).toEqual(['active', 'failed'])
    await q.processNext('work')
    const [first, firstOutcome, second, secondOutcome] = entries(id)
    expect(log(id)).toEqual(['active', 'failed', 'active', 'failed'])
    expect(first!.completionToken).not.toBe(second!.completionToken)
    expect(firstOutcome!.completionToken).toBe(first!.completionToken)
    expect(secondOutcome!.completionToken).toBe(second!.completionToken)
    expect((await getJob(q, id)).status).toBe('dead')
  })

  it('failed when its handler ran past its timeout', async () => {
    const q = await start()
    q.handle('work', () => new Promise(() => {}))
    const id = await q.enqueue('work', {}, { timeout: 20, backoffBase: 0 })
    await q.processNext('work')
    expect(log(id)).toEqual(['active', 'failed'])
    expect(await getJob(await start(), id)).toMatchObject({ status: 'pending', attempt: 2 })
  })

  it('failed when its handler sent it to the dead letters, requeued when it asked for that', async () => {
    const q = await start()
    q.handle('work', async ctx => { ctx.job.payload === 'dead' ? ctx.deadLetter('no') : ctx.requeue({ delay: 60_000 }) })
    const dead = await q.enqueue('work', 'dead')
    const requeued = await q.enqueue('work', 'requeue')
    await q.processNext('work')
    await q.processNext('work')
    expect(log(dead)).toEqual(['active', 'failed'])
    expect(log(requeued)).toEqual(['active', 'requeued'])
  })

  it('requeued when shutdown gave up on it, so the next start leaves it alone', async () => {
    const q = await start()
    const started = gate()
    q.handle('work', () => { started.open(); return new Promise(() => {}) })
    const id = await q.enqueue('work', {})
    void q.processNext('work')
    await started.opened
    await q.stop({ timeout: 0 })
    expect(log(id)).toEqual(['active', 'requeued'])
    expect(await getJob(await start(), id)).toMatchObject({ status: 'pending', attempt: 2 })
  })

  it('leaves a job alone that the storage no longer marks active', async () => {
    const q = await start()
    const inMiddleware = gate()
    const finish = gate()
    q.pipeline('process', async (_ctx, next) => { inMiddleware.open(); await finish.opened; await next() })
    q.handle('work', async () => {})
    const id = await q.enqueue('work', {})
    const processing = q.processNext('work')
    await inMiddleware.opened
    await q.pause('work') // hands the job back before its handler has started
    finish.open()
    await processing

    expect(await getJob(await start(), id)).toMatchObject({ status: 'pending', attempt: 1 })
  })
  it('forgets a returned claim when the same job is claimed again and completed', async () => {
    const q = await start()
    const inMiddleware = gate()
    const resumeMiddleware = gate()
    const id = await q.enqueue('work', {})
    q.pipeline('process', async (_ctx, next) => {
      inMiddleware.open()
      await resumeMiddleware.opened
      await next()
    })
    q.handle('work', async () => {})

    const processing = q.processNext('work')
    await inMiddleware.opened
    await q.pause('work')
    resumeMiddleware.open()
    await processing
    const [first] = entries(id)

    await q.resume('work')
    await q.processNext('work')
    const [, second, completed] = entries(id)
    expect(second!.completionToken).not.toBe(first!.completionToken)
    expect(completed).toMatchObject({ status: 'completed', completionToken: second!.completionToken })

    for (const claim of [first!, second!]) {
      q.events.emit('job:failed', { jobId: id, completionToken: claim.completionToken })
    }
    expect(log(id)).toEqual(['active', 'active', 'completed'])
  })

  it('keeps the newer WAL claim when a returned guard resumes', async () => {
    const firstClaim = gate<string>()
    const releaseGuard = gate()
    const secondClaim = gate<string>()
    const finishHandler = gate()
    let intercepted = false
    const q = await start(queue => {
      queue.pipeline('process', async (ctx, next) => {
        if (!intercepted) {
          intercepted = true
          firstClaim.open((ctx.job as DequeuedJob).completionToken)
          await releaseGuard.opened
        }
        await next()
      }, { phase: 'guard' })
    })
    q.handle('work', async ctx => {
      secondClaim.open((ctx.job as DequeuedJob).completionToken)
      await finishHandler.opened
    })

    const id = await q.enqueue('work', {})
    const first = q.processNext('work')
    const oldToken = await firstClaim.opened
    await q.pause('work')
    await q.resume('work')

    const second = q.processNext('work')
    const currentToken = await secondClaim.opened
    releaseGuard.open()
    await first
    finishHandler.open()
    await second

    expect(currentToken).not.toBe(oldToken)
    for (const completionToken of [oldToken, currentToken]) {
      q.events.emit('job:failed', { jobId: id, completionToken })
    }
    expect(entries(id).map(({ status, completionToken }) => [status, completionToken])).toEqual([
      ['active', currentToken],
      ['completed', currentToken],
    ])
  })
})
