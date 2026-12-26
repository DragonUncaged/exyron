import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron, createJob } from '../../src/index.js'
import type { BackendAdapter, DequeuedJob } from '../../src/index.js'
import { backendOf, gate, until, type SharedStorage } from './lifecycle-suite.js'

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))
const ids = (jobs: Array<{ id: string }>) => jobs.map(job => job.id)

/** Older than the claims of a test, and younger than what `vouch` has just confirmed. */
const AGE = 500

export interface RecoverySuiteOpts {
  skip?: boolean
  /** Make the next outcome that this adapter stores fail, as when the connection is lost. */
  failNextOutcome(adapter: BackendAdapter): void
}

/** How the jobs of a process that is gone come back: what every storage package must do in the same way. */
export function describeRecovery(name: string, openStorage: () => Promise<SharedStorage>, opts: RecoverySuiteOpts): void {
  describe.skipIf(opts.skip)(`${name}: recovering the jobs of a process that is gone`, () => {
    let storage: SharedStorage
    let queues: Exyron[]
    let a: BackendAdapter
    let b: BackendAdapter

    async function open(): Promise<Exyron> {
      const q = new Exyron()
      q.use(storage.plugin())
      await q.start()
      queues.push(q)
      return q
    }

    beforeEach(async () => {
      // An adapter confirms the jobs it holds on an interval timer; the tests fire it by hand
      vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
      queues = []
      storage = await openStorage()
      a = backendOf(await open())
      b = backendOf(await open())
    })

    afterEach(async () => {
      vi.useRealTimers()
      await Promise.all(queues.map(q => q.stop({ timeout: 0 })))
      await storage.close()
    })

    /** Let every connected adapter confirm its jobs once, as it does by itself every 20 seconds. */
    async function vouch(): Promise<void> {
      vi.advanceTimersByTime(20_000)
      await sleep(100)
    }

    /** Jobs that all arrived in the same millisecond. */
    async function add(count: number, priority = 0): Promise<string[]> {
      const createdAt = new Date()
      const jobs = Array.from({ length: count }, (_, i) => ({ ...createJob('work', { i }, { priority }), createdAt }))
      await a.enqueueBulk(jobs)
      return ids(jobs)
    }

    it('leaves a job alone while its process is alive, however long it runs', async () => {
      await add(3)
      const held = await a.dequeue('work', 3)
      await sleep(AGE + 100)
      await vouch()

      expect(await b.recoverStaleJobs!('work', AGE)).toEqual([])
      expect(await b.dequeue('work', 3)).toEqual([])
      for (const job of held) expect(await a.ack(job.id, job.completionToken)).toEqual({ alreadyCompleted: false })
    })

    it('leaves alone what a live worker holds, jobs that wait for a free slot included', async () => {
      const jobs = await add(5)
      const started: string[] = []
      const finish = gate()
      queues[0]!.handle('work', async ctx => { started.push(ctx.job.id); await finish.opened })
      queues[0]!.startWorker('work', { concurrency: 1, batchSize: 5, pollInterval: 5 })
      await until(() => started.length === 1, 'the first job runs')
      await sleep(AGE + 100)
      await vouch()

      expect(await b.recoverStaleJobs!('work', AGE)).toEqual([])
      finish.open()
      await until(async () => (await b.listJobs({ queue: 'work', status: 'completed' })).total === 5, 'all jobs are completed')
      expect(started).toEqual(jobs)
    })

    it('puts the jobs of a process that is gone back at their places, without counting an attempt', async () => {
      const jobs = await add(6)
      const urgent = await add(2, 5)
      const held = await a.dequeue('work', 5)
      expect(ids(held)).toEqual([...urgent, ...jobs.slice(0, 3)])
      await a.disconnect()
      await sleep(AGE + 100)
      await vouch()

      expect((await b.recoverStaleJobs!('work', AGE)).sort()).toEqual(ids(held).sort())
      for (const { id } of held) {
        const job = (await b.getJob(id))!
        expect(job).toMatchObject({ status: 'pending', attempt: 1 })
        expect(job.startedAt).toBeUndefined()
      }
      expect(await b.recoverStaleJobs!('work', AGE)).toEqual([])
      expect(ids(await b.dequeue('work', 10))).toEqual([...urgent, ...jobs])
    })

    it('refuses every late outcome under the old token, before and after the job is claimed again', async () => {
      const [id] = await add(1)
      const [held] = await a.dequeue('work', 1) as [DequeuedJob]
      expect(await b.recoverStaleJobs!('work', 0)).toEqual([id])

      const refused = async () => {
        const before = await b.getJob(id!)
        expect(await a.ack(id!, held.completionToken, '"late"')).toEqual({ alreadyCompleted: true })
        for (const nack of [{}, { deadLetter: true }, { requeue: false }]) {
          expect(await a.nack(id!, { ...nack, reason: 'late', completionToken: held.completionToken })).toBe(false)
        }
        expect(await a.returnJobs!([held], { countAttempt: true })).toEqual([])
        expect(await a.atomic([{ type: 'update', jobId: id!, updates: { meta: { late: true } }, completionToken: held.completionToken }])).toEqual([false])
        expect(await b.getJob(id!)).toEqual(before)
      }
      await refused()
      const [again] = await b.dequeue('work', 1) as [DequeuedJob]
      expect(again.completionToken).not.toBe(held.completionToken)
      await refused()
      expect(await b.ack(id!, again.completionToken)).toEqual({ alreadyCompleted: false })
    })

    it('does not vouch for a job that someone else holds by now', async () => {
      const [id] = await add(1)
      await a.dequeue('work', 1)
      expect(await b.recoverStaleJobs!('work', 0)).toEqual([id])
      expect(ids(await b.dequeue('work', 1))).toEqual([id])

      await b.disconnect()
      await sleep(AGE + 100)
      await vouch()
      expect(await a.recoverStaleJobs!('work', AGE)).toEqual([id])
    })

    it('stops vouching for a job whose outcome it could not store, and goes on with the others', async () => {
      const [lost, kept] = await add(2)
      const [held] = await a.dequeue('work', 2) as [DequeuedJob, DequeuedJob]
      opts.failNextOutcome(a)
      await expect(a.ack(lost!, held.completionToken)).rejects.toThrow('connection lost')
      await sleep(AGE + 100)
      await vouch()

      expect(await b.recoverStaleJobs!('work', AGE)).toEqual([lost])
      expect((await b.getJob(kept!))!.status).toBe('active')
    })

    it('goes on vouching for a job after a nack that the store refused', async () => {
      const [id] = await add(1)
      const [held] = await a.dequeue('work', 1) as [DequeuedJob]
      expect(await a.nack(id!, { fromStatuses: ['dead'], completionToken: held.completionToken })).toBe(false)
      expect(await a.nack(id!, { completionToken: 'wrong' })).toBe(false)
      await sleep(AGE + 100)
      await vouch()
      expect(await b.recoverStaleJobs!('work', AGE)).toEqual([])
    })

    it('takes only active jobs, and only those of the queue', async () => {
      const [completed, dead, delayed, waiting] = await add(4)
      for (const job of await a.dequeue('work', 3)) {
        const { completionToken } = job
        if (job.id === completed) await a.ack(job.id, completionToken)
        if (job.id === dead) await a.nack(job.id, { deadLetter: true, completionToken })
        if (job.id === delayed) await a.nack(job.id, { delay: 60_000, completionToken })
      }
      await a.scheduleAt(createJob('work', {}), new Date(Date.now() + 60_000))
      await a.enqueue(createJob('other', {}))
      await a.dequeue('other', 1)

      const before = (await b.listJobs({})).data
      expect(await b.recoverStaleJobs!('work', 0)).toEqual([])
      expect((await b.listJobs({})).data).toEqual(before)
      expect(ids(await b.dequeue('work', 9))).toEqual([waiting])
    })

    it('gives each job back once when many processes recover at the same time', async () => {
      const jobs = await add(40)
      await a.dequeue('work', 40)
      const others = await Promise.all(Array.from({ length: 4 }, async () => backendOf(await open())))
      const recovered = await Promise.all([b, ...others].map(adapter => adapter.recoverStaleJobs!('work', 0)))
      expect(recovered.flat().sort()).toEqual([...jobs].sort())
      expect(ids(await b.dequeue('work', 50))).toEqual(jobs)
    })
  })
}
