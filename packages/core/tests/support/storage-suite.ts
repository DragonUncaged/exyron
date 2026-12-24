import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron, createJob } from '../../src/index.js'
import type { BackendAdapter, DequeuedJob, EnqueueOpts, Job, JobContext, JobCounts, JobStatus, NackOpts } from '../../src/index.js'
import { backendOf, gate, until, type SharedStorage } from './lifecycle-suite.js'

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

const STATES: JobStatus[] = ['pending', 'scheduled', 'active', 'completed', 'failed', 'dead']

export interface StorageSuiteOpts {
  skip?: boolean
  /** The states `countJobs` must report. It must leave the others out. */
  counts: JobStatus[]
  /** Whether a retry that waits for its delay is among the pending jobs `countJobs` reports */
  countsWaitingRetries: boolean
}

/**
 * Locks, retries, results, job timeouts, queue lists, counts and replays: what every
 * storage package must do in the same way.
 */
export function describeStorage(name: string, openStorage: () => Promise<SharedStorage>, opts: StorageSuiteOpts): void {
  describe.skipIf(opts.skip)(`${name}: locks, retries, results and timeouts`, () => {
    let storage: SharedStorage
    let queues: Exyron[]
    let a: BackendAdapter
    let b: BackendAdapter

    beforeEach(async () => {
      storage = await openStorage()
      queues = [new Exyron(), new Exyron()]
      for (const q of queues) {
        q.use(storage.plugin())
        await q.start()
      }
      a = backendOf(queues[0]!)
      b = backendOf(queues[1]!)
    })

    afterEach(async () => {
      await Promise.all(queues.map(q => q.stop({ timeout: 0 })))
      await storage.close()
    })

    async function claim(from: BackendAdapter = a): Promise<DequeuedJob> {
      const [job] = await from.dequeue('work', 1)
      expect(job).toBeDefined()
      return job!
    }

    async function enqueueAndClaim(jobOpts?: EnqueueOpts): Promise<DequeuedJob> {
      await a.enqueue(createJob('work', {}, jobOpts))
      return claim()
    }

    /** The job as both kinds of read return it. */
    async function read(id: string): Promise<Job> {
      const job = (await b.getJob(id))!
      expect((await b.listJobs({ queue: 'work' })).data.find(listed => listed.id === id)).toEqual(job)
      return job
    }

    describe('locks', () => {
      for (const [through, other] of [['the same adapter', () => a], ['another adapter', () => b]] as const) {
        it(`a late release does not delete a newer lease taken through ${through}`, async () => {
          expect(await a.acquireLock('leader', 30, 'first')).toBe(true)
          await sleep(60)
          expect(await other().acquireLock('leader', 60_000, 'second')).toBe(true)

          await a.releaseLock('leader', 'first')
          expect(await a.acquireLock('leader', 60_000, 'third')).toBe(false)

          await other().releaseLock('leader', 'second')
          expect(await a.acquireLock('leader', 60_000, 'third')).toBe(true)
        })
      }

      it('a lease that is held is not given out again, not even under its own token', async () => {
        expect(await a.acquireLock('leader', 60_000, 'first')).toBe(true)
        expect(await a.acquireLock('leader', 60_000, 'first')).toBe(false)
        expect(await b.acquireLock('leader', 60_000, 'second')).toBe(false)
      })

      for (const [kind, args] of [['a missing', []], ['an empty', ['']]] as const) {
        it(`refuses ${kind} acquisition token`, async () => {
          await expect(Reflect.apply(a.acquireLock, a, ['leader', 60_000, ...args]))
            .rejects.toThrow('Lock token must be a nonempty string')
        })

        it(`refuses ${kind} release token`, async () => {
          await expect(Reflect.apply(a.releaseLock, a, ['leader', ...args]))
            .rejects.toThrow('Lock token must be a nonempty string')
        })
      }
    })

    describe('retries', () => {
      it('hold a job back until its delay is over', async () => {
        const job = await enqueueAndClaim()
        const due = Date.now() + 300
        await a.nack(job.id, { requeue: true, delay: 300 })

        let next: DequeuedJob | undefined
        await until(async () => {
          await a.pollScheduled(new Date(), 10)
          ;[next] = await a.dequeue('work', 1)
          return next !== undefined
        }, 'the job is handed out again')
        expect(Date.now()).toBeGreaterThanOrEqual(due)
        expect(next).toMatchObject({ id: job.id, attempt: 2 })
      })

      it('wait for a backoff of more than one second in a worker', async () => {
        const starts: number[] = []
        const retried = gate()
        queues[0]!.handle('work', async () => {
          starts.push(Date.now())
          if (starts.length === 1) throw new Error('try again')
          retried.open()
        })
        await queues[0]!.enqueue('work', {}, { backoff: 'fixed', backoffBase: 1100, backoffJitter: false })
        queues[0]!.startWorker('work', { pollInterval: 5, blockTimeout: 1000 })
        await retried.opened
        expect(starts[1]! - starts[0]!).toBeGreaterThanOrEqual(1100)
      })

      for (const delay of [0, 60_000]) {
        it(`keep the reason of the failed attempt, with a delay of ${delay}ms`, async () => {
          const job = await enqueueAndClaim()
          await a.nack(job.id, { requeue: true, delay, reason: 'card declined' })
          expect(await read(job.id)).toMatchObject({
            status: 'pending', attempt: 2, error: { message: 'card declined', retryable: true },
          })
        })
      }

      it('give the next attempt the latest reason', async () => {
        const job = await enqueueAndClaim()
        await a.nack(job.id, { requeue: true, reason: 'first' })
        expect((await claim()).error?.message).toBe('first')
        await a.nack(job.id, { requeue: true })
        expect((await claim()).error?.message).toBe('first')
        await a.nack(job.id, { requeue: true, reason: '' })
        expect((await claim()).error?.message).toBe('')
      })

      for (const runner of ['processNext', 'startWorker'] as const) {
        it(`show why the handler failed while the job waits (${runner})`, async () => {
          const q = queues[0]!
          q.handle('work', async () => { throw new Error('gateway said \u0000 no \ud800') })
          const id = await q.enqueue('work', {}, { backoff: 'fixed', backoffBase: 60_000 })
          if (runner === 'processNext') await q.processNext('work')
          else q.startWorker('work', { pollInterval: 5 })
          await until(async () => (await b.getJob(id))!.attempt === 2, 'the job waits for its retry')
          expect(await read(id)).toMatchObject({ status: 'pending', error: { message: 'gateway said \u0000 no \ud800' } })
        })
      }

      const repeats: Array<[string, NackOpts]> = [
        ['retry', { requeue: true }],
        ['delayed retry', { requeue: true, delay: 60_000, reason: 'late' }],
        ['dead letter', { deadLetter: true, reason: 'late' }],
        ['failure', { requeue: false, reason: 'late' }],
      ]
      for (const [kind, nack] of repeats) {
        for (const call of ['nack', 'atomic'] as const) {
          it(`a repeated ${kind} does not take the job from its new holder (${call})`, async () => {
            const { id, completionToken } = await enqueueAndClaim()
            const send = (nackOpts: NackOpts) => call === 'nack'
              ? a.nack(id, nackOpts)
              : a.atomic([{ type: 'nack', jobId: id, opts: nackOpts }])
            const applied = await send({ requeue: true, reason: 'first', completionToken })
            if (call === 'nack') expect(applied).toBe(true)
            // The reply was lost. By the time the nack is sent again, someone else has the job.
            const holder = await claim(b)
            expect(holder.id).toBe(id)
            const repeated = await send({ ...nack, completionToken })
            if (call === 'nack') expect(repeated).toBe(false)

            expect(await read(id)).toMatchObject({ status: 'active', attempt: 2, error: { message: 'first' } })
            expect(await b.ack(id, holder.completionToken)).toEqual({ alreadyCompleted: false })
          })
        }
      }

      it('a repeated nack changes nothing while the job still waits', async () => {
        const { id, completionToken } = await enqueueAndClaim()
        await a.nack(id, { requeue: true, completionToken })
        await a.nack(id, { requeue: true, completionToken })
        expect(await read(id)).toMatchObject({ status: 'pending', attempt: 2 })
      })

      it('a nack without a token still acts on a job nobody holds', async () => {
        const { id, completionToken } = await enqueueAndClaim()
        await a.nack(id, { deadLetter: true, reason: 'gave up', completionToken })
        expect(await read(id)).toMatchObject({ status: 'dead', error: { message: 'gave up', retryable: false } })

        await queues[1]!.deadLetter.replay(id)
        expect(await read(id)).toMatchObject({ status: 'pending', attempt: 2 })
        expect((await claim()).id).toBe(id)
      })
    })

    describe('job.timeout', () => {
      const timedOut = { message: expect.stringMatching(/timeout.*50ms/) }

      for (const runner of ['processNext', 'startWorker'] as const) {
        const run = (q: Exyron) => {
          if (runner === 'processNext') return q.processNext('work')
          q.startWorker('work', { pollInterval: 5 })
        }

        it(`fails a handler at its limit and retries the job (${runner})`, async () => {
          const q = queues[0]!
          const failed: unknown[] = []
          q.events.on('job:failed', event => { failed.push((event.data as { error: unknown }).error) })
          const second = gate()
          const signals: AbortSignal[] = []
          let limit = 0
          let started = 0
          q.handle('work', async ctx => {
            signals.push(ctx.signal)
            if (ctx.job.attempt === 2) { second.open(); return 'second' }
            started = Date.now()
            ctx.signal.addEventListener('abort', () => { limit = Date.now() - started })
            return new Promise(() => {}) // never settles
          })
          const id = await q.enqueue('work', {}, { timeout: 50, backoffBase: 0 })
          await run(q)
          if (runner === 'processNext') await q.processNext('work')
          await second.opened
          await until(async () => (await b.getJob(id))!.status === 'completed', 'the retry has completed')

          expect(limit).toBeGreaterThanOrEqual(49)
          expect(limit).toBeLessThan(500)
          expect(signals.map(signal => signal.aborted)).toEqual([true, false])
          expect(signals[0]!.reason).toMatchObject({ code: 'JOB_TIMEOUT' })
          expect(failed).toEqual([timedOut.message])
          expect(await read(id)).toMatchObject({ attempt: 2, result: 'second', error: timedOut })
        })

        it(`dead-letters the job of a handler over its limit when no retries are left (${runner})`, async () => {
          const q = queues[0]!
          q.handle('work', () => new Promise(() => {}))
          const id = await q.enqueue('work', {}, { timeout: 50, maxRetries: 0 })
          await run(q)
          await until(async () => (await b.getJob(id))!.status === 'dead', 'the job is dead')
          expect(await read(id)).toMatchObject({ attempt: 1, error: timedOut })
        })
      }

      for (const late of ['succeeds', 'fails', 'asks for the dead letters'] as const) {
        it(`ignores a handler over its limit that later ${late}`, async () => {
          const q = queues[0]!
          const started = gate<JobContext>()
          const finish = gate()
          const settled = gate()
          q.handle('work', async ctx => {
            started.open(ctx)
            await finish.opened
            setTimeout(settled.open)
            if (late === 'fails') throw new Error('late failure')
            if (late === 'asks for the dead letters') ctx.deadLetter('late')
            return 'late result'
          })
          const outcomes: string[] = []
          for (const event of ['job:completed', 'job:failed', 'job:dead', 'job:retry', 'job:requeued']) {
            q.events.on(event, () => { outcomes.push(event) })
          }
          const id = await q.enqueue('work', {}, { timeout: 50, backoffBase: 0 })
          await q.processNext('work')
          const ctx = await started.opened
          expect(await read(id)).toMatchObject({ status: 'pending', attempt: 2 })
          await expect(ctx.updateJob({ priority: 9 })).rejects.toMatchObject({ code: 'JOB_TIMEOUT' })

          const retry = await claim(b)
          finish.open()
          await settled.opened
          await expect(ctx.updateJob({ priority: 9 })).rejects.toMatchObject({ code: 'JOB_TIMEOUT' })
          expect(await read(id)).toMatchObject({ status: 'active', attempt: 2, priority: 0, error: timedOut })
          expect((await read(id)).result).toBeUndefined()
          expect(outcomes).toEqual(['job:retry', 'job:failed'])

          await b.ack(id, retry.completionToken, '"new result"')
          expect(await read(id)).toMatchObject({ status: 'completed', result: 'new result' })
        })
      }

      it('frees the slot at once, also while the retry waits for its backoff', async () => {
        const q = queues[0]!
        let expired = 0
        const next = gate<number>()
        q.handle('work', ctx => {
          if (ctx.job.payload === 'next') return Promise.resolve(next.open(Date.now()))
          ctx.signal.addEventListener('abort', () => { expired = Date.now() })
          return new Promise(() => {})
        })
        const hung = await q.enqueue('work', 'hung', { timeout: 50, backoff: 'fixed', backoffBase: 1000, backoffJitter: false })
        await q.enqueue('work', 'next')
        q.startWorker('work', { concurrency: 1, pollInterval: 5 })
        const began = await next.opened
        expect(expired).toBeGreaterThan(0)
        expect(began).toBeGreaterThanOrEqual(expired)
        expect(began - expired).toBeLessThan(300)
        expect((await read(hung)).attempt).toBe(1)
      })

      it('sets no limit when it is zero', async () => {
        const q = queues[0]!
        q.handle('work', async ctx => { await sleep(100); return ctx.signal.aborted })
        const id = await q.enqueue('work', {}, { timeout: 0 })
        expect((await read(id)).timeout).toBe(0)
        await q.processNext('work')
        expect(await read(id)).toMatchObject({ status: 'completed', result: false, timeout: 0 })
      })
    })

    describe('results', () => {
      const results: unknown[] = [{ sent: true, to: ['x'] }, 'text', '', 0, false, null, 'odd \u0000 \ud800 text']
      for (const result of results) {
        it(`are read back from the job: ${JSON.stringify(result)}`, async () => {
          const job = await enqueueAndClaim()
          await a.ack(job.id, job.completionToken, JSON.stringify(result))
          expect(await read(job.id)).toMatchObject({ status: 'completed' })
          expect((await read(job.id)).result).toEqual(result)
        })
      }

      it('are kept by an ack without a token, and left alone by one without a result', async () => {
        const job = await enqueueAndClaim()
        await a.ack(job.id, undefined, '{"n":1}')
        expect((await read(job.id)).result).toEqual({ n: 1 })
        await a.ack(job.id)
        expect((await read(job.id)).result).toEqual({ n: 1 })
      })

      it('are not stored under a token that no longer holds the job', async () => {
        const job = await enqueueAndClaim()
        expect(await a.ack(job.id, 'someone else', '"wrong"')).toEqual({ alreadyCompleted: true })
        expect((await read(job.id)).result).toBeUndefined()
      })

      for (const runner of ['processNext', 'startWorker'] as const) {
        it(`come from the handler (${runner})`, async () => {
          const q = queues[0]!
          q.handle('work', async ctx => ctx.job.payload === 'nothing' ? undefined : { got: ctx.job.payload })
          const some = await q.enqueue('work', 'something')
          const none = await q.enqueue('work', 'nothing')
          if (runner === 'processNext') while (await q.processNext('work'));
          else q.startWorker('work', { pollInterval: 5 })
          await until(async () => (await b.getJob(none))!.status === 'completed' && (await b.getJob(some))!.status === 'completed', 'both jobs completed')
          expect((await read(some)).result).toEqual({ got: 'something' })
          expect((await read(none)).result).toBeUndefined()
        })
      }
    })

    describe('listing', () => {
      for (const sortOrder of ['desc', 'asc'] as const) {
        it(`pages through jobs of one instant without repeating or skipping any (${sortOrder})`, async () => {
          const createdAt = new Date()
          const jobs = Array.from({ length: 1030 }, (_, i) => ({ ...createJob('work', { i }), createdAt }))
          await a.enqueueBulk(jobs)
          // Rows that were written again no longer lie in the order they were added
          for (const held of await a.dequeue('work', jobs.length)) {
            await a.nack(held.id, { deadLetter: true, completionToken: held.completionToken })
          }

          const listed: string[] = []
          for (let offset = 0; offset < jobs.length; offset += 500) {
            const page = await b.listJobs({ queue: 'work', status: 'dead', sortOrder, limit: 500, offset })
            listed.push(...page.data.map(job => job.id))
            expect(page.hasMore).toBe(offset + 500 < jobs.length)
          }
          expect(new Set(listed).size, 'jobs listed, each counted once').toBe(jobs.length)
          // Jobs that tie on what they are sorted by come in the order of their ids
          expect(listed).toEqual(jobs.map(job => job.id).sort((x, y) => (x < y ? -1 : 1) * (sortOrder === 'asc' ? 1 : -1)))
        }, 60_000)
      }
    })

    describe('queues and counts', () => {
      const counted = (counts: Record<JobStatus, number>): JobCounts =>
        Object.fromEntries(opts.counts.map(state => [state, counts[state]]))
      const none = { pending: 0, scheduled: 0, active: 0, completed: 0, failed: 0, dead: 0 }
      const queuesKnown = async (from: BackendAdapter = b) => (await from.listQueues!()).sort()

      it('declares only states that exist', () => {
        expect(STATES).toEqual(expect.arrayContaining(opts.counts))
      })

      it('lists a queue from its first job on, however the job arrived', async () => {
        expect(await queuesKnown()).toEqual([])

        await a.enqueue(createJob('added', {}))
        expect(await queuesKnown()).toEqual(['added'])
        await a.enqueueBulk([createJob('bulk', {}), createJob('bulk', {}), createJob('work', {}, { queue: 'bulk too' })])
        await a.scheduleAt(createJob('later', {}), new Date(Date.now() + 60_000))
        await a.atomic([{ type: 'enqueue', job: createJob('atomic', {}) }])
        expect(await queuesKnown()).toEqual(['added', 'atomic', 'bulk', 'bulk too', 'later'])
        expect(await queuesKnown(a)).toEqual(['added', 'atomic', 'bulk', 'bulk too', 'later'])
      })

      it('lists a queue once, whatever happens to its jobs', async () => {
        const first = createJob('work', {})
        await a.scheduleAt(first, new Date(Date.now() - 1000))
        await b.scheduleAt(createJob('work', {}), new Date(Date.now() + 60_000))
        expect((await a.pollScheduled(new Date(), 10)).map(job => job.id)).toEqual([first.id])
        await b.enqueue(createJob('work', {}))
        await a.enqueueBulk([createJob('work', {}), createJob('work', {}, { priority: 3 })])
        const held = await a.dequeue('work', 2)
        await a.ack(held[0]!.id, held[0]!.completionToken)
        await a.nack(held[1]!.id, { requeue: true, delay: 60_000, completionToken: held[1]!.completionToken })
        await a.scheduleAt(createJob('work', {}), new Date(Date.now() + 60_000))

        expect(await queuesKnown()).toEqual(['work'])
      })

      it('lists queues whose names hold spaces, colons and other alphabets', async () => {
        const names = ['a queue', 'emails:eu', 'Ünïcode-队列', 'job', 'queues']
        for (const queue of names) await a.enqueue(createJob('work', {}, { queue }))
        expect(await queuesKnown()).toEqual([...names].sort())
        for (const queue of names) expect(await b.countJobs!(queue)).toMatchObject({ pending: 1 })
      })

      it('lists many queues', async () => {
        const names = Array.from({ length: 120 }, (_, i) => `queue-${String(i).padStart(3, '0')}`)
        await a.enqueueBulk(names.map(queue => createJob('work', {}, { queue })))
        expect(await queuesKnown()).toEqual(names)
      })

      it('counts the jobs of a queue in each state it can count, and leaves the other states out', async () => {
        expect(await b.countJobs!('work')).toEqual(counted(none))

        await a.enqueueBulk(Array.from({ length: 9 }, (_, i) => createJob('work', { i }, i % 3 === 0 ? { priority: 5 } : {})))
        await a.enqueue(createJob('work', {}, { queue: 'other' }))
        await a.scheduleAt(createJob('work', {}), new Date(Date.now() + 60_000))
        const held = await a.dequeue('work', 6)
        const token = (i: number) => ({ completionToken: held[i]!.completionToken })
        await a.ack(held[0]!.id, held[0]!.completionToken)
        await a.nack(held[1]!.id, { requeue: false, reason: 'no', ...token(1) })
        await a.nack(held[2]!.id, { deadLetter: true, reason: 'no', ...token(2) })
        await a.nack(held[3]!.id, { deadLetter: true, reason: 'no', ...token(3) })

        const counts = await b.countJobs!('work')
        expect(counts).toEqual(counted({ pending: 3, scheduled: 1, active: 2, completed: 1, failed: 1, dead: 2 }))
        for (const state of opts.counts) {
          expect((await b.listJobs({ queue: 'work', status: state, limit: 0 })).total, state).toBe(counts[state])
        }
        expect(await b.countJobs!('other')).toEqual(counted({ ...none, pending: 1 }))
        expect(await b.countJobs!('nobody')).toEqual(counted(none))
      })

      it('counts a job once as it is handed back, retried, replayed and purged', async () => {
        const count = async () => ({ ...none, ...await b.countJobs!('work') })
        await a.enqueueBulk([createJob('work', {}), createJob('work', {})])
        const [first, second] = await a.dequeue('work', 2)
        expect(await count()).toMatchObject({ pending: 0, active: 2 })

        await a.returnJobs!([first!])
        expect(await count()).toMatchObject({ pending: 1, active: 1 })
        await a.nack(second!.id, { requeue: true, completionToken: second!.completionToken })
        expect(await count()).toMatchObject({ pending: 2, active: 0 })

        for (const held of await a.dequeue('work', 2)) await a.nack(held.id, { deadLetter: true, completionToken: held.completionToken })
        expect(await count()).toMatchObject({ pending: 0, active: 0, dead: 2 })

        await queues[0]!.deadLetter.replay(first!.id)
        expect(await count()).toMatchObject({ pending: 1, dead: 1 })
        expect(await queues[0]!.deadLetter.purge({ queue: 'work' })).toBe(1)
        expect(await count()).toMatchObject({ pending: 1, dead: 0 })
        expect((await b.getJob(second!.id))!.status).toBe('failed')
        if (opts.counts.includes('failed')) expect((await count()).failed).toBe(1)

        await queues[1]!.retry(second!.id)
        expect(await count()).toMatchObject({ pending: 2, dead: 0, failed: 0 })
      })

      it(`${opts.countsWaitingRetries ? 'counts' : 'leaves out'} a retry that waits for its delay`, async () => {
        const job = await enqueueAndClaim()
        await a.nack(job.id, { requeue: true, delay: 60_000, completionToken: job.completionToken })
        expect((await b.getJob(job.id))!.status).toBe('pending')
        expect(await b.countJobs!('work')).toMatchObject({ pending: opts.countsWaitingRetries ? 1 : 0, active: 0 })
      })
    })

    describe('putting jobs back', () => {
      /** Dead-letters `count` new jobs and returns their ids, oldest first. */
      async function deadJobs(count: number, queue = 'work'): Promise<string[]> {
        const jobs = Array.from({ length: count }, (_, i) => createJob('work', { i }, { queue }))
        await a.enqueueBulk(jobs)
        for (const held of await a.dequeue(queue, count)) {
          await a.nack(held.id, { deadLetter: true, reason: 'gave up', completionToken: held.completionToken })
        }
        return jobs.map(job => job.id)
      }

      const total = async (status: Job['status'], queue = 'work') => (await b.listJobs({ queue, status, limit: 0 })).total

      function replays(q: Exyron): string[] {
        const seen: string[] = []
        q.events.on('job:replayed', event => { seen.push((event.data as { jobId: string }).jobId) })
        return seen
      }

      it('refuses an empty replay queue without changing any dead jobs', async () => {
        await deadJobs(1)
        await deadJobs(1, 'other')
        const q = queues[0]!
        await expect(q.deadLetter.replayAll({ queue: '' })).rejects.toThrow('Queue name must not be empty')
        expect(await total('dead')).toBe(1)
        expect(await total('dead', 'other')).toBe(1)
        expect(await q.deadLetter.replayAll()).toBe(2)
      })

      it('checks allowed statuses and existence when applying a guarded nack', async () => {
        const [id] = await deadJobs(1)
        const before = await b.getJob(id!)
        expect(await a.nack(id!, { fromStatuses: [] })).toBe(false)
        expect(await a.nack(id!, { fromStatuses: ['failed'] })).toBe(false)
        expect(await b.getJob(id!)).toEqual(before)
        expect(await a.nack('missing', { fromStatuses: ['failed', 'dead'] })).toBe(false)
        expect(await b.getJob('missing')).toBeNull()
        expect(await a.nack(id!, { fromStatuses: ['failed', 'dead'] })).toBe(true)
        expect(await b.getJob(id!)).toMatchObject({ status: 'pending' })
      })

      it('refuses a second retry when a worker claims the first replay', async () => {
        const [id] = await deadJobs(1)
        const [first, second] = queues as [Exyron, Exyron]
        const firstEvents = replays(first)
        const secondEvents = replays(second)
        const arrived = gate()
        const release = gate()
        const nack = b.nack.bind(b)
        vi.spyOn(b, 'nack').mockImplementationOnce(async (...args) => {
          arrived.open()
          await release.opened
          return nack(...args)
        })

        const retry = second.retry(id!)
        const refused = expect(retry).rejects.toThrow(/changed state/)
        try {
          await arrived.opened
          await first.retry(id!)
          const held = await claim(b)
          expect(held.id).toBe(id)
          release.open()
          await refused
          expect(await b.getJob(id!)).toMatchObject({ status: 'active' })
          expect(await a.dequeue('work', 1)).toEqual([])
          expect(await b.ack(id!, held.completionToken)).toEqual({ alreadyCompleted: false })
          expect(firstEvents).toEqual([id])
          expect(secondEvents).toEqual([])
        } finally {
          release.open()
          await retry.catch(() => {})
        }
      })

      it('replays every still-dead job when another connection replays the first 500 after the read', async () => {
        await deadJobs(1030)
        const list = a.listJobs.bind(a)
        const listing = vi.spyOn(a, 'listJobs').mockImplementationOnce(async filter => {
          const page = await list(filter)
          for (const job of page.data.slice(0, 500)) {
            await b.nack(job.id, { requeue: true })
          }
          return page
        })

        expect(await queues[0]!.deadLetter.replayAll({ queue: 'work' })).toBe(530)
        expect(listing).toHaveBeenCalledTimes(1)
        expect(await total('dead')).toBe(0)
        expect(await total('pending')).toBe(1030)
      }, 60_000)

      it('replayAll puts back every dead job, however many there are', async () => {
        const ids = await deadJobs(1030)
        expect(await total('dead')).toBe(ids.length)

        expect(await queues[0]!.deadLetter.replayAll({ queue: 'work' })).toBe(ids.length)
        expect(await total('dead')).toBe(0)
        expect(await total('pending')).toBe(ids.length)
      }, 60_000)

      it('replayAll stops at its limit, including limits over 500', async () => {
        const ids = await deadJobs(620)
        expect(await queues[0]!.deadLetter.replayAll({ queue: 'work', limit: 0 })).toBe(0)
        expect(await queues[0]!.deadLetter.replayAll({ queue: 'work', limit: 7 })).toBe(7)
        expect(await total('dead')).toBe(ids.length - 7)
        expect(await queues[0]!.deadLetter.replayAll({ queue: 'work', limit: 600 })).toBe(600)
        expect(await total('dead')).toBe(13)
        expect(await queues[0]!.deadLetter.replayAll({ queue: 'work', limit: 600 })).toBe(13)
        expect(await total('pending')).toBe(ids.length)
      })

      it('replayAll keeps to the queue it was given and reports each job it puts back', async () => {
        const ids = await deadJobs(3)
        const others = await deadJobs(2, 'other')
        const q = queues[0]!
        const events = replays(q)
        const reported: Job[] = []

        expect(await q.deadLetter.replayAll({ queue: 'work' }, { onJob: job => { reported.push(job) } })).toBe(3)
        expect(reported.map(job => job.id).sort()).toEqual([...ids].sort())
        expect(reported.every(job => job.status === 'dead' && job.error?.message === 'gave up')).toBe(true)
        expect([...events].sort()).toEqual([...ids].sort())
        expect(await total('dead', 'other')).toBe(others.length)
        expect((await b.getJob(ids[0]!))!).toMatchObject({ status: 'pending', attempt: 2 })
      })

      it('a dry run of replayAll reports the same jobs and changes none', async () => {
        const ids = await deadJobs(4)
        const q = queues[0]!
        const events = replays(q)
        const before = await Promise.all(ids.map(id => b.getJob(id)))
        const reported: string[] = []

        expect(await q.deadLetter.replayAll({ queue: 'work', limit: 3 }, { dryRun: true, onJob: job => { reported.push(job.id) } })).toBe(3)
        expect(await Promise.all(ids.map(id => b.getJob(id)))).toEqual(before)
        expect(events).toEqual([])
        expect(await total('dead')).toBe(4)

        const replayed: string[] = []
        expect(await q.deadLetter.replayAll({ queue: 'work', limit: 3 }, { onJob: job => { replayed.push(job.id) } })).toBe(3)
        expect(replayed).toEqual(reported)
      })

      for (const [status, nack] of [['dead', { deadLetter: true }], ['failed', { requeue: false }]] as const) {
        it(`retry puts a ${status} job back, to be claimed again`, async () => {
          const held = await enqueueAndClaim()
          await a.nack(held.id, { ...nack, reason: 'gave up', completionToken: held.completionToken })
          const q = queues[1]!
          const events = replays(q)

          expect(await q.retry(held.id, { dryRun: true })).toMatchObject({ id: held.id, status, attempt: 1 })
          expect(await read(held.id)).toMatchObject({ status, attempt: 1 })
          expect(events).toEqual([])

          expect(await q.retry(held.id)).toMatchObject({ id: held.id, status, error: { message: 'gave up' } })
          expect(await read(held.id)).toMatchObject({ status: 'pending', attempt: 2, error: { message: 'gave up' } })
          expect(events).toEqual([held.id])
          expect((await claim()).id).toBe(held.id)
        })
      }

      it('retry refuses a job in any other state, and one that does not exist', async () => {
        const q = queues[0]!
        const waiting = createJob('work', {})
        const later = createJob('work', {})
        await a.enqueue(waiting)
        await a.scheduleAt(later, new Date(Date.now() + 60_000))
        const held = await enqueueAndClaim({ priority: 1 })
        const done = await enqueueAndClaim({ priority: 1 })
        await a.ack(done.id, done.completionToken)

        for (const [id, status] of [[waiting.id, 'pending'], [later.id, 'scheduled'], [held.id, 'active'], [done.id, 'completed']] as const) {
          for (const dryRun of [true, false]) {
            await expect(q.retry(id, { dryRun })).rejects.toMatchObject({ code: 'INVALID_STATE' })
          }
          expect((await read(id)).status, status).toBe(status)
        }
        await expect(q.retry('no-such-job')).rejects.toMatchObject({ code: 'JOB_NOT_FOUND' })
        await expect(q.deadLetter.replay('no-such-job')).rejects.toMatchObject({ code: 'JOB_NOT_FOUND' })
        expect(await b.ack(held.id, held.completionToken)).toEqual({ alreadyCompleted: false })
      })

      it('replay still takes dead jobs only', async () => {
        const held = await enqueueAndClaim()
        await a.nack(held.id, { requeue: false, reason: 'gave up', completionToken: held.completionToken })
        await expect(queues[0]!.deadLetter.replay(held.id)).rejects.toThrow(/not in dead letter \(status: failed\)/)
        expect((await read(held.id)).status).toBe('failed')
      })
    })
  })
}
