import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron, createJob } from '../../src/index.js'
import type { BackendAdapter, DequeuedJob, EnqueueOpts, Job, JobContext, JobCounts, JobStatus, NackOpts } from '../../src/index.js'
import { backendOf, gate, until, type SharedStorage } from './lifecycle-suite.js'

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

const STATES: JobStatus[] = ['pending', 'scheduled', 'active', 'completed', 'failed', 'dead']

/** Not whole, or outside 32 bits */
const BAD_PRIORITIES = [1.5, -0.1, NaN, Infinity, 2 ** 31, -(2 ** 31) - 1, 1n as unknown as number, Symbol('priority') as unknown as number]

export interface StorageSuiteOpts {
  skip?: boolean
  /** The states `countJobs` must report. It must leave the others out. */
  counts: JobStatus[]
  /** Whether a retry that waits for its delay is among the pending jobs `countJobs` reports */
  countsWaitingRetries: boolean
  /** Whether the store has a clock, which then decides when a job is due */
  hasClock?: boolean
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
        await a.nack(job.id, { requeue: true, delay: 300, completionToken: job.completionToken })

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
          await a.nack(job.id, { requeue: true, delay, reason: 'card declined', completionToken: job.completionToken })
          expect(await read(job.id)).toMatchObject({
            status: 'pending', attempt: 2, error: { message: 'card declined', retryable: true },
          })
        })
      }

      it('give the next attempt the latest reason', async () => {
        const job = await enqueueAndClaim()
        await a.nack(job.id, { requeue: true, reason: 'first', completionToken: job.completionToken })
        const second = await claim()
        expect(second.error?.message).toBe('first')
        await a.nack(job.id, { requeue: true, completionToken: second.completionToken })
        const third = await claim()
        expect(third.error?.message).toBe('first')
        await a.nack(job.id, { requeue: true, reason: '', completionToken: third.completionToken })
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

      it('a nack that names the states it acts on needs no token', async () => {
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

      it('are left alone by an ack without a result, and by a repeated ack with another', async () => {
        const job = await enqueueAndClaim()
        await a.atomic([{ type: 'update', jobId: job.id, updates: { result: { n: 1 } }, completionToken: job.completionToken }])
        expect(await a.ack(job.id, job.completionToken)).toEqual({ alreadyCompleted: false })
        expect((await read(job.id)).result).toEqual({ n: 1 })
        expect(await a.ack(job.id, job.completionToken, '{"n":2}')).toEqual({ alreadyCompleted: true })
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

    describe('what a job may hold', () => {
      it('is any text in the payload and the metadata, a NUL character included', async () => {
        const odd = { 'key \u0000': ['a\u0000b', '\\u0000', { deep: '\u0000' }], text: 'é 😀 "quoted"' }
        const job = createJob('work', odd, { meta: odd })
        await a.enqueueBulk([job])
        expect(await read(job.id)).toMatchObject({ payload: odd, meta: odd })
        const held = await claim()
        expect(held).toMatchObject({ payload: odd, meta: odd })
        await a.atomic([{ type: 'update', jobId: job.id, updates: { meta: { note: '\u0000' } }, completionToken: held.completionToken }])
        expect((await read(job.id)).meta).toEqual({ note: '\u0000' })
      })

      it('is a time limit and backoff times above 32 bits, and they stay numbers', async () => {
        const times = { timeout: 90 * 24 * 3600_000, backoffBase: 2 ** 31, backoffCap: Number.MAX_SAFE_INTEGER }
        const job = createJob('work', {}, times)
        await a.enqueue(job)
        expect(await read(job.id)).toMatchObject(times)
        expect(await claim()).toMatchObject(times)
      })
    })

    describe('jobs that were created in the same millisecond', () => {
      it('leave in the order they were added, and keep their places when they are handed back', async () => {
        const createdAt = new Date()
        const jobs = Array.from({ length: 60 }, (_, i) => ({ ...createJob('work', { i }, { priority: i % 2 }), createdAt }))
        await a.enqueueBulk(jobs.slice(0, 20))
        for (const [i, job] of jobs.slice(20).entries()) await (i % 2 ? a : b).enqueue(job)
        const order = [...jobs.filter(job => job.priority === 1), ...jobs.filter(job => job.priority === 0)].map(job => job.id)

        const held = await a.dequeue('work', 45)
        expect(held.map(job => job.id)).toEqual(order.slice(0, 45))
        // In another order and in two calls
        await a.returnJobs!(held.slice(20).reverse())
        await a.returnJobs!(held.slice(0, 20))
        const claimed: string[] = []
        for (let i = 0; i < 20; i++) claimed.push(...(await b.dequeue('work', 3)).map(job => job.id))
        expect(claimed).toEqual(order)
      })
    })

    // Not skipped: a skipped test means that there is no server
    if (opts.hasClock) describe.each([5 * 60_000, -5 * 60_000])('with the clock of the machine wrong by %i ms', wrong => {
      /** Run a call on a machine with the wrong clock. */
      async function there<T>(call: () => Promise<T>): Promise<T> {
        vi.useFakeTimers({ toFake: ['Date'], now: Date.now() + wrong })
        try {
          return await call()
        } finally {
          vi.useRealTimers()
        }
      }

      /** Let the machine with the wrong clock look for the job until it gets it, and check when that is. */
      async function startsOnTime(id: string, due: number): Promise<DequeuedJob> {
        let job: DequeuedJob | undefined
        while (!job && Date.now() < due + 2000) {
          await there(() => a.pollScheduled(new Date(), 10))
          ;[job] = await there(() => a.dequeue('work', 1))
          await sleep(5)
        }
        expect(job?.id).toBe(id)
        expect(Date.now()).toBeGreaterThanOrEqual(due)
        return job!
      }

      for (const [how, fail] of [
        ['nack', (id: string, nack: NackOpts) => a.nack(id, nack)],
        ['a group of operations', (jobId: string, nack: NackOpts) => a.atomic([{ type: 'nack', jobId, opts: nack }])],
      ] as const) {
        it(`a retry starts after its delay (${how})`, async () => {
          const held = await enqueueAndClaim()
          const due = Date.now() + 400
          await there(() => fail(held.id, { requeue: true, delay: 400, completionToken: held.completionToken }))
          expect((await b.getJob(held.id))!.runAt!.getTime()).toBeGreaterThanOrEqual(due)
          expect((await startsOnTime(held.id, due)).attempt).toBe(2)
        })
      }

      for (const [how, add] of [
        ['enqueue', (job: Job) => a.enqueue(job)],
        ['enqueueBulk', (job: Job) => a.enqueueBulk([job])],
        ['scheduleAt', (job: Job) => a.scheduleAt(job, job.runAt!)],
      ] as const) {
        it(`a job with a date starts at that date (${how})`, async () => {
          const runAt = new Date(Date.now() + 400)
          const id = await there(async () => {
            const job = createJob('work', {}, { runAt })
            await add(job)
            return job.id
          })
          expect((await b.getJob(id))!.runAt).toEqual(runAt)
          await startsOnTime(id, runAt.getTime())
        })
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
        const names = ['a queue', 'emails:eu', 'Ünïcode-队列', 'job:s', 'queues']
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
            await b.nack(job.id, { requeue: true, fromStatuses: ['dead'] })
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
      }, 60_000)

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

    describe('point 1: a completion counts only while the job is active under its token', () => {
      const nacks: Array<[string, NackOpts]> = [
        ['retry', { requeue: true, reason: 'late' }],
        ['dead letter', { deadLetter: true, reason: 'late' }],
        ['failure', { requeue: false, reason: 'late' }],
      ]
      /** What can become of a claim while its holder still thinks it has the job. */
      const ends: Array<[string, (held: DequeuedJob) => Promise<unknown>]> = [
        ['completed', held => a.ack(held.id, held.completionToken)],
        ['waiting for a retry', held => a.nack(held.id, { delay: 60_000, completionToken: held.completionToken })],
        ['pending again', held => a.nack(held.id, { completionToken: held.completionToken })],
        ['dead', held => a.nack(held.id, { deadLetter: true, completionToken: held.completionToken })],
        ['failed', held => a.nack(held.id, { requeue: false, completionToken: held.completionToken })],
        ['handed back', held => a.returnJobs!([held])],
      ]
      for (const [state, end] of ends) {
        it(`refuses the old token of a job that is ${state}, and changes nothing`, async () => {
          const held = await enqueueAndClaim()
          await end(held)
          const before = await read(held.id)

          for (const token of [held.completionToken, 'wrong', '', undefined]) {
            expect(await b.ack(held.id, token, '"late"')).toEqual({ alreadyCompleted: true })
            if (b.ackAndFetch) {
              expect(await b.ackAndFetch(held.id, token, 'nothing here', '"late"')).toEqual({ ackResult: { alreadyCompleted: true }, nextJob: null })
            }
            for (const [, opts] of nacks) expect(await b.nack(held.id, { ...opts, completionToken: token })).toBe(false)
          }
          expect(await b.atomic([{ type: 'ack', jobId: held.id, completionToken: held.completionToken }])).toEqual([false])
          expect(await read(held.id)).toEqual(before)
        })
      }

      it('refuses a wrong and a missing token for a claimed job, and then takes the right one', async () => {
        const held = await enqueueAndClaim()
        const before = await read(held.id)
        for (const token of ['wrong', '', undefined]) {
          expect(await a.ack(held.id, token, '"wrong"')).toEqual({ alreadyCompleted: true })
          for (const [, opts] of nacks) expect(await a.nack(held.id, { ...opts, completionToken: token })).toBe(false)
          expect(await a.atomic([
            { type: 'ack', jobId: held.id, completionToken: token },
            { type: 'nack', jobId: held.id, opts: { completionToken: token } },
          ])).toEqual([false, false])
        }
        expect(await read(held.id)).toEqual(before)
        expect(await a.ack(held.id, held.completionToken)).toEqual({ alreadyCompleted: false })
      })

      it('refuses a job that does not exist, and creates none', async () => {
        expect(await a.ack('missing', 'token')).toEqual({ alreadyCompleted: true })
        expect(await a.ack('missing')).toEqual({ alreadyCompleted: true })
        expect(await a.nack('missing')).toBe(false)
        expect(await b.getJob('missing')).toBeNull()
      })

      for (const runner of ['processNext', 'startWorker'] as const) {
        it(`announces no completion that was refused, and says why (${runner})`, async () => {
          const q = queues[0]!
          const completed: string[] = []
          const refused = gate<{ jobId: string; queue: string; error: Error }>()
          q.events.on('job:completed', event => { completed.push((event.data as { jobId: string }).jobId) })
          q.events.on('job:storage-error', event => refused.open(event.data as never))
          q.handle('work', async ctx => {
            // Someone takes the job away while it runs
            expect(await b.nack(ctx.job.id, { deadLetter: true, reason: 'taken', fromStatuses: ['active'] })).toBe(true)
            return 'done'
          })
          const id = await q.enqueue('work', {})
          if (runner === 'processNext') await q.processNext('work')
          else q.startWorker('work', { pollInterval: 5 })

          expect(await refused.opened).toMatchObject({ jobId: id, queue: 'work', error: { code: 'COMPLETION_REFUSED' } })
          expect(completed).toEqual([])
          expect(await read(id)).toMatchObject({ status: 'dead', error: { message: 'taken' } })
          expect((await read(id)).result).toBeUndefined()
        })
      }
    })

    describe('point 2: an id is stored once', () => {
      const later = () => new Date(Date.now() + 60_000)
      const adds: Array<[string, (job: Job) => Promise<unknown>]> = [
        ['enqueue', job => b.enqueue(job)],
        ['enqueueBulk', job => b.enqueueBulk([job])],
        ['scheduleAt', job => b.scheduleAt(job, later())],
        ['atomic', job => b.atomic([{ type: 'enqueue', job }])],
      ]
      const states: Array<[string, (job: Job) => Promise<unknown>]> = [
        ['waiting', job => a.enqueue(job)],
        ['delayed', job => a.scheduleAt(job, later())],
        ['active', async job => { await a.enqueue(job); await claim() }],
        ['completed', async job => { await a.enqueue(job); await a.ack(job.id, (await claim()).completionToken) }],
        ['dead', async job => { await a.enqueue(job); await a.nack(job.id, { deadLetter: true, completionToken: (await claim()).completionToken }) }],
      ]
      for (const [way, add] of adds) {
        for (const [state, reach] of states) {
          it(`${way} refuses the id of a job that is ${state}, and leaves that job alone`, async () => {
            const job = createJob('work', { n: 1 })
            await reach(job)
            const before = await read(job.id)

            // The very same job, and another one under its id
            for (const again of [job, { ...createJob('other', { n: 2 }, { priority: 4 }), id: job.id }]) {
              await expect(add(again)).rejects.toMatchObject({ code: 'JOB_EXISTS', message: `[JOB_EXISTS] Job "${job.id}" already exists` })
            }
            expect(await read(job.id)).toEqual(before)
            expect(await b.dequeue('other', 5)).toEqual([])
          })
        }
      }

      it('enqueueBulk refuses an id that comes twice in it', async () => {
        const job = createJob('work', {})
        await expect(a.enqueueBulk([job, createJob('work', {}), job])).rejects.toMatchObject({ code: 'JOB_EXISTS' })
        const claimed = (await a.dequeue('work', 5)).map(held => held.id)
        expect(new Set(claimed).size).toBe(claimed.length)
      })
    })

    describe('point 3: a job that cannot be read does not stop the others', () => {
      const bad: Array<[string, Partial<Job>, RegExp]> = [
        ['active status', { status: 'active' }, /cannot be added with status active/],
        ['no payload', { payload: undefined }, /has no payload/],
        ['a function for a payload', { payload: () => {} }, /has no payload/],
        ['an empty id', { id: '' }, /needs an id/],
        ['a negative maxRetries', { maxRetries: -1 }, /negative maxRetries/],
        ...BAD_PRIORITIES.map(priority =>
          [`the priority ${String(priority)}`, { priority }, /must be a whole number/] as [string, Partial<Job>, RegExp]),
      ]
      for (const [what, fields, message] of bad) {
        it(`refuses a job with ${what} before anything is stored`, async () => {
          const job = { ...createJob('work', {}), ...fields }
          const refused = { code: 'INVALID_JOB', message: expect.stringMatching(message) }
          await expect(a.enqueue(job)).rejects.toMatchObject(refused)
          await expect(a.enqueueBulk([createJob('work', {}), job])).rejects.toMatchObject(refused)
          await expect(a.scheduleAt(job, new Date())).rejects.toMatchObject(refused)
          await expect(a.atomic([{ type: 'enqueue', job }])).rejects.toMatchObject(refused)
          if (job.payload !== undefined && typeof job.payload !== 'function') {
            await expect(a.atomic([{ type: 'enqueue', job: createJob('work', {}) }, { type: 'enqueue', job }])).rejects.toMatchObject(refused)
          }
          expect((await b.listJobs({})).total).toBe(0)
          expect(await b.listQueues!()).toEqual([])
        })
      }

      for (const priority of BAD_PRIORITIES) {
        it(`refuses an update to the priority ${String(priority)}, and does nothing of what it was given with it`, async () => {
          const job = createJob('work', {}, { priority: 3 })
          await a.enqueue(job)
          const before = await read(job.id)
          await expect(a.atomic([
            { type: 'enqueue', job: createJob('work', {}) },
            { type: 'update', jobId: job.id, updates: { priority, meta: { x: 1 } } },
          ])).rejects.toMatchObject({ code: 'INVALID_UPDATE', message: expect.stringContaining(`(got ${String(priority)})`) })
          expect(await read(job.id)).toEqual(before)
          expect((await b.listJobs({})).total).toBe(1)
        })
      }

      it('rejects an invalid bulk priority before inserting or checking for duplicate ids', async () => {
        const existing = createJob('work', {})
        await a.enqueue(existing)
        const waiting = createJob('work', {})
        const invalid = createJob('work', {}, { priority: 0.5 })
        await expect(a.enqueueBulk([waiting, existing, invalid])).rejects.toMatchObject({ code: 'INVALID_JOB' })
        expect(await b.getJob(waiting.id)).toBeNull()
        expect(await b.getJob(invalid.id)).toBeNull()
      })

      it('takes the lowest and the highest priority, and hands the jobs out by them', async () => {
        const priorities = [0, -(2 ** 31), 2 ** 31 - 1, -1]
        await a.enqueueBulk(priorities.map(priority => createJob('work', {}, { priority })))
        expect((await a.dequeue('work', 9)).map(job => job.priority)).toEqual([2 ** 31 - 1, 0, -1, -(2 ** 31)])
      })

      it('takes null for a payload, and zero for maxRetries', async () => {
        await a.enqueue(createJob('work', null, { maxRetries: 0 }))
        expect(await claim()).toMatchObject({ payload: null, maxRetries: 0 })
      })

      const claims: Array<[string, () => Promise<DequeuedJob[]>]> = [
        ['dequeue', () => a.dequeue('work', 3)],
        ['the blocking fetch', async () => {
          const jobs: DequeuedJob[] = []
          for (let i = 0; i < 3; i++) jobs.push(...a.blockingDequeue ? await a.blockingDequeue('work', 1) : await a.dequeue('work', 1))
          return jobs
        }],
        ['a completion that fetches the next job', async () => {
          await a.enqueue(createJob('first', {}))
          const [held] = await a.dequeue('first', 1)
          const jobs = a.ackAndFetch ? [(await a.ackAndFetch(held!.id, held!.completionToken, 'work')).nextJob] : []
          return [...jobs, ...await a.dequeue('work', 3)].filter(job => job !== null)
        }],
      ]
      for (const [how, fetch] of claims) {
        for (const position of [0, 1]) {
          it(`dead-letters an unreadable job at place ${position} of the queue and hands out the rest (${how})`, async () => {
            const jobs = Array.from({ length: 3 }, (_, i) => ({ ...createJob('work', { i }), createdAt: new Date(1000 + i) }))
            for (const job of jobs) await a.enqueue(job)
            await storage.spoil(jobs[position]!.id)

            const claimed = await fetch()
            expect(claimed.map(job => job.id)).toEqual(jobs.filter((_, i) => i !== position).map(job => job.id))
            // Still listed, with the reason, although its field cannot be read
            expect(await read(jobs[position]!.id)).toMatchObject({ status: 'dead', error: { message: expect.stringMatching(/^The stored (payload|result) is not valid JSON$/) } })
            expect(await b.countJobs!('work')).toMatchObject({ dead: 1, active: 2 })
          })
        }
      }

      it('promotes the delayed jobs beside an unreadable one', async () => {
        const jobs = [createJob('work', {}), createJob('work', {})]
        for (const job of jobs) await a.scheduleAt(job, new Date(1000))
        await storage.spoil(jobs[0]!.id)
        expect(await a.pollScheduled(new Date(), 10)).toHaveLength(2)
        expect((await a.dequeue('work', 5)).map(job => job.id)).toEqual([jobs[1]!.id])
      })
    })

    describe('point 4: an update never creates or moves a job by accident', () => {
      const update = (jobId: string, updates: Partial<Job>, completionToken?: string) =>
        a.atomic([{ type: 'update', jobId, updates, completionToken }])

      it('does nothing for a job that does not exist, and says so', async () => {
        for (const token of [undefined, '', 'token']) expect(await update('missing', { priority: 3, meta: { x: 1 } }, token)).toEqual([false])
        expect(await b.getJob('missing')).toBeNull()
        expect((await b.listJobs({})).total).toBe(0)
      })

      it('counts an update without fields as applied regardless of token', async () => {
        const held = await enqueueAndClaim()
        const before = await read(held.id)
        for (const token of [undefined, '', 'wrong', held.completionToken]) {
          expect(await update('missing', {}, token)).toEqual([true])
          expect(await update(held.id, {}, token)).toEqual([true])
        }
        expect(await b.getJob('missing')).toBeNull()
        expect(await read(held.id)).toEqual(before)
      })

      it('says whether it applied', async () => {
        const held = await enqueueAndClaim()
        expect(await update(held.id, { meta: { x: 1 } }, held.completionToken)).toEqual([true])
        expect(await update(held.id, { meta: { x: 2 } }, 'wrong')).toEqual([false])
        expect(await update(held.id, { meta: { x: 2 } }, '')).toEqual([false])
        expect(await read(held.id)).toMatchObject({ meta: { x: 1 } })
      })

      it('refuses to change the status, and then does nothing of what it was given with it', async () => {
        const job = createJob('work', {})
        await a.enqueue(job)
        const before = await read(job.id)
        for (const status of STATES) {
          await expect(a.atomic([
            { type: 'enqueue', job: createJob('work', {}) },
            { type: 'update', jobId: job.id, updates: { status, priority: 1 } },
          ])).rejects.toMatchObject({ code: 'INVALID_UPDATE' })
        }
        expect(await read(job.id)).toEqual(before)
        expect((await a.dequeue('work', 5)).map(held => held.id)).toEqual([job.id])
      })

      it('moves a waiting job to the place of its new priority', async () => {
        const jobs = [0, 5, 0, 5].map((priority, i) => ({ ...createJob('work', { i }, { priority }), createdAt: new Date(1000 + i) }))
        for (const job of jobs) await a.enqueue(job)
        // Up from the ready list, and down into the middle of it
        expect(await update(jobs[2]!.id, { priority: 9 })).toEqual([true])
        expect(await update(jobs[1]!.id, { priority: 0 })).toEqual([true])
        const order = [jobs[2]!, jobs[3]!, jobs[0]!, jobs[1]!]
        const claimed = []
        for (let i = 0; i < 5; i++) claimed.push(...await b.dequeue('work', 1))
        expect(claimed.map(job => job.id)).toEqual(order.map(job => job.id))
        expect(claimed.map(job => job.priority)).toEqual([9, 5, 0, 0])
      })

      it('gives a delayed job its new priority once it is due', async () => {
        const jobs = [createJob('work', {}, { priority: 5 }), createJob('work', {})]
        for (const job of jobs) await a.scheduleAt(job, new Date(1000))
        expect(await update(jobs[1]!.id, { priority: 9 })).toEqual([true])
        expect(await a.dequeue('work', 5)).toEqual([])
        await a.pollScheduled(new Date(), 10)
        expect((await a.dequeue('work', 5)).map(job => job.id)).toEqual([jobs[1]!.id, jobs[0]!.id])
      })

      for (const runner of ['processNext', 'startWorker'] as const) {
        it(`tells a handler that no longer holds the job (${runner})`, async () => {
          const q = queues[0]!
          const outcome = gate<unknown>()
          q.handle('work', async ctx => {
            await b.nack(ctx.job.id, { deadLetter: true, fromStatuses: ['active'] })
            outcome.open(await ctx.updateJob({ meta: { late: true } }).then(() => 'updated', error => error))
          })
          const id = await q.enqueue('work', {})
          if (runner === 'processNext') await q.processNext('work')
          else q.startWorker('work', { pollInterval: 5 })
          expect(await outcome.opened).toMatchObject({ code: 'UPDATE_REFUSED' })
          expect((await read(id)).meta).toEqual({})
        })
      }
    })

    describe('point 5: names that are not for queues', () => {
      for (const queue of ['job', 'lock']) {
        it(`refuses a queue named ${queue} at its first use, and says why`, async () => {
          const refused = { code: 'INVALID_QUEUE', message: expect.stringContaining(`cannot be named "${queue}"`) }
          const job = createJob('work', {}, { queue })
          const uses: Array<() => Promise<unknown>> = [
            () => a.enqueue(job), () => a.enqueueBulk([createJob('work', {}), job]), () => a.scheduleAt(job, new Date()),
            () => a.atomic([{ type: 'enqueue', job }]), () => a.dequeue(queue, 1), () => a.pauseQueue!(queue),
            () => queues[0]!.enqueue('work', {}, { queue }), () => queues[0]!.processNext(queue),
          ]
          if (a.blockingDequeue) uses.push(() => a.blockingDequeue!(queue, 1))
          for (const use of uses) await expect(use()).rejects.toMatchObject(refused)
          expect(() => queues[0]!.startWorker(queue)).toThrow(expect.objectContaining(refused))
          expect((await b.listJobs({})).total).toBe(0)
          expect(await b.listQueues!()).toEqual([])
        })
      }
    })
  })
}
