import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { Exyron, createJob } from '../../src/index.js'
import type { BackendAdapter, DequeuedJob, EnqueueOpts, Job, JobContext, NackOpts } from '../../src/index.js'
import { backendOf, gate, until, type SharedStorage } from './lifecycle-suite.js'

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

/** Locks, retries, results and job timeouts: what every storage package must do in the same way. */
export function describeStorage(name: string, openStorage: () => Promise<SharedStorage>, opts: { skip?: boolean } = {}): void {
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
  })
}
