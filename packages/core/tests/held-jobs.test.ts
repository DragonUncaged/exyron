import { setTimeout as delay } from 'node:timers/promises'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron } from '../src/index.js'
import type { BackendAdapter, EnqueueOpts, ExyronEvent, Job, JobHandler, NackOpts } from '../src/index.js'
import { gate, until } from './support/lifecycle-suite.js'

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

/** In-memory adapter that hands out each job once and records what it is told. */
function recordingBackend() {
  const waiting: Job[] = []
  const nack = vi.fn<BackendAdapter['nack']>(async () => {})
  const atomic = vi.fn<BackendAdapter['atomic']>(async () => {})
  const backend: BackendAdapter = {
    name: 'recording',
    type: 'recording',
    connect: async () => {},
    disconnect: async () => {},
    healthCheck: async () => true,
    enqueue: async job => { waiting.push(job); return job.id },
    enqueueBulk: async jobs => { waiting.push(...jobs); return jobs.map(job => job.id) },
    dequeue: async (_queue, count) => waiting.splice(0, count).map(job => ({ ...job, completionToken: `token-${job.id}` })),
    ack: async () => ({ alreadyCompleted: false }),
    nack,
    getJob: async () => null,
    listJobs: async () => ({ data: [], total: 0, limit: 50, offset: 0, hasMore: false }),
    scheduleAt: async job => job.id,
    pollScheduled: async () => [],
    acquireLock: async () => true,
    releaseLock: async () => {},
    atomic,
  }
  return { backend, nack, atomic }
}

describe('jobs held by this process', () => {
  let q: Exyron
  let backend: BackendAdapter
  let nack: ReturnType<typeof recordingBackend>['nack']
  let atomic: ReturnType<typeof recordingBackend>['atomic']

  beforeEach(async () => {
    ({ backend, nack, atomic } = recordingBackend())
    q = new Exyron()
    q.use({
      name: 'recording-backend',
      version: '1.0.0',
      provides: 'backend',
      init: kernel => kernel.expose('backend', backend as unknown as Record<string, unknown>),
    })
    await q.start()
  })

  afterEach(async () => {
    await q.stop({ timeout: 0 })
  })

  const fail: JobHandler = async () => { throw new Error('boom') }
  const wait = (backoffBase: number): EnqueueOpts => ({ backoff: 'fixed', backoffBase, backoffJitter: false })
  const paths: Array<[string, JobHandler | undefined, EnqueueOpts, NackOpts]> = [
    ['retried at once', fail, wait(0), { requeue: true, delay: 0, reason: 'boom' }],
    ['retried after a wait in the process', fail, wait(20), { requeue: true, delay: 0, reason: 'boom' }],
    ['retried after a wait in the storage', fail, wait(5000), { requeue: true, delay: 5000, reason: 'boom' }],
    ['out of retries', fail, { maxRetries: 0 }, { requeue: false, deadLetter: true, reason: 'boom' }],
    ['dead-lettered by its handler', async ctx => ctx.deadLetter('bad address'), {}, { requeue: false, deadLetter: true, reason: 'bad address' }],
    ['requeued by its handler', async ctx => ctx.requeue({ delay: 7 }), {}, { requeue: true, delay: 7 }],
    ['without a handler', undefined, {}, { requeue: false, deadLetter: true, reason: 'No handler registered for job "work"' }],
  ]
  for (const runner of ['processNext', 'startWorker'] as const) {
    it(`refuses identity and status updates before calling custom storage (${runner})`, async () => {
      const active = new Map<string, string>()
      const dequeue = backend.dequeue
      backend.dequeue = async (queue, count) => {
        const jobs = await dequeue(queue, count)
        for (const job of jobs) active.set(job.id, job.completionToken)
        return jobs
      }
      const ack = vi.fn<BackendAdapter['ack']>(async (id, token) => ({
        alreadyCompleted: active.get(id) !== token || !active.delete(id),
      }))
      backend.ack = ack

      const errors: unknown[] = []
      q.handle('work', async ctx => {
        for (const updates of [{ id: 'other', priority: 5 }, { queue: 'other' }, { status: 'pending' }] as const) {
          await ctx.updateJob(updates).catch(error => { errors.push(error) })
        }
      })
      const id = await q.enqueue('work', {})
      if (runner === 'processNext') await q.processNext('work')
      else q.startWorker('work', { concurrency: 1, pollInterval: 5 })
      await until(() => ack.mock.calls.length > 0, 'the job is acknowledged')

      expect(errors).toEqual(Array.from({ length: 3 }, () => expect.objectContaining({ code: 'INVALID_UPDATE' })))
      expect(atomic).not.toHaveBeenCalled()
      expect(active.size).toBe(0)
    })

    for (const [path, handler, opts, expected] of paths) {
      it.each([false, true, undefined])(`handles nack result %s when ${path} (${runner})`, async applied => {
        const outcomes: string[] = []
        for (const event of ['job:retry', 'job:requeued', 'job:dead', 'job:failed']) {
          q.events.on(event, () => { outcomes.push(event) })
        }
        nack.mockResolvedValue(applied)
        if (handler) q.handle('work', handler)
        const id = await q.enqueue('work', {}, opts)
        const finished = gate()
        q.handle('probe', async () => { finished.open() })
        await q.enqueue('probe', {}, { queue: 'work' })
        if (runner === 'processNext') {
          await q.processNext('work')
          await q.processNext('work')
        } else {
          q.startWorker('work', { concurrency: 1, pollInterval: 5 })
        }
        await finished.opened
        expect(nack.mock.calls).toEqual([[id, { ...expected, completionToken: `token-${id}` }]])
        const events = path.startsWith('retried') ? ['job:retry', 'job:failed']
          : path === 'out of retries' ? ['job:dead', 'job:failed']
          : path === 'dead-lettered by its handler' ? ['job:dead']
          : path === 'requeued by its handler' ? ['job:requeued']
          : ['job:failed']
        expect(outcomes).toEqual(applied === false ? [] : events)
      })
    }
  }

  it.each([false, true, undefined])('accounts for nack result %s during shutdown without returnJobs', async (applied) => {
    nack.mockResolvedValue(applied)
    const requeued: unknown[] = []
    q.events.on('job:requeued', event => { requeued.push(event.data) })
    const started = gate()
    q.handle('work', () => { started.open(); return new Promise(() => {}) })
    const [running, buffered] = await q.enqueueBulk([{ name: 'work', payload: 1 }, { name: 'work', payload: 2 }])
    // Hands out both at once, so that one is still waiting when the worker stops
    const dequeue = backend.dequeue
    backend.dequeue = queue => dequeue(queue, 2)
    q.startWorker('work', { pollInterval: 5 })
    await started.opened

    const stopped = await q.stop({ timeout: 0 })
    expect(stopped).toMatchObject({ returned: applied === false ? 1 : 2, stranded: 0, errors: [] })
    expect(requeued).toEqual(applied === false ? [] : [{
      jobId: running, completionToken: `token-${running}`, queue: 'work', name: 'work', reason: 'shutdown-timeout',
    }])
    expect(nack.mock.calls).toEqual([[running, { requeue: true, completionToken: `token-${running}` }]])
    expect(atomic.mock.calls).toEqual([[[
      { type: 'update', jobId: buffered, updates: { attempt: 0 }, completionToken: `token-${buffered}` },
      { type: 'nack', jobId: buffered, opts: { requeue: true, completionToken: `token-${buffered}` } },
    ]]])
  })

  describe('a handler with a time limit', () => {
    const minutes = 60_000
    let outcomes: string[]

    beforeEach(() => {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] })
      outcomes = []
      for (const event of ['job:completed', 'job:failed', 'job:requeued']) q.events.on(event, () => { outcomes.push(event) })
    })

    afterEach(() => {
      vi.useRealTimers()
    })

    /** Start one job and let it reach its handler. */
    async function run(opts: EnqueueOpts, handler: JobHandler): Promise<{ id: string; processing: Promise<boolean> }> {
      const started = gate()
      q.handle('work', ctx => { started.open(); return handler(ctx) })
      const id = await q.enqueue('work', {}, opts)
      const processing = q.processNext('work')
      await started.opened
      return { id, processing }
    }

    it.each(['returns', 'throws'] as const)('retries when a blocking handler %s after its limit', async (outcome) => {
      vi.useRealTimers()
      let signal: AbortSignal | undefined
      const { id, processing } = await run({ ...wait(0), timeout: 5 }, async ctx => {
        signal = ctx.signal
        const start = performance.now()
        let elapsed: number
        do { elapsed = performance.now() - start } while (elapsed < 20)
        if (outcome === 'throws') throw new Error('late error')
        return 'late result'
      })
      await processing
      expect(signal?.reason).toMatchObject({ code: 'JOB_TIMEOUT' })
      expect(nack.mock.calls).toEqual([[id, {
        requeue: true, delay: 0, reason: expect.stringMatching(/timeout.*5ms/), completionToken: `token-${id}`,
      }]])
      expect(outcomes).toEqual(['job:failed'])
    })

    it('completes when a microtask blocks after an on-time handler result', async () => {
      vi.useRealTimers()
      const { processing } = await run({ timeout: 30 }, async () => {
        queueMicrotask(() => {
          queueMicrotask(() => {
            const start = performance.now()
            let elapsed: number
            do { elapsed = performance.now() - start } while (elapsed < 50)
          })
        })
        return 'on time'
      })
      await processing
      expect(outcomes).toEqual(['job:completed'])
      expect(nack).not.toHaveBeenCalled()
    })

    it('gets 30 seconds by default', async () => {
      const { id, processing } = await run({ maxRetries: 0 }, () => new Promise(() => {}))
      await vi.advanceTimersByTimeAsync(29_999)
      expect(nack).not.toHaveBeenCalled()
      await vi.advanceTimersByTimeAsync(1)
      await processing
      expect(nack.mock.calls).toEqual([[id, {
        requeue: false, deadLetter: true, reason: expect.stringMatching(/timeout.*30000ms/), completionToken: `token-${id}`,
      }]])
      expect(vi.getTimerCount()).toBe(0)
    })

    it('may run for as long as it takes with timeout: 0', async () => {
      const finish = gate()
      const { processing } = await run({ timeout: 0 }, () => finish.opened)
      expect(vi.getTimerCount()).toBe(0)
      await vi.advanceTimersByTimeAsync(10 * minutes)
      expect(outcomes).toEqual([])
      finish.open()
      await processing
      expect(outcomes).toEqual(['job:completed'])
    })

    it('waits for the full limit when it exceeds a single timer interval', async () => {
      const maxTimer = 2 ** 31 - 1
      const timeout = maxTimer + 20
      const { processing } = await run({ timeout, maxRetries: 0 }, () => new Promise(() => {}))
      await vi.advanceTimersByTimeAsync(maxTimer)
      const outcomesAtFirstTimer = [...outcomes]
      await vi.advanceTimersByTimeAsync(19)
      const outcomesBeforeDeadline = [...outcomes]
      await vi.advanceTimersByTimeAsync(1)
      await processing

      expect(outcomesAtFirstTimer).toEqual([])
      expect(outcomesBeforeDeadline).toEqual([])
      expect(outcomes).toEqual(['job:failed'])
      expect(nack).toHaveBeenCalledOnce()
      expect(vi.getTimerCount()).toBe(0)
    })

    it('is not charged for the middleware before it', async () => {
      const middleware = gate()
      q.pipeline('process', async (_ctx, next) => { await middleware.opened; await next() })
      const handled = gate()
      q.handle('work', async () => { handled.open() })
      await q.enqueue('work', {}, { timeout: 50 })
      const processing = q.processNext('work')
      await vi.advanceTimersByTimeAsync(minutes)
      middleware.open()
      await handled.opened
      await processing
      expect(outcomes).toEqual(['job:completed'])
    })

    for (const [how, settle] of [['returns', async () => {}], ['throws', async () => { throw new Error('boom') }]] as const) {
      it(`leaves no timer behind when it ${how}`, async () => {
        const finish = gate()
        const { processing } = await run({ maxRetries: 0 }, () => finish.opened.then(settle))
        expect(vi.getTimerCount()).toBe(1)
        finish.open()
        await processing
        expect(vi.getTimerCount()).toBe(0)
      })
    }

    it('leaves no timer behind when shutdown gives up on it', async () => {
      const { processing } = await run({}, () => new Promise(() => {}))
      expect(vi.getTimerCount()).toBe(1)
      const stopping = q.stop({ timeout: 0 })
      await vi.advanceTimersByTimeAsync(0)
      await stopping
      expect(outcomes).toEqual(['job:requeued'])
      expect(vi.getTimerCount()).toBe(0)
      void processing
    })

    it('stops when it honours the signal, and the timeout stays the reason', async () => {
      // This one rejects from its listener, in the same moment as the timeout
      const { id, processing } = await run({ timeout: 50, maxRetries: 0 }, ctx => new Promise((_, reject) => {
        ctx.signal.addEventListener('abort', () => { reject(new Error('stopped')) })
      }))
      const stopped = vi.fn()
      q.handle('work', ctx => delay(10 * minutes, undefined, { signal: ctx.signal }).catch(stopped))
      await vi.advanceTimersByTimeAsync(50)
      await processing
      const next = await q.enqueue('work', {}, { timeout: 50, maxRetries: 0 })
      const second = q.processNext('work')
      await vi.advanceTimersByTimeAsync(50)
      await second
      expect(stopped).toHaveBeenCalledOnce()
      expect(nack.mock.calls.map(([job, opts]) => [job, opts!.reason])).toEqual(
        [id, next].map(job => [job, expect.stringMatching(/timeout.*50ms/)]))
    })

    it('fails its job even if its abort listener stops the queue', async () => {
      let stopping: Promise<unknown> | undefined
      const { processing } = await run({ timeout: 50, maxRetries: 0 }, ctx => {
        ctx.signal.addEventListener('abort', () => { stopping = q.stop({ timeout: 0 }) })
        return new Promise(() => {})
      })
      await vi.advanceTimersByTimeAsync(50)
      await processing
      await stopping
      expect(outcomes).toEqual(['job:failed'])
      expect(nack).toHaveBeenCalledOnce()
    })
  })

  describe('a worker whose fetch fails', () => {
    const down = new Error('NOPERM this user has no permissions')
    let failures: ExyronEvent[]
    let ran: ReturnType<typeof gate>

    beforeEach(() => {
      failures = []
      ran = gate()
      q.events.on('queue:fetch-error', event => { failures.push(event) })
      q.handle('work', async () => { ran.open() })
    })

    for (const mode of ['polling', 'blocking'] as const) {
      it(`says why, pauses, and carries on once the storage answers (${mode})`, async () => {
        const dequeue = backend.dequeue
        let broken = true
        const load = vi.fn(async (queue: string, count: number) => {
          if (broken) throw down
          return dequeue(queue, count)
        })
        if (mode === 'polling') {
          backend.dequeue = load
        } else {
          backend.supportsBlocking = true
          backend.batchDequeue = async () => []
          backend.blockingDequeue = async queue => {
            const jobs = await load(queue, 1)
            if (jobs.length === 0) await sleep(5)
            return jobs
          }
        }
        await q.enqueue('work', {})
        q.startWorker('work', { pollInterval: 5 })

        await until(() => failures.length === 1, 'the failure is reported')
        expect(failures[0]).toMatchObject({ type: 'queue:fetch-error', source: 'worker', data: { queue: 'work', error: down } })
        await sleep(300)
        expect(load).toHaveBeenCalledTimes(1)
        await until(() => failures.length === 2, 'the next attempt is reported')

        broken = false
        await ran.opened
        expect(failures).toHaveLength(2)
      })
    }

    it('starts the job it already has when only the grab for more fails', async () => {
      const dequeue = backend.dequeue
      let blocked = false
      backend.supportsBlocking = true
      backend.batchDequeue = async () => { if (blocked) throw down; return [] }
      backend.blockingDequeue = async queue => { blocked = true; return dequeue(queue, 1) }
      await q.enqueue('work', {})
      const before = Date.now()
      q.startWorker('work')
      await ran.opened
      expect(Date.now() - before).toBeLessThan(500)
      expect(failures[0]!.data).toEqual({ queue: 'work', error: down })
    })

    it('tells once for each outage that due jobs cannot be promoted, and goes on fetching', async () => {
      const poll = vi.spyOn(backend, 'pollScheduled').mockRejectedValue(down)
      const { dequeue } = backend
      const fetch = vi.spyOn(backend, 'dequeue').mockImplementation(async (queue, count) => {
        vi.setSystemTime(Date.now() + 1001) // each round looks for due jobs
        return dequeue(queue, count)
      })
      vi.useFakeTimers({ toFake: ['Date'] })
      try {
        q.startWorker('work', { pollInterval: 5 })
        await vi.waitFor(() => expect(poll.mock.calls.length).toBeGreaterThan(3))
        expect(failures.map(({ data }) => data)).toEqual([{ queue: 'work', task: 'promote', error: down }])
        poll.mockResolvedValueOnce([])
        await vi.waitFor(() => expect(failures).toHaveLength(2))
        expect(fetch).toHaveBeenCalled()
      } finally {
        vi.useRealTimers()
      }
    })

    it('tells once for each outage that the jobs of dead processes cannot be recovered', async () => {
      vi.useFakeTimers()
      try {
        const recover = backend.recoverStaleJobs = vi.fn<NonNullable<BackendAdapter['recoverStaleJobs']>>().mockRejectedValue(down)
        q.startWorker('work')
        await vi.advanceTimersByTimeAsync(90_000)
        expect(recover).toHaveBeenCalledTimes(3)
        expect(failures.map(({ data }) => data)).toEqual([{ queue: 'work', task: 'recover', error: down }])
        recover.mockResolvedValueOnce([])
        await vi.advanceTimersByTimeAsync(90_000)
        expect(failures).toHaveLength(2)
      } finally {
        vi.useRealTimers()
      }
    })

    it('reports a failed pause check once per outage', async () => {
      vi.useFakeTimers()
      try {
        const readPause = backend.isQueuePaused = vi.fn<NonNullable<BackendAdapter['isQueuePaused']>>().mockRejectedValue(down)
        q.startWorker('work', { pauseCheckInterval: 100 })
        await vi.advanceTimersByTimeAsync(300)
        expect(readPause.mock.calls.length).toBeGreaterThan(1)
        expect(failures.map(({ data }) => data)).toEqual([{ queue: 'work', task: 'pause', error: down }])

        readPause.mockResolvedValueOnce(false)
        await vi.advanceTimersByTimeAsync(300)
        expect(failures.map(({ data }) => data)).toEqual(Array(2).fill({ queue: 'work', task: 'pause', error: down }))
      } finally {
        vi.useRealTimers()
      }
    })

    it('does not report a fetch that its own shutdown cut off', async () => {
      const fetching = gate()
      const cut = gate()
      backend.dequeue = async () => { fetching.open(); await cut.opened; throw down }
      q.startWorker('work', { pollInterval: 5 })
      await fetching.opened
      const stopping = q.stop()
      cut.open()
      await stopping
      expect(failures).toEqual([])
    })
  })
})
