import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Modulq } from '../src/index.js'
import type { BackendAdapter, Job, JobContext, Kernel, ModulqPlugin, StopResult } from '../src/index.js'
import { gate } from './support/lifecycle-suite.js'

/** In-memory adapter with only the required methods, as a third-party one may have. */
function minimalBackend() {
  const jobs = new Map<string, Job>()
  const backend: BackendAdapter = {
    name: 'minimal',
    type: 'minimal',
    connect: async () => {},
    disconnect: vi.fn(async () => {}),
    healthCheck: async () => true,
    enqueue: async job => { jobs.set(job.id, job); return job.id },
    enqueueBulk: async list => { for (const job of list) jobs.set(job.id, job); return list.map(j => j.id) },
    dequeue: async (queue, count) =>
      [...jobs.values()].filter(j => j.queue === queue && j.status === 'pending').slice(0, count).map(j => {
        j.status = 'active'
        return { ...j, completionToken: `token-${j.id}` }
      }),
    ack: async id => { jobs.get(id)!.status = 'completed'; return { alreadyCompleted: false } },
    nack: async (id, opts) => {
      const job = jobs.get(id)!
      if (opts?.requeue === false) job.status = 'dead'
      else { job.status = 'pending'; job.attempt++ }
    },
    getJob: async id => jobs.get(id) ?? null,
    listJobs: async () => ({ data: [...jobs.values()], total: jobs.size, limit: 50, offset: 0, hasMore: false }),
    scheduleAt: async job => job.id,
    pollScheduled: async () => [],
    acquireLock: async () => true,
    releaseLock: async () => {},
    atomic: async ops => {
      for (const op of ops) {
        if (op.type === 'update') Object.assign(jobs.get(op.jobId)!, op.updates)
        if (op.type === 'nack') await backend.nack(op.jobId, op.opts)
      }
    },
  }
  return { backend, jobs }
}

function plugin(backend: BackendAdapter): ModulqPlugin {
  return {
    name: 'minimal-backend',
    version: '1.0.0',
    provides: 'backend',
    init: kernel => kernel.expose('backend', backend as unknown as Record<string, unknown>),
  }
}

function enableOwnedReturns(backend: BackendAdapter): void {
  backend.returnJobs = async (claims, opts) => {
    const returned: string[] = []
    for (const claim of claims) {
      const job = await backend.getJob(claim.id)
      if (job?.status !== 'active' || claim.completionToken !== `token-${job.id}`) continue
      if (!opts?.countAttempt) job.attempt--
      await backend.nack(claim.id, { requeue: true })
      returned.push(claim.id)
    }
    return returned
  }
}

const listeners = () => [...process.listeners('SIGTERM'), ...process.listeners('SIGINT')]

describe('shutdown with a minimal adapter', () => {
  let q: Modulq
  let backend: BackendAdapter
  let jobs: Map<string, Job>

  beforeEach(async () => {
    ({ backend, jobs } = minimalBackend())
    q = new Modulq()
    q.use(plugin(backend))
    await q.start()
  })

  afterEach(async () => {
    vi.useRealTimers()
    await q.stop({ timeout: 0 })
  })

  /** Start a job whose handler never settles. */
  async function hang(): Promise<string> {
    const started = gate()
    q.handle('hang', () => { started.open(); return new Promise(() => {}) })
    const id = await q.enqueue('hang', {})
    q.startWorker('hang', { pollInterval: 5 })
    await started.opened
    return id
  }

  it('returns a timed-out job through nack', async () => {
    const id = await hang()
    expect(await q.stop({ timeout: 0 })).toMatchObject({ returned: 1, timedOut: 1, stranded: 0 })
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 2 })
  })

  it('returns an unstarted job through atomic without using up an attempt', async () => {
    const dequeue = backend.dequeue
    const fetched = gate()
    const deliver = gate()
    backend.dequeue = async (...args) => {
      const result = await dequeue(...args)
      if (result.length > 0) { fetched.open(); await deliver.opened }
      return result
    }
    const id = await q.enqueue('work', {})
    q.startWorker('work', { pollInterval: 5 })
    await fetched.opened
    const stopping = q.stop()
    deliver.open()
    expect(await stopping).toMatchObject({ returned: 1, timedOut: 0, stranded: 0 })
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 1 })
  })

  it('expires the handler deadline while another inline fetch is pending', async () => {
    const started = gate<JobContext>()
    const finish = gate()
    const fetching = gate()
    const deliver = gate()
    const dequeue = backend.dequeue
    backend.dequeue = async (queue, count) => {
      if (queue === 'other') { fetching.open(); await deliver.opened }
      return dequeue(queue, count)
    }
    q.handle('work', async ctx => { started.open(ctx); await finish.opened })
    const id = await q.enqueue('work', {})
    const processing = q.processNext('work')
    const ctx = await started.opened
    const fetchingOther = q.processNext('other')
    await fetching.opened
    const stopping = q.stop({ timeout: 0 })
    try {
      await Promise.resolve()
      expect(ctx.signal.aborted).toBe(true)
    } finally {
      finish.open()
      deliver.open()
      await Promise.all([processing, fetchingOther])
    }
    expect(await stopping).toMatchObject({ finished: 0, returned: 1, timedOut: 1 })
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 2 })
  })

  it.each(['worker', 'inline'])('returns a %s job waiting in middleware without starting it', async mode => {
    const entered = gate()
    const resume = gate()
    const exited = gate()
    q.pipeline('process', async (_ctx, next) => {
      entered.open()
      await resume.opened
      await next()
      exited.open()
    })
    const handler = vi.fn(async () => {})
    q.handle('work', handler)
    const id = await q.enqueue('work', {})
    const processing = mode === 'inline' ? q.processNext('work') : undefined
    if (mode === 'worker') q.startWorker('work')
    await entered.opened

    try {
      expect(await q.stop({ timeout: 0 })).toMatchObject({ finished: 0, returned: 1, timedOut: 0 })
      expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 1 })
    } finally {
      resume.open()
      await exited.opened
      await new Promise<void>(resolve => setImmediate(resolve))
    }
    if (processing) expect(await processing).toBe(false)
    expect(handler).not.toHaveBeenCalled()
  })

  it('returns a delayed claim from before stop even after restarting', async () => {
    vi.useFakeTimers()
    const fetched = gate()
    const deliver = gate()
    const dequeue = backend.dequeue
    backend.dequeue = async (...args) => {
      const list = await dequeue(...args)
      fetched.open()
      await deliver.opened
      return list
    }
    const handler = vi.fn(async () => {})
    q.handle('work', handler)
    const id = await q.enqueue('work', {})
    const processing = q.processNext('work')
    await fetched.opened
    const stopping = q.stop({ timeout: 0 })
    await vi.advanceTimersByTimeAsync(5000)
    expect((await stopping).errors).toHaveLength(1)

    await q.start()
    deliver.open()
    expect(await processing).toBe(false)
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 1 })
    expect(handler).not.toHaveBeenCalled()
    expect(await q.processNext('work')).toBe(true)
  })

  it.each([true, false])('stops after an in-flight startup within its grace period (startup settles: %s)', async settles => {
    vi.useFakeTimers()
    const other = new Modulq()
    const { backend: storage } = minimalBackend()
    const entered = gate()
    const connected = gate()
    storage.connect = async () => { entered.open(); await connected.opened }
    const pluginStarted = vi.fn()
    other.use({ ...plugin(storage), start: pluginStarted })

    const starting = other.start()
    const stopping = other.stop({ timeout: 0 })
    await entered.opened
    await vi.advanceTimersByTimeAsync(0)
    expect(storage.disconnect).not.toHaveBeenCalled()
    if (settles) connected.open()
    else await vi.advanceTimersByTimeAsync(5000)

    expect((await stopping).errors).toHaveLength(settles ? 0 : 1)
    expect(storage.disconnect).toHaveBeenCalledOnce()
    connected.open()
    await starting
    expect(pluginStarted).toHaveBeenCalledTimes(settles ? 1 : 0)
    expect(other.isRunning).toBe(false)
  })

  it('emits storage errors with job details outside a drain', async () => {
    const failed = gate<unknown>()
    const error = new Error('storage unavailable')
    backend.ack = async () => { throw error }
    q.events.on('job:storage-error', event => failed.open(event.data))
    q.handle('work', async () => {})
    const id = await q.enqueue('work', {})
    q.startWorker('work')
    expect(await failed.opened).toEqual({ jobId: id, queue: 'work', error })
    expect((await q.stop()).errors).toEqual([])
  })

  function enablePause() {
    const paused = new Set<string>()
    const dequeue = backend.dequeue
    backend.dequeue = async (queue, count) => paused.has(queue) ? [] : dequeue(queue, count)
    backend.pauseQueue = async queue => { const changed = !paused.has(queue); paused.add(queue); return changed }
    backend.resumeQueue = async queue => paused.delete(queue)
    backend.isQueuePaused = async queue => paused.has(queue)
  }

  it.each(['inline', 'batch', 'ackAndFetch'])('waits for an in-flight %s claim and returns its job during pause', async mode => {
    enablePause()
    const fetched = gate()
    const deliver = gate()
    const paused = gate()
    const dequeue = backend.dequeue
    const delayed = async (queue: string, count: number) => {
      const list = await dequeue(queue, count)
      if (list.length) { fetched.open(); await deliver.opened }
      return list
    }
    const handler = vi.fn(async () => {})
    q.handle('work', handler)
    if (mode === 'inline') backend.dequeue = delayed
    if (mode === 'batch') {
      backend.supportsBlocking = true
      backend.blockingDequeue = async () => []
      backend.batchDequeue = delayed
    }
    if (mode === 'ackAndFetch') {
      backend.ackAndFetch = async (jobId, token) => {
        const ackResult = await backend.ack(jobId, token)
        const [nextJob] = await delayed('work', 1)
        return { ackResult, nextJob: nextJob ?? null }
      }
      await q.enqueue('work', { first: true })
    }
    const id = await q.enqueue('work', {})
    const processing = mode === 'inline' ? q.processNext('work') : undefined
    if (mode !== 'inline') q.startWorker('work', { batchSize: 1 })
    await fetched.opened

    q.events.on('queue:paused', () => paused.open())
    let completed = false
    const pausing = q.pause('work').then(() => { completed = true })
    try {
      await paused.opened
      await new Promise<void>(resolve => setImmediate(resolve))
      expect(completed).toBe(false)
      expect(jobs.get(id)?.status).toBe('active')
    } finally {
      deliver.open()
      await pausing
    }
    if (processing) expect(await processing).toBe(false)
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 1 })
    expect(handler).toHaveBeenCalledTimes(mode === 'ackAndFetch' ? 1 : 0)
  })

  it('pauses without waiting for a blocking fetch that holds no job', async () => {
    enablePause()
    const waiting = gate()
    const release = gate()
    backend.supportsBlocking = true
    backend.blockingDequeue = async () => { waiting.open(); await release.opened; return [] }
    q.startWorker('work')
    await waiting.opened
    try {
      await q.pause('work')
      expect(await q.isPaused('work')).toBe(true)
    } finally {
      release.open()
    }
  })

  it('rejects pause if a fetched job could not be returned and retries while paused', async () => {
    vi.useFakeTimers()
    enablePause()
    const fetched = gate()
    const deliver = gate()
    const dequeue = backend.dequeue
    enableOwnedReturns(backend)
    const returned = vi.fn(backend.returnJobs!).mockRejectedValueOnce(new Error('temporary storage failure'))
    backend.returnJobs = returned
    backend.dequeue = async (...args) => {
      const list = await dequeue(...args)
      fetched.open()
      await deliver.opened
      return list
    }
    const id = await q.enqueue('work', {})
    q.startWorker('work')
    await fetched.opened
    const pausing = q.pause('work')
    deliver.open()
    await expect(pausing).rejects.toMatchObject({
      code: 'PAUSE_RETURN_FAILED',
      message: expect.stringMatching(/is paused.*will be retried/),
    })
    expect(await q.isPaused('work')).toBe(true)
    expect(jobs.get(id)?.status).toBe('active')

    await vi.advanceTimersByTimeAsync(1000)
    expect(returned).toHaveBeenCalledTimes(2)
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 1 })
  })

  it.each([true, false])('gates new worker, inline and remote fetches while storing a pause (succeeds: %s)', async succeeds => {
    enablePause()
    const save = backend.pauseQueue!
    const storing = gate()
    const release = gate()
    const fetch = vi.fn(backend.dequeue)
    backend.dequeue = fetch
    backend.pauseQueue = async queue => {
      storing.open()
      await release.opened
      if (!succeeds) throw new Error('pause write failed')
      return save(queue)
    }
    let kernel!: Kernel
    q.use({ name: 'remote', version: '1.0.0', init: value => { kernel = value } })
    const finished = gate()
    const handler = vi.fn(async () => { finished.open() })
    q.handle('work', handler)
    await q.enqueue('work', {})

    const pausing = q.pause('work')
    await storing.opened
    q.startWorker('work')
    try {
      expect(await q.processNext('work')).toBe(false)
      expect(await kernel.fetchJobs!('work', 1)).toEqual([])
      expect(fetch).not.toHaveBeenCalled()
      expect(handler).not.toHaveBeenCalled()
    } finally {
      release.open()
      if (succeeds) await pausing
      else await expect(pausing).rejects.toThrow('pause write failed')
    }

    if (succeeds) {
      expect(await q.isPaused('work')).toBe(true)
      await q.resume('work')
    }
    await finished.opened
    expect(handler).toHaveBeenCalledOnce()
  })

  it('returns a blocking claim even when its queue has resumed', async () => {
    enablePause()
    const waiting = gate()
    const deliver = gate()
    const drain = gate()
    backend.supportsBlocking = true
    backend.blockingDequeue = vi.fn<NonNullable<BackendAdapter['blockingDequeue']>>(async () => {
      await drain.opened
      return []
    }).mockImplementationOnce(async queue => {
      const claims = await backend.dequeue(queue, 1)
      waiting.open()
      await deliver.opened
      return claims
    })
    const id = await q.enqueue('work', {})
    const handler = vi.fn(async () => {})
    q.handle('work', handler)
    const returned = gate()
    const atomic = backend.atomic
    backend.atomic = async ops => { await atomic(ops); returned.open() }
    q.startWorker('work')
    await waiting.opened

    try {
      await q.pause('work')
      await q.resume('work')
    } finally {
      deliver.open()
    }
    try {
      await returned.opened
      expect(handler).not.toHaveBeenCalled()
      expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 1 })
    } finally {
      drain.open()
    }
  })

  it('checks the batch path for priority work when a blocking read returns empty', async () => {
    const blocking = gate()
    const release = gate()
    const started = gate()
    const secondBlock = gate()
    const drain = gate()
    backend.supportsBlocking = true
    backend.batchDequeue = backend.dequeue
    backend.blockingDequeue = vi.fn(async () => {
      secondBlock.open()
      await drain.opened
      return []
    }).mockImplementationOnce(async () => {
      blocking.open()
      await release.opened
      return []
    })
    q.handle('work', async () => { started.open() })
    q.startWorker('work', { batchSize: 1 })
    await blocking.opened
    try {
      await q.enqueue('work', {}, { priority: 5 })
      release.open()
      expect(await Promise.race([
        started.opened.then(() => 'started'),
        secondBlock.opened.then(() => 'blocked'),
      ])).toBe('started')
    } finally {
      drain.open()
    }
  })

  it('lets middleware await a reentrant resume after pause returns its job', async () => {
    enablePause()
    const entered = gate()
    const storing = gate()
    const persist = gate()
    const save = backend.pauseQueue!
    backend.pauseQueue = async queue => {
      storing.open()
      await persist.opened
      return save(queue)
    }
    const resume = vi.fn(backend.resumeQueue!)
    backend.resumeQueue = resume
    const handler = vi.fn(async () => {})
    q.handle('work', handler)
    q.pipeline('process', async (ctx, next) => {
      const resumed = new Promise<void>((resolve, reject) => {
        ctx.signal.addEventListener('abort', () => { void q.resume('work').then(resolve, reject) }, { once: true })
      })
      entered.open()
      await resumed
      await next()
    })
    const id = await q.enqueue('work', {})
    const processing = q.processNext('work')
    await entered.opened

    const pausing = q.pause('work')
    await storing.opened
    try {
      expect(resume).not.toHaveBeenCalled()
    } finally {
      persist.open()
      await pausing
      expect(await processing).toBe(false)
    }
    expect(await q.isPaused('work')).toBe(false)
    expect(handler).not.toHaveBeenCalled()
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 1 })
  })

  it('shares a pause poll so overlapping callers can observe an external resume', async () => {
    enablePause()
    q.handle('work', async () => {})
    await q.pause('work')
    await backend.resumeQueue!('work')
    const id = await q.enqueue('work', {})
    const entered = gate()
    const deliver = gate()
    const read = vi.fn(async () => {
      entered.open()
      await deliver.opened
      return false
    })
    backend.isQueuePaused = read

    const first = q.processNext('work')
    await entered.opened
    const second = q.processNext('work')
    deliver.open()
    expect((await Promise.all([first, second])).sort()).toEqual([false, true])
    expect(read).toHaveBeenCalledOnce()
    expect(jobs.get(id)?.status).toBe('completed')
  })

  it('discards a shared pause poll when a local pause is stored', async () => {
    enablePause()
    await q.pause('work')
    await backend.resumeQueue!('work')
    const entered = gate()
    const deliver = gate()
    backend.isQueuePaused = async () => {
      entered.open()
      await deliver.opened
      return false
    }
    const dequeue = vi.fn(backend.dequeue)
    backend.dequeue = dequeue

    const processing = q.processNext('work')
    await entered.opened
    await q.pause('work')
    deliver.open()
    expect(await processing).toBe(false)
    expect(dequeue).not.toHaveBeenCalled()
  })

  it('refuses to pause instead of pausing only this process', async () => {
    for (const call of [q.pause('work'), q.resume('work'), q.isPaused('work')]) {
      await expect(call).rejects.toMatchObject({ code: 'PAUSE_UNSUPPORTED', message: expect.stringContaining('"minimal"') })
    }
    q.handle('work', async () => {})
    await q.enqueue('work', {})
    expect(await q.processNext('work')).toBe(true)
  })

  it('waits 25 seconds by default', async () => {
    await hang()
    vi.useFakeTimers()
    let result: unknown
    void q.stop().then(r => { result = r })
    await vi.advanceTimersByTimeAsync(24_900)
    expect(result).toBeUndefined()
    await vi.advanceTimersByTimeAsync(200)
    expect(result).toMatchObject({ timedOut: 1, returned: 1 })
  })

  it.each([
    ['stopWorkers', Infinity, 'stop', 300],
    ['stop', Infinity, 'stop', 300],
    ['stopWorkers', 4000, 'stop', 300],
    ['stop', Infinity, 'stopWorkers', 300],
    ['stopWorkers', Infinity, 'stopWorkers', 300],
    ['stopWorkers', 400, 'stop', 350],
  ] as const)('%s(%s) and %s(%s) use the earliest deadline', async (firstCall, firstLimit, secondCall, secondLimit) => {
    const stoppedPlugin = vi.fn()
    await q.stop()
    q.use({ name: 'observer', version: '1.0.0', init: () => {}, stop: stoppedPlugin })
    await q.start()
    vi.mocked(backend.disconnect).mockClear()
    const started = gate()
    const startedInline = gate()
    const finish = gate()
    q.handle('worker', async () => { started.open(); await finish.opened })
    q.handle('inline', async () => { startedInline.open(); await finish.opened })
    const workerId = await q.enqueue('worker', {})
    q.startWorker('worker')
    await started.opened
    const full = firstCall === 'stop' || secondCall === 'stop'
    let inlineId: string | undefined
    if (full) {
      inlineId = await q.enqueue('inline', {})
      void q.processNext('inline')
      await startedInline.opened
    }

    vi.useFakeTimers()
    let first: StopResult | undefined
    let second: StopResult | undefined
    void q[firstCall]({ timeout: firstLimit }).then(result => { first = result })
    try {
      const elapsed = 100
      await vi.advanceTimersByTimeAsync(elapsed)
      void q[secondCall]({ timeout: secondLimit }).then(result => { second = result })
      const remaining = Math.min(firstLimit - elapsed, secondLimit)
      await vi.advanceTimersByTimeAsync(remaining - 1)
      expect(first).toBeUndefined()
      expect(second).toBeUndefined()
      expect(jobs.get(workerId)?.status).toBe('active')

      await vi.advanceTimersByTimeAsync(1)
      const counts = (call: 'stop' | 'stopWorkers') => {
        const count = call === 'stop' ? 2 : 1
        return { finished: 0, timedOut: count, returned: count, stranded: 0 }
      }
      expect(first).toMatchObject(counts(firstCall))
      expect(second).toMatchObject(counts(secondCall))
      if (firstCall === 'stop' && secondCall === 'stop') expect(first).toBe(second)
      expect(jobs.get(workerId)).toMatchObject({ status: 'pending', attempt: 2 })
      if (inlineId) expect(jobs.get(inlineId)).toMatchObject({ status: 'pending', attempt: 2 })
      expect(stoppedPlugin).toHaveBeenCalledTimes(full ? 1 : 0)
      expect(backend.disconnect).toHaveBeenCalledTimes(full ? 1 : 0)
    } finally {
      finish.open()
    }
  })

  it('resolves within a bound when the storage never answers, even with no time limit', async () => {
    const started = gate()
    const finish = gate()
    q.handle('work', async () => { started.open(); await finish.opened })
    await q.enqueue('work', {})
    q.startWorker('work', { pollInterval: 5 })
    await started.opened

    vi.useFakeTimers()
    const never = () => new Promise<never>(() => {})
    Object.assign(backend, { ack: never, nack: never, atomic: never, dequeue: never, pollScheduled: never, disconnect: never })
    let result: any
    void q.stop({ timeout: Infinity }).then(r => { result = r })
    finish.open()
    await vi.advanceTimersByTimeAsync(11_000)
    expect(result).toMatchObject({ finished: 0, returned: 0, timedOut: 0, stranded: 1 })
    expect(result.errors.every((e: any) => e.code === 'STORAGE_TIMEOUT')).toBe(true)
  })

  it('keeps retrying a failed return after its worker is gone', async () => {
    enableOwnedReturns(backend)
    vi.useFakeTimers()
    const started = gate()
    q.handle('work', () => { started.open(); return new Promise(() => {}) })
    const id = await q.enqueue('work', {})
    q.startWorker('work')
    await started.opened
    const nack = backend.nack
    backend.nack = async () => { throw new Error('storage down') }
    expect(await q.stopWorkers({ timeout: 0 })).toMatchObject({ timedOut: 1, returned: 0, stranded: 1 })
    await vi.advanceTimersByTimeAsync(3000)
    expect(jobs.get(id)?.status).toBe('active')

    backend.nack = nack
    await vi.advanceTimersByTimeAsync(1000)
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 2 })
  })

  it('tries a failed return once more when stopping, and says so', async () => {
    enableOwnedReturns(backend)
    const started = gate()
    q.handle('work', () => { started.open(); return new Promise(() => {}) })
    const id = await q.enqueue('work', {})
    q.startWorker('work')
    await started.opened
    const nack = backend.nack
    backend.nack = async () => { throw new Error('storage down') }
    await q.stopWorkers({ timeout: 0 })
    backend.nack = nack
    expect(await q.stop()).toMatchObject({ timedOut: 0, returned: 1, stranded: 0, errors: [] })
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 2 })
  })

  it('retries a failed return from the current drain before stopping plugins', async () => {
    enableOwnedReturns(backend)
    const returned = vi.fn(backend.returnJobs!).mockRejectedValueOnce(new Error('temporary failure'))
    backend.returnJobs = returned
    await q.stop()
    let id: string
    const statusAtStop = vi.fn(() => jobs.get(id)?.status)
    q.use({ name: 'observer', version: '1.0.0', init: () => {}, stop: () => { statusAtStop() } })
    await q.start()
    id = await hang()

    expect(await q.stop({ timeout: 0 })).toMatchObject({ timedOut: 1, returned: 1, stranded: 0 })
    expect(returned).toHaveBeenCalledTimes(2)
    expect(statusAtStop).toHaveReturnedWith('pending')
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 2 })
  })

  it('preserves each queue’s successful returns and retries only its eligible failures', async () => {
    enableOwnedReturns(backend)
    const returnOwned = backend.returnJobs!
    const transient = new Error('temporary failure')
    const timeout = new Error('connection timed out')
    const attempts = new Map<string, number>()
    backend.returnJobs = async (claims, opts) => {
      const returned: string[] = []
      for (const queue of new Set(claims.map(job => job.queue))) {
        const attempt = (attempts.get(queue) ?? 0) + 1
        attempts.set(queue, attempt)
        if (queue === 'retry' && attempt === 1) throw transient
        if (queue === 'timeout') throw timeout
        returned.push(...await returnOwned(claims.filter(job => job.queue === queue), opts))
      }
      return returned
    }
    const ids: string[] = []
    for (const queue of ['ready', 'retry', 'timeout']) {
      const started = gate()
      q.handle(queue, () => { started.open(); return new Promise(() => {}) })
      ids.push(await q.enqueue(queue, {}))
      void q.processNext(queue)
      await started.opened
    }

    expect(await q.stop({ timeout: 0 })).toMatchObject({
      timedOut: 3, returned: 2, stranded: 1, errors: expect.arrayContaining([transient, timeout]),
    })
    expect(ids.map(id => jobs.get(id)?.status)).toEqual(['pending', 'pending', 'active'])
    expect(Object.fromEntries(attempts)).toEqual({ ready: 1, retry: 2, timeout: 1 })
  })

  it('leaves a failed fallback return stranded without retrying nack', async () => {
    vi.useFakeTimers()
    const id = await hang()
    const nack = vi.fn(backend.nack).mockRejectedValueOnce(new Error('failed to return'))
    backend.nack = nack
    expect(await q.stopWorkers({ timeout: 0 })).toMatchObject({ stranded: 1 })
    await vi.advanceTimersByTimeAsync(1000)
    expect(await q.stop()).toMatchObject({ returned: 0, stranded: 1 })
    expect(nack).toHaveBeenCalledOnce()
    expect(jobs.get(id)?.status).toBe('active')
  })

  it('leaves an ownership-checked return stranded after a timeout', async () => {
    vi.useFakeTimers()
    const id = await hang()
    enableOwnedReturns(backend)
    const returned = vi.fn(backend.returnJobs!).mockImplementationOnce(() => new Promise(() => {}))
    backend.returnJobs = returned
    const stoppingWorkers = q.stopWorkers({ timeout: 0 })
    await vi.advanceTimersByTimeAsync(6000)
    expect(await stoppingWorkers).toMatchObject({ returned: 0, stranded: 1 })
    expect(await q.stop()).toMatchObject({ returned: 0, stranded: 1 })
    expect(returned).toHaveBeenCalledOnce()
    expect(jobs.get(id)?.status).toBe('active')
  })

  it('shares the active worker drain with an abort listener that stops workers', async () => {
    const started = gate()
    const returning = gate()
    const release = gate()
    const nack = backend.nack
    backend.nack = async (...args) => {
      returning.open()
      await release.opened
      await nack(...args)
    }
    let reentered: Promise<unknown> | undefined
    q.handle('work', ctx => {
      ctx.signal.addEventListener('abort', () => { reentered = q.stopWorkers({ timeout: 0 }) })
      started.open()
      return new Promise(() => {})
    })
    const id = await q.enqueue('work', {})
    q.startWorker('work')
    await started.opened

    const stopping = q.stopWorkers({ timeout: 0 })
    await returning.opened
    try {
      await new Promise<void>(resolve => setImmediate(resolve))
      expect(() => q.startWorker('work')).toThrow('WORKER_EXISTS')
    } finally {
      release.open()
      await stopping
    }
    expect(await reentered).toEqual(await stopping)
    expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 2 })
  })

  for (const mode of ['a worker', 'processNext'] as const) {
    const run = (queue: string) => mode === 'a worker'
      ? new Promise<void>(resolve => {
          for (const event of ['job:retry', 'job:completed', 'job:requeued']) q.events.on(event, () => resolve())
          q.startWorker(queue, { pollInterval: 5 })
        })
      : q.processNext(queue)

    it(`does not run a job that a job:started listener returned, with ${mode}`, async () => {
      const handler = vi.fn(async () => {})
      const returned = gate()
      q.handle('work', handler)
      q.events.on('job:started', () => { void q.stop({ timeout: 0 }).then(returned.open) })
      const id = await q.enqueue('work', {})
      void run('work')
      await returned.opened
      expect(handler).not.toHaveBeenCalled()
      expect(jobs.get(id)).toMatchObject({ status: 'pending', attempt: 1 })
    })

    it(`announces a job before its middleware, with ${mode}`, async () => {
      const seen: string[] = []
      q.events.on('job:started', () => { seen.push('job:started') })
      q.pipeline('process', async () => { seen.push('middleware'); throw new Error('rejected') })
      q.handle('work', async () => { seen.push('handler') })
      await q.enqueue('work', {}, { maxRetries: 3 })
      await run('work')
      await q.stopWorkers({ timeout: 0 })
      expect(seen.slice(0, 2)).toEqual(['job:started', 'middleware'])
      expect(seen).not.toContain('handler')
    })

    it(`fails a job whose result cannot be serialized, with ${mode}`, async () => {
      q.handle('work', async () => ({ big: 1n }))
      const id = await q.enqueue('work', {}, { maxRetries: 1 })
      const dead = new Promise<void>(resolve => { q.events.on('job:dead', () => resolve()) })
      void run('work')
      await dead
      expect(jobs.get(id)?.status).toBe('dead')
    })
  }

  it('stops an instance that never had a storage', async () => {
    expect(await new Modulq().stop()).toMatchObject({ returned: 0, stranded: 0, errors: [] })
  })

  it('gives a plugin that never stops five seconds, then stops the rest', async () => {
    vi.useFakeTimers()
    const other = new Modulq()
    const { backend: storage } = minimalBackend()
    const last = vi.fn(async () => {})
    other.use(plugin(storage))
    other.use({ name: 'last', version: '1.0.0', init: () => {}, stop: last })
    other.use({ name: 'hung', version: '1.0.0', init: () => {}, stop: () => new Promise(() => {}) })
    await other.start()
    let result: any
    void other.stop().then(r => { result = r })
    await vi.advanceTimersByTimeAsync(4999)
    expect(result).toBeUndefined()
    await vi.advanceTimersByTimeAsync(1)
    expect(result.errors.map((e: any) => e.code)).toEqual(['PLUGIN_STOP_TIMEOUT'])
    expect(last).toHaveBeenCalledOnce()
    expect(storage.disconnect).toHaveBeenCalledOnce()
  })

  it('stops every plugin and disconnects although one plugin fails', async () => {
    const other = new Modulq()
    const { backend: storage } = minimalBackend()
    const stopped: string[] = []
    other.use(plugin(storage))
    for (const name of ['first', 'broken', 'last']) {
      other.use({
        name, version: '1.0.0', init: () => {},
        stop: async () => { if (name === 'broken') throw new Error('cannot stop'); stopped.push(name) },
      })
    }
    await other.start()
    expect((await other.stop()).errors.map(e => e.message)).toEqual(['cannot stop'])
    expect(stopped.sort()).toEqual(['first', 'last'])
    expect(storage.disconnect).toHaveBeenCalledOnce()
  })

  it('may be called again from a kernel:stopping listener', async () => {
    let inner: Promise<unknown> | undefined
    q.events.on('kernel:stopping', () => { inner = q.stop() })
    const result = await q.stop()
    expect(await inner).toBe(result)
    expect(backend.disconnect).toHaveBeenCalledOnce()
  })

  it('rejects a limit that is not a number of milliseconds, without stopping', async () => {
    for (const timeout of [-1, NaN, '5' as unknown as number]) {
      await expect(q.stop({ timeout })).rejects.toMatchObject({ code: 'INVALID_STOP_TIMEOUT' })
      expect(() => q.stopOnSignals({ timeout })).toThrow('INVALID_STOP_TIMEOUT')
    }
    expect(q.isRunning).toBe(true)
  })

  it('refuses to start a worker that nothing would stop', async () => {
    await q.stop()
    expect(() => q.startWorker('work')).toThrow('STOPPED')
  })

  describe('stopOnSignals()', () => {
    it('is the only thing that installs signal listeners', async () => {
      const before = listeners()
      const other = new Modulq()
      other.use(plugin(minimalBackend().backend))
      await other.start()
      other.startWorker('work')
      await other.stop()
      expect(listeners()).toEqual(before)
    })

    for (const signal of ['SIGTERM', 'SIGINT'] as const) {
      it(`stops once on ${signal}, then removes its listeners`, async () => {
        const before = listeners()
        const id = await hang()
        const stopped = gate<unknown[]>()
        q.stopOnSignals({ timeout: 0, onStopped: (...args) => stopped.open([...args, listeners()]) })
        const [onSignal] = process.listeners(signal).filter(l => !before.includes(l))

        // Called directly: emitting would also reach the test runner's own listeners
        onSignal!(signal)
        onSignal!(signal)

        const [result, received, remaining] = await stopped.opened
        expect(result).toMatchObject({ returned: 1, timedOut: 1 })
        expect(received).toBe(signal)
        expect(remaining).toEqual(before)
        expect(jobs.get(id)!.status).toBe('pending')
      })
    }

    it('removes its listeners when stop() is called directly, or on request', async () => {
      const before = listeners()
      const remove = q.stopOnSignals()
      expect(listeners()).toHaveLength(before.length + 2)
      remove()
      expect(listeners()).toEqual(before)

      q.stopOnSignals()
      await q.stop()
      expect(listeners()).toEqual(before)
    })
  })
})
