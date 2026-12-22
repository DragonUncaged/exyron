import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Modulq } from '../src/index.js'
import type { BackendAdapter, Job, ModulqPlugin } from '../src/index.js'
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
