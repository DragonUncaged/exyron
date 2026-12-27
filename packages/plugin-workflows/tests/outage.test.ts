import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Exyron, ExyronError } from '@exyron/core'
import type { BackendAdapter, JobHandler } from '@exyron/core'
import { sqlite } from '../../backend-sqlite/src/index.js'
import { workflow, workflows } from '../src/index.js'
import type { WorkflowDefinition, WorkflowEngine } from '../src/index.js'

const down = new Error('connect ECONNREFUSED')

describe('a workflow that cannot go on', () => {
  let q: Exyron
  let engine: WorkflowEngine
  let backend: BackendAdapter
  let failures: unknown[]
  let failed: unknown[]

  beforeEach(async () => {
    const plugin = workflows()
    engine = plugin.engine
    q = new Exyron().use(sqlite({ path: ':memory:' })).use(plugin)
    failures = []
    failed = []
    q.events.on('job:storage-error', event => { failures.push({ ...event.data as object, source: event.source }) })
    q.events.on('workflow:failed', event => { failed.push(event.data) })
    await q.start()
    backend = q.getExposed('backend') as unknown as BackendAdapter
  })

  afterEach(async () => { await q.stop() })

  function register(definition: WorkflowDefinition): void {
    engine.registerDefinition(definition)
    q.handle(definition.name, engine.createHandler(definition.name))
  }

  const status = (id: string) => engine.store.get(id)!.status

  it('stores the next step once the store answers again', async () => {
    const second = vi.fn<JobHandler>(async () => 'done')
    register(workflow('w').step('a', async () => 1).step('b', second, { after: 'a' }).build())
    const workflowId = await q.enqueue('w', {})
    vi.spyOn(backend, 'enqueue').mockRejectedValueOnce(down).mockRejectedValueOnce(down)
    await q.processNext('w')
    await vi.waitFor(async () => expect(await q.processNext('w')).toBe(true), 3000)
    await vi.waitFor(() => expect(status(workflowId)).toBe('COMPLETED'))
    const jobId = engine.store.get(workflowId)!.stepStates['b']!.jobId
    expect(failures).toEqual(Array(2).fill({ jobId, queue: 'w', error: down, workflowId, willRetry: true, source: 'workflows' }))
    expect(failed).toEqual([])
  })

  it('runs the next step once if only the answer of the store was lost', async () => {
    const second = vi.fn<JobHandler>(async () => 'done')
    register(workflow('w').step('a', async () => 1).step('b', second, { after: 'a' }).build())
    const workflowId = await q.enqueue('w', {})
    const enqueue = backend.enqueue.bind(backend)
    const adds = vi.spyOn(backend, 'enqueue').mockImplementationOnce(async job => { await enqueue(job); throw down })
    await q.processNext('w')
    // Completed before the second try
    expect(await q.processNext('w')).toBe(true)
    await vi.waitFor(() => expect(status(workflowId)).toBe('COMPLETED'))
    await new Promise(r => setTimeout(r, 300))
    expect(adds).toHaveBeenCalledOnce()
    expect(await q.processNext('w')).toBe(false)
    expect(failed).toEqual([])
    expect(second).toHaveBeenCalledOnce()
  })

  it('stores a step once if two others complete while the store is slow', async () => {
    const join = vi.fn<JobHandler>(async () => {})
    let seen: unknown
    register(workflow('w').step('a', async () => 1).step('b', async () => 2)
      .step('c', async () => {}, { after: 'a' })
      .step('d', join, { after: ['a', 'b'], when: ({ results }) => { seen = results; return true } }).build())
    await q.enqueue('w', {})
    const enqueue = backend.enqueue.bind(backend)
    backend.enqueue = async job => { await new Promise(r => setTimeout(r, 30)); return enqueue(job) }
    await q.processNext('w')
    await q.processNext('w')
    await new Promise(r => setTimeout(r, 150))
    while (await q.processNext('w')) { /* all that is stored */ }
    expect(join).toHaveBeenCalledOnce()
    expect(seen).toMatchObject({ a: 1, b: 2 })
  })

  it('fails when the store refuses the next step for good', async () => {
    register(workflow('w').step('a', async () => 1).step('b', async () => 2, { after: 'a' }).build())
    const workflowId = await q.enqueue('w', {})
    const refusal = new ExyronError('FORMAT_MISMATCH', 'The store holds format 9.0')
    vi.spyOn(backend, 'enqueue').mockRejectedValue(refusal)
    await q.processNext('w')
    await vi.waitFor(() => expect(status(workflowId)).toBe('FAILED'))
    expect(failed).toEqual([{ workflowId, definitionName: 'w', failedStep: 'b', error: refusal.message }])
  })

  it('fails when a condition throws', async () => {
    register(workflow('w').step('a', async () => 1)
      .step('b', async () => 2, { after: 'a', when: () => { throw new Error('no such field') } }).build())
    const workflowId = await q.enqueue('w', {})
    await q.processNext('w')
    await vi.waitFor(() => expect(status(workflowId)).toBe('FAILED'))
    expect(failed).toEqual([{ workflowId, definitionName: 'w', failedStep: 'b', error: 'no such field' }])
  })

  it('fails, and tells the caller, when a first step cannot be stored', async () => {
    const first = vi.fn<JobHandler>(async () => 1)
    register(workflow('w').step('a', first).step('b', async () => 2).step('c', async () => 3, { after: 'a' }).build())
    const enqueue = backend.enqueue.bind(backend)
    vi.spyOn(backend, 'enqueue').mockImplementationOnce(enqueue).mockRejectedValueOnce(down)
    await expect(q.enqueue('w', {})).rejects.toBe(down)
    expect(engine.store.list().map(({ status }) => status)).toEqual(['FAILED'])
    expect(failed).toMatchObject([{ failedStep: 'b', error: down.message }])

    const completed = vi.fn()
    q.events.on('job:completed', completed)
    const jobId = engine.store.list()[0]!.stepStates['a']!.jobId
    expect(await q.processNext('w')).toBe(true)
    expect(first).not.toHaveBeenCalled()
    expect(completed).toHaveBeenCalledWith(expect.objectContaining({
      data: expect.objectContaining({ jobId, result: undefined }),
    }))
  })

  it('tries a step again that follows a completed one while the first steps are still being stored', async () => {
    register(workflow('w').step('a', async () => 1).step('b', async () => 2)
      .step('c', async () => 3, { after: 'a' }).step('d', async () => 4, { after: 'a' }).build())
    const enqueue = backend.enqueue.bind(backend)
    const release: Record<string, () => void> = {}
    let refused = false
    vi.spyOn(backend, 'enqueue').mockImplementation(async job => {
      const step = job.meta['workflow.step'] as string
      if (step === 'b' || step === 'c') await new Promise<void>(resolve => { release[step] = resolve })
      if (step === 'd' && !refused) { refused = true; throw down }
      return enqueue(job)
    })
    const starting = q.enqueue('w', {})
    await vi.waitFor(async () => expect(await q.processNext('w')).toBe(true))
    await vi.waitFor(() => expect(Object.keys(release).sort()).toEqual(['b', 'c']))
    release['b']!() // `d` can start now, and the call that stored `b` finds it first
    const workflowId = await starting
    expect(failures).toMatchObject([{ workflowId, error: down, willRetry: true }])
    release['c']!()
    await vi.waitFor(async () => {
      await q.processNext('w')
      expect(status(workflowId)).toBe('COMPLETED')
    })
    expect(failed).toEqual([])
  })

  it('skips the handler of a queued step after cancellation', async () => {
    const handler = vi.fn<JobHandler>(async () => 1)
    register(workflow('w').step('a', handler).build())
    const workflowId = await q.enqueue('w', {})
    expect(engine.cancel(workflowId)).toBe(true)
    expect(await q.processNext('w')).toBe(true)
    expect(handler).not.toHaveBeenCalled()
  })

  it('stops trying when it is cancelled', async () => {
    register(workflow('w').step('a', async () => 1).step('b', async () => 2, { after: 'a' }).build())
    const workflowId = await q.enqueue('w', {})
    const adds = vi.spyOn(backend, 'enqueue').mockRejectedValueOnce(down)
    await q.processNext('w')
    await vi.waitFor(() => expect(failures).toHaveLength(1))
    engine.cancel(workflowId)
    await new Promise(r => setTimeout(r, 300))
    expect(adds).toHaveBeenCalledOnce()
    expect(status(workflowId)).toBe('CANCELLED')
    expect(failed).toEqual([])
  })

  it('fails when the queue stops before the store answers', async () => {
    register(workflow('w').step('a', async () => 1).step('b', async () => 2, { after: 'a' }).build())
    const workflowId = await q.enqueue('w', {})
    vi.spyOn(backend, 'enqueue').mockRejectedValue(down)
    await q.processNext('w')
    await q.stop()
    expect(status(workflowId)).toBe('FAILED')
    expect(failures.at(-1)).toMatchObject({ workflowId, willRetry: false })
    expect(failed).toMatchObject([{ failedStep: 'b', error: down.message }])
  }, 10_000)

  it('reports an unanswered downstream write before shutdown returns', async () => {
    register(workflow('w').step('a', async () => 1).step('b', async () => 2, { after: 'a' }).build())
    const workflowId = await q.enqueue('w', {})
    vi.spyOn(backend, 'enqueue').mockImplementation(() => new Promise(() => {}))
    await q.processNext('w')

    vi.useFakeTimers()
    try {
      const stopping = q.stop()
      await vi.advanceTimersByTimeAsync(4500)
      await stopping
      expect(status(workflowId)).toBe('FAILED')
      expect(failures).toMatchObject([{ workflowId, willRetry: false, error: { code: 'STORAGE_TIMEOUT' } }])
      expect(failed).toMatchObject([{ workflowId, failedStep: 'b', error: expect.stringContaining('unknown whether the job was stored') }])
    } finally {
      vi.useRealTimers()
    }
  })

  it('keeps storage open for a downstream write that starts during shutdown', async () => {
    register(workflow('w').step('a', async () => 1)
      .step('b', async () => 2, { after: 'a' })
      .step('c', async () => 3, { after: 'a' }).build())
    const workflowId = await q.enqueue('w', {})
    const enqueue = backend.enqueue.bind(backend)
    const release: Array<() => void> = []
    const adds = vi.spyOn(backend, 'enqueue').mockImplementation(async job => {
      await new Promise<void>(resolve => { release.push(resolve) })
      return enqueue(job)
    })
    const disconnect = vi.spyOn(backend, 'disconnect')
    await q.processNext('w')
    expect(adds).toHaveBeenCalledTimes(1)

    vi.useFakeTimers()
    try {
      const stopping = q.stop()
      await vi.advanceTimersByTimeAsync(0)
      expect(engine.retry.isStopping).toBe(true)
      release[0]!()
      await vi.advanceTimersByTimeAsync(0)
      expect(adds).toHaveBeenCalledTimes(2)
      expect(disconnect).not.toHaveBeenCalled()
      release[1]!()
      expect((await stopping).errors).toEqual([])
      expect(failures).toEqual([])
      const jobId = engine.store.get(workflowId)!.stepStates['c']!.jobId
      await expect(adds.mock.results[1]!.value).resolves.toBe(jobId)
    } finally {
      vi.useRealTimers()
    }
  })

  it('gives the reason of a step that asked for the dead letters', async () => {
    register(workflow('w').step('a', async ctx => { ctx.deadLetter('no such customer') }).build())
    const workflowId = await q.enqueue('w', {})
    await q.processNext('w')
    expect(failed).toEqual([{ workflowId, definitionName: 'w', failedStep: 'a', error: 'no such customer' }])
  })
})
