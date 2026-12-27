import { gate } from '../../core/tests/support/lifecycle-suite.js'
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest'
import { httpWorkers } from '../src/index.js'
import { Exyron } from '@exyron/core'
import type { BackendAdapter } from '@exyron/core'
import { sqlite } from '../../backend-sqlite/src/index.js'

describe('HTTP Workers Plugin', () => {
  let q: Exyron
  let port: number
  let baseUrl: string

  beforeEach(async () => {
    port = 9000 + Math.floor(Math.random() * 10000)
    baseUrl = `http://localhost:${port}`
  })

  afterEach(async () => {
    try { await q.stop() } catch (_e) { /* ignore */ }
  })

  it('stops fetching during the local drain while allowing ack and nack', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    await q.start()

    const started = gate()
    const finish = gate()
    const stopping = gate()
    q.events.on('kernel:stopping', () => stopping.open())
    q.handle('local', async () => { started.open(); await finish.opened })
    await q.enqueue('local', {})
    const local = q.processNext('local')
    await started.opened
    await q.enqueueBulk(['ack', 'nack', 'later'].map(name => ({ name, payload: {}, opts: { queue: 'remote' } })))

    const fetchJobs = async (count: number) => {
      const res = await fetch(`${baseUrl}/jobs/fetch?queue=remote&count=${count}`)
      expect(res.status).toBe(200)
      return (await res.json() as { jobs: Array<{ id: string; completionToken: string }> }).jobs
    }
    const [ack, nack] = await fetchJobs(2)
    const stopped = q.stop({ timeout: Infinity })
    await stopping.opened
    try {
      expect(await fetchJobs(1)).toEqual([])
      const post = async (action: string, id: string, body: unknown) => {
        const res = await fetch(`${baseUrl}/jobs/${id}/${action}`, {
          method: 'POST', body: JSON.stringify(body),
        })
        expect(res.status).toBe(200)
        return res.json()
      }
      expect(await post('ack', ack!.id, { completionToken: ack!.completionToken })).toEqual({ alreadyCompleted: false })
      expect(await post('nack', nack!.id, { requeue: true, completionToken: nack!.completionToken })).toEqual({ ok: true })
    } finally {
      finish.open()
      await Promise.all([stopped, local])
    }
  })

  it('starts server and responds to requests', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    await q.start()

    const res = await fetch(`${baseUrl}/jobs/fetch?queue=default&count=1`)
    expect(res.status).toBe(200)
    const body = await res.json() as { jobs: unknown[] }
    expect(body.jobs).toHaveLength(0)
  })

  it('fetches enqueued jobs via HTTP', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    q.handle('send-email', async () => 'done')
    await q.start()

    await q.enqueue('send-email', { to: 'test@example.com' }, { queue: 'emails' })

    const res = await fetch(`${baseUrl}/jobs/fetch?queue=emails&count=5`)
    expect(res.status).toBe(200)
    const body = await res.json() as { jobs: Array<{ id: string; name: string; queue: string; payload: unknown }> }
    expect(body.jobs).toHaveLength(1)
    expect(body.jobs[0]!.name).toBe('send-email')
    expect(body.jobs[0]!.queue).toBe('emails')
    expect(body.jobs[0]!.payload).toEqual({ to: 'test@example.com' })
  })

  it('acks a job via POST /jobs/:id/ack', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    q.handle('task', async () => 'ok')
    await q.start()

    await q.enqueue('task', { data: 1 }, { queue: 'work' })

    // Fetch job first
    const fetchRes = await fetch(`${baseUrl}/jobs/fetch?queue=work&count=1`)
    const fetchBody = await fetchRes.json() as { jobs: Array<{ id: string; completionToken: string }> }
    expect(fetchBody.jobs).toHaveLength(1)
    const job = fetchBody.jobs[0]!

    // Ack the job
    const ackRes = await fetch(`${baseUrl}/jobs/${job.id}/ack`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ completionToken: job.completionToken }),
    })
    expect(ackRes.status).toBe(200)
    const ackBody = await ackRes.json() as { alreadyCompleted: boolean }
    expect(ackBody.alreadyCompleted).toBe(false)
  })

  it('nacks a job via POST /jobs/:id/nack', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    q.handle('task', async () => 'ok')
    await q.start()

    await q.enqueue('task', { data: 1 }, { queue: 'work' })

    // Fetch job
    const fetchRes = await fetch(`${baseUrl}/jobs/fetch?queue=work&count=1`)
    const fetchBody = await fetchRes.json() as { jobs: Array<{ id: string; completionToken: string }> }
    const job = fetchBody.jobs[0]!

    // Nack with requeue
    const nackRes = await fetch(`${baseUrl}/jobs/${job.id}/nack`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ requeue: true, delay: 0, reason: 'retry later', completionToken: job.completionToken }),
    })
    expect(nackRes.status).toBe(200)
    const nackBody = await nackRes.json() as { ok: boolean }
    expect(nackBody.ok).toBe(true)
  })

  it('a repeated nack does not take the job from the worker that has it now', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    await q.start()
    const id = await q.enqueue('task', {}, { queue: 'work' })
    const fetchJob = async () => {
      const res = await fetch(`${baseUrl}/jobs/fetch?queue=work&count=1`)
      return (await res.json() as { jobs: Array<{ id: string; attempt: number; completionToken: string }> }).jobs[0]!
    }
    const nack = async (completionToken: string, ok = true) => {
      const res = await fetch(`${baseUrl}/jobs/${id}/nack`, {
        method: 'POST', body: JSON.stringify({ requeue: true, reason: 'retry later', completionToken }),
      })
      expect(await res.json()).toEqual({ ok })
    }
    const backend = q.getExposed('backend') as unknown as BackendAdapter

    const first = await fetchJob()
    await nack(first.completionToken)
    expect(await backend.getJob(id)).toMatchObject({ status: 'pending', attempt: 2, error: { message: 'retry later' } })
    const second = await fetchJob()
    expect(second.completionToken).not.toBe(first.completionToken)
    const storageNack = vi.spyOn(backend, 'nack')
    for (const body of [{}, { completionToken: '' }, { completionToken: 1 }, null]) {
      const res = await fetch(`${baseUrl}/jobs/${id}/nack`, {
        method: 'POST', body: JSON.stringify(body),
      })
      expect(res.status).toBe(400)
      expect(await res.json()).toMatchObject({ error: expect.stringContaining('completionToken') })
      expect(await backend.getJob(id)).toMatchObject({ status: 'active', attempt: 2 })
    }
    expect(storageNack).not.toHaveBeenCalled()
    await nack(first.completionToken, false)
    expect(await backend.getJob(id)).toMatchObject({ status: 'active', attempt: 2 })
    await nack(second.completionToken)
    expect(await backend.getJob(id)).toMatchObject({ status: 'pending', attempt: 3 })
  })

  it('refuses an ack without a token as a bad request, and the job stays with its worker', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    await q.start()
    const backend = q.getExposed('backend') as unknown as BackendAdapter
    const id = await q.enqueue('task', {}, { queue: 'work' })
    const res = await fetch(`${baseUrl}/jobs/fetch?queue=work&count=1`)
    const { completionToken } = (await res.json() as { jobs: Array<{ completionToken: string }> }).jobs[0]!
    const ack = (body?: string) => fetch(`${baseUrl}/jobs/${id}/ack`, { method: 'POST', body })

    for (const body of [undefined, 'null', '{}', '{"completionToken":""}', '{"completionToken":null}', '{"completionToken":7}']) {
      const refused = await ack(body)
      expect(refused.status, body).toBe(400)
      expect(await refused.json()).toEqual({ error: 'completionToken must be a nonempty string' })
    }
    expect((await backend.getJob(id))!.status).toBe('active')
    expect(await (await ack(JSON.stringify({ completionToken }))).json()).toEqual({ alreadyCompleted: false })
    expect((await backend.getJob(id))!.status).toBe('completed')
  })

  it('announces only an ack and a nack that the store accepted', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    await q.start()
    const seen: string[] = []
    for (const name of ['http:ack', 'http:nack', 'http:refused']) {
      q.events.on(name, event => { seen.push([name, (event.data as { action?: string }).action].filter(Boolean).join(' ')) })
    }
    const id = await q.enqueue('task', {}, { queue: 'work' })
    const res = await fetch(`${baseUrl}/jobs/fetch?queue=work&count=1`)
    const { completionToken } = (await res.json() as { jobs: Array<{ completionToken: string }> }).jobs[0]!
    const post = async (action: string, body: unknown) =>
      (await fetch(`${baseUrl}/jobs/${id}/${action}`, { method: 'POST', body: JSON.stringify(body) })).json()

    expect(await post('ack', { completionToken: 'wrong' })).toEqual({ alreadyCompleted: true })
    expect(await post('nack', { completionToken: 'wrong' })).toEqual({ ok: false })
    expect(await post('ack', { completionToken })).toEqual({ alreadyCompleted: false })
    expect(await post('ack', { completionToken })).toEqual({ alreadyCompleted: true })
    expect(await post('nack', { completionToken })).toEqual({ ok: false })
    expect(seen).toEqual(['http:refused ack', 'http:refused nack', 'http:ack', 'http:refused ack', 'http:refused nack'])
  })

  it('registers a worker via POST /workers/register', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    await q.start()

    const res = await fetch(`${baseUrl}/workers/register`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ workerId: 'worker-1', queues: ['emails', 'tasks'] }),
    })
    expect(res.status).toBe(200)
    const body = await res.json() as { workerId: string; queues: string[]; ok: boolean }
    expect(body.workerId).toBe('worker-1')
    expect(body.queues).toEqual(['emails', 'tasks'])
    expect(body.ok).toBe(true)
  })

  it('rejects requests with invalid auth token', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({
      port,
      auth: { type: 'bearer', tokens: ['secret-token'] },
    }))
    await q.start()

    const res = await fetch(`${baseUrl}/jobs/fetch?queue=default`, {
      headers: { Authorization: 'Bearer wrong-token' },
    })
    expect(res.status).toBe(401)
  })

  it('accepts requests with valid auth token', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({
      port,
      auth: { type: 'bearer', tokens: ['secret-token'] },
    }))
    await q.start()

    const res = await fetch(`${baseUrl}/jobs/fetch?queue=default`, {
      headers: { Authorization: 'Bearer secret-token' },
    })
    expect(res.status).toBe(200)
  })

  it('returns 404 for unknown routes', async () => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    await q.start()

    const res = await fetch(`${baseUrl}/unknown-route`)
    expect(res.status).toBe(404)
  })

  it.each([
    ['a refused connection', new AggregateError([new Error('connect ECONNREFUSED ::1:1'), new Error('connect ECONNREFUSED 127.0.0.1:1')]), 'connect ECONNREFUSED ::1:1; connect ECONNREFUSED 127.0.0.1:1'],
    ['an ordinary error', new Error('disk full'), 'disk full'],
  ])('says why a request failed for %s', async (_what, error, text) => {
    q = new Exyron()
    q.use(sqlite({ path: ':memory:' }))
    q.use(httpWorkers({ port }))
    await q.start()
    const backend = q.getExposed('backend') as unknown as BackendAdapter
    vi.spyOn(backend, 'ack').mockRejectedValue(error)

    const res = await fetch(`${baseUrl}/jobs/some-id/ack`, { method: 'POST', body: JSON.stringify({ completionToken: 't' }) })
    expect(res.status).toBe(500)
    expect(await res.json()).toEqual({ error: text })
  })
})
