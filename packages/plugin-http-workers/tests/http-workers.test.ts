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
    const nack = async (completionToken: string) => {
      const res = await fetch(`${baseUrl}/jobs/${id}/nack`, {
        method: 'POST', body: JSON.stringify({ requeue: true, reason: 'retry later', completionToken }),
      })
      expect(await res.json()).toEqual({ ok: true })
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
    await nack(first.completionToken)
    expect(await backend.getJob(id)).toMatchObject({ status: 'active', attempt: 2 })
    await nack(second.completionToken)
    expect(await backend.getJob(id)).toMatchObject({ status: 'pending', attempt: 3 })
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
})
